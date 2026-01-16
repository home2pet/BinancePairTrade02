"""
Walk-Forward Evaluator: 30-day robustness evaluation для выбора кандидатов

Оценивает кандидатов через rolling OOS windows для определения робастности.
LIVE trader продолжает использовать короткий горизонт (24h) для risk control.
"""

import logging
import statistics
import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Any, Optional, Tuple
from enum import Enum

logger = logging.getLogger("walk_forward_evaluator")

# PHASE 3: Импорт MetricsLedger
try:
    from metrics_ledger import MetricsLedger, MetricsLedgerRecord
    METRICS_LEDGER_AVAILABLE = True
except ImportError:
    METRICS_LEDGER_AVAILABLE = False
    logger.warning("[WalkForward] MetricsLedger не доступен, используется только proxy evaluation")


@dataclass
class TimeWindow:
    """Окно времени для walk-forward evaluation"""
    train_start: datetime
    train_end: datetime
    oos_start: datetime
    oos_end: datetime
    
    def __post_init__(self):
        # Проверка forward-looking correctness
        assert self.train_start < self.train_end <= self.oos_start < self.oos_end


@dataclass
class WindowResult:
    """Результат оценки кандидата на одном OOS окне"""
    window: TimeWindow
    oos_net_pnl: float
    oos_max_drawdown: float
    oos_sharpe: Optional[float] = None
    oos_costs_total: float = 0.0
    oos_churn: int = 0  # Количество rebalances + switches
    oos_edge_median: float = 0.0  # Медианный edge за окно
    oos_score: float = 0.0  # Scalar objective score


@dataclass
class OOSReport:
    """Out-of-Sample отчет для кандидата после walk-forward evaluation"""
    profile_id: str
    candidate_id: str  # pool_address или другой ID
    
    # Windows результаты
    windows: List[WindowResult]
    
    # Aggregated metrics
    windows_count: int
    median_oos_score: float
    std_oos_score: float
    robust_score: float  # median - 0.5*std
    
    median_oos_net_pnl: float
    max_oos_drawdown: float  # Максимальная просадка через все окна
    
    median_confidence: float  # Доля окон с положительным net_pnl
    stability_score: float  # Доля окон с oos_score > 0
    
    # Дополнительные метрики
    median_oos_costs: float = 0.0
    median_oos_churn: float = 0.0
    median_oos_edge: float = 0.0
    
    lookback_days: int = 30
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    
    # PHASE 3: Источник данных для оценки
    data_source: str = "proxy"  # "real_series" или "proxy"
    windows_count_real: int = 0  # Количество окон с реальными данными
    windows_count_proxy: int = 0  # Количество окон с proxy данными
    robust_score_real: Optional[float] = None  # Robust score только по real windows (если есть)
    
    # Legacy compatibility (для DeploymentGate)
    sharpe: float = 0.0
    max_drawdown: float = 0.0
    net_pnl: float = 0.0
    rebalance_count: int = 0
    total_costs: float = 0.0
    tail_loss_p5: float = 0.0
    final_score: float = 0.0
    validation_window_days: int = 30


class WalkForwardEvaluator:
    """
    Walk-Forward Evaluator для оценки робастности кандидатов.
    
    Использует rolling windows для forward-looking оценки.
    """
    
    def __init__(
        self,
        lookback_days: int = 30,
        train_days: int = 21,
        oos_days: int = 7,
        step_days: int = 7,
        objective_weights: Optional[Dict[str, float]] = None,
        metrics_ledger: Optional['MetricsLedger'] = None
    ):
        """
        Инициализация evaluator.
        
        Args:
            lookback_days: Общий период для оценки (30 дней)
            train_days: Дни для training окна (21 день)
            oos_days: Дни для OOS окна (7 дней)
            step_days: Шаг для rolling windows (7 дней)
            objective_weights: Веса для objective function
        """
        self.lookback_days = lookback_days
        self.train_days = train_days
        self.oos_days = oos_days
        self.step_days = step_days
        
        self.objective_weights = objective_weights or {
            "pnl": 1.0,
            "drawdown": 0.7,
            "churn": 0.4,
            "costs": 0.6
        }
        
        # PHASE 3: MetricsLedger для загрузки реальных данных
        self.metrics_ledger = metrics_ledger
        if metrics_ledger is None and METRICS_LEDGER_AVAILABLE:
            self.metrics_ledger = MetricsLedger()
        
        logger.info(
            f"[WalkForward] Инициализирован: lookback={lookback_days}d, "
            f"train={train_days}d, oos={oos_days}d, step={step_days}d, "
            f"ledger_available={self.metrics_ledger is not None}"
        )
    
    def build_windows(
        self,
        end_time: Optional[datetime] = None
    ) -> List[TimeWindow]:
        """
        Построить rolling windows для walk-forward evaluation.
        
        Args:
            end_time: Конечное время (по умолчанию - сейчас)
        
        Returns:
            Список окон для оценки
        """
        if end_time is None:
            end_time = datetime.now(timezone.utc)
        
        windows = []
        start_time = end_time - timedelta(days=self.lookback_days)
        
        # Первое окно начинается с начала lookback периода
        current_train_start = start_time
        
        while True:
            current_train_end = current_train_start + timedelta(days=self.train_days)
            current_oos_start = current_train_end
            current_oos_end = current_oos_start + timedelta(days=self.oos_days)
            
            # Проверяем, что OOS окно не выходит за пределы end_time
            if current_oos_end > end_time:
                break
            
            window = TimeWindow(
                train_start=current_train_start,
                train_end=current_train_end,
                oos_start=current_oos_start,
                oos_end=current_oos_end
            )
            windows.append(window)
            
            # Сдвигаем на step_days
            current_train_start = current_train_start + timedelta(days=self.step_days)
        
        logger.info(f"[WalkForward] Построено {len(windows)} windows")
        return windows
    
    def evaluate_candidate_over_window(
        self,
        candidate: 'Candidate',  # Из universe_builder
        window: TimeWindow,
        historical_metrics: Optional[List[Dict[str, Any]]] = None
    ) -> Optional[Tuple[WindowResult, str]]:
        """
        Оценить кандидата на одном OOS окне.
        
        Args:
            candidate: Кандидат для оценки
            window: OOS окно
            historical_metrics: Исторические метрики за период (опционально, deprecated - используйте ledger)
        
        Returns:
            Tuple[WindowResult, data_source] или None при ошибке.
            data_source: "real_series" или "proxy"
        """
        # PHASE 3: Пытаемся загрузить из MetricsLedger
        if self.metrics_ledger is not None:
            try:
                ledger_records = self.metrics_ledger.load_records(
                    candidate_id=candidate.pool_address,
                    start_time=window.oos_start,
                    end_time=window.oos_end
                )
                
                if ledger_records:
                    # Используем реальные данные из ledger
                    return self._evaluate_from_ledger(candidate, window, ledger_records), "real_series"
            except Exception as e:
                logger.warning(f"[WalkForward] Ошибка загрузки из ledger: {e}, используем proxy")
        
        # Fallback: если historical_metrics предоставлены, используем их
        if historical_metrics:
            result = self._real_evaluate_window(candidate, window, historical_metrics)
            return result, "real_series"
        
        # Proxy backtest: используем средние метрики кандидата
        logger.debug(
            f"[WalkForward] Используется proxy evaluation для кандидата {candidate.pool_address[:8]}... "
            f"на окне {window.oos_start.isoformat()}"
        )
        result = self._proxy_evaluate_window(candidate, window)
        return result, "proxy"
    
    def _proxy_evaluate_window(
        self,
        candidate: 'Candidate',
        window: TimeWindow
    ) -> WindowResult:
        """
        Proxy evaluation: использует текущие метрики кандидата для оценки.
        
        Это упрощенный подход, который должен быть заменен на реальный backtest
        при наличии исторических данных.
        """
        # Проекция метрик на период окна
        window_days = (window.oos_end - window.oos_start).days
        hours_in_window = window_days * 24
        
        # Используем текущие метрики кандидата
        # Эти метрики должны быть получены из EdgeModel
        estimated_daily_pnl = candidate.lp_fee_rate * candidate.lp_volume_24h_usd * 0.01  # Упрощенно
        estimated_daily_costs = candidate.estimated_gas_cost_usd * 0.1  # Упрощенно
        
        # Проекция на окно
        oos_net_pnl = (estimated_daily_pnl - estimated_daily_costs) * window_days
        
        # Упрощенные метрики
        oos_max_drawdown = abs(candidate.hedge_funding_rate) * 0.1  # Упрощенно
        oos_costs_total = estimated_daily_costs * window_days
        oos_churn = max(1, window_days // 3)  # Упрощенно: ребалансировка каждые 3 дня
        oos_edge_median = candidate.lp_fee_rate - abs(candidate.hedge_funding_rate)
        
        # Objective score
        oos_score = self._calculate_objective_score(
            net_pnl=oos_net_pnl,
            max_drawdown=oos_max_drawdown,
            churn=oos_churn,
            costs=oos_costs_total
        )
        
        return WindowResult(
            window=window,
            oos_net_pnl=oos_net_pnl,
            oos_max_drawdown=oos_max_drawdown,
            oos_costs_total=oos_costs_total,
            oos_churn=oos_churn,
            oos_edge_median=oos_edge_median,
            oos_score=oos_score
        )
    
    def _real_evaluate_window(
        self,
        candidate: 'Candidate',
        window: TimeWindow,
        historical_metrics: List[Dict[str, Any]]
    ) -> WindowResult:
        """
        Реальная оценка на исторических данных.
        
        TODO: Интегрировать с существующим backtest engine при его наличии.
        """
        # Фильтруем метрики по окну
        window_metrics = [
            m for m in historical_metrics
            if window.oos_start <= datetime.fromisoformat(m.get('timestamp', '').replace('Z', '+00:00')) < window.oos_end
        ]
        
        if not window_metrics:
            # Fallback на proxy
            return self._proxy_evaluate_window(candidate, window)
        
        # Агрегируем метрики
        net_pnls = [m.get('net_pnl', 0.0) for m in window_metrics]
        costs = [m.get('costs', 0.0) for m in window_metrics]
        rebalances = sum(1 for m in window_metrics if m.get('is_rebalance', False))
        
        oos_net_pnl = sum(net_pnls)
        oos_costs_total = sum(costs)
        oos_churn = rebalances
        oos_max_drawdown = self._calculate_drawdown_from_metrics(window_metrics)
        oos_edge_median = statistics.median([m.get('edge', 0.0) for m in window_metrics]) if window_metrics else 0.0
        
        # Objective score
        oos_score = self._calculate_objective_score(
            net_pnl=oos_net_pnl,
            max_drawdown=oos_max_drawdown,
            churn=oos_churn,
            costs=oos_costs_total
        )
        
        return WindowResult(
            window=window,
            oos_net_pnl=oos_net_pnl,
            oos_max_drawdown=oos_max_drawdown,
            oos_costs_total=oos_costs_total,
            oos_churn=oos_churn,
            oos_edge_median=oos_edge_median,
            oos_score=oos_score
        )
    
    def _evaluate_from_ledger(
        self,
        candidate: 'Candidate',
        window: TimeWindow,
        ledger_records: List['MetricsLedgerRecord']
    ) -> WindowResult:
        """
        PHASE 3: Оценка окна на основе записей из MetricsLedger.
        
        Args:
            candidate: Кандидат
            window: OOS окно
            ledger_records: Записи из ledger за период окна
        
        Returns:
            WindowResult с метриками
        """
        # Агрегируем метрики из ledger
        aggregated = self.metrics_ledger.aggregate_window_metrics(ledger_records)
        
        oos_net_pnl = aggregated["net_pnl"]
        oos_max_drawdown = aggregated["max_drawdown"]
        oos_costs_total = aggregated["costs_total"]
        oos_churn = aggregated["churn"]
        oos_edge_median = aggregated["edge_median"]
        
        # Objective score
        oos_score = self._calculate_objective_score(
            net_pnl=oos_net_pnl,
            max_drawdown=oos_max_drawdown,
            churn=oos_churn,
            costs=oos_costs_total
        )
        
        # Расчет Sharpe (упрощенный)
        if len(ledger_records) > 1:
            returns = [r.net_pnl_usd / max(r.capital_usd, 1.0) for r in ledger_records]
            mean_return = statistics.mean(returns)
            std_return = statistics.stdev(returns) if len(returns) > 1 else 0.0
            sharpe = (mean_return / std_return) if std_return > 0 else 0.0
        else:
            sharpe = 0.0
        
        return WindowResult(
            window=window,
            oos_net_pnl=oos_net_pnl,
            oos_max_drawdown=oos_max_drawdown,
            oos_sharpe=sharpe,
            oos_costs_total=oos_costs_total,
            oos_churn=oos_churn,
            oos_edge_median=oos_edge_median,
            oos_score=oos_score
        )
    
    def _calculate_objective_score(
        self,
        net_pnl: float,
        max_drawdown: float,
        churn: int,
        costs: float
    ) -> float:
        """
        Вычислить objective score для окна.
        
        Формула:
        oos_score = 
          + 1.0 * normalized(net_pnl)
          - 0.7 * normalized(max_drawdown)
          - 0.4 * normalized(churn)
          - 0.6 * normalized(costs)
        """
        # Упрощенная нормализация (должна быть улучшена с учетом распределения по всем кандидатам)
        # Для начала используем scale-safe transforms
        
        # Нормализация PnL (используем log-scale для больших значений)
        pnl_norm = math.log1p(max(0, net_pnl)) if net_pnl >= 0 else -math.log1p(abs(net_pnl))
        
        # Нормализация drawdown (уже в [0, 1])
        dd_norm = max(0, min(1, max_drawdown))
        
        # Нормализация churn (предполагаем максимум 30 ребалансировок за 7 дней)
        churn_norm = max(0, min(1, churn / 30.0))
        
        # Нормализация costs (используем log-scale)
        costs_norm = math.log1p(costs) / 10.0  # Масштабируем для [0, ~1]
        
        score = (
            self.objective_weights["pnl"] * pnl_norm -
            self.objective_weights["drawdown"] * dd_norm -
            self.objective_weights["churn"] * churn_norm -
            self.objective_weights["costs"] * costs_norm
        )
        
        return score
    
    def _calculate_drawdown_from_metrics(self, metrics: List[Dict[str, Any]]) -> float:
        """Вычислить максимальную просадку из метрик"""
        if not metrics:
            return 0.0
        
        # Строим equity curve
        equity_curve = []
        cumulative_pnl = 0.0
        for m in metrics:
            cumulative_pnl += m.get('net_pnl', 0.0)
            equity_curve.append(cumulative_pnl)
        
        if not equity_curve:
            return 0.0
        
        # Вычисляем максимальную просадку
        peak = equity_curve[0]
        max_dd = 0.0
        
        for equity in equity_curve:
            if equity > peak:
                peak = equity
            else:
                dd = (peak - equity) / max(abs(peak), 1.0)
                max_dd = max(max_dd, dd)
        
        return max_dd
    
    def evaluate_candidate_walk_forward(
        self,
        candidate: 'Candidate',
        candidate_id: str,
        historical_metrics: Optional[List[Dict[str, Any]]] = None
    ) -> OOSReport:
        """
        Оценить кандидата через walk-forward evaluation.
        
        Args:
            candidate: Кандидат для оценки
            candidate_id: ID кандидата (pool_address)
            historical_metrics: Исторические метрики (опционально)
        
        Returns:
            OOSReport с результатами walk-forward evaluation
        """
        # Строим окна
        windows = self.build_windows()
        
        if not windows:
            raise ValueError("Не удалось построить windows для evaluation")
        
        # PHASE 3: Оцениваем на каждом окне, отслеживаем источник данных
        window_results = []
        data_sources = []  # "real_series" или "proxy"
        
        for window in windows:
            try:
                result_tuple = self.evaluate_candidate_over_window(
                    candidate, window, historical_metrics
                )
                if result_tuple is None:
                    continue
                
                result, data_source = result_tuple
                window_results.append(result)
                data_sources.append(data_source)
            except Exception as e:
                logger.warning(f"[WalkForward] Ошибка оценки окна {window.oos_start}: {e}")
                continue
        
        if not window_results:
            raise ValueError("Не удалось оценить ни одного окна")
        
        # Агрегируем результаты
        oos_scores = [w.oos_score for w in window_results]
        oos_net_pnls = [w.oos_net_pnl for w in window_results]
        oos_drawdowns = [w.oos_max_drawdown for w in window_results]
        oos_costs = [w.oos_costs_total for w in window_results]
        oos_churns = [w.oos_churn for w in window_results]
        oos_edges = [w.oos_edge_median for w in window_results]
        
        median_oos_score = statistics.median(oos_scores)
        std_oos_score = statistics.stdev(oos_scores) if len(oos_scores) > 1 else 0.0
        robust_score = median_oos_score - 0.5 * std_oos_score
        
        median_oos_net_pnl = statistics.median(oos_net_pnls)
        max_oos_drawdown = max(oos_drawdowns)
        
        # Confidence: доля окон с положительным net_pnl
        positive_windows = sum(1 for pnl in oos_net_pnls if pnl > 0)
        median_confidence = positive_windows / len(window_results) if window_results else 0.0
        
        # Stability: доля окон с положительным score
        positive_score_windows = sum(1 for score in oos_scores if score > 0)
        stability_score = positive_score_windows / len(window_results) if window_results else 0.0
        
        # Дополнительные метрики
        median_oos_costs = statistics.median(oos_costs)
        median_oos_churn = statistics.median(oos_churns)
        median_oos_edge = statistics.median(oos_edges)
        
        # PHASE 3: Определяем источник данных и считаем окна
        windows_count_real = sum(1 for ds in data_sources if ds == "real_series")
        windows_count_proxy = sum(1 for ds in data_sources if ds == "proxy")
        data_source = "real_series" if windows_count_real > windows_count_proxy else "proxy"
        
        if windows_count_proxy > 0:
            logger.warning(
                f"[WalkForward] Кандидат {candidate_id[:8]}...: "
                f"использованы proxy данные для {windows_count_proxy}/{len(window_results)} окон"
            )
        
        # Robust score только для real windows (если есть)
        robust_score_real = None
        if windows_count_real > 0:
            real_scores = [
                w.oos_score for w, ds in zip(window_results, data_sources)
                if ds == "real_series"
            ]
            if len(real_scores) > 1:
                real_median = statistics.median(real_scores)
                real_std = statistics.stdev(real_scores)
                robust_score_real = real_median - 0.5 * real_std
        
        # Legacy compatibility
        sharpe = 0.0  # TODO: вычислить если есть returns
        tail_loss_p5 = 0.0  # TODO: вычислить из распределения
        
        report = OOSReport(
            profile_id=f"profile_{candidate_id}",
            candidate_id=candidate_id,
            windows=window_results,
            windows_count=len(window_results),
            median_oos_score=median_oos_score,
            std_oos_score=std_oos_score,
            robust_score=robust_score,
            median_oos_net_pnl=median_oos_net_pnl,
            max_oos_drawdown=max_oos_drawdown,
            median_confidence=median_confidence,
            # PHASE 3: Новые поля
            data_source=data_source,
            windows_count_real=windows_count_real,
            windows_count_proxy=windows_count_proxy,
            robust_score_real=robust_score_real,
            stability_score=stability_score,
            median_oos_costs=median_oos_costs,
            median_oos_churn=median_oos_churn,
            median_oos_edge=median_oos_edge,
            lookback_days=self.lookback_days,
            # Legacy
            sharpe=sharpe,
            max_drawdown=max_oos_drawdown,
            net_pnl=median_oos_net_pnl,
            rebalance_count=int(median_oos_churn),
            total_costs=median_oos_costs,
            tail_loss_p5=tail_loss_p5,
            final_score=robust_score,
            validation_window_days=self.lookback_days
        )
        
        logger.info(
            f"[WalkForward] Кандидат {candidate_id}: windows={len(window_results)}, "
            f"robust_score={robust_score:.4f}, stability={stability_score:.2%}"
        )
        
        return report
    
    def is_candidate_robust(
        self,
        report: OOSReport,
        min_windows: int = 3,
        max_drawdown_cap: float = 0.12,
        min_median_edge: float = 0.0,
        stability_threshold: float = 0.6
    ) -> Tuple[bool, List[str]]:
        """
        Проверить, является ли кандидат робастным.
        
        Returns:
            (is_robust, reasons)
        """
        reasons = []
        
        # Проверка 1: Количество окон
        if report.windows_count < min_windows:
            reasons.append(f"Недостаточно окон: {report.windows_count} < {min_windows}")
        
        # Проверка 2: Медианный net_pnl > 0
        if report.median_oos_net_pnl <= 0:
            reasons.append(f"Медианный net_pnl не положительный: {report.median_oos_net_pnl:.2f}")
        
        # Проверка 3: Максимальная просадка
        if report.max_oos_drawdown > max_drawdown_cap:
            reasons.append(f"Просадка превышает лимит: {report.max_oos_drawdown:.2%} > {max_drawdown_cap:.2%}")
        
        # Проверка 4: Stability score
        if report.stability_score < stability_threshold:
            reasons.append(f"Stability слишком низкая: {report.stability_score:.2%} < {stability_threshold:.2%}")
        
        is_robust = len(reasons) == 0
        return is_robust, reasons


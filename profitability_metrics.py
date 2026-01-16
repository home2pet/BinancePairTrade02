"""
Расширенные метрики прибыльности
Risk-adjusted metrics (Sharpe, Sortino) и split realized/unrealized PnL
"""
import math
import logging
from typing import List, Dict, Optional, Callable
from dataclasses import dataclass, field
from datetime import datetime
import time

logger = logging.getLogger("profitability_metrics")


@dataclass
class RiskAdjustedMetrics:
    """Risk-adjusted метрики доходности"""
    sharpe_ratio: float  # Sharpe ratio (risk-adjusted return)
    sortino_ratio: float  # Sortino ratio (downside risk-adjusted)
    calmar_ratio: float  # Calmar ratio (return / max drawdown)
    information_ratio: float  # Information ratio (alpha / tracking error)
    max_drawdown: float  # Максимальная просадка (%)
    max_drawdown_duration: int  # Длительность max drawdown (дни)


@dataclass
class PnLSplit:
    """Split realized vs unrealized PnL"""
    realized_pnl: float  # Реализованная прибыль/убыток (USDC)
    unrealized_pnl: float  # Нереализованная прибыль/убыток (USDC)
    total_pnl: float  # Общий PnL
    
    # Детализация
    realized_fees: float  # Реализованные комиссии LP
    realized_funding: float  # Реализованный funding
    unrealized_il: float  # Нереализованный IL
    unrealized_hedge_pnl: float  # Нереализованный PnL от хеджа


class ProfitabilityMetricsCalculator:
    """
    Калькулятор расширенных метрик прибыльности
    """
    
    def __init__(self, risk_free_rate: float = 0.02):  # 2% годовых (risk-free rate)
        self.risk_free_rate = risk_free_rate
    
    def calculate_sharpe_ratio(
        self,
        returns: List[float],
        period_days: int = 365
    ) -> float:
        """
        Рассчитать Sharpe Ratio
        
        Sharpe = (R - Rf) / σ
        где R - средний return, Rf - risk-free rate, σ - volatility
        
        Args:
            returns: Список дневных returns (десятичные, например 0.01 = 1%)
            period_days: Период для annualization (по умолчанию 365 дней)
        
        Returns:
            Sharpe ratio (annualized)
        """
        try:
            if not returns or len(returns) < 2:
                return 0.0
            
            # Средний return
            mean_return = sum(returns) / len(returns)
            
            # Волатильность (стандартное отклонение)
            variance = sum((r - mean_return) ** 2 for r in returns) / (len(returns) - 1)
            std_dev = math.sqrt(variance)
            
            if std_dev == 0:
                return 0.0
            
            # Annualized return и volatility
            mean_return_annual = mean_return * period_days
            std_dev_annual = std_dev * math.sqrt(period_days)
            
            # Sharpe ratio
            sharpe = (mean_return_annual - self.risk_free_rate) / std_dev_annual
            
            logger.debug(
                f"[Sharpe] Mean return: {mean_return_annual:.2%}, "
                f"Volatility: {std_dev_annual:.2%}, "
                f"Sharpe: {sharpe:.2f}"
            )
            
            return sharpe
            
        except Exception as e:
            logger.error(f"[Sharpe] Ошибка расчета Sharpe ratio: {e}", exc_info=True)
            return 0.0
    
    def calculate_sortino_ratio(
        self,
        returns: List[float],
        period_days: int = 365
    ) -> float:
        """
        Рассчитать Sortino Ratio (учитывает только downside volatility)
        
        Sortino = (R - Rf) / σ_downside
        где σ_downside - стандартное отклонение отрицательных returns
        
        Args:
            returns: Список дневных returns
            period_days: Период для annualization
        
        Returns:
            Sortino ratio (annualized)
        """
        try:
            if not returns or len(returns) < 2:
                return 0.0
            
            # Средний return
            mean_return = sum(returns) / len(returns)
            
            # Downside deviation (только отрицательные returns)
            negative_returns = [r for r in returns if r < 0]
            
            if not negative_returns:
                # Если нет отрицательных returns, Sortino = Sharpe
                return self.calculate_sharpe_ratio(returns, period_days)
            
            # Downside variance
            downside_variance = sum(r ** 2 for r in negative_returns) / len(returns)
            downside_std = math.sqrt(downside_variance)
            
            if downside_std == 0:
                return 0.0
            
            # Annualized
            mean_return_annual = mean_return * period_days
            downside_std_annual = downside_std * math.sqrt(period_days)
            
            # Sortino ratio
            sortino = (mean_return_annual - self.risk_free_rate) / downside_std_annual
            
            logger.debug(
                f"[Sortino] Mean return: {mean_return_annual:.2%}, "
                f"Downside volatility: {downside_std_annual:.2%}, "
                f"Sortino: {sortino:.2f}"
            )
            
            return sortino
            
        except Exception as e:
            logger.error(f"[Sortino] Ошибка расчета Sortino ratio: {e}", exc_info=True)
            return 0.0
    
    def calculate_calmar_ratio(
        self,
        returns: List[float],
        max_drawdown: float
    ) -> float:
        """
        Рассчитать Calmar Ratio
        
        Calmar = Annual Return / Max Drawdown
        
        Args:
            returns: Список дневных returns
            max_drawdown: Максимальная просадка (десятичное, например 0.15 = 15%)
        
        Returns:
            Calmar ratio
        """
        try:
            if not returns or max_drawdown == 0:
                return 0.0
            
            # Средний дневной return
            mean_daily_return = sum(returns) / len(returns)
            
            # Annual return
            annual_return = mean_daily_return * 365
            
            # Calmar ratio
            calmar = annual_return / abs(max_drawdown)
            
            logger.debug(
                f"[Calmar] Annual return: {annual_return:.2%}, "
                f"Max drawdown: {max_drawdown:.2%}, "
                f"Calmar: {calmar:.2f}"
            )
            
            return calmar
            
        except Exception as e:
            logger.error(f"[Calmar] Ошибка расчета Calmar ratio: {e}", exc_info=True)
            return 0.0
    
    def calculate_max_drawdown(
        self,
        equity_curve: List[float]
    ) -> Tuple[float, int]:
        """
        Рассчитать максимальную просадку
        
        Args:
            equity_curve: История капитала (equity) во времени
        
        Returns:
            (max_drawdown, duration): максимальная просадка (%) и длительность (дни)
        """
        try:
            if not equity_curve or len(equity_curve) < 2:
                return 0.0, 0
            
            max_dd = 0.0
            max_equity = equity_curve[0]
            dd_start_idx = 0
            max_dd_start_idx = 0
            max_dd_end_idx = 0
            in_drawdown = False
            
            for i, equity in enumerate(equity_curve):
                if equity > max_equity:
                    max_equity = equity
                    in_drawdown = False
                else:
                    if not in_drawdown:
                        in_drawdown = True
                        dd_start_idx = i
                    
                    current_dd = (max_equity - equity) / max_equity if max_equity > 0 else 0.0
                    
                    if current_dd > max_dd:
                        max_dd = current_dd
                        max_dd_start_idx = dd_start_idx
                        max_dd_end_idx = i
            
            # Длительность drawdown (в днях, предполагая ежедневные данные)
            duration = max_dd_end_idx - max_dd_start_idx if max_dd > 0 else 0
            
            logger.debug(
                f"[MaxDD] Max drawdown: {max_dd:.2%}, "
                f"Duration: {duration} periods"
            )
            
            return max_dd, duration
            
        except Exception as e:
            logger.error(f"[MaxDD] Ошибка расчета max drawdown: {e}", exc_info=True)
            return 0.0, 0
    
    def calculate_risk_adjusted_metrics(
        self,
        returns: List[float],
        equity_curve: List[float],
        period_days: int = 365
    ) -> RiskAdjustedMetrics:
        """
        Рассчитать все risk-adjusted метрики
        
        Args:
            returns: Список дневных returns
            equity_curve: История капитала
            period_days: Период для annualization
        
        Returns:
            RiskAdjustedMetrics
        """
        try:
            sharpe = self.calculate_sharpe_ratio(returns, period_days)
            sortino = self.calculate_sortino_ratio(returns, period_days)
            
            max_dd, dd_duration = self.calculate_max_drawdown(equity_curve)
            calmar = self.calculate_calmar_ratio(returns, max_dd)
            
            # Information ratio (упрощенный - используем Sharpe как proxy)
            information_ratio = sharpe * 0.8  # Примерная оценка
            
            metrics = RiskAdjustedMetrics(
                sharpe_ratio=sharpe,
                sortino_ratio=sortino,
                calmar_ratio=calmar,
                information_ratio=information_ratio,
                max_drawdown=max_dd,
                max_drawdown_duration=dd_duration
            )
            
            logger.info(
                f"[RiskMetrics] Sharpe: {sharpe:.2f}, Sortino: {sortino:.2f}, "
                f"Calmar: {calmar:.2f}, Max DD: {max_dd:.2%}"
            )
            
            return metrics
            
        except Exception as e:
            logger.error(f"[RiskMetrics] Ошибка расчета risk-adjusted метрик: {e}", exc_info=True)
            return RiskAdjustedMetrics(
                sharpe_ratio=0.0,
                sortino_ratio=0.0,
                calmar_ratio=0.0,
                information_ratio=0.0,
                max_drawdown=0.0,
                max_drawdown_duration=0
            )
    
    def split_realized_unrealized_pnl(
        self,
        total_fees_collected: float = 0.0,  # НОВОЕ: Опционально, будет получено из ledger
        total_funding_earned: float = 0.0,  # НОВОЕ: Опционально
        current_unrealized_il: float = 0.0,  # НОВОЕ: Опционально
        current_hedge_unrealized_pnl: float = 0.0,  # НОВОЕ: Опционально
        ledger_reader: Optional[callable] = None,  # НОВОЕ: Функция для чтения ledger
        start_ts: Optional[float] = None,  # НОВОЕ: Начало периода
        end_ts: Optional[float] = None,  # НОВОЕ: Конец периода
        state_snapshot: Optional[Dict] = None  # НОВОЕ: Снимок состояния
    ) -> PnLSplit:
        """
        Разделить PnL на realized и unrealized
        
        НОВОЕ: Поддерживает два режима:
        1. Legacy: использует переданные значения (для обратной совместимости)
        2. Ledger-based: использует ledger_reader для получения realized PnL из ledger
        
        Args:
            total_fees_collected: Всего собрано комиссий (реализовано) - legacy режим
            total_funding_earned: Всего получено funding (реализовано) - legacy режим
            current_unrealized_il: Текущий нереализованный IL - legacy режим
            current_hedge_unrealized_pnl: Текущий нереализованный PnL от хеджа - legacy режим
            ledger_reader: Функция для чтения ledger (start_ts, end_ts, types) -> List[LedgerEntry]
            start_ts: Начало периода для realized PnL
            end_ts: Конец периода для realized PnL
            state_snapshot: Снимок состояния для unrealized PnL
        
        Returns:
            PnLSplit с разделением
        """
        try:
            # НОВОЕ: Используем ledger-based расчет если доступен
            if ledger_reader and start_ts is not None and end_ts is not None and state_snapshot:
                try:
                    from pnl_accounting import PnLAccounting
                    accounting = PnLAccounting(ledger_reader=ledger_reader)
                    breakdown = accounting.split_realized_unrealized_pnl(
                        start_ts=start_ts,
                        end_ts=end_ts,
                        state_snapshot=state_snapshot
                    )
                    
                    return PnLSplit(
                        realized_pnl=breakdown.realized_pnl,
                        unrealized_pnl=breakdown.unrealized_pnl,
                        total_pnl=breakdown.total_pnl,
                        realized_fees=breakdown.realized_fees,
                        realized_funding=breakdown.realized_funding,
                        unrealized_il=breakdown.unrealized_il,
                        unrealized_hedge_pnl=breakdown.unrealized_hedge_pnl
                    )
                except Exception as e:
                    logger.warning(f"[PnLSplit] Ошибка ledger-based расчета: {e}, используем legacy режим")
            
            # Legacy режим: используем переданные значения
            realized_fees = total_fees_collected
            realized_funding = total_funding_earned
            realized_pnl = realized_fees + realized_funding
            
            unrealized_il = current_unrealized_il
            unrealized_hedge_pnl = current_hedge_unrealized_pnl
            unrealized_pnl = unrealized_il + unrealized_hedge_pnl
            
            total_pnl = realized_pnl + unrealized_pnl
            
            split = PnLSplit(
                realized_pnl=realized_pnl,
                unrealized_pnl=unrealized_pnl,
                total_pnl=total_pnl,
                realized_fees=realized_fees,
                realized_funding=realized_funding,
                unrealized_il=unrealized_il,
                unrealized_hedge_pnl=unrealized_hedge_pnl
            )
            
            logger.debug(
                f"[PnLSplit] Realized: ${realized_pnl:.2f} (fees: ${realized_fees:.2f}, "
                f"funding: ${realized_funding:.2f}), "
                f"Unrealized: ${unrealized_pnl:.2f} (IL: ${unrealized_il:.2f}, "
                f"hedge: ${unrealized_hedge_pnl:.2f}), "
                f"Total: ${total_pnl:.2f}"
            )
            
            return split
            
        except Exception as e:
            logger.error(f"[PnLSplit] Ошибка разделения PnL: {e}", exc_info=True)
            return PnLSplit(
                realized_pnl=0.0,
                unrealized_pnl=0.0,
                total_pnl=0.0,
                realized_fees=0.0,
                realized_funding=0.0,
                unrealized_il=0.0,
                unrealized_hedge_pnl=0.0
            )





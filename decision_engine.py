"""
Decision Engine - Decision Layer для принятия решений о ребалансировке
Основан на IL + gamma + delta + volatility context, а не на сырой дельте
"""
import logging
import time
from dataclasses import dataclass
from typing import Optional, Tuple, Dict, Any
from enum import Enum

logger = logging.getLogger("decision_engine")


class RebalanceAction(Enum):
    """Типы действий для ребалансировки"""
    NO_ACTION = "no_action"
    PARTIAL_REBALANCE = "partial_rebalance"
    FULL_REBALANCE = "full_rebalance"
    RISK_BLEED = "risk_bleed"  # Постепенное снижение риска без полной ребалансировки
    RANGE_UPDATE = "range_update"  # Обновление LP диапазона


@dataclass
class ILMetrics:
    """Метрики Impermanent Loss"""
    current_il_usd: float
    current_il_pct: float
    il_slope: float  # dIL/dt (скорость изменения IL)
    max_il_per_cycle: float  # Максимальный IL за цикл
    il_budget_remaining: float  # Оставшийся IL budget


@dataclass
class GammaMetrics:
    """Метрики Gamma Exposure"""
    gamma_exposure: float  # Gamma exposure в ASTER
    gamma_pressure: float  # gamma × price_velocity / atr
    price_velocity: float  # Скорость изменения цены
    atr: float  # Average True Range
    market_regime: str  # "trending", "ranging", "volatile"


@dataclass
class DeltaMetrics:
    """Метрики Delta Exposure"""
    lp_delta_aster: float  # Delta exposure LP позиции
    hedge_delta_aster: float  # Delta exposure хеджа
    delta_drift_aster: float  # Разница между LP и hedge (deprecated, используйте absolute_delta_aster)
    delta_drift_usd: float  # Разница в USD (deprecated, используйте absolute_delta_usd)
    safe_delta_band: Tuple[float, float]  # Безопасный диапазон дельты
    # НОВОЕ: Разделение дельт
    absolute_delta_aster: float  # Absolute delta (lp_aster - real_short) - для защиты
    absolute_delta_usd: float  # Absolute delta в USD
    strategy_delta_aster: float  # Strategy delta (target_short - real_short) - для плановых ребалансов
    strategy_delta_usd: float  # Strategy delta в USD
    target_short_aster: float  # Целевой размер шорта (lp_aster * hedge_ratio)


@dataclass
class RiskContext:
    """Контекст риска для принятия решений"""
    volatility: float  # Текущая волатильность
    volatility_trend: str  # "increasing", "decreasing", "stable"
    funding_rate: float  # Текущий funding rate
    position_age_hours: float  # Возраст позиции
    time_in_range_pct: float  # Процент времени в диапазоне
    recent_rebalance_count: int  # Количество ребалансировок за последний период


@dataclass
class Decision:
    """Решение Decision Engine"""
    action: RebalanceAction
    size_aster: float  # Размер ребалансировки в ASTER (0 для no_action)
    urgency: float  # Срочность (0.0 - 1.0)
    reason: str  # Объяснение решения
    risk_cost: float  # Стоимость риска
    confidence: float  # Уверенность в решении (0.0 - 1.0)
    metadata: Dict[str, Any]  # Дополнительные метаданные
    timestamp: float = 0.0  # HARDENING: Время принятия решения для hysteresis
    priority: int = 5  # Приоритет: 1=CRITICAL, 2=RISK, 3=STRATEGIC, 4=DELTA_CONTROL, 5=OPTIMIZATION, 6=NO_ACTION


class DecisionEngine:
    """
    Decision Layer для принятия решений о ребалансировке
    
    Использует IL + gamma + delta + volatility context вместо сырой дельты.
    Не исполняет сделки, а возвращает action + size.
    """
    
    def __init__(
        self,
        il_soft_threshold_pct: float = 0.5,  # Мягкий порог IL (%)
        il_hard_threshold_pct: float = 2.0,  # Жесткий порог IL (%)
        il_slope_threshold: float = 0.01,  # Порог скорости изменения IL (USD/час)
        gamma_pressure_threshold: float = 0.5,  # Порог gamma pressure
        delta_drift_threshold_usd: float = 140.0,  # Порог дельты в USD
        min_rebalance_cooldown_sec: int = 300,  # Минимальный cooldown между ребалансировками
        max_rebalance_per_hour: int = 3,  # Максимум ребалансировок в час
        min_decision_interval_sec: int = 600,  # HARDENING: Минимальный интервал между решениями (10 минут)
        max_actions_per_hour: int = 3  # HARDENING: Максимум действий в час
    ):
        self.il_soft_threshold_pct = il_soft_threshold_pct
        self.il_hard_threshold_pct = il_hard_threshold_pct
        self.il_slope_threshold = il_slope_threshold
        self.gamma_pressure_threshold = gamma_pressure_threshold
        self.delta_drift_threshold_usd = delta_drift_threshold_usd
        self.min_rebalance_cooldown_sec = min_rebalance_cooldown_sec
        self.max_rebalance_per_hour = max_rebalance_per_hour
        self.min_decision_interval_sec = min_decision_interval_sec  # HARDENING
        self.max_actions_per_hour = max_actions_per_hour  # HARDENING
        
        # История ребалансировок для rate limiting
        self.rebalance_history: list = []
        
        # HARDENING: История решений для hysteresis
        self.decision_history: list = []  # [(timestamp, action, size), ...]
        self.last_decision: Optional[Decision] = None
        
        # FINAL: Hysteresis для DELTA_CONTROL (Priority 4)
        self.delta_state: str = "CLEARED"  # "CLEARED" или "BREACHED"
    
    def make_decision(
        self,
        il_metrics: ILMetrics,
        gamma_metrics: GammaMetrics,
        delta_metrics: DeltaMetrics,
        risk_context: RiskContext,
        risk_cost: float,  # Из risk_cost_engine
        current_price: float
    ) -> Decision:
        """
        Принять решение о ребалансировке на основе всех метрик
        
        Args:
            il_metrics: Метрики IL
            gamma_metrics: Метрики Gamma
            delta_metrics: Метрики Delta
            risk_context: Контекст риска
            risk_cost: Стоимость риска из risk_cost_engine
            current_price: Текущая цена
            
        Returns:
            Decision с action и size
        """
        try:
            # Очистка старой истории
            current_time = time.time()
            self.rebalance_history = [
                t for t in self.rebalance_history 
                if current_time - t < 3600  # Последний час
            ]
            
            # HARDENING: Очистка истории решений
            self.decision_history = [
                (ts, act, sz) for ts, act, sz in self.decision_history
                if current_time - ts < 3600  # Последний час
            ]
            
            # Определяем, нужно ли проверять rate limiting (bypass для CRITICAL/RISK)
            # Сначала проверяем приоритетные триггеры без rate limiting
            priority = 6  # По умолчанию NO_ACTION
            bypass_rate_limit = False
            
            # Priority 1 (CRITICAL): IL >= 2.0% ИЛИ absolute_delta >= 2.5×threshold
            absolute_delta_usd = getattr(delta_metrics, 'absolute_delta_usd', delta_metrics.delta_drift_usd)
            absolute_delta_aster = getattr(delta_metrics, 'absolute_delta_aster', delta_metrics.delta_drift_aster)
            critical_threshold = self.delta_drift_threshold_usd * 2.5  # FINAL: Повышен порог с 2× до 2.5× (~350 USD)
            if il_metrics.current_il_pct >= self.il_hard_threshold_pct or absolute_delta_usd >= critical_threshold:
                urgency = min(1.0, il_metrics.current_il_pct / (self.il_hard_threshold_pct * 2))
                decision = Decision(
                    action=RebalanceAction.FULL_REBALANCE,
                    size_aster=absolute_delta_aster,
                    urgency=urgency,
                    reason=f"CRITICAL: IL {il_metrics.current_il_pct:.2f}% >= {self.il_hard_threshold_pct}% OR absolute_delta ${absolute_delta_usd:.2f} >= {critical_threshold:.2f}",
                    risk_cost=risk_cost,
                    confidence=0.9,
                    priority=1,
                    metadata={"il_critical": True, "il_pct": il_metrics.current_il_pct, "absolute_delta_usd": absolute_delta_usd},
                    timestamp=current_time
                )
                bypass_rate_limit = True
                self.last_decision = decision
                self.decision_history.append((current_time, decision.action, decision.size_aster))
                return decision
            
            # Priority 2 (RISK): Gamma pressure > 0.5
            if gamma_metrics.gamma_pressure > self.gamma_pressure_threshold:
                bleed_size = abs(absolute_delta_aster) * 0.3  # 30% от absolute delta
                decision = Decision(
                    action=RebalanceAction.RISK_BLEED,
                    size_aster=bleed_size if absolute_delta_aster > 0 else -bleed_size,
                    urgency=0.5,
                    reason=f"RISK: Gamma pressure {gamma_metrics.gamma_pressure:.3f} > {self.gamma_pressure_threshold}",
                    risk_cost=risk_cost,
                    confidence=0.8,
                    priority=2,
                    metadata={"gamma_pressure": gamma_metrics.gamma_pressure, "market_regime": gamma_metrics.market_regime},
                    timestamp=current_time
                )
                bypass_rate_limit = True
                self.last_decision = decision
                self.decision_history.append((current_time, decision.action, decision.size_aster))
                return decision
            
            # Rate limiting проверяется только для приоритетов 3-5
            if not bypass_rate_limit:
                actions_last_hour = len([d for d in self.decision_history if d[1] != RebalanceAction.NO_ACTION])
                if actions_last_hour >= self.max_actions_per_hour:
                    return Decision(
                        action=RebalanceAction.NO_ACTION,
                        size_aster=0.0,
                        urgency=0.0,
                        reason=f"Action budget exceeded: {actions_last_hour} actions in last hour (max: {self.max_actions_per_hour})",
                        risk_cost=risk_cost,
                        confidence=1.0,
                        priority=6,
                        metadata={"action_budget_exceeded": True, "actions_last_hour": actions_last_hour},
                        timestamp=current_time
                    )
                
                if len(self.rebalance_history) >= self.max_rebalance_per_hour:
                    decision = Decision(
                        action=RebalanceAction.NO_ACTION,
                        size_aster=0.0,
                        urgency=0.0,
                        reason=f"Rate limit: {len(self.rebalance_history)} rebalances in last hour",
                        risk_cost=risk_cost,
                        confidence=1.0,
                        priority=6,
                        metadata={"rate_limited": True},
                        timestamp=current_time
                    )
                    self.last_decision = decision
                    return decision
                
                if self.rebalance_history:
                    time_since_last = current_time - self.rebalance_history[-1]
                    if time_since_last < self.min_rebalance_cooldown_sec:
                        cooldown_remaining = self.min_rebalance_cooldown_sec - time_since_last
                        decision = Decision(
                            action=RebalanceAction.NO_ACTION,
                            size_aster=0.0,
                            urgency=0.0,
                            reason=f"Cooldown active: {cooldown_remaining:.0f}s remaining",
                            risk_cost=risk_cost,
                            confidence=1.0,
                            priority=6,
                            metadata={"cooldown_remaining": cooldown_remaining},
                            timestamp=current_time
                        )
                        self.last_decision = decision
                        return decision
            
            # Priority 3 (STRATEGIC): IL >= 0.5% AND il_slope > 0.01
            strategy_delta_aster = getattr(delta_metrics, 'strategy_delta_aster', delta_metrics.delta_drift_aster)
            if il_metrics.current_il_pct >= self.il_soft_threshold_pct and il_metrics.il_slope > self.il_slope_threshold:
                decision = Decision(
                    action=RebalanceAction.PARTIAL_REBALANCE,
                    size_aster=strategy_delta_aster * 0.7,  # 70% от strategy delta
                    urgency=0.7,
                    reason=f"STRATEGIC: IL {il_metrics.current_il_pct:.2f}% >= {self.il_soft_threshold_pct}% AND il_slope {il_metrics.il_slope:.4f} > {self.il_slope_threshold}",
                    risk_cost=risk_cost,
                    confidence=0.75,
                    priority=3,
                    metadata={"il_pct": il_metrics.current_il_pct, "il_slope": il_metrics.il_slope},
                    timestamp=current_time
                )
                self.last_decision = decision
                self.decision_history.append((current_time, decision.action, decision.size_aster))
                return decision
            
            # Priority 4 (DELTA_CONTROL): strategy_delta >= threshold с hysteresis
            strategy_delta_usd = getattr(delta_metrics, 'strategy_delta_usd', delta_metrics.delta_drift_usd)
            strategy_delta_aster = getattr(delta_metrics, 'strategy_delta_aster', delta_metrics.delta_drift_aster)
            
            # FINAL: Hysteresis для DELTA_CONTROL
            DELTA_TRIGGER = self.delta_drift_threshold_usd  # 140 USD
            DELTA_RESET = self.delta_drift_threshold_usd * (100.0 / 140.0)  # ~100 USD (100/140 от threshold)
            
            # Обновляем состояние hysteresis
            if strategy_delta_usd >= DELTA_TRIGGER:
                self.delta_state = "BREACHED"
            elif strategy_delta_usd <= DELTA_RESET:
                self.delta_state = "CLEARED"
            
            # Ребаланс разрешён только если delta_state == BREACHED
            if self.delta_state == "BREACHED" and strategy_delta_usd >= DELTA_TRIGGER:
                # FINAL: Уменьшены размеры PARTIAL (high vol → 35%, normal → 50%)
                if risk_context.volatility > 0.1:
                    action = RebalanceAction.PARTIAL_REBALANCE
                    size_multiplier = 0.35  # FINAL: было 0.60
                    reason = f"DELTA_CONTROL: strategy_delta ${strategy_delta_usd:.2f} >= {DELTA_TRIGGER}, high volatility: partial 35%"
                else:
                    action = RebalanceAction.PARTIAL_REBALANCE
                    size_multiplier = 0.50  # FINAL: было 1.0 (FULL), теперь PARTIAL 50%
                    reason = f"DELTA_CONTROL: strategy_delta ${strategy_delta_usd:.2f} >= {DELTA_TRIGGER}, normal volatility: partial 50%"
                
                urgency = min(0.8, strategy_delta_usd / (self.delta_drift_threshold_usd * 2))
                decision = Decision(
                    action=action,
                    size_aster=strategy_delta_aster * size_multiplier,
                    urgency=urgency,
                    reason=reason,
                    risk_cost=risk_cost,
                    confidence=0.7,
                    priority=4,
                    metadata={"strategy_delta_usd": strategy_delta_usd, "volatility": risk_context.volatility, "delta_state": self.delta_state},
                    timestamp=current_time
                )
                self.last_decision = decision
                self.decision_history.append((current_time, decision.action, decision.size_aster))
                return decision
            
            # Priority 5 (OPTIMIZATION): IL >= 0.4% AND strategy_delta < 0.5×threshold
            if il_metrics.current_il_pct >= (self.il_soft_threshold_pct * 0.8) and strategy_delta_usd < (self.delta_drift_threshold_usd * 0.5):
                decision = Decision(
                    action=RebalanceAction.RANGE_UPDATE,
                    size_aster=0.0,
                    urgency=0.4,
                    reason=f"OPTIMIZATION: IL {il_metrics.current_il_pct:.2f}% >= {self.il_soft_threshold_pct * 0.8}% AND strategy_delta ${strategy_delta_usd:.2f} < {self.delta_drift_threshold_usd * 0.5}",
                    risk_cost=risk_cost,
                    confidence=0.6,
                    priority=5,
                    metadata={"il_pct": il_metrics.current_il_pct, "strategy_delta_usd": strategy_delta_usd},
                    timestamp=current_time
                )
                self.last_decision = decision
                self.decision_history.append((current_time, decision.action, decision.size_aster))
                return decision
            
            # Priority 6 (NO_ACTION): Все метрики в допустимых диапазонах
            decision = Decision(
                action=RebalanceAction.NO_ACTION,
                size_aster=0.0,
                urgency=0.0,
                reason="All metrics within acceptable ranges",
                risk_cost=risk_cost,
                confidence=0.9,
                priority=6,
                metadata={
                    "il_pct": il_metrics.current_il_pct,
                    "absolute_delta_usd": absolute_delta_usd,
                    "strategy_delta_usd": strategy_delta_usd,
                    "gamma_pressure": gamma_metrics.gamma_pressure
                },
                timestamp=current_time
            )
            
            # HARDENING: Сохраняем решение в историю
            self.last_decision = decision
            self.decision_history.append((current_time, decision.action, decision.size_aster))
            
            return decision
            
        except Exception as e:
            logger.error(f"[DecisionEngine] Error making decision: {e}", exc_info=True)
            # В случае ошибки - безопасное решение: no_action
            current_time = time.time()
            decision = Decision(
                action=RebalanceAction.NO_ACTION,
                size_aster=0.0,
                urgency=0.0,
                reason=f"Error in decision engine: {e}",
                risk_cost=risk_cost,
                confidence=0.0,
                metadata={"error": str(e)},
                timestamp=current_time
            )
            self.last_decision = decision
            return decision
    
    def _propose_action(
        self,
        il_metrics: ILMetrics,
        gamma_metrics: GammaMetrics,
        delta_metrics: DeltaMetrics,
        risk_context: RiskContext
    ) -> RebalanceAction:
        """
        HARDENING: Предложить действие без проверки hysteresis (для внутреннего использования)
        ОБНОВЛЕНО: Использует новую логику absolute_delta / strategy_delta
        """
        absolute_delta_usd = getattr(delta_metrics, 'absolute_delta_usd', delta_metrics.delta_drift_usd)
        strategy_delta_usd = getattr(delta_metrics, 'strategy_delta_usd', delta_metrics.delta_drift_usd)
        
        # Priority 1 (CRITICAL): IL >= 2.0% ИЛИ absolute_delta >= 2.5×threshold (FINAL: обновлено)
        critical_threshold = self.delta_drift_threshold_usd * 2.5  # FINAL: Повышен порог с 2× до 2.5× (~350 USD)
        if il_metrics.current_il_pct >= self.il_hard_threshold_pct or absolute_delta_usd >= critical_threshold:
            return RebalanceAction.FULL_REBALANCE
        
        # Priority 2 (RISK): Gamma pressure > 0.5
        if gamma_metrics.gamma_pressure > self.gamma_pressure_threshold:
            return RebalanceAction.RISK_BLEED
        
        # Priority 3 (STRATEGIC): IL >= 0.5% AND il_slope > 0.01
        if (il_metrics.current_il_pct >= self.il_soft_threshold_pct and 
            il_metrics.il_slope > self.il_slope_threshold):
            return RebalanceAction.PARTIAL_REBALANCE
        
        # Priority 4 (DELTA_CONTROL): strategy_delta >= threshold (FINAL: обновлено - используется только PARTIAL)
        DELTA_TRIGGER = self.delta_drift_threshold_usd  # 140 USD
        if strategy_delta_usd >= DELTA_TRIGGER:
            # FINAL: Всегда PARTIAL, размер зависит от волатильности (high vol → 35%, normal → 50%)
            return RebalanceAction.PARTIAL_REBALANCE
        
        # Priority 5 (OPTIMIZATION): IL >= 0.4% AND strategy_delta < 0.5×threshold
        if (il_metrics.current_il_pct >= self.il_soft_threshold_pct * 0.8 and
            strategy_delta_usd < self.delta_drift_threshold_usd * 0.5):
            return RebalanceAction.RANGE_UPDATE
        
        return RebalanceAction.NO_ACTION
    
    def record_rebalance(self):
        """Записать выполненную ребалансировку"""
        self.rebalance_history.append(time.time())
    
    def get_rebalance_stats(self) -> Dict[str, Any]:
        """Получить статистику ребалансировок"""
        current_time = time.time()
        recent = [t for t in self.rebalance_history if current_time - t < 3600]
        return {
            "rebalances_last_hour": len(recent),
            "time_since_last": current_time - recent[-1] if recent else None,
            "cooldown_remaining": max(0, self.min_rebalance_cooldown_sec - (current_time - recent[-1])) if recent else 0
        }


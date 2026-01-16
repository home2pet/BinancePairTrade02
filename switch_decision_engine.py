"""
Switch Decision Engine: Anti-churn система переключения кандидатов

Предотвращает постоянное переключение между кандидатами и обеспечивает
переключение только когда net benefit превышает switching costs с safety margins.
"""

import logging
import time
from dataclasses import dataclass
from typing import Optional, Dict, Any
from enum import Enum

from universe_builder import Candidate
from strategy_controller import StrategyState

logger = logging.getLogger("switch_decision_engine")


class SwitchReason(Enum):
    """Причины разрешения/блокировки переключения"""
    ALLOWED = "allowed"
    HARD_GATE_FAILED = "hard_gate_failed"  # delta <= SwitchCost * safety
    COOLDOWN_ACTIVE = "cooldown_active"
    PERSISTENCE_NOT_MET = "persistence_not_met"
    HYSTERESIS_FAILED = "hysteresis_failed"  # относительное улучшение < min
    STRESS_BLOCKED = "stress_blocked"  # режим стресса или FSM != NORMAL
    SAME_CANDIDATE = "same_candidate"  # текущий и новый кандидат совпадают


@dataclass
class SwitchDecision:
    """Решение о переключении кандидата"""
    allowed: bool
    reason: SwitchReason
    delta_expected_net_pnl: float  # E_new - E_cur
    switch_cost: float
    safety_multiplier: float
    cooldown_remaining_sec: int
    persistence_ok: bool
    min_improvement_ok: bool
    stress_blocked: bool
    metadata: Dict[str, Any] = None
    
    def __post_init__(self):
        if self.metadata is None:
            self.metadata = {}


class SwitchCostEstimator:
    """
    Оценщик затрат на переключение кандидата.
    
    Вычисляет switch_cost как сумму:
    - LP exit costs: gas + protocol fees + slippage/impact
    - LP entry costs: gas + protocol fees + slippage/impact
    - Hedge close costs: fees + slippage
    - Hedge open costs: fees + slippage
    - Optional latency penalty
    """
    
    def __init__(
        self,
        lp_exit_gas_cost_usd: Optional[float] = None,  # НОВОЕ: Опционально, будет получено из RollingCostModel
        lp_entry_gas_cost_usd: Optional[float] = None,  # НОВОЕ: Опционально
        lp_slippage_bps: Optional[float] = None,  # НОВОЕ: Опционально
        hedge_close_fee_bps: Optional[float] = None,  # НОВОЕ: Опционально
        hedge_open_fee_bps: Optional[float] = None,  # НОВОЕ: Опционально
        hedge_slippage_bps: Optional[float] = None,  # НОВОЕ: Опционально
        latency_penalty_bps: float = 5.0,  # 0.05% latency penalty (опционально)
        bnb_price_usd: Optional[float] = None,  # НОВОЕ: Опционально
        rolling_cost_model: Optional[Any] = None,  # НОВОЕ: RollingCostModel для эмпирических данных
        bnb_price_oracle: Optional[Any] = None  # НОВОЕ: BNB price oracle
    ):
        self.rolling_cost_model = rolling_cost_model
        self.bnb_price_oracle = bnb_price_oracle
        
        # НОВОЕ: Получаем затраты из RollingCostModel если доступен
        if rolling_cost_model:
            try:
                metrics = rolling_cost_model.get_cost_metrics()
                if metrics.data_source == "empirical":
                    # Используем эмпирические данные
                    if hedge_close_fee_bps is None:
                        hedge_close_fee_bps = metrics.hedge_fee_bps
                    if hedge_open_fee_bps is None:
                        hedge_open_fee_bps = metrics.hedge_fee_bps
                    if hedge_slippage_bps is None:
                        hedge_slippage_bps = metrics.hedge_slippage_bps
                    if lp_exit_gas_cost_usd is None or lp_entry_gas_cost_usd is None:
                        gas_cost = metrics.gas_cost_usd
                        if lp_exit_gas_cost_usd is None:
                            lp_exit_gas_cost_usd = gas_cost
                        if lp_entry_gas_cost_usd is None:
                            lp_entry_gas_cost_usd = gas_cost
                    logger.debug(
                        f"[SwitchCostEstimator] Используются эмпирические затраты из RollingCostModel"
                    )
            except Exception as e:
                logger.warning(f"[SwitchCostEstimator] Ошибка получения затрат из RollingCostModel: {e}, используем fallback")
        
        # НОВОЕ: Получаем BNB price из oracle если доступен
        if bnb_price_oracle:
            try:
                bnb_price_usd = bnb_price_oracle.get_bnb_usd_price()
            except Exception as e:
                logger.warning(f"[SwitchCostEstimator] Ошибка получения BNB price: {e}, используем fallback")
        
        # Fallback к переданным значениям или консервативным по умолчанию
        self.lp_exit_gas_cost_usd = lp_exit_gas_cost_usd if lp_exit_gas_cost_usd is not None else 5.0
        self.lp_entry_gas_cost_usd = lp_entry_gas_cost_usd if lp_entry_gas_cost_usd is not None else 5.0
        self.lp_slippage_bps = lp_slippage_bps if lp_slippage_bps is not None else 20.0  # 0.2% slippage
        self.hedge_close_fee_bps = hedge_close_fee_bps if hedge_close_fee_bps is not None else 3.5  # 0.035% Hyperliquid fee
        self.hedge_open_fee_bps = hedge_open_fee_bps if hedge_open_fee_bps is not None else 3.5
        self.hedge_slippage_bps = hedge_slippage_bps if hedge_slippage_bps is not None else 10.0  # 0.1% slippage
        self.latency_penalty_bps = latency_penalty_bps
        self.bnb_price_usd = bnb_price_usd if bnb_price_usd is not None else 600.0
    
    def estimate_switch_cost(
        self,
        current_candidate: Candidate,
        new_candidate: Candidate,
        position_size_usd: float
    ) -> float:
        """
        Оценить затраты на переключение.
        
        Args:
            current_candidate: Текущий кандидат
            new_candidate: Новый кандидат
            position_size_usd: Размер позиции в USD
        
        Returns:
            Общая стоимость переключения в USD
        """
        total_cost = 0.0
        
        # 1. LP exit costs (выход из текущего пула)
        lp_exit_gas = self.lp_exit_gas_cost_usd
        lp_exit_slippage = position_size_usd * (self.lp_slippage_bps / 10000.0)
        total_cost += lp_exit_gas + lp_exit_slippage
        
        # 2. LP entry costs (вход в новый пул)
        lp_entry_gas = self.lp_entry_gas_cost_usd
        lp_entry_slippage = position_size_usd * (self.lp_slippage_bps / 10000.0)
        total_cost += lp_entry_gas + lp_entry_slippage
        
        # 3. Hedge close costs (закрытие хеджа для текущего пула)
        hedge_close_fee = position_size_usd * (self.hedge_close_fee_bps / 10000.0)
        hedge_close_slippage = position_size_usd * (self.hedge_slippage_bps / 10000.0)
        total_cost += hedge_close_fee + hedge_close_slippage
        
        # 4. Hedge open costs (открытие хеджа для нового пула)
        hedge_open_fee = position_size_usd * (self.hedge_open_fee_bps / 10000.0)
        hedge_open_slippage = position_size_usd * (self.hedge_slippage_bps / 10000.0)
        total_cost += hedge_open_fee + hedge_open_slippage
        
        # 5. Optional latency penalty
        latency_penalty = position_size_usd * (self.latency_penalty_bps / 10000.0)
        total_cost += latency_penalty
        
        logger.debug(
            f"[SwitchCost] Оценка затрат на переключение: "
            f"position_size=${position_size_usd:.2f}, "
            f"total_cost=${total_cost:.2f}"
        )
        
        return total_cost


class SwitchDecisionEngine:
    """
    Движок принятия решений о переключении кандидатов.
    
    Реализует правила:
    1) Hard gate: (E_new - E_cur) > SwitchCost * safety_multiplier
    2) Cooldown: запрет переключений после последнего переключения
    3) Persistence: новый кандидат должен оставаться лучшим N циклов или T часов
    4) Hysteresis: минимальное относительное улучшение
    5) Stress regime block: блокировка в стрессовых режимах
    """
    
    def __init__(
        self,
        switch_cooldown_sec: int = 12 * 3600,  # 12 часов
        min_relative_improvement: float = 0.15,  # 15% относительного улучшения
        persistence_cycles: int = 2,  # N последовательных циклов
        persistence_hours: float = 6.0,  # ИЛИ T часов
        safety_multiplier_normal: float = 1.5,
        safety_multiplier_stress: float = 2.0,
        block_switch_in_stress: bool = True,
        cost_estimator: Optional[SwitchCostEstimator] = None
    ):
        self.switch_cooldown_sec = switch_cooldown_sec
        self.min_relative_improvement = min_relative_improvement
        self.persistence_cycles = persistence_cycles
        self.persistence_hours = persistence_hours
        self.safety_multiplier_normal = safety_multiplier_normal
        self.safety_multiplier_stress = safety_multiplier_stress
        self.block_switch_in_stress = block_switch_in_stress
        self.cost_estimator = cost_estimator or SwitchCostEstimator()
    
    def decide(
        self,
        current_candidate_id: Optional[str],
        new_candidate: Candidate,
        expected_net_pnl_current: float,
        expected_net_pnl_new: float,
        position_size_usd: float,
        regime: str,  # 'trend', 'range', 'transition', etc.
        fsm_state: StrategyState,
        last_switch_timestamp: Optional[float],
        candidate_best_since_timestamp: Optional[float],
        consecutive_best_counter: int = 0,
        current_time: Optional[float] = None
    ) -> SwitchDecision:
        """
        Принять решение о переключении кандидата.
        
        Args:
            current_candidate_id: ID текущего кандидата (pool_address)
            new_candidate: Новый кандидат
            expected_net_pnl_current: Ожидаемый чистый PnL текущего кандидата
            expected_net_pnl_new: Ожидаемый чистый PnL нового кандидата
            position_size_usd: Размер позиции в USD
            regime: Рыночный режим (из RegimeDetector)
            fsm_state: Состояние FSM
            last_switch_timestamp: Время последнего переключения (Unix timestamp)
            candidate_best_since_timestamp: Время, когда кандидат стал лучшим (Unix timestamp)
            consecutive_best_counter: Счетчик последовательных циклов, когда кандидат лучший
            current_time: Текущее время (Unix timestamp), если None - используется time.time()
        
        Returns:
            SwitchDecision с решением и деталями
        """
        if current_time is None:
            current_time = time.time()
        
        new_candidate_id = new_candidate.pool_address
        delta_expected_net_pnl = expected_net_pnl_new - expected_net_pnl_current
        
        # Инициализация результата
        decision = SwitchDecision(
            allowed=False,
            reason=SwitchReason.ALLOWED,
            delta_expected_net_pnl=delta_expected_net_pnl,
            switch_cost=0.0,
            safety_multiplier=self.safety_multiplier_normal,
            cooldown_remaining_sec=0,
            persistence_ok=False,
            min_improvement_ok=False,
            stress_blocked=False
        )
        
        # Правило 0: Если кандидаты совпадают, переключение не требуется
        if current_candidate_id is not None and current_candidate_id == new_candidate_id:
            decision.reason = SwitchReason.SAME_CANDIDATE
            decision.metadata['same_candidate'] = True
            return decision
        
        # Правило 5: Stress regime block
        is_stress_regime = regime in ['breakout_bullish', 'breakout_bearish', 'volatile']  # Упрощенно
        is_fsm_stress = fsm_state != StrategyState.NORMAL
        
        if self.block_switch_in_stress and (is_stress_regime or is_fsm_stress):
            decision.reason = SwitchReason.STRESS_BLOCKED
            decision.stress_blocked = True
            decision.metadata['regime'] = regime
            decision.metadata['fsm_state'] = fsm_state.value
            return decision
        
        # Определяем safety_multiplier
        if is_stress_regime or is_fsm_stress:
            safety_multiplier = self.safety_multiplier_stress
        else:
            safety_multiplier = self.safety_multiplier_normal
        
        decision.safety_multiplier = safety_multiplier
        
        # Правило 2: Cooldown check
        if last_switch_timestamp is not None:
            time_since_switch = current_time - last_switch_timestamp
            cooldown_remaining = max(0, self.switch_cooldown_sec - time_since_switch)
            
            if cooldown_remaining > 0:
                decision.reason = SwitchReason.COOLDOWN_ACTIVE
                decision.cooldown_remaining_sec = int(cooldown_remaining)
                decision.metadata['time_since_switch_sec'] = time_since_switch
                return decision
        
        # Правило 3: Persistence requirement
        persistence_ok = False
        
        if candidate_best_since_timestamp is not None:
            time_best_hours = (current_time - candidate_best_since_timestamp) / 3600.0
            if time_best_hours >= self.persistence_hours:
                persistence_ok = True
        
        if consecutive_best_counter >= self.persistence_cycles:
            persistence_ok = True
        
        decision.persistence_ok = persistence_ok
        
        if not persistence_ok:
            decision.reason = SwitchReason.PERSISTENCE_NOT_MET
            decision.metadata['consecutive_best_counter'] = consecutive_best_counter
            decision.metadata['candidate_best_since_timestamp'] = candidate_best_since_timestamp
            return decision
        
        # Правило 4: Hysteresis / minimum relative improvement
        eps = 1e-6
        abs_current = abs(expected_net_pnl_current)
        denominator = max(abs_current, eps)
        relative_improvement = delta_expected_net_pnl / denominator
        
        decision.min_improvement_ok = relative_improvement >= self.min_relative_improvement
        decision.metadata['relative_improvement'] = relative_improvement
        
        if not decision.min_improvement_ok:
            decision.reason = SwitchReason.HYSTERESIS_FAILED
            decision.metadata['min_required'] = self.min_relative_improvement
            return decision
        
        # Правило 1: Hard gate - (E_new - E_cur) > SwitchCost * safety_multiplier
        # Для оценки switch_cost нужен current_candidate, используем упрощенную оценку
        switch_cost = self.cost_estimator.estimate_switch_cost(
            current_candidate=None,  # Упрощенно
            new_candidate=new_candidate,
            position_size_usd=position_size_usd
        )
        
        decision.switch_cost = switch_cost
        min_required_delta = switch_cost * safety_multiplier
        
        if delta_expected_net_pnl <= min_required_delta:
            decision.reason = SwitchReason.HARD_GATE_FAILED
            decision.metadata['min_required_delta'] = min_required_delta
            return decision
        
        # Все проверки пройдены
        decision.allowed = True
        decision.reason = SwitchReason.ALLOWED
        decision.metadata['delta_expected_net_pnl'] = delta_expected_net_pnl
        decision.metadata['switch_cost'] = switch_cost
        decision.metadata['safety_multiplier'] = safety_multiplier
        decision.metadata['min_required_delta'] = min_required_delta
        
        return decision


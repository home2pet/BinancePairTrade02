"""
Strategy Controller FSM: Конечный автомат состояний стратегии

Состояния:
NORMAL → WARN → DEGRADED → SAFE_MODE → PAUSED → RECOVERY_CANDIDATE → RECOVERED → NORMAL
"""

import logging
from dataclasses import dataclass
from typing import Optional, Dict, Any
from enum import Enum
from datetime import datetime

from strategy_health import HealthSignal
from fast_edge_decay import DecaySignal

logger = logging.getLogger("strategy_controller")


class StrategyState(Enum):
    """Состояния стратегии"""
    NORMAL = "normal"  # Нормальная работа
    WARN = "warn"  # Предупреждение, снижение капитала
    DEGRADED = "degraded"  # Деградация, тяжелое снижение
    SAFE_MODE = "safe_mode"  # Безопасный режим, закрытие LP, нейтрализация hedge
    PAUSED = "paused"  # Пауза, мониторинг только
    RECOVERY_CANDIDATE = "recovery_candidate"  # Кандидат на восстановление
    RECOVERED = "recovered"  # Восстановлен, постепенный возврат


@dataclass
class StateTransition:
    """Переход состояния"""
    from_state: StrategyState
    to_state: StrategyState
    reason: str
    timestamp: str
    metadata: Dict[str, Any]


class StrategyControllerFSM:
    """
    Конечный автомат для управления состоянием стратегии.
    
    Переходы основаны на:
    - HealthSignal от StrategyHealthMonitor
    - DecaySignal от FastEdgeDecayDetector
    - Drawdown
    """
    
    def __init__(
        self,
        initial_state: StrategyState = StrategyState.NORMAL
    ):
        self.current_state = initial_state
        self.transition_history: list[StateTransition] = []
        self.state_entered_at: Optional[datetime] = None
        
        logger.info(f"[StrategyController] Инициализирован в состоянии {initial_state.value}")
    
    def update_state(
        self,
        health_signal: HealthSignal,
        decay_signal: DecaySignal,
        drawdown_pct: float,
        edge_score: float
    ) -> Optional[StateTransition]:
        """
        Обновить состояние на основе сигналов.
        
        Returns:
            StateTransition если произошел переход, иначе None
        """
        new_state = self._determine_next_state(
            health_signal=health_signal,
            decay_signal=decay_signal,
            drawdown_pct=drawdown_pct,
            edge_score=edge_score
        )
        
        if new_state != self.current_state:
            transition = StateTransition(
                from_state=self.current_state,
                to_state=new_state,
                reason=self._get_transition_reason(health_signal, decay_signal, drawdown_pct),
                timestamp=datetime.utcnow().isoformat(),
                metadata={
                    'health_signal': health_signal.value,
                    'decay_signal': decay_signal.value,
                    'drawdown_pct': drawdown_pct,
                    'edge_score': edge_score
                }
            )
            
            self.transition_history.append(transition)
            self.current_state = new_state
            self.state_entered_at = datetime.utcnow()
            
            logger.warning(
                f"[StrategyController] Переход: {transition.from_state.value} → {transition.to_state.value}, "
                f"причина: {transition.reason}"
            )
            
            return transition
        
        return None
    
    def _determine_next_state(
        self,
        health_signal: HealthSignal,
        decay_signal: DecaySignal,
        drawdown_pct: float,
        edge_score: float
    ) -> StrategyState:
        """Определить следующее состояние на основе сигналов"""
        current = self.current_state
        
        # Переходы из NORMAL
        if current == StrategyState.NORMAL:
            if decay_signal == DecaySignal.HARD_STOP or health_signal == HealthSignal.BROKEN:
                return StrategyState.SAFE_MODE
            elif decay_signal == DecaySignal.EARLY_WARNING or health_signal == HealthSignal.WARN:
                return StrategyState.WARN
        
        # Переходы из WARN
        elif current == StrategyState.WARN:
            if decay_signal == DecaySignal.HARD_STOP or health_signal == HealthSignal.BROKEN:
                return StrategyState.SAFE_MODE
            elif health_signal == HealthSignal.DEGRADED:
                return StrategyState.DEGRADED
            elif health_signal == HealthSignal.HEALTHY and decay_signal == DecaySignal.CLEAR:
                return StrategyState.NORMAL
        
        # Переходы из DEGRADED
        elif current == StrategyState.DEGRADED:
            if decay_signal == DecaySignal.HARD_STOP or health_signal == HealthSignal.BROKEN:
                return StrategyState.SAFE_MODE
            elif health_signal == HealthSignal.WARN:
                return StrategyState.WARN
            elif health_signal == HealthSignal.HEALTHY and decay_signal == DecaySignal.CLEAR:
                return StrategyState.RECOVERY_CANDIDATE
        
        # Переходы из SAFE_MODE
        elif current == StrategyState.SAFE_MODE:
            if health_signal == HealthSignal.HEALTHY and decay_signal == DecaySignal.CLEAR and edge_score > 0:
                return StrategyState.RECOVERY_CANDIDATE
            # SAFE_MODE может перейти в PAUSED если проблемы критичны
            if drawdown_pct > 0.20:  # 20% просадка
                return StrategyState.PAUSED
        
        # Переходы из PAUSED
        elif current == StrategyState.PAUSED:
            # PAUSED требует ручного вмешательства или нового профиля
            # Может перейти в RECOVERY_CANDIDATE только после валидации нового профиля
            pass
        
        # Переходы из RECOVERY_CANDIDATE
        elif current == StrategyState.RECOVERY_CANDIDATE:
            # Требуется несколько подтверждений стабильности
            if health_signal == HealthSignal.HEALTHY and decay_signal == DecaySignal.CLEAR:
                # Проверяем стабильность (минимум 1 час в RECOVERY_CANDIDATE)
                if self.state_entered_at:
                    hours_in_state = (datetime.utcnow() - self.state_entered_at).total_seconds() / 3600
                    if hours_in_state >= 1.0:
                        return StrategyState.RECOVERED
        
        # Переходы из RECOVERED
        elif current == StrategyState.RECOVERED:
            if health_signal == HealthSignal.HEALTHY and decay_signal == DecaySignal.CLEAR:
                # Постепенный возврат к NORMAL (минимум 6 часов стабильности)
                if self.state_entered_at:
                    hours_in_state = (datetime.utcnow() - self.state_entered_at).total_seconds() / 3600
                    if hours_in_state >= 6.0:
                        return StrategyState.NORMAL
            elif health_signal == HealthSignal.WARN or decay_signal == DecaySignal.EARLY_WARNING:
                return StrategyState.WARN
        
        # По умолчанию остаемся в текущем состоянии
        return current
    
    def _get_transition_reason(
        self,
        health_signal: HealthSignal,
        decay_signal: DecaySignal,
        drawdown_pct: float
    ) -> str:
        """Получить причину перехода"""
        reasons = []
        
        if health_signal == HealthSignal.BROKEN:
            reasons.append("HealthSignal.BROKEN")
        if decay_signal == DecaySignal.HARD_STOP:
            reasons.append("DecaySignal.HARD_STOP")
        if drawdown_pct > 0.15:
            reasons.append(f"Drawdown {drawdown_pct:.2%}")
        
        if not reasons:
            if health_signal == HealthSignal.WARN:
                reasons.append("HealthSignal.WARN")
            if decay_signal == DecaySignal.EARLY_WARNING:
                reasons.append("DecaySignal.EARLY_WARNING")
            if health_signal == HealthSignal.HEALTHY:
                reasons.append("HealthSignal.HEALTHY")
            if decay_signal == DecaySignal.CLEAR:
                reasons.append("DecaySignal.CLEAR")
        
        return ", ".join(reasons) if reasons else "Unknown"
    
    def get_allowed_actions(self) -> Dict[str, bool]:
        """
        Получить разрешенные действия для текущего состояния.
        
        Returns:
            Словарь с флагами разрешенных действий
        """
        state = self.current_state
        
        if state == StrategyState.NORMAL:
            return {
                'can_trade': True,
                'can_rebalance': True,
                'can_switch_pool': True,
                'can_open_lp': True,
                'can_open_hedge': True,
                'capital_multiplier': 1.0
            }
        
        elif state == StrategyState.WARN:
            return {
                'can_trade': True,
                'can_rebalance': True,
                'can_switch_pool': False,  # Не переключаем пулы при предупреждении
                'can_open_lp': True,
                'can_open_hedge': True,
                'capital_multiplier': 0.7  # Снижаем капитал на 30% (было 0.5 = 50%)
            }
        
        elif state == StrategyState.DEGRADED:
            return {
                'can_trade': True,
                'can_rebalance': True,
                'can_switch_pool': False,
                'can_open_lp': False,  # Не открываем новые LP
                'can_open_hedge': True,  # Можем хеджировать существующие
                'capital_multiplier': 0.25  # Снижаем капитал на 75%
            }
        
        elif state == StrategyState.SAFE_MODE:
            return {
                'can_trade': False,
                'can_rebalance': False,
                'can_switch_pool': False,
                'can_open_lp': False,
                'can_open_hedge': False,  # Закрываем hedge тоже
                'capital_multiplier': 0.0
            }
        
        elif state == StrategyState.PAUSED:
            return {
                'can_trade': False,
                'can_rebalance': False,
                'can_switch_pool': False,
                'can_open_lp': False,
                'can_open_hedge': False,
                'capital_multiplier': 0.0
            }
        
        elif state == StrategyState.RECOVERY_CANDIDATE:
            return {
                'can_trade': False,  # Еще не торгуем
                'can_rebalance': False,
                'can_switch_pool': False,
                'can_open_lp': False,
                'can_open_hedge': False,
                'capital_multiplier': 0.0
            }
        
        elif state == StrategyState.RECOVERED:
            return {
                'can_trade': True,
                'can_rebalance': True,
                'can_switch_pool': False,  # Не переключаем пока
                'can_open_lp': True,
                'can_open_hedge': True,
                'capital_multiplier': 0.5  # Начинаем с 50% капитала
            }
        
        # По умолчанию запрещаем все
        return {
            'can_trade': False,
            'can_rebalance': False,
            'can_switch_pool': False,
            'can_open_lp': False,
            'can_open_hedge': False,
            'capital_multiplier': 0.0
        }
    
    def get_current_state(self) -> StrategyState:
        """Получить текущее состояние"""
        return self.current_state


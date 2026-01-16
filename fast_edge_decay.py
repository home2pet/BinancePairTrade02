"""
Fast Edge Decay Detector: Быстрое обнаружение исчезновения edge

Два слоя:
1. Early Warning: 2 из 3 условий
2. Hard Stop: Любое критическое условие
"""

import logging
from dataclasses import dataclass
from typing import Optional, List
from enum import Enum
from datetime import datetime, timedelta

from strategy_health import HealthSignal

logger = logging.getLogger("fast_edge_decay")


class DecaySignal(Enum):
    """Сигнал decay"""
    CLEAR = "clear"  # Edge в норме
    EARLY_WARNING = "early_warning"  # Раннее предупреждение
    HARD_STOP = "hard_stop"  # Критическая остановка


@dataclass
class DecayMetrics:
    """Метрики decay"""
    signal: DecaySignal
    edge_score: float
    edge_score_below_warn: bool
    edge_score_below_exit: bool
    fees_ratio: float  # realized / expected
    cost_ratio: float  # costs / gross_pnl
    drawdown_pct: float
    hours_below_exit: float  # Часов ниже exit threshold
    timestamp: str


class FastEdgeDecayDetector:
    """
    Детектор быстрого исчезновения edge.
    
    Early Warning (2 из 3):
    - EdgeScore < T_warn
    - realized_fees / expected_fees < 0.7
    - costs / gross_pnl > C_cost
    
    Hard Stop (любое):
    - EdgeScore < T_exit для >= 24h
    - Drawdown breach
    - Rebalance storm + negative net PnL
    """
    
    def __init__(
        self,
        warn_threshold: float = -0.3,  # T_warn (было -0.5)
        exit_threshold: float = -1.0,  # T_exit
        min_fees_ratio: float = 0.7,  # Минимальное соотношение fees
        max_cost_ratio: float = 0.5,  # Максимальное соотношение costs
        exit_duration_hours: float = 24.0,  # Длительность ниже exit для hard stop
        max_drawdown_pct: float = 0.10  # Максимальная просадка (было 0.15 = 15%)
    ):
        self.warn_threshold = warn_threshold
        self.exit_threshold = exit_threshold
        self.min_fees_ratio = min_fees_ratio
        self.max_cost_ratio = max_cost_ratio
        self.exit_duration_hours = exit_duration_hours
        self.max_drawdown_pct = max_drawdown_pct
        
        # История edge_score для отслеживания длительности ниже exit
        self.edge_score_history: List[tuple[datetime, float]] = []
    
    def check_decay(
        self,
        edge_score: float,
        realized_fees: float,
        expected_fees: float,
        costs: float,
        gross_pnl: float,
        net_pnl: float,
        drawdown_pct: float
    ) -> DecayMetrics:
        """
        Проверить decay edge.
        
        Returns:
            DecayMetrics с сигналом
        """
        # Обновляем историю
        now = datetime.utcnow()
        self.edge_score_history.append((now, edge_score))
        # Очищаем старую историю (старше exit_duration_hours + 1 час)
        cutoff = now - timedelta(hours=self.exit_duration_hours + 1)
        self.edge_score_history = [(t, s) for t, s in self.edge_score_history if t > cutoff]
        
        # Вычисляем метрики
        fees_ratio = realized_fees / expected_fees if expected_fees > 0 else 1.0
        cost_ratio = costs / gross_pnl if gross_pnl > 0 else 0.0
        
        edge_below_warn = edge_score < self.warn_threshold
        edge_below_exit = edge_score < self.exit_threshold
        
        # Часов ниже exit threshold
        hours_below_exit = self._calculate_hours_below_exit()
        
        # Проверяем Hard Stop условия
        hard_stop_conditions = []
        
        if hours_below_exit >= self.exit_duration_hours:
            hard_stop_conditions.append(f"EdgeScore < {self.exit_threshold} для {hours_below_exit:.1f}h")
        
        if drawdown_pct > self.max_drawdown_pct:
            hard_stop_conditions.append(f"Drawdown breach: {drawdown_pct:.2%} > {self.max_drawdown_pct:.2%}")
        
        if net_pnl < 0 and cost_ratio > self.max_cost_ratio:
            hard_stop_conditions.append(f"Negative PnL + high costs: {net_pnl:.2f}, cost_ratio={cost_ratio:.2f}")
        
        if hard_stop_conditions:
            signal = DecaySignal.HARD_STOP
            logger.error(f"[FastEdgeDecay] HARD STOP: {', '.join(hard_stop_conditions)}")
        else:
            # Проверяем Early Warning условия
            warning_conditions = []
            
            if edge_below_warn:
                warning_conditions.append(f"EdgeScore < {self.warn_threshold}")
            
            if fees_ratio < self.min_fees_ratio:
                warning_conditions.append(f"Fees ratio < {self.min_fees_ratio}: {fees_ratio:.2f}")
            
            if cost_ratio > self.max_cost_ratio:
                warning_conditions.append(f"Cost ratio > {self.max_cost_ratio}: {cost_ratio:.2f}")
            
            if len(warning_conditions) >= 2:
                signal = DecaySignal.EARLY_WARNING
                logger.warning(f"[FastEdgeDecay] EARLY WARNING: {', '.join(warning_conditions)}")
            else:
                signal = DecaySignal.CLEAR
        
        return DecayMetrics(
            signal=signal,
            edge_score=edge_score,
            edge_score_below_warn=edge_below_warn,
            edge_score_below_exit=edge_below_exit,
            fees_ratio=fees_ratio,
            cost_ratio=cost_ratio,
            drawdown_pct=drawdown_pct,
            hours_below_exit=hours_below_exit,
            timestamp=now.isoformat()
        )
    
    def _calculate_hours_below_exit(self) -> float:
        """Вычислить количество часов ниже exit threshold"""
        if not self.edge_score_history:
            return 0.0
        
        # Находим последний момент когда edge_score был выше exit
        last_above_exit = None
        for t, score in reversed(self.edge_score_history):
            if score >= self.exit_threshold:
                last_above_exit = t
                break
        
        if last_above_exit is None:
            # Все время ниже exit
            if len(self.edge_score_history) > 0:
                first_time = self.edge_score_history[0][0]
                hours = (datetime.utcnow() - first_time).total_seconds() / 3600
                return min(hours, self.exit_duration_hours + 1)
            return 0.0
        
        # Время с последнего момента выше exit
        hours = (datetime.utcnow() - last_above_exit).total_seconds() / 3600
        return max(0.0, hours)


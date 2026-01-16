"""
Strategy Health Monitor: Мониторинг здоровья стратегии

Сигналы:
- WARN: Раннее предупреждение о деградации
- DEGRADED: Значительная деградация
- BROKEN: Критическая проблема
"""

import logging
from dataclasses import dataclass
from typing import Optional, Dict, Any
from enum import Enum
from datetime import datetime, timedelta

logger = logging.getLogger("strategy_health")


class HealthSignal(Enum):
    """Сигнал здоровья стратегии"""
    HEALTHY = "healthy"  # Все в порядке
    WARN = "warn"  # Раннее предупреждение
    DEGRADED = "degraded"  # Значительная деградация
    BROKEN = "broken"  # Критическая проблема


@dataclass
class HealthMetrics:
    """Метрики здоровья стратегии"""
    signal: HealthSignal
    edge_score: float  # Текущий EdgeScore
    realized_fees: float  # Реализованные fees
    expected_fees: float  # Ожидаемые fees
    costs: float  # Общие costs
    gross_pnl: float  # Валовой PnL
    net_pnl: float  # Чистый PnL
    drawdown_pct: float  # Текущая просадка
    rebalance_count: int  # Количество ребалансировок
    timestamp: str


class StrategyHealthMonitor:
    """
    Мониторинг здоровья стратегии.
    
    Отслеживает:
    - EdgeScore degradation
    - Fees vs expected
    - Costs vs gross PnL
    - Drawdown
    - Rebalance storm
    """
    
    def __init__(
        self,
        warn_edge_score_threshold: float = -0.5,  # Порог для WARN
        degraded_edge_score_threshold: float = -1.0,  # Порог для DEGRADED
        min_fees_ratio: float = 0.7,  # Минимальное соотношение realized/expected fees
        max_cost_ratio: float = 0.5,  # Максимальное соотношение costs/gross_pnl
        max_drawdown_pct: float = 0.10,  # Максимальная просадка (было 0.15 = 15%)
        max_rebalances_per_hour: int = 5  # Максимум ребалансировок в час
    ):
        self.warn_edge_score_threshold = warn_edge_score_threshold
        self.degraded_edge_score_threshold = degraded_edge_score_threshold
        self.min_fees_ratio = min_fees_ratio
        self.max_cost_ratio = max_cost_ratio
        self.max_drawdown_pct = max_drawdown_pct
        self.max_rebalances_per_hour = max_rebalances_per_hour
        
        # История для отслеживания
        self.rebalance_history: list[datetime] = []
        self.health_history: list[HealthMetrics] = []
    
    def check_health(
        self,
        edge_score: float,
        realized_fees: float,
        expected_fees: float,
        costs: float,
        gross_pnl: float,
        net_pnl: float,
        drawdown_pct: float
    ) -> HealthMetrics:
        """
        Проверить здоровье стратегии.
        
        Returns:
            HealthMetrics с сигналом и метриками
        """
        # Подсчитываем ребалансировки за последний час
        recent_rebalances = self._count_recent_rebalances(hours=1)
        
        # Определяем сигнал
        signal = self._determine_signal(
            edge_score=edge_score,
            fees_ratio=realized_fees / expected_fees if expected_fees > 0 else 1.0,
            cost_ratio=costs / gross_pnl if gross_pnl > 0 else 0.0,
            drawdown_pct=drawdown_pct,
            rebalance_count=recent_rebalances
        )
        
        metrics = HealthMetrics(
            signal=signal,
            edge_score=edge_score,
            realized_fees=realized_fees,
            expected_fees=expected_fees,
            costs=costs,
            gross_pnl=gross_pnl,
            net_pnl=net_pnl,
            drawdown_pct=drawdown_pct,
            rebalance_count=recent_rebalances,
            timestamp=datetime.utcnow().isoformat()
        )
        
        self.health_history.append(metrics)
        
        # Логируем если не HEALTHY
        if signal != HealthSignal.HEALTHY:
            logger.warning(
                f"[HealthMonitor] Сигнал: {signal.value}, "
                f"EdgeScore={edge_score:.4f}, "
                f"FeesRatio={realized_fees/expected_fees if expected_fees > 0 else 0:.2f}, "
                f"CostRatio={costs/gross_pnl if gross_pnl > 0 else 0:.2f}, "
                f"Drawdown={drawdown_pct:.2%}"
            )
        
        return metrics
    
    def _determine_signal(
        self,
        edge_score: float,
        fees_ratio: float,
        cost_ratio: float,
        drawdown_pct: float,
        rebalance_count: int
    ) -> HealthSignal:
        """Определить сигнал здоровья"""
        # BROKEN: Критические условия
        if drawdown_pct > self.max_drawdown_pct:
            return HealthSignal.BROKEN
        
        if edge_score < self.degraded_edge_score_threshold:
            return HealthSignal.BROKEN
        
        if rebalance_count > self.max_rebalances_per_hour and cost_ratio > self.max_cost_ratio:
            return HealthSignal.BROKEN  # Rebalance storm
        
        # DEGRADED: Значительная деградация
        degraded_conditions = 0
        
        if edge_score < self.degraded_edge_score_threshold:
            degraded_conditions += 1
        
        if fees_ratio < self.min_fees_ratio:
            degraded_conditions += 1
        
        if cost_ratio > self.max_cost_ratio:
            degraded_conditions += 1
        
        if degraded_conditions >= 2:
            return HealthSignal.DEGRADED
        
        # WARN: Раннее предупреждение
        warn_conditions = 0
        
        if edge_score < self.warn_edge_score_threshold:
            warn_conditions += 1
        
        if fees_ratio < self.min_fees_ratio:
            warn_conditions += 1
        
        if cost_ratio > self.max_cost_ratio * 0.8:  # 80% от порога
            warn_conditions += 1
        
        if warn_conditions >= 2:
            return HealthSignal.WARN
        
        # HEALTHY
        return HealthSignal.HEALTHY
    
    def record_rebalance(self):
        """Записать факт ребалансировки"""
        self.rebalance_history.append(datetime.utcnow())
        # Очищаем старую историю (старше 24 часов)
        cutoff = datetime.utcnow() - timedelta(hours=24)
        self.rebalance_history = [t for t in self.rebalance_history if t > cutoff]
    
    def _count_recent_rebalances(self, hours: int = 1) -> int:
        """Подсчитать ребалансировки за последние N часов"""
        cutoff = datetime.utcnow() - timedelta(hours=hours)
        return sum(1 for t in self.rebalance_history if t > cutoff)
    
    def get_latest_health(self) -> Optional[HealthMetrics]:
        """Получить последние метрики здоровья"""
        if not self.health_history:
            return None
        return self.health_history[-1]


"""
Soft Rebalance - реализация мягкой ребалансировки вместо hard запретов
Включает: partial rebalance, reduce-only logic, TWAP, time-weighted risk bleed
"""
import logging
import time
from dataclasses import dataclass
from typing import Optional, Tuple, List
from enum import Enum

logger = logging.getLogger("soft_rebalance")


class RebalanceType(Enum):
    """Типы мягкой ребалансировки"""
    PARTIAL = "partial"  # Частичная ребалансировка
    REDUCE_ONLY = "reduce_only"  # Только уменьшение позиции
    TWAP = "twap"  # Time-Weighted Average Price
    RISK_BLEED = "risk_bleed"  # Постепенное снижение риска


@dataclass
class SoftRebalancePlan:
    """План мягкой ребалансировки"""
    rebalance_type: RebalanceType
    total_size_aster: float  # Общий размер ребалансировки
    chunks: List[float]  # Размеры частей для TWAP
    time_intervals: List[float]  # Интервалы между частями (секунды)
    reduce_only: bool  # Только уменьшение позиции
    reason: str  # Причина ребалансировки


class SoftRebalancer:
    """
    Мягкая ребалансировка вместо hard запретов
    
    Реализует:
    - Partial rebalance (частичная ребалансировка)
    - Reduce-only logic (только закрытие)
    - TWAP (Time-Weighted Average Price)
    - Time-weighted risk bleed (постепенное снижение риска)
    """
    
    def __init__(
        self,
        max_chunks: int = 5,  # Максимальное количество частей для TWAP
        min_chunk_size_aster: float = 10.0,  # Минимальный размер части
        twap_interval_sec: float = 30.0,  # Интервал между частями TWAP
        partial_rebalance_ratio: float = 0.7,  # Соотношение для partial rebalance
        twap_always_reduce_only: bool = True,  # HARDENING: TWAP всегда reduce-only
        twap_cancel_on_vol_expansion: bool = True  # HARDENING: Отмена TWAP при vol expansion
    ):
        self.max_chunks = max_chunks
        self.min_chunk_size_aster = min_chunk_size_aster
        self.twap_interval_sec = twap_interval_sec
        self.partial_rebalance_ratio = partial_rebalance_ratio
        self.twap_always_reduce_only = twap_always_reduce_only  # HARDENING
        self.twap_cancel_on_vol_expansion = twap_cancel_on_vol_expansion  # HARDENING
        
        # Трекинг активных TWAP
        self.active_twap_plans: dict = {}  # {plan_id: (plan, start_time, executed_chunks, risk_cost, market_regime)}
    
    def create_partial_rebalance_plan(
        self,
        delta_aster: float,
        reason: str = "Partial rebalance"
    ) -> SoftRebalancePlan:
        """
        Создать план частичной ребалансировки
        
        Args:
            delta_aster: Дельта для ребалансировки
            reason: Причина
            
        Returns:
            SoftRebalancePlan
        """
        # Частичная ребалансировка = часть от полной дельты
        partial_size = delta_aster * self.partial_rebalance_ratio
        
        return SoftRebalancePlan(
            rebalance_type=RebalanceType.PARTIAL,
            total_size_aster=partial_size,
            chunks=[partial_size],  # Одна часть
            time_intervals=[0.0],  # Немедленное исполнение
            reduce_only=False,
            reason=reason
        )
    
    def create_reduce_only_plan(
        self,
        excess_size_aster: float,
        reason: str = "Reduce only rebalance"
    ) -> SoftRebalancePlan:
        """
        Создать план reduce-only ребалансировки
        
        Args:
            excess_size_aster: Избыточный размер позиции (положительный)
            reason: Причина
            
        Returns:
            SoftRebalancePlan
        """
        return SoftRebalancePlan(
            rebalance_type=RebalanceType.REDUCE_ONLY,
            total_size_aster=-excess_size_aster,  # Отрицательный для закрытия
            chunks=[-excess_size_aster],
            time_intervals=[0.0],
            reduce_only=True,
            reason=reason
        )
    
    def create_twap_plan(
        self,
        delta_aster: float,
        num_chunks: Optional[int] = None,
        interval_sec: Optional[float] = None,
        reason: str = "TWAP rebalance"
    ) -> SoftRebalancePlan:
        """
        HARDENING: Создать план TWAP ребалансировки
        
        Args:
            delta_aster: Дельта для ребалансировки
            num_chunks: Количество частей (опционально)
            interval_sec: Интервал между частями (опционально)
            reason: Причина
            
        Returns:
            SoftRebalancePlan
        """
        # HARDENING: TWAP всегда reduce-only (только закрытие позиций)
        if self.twap_always_reduce_only:
            # Если delta положительная (открытие), конвертируем в reduce-only
            if delta_aster > 0:
                # Для открытия используем partial вместо TWAP
                logger.warning(f"[SoftRebalance] TWAP requested for opening position ({delta_aster:.4f} ASTER), "
                             f"but twap_always_reduce_only=True. Using partial rebalance instead.")
                return self.create_partial_rebalance_plan(delta_aster, reason)
            # delta_aster уже отрицательная для закрытия - OK
        
        num_chunks = num_chunks or min(self.max_chunks, max(2, int(abs(delta_aster) / self.min_chunk_size_aster)))
        num_chunks = max(2, min(num_chunks, self.max_chunks))
        interval_sec = interval_sec or self.twap_interval_sec
        
        # Разбиваем на равные части
        chunk_size = delta_aster / num_chunks
        
        # Проверяем минимальный размер
        if abs(chunk_size) < self.min_chunk_size_aster:
            # Если части слишком маленькие, используем меньше частей
            num_chunks = max(1, int(abs(delta_aster) / self.min_chunk_size_aster))
            chunk_size = delta_aster / num_chunks
        
        chunks = [chunk_size] * num_chunks
        intervals = [interval_sec] * (num_chunks - 1)  # Интервалы между частями
        
        return SoftRebalancePlan(
            rebalance_type=RebalanceType.TWAP,
            total_size_aster=delta_aster,
            chunks=chunks,
            time_intervals=intervals,
            reduce_only=True,  # HARDENING: TWAP всегда reduce-only
            reason=reason
        )
    
    def create_risk_bleed_plan(
        self,
        risk_reduction_pct: float,  # Процент снижения риска (0.0 - 1.0)
        current_position_aster: float,
        reason: str = "Risk bleed"
    ) -> SoftRebalancePlan:
        """
        Создать план risk bleed (постепенное снижение риска)
        
        Args:
            risk_reduction_pct: Процент снижения риска
            current_position_aster: Текущий размер позиции
            reason: Причина
            
        Returns:
            SoftRebalancePlan
        """
        # Risk bleed = постепенное закрытие части позиции
        bleed_size = abs(current_position_aster) * risk_reduction_pct
        
        # Разбиваем на несколько частей для постепенного закрытия
        num_chunks = 3  # 3 части для плавного снижения
        chunk_size = -bleed_size / num_chunks  # Отрицательный для закрытия
        
        chunks = [chunk_size] * num_chunks
        intervals = [60.0] * (num_chunks - 1)  # 1 минута между частями
        
        return SoftRebalancePlan(
            rebalance_type=RebalanceType.RISK_BLEED,
            total_size_aster=-bleed_size,
            chunks=chunks,
            time_intervals=intervals,
            reduce_only=True,
            reason=reason
        )
    
    def execute_twap_chunk(
        self,
        plan_id: str,
        chunk_index: int
    ) -> Tuple[bool, Optional[float]]:
        """
        Выполнить часть TWAP плана
        
        Args:
            plan_id: ID плана
            chunk_index: Индекс части
            
        Returns:
            (should_execute, chunk_size)
        """
        if plan_id not in self.active_twap_plans:
            return False, None
        
        plan, start_time, executed_chunks = self.active_twap_plans[plan_id]
        
        if chunk_index >= len(plan.chunks):
            # Все части выполнены
            del self.active_twap_plans[plan_id]
            return False, None
        
        if chunk_index in executed_chunks:
            # Эта часть уже выполнена
            return False, None
        
        # Проверяем, пришло ли время для этой части
        if chunk_index > 0:
            # Нужно подождать интервал
            elapsed = time.time() - start_time
            required_time = sum(plan.time_intervals[:chunk_index])
            
            if elapsed < required_time:
                return False, None
        
        # Помечаем как выполненную
        executed_chunks.add(chunk_index)
        
        return True, plan.chunks[chunk_index]
    
    def register_twap_plan(
        self, 
        plan: SoftRebalancePlan,
        initial_risk_cost: float = 0.0,
        initial_market_regime: str = "ranging"
    ) -> str:
        """
        HARDENING: Зарегистрировать TWAP план с трекингом risk_cost и market_regime
        
        Args:
            plan: План ребалансировки
            initial_risk_cost: Начальная стоимость риска
            initial_market_regime: Начальный режим рынка
            
        Returns:
            plan_id
        """
        import uuid
        plan_id = str(uuid.uuid4())
        self.active_twap_plans[plan_id] = (
            plan, 
            time.time(), 
            set(),  # executed_chunks
            initial_risk_cost,  # HARDENING: для отслеживания изменений
            initial_market_regime  # HARDENING: для отслеживания изменений
        )
        return plan_id
    
    def should_cancel_twap(
        self,
        plan_id: str,
        current_risk_cost: float,
        current_market_regime: str,
        volatility_expansion: bool = False
    ) -> Tuple[bool, Optional[str]]:
        """
        HARDENING: Проверить, нужно ли отменить TWAP
        
        Args:
            plan_id: ID плана
            current_risk_cost: Текущая стоимость риска
            current_market_regime: Текущий режим рынка
            volatility_expansion: Происходит ли расширение волатильности
            
        Returns:
            (should_cancel, reason)
        """
        if plan_id not in self.active_twap_plans:
            return False, None
        
        plan, start_time, executed_chunks, initial_risk_cost, initial_market_regime = self.active_twap_plans[plan_id]
        
        # HARDENING: Отмена при расширении волатильности
        if self.twap_cancel_on_vol_expansion and volatility_expansion:
            return True, "Volatility expansion detected: canceling TWAP"
        
        # HARDENING: Отмена при увеличении risk_cost
        if current_risk_cost > initial_risk_cost * 1.2:  # Увеличился на 20%
            return True, f"Risk cost increased: {initial_risk_cost:.2f} → {current_risk_cost:.2f}"
        
        # HARDENING: Отмена при изменении market_regime
        if current_market_regime != initial_market_regime:
            return True, f"Market regime changed: {initial_market_regime} → {current_market_regime}"
        
        return False, None
    
    def cancel_twap_plan(self, plan_id: str, reason: str = ""):
        """HARDENING: Отменить TWAP план"""
        if plan_id in self.active_twap_plans:
            del self.active_twap_plans[plan_id]
            logger.warning(f"[SoftRebalance] TWAP plan {plan_id} canceled: {reason}")
    
    def get_active_twap_plans(self) -> List[Tuple[str, SoftRebalancePlan]]:
        """Получить активные TWAP планы"""
        return [(plan_id, plan) for plan_id, (plan, _, _) in self.active_twap_plans.items()]


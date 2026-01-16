"""
Capital Allocation Engine: Capped Fractional Kelly Allocation

f* = μ / σ² (Kelly fraction)
f = clamp(kelly_fraction * f*, 0, f_max)

С drawdown throttle для снижения аллокации при просадке.
"""

import logging
import math
from dataclasses import dataclass
from typing import List, Dict, Any, Optional

logger = logging.getLogger("capital_allocator")


@dataclass
class Allocation:
    """Аллокация капитала для кандидата"""
    candidate_id: str  # ID кандидата (pool_address или profile_id)
    allocation_pct: float  # Процент капитала (0-100)
    allocation_usd: float  # Сумма в USD
    kelly_fraction: float  # Использованная доля Kelly
    reason: str  # Причина аллокации


class AllocationEngine:
    """
    Движок аллокации капитала на основе capped fractional Kelly.
    
    Поддерживает:
    - Kelly fraction расчет
    - Drawdown throttle
    - Concentration limits
    - Correlation limits (TODO)
    """
    
    def __init__(
        self,
        max_allocation_pct: float = 50.0,  # Максимальная аллокация на один кандидат
        min_allocation_pct: float = 5.0,  # Минимальная аллокация для входа
        kelly_fraction: float = 0.25,  # Доля от Kelly (консервативно)
        drawdown_throttle_enabled: bool = True,
        drawdown_throttle_factor: float = 0.5,  # Снижение на 50% при просадке
        max_drawdown_for_throttle: float = 0.10  # 10% просадка активирует throttle
    ):
        self.max_allocation_pct = max_allocation_pct
        self.min_allocation_pct = min_allocation_pct
        self.kelly_fraction = kelly_fraction
        self.drawdown_throttle_enabled = drawdown_throttle_enabled
        self.drawdown_throttle_factor = drawdown_throttle_factor
        self.max_drawdown_for_throttle = max_drawdown_for_throttle
    
    def allocate(
        self,
        total_capital: float,
        candidates: List[Dict[str, Any]],  # Список кандидатов с edge метриками
        current_drawdown_pct: float = 0.0
    ) -> List[Allocation]:
        """
        Распределить капитал между кандидатами.
        
        Args:
            total_capital: Общий капитал
            candidates: Список кандидатов с полями:
                - candidate_id: str
                - edge_score: float
                - expected_return: float (μ)
                - variance: float (σ²)
                - edge_metrics: EdgeMetrics
            current_drawdown_pct: Текущая просадка (для throttle)
        
        Returns:
            Список аллокаций
        """
        if total_capital <= 0:
            logger.warning("[AllocationEngine] Капитал <= 0")
            return []
        
        # 1. Вычисляем Kelly fractions для каждого кандидата
        kelly_fractions = []
        for candidate in candidates:
            mu = candidate.get('expected_return', 0.0)
            sigma_sq = candidate.get('variance', 1.0)
            
            if sigma_sq <= 0:
                kelly_f = 0.0
            else:
                # Kelly fraction: f* = μ / σ²
                kelly_f = mu / sigma_sq
                # Capped fractional Kelly
                kelly_f = min(kelly_f, 1.0)  # Максимум 100%
                kelly_f = max(kelly_f, 0.0)  # Минимум 0%
                # Применяем консервативный множитель
                kelly_f = kelly_f * self.kelly_fraction
            
            kelly_fractions.append({
                'candidate_id': candidate['candidate_id'],
                'kelly_fraction': kelly_f,
                'edge_score': candidate.get('edge_score', 0.0),
                'candidate': candidate
            })
        
        # 2. Сортируем по edge_score (лучшие первыми)
        kelly_fractions.sort(key=lambda x: x['edge_score'], reverse=True)
        
        # 3. Применяем drawdown throttle
        throttle_factor = 1.0
        if self.drawdown_throttle_enabled and current_drawdown_pct > self.max_drawdown_for_throttle:
            throttle_factor = self.drawdown_throttle_factor
            logger.warning(f"[AllocationEngine] Drawdown throttle активен: {current_drawdown_pct:.2%} > {self.max_drawdown_for_throttle:.2%}, factor={throttle_factor}")
        
        # 4. Распределяем капитал (top-K с concentration limits)
        allocations = []
        remaining_capital_pct = 100.0
        
        for kf in kelly_fractions:
            if remaining_capital_pct <= 0:
                break
            
            # Вычисляем аллокацию
            base_allocation_pct = kf['kelly_fraction'] * 100.0 * throttle_factor
            
            # Применяем limits
            allocation_pct = min(base_allocation_pct, self.max_allocation_pct)
            allocation_pct = min(allocation_pct, remaining_capital_pct)
            
            # Минимальная аллокация для входа
            if allocation_pct < self.min_allocation_pct:
                continue  # Пропускаем если слишком мало
            
            allocation_usd = total_capital * allocation_pct / 100.0
            
            allocations.append(Allocation(
                candidate_id=kf['candidate_id'],
                allocation_pct=allocation_pct,
                allocation_usd=allocation_usd,
                kelly_fraction=kf['kelly_fraction'],
                reason=f"EdgeScore={kf['edge_score']:.4f}, Kelly={kf['kelly_fraction']:.4f}, Throttle={throttle_factor:.2f}"
            ))
            
            remaining_capital_pct -= allocation_pct
        
        logger.info(f"[AllocationEngine] Распределено {sum(a.allocation_pct for a in allocations):.1f}% капитала на {len(allocations)} кандидатов")
        return allocations
    
    def calculate_kelly_fraction(
        self,
        expected_return: float,
        variance: float
    ) -> float:
        """
        Вычислить Kelly fraction.
        
        Args:
            expected_return: Ожидаемая доходность (μ)
            variance: Дисперсия доходности (σ²)
        
        Returns:
            Kelly fraction (0-1)
        """
        if variance <= 0:
            return 0.0
        
        kelly_f = expected_return / variance
        kelly_f = min(kelly_f, 1.0)
        kelly_f = max(kelly_f, 0.0)
        
        return kelly_f * self.kelly_fraction
    
    def get_drawdown_throttle_factor(self, current_drawdown_pct: float) -> float:
        """Получить throttle factor на основе текущей просадки"""
        if not self.drawdown_throttle_enabled:
            return 1.0
        
        if current_drawdown_pct <= self.max_drawdown_for_throttle:
            return 1.0
        
        # Линейное снижение от max_drawdown до 2x max_drawdown
        max_throttle_drawdown = self.max_drawdown_for_throttle * 2.0
        if current_drawdown_pct >= max_throttle_drawdown:
            return 0.0  # Полное отключение
        
        # Линейная интерполяция
        factor = 1.0 - (current_drawdown_pct - self.max_drawdown_for_throttle) / self.max_drawdown_for_throttle
        factor = max(factor, 0.0)
        factor = min(factor, 1.0)
        
        return factor * self.drawdown_throttle_factor + (1.0 - factor) * 1.0



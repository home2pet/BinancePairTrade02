"""
Адаптивные диапазоны LP на основе волатильности и метрик пула
"""
import logging
import math
from typing import List, Optional, Tuple
from dataclasses import dataclass

logger = logging.getLogger("adaptive_range")

@dataclass
class PoolStats:
    """Статистика пула для расчета адаптивного диапазона"""
    volume_24h_usd: float
    tvl_usd: float
    current_price: float
    
@dataclass
class AdaptiveRangeResult:
    """Результат расчета адаптивного диапазона"""
    range_pct: float  # Ширина диапазона в процентах (например, 0.10 = 10%)
    tick_lower: int
    tick_upper: int
    volatility_pct: float
    vol_tvl_ratio: float
    reason: str  # Объяснение выбора диапазона

class AdaptiveRangeCalculator:
    """Калькулятор адаптивных диапазонов LP на основе волатильности"""
    
    def __init__(
        self,
        min_range_pct: float = 0.06,  # 6% минимум (обновлено для лучшей fee capture)
        max_range_pct: float = 0.15,  # 15% максимум (обновлено для минимизации IL)
        vol_multiplier: float = 1.9,  # Множитель волатильности (обновлено для узких диапазонов)
        tick_spacing: int = 10  # Для fee tier 500
    ):
        self.min_range_pct = min_range_pct
        self.max_range_pct = max_range_pct
        self.vol_multiplier = vol_multiplier
        self.tick_spacing = tick_spacing
    
    def calculate_atr(self, price_history: List[float], periods: int = 14) -> float:
        """
        Average True Range для волатильности
        
        Args:
            price_history: Список цен (последняя цена в конце)
            periods: Количество периодов для ATR
            
        Returns:
            ATR в абсолютных единицах цены
        """
        if len(price_history) < periods + 1:
            # Fallback: используем последнюю цену * 5%
            if price_history:
                return price_history[-1] * 0.05
            return 0.0
        
        true_ranges = []
        for i in range(1, len(price_history)):
            # True Range = |price[i] - price[i-1]|
            high_low = abs(price_history[i] - price_history[i-1])
            true_ranges.append(high_low)
        
        # Берем последние periods значений
        if len(true_ranges) >= periods:
            atr = sum(true_ranges[-periods:]) / periods
        else:
            atr = sum(true_ranges) / len(true_ranges) if true_ranges else 0.0
        
        return atr
    
    def calculate_volatility_pct(self, price_history: List[float], periods: int = 14) -> float:
        """
        Рассчитывает волатильность в процентах
        
        Args:
            price_history: Список цен
            periods: Количество периодов
            
        Returns:
            Волатильность в процентах (например, 0.05 = 5%)
        """
        if not price_history or len(price_history) < 2:
            return 0.05  # Fallback 5%
        
        current_price = price_history[-1]
        atr = self.calculate_atr(price_history, periods)
        
        if current_price > 0:
            volatility_pct = atr / current_price
        else:
            volatility_pct = 0.05
        
        return max(0.01, min(0.50, volatility_pct))  # Ограничение 1-50%
    
    def calculate_adaptive_range(
        self,
        current_price: float,
        current_tick: int,
        price_history_24h: Optional[List[float]] = None,
        pool_stats: Optional[PoolStats] = None
    ) -> AdaptiveRangeResult:
        """
        Динамический расчет диапазона на основе ATR и метрик пула
        
        Args:
            current_price: Текущая цена токена
            current_tick: Текущий тик
            price_history_24h: История цен за 24 часа (опционально)
            pool_stats: Статистика пула (опционально)
            
        Returns:
            AdaptiveRangeResult с рассчитанным диапазоном
        """
        # 1. Рассчитать волатильность
        if price_history_24h and len(price_history_24h) >= 2:
            volatility_pct = self.calculate_volatility_pct(price_history_24h, periods=14)
        else:
            # Fallback: используем базовую волатильность 5%
            volatility_pct = 0.05
            logger.warning("[AdaptiveRange] Нет истории цен, используем fallback волатильность 5%")
        
        # 2. Базовый расчет диапазона на основе волатильности
        adaptive_range_pct = max(
            self.min_range_pct,
            min(self.max_range_pct, volatility_pct * self.vol_multiplier)
        )
        
        # 3. Корректировка на основе volume/TVL ratio
        vol_tvl_ratio = 0.0
        if pool_stats:
            vol_tvl_ratio = pool_stats.volume_24h_usd / pool_stats.tvl_usd if pool_stats.tvl_usd > 0 else 0.0
            
            # Очень высокий volume/TVL (>10x) → можно сузить диапазон немного
            if vol_tvl_ratio > 10.0:
                adaptive_range_pct *= 0.85
                logger.info(f"[AdaptiveRange] Высокий volume/TVL={vol_tvl_ratio:.1f}x, сужаем диапазон до {adaptive_range_pct:.1%}")
            # Низкий volume/TVL (<0.5x) → расширяем диапазон
            elif vol_tvl_ratio < 0.5:
                adaptive_range_pct *= 1.15
                adaptive_range_pct = min(adaptive_range_pct, self.max_range_pct)
                logger.info(f"[AdaptiveRange] Низкий volume/TVL={vol_tvl_ratio:.1f}x, расширяем диапазон до {adaptive_range_pct:.1%}")
        
        # 4. Конвертировать в тики
        tick_spread = max(int(abs(current_tick) * adaptive_range_pct), 100)  # минимум 100 тиков
        
        # Выровнять по tick_spacing
        tick_lower = ((current_tick - tick_spread) // self.tick_spacing) * self.tick_spacing
        tick_upper = ((current_tick + tick_spread) // self.tick_spacing) * self.tick_spacing
        
        # Защита от некорректных значений
        if tick_lower >= tick_upper:
            tick_upper = tick_lower + self.tick_spacing
        
        reason = (
            f"vol={volatility_pct:.1%}, "
            f"vol*tvl_mult={vol_tvl_ratio:.1f}x, "
            f"range={adaptive_range_pct:.1%}"
        )
        
        logger.info(
            f"[AdaptiveRange] Адаптивный диапазон: {adaptive_range_pct:.1%} "
            f"(vol={volatility_pct:.1%}, vol/tvl={vol_tvl_ratio:.1f}x, "
            f"ticks=[{tick_lower}, {tick_upper}])"
        )
        
        return AdaptiveRangeResult(
            range_pct=adaptive_range_pct,
            tick_lower=tick_lower,
            tick_upper=tick_upper,
            volatility_pct=volatility_pct,
            vol_tvl_ratio=vol_tvl_ratio,
            reason=reason
        )
    
    def price_to_tick(self, price: float, token0_decimals: int = 18, token1_decimals: int = 18) -> int:
        """Конвертация цены в тик (из delta_calculator.py)"""
        if price <= 0:
            return 0
        adjusted_price = price / (10 ** (token1_decimals - token0_decimals))
        tick = math.log(adjusted_price, 1.0001)
        return int(tick)


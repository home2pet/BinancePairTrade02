"""
Market Regime Detection для backtest
"""
import logging
from dataclasses import dataclass
from typing import List
from enum import Enum

logger = logging.getLogger("backtest.regimes")


class MarketRegime(Enum):
    """Режимы рынка"""
    TRENDING_UP = "trending_up"
    TRENDING_DOWN = "trending_down"
    RANGING = "ranging"
    VOLATILE = "volatile"
    LOW_VOLATILITY = "low_volatility"


@dataclass
class RegimeMetrics:
    """Метрики режима рынка"""
    regime: MarketRegime
    volatility: float
    trend_strength: float  # Сила тренда (0.0 - 1.0)
    price_change_pct: float  # Изменение цены за период (%)


class RegimeDetector:
    """Детектор режимов рынка"""
    
    def __init__(
        self,
        volatility_threshold_high: float = 0.10,  # Высокая волатильность
        volatility_threshold_low: float = 0.03,  # Низкая волатильность
        trend_threshold: float = 0.05  # Порог для определения тренда
    ):
        self.volatility_threshold_high = volatility_threshold_high
        self.volatility_threshold_low = volatility_threshold_low
        self.trend_threshold = trend_threshold
    
    def detect_regime(
        self,
        price_history: List[float],
        volatility: float
    ) -> RegimeMetrics:
        """
        Определить режим рынка
        
        Args:
            price_history: История цен
            volatility: Текущая волатильность
            
        Returns:
            RegimeMetrics
        """
        if not price_history or len(price_history) < 2:
            return RegimeMetrics(
                regime=MarketRegime.RANGING,
                volatility=volatility,
                trend_strength=0.0,
                price_change_pct=0.0
            )
        
        # Изменение цены за период
        price_change_pct = ((price_history[-1] - price_history[0]) / price_history[0]) * 100
        
        # Сила тренда (на основе линейной регрессии)
        trend_strength = self._calculate_trend_strength(price_history)
        
        # Определяем режим
        if volatility > self.volatility_threshold_high:
            regime = MarketRegime.VOLATILE
        elif volatility < self.volatility_threshold_low:
            regime = MarketRegime.LOW_VOLATILITY
        elif abs(price_change_pct) > self.trend_threshold * 100:
            if price_change_pct > 0:
                regime = MarketRegime.TRENDING_UP
            else:
                regime = MarketRegime.TRENDING_DOWN
        else:
            regime = MarketRegime.RANGING
        
        return RegimeMetrics(
            regime=regime,
            volatility=volatility,
            trend_strength=trend_strength,
            price_change_pct=price_change_pct
        )
    
    def _calculate_trend_strength(self, price_history: List[float]) -> float:
        """Рассчитать силу тренда (0.0 - 1.0)"""
        if len(price_history) < 2:
            return 0.0
        
        # Простая линейная регрессия
        n = len(price_history)
        x_mean = (n - 1) / 2.0
        y_mean = sum(price_history) / n
        
        numerator = sum((i - x_mean) * (price_history[i] - y_mean) for i in range(n))
        denominator = sum((i - x_mean) ** 2 for i in range(n))
        
        if denominator == 0:
            return 0.0
        
        slope = numerator / denominator
        
        # Нормализуем slope к [0, 1]
        # Предполагаем, что максимальный slope = 10% изменения за период
        max_slope = abs(price_history[0] * 0.10 / n)
        trend_strength = min(1.0, abs(slope) / max_slope) if max_slope > 0 else 0.0
        
        return trend_strength




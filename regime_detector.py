"""
Regime Detection
ADX + Bollinger Bands для классификации рыночного режима (trend/range/breakout)
"""
import math
import logging
from typing import Dict, List, Tuple, Optional
from dataclasses import dataclass
from collections import deque

logger = logging.getLogger("regime_detector")


@dataclass
class RegimeMetrics:
    """Метрики рыночного режима"""
    regime: str  # 'trend', 'range', 'transition', 'breakout_pending'
    direction: str  # 'bullish', 'bearish', 'neutral', 'uncertain'
    strength: float  # Сила режима (0-1)
    adx_value: float  # ADX значение
    bb_width: float  # Bollinger Band width (%)
    recommendation: str  # Рекомендация по стратегии


class RegimeDetector:
    """
    Детектор рыночного режима на основе ADX и Bollinger Bands
    
    ADX (Average Directional Index):
    - ADX >25: Trend (тренд)
    - ADX <20: Range (боковик)
    - 20-25: Transition (переход)
    
    Bollinger Bands:
    - Narrow width (<2%): Squeeze → potential breakout
    - Price > upper band: Breakout bullish
    - Price < lower band: Breakout bearish
    """
    
    def __init__(
        self,
        adx_period: int = 14,
        adx_trend_threshold: float = 25.0,
        adx_range_threshold: float = 20.0,
        bb_period: int = 20,
        bb_std: float = 2.0,
        bb_squeeze_threshold: float = 0.02  # 2% для squeeze
    ):
        self.adx_period = adx_period
        self.trend_threshold = adx_trend_threshold
        self.range_threshold = adx_range_threshold
        self.bb_period = bb_period
        self.bb_std = bb_std
        self.bb_squeeze_threshold = bb_squeeze_threshold
        
        # История для расчетов
        self.price_history: deque = deque(maxlen=max(adx_period, bb_period) + 10)
    
    def update_price(self, price: float, high: float = None, low: float = None):
        """
        Обновить историю цен
        
        Args:
            price: Текущая цена (close)
            high: High за период (опционально)
            low: Low за период (опционально)
        """
        if high is None:
            high = price
        if low is None:
            low = price
        
        self.price_history.append({
            'close': price,
            'high': high,
            'low': low
        })
    
    def calculate_adx(self) -> Tuple[float, float, float]:
        """
        Рассчитать ADX (Average Directional Index)
        
        Returns:
            (adx, plus_di, minus_di): ADX значение и DI индикаторы
        """
        if len(self.price_history) < self.adx_period + 1:
            return 0.0, 0.0, 0.0
        
        try:
            # True Range (TR) и Directional Movement (DM)
            tr_sum = 0.0
            plus_dm_sum = 0.0
            minus_dm_sum = 0.0
            
            for i in range(1, min(len(self.price_history), self.adx_period + 1)):
                current = self.price_history[i]
                previous = self.price_history[i-1]
                
                # True Range
                tr1 = current['high'] - current['low']
                tr2 = abs(current['high'] - previous['close'])
                tr3 = abs(current['low'] - previous['close'])
                tr = max(tr1, tr2, tr3)
                tr_sum += tr
                
                # Directional Movement
                plus_dm = current['high'] - previous['high']
                minus_dm = previous['low'] - current['low']
                
                if plus_dm > minus_dm and plus_dm > 0:
                    plus_dm_sum += plus_dm
                if minus_dm > plus_dm and minus_dm > 0:
                    minus_dm_sum += minus_dm
            
            # Average TR, +DI, -DI
            avg_tr = tr_sum / self.adx_period
            plus_di = 100 * (plus_dm_sum / self.adx_period) / avg_tr if avg_tr > 0 else 0.0
            minus_di = 100 * (minus_dm_sum / self.adx_period) / avg_tr if avg_tr > 0 else 0.0
            
            # DX (Directional Index)
            di_sum = plus_di + minus_di
            if di_sum > 0:
                dx = 100 * abs(plus_di - minus_di) / di_sum
            else:
                dx = 0.0
            
            # ADX (упрощенный расчет - среднее DX)
            adx = dx  # В реальной реализации нужен сглаженный ADX
            
            return adx, plus_di, minus_di
            
        except Exception as e:
            logger.error(f"[RegimeDetector] Ошибка расчета ADX: {e}", exc_info=True)
            return 0.0, 0.0, 0.0
    
    def calculate_bollinger_bands(self) -> Tuple[float, float, float, float]:
        """
        Рассчитать Bollinger Bands
        
        Returns:
            (upper, middle, lower, width): Bands и width в процентах
        """
        if len(self.price_history) < self.bb_period:
            return 0.0, 0.0, 0.0, 0.0
        
        try:
            # Берем последние N цен
            recent_prices = [p['close'] for p in list(self.price_history)[-self.bb_period:]]
            
            # Средняя (middle band)
            middle = sum(recent_prices) / len(recent_prices)
            
            # Стандартное отклонение
            variance = sum((p - middle) ** 2 for p in recent_prices) / len(recent_prices)
            std_dev = math.sqrt(variance)
            
            # Bands
            upper = middle + (self.bb_std * std_dev)
            lower = middle - (self.bb_std * std_dev)
            
            # Width в процентах
            width = (upper - lower) / middle if middle > 0 else 0.0
            
            return upper, middle, lower, width
            
        except Exception as e:
            logger.error(f"[RegimeDetector] Ошибка расчета Bollinger Bands: {e}", exc_info=True)
            return 0.0, 0.0, 0.0, 0.0
    
    def detect_regime(self, current_price: float) -> RegimeMetrics:
        """
        Определить текущий рыночный режим
        
        Args:
            current_price: Текущая цена
        
        Returns:
            RegimeMetrics с классификацией режима
        """
        try:
            # Обновляем цену в истории
            self.update_price(current_price)
            
            if len(self.price_history) < max(self.adx_period, self.bb_period):
                return RegimeMetrics(
                    regime='transition',
                    direction='uncertain',
                    strength=0.0,
                    adx_value=0.0,
                    bb_width=0.0,
                    recommendation='Insufficient data for regime detection'
                )
            
            # ADX detection
            adx, plus_di, minus_di = self.calculate_adx()
            
            # Bollinger Bands detection
            bb_upper, bb_middle, bb_lower, bb_width = self.calculate_bollinger_bands()
            
            # Определяем режим
            regime = 'transition'
            direction = 'uncertain'
            strength = 0.5
            
            if adx > self.trend_threshold:
                regime = 'trend'
                if plus_di > minus_di:
                    direction = 'bullish'
                    strength = min(1.0, adx / 50.0)  # Нормализуем к 50
                else:
                    direction = 'bearish'
                    strength = min(1.0, adx / 50.0)
            
            elif adx < self.range_threshold:
                regime = 'range'
                direction = 'neutral'
                strength = 1.0 - (adx / self.range_threshold)  # Чем ниже ADX, тем сильнее range
            
            # Bollinger Band breakout detection
            if bb_width < self.bb_squeeze_threshold:
                regime = 'breakout_pending'
                direction = 'uncertain'
                strength = 1.0 - (bb_width / self.bb_squeeze_threshold)
            
            elif current_price > bb_upper:
                regime = 'breakout_bullish'
                direction = 'bullish'
                strength = 1.0
            
            elif current_price < bb_lower:
                regime = 'breakout_bearish'
                direction = 'bearish'
                strength = 1.0
            
            # Рекомендация
            recommendation = self._get_strategy_recommendation(regime, direction, adx, bb_width)
            
            metrics = RegimeMetrics(
                regime=regime,
                direction=direction,
                strength=strength,
                adx_value=adx,
                bb_width=bb_width,
                recommendation=recommendation
            )
            
            logger.debug(
                f"[RegimeDetector] Regime: {regime}, Direction: {direction}, "
                f"ADX: {adx:.1f}, BB width: {bb_width:.2%}, Strength: {strength:.2f}"
            )
            
            return metrics
            
        except Exception as e:
            logger.error(f"[RegimeDetector] Ошибка детекции режима: {e}", exc_info=True)
            return RegimeMetrics(
                regime='transition',
                direction='uncertain',
                strength=0.0,
                adx_value=0.0,
                bb_width=0.0,
                recommendation=f'Error: {str(e)}'
            )
    
    def _get_strategy_recommendation(
        self,
        regime: str,
        direction: str,
        adx: float,
        bb_width: float
    ) -> str:
        """Получить рекомендацию по стратегии на основе режима"""
        if regime == 'range':
            return "Range mode: tight LP range (6%), low hedge (40-50%)"
        elif regime == 'trend':
            if direction == 'bullish':
                return "Bullish trend: wide LP range (12%), high hedge (70-85%)"
            else:
                return "Bearish trend: wide LP range (12%), high hedge (70-85%)"
        elif regime == 'breakout_pending':
            return "Breakout pending: prepare for volatility spike, expand LP range"
        elif regime in ['breakout_bullish', 'breakout_bearish']:
            return f"{regime}: adjust hedge immediately, expand LP range to 15%"
        else:
            return "Transition mode: moderate parameters (9% range, 60% hedge)"





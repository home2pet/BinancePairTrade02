"""
Gamma Tracker - расширенный трекинг Gamma Exposure
Включает gamma_pressure = gamma × price_velocity / atr
"""
import logging
import time
import math
from dataclasses import dataclass
from typing import List, Optional, Tuple, Deque
from collections import deque

logger = logging.getLogger("gamma_tracker")


@dataclass
class GammaSnapshot:
    """Снимок Gamma в определенный момент времени"""
    timestamp: float
    gamma_exposure: float  # Gamma exposure в ASTER
    price: float
    price_velocity: float  # Скорость изменения цены (%/час)
    atr: float  # Average True Range


@dataclass
class GammaMetrics:
    """Расширенные метрики Gamma"""
    gamma_exposure: float  # Gamma exposure в ASTER
    gamma_pressure: float  # gamma × price_velocity / atr
    price_velocity: float  # Скорость изменения цены (%/час)
    atr: float  # Average True Range
    volatility: float  # Текущая волатильность
    market_regime: str  # "trending", "ranging", "volatile"
    gamma_history: List[GammaSnapshot]  # История gamma


class GammaTracker:
    """
    Трекер Gamma Exposure с расширенными метриками
    
    Отслеживает:
    - Gamma exposure
    - Gamma pressure (gamma × price_velocity / atr)
    - Price velocity
    - Market regime
    """
    
    def __init__(
        self,
        price_history_window: int = 100,  # Окно истории цен для расчета velocity и ATR
        velocity_period_hours: float = 1.0,  # Период для расчета velocity
        atr_periods: int = 14  # Периоды для расчета ATR
    ):
        self.price_history_window = price_history_window
        self.velocity_period_hours = velocity_period_hours
        self.atr_periods = atr_periods
        
        # История цен для расчета velocity и ATR
        self.price_history: deque = deque(maxlen=price_history_window)
        self.price_timestamps: deque = deque(maxlen=price_history_window)
        
        # История gamma
        self.gamma_history: deque = deque(maxlen=1000)
    
    def update_price(self, price: float):
        """Обновить историю цен"""
        current_time = time.time()
        self.price_history.append(price)
        self.price_timestamps.append(current_time)
    
    def calculate_atr(self) -> float:
        """Рассчитать Average True Range"""
        if len(self.price_history) < 2:
            return 0.0
        
        try:
            # True Range = |price[i] - price[i-1]|
            true_ranges = []
            for i in range(1, len(self.price_history)):
                tr = abs(self.price_history[i] - self.price_history[i-1])
                true_ranges.append(tr)
            
            if not true_ranges:
                return 0.0
            
            # Берем последние atr_periods значений
            periods = min(self.atr_periods, len(true_ranges))
            atr = sum(true_ranges[-periods:]) / periods
            
            return atr
            
        except Exception as e:
            logger.debug(f"[GammaTracker] Error calculating ATR: {e}")
            return 0.0
    
    def calculate_price_velocity(self) -> float:
        """Рассчитать скорость изменения цены (%/час)"""
        if len(self.price_history) < 2:
            return 0.0
        
        try:
            # Находим снимки в пределах velocity_period_hours
            current_time = time.time()
            window_sec = self.velocity_period_hours * 3600
            
            # Ищем самый старый снимок в окне
            oldest_idx = None
            for i, ts in enumerate(self.price_timestamps):
                if current_time - ts <= window_sec:
                    oldest_idx = i
                    break
            
            if oldest_idx is None or oldest_idx >= len(self.price_history) - 1:
                # Недостаточно данных в окне, используем последние два
                if len(self.price_history) >= 2:
                    oldest_price = self.price_history[0]
                    newest_price = self.price_history[-1]
                    oldest_time = self.price_timestamps[0]
                    newest_time = self.price_timestamps[-1]
                else:
                    return 0.0
            else:
                oldest_price = self.price_history[oldest_idx]
                newest_price = self.price_history[-1]
                oldest_time = self.price_timestamps[oldest_idx]
                newest_time = self.price_timestamps[-1]
            
            if oldest_price <= 0 or newest_price <= 0:
                return 0.0
            
            # Рассчитываем процентное изменение
            price_change_pct = ((newest_price - oldest_price) / oldest_price) * 100
            
            # Рассчитываем время в часах
            time_diff_hours = (newest_time - oldest_time) / 3600.0
            if time_diff_hours <= 0:
                return 0.0
            
            # Velocity = изменение цены / время
            velocity = price_change_pct / time_diff_hours
            
            return velocity
            
        except Exception as e:
            logger.debug(f"[GammaTracker] Error calculating price velocity: {e}")
            return 0.0
    
    def calculate_volatility(self) -> float:
        """Рассчитать волатильность на основе ATR"""
        if not self.price_history:
            return 0.0
        
        try:
            atr = self.calculate_atr()
            current_price = self.price_history[-1]
            
            if current_price <= 0:
                return 0.0
            
            # Волатильность = ATR / текущая цена
            volatility = atr / current_price
            
            return max(0.0, min(1.0, volatility))  # Ограничиваем 0-100%
            
        except Exception as e:
            logger.debug(f"[GammaTracker] Error calculating volatility: {e}")
            return 0.0
    
    def detect_market_regime(
        self,
        price_velocity: float,
        volatility: float,
        atr: float
    ) -> str:
        """
        Определить режим рынка на основе метрик
        
        Returns:
            "trending", "ranging", "volatile"
        """
        try:
            # Высокая velocity + средняя волатильность = trending
            if abs(price_velocity) > 2.0 and 0.02 < volatility < 0.10:
                return "trending"
            
            # Низкая velocity + высокая волатильность = volatile
            if abs(price_velocity) < 1.0 and volatility > 0.10:
                return "volatile"
            
            # Низкая velocity + низкая волатильность = ranging
            if abs(price_velocity) < 1.0 and volatility < 0.05:
                return "ranging"
            
            # По умолчанию
            return "ranging"
            
        except Exception as e:
            logger.debug(f"[GammaTracker] Error detecting market regime: {e}")
            return "ranging"
    
    def update(
        self,
        gamma_exposure: float,
        current_price: float
    ) -> GammaMetrics:
        """
        Обновить метрики Gamma
        
        Args:
            gamma_exposure: Gamma exposure в ASTER (из delta_calculator)
            current_price: Текущая цена
            
        Returns:
            GammaMetrics с текущими метриками
        """
        try:
            # Обновляем историю цен
            self.update_price(current_price)
            
            # Рассчитываем метрики
            atr = self.calculate_atr()
            price_velocity = self.calculate_price_velocity()
            volatility = self.calculate_volatility()
            
            # Рассчитываем gamma pressure
            # gamma_pressure = gamma × price_velocity / atr
            if atr > 0:
                gamma_pressure = gamma_exposure * abs(price_velocity) / atr
            else:
                gamma_pressure = 0.0
            
            # Определяем режим рынка
            market_regime = self.detect_market_regime(price_velocity, volatility, atr)
            
            # Создаем снимок
            snapshot = GammaSnapshot(
                timestamp=time.time(),
                gamma_exposure=gamma_exposure,
                price=current_price,
                price_velocity=price_velocity,
                atr=atr
            )
            
            # Добавляем в историю
            self.gamma_history.append(snapshot)
            
            return GammaMetrics(
                gamma_exposure=gamma_exposure,
                gamma_pressure=gamma_pressure,
                price_velocity=price_velocity,
                atr=atr,
                volatility=volatility,
                market_regime=market_regime,
                gamma_history=list(self.gamma_history)
            )
            
        except Exception as e:
            logger.error(f"[GammaTracker] Error updating gamma metrics: {e}", exc_info=True)
            return GammaMetrics(
                gamma_exposure=0.0,
                gamma_pressure=0.0,
                price_velocity=0.0,
                atr=0.0,
                volatility=0.0,
                market_regime="ranging",
                gamma_history=[]
            )
    
    def get_metrics(self) -> GammaMetrics:
        """Получить текущие метрики Gamma"""
        if not self.gamma_history:
            return GammaMetrics(
                gamma_exposure=0.0,
                gamma_pressure=0.0,
                price_velocity=0.0,
                atr=0.0,
                volatility=0.0,
                market_regime="ranging",
                gamma_history=[]
            )
        
        latest = self.gamma_history[-1]
        atr = self.calculate_atr()
        price_velocity = self.calculate_price_velocity()
        volatility = self.calculate_volatility()
        
        if atr > 0:
            gamma_pressure = latest.gamma_exposure * abs(price_velocity) / atr
        else:
            gamma_pressure = 0.0
        
        market_regime = self.detect_market_regime(price_velocity, volatility, atr)
        
        return GammaMetrics(
            gamma_exposure=latest.gamma_exposure,
            gamma_pressure=gamma_pressure,
            price_velocity=price_velocity,
            atr=atr,
            volatility=volatility,
            market_regime=market_regime,
            gamma_history=list(self.gamma_history)
        )




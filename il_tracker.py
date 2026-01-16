"""
IL Tracker - расширенный трекинг Impermanent Loss
Включает IL slope, max IL per cycle, IL budget
"""
import logging
import time
from dataclasses import dataclass, field
from typing import List, Optional, Tuple
from collections import deque

logger = logging.getLogger("il_tracker")


@dataclass
class ILSnapshot:
    """Снимок IL в определенный момент времени"""
    timestamp: float
    il_usd: float
    il_pct: float
    price: float
    aster_in_lp: float
    usdt_in_lp: float


@dataclass
class ILMetrics:
    """Расширенные метрики IL"""
    current_il_usd: float
    current_il_pct: float
    il_slope: float  # dIL/dt (USD/час)
    max_il_per_cycle: float  # Максимальный IL за текущий цикл
    il_budget_remaining: float  # Оставшийся IL budget
    il_history: List[ILSnapshot]  # История IL
    avg_il_24h: float  # Средний IL за 24 часа
    peak_il_24h: float  # Пиковый IL за 24 часа


class ILTracker:
    """
    Трекер Impermanent Loss с расширенными метриками
    
    Отслеживает:
    - Текущий IL
    - IL slope (скорость изменения)
    - Максимальный IL за цикл
    - IL budget
    """
    
    def __init__(
        self,
        il_budget_usd: float = 10.0,  # IL budget в USD
        history_window_hours: float = 24.0,  # Окно истории для расчета slope
        cycle_reset_threshold_hours: float = 168.0  # Сброс цикла через неделю
    ):
        self.il_budget_usd = il_budget_usd
        self.history_window_hours = history_window_hours
        self.cycle_reset_threshold_hours = cycle_reset_threshold_hours
        
        # История IL
        self.il_history: deque = deque(maxlen=1000)  # Ограничиваем размер
        
        # Начальные значения
        self.initial_price: Optional[float] = None
        self.initial_aster: Optional[float] = None
        self.initial_usdt: Optional[float] = None
        self.cycle_start_time: float = time.time()
        self.cycle_max_il: float = 0.0
    
    def set_initial_position(
        self,
        aster_amount: float,
        usdt_amount: float,
        price: float
    ):
        """Установить начальную позицию для расчета IL"""
        self.initial_price = price
        self.initial_aster = aster_amount
        self.initial_usdt = usdt_amount
        self.cycle_start_time = time.time()
        self.cycle_max_il = 0.0
        
        logger.info(f"[ILTracker] Initial position set: {aster_amount:.4f} ASTER, {usdt_amount:.4f} USDT @ {price:.6f}")
    
    def calculate_il(
        self,
        current_price: float,
        current_aster: float,
        current_usdt: float
    ) -> Tuple[float, float]:
        """
        Рассчитать текущий IL
        
        Returns:
            (il_usd, il_pct)
        """
        if not self.initial_price or not self.initial_aster or not self.initial_usdt:
            return 0.0, 0.0
        
        try:
            # Стоимость, если бы просто держали
            held_value = self.initial_aster * current_price + self.initial_usdt
            
            # Текущая стоимость в LP
            lp_value = current_aster * current_price + current_usdt
            
            # Impermanent Loss
            il_usd = held_value - lp_value
            il_pct = (il_usd / held_value * 100) if held_value > 0 else 0.0
            
            return il_usd, il_pct
            
        except Exception as e:
            logger.error(f"[ILTracker] Error calculating IL: {e}", exc_info=True)
            return 0.0, 0.0
    
    def update(
        self,
        current_price: float,
        current_aster: float,
        current_usdt: float
    ) -> ILMetrics:
        """
        Обновить метрики IL
        
        Returns:
            ILMetrics с текущими метриками
        """
        try:
            # Рассчитываем текущий IL
            il_usd, il_pct = self.calculate_il(current_price, current_aster, current_usdt)
            
            # Создаем снимок
            snapshot = ILSnapshot(
                timestamp=time.time(),
                il_usd=il_usd,
                il_pct=il_pct,
                price=current_price,
                aster_in_lp=current_aster,
                usdt_in_lp=current_usdt
            )
            
            # Добавляем в историю
            self.il_history.append(snapshot)
            
            # Обновляем максимальный IL за цикл
            if il_usd > self.cycle_max_il:
                self.cycle_max_il = il_usd
            
            # Проверяем, нужно ли сбросить цикл
            current_time = time.time()
            if current_time - self.cycle_start_time > self.cycle_reset_threshold_hours * 3600:
                logger.info(f"[ILTracker] Resetting cycle: max IL was {self.cycle_max_il:.4f} USDC")
                self.cycle_start_time = current_time
                self.cycle_max_il = il_usd
            
            # Рассчитываем IL slope (dIL/dt)
            il_slope = self._calculate_il_slope()
            
            # Рассчитываем IL budget remaining
            il_budget_remaining = max(0.0, self.il_budget_usd - il_usd)
            
            # Статистика за 24 часа
            avg_il_24h, peak_il_24h = self._calculate_24h_stats()
            
            return ILMetrics(
                current_il_usd=il_usd,
                current_il_pct=il_pct,
                il_slope=il_slope,
                max_il_per_cycle=self.cycle_max_il,
                il_budget_remaining=il_budget_remaining,
                il_history=list(self.il_history),
                avg_il_24h=avg_il_24h,
                peak_il_24h=peak_il_24h
            )
            
        except Exception as e:
            logger.error(f"[ILTracker] Error updating IL metrics: {e}", exc_info=True)
            return ILMetrics(
                current_il_usd=0.0,
                current_il_pct=0.0,
                il_slope=0.0,
                max_il_per_cycle=0.0,
                il_budget_remaining=self.il_budget_usd,
                il_history=[],
                avg_il_24h=0.0,
                peak_il_24h=0.0
            )
    
    def _calculate_il_slope(self) -> float:
        """Рассчитать IL slope (dIL/dt) в USD/час"""
        if len(self.il_history) < 2:
            return 0.0
        
        try:
            # Берем последние снимки в пределах окна истории
            current_time = time.time()
            window_sec = self.history_window_hours * 3600
            
            recent_snapshots = [
                s for s in self.il_history
                if current_time - s.timestamp <= window_sec
            ]
            
            if len(recent_snapshots) < 2:
                return 0.0
            
            # Линейная регрессия для расчета slope
            # slope = (IL_new - IL_old) / (time_new - time_old)
            oldest = recent_snapshots[0]
            newest = recent_snapshots[-1]
            
            time_diff_hours = (newest.timestamp - oldest.timestamp) / 3600.0
            if time_diff_hours <= 0:
                return 0.0
            
            il_diff = newest.il_usd - oldest.il_usd
            slope = il_diff / time_diff_hours
            
            return slope
            
        except Exception as e:
            logger.debug(f"[ILTracker] Error calculating IL slope: {e}")
            return 0.0
    
    def _calculate_24h_stats(self) -> Tuple[float, float]:
        """Рассчитать средний и пиковый IL за 24 часа"""
        current_time = time.time()
        window_sec = 24 * 3600
        
        recent_snapshots = [
            s for s in self.il_history
            if current_time - s.timestamp <= window_sec
        ]
        
        if not recent_snapshots:
            return 0.0, 0.0
        
        il_values = [s.il_usd for s in recent_snapshots]
        avg_il = sum(il_values) / len(il_values)
        peak_il = max(il_values)
        
        return avg_il, peak_il
    
    def get_metrics(self) -> ILMetrics:
        """Получить текущие метрики IL"""
        if not self.il_history:
            return ILMetrics(
                current_il_usd=0.0,
                current_il_pct=0.0,
                il_slope=0.0,
                max_il_per_cycle=0.0,
                il_budget_remaining=self.il_budget_usd,
                il_history=[],
                avg_il_24h=0.0,
                peak_il_24h=0.0
            )
        
        latest = self.il_history[-1]
        il_slope = self._calculate_il_slope()
        avg_il_24h, peak_il_24h = self._calculate_24h_stats()
        il_budget_remaining = max(0.0, self.il_budget_usd - latest.il_usd)
        
        return ILMetrics(
            current_il_usd=latest.il_usd,
            current_il_pct=latest.il_pct,
            il_slope=il_slope,
            max_il_per_cycle=self.cycle_max_il,
            il_budget_remaining=il_budget_remaining,
            il_history=list(self.il_history),
            avg_il_24h=avg_il_24h,
            peak_il_24h=peak_il_24h
        )




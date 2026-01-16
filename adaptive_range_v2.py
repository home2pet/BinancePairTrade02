"""
AdaptiveRange v2 - переписанная версия с gamma-target width, IL budget constraint,
volatility expansion buffer, center = VWAP/EMA/position hybrid, hysteresis и freeze logic
"""
import logging
import math
import time
from typing import List, Optional, Tuple, Deque
from dataclasses import dataclass
from collections import deque

logger = logging.getLogger("adaptive_range_v2")


@dataclass
class AdaptiveRangeV2Result:
    """Результат расчета адаптивного диапазона v2"""
    range_pct: float  # Ширина диапазона в процентах
    tick_lower: int
    tick_upper: int
    center_price: float  # Центр диапазона (VWAP/EMA/position hybrid)
    center_tick: int
    volatility_pct: float
    gamma_target: float  # Целевой gamma
    il_budget_used: float  # Использованный IL budget
    reason: str  # Объяснение выбора диапазона
    is_frozen: bool  # Заморожен ли диапазон
    freeze_reason: Optional[str] = None


class AdaptiveRangeV2:
    """
    AdaptiveRange v2 - улучшенная версия с:
    - gamma-target width
    - volatility expansion buffer
    - IL budget constraint
    - center = VWAP / EMA / position hybrid
    - hysteresis и freeze logic
    """
    
    def __init__(
        self,
        min_range_pct: float = 0.06,  # Минимальная ширина диапазона
        max_range_pct: float = 0.20,  # Максимальная ширина диапазона
        gamma_target_min: float = 0.1,  # Минимальный целевой gamma
        gamma_target_max: float = 0.5,  # Максимальный целевой gamma
        il_budget_max_pct: float = 2.0,  # Максимальный IL budget (% от позиции)
        volatility_expansion_buffer: float = 1.5,  # Буфер для расширения волатильности
        ema_period: int = 20,  # Период EMA для центра
        vwap_period: int = 24,  # Период VWAP для центра (часы)
        tick_spacing: int = 10,  # Tick spacing для fee tier
        freeze_threshold_gamma: float = 0.8,  # Порог gamma для заморозки
        freeze_threshold_volatility: float = 0.15,  # Порог волатильности для заморозки
        hysteresis_pct: float = 0.05,  # Гистерезис для предотвращения частых изменений
        range_update_cooldown_minutes: float = 60.0  # HARDENING: Cooldown для range updates (минуты)
    ):
        self.min_range_pct = min_range_pct
        self.max_range_pct = max_range_pct
        self.gamma_target_min = gamma_target_min
        self.gamma_target_max = gamma_target_max
        self.il_budget_max_pct = il_budget_max_pct
        self.volatility_expansion_buffer = volatility_expansion_buffer
        self.ema_period = ema_period
        self.vwap_period = vwap_period
        self.tick_spacing = tick_spacing
        self.freeze_threshold_gamma = freeze_threshold_gamma
        self.freeze_threshold_volatility = freeze_threshold_volatility
        self.hysteresis_pct = hysteresis_pct
        self.range_update_cooldown_minutes = range_update_cooldown_minutes  # HARDENING
        
        # Состояние для hysteresis и freeze
        self.current_range_pct: Optional[float] = None
        self.is_frozen: bool = False
        self.freeze_reason: Optional[str] = None
        self.freeze_start_time: Optional[float] = None
        self.last_update_time: float = time.time()
        self.last_range_update_time: float = 0.0  # HARDENING: Время последнего range update
        
        # История для EMA и VWAP
        self.price_history: Deque[float] = deque(maxlen=1000)
        self.volume_history: Deque[float] = deque(maxlen=1000)
        self.timestamp_history: Deque[float] = deque(maxlen=1000)
    
    def update_price_history(self, price: float, volume: float = 0.0):
        """Обновить историю цен для расчета EMA и VWAP"""
        current_time = time.time()
        self.price_history.append(price)
        self.volume_history.append(volume)
        self.timestamp_history.append(current_time)
    
    def calculate_ema(self, period: Optional[int] = None) -> float:
        """Рассчитать EMA цены"""
        if not self.price_history:
            return 0.0
        
        period = period or self.ema_period
        period = min(period, len(self.price_history))
        
        if period <= 0:
            return self.price_history[-1]
        
        # Простая EMA
        alpha = 2.0 / (period + 1.0)
        ema = self.price_history[0]
        
        for price in list(self.price_history)[-period:]:
            ema = alpha * price + (1 - alpha) * ema
        
        return ema
    
    def calculate_vwap(self, period_hours: Optional[float] = None) -> float:
        """Рассчитать VWAP за период"""
        if not self.price_history or not self.volume_history:
            return self.price_history[-1] if self.price_history else 0.0
        
        period_hours = period_hours or self.vwap_period
        current_time = time.time()
        cutoff_time = current_time - (period_hours * 3600)
        
        # Фильтруем данные за период
        prices = []
        volumes = []
        for i, ts in enumerate(self.timestamp_history):
            if ts >= cutoff_time:
                prices.append(self.price_history[i])
                volumes.append(self.volume_history[i] if i < len(self.volume_history) else 0.0)
        
        if not prices:
            return self.price_history[-1] if self.price_history else 0.0
        
        # VWAP = sum(price * volume) / sum(volume)
        total_value = sum(p * v for p, v in zip(prices, volumes))
        total_volume = sum(volumes)
        
        if total_volume > 0:
            return total_value / total_volume
        else:
            # Если нет объема, используем среднюю цену
            return sum(prices) / len(prices)
    
    def calculate_center_price(
        self,
        current_price: float,
        position_center: Optional[float] = None
    ) -> float:
        """
        Рассчитать центр диапазона как hybrid VWAP/EMA/position
        
        Args:
            current_price: Текущая цена
            position_center: Центр текущей позиции (опционально)
            
        Returns:
            Центр диапазона
        """
        try:
            # Рассчитываем EMA и VWAP
            ema = self.calculate_ema()
            vwap = self.calculate_vwap()
            
            # Hybrid: 40% VWAP + 30% EMA + 20% current + 10% position (если есть)
            weights = [0.4, 0.3, 0.2, 0.1]
            values = [vwap, ema, current_price]
            
            if position_center is not None and position_center > 0:
                values.append(position_center)
            else:
                # Если нет position_center, перераспределяем веса
                weights = [0.5, 0.3, 0.2]
            
            center = sum(w * v for w, v in zip(weights, values))
            
            return center
            
        except Exception as e:
            logger.error(f"[AdaptiveRangeV2] Error calculating center price: {e}", exc_info=True)
            return current_price
    
    def calculate_gamma_target_range(
        self,
        gamma_pressure: float,
        current_range_pct: Optional[float] = None
    ) -> float:
        """
        Рассчитать ширину диапазона на основе gamma target
        
        Args:
            gamma_pressure: Текущий gamma pressure
            current_range_pct: Текущая ширина диапазона (для hysteresis)
            
        Returns:
            Целевая ширина диапазона в процентах
        """
        try:
            # Высокий gamma pressure → узкий диапазон (больше fees, но больше IL risk)
            # Низкий gamma pressure → широкий диапазон (меньше fees, но меньше IL risk)
            
            # Нормализуем gamma pressure к диапазону [0, 1]
            normalized_gamma = max(0.0, min(1.0, gamma_pressure / self.gamma_target_max))
            
            # Инвертируем: высокий gamma → узкий диапазон
            # gamma_target = gamma_target_max - normalized_gamma * (gamma_target_max - gamma_target_min)
            # Но мы используем gamma pressure напрямую для расчета ширины
            
            # Формула: range = max_range - (normalized_gamma * (max_range - min_range))
            target_range = self.max_range_pct - (normalized_gamma * (self.max_range_pct - self.min_range_pct))
            
            # Применяем hysteresis
            if current_range_pct is not None:
                # Если изменение меньше hysteresis_pct, оставляем текущий диапазон
                if abs(target_range - current_range_pct) < self.hysteresis_pct:
                    return current_range_pct
            
            return max(self.min_range_pct, min(self.max_range_pct, target_range))
            
        except Exception as e:
            logger.error(f"[AdaptiveRangeV2] Error calculating gamma target range: {e}", exc_info=True)
            return self.min_range_pct
    
    def check_freeze_conditions(
        self,
        gamma_pressure: float,
        volatility: float,
        il_pct: float,
        gamma_paid_for_il: bool = False  # HARDENING: gamma оплачивает IL
    ) -> Tuple[bool, Optional[str]]:
        """
        HARDENING: Проверить условия для заморозки диапазона
        
        Returns:
            (should_freeze, reason)
        """
        # HARDENING: gamma_paid_for_IL → заморозка
        if gamma_paid_for_il:
            return True, f"Gamma paid for IL: range frozen to prevent IL growth"
        
        # Высокий gamma pressure → заморозка
        if gamma_pressure > self.freeze_threshold_gamma:
            return True, f"High gamma pressure: {gamma_pressure:.3f} > {self.freeze_threshold_gamma}"
        
        # Высокая волатильность → заморозка
        if volatility > self.freeze_threshold_volatility:
            return True, f"High volatility: {volatility:.2%} > {self.freeze_threshold_volatility:.2%}"
        
        # IL близок к budget → заморозка
        if il_pct >= self.il_budget_max_pct * 0.9:
            return True, f"IL approaching budget: {il_pct:.2f}% >= {self.il_budget_max_pct * 0.9:.2f}%"
        
        return False, None
    
    def check_range_update_cooldown(self) -> Tuple[bool, Optional[str]]:
        """
        HARDENING: Проверить cooldown для range updates
        
        Returns:
            (can_update, reason)
        """
        current_time = time.time()
        time_since_last_update = (current_time - self.last_range_update_time) / 60.0  # В минутах
        
        if time_since_last_update < self.range_update_cooldown_minutes:
            cooldown_remaining = self.range_update_cooldown_minutes - time_since_last_update
            return False, f"Range update cooldown: {cooldown_remaining:.1f} minutes remaining"
        
        return True, None
    
    def calculate_adaptive_range(
        self,
        current_price: float,
        current_tick: int,
        gamma_pressure: float,
        volatility: float,
        il_pct: float,
        price_history: Optional[List[float]] = None,
        position_center: Optional[float] = None,
        il_budget_used_pct: Optional[float] = None
    ) -> AdaptiveRangeV2Result:
        """
        Рассчитать адаптивный диапазон v2
        
        Args:
            current_price: Текущая цена
            current_tick: Текущий тик
            gamma_pressure: Текущий gamma pressure
            volatility: Текущая волатильность
            il_pct: Текущий IL в процентах
            price_history: История цен (опционально)
            position_center: Центр текущей позиции (опционально)
            il_budget_used_pct: Использованный IL budget в процентах (опционально)
            
        Returns:
            AdaptiveRangeV2Result
        """
        try:
            # Обновляем историю цен
            if price_history:
                for price in price_history[-100:]:  # Последние 100 цен
                    self.update_price_history(price)
            else:
                self.update_price_history(current_price)
            
            # HARDENING: Проверяем cooldown для range updates
            can_update, cooldown_reason = self.check_range_update_cooldown()
            if not can_update and not self.is_frozen:
                # Cooldown активен, но не заморожен - возвращаем текущий диапазон
                if self.current_range_pct is not None:
                    range_pct = self.current_range_pct
                else:
                    range_pct = self.min_range_pct
                
                # Возвращаем текущий диапазон без изменений
                center_price = self.calculate_center_price(current_price, position_center)
                center_tick = self.price_to_tick(center_price)
                tick_spread = max(int(abs(center_tick) * range_pct / 2.0), 100)
                tick_lower = ((center_tick - tick_spread) // self.tick_spacing) * self.tick_spacing
                tick_upper = ((center_tick + tick_spread) // self.tick_spacing) * self.tick_spacing
                
                return AdaptiveRangeV2Result(
                    range_pct=range_pct,
                    tick_lower=tick_lower,
                    tick_upper=tick_upper,
                    center_price=center_price,
                    center_tick=center_tick,
                    volatility_pct=volatility,
                    gamma_target=gamma_pressure,
                    il_budget_used=il_budget_used_pct or 0.0,
                    reason=f"Range update cooldown: {cooldown_reason}",
                    is_frozen=False,
                    freeze_reason=None
                )
            
            # HARDENING: Проверяем условия заморозки (включая gamma_paid_for_IL)
            should_freeze, freeze_reason = self.check_freeze_conditions(gamma_pressure, volatility, il_pct, gamma_paid_for_il)
            
            if should_freeze:
                if not self.is_frozen:
                    self.is_frozen = True
                    self.freeze_reason = freeze_reason
                    self.freeze_start_time = time.time()
                    logger.warning(f"[AdaptiveRangeV2] 🧊 FREEZING range: {freeze_reason}")
                
                # Если заморожен, возвращаем текущий диапазон (если есть) или минимальный
                if self.current_range_pct is not None:
                    range_pct = self.current_range_pct
                else:
                    range_pct = self.min_range_pct
            else:
                # Снимаем заморозку если условия изменились
                if self.is_frozen:
                    logger.info(f"[AdaptiveRangeV2] 🔓 UNFREEZING range: conditions improved")
                    self.is_frozen = False
                    self.freeze_reason = None
                    self.freeze_start_time = None
                
                # Рассчитываем gamma-target width
                range_pct = self.calculate_gamma_target_range(gamma_pressure, self.current_range_pct)
                
                # Применяем volatility expansion buffer
                # При высокой волатильности расширяем диапазон
                if volatility > 0.10:  # Высокая волатильность
                    range_pct *= self.volatility_expansion_buffer
                    range_pct = min(range_pct, self.max_range_pct)
                
                # Применяем IL budget constraint
                # Если IL budget использован, расширяем диапазон для снижения IL
                if il_budget_used_pct is not None and il_budget_used_pct > 0.5:
                    # Использовано >50% budget → расширяем на 20%
                    range_pct *= 1.2
                    range_pct = min(range_pct, self.max_range_pct)
            
            # Рассчитываем центр диапазона
            center_price = self.calculate_center_price(current_price, position_center)
            center_tick = self.price_to_tick(center_price)
            
            # Рассчитываем тики
            range_half_pct = range_pct / 2.0
            tick_spread = max(int(abs(center_tick) * range_half_pct), 100)
            
            # Выравниваем по tick_spacing
            tick_lower = ((center_tick - tick_spread) // self.tick_spacing) * self.tick_spacing
            tick_upper = ((center_tick + tick_spread) // self.tick_spacing) * self.tick_spacing
            
            # Защита от некорректных значений
            if tick_lower >= tick_upper:
                tick_upper = tick_lower + self.tick_spacing
            
            # Обновляем текущий диапазон
            self.current_range_pct = range_pct
            self.last_update_time = time.time()
            
            # HARDENING: Обновляем время последнего range update (только если диапазон изменился)
            if not self.is_frozen and can_update:
                self.last_range_update_time = time.time()
            
            # Формируем reason
            reason_parts = [
                f"gamma_pressure={gamma_pressure:.3f}",
                f"vol={volatility:.2%}",
                f"il={il_pct:.2f}%",
                f"range={range_pct:.1%}"
            ]
            if self.is_frozen:
                reason_parts.append(f"FROZEN: {self.freeze_reason}")
            reason = ", ".join(reason_parts)
            
            logger.info(
                f"[AdaptiveRangeV2] Range: {range_pct:.1%}, "
                f"center={center_price:.6f}, "
                f"ticks=[{tick_lower}, {tick_upper}], "
                f"frozen={self.is_frozen}"
            )
            
            return AdaptiveRangeV2Result(
                range_pct=range_pct,
                tick_lower=tick_lower,
                tick_upper=tick_upper,
                center_price=center_price,
                center_tick=center_tick,
                volatility_pct=volatility,
                gamma_target=gamma_pressure,
                il_budget_used=il_budget_used_pct or 0.0,
                reason=reason,
                is_frozen=self.is_frozen,
                freeze_reason=self.freeze_reason
            )
            
        except Exception as e:
            logger.error(f"[AdaptiveRangeV2] Error calculating adaptive range: {e}", exc_info=True)
            # Fallback на минимальный диапазон
            tick_spread = max(int(abs(current_tick) * self.min_range_pct), 100)
            tick_lower = ((current_tick - tick_spread) // self.tick_spacing) * self.tick_spacing
            tick_upper = ((current_tick + tick_spread) // self.tick_spacing) * self.tick_spacing
            
            return AdaptiveRangeV2Result(
                range_pct=self.min_range_pct,
                tick_lower=tick_lower,
                tick_upper=tick_upper,
                center_price=current_price,
                center_tick=current_tick,
                volatility_pct=0.05,
                gamma_target=0.0,
                il_budget_used=0.0,
                reason=f"Error: {e}",
                is_frozen=False
            )
    
    def price_to_tick(self, price: float, token0_decimals: int = 18, token1_decimals: int = 18) -> int:
        """Конвертация цены в тик"""
        if price <= 0:
            return 0
        adjusted_price = price / (10 ** (token1_decimals - token0_decimals))
        tick = math.log(adjusted_price, 1.0001)
        return int(tick)


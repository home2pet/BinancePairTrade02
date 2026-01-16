"""
Модуль для расчета Delta Exposure и метрик прибыльности LP позиций.

Delta Exposure - это НЕ просто количество токенов в LP позиции.
Это чувствительность стоимости позиции к изменению цены (dValue/dPrice).

Для Uniswap V3 / PancakeSwap V3:
- Когда цена ниже диапазона: delta = 1 (вся ликвидность в ASTER)
- Когда цена выше диапазона: delta = 0 (вся ликвидность в USDT)
- Когда цена в диапазоне: delta варьируется от 0 до 1
"""

import math
import logging
from typing import Dict, Any, Optional, Tuple
from dataclasses import dataclass, field
from datetime import datetime
import time

logger = logging.getLogger("delta_calculator")

Q96 = 2 ** 96


@dataclass
class DeltaExposure:
    """Результат расчета delta exposure"""
    # Основные значения
    delta: float  # Delta exposure (0-1), показывает % эффективной экспозиции к ASTER
    delta_aster: float  # Эквивалент в ASTER для хеджирования
    
    # Детали позиции
    aster_in_lp: float  # Реальное количество ASTER в LP
    usdt_in_lp: float  # Реальное количество USDT в LP
    
    # Цены диапазона
    current_price: float
    price_lower: float
    price_upper: float
    
    # Статус
    position_status: str  # "IN_RANGE", "BELOW_RANGE", "ABOVE_RANGE"
    
    # Метрики
    concentration_factor: float  # Насколько узкий диапазон (выше = более рискованно)


@dataclass
class ProfitabilityMetrics:
    """Метрики прибыльности: IL vs Fees"""
    # Impermanent Loss
    impermanent_loss_usd: float
    impermanent_loss_pct: float
    
    # Комиссии
    fees_earned_usd: float
    fees_earned_token0: float  # В ASTER
    fees_earned_token1: float  # В USDT
    
    # Funding
    funding_earned_usd: float  # Положительный = получаем, отрицательный = платим
    funding_rate_apr: float  # Годовая ставка funding
    
    # Прогноз (без default - должны быть до полей с default)
    projected_daily_fees: float
    projected_daily_funding: float
    break_even_days: float  # Дней до безубыточности (если убыточно)
    
    # Временные метки (без default - должны быть до полей с default)
    position_age_hours: float
    
    # Итог (без default - должны быть до полей с default)
    net_profit_usd: float  # fees + funding - IL - trading_fees + realized_pnl
    net_profit_pct: float
    is_profitable: bool
    
    # НОВОЕ: Trading costs (с default - должны быть в конце)
    trading_fees_usd: float = 0.0  # Комиссии за сделки на Hyperliquid
    realized_pnl_usd: float = 0.0  # Реализованный PnL из закрытых позиций
    last_update: float = field(default_factory=time.time)


class DeltaCalculator:
    """Калькулятор Delta Exposure для LP позиций"""
    
    def __init__(self, token0_decimals: int = 18, token1_decimals: int = 18):
        self.token0_decimals = token0_decimals
        self.token1_decimals = token1_decimals
        
        # Кэш для метрик
        self._profitability_cache: Optional[ProfitabilityMetrics] = None
        self._delta_cache: Optional[DeltaExposure] = None
        self._cache_time = 0
        self._cache_ttl = 5.0  # секунд
        
        # История для расчета APR
        self.fees_history: list = []  # [(timestamp, fees_usd)]
        self.funding_history: list = []  # [(timestamp, funding_usd)]
        
        # Начальные данные позиции
        self.initial_aster_amount: float = 0.0
        self.initial_usdt_amount: float = 0.0
        self.initial_price: float = 0.0
        self.position_created_time: float = 0.0
        
        # Начальные значения fees и funding (для расчета прибыльности только за период работы бота)
        self.initial_fees_token0: float = 0.0  # Начальные fees в token0 (ASTER)
        self.initial_fees_token1: float = 0.0  # Начальные fees в token1 (USDT)
        self.initial_funding_total: float = 0.0  # Начальный cumulative funding
    
    def tick_to_price(self, tick: int) -> float:
        """Конвертация тика в цену"""
        return (1.0001 ** tick) * (10 ** (self.token1_decimals - self.token0_decimals))
    
    def price_to_sqrt_price(self, price: float) -> float:
        """Конвертация цены в sqrt price"""
        adjusted_price = price / (10 ** (self.token1_decimals - self.token0_decimals))
        return math.sqrt(adjusted_price) if adjusted_price > 0 else 0
    
    def calculate_delta_exposure(
        self,
        current_price: float,
        tick_lower: int,
        tick_upper: int,
        liquidity: int,
        aster_in_lp: float,
        usdt_in_lp: float
    ) -> DeltaExposure:
        """
        Рассчитать Delta Exposure для LP позиции.
        
        Delta показывает эффективную экспозицию к ASTER:
        - delta = 1: полная экспозиция (как если бы держали чистый ASTER)
        - delta = 0: нет экспозиции (как если бы держали чистый USDT)
        - delta = 0.5: 50% экспозиция
        
        Формула для concentrated liquidity:
        delta = (sqrt(P_upper) - sqrt(P)) / (sqrt(P_upper) - sqrt(P_lower))
        
        Где P - текущая цена, P_lower и P_upper - границы диапазона.
        """
        try:
            # Конвертируем тики в цены
            price_lower = self.tick_to_price(tick_lower)
            price_upper = self.tick_to_price(tick_upper)
            
            # Определяем статус позиции
            if current_price <= price_lower:
                position_status = "BELOW_RANGE"
                delta = 1.0  # Вся ликвидность в ASTER
            elif current_price >= price_upper:
                position_status = "ABOVE_RANGE"
                delta = 0.0  # Вся ликвидность в USDT
            else:
                position_status = "IN_RANGE"
                # Формула delta для concentrated liquidity
                sqrt_p = math.sqrt(current_price)
                sqrt_p_lower = math.sqrt(price_lower)
                sqrt_p_upper = math.sqrt(price_upper)
                
                if sqrt_p_upper > sqrt_p_lower:
                    delta = (sqrt_p_upper - sqrt_p) / (sqrt_p_upper - sqrt_p_lower)
                else:
                    delta = 0.5  # Fallback
            
            # Ограничиваем delta в [0, 1]
            delta = max(0.0, min(1.0, delta))
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: delta_aster должен быть равен РЕАЛЬНОМУ количеству ASTER в LP!
            # Проблема: старая формула использовала полную стоимость LP (aster_in_lp * price + usdt_in_lp),
            # что давало завышенные значения, особенно когда usdt_in_lp велико.
            # 
            # delta показывает эффективную экспозицию к ASTER:
            # - delta = 1.0: полная экспозиция (весь LP в ASTER, нужно хеджировать весь ASTER)
            # - delta = 0.5: 50% экспозиция (50% LP в ASTER, нужно хеджировать 50% ASTER)
            # - delta = 0.0: нет экспозиции (весь LP в USDT, не нужно хеджировать)
            #
            # Для хеджирования нам нужно хеджировать только реальный ASTER в LP, скорректированный на delta:
            # delta_aster = aster_in_lp * delta
            #
            # НО! Если delta показывает эффективную экспозицию, а не долю ликвидности,
            # то правильнее использовать просто aster_in_lp для хеджирования.
            # Однако, если цена в нижней части диапазона (delta близок к 1), вся ликвидность в ASTER,
            # и нужно хеджировать весь aster_in_lp. Если в верхней части (delta близок к 0),
            # вся ликвидность в USDT, и хеджировать не нужно (но у нас всё равно есть aster_in_lp).
            #
            # КРИТИЧЕСКОЕ: Для concentrated liquidity, если у нас есть aster_in_lp в LP,
            # нам нужно хеджировать этот ASTER независимо от delta, так как это реальный ASTER,
            # который мы держим. Delta показывает только, как изменится позиция при движении цены.
            #
            # ПРАВИЛЬНАЯ формула: delta_aster = aster_in_lp (реальное количество ASTER в LP)
            # Это то количество ASTER, которое нужно хеджировать через шорт на Hyperliquid.
            delta_aster = aster_in_lp
            
            # Коэффициент концентрации (насколько узкий диапазон)
            price_range_pct = (price_upper - price_lower) / current_price if current_price > 0 else 1
            concentration_factor = 1.0 / price_range_pct if price_range_pct > 0 else 1.0
            
            result = DeltaExposure(
                delta=delta,
                delta_aster=delta_aster,
                aster_in_lp=aster_in_lp,
                usdt_in_lp=usdt_in_lp,
                current_price=current_price,
                price_lower=price_lower,
                price_upper=price_upper,
                position_status=position_status,
                concentration_factor=concentration_factor
            )
            
            logger.info(f"[Delta] Exposure: delta={delta:.4f}, delta_aster={delta_aster:.4f} ASTER, "
                       f"status={position_status}, price_range=[{price_lower:.6f}, {price_upper:.6f}]")
            
            self._delta_cache = result
            self._cache_time = time.time()
            
            return result
            
        except Exception as e:
            logger.error(f"[Delta] Error calculating delta exposure: {e}", exc_info=True)
            # Fallback: используем количество ASTER как delta_aster
            return DeltaExposure(
                delta=1.0,
                delta_aster=aster_in_lp,
                aster_in_lp=aster_in_lp,
                usdt_in_lp=usdt_in_lp,
                current_price=current_price,
                price_lower=0,
                price_upper=0,
                position_status="UNKNOWN",
                concentration_factor=1.0
            )
    
    def calculate_gamma_exposure(
        self,
        current_price: float,
        tick_lower: int,
        tick_upper: int,
        liquidity: int,
        aster_in_lp: float,
        usdt_in_lp: float
    ) -> float:
        """
        ОПТИМИЗАЦИЯ 3: Рассчитать Gamma Exposure для LP позиции.
        
        Gamma показывает, как быстро меняется Delta при изменении цены.
        Для concentrated liquidity:
        gamma ≈ (liquidity / price^2) * concentration_factor
        
        Args:
            current_price: Текущая цена
            tick_lower: Нижний тик диапазона
            tick_upper: Верхний тик диапазона
            liquidity: Ликвидность позиции
            aster_in_lp: Количество ASTER в LP
            usdt_in_lp: Количество USDT в LP
            
        Returns:
            gamma_aster: Gamma exposure в ASTER (для корректировки хеджа)
        """
        try:
            # Конвертируем тики в цены
            price_lower = self.tick_to_price(tick_lower)
            price_upper = self.tick_to_price(tick_upper)
            
            # Коэффициент концентрации (насколько узкий диапазон)
            price_range_pct = (price_upper - price_lower) / current_price if current_price > 0 else 1
            concentration_factor = 1.0 / price_range_pct if price_range_pct > 0 else 1.0
            
            # Gamma для concentrated liquidity позиции
            # Gamma = d²Value/dPrice² ≈ liquidity / (price^2 * range_width)
            if current_price > 0 and price_range_pct > 0:
                # Упрощенная формула gamma для Uniswap V3
                # Более точная формула требует расчета второй производной
                lp_value_usd = aster_in_lp * current_price + usdt_in_lp
                gamma_factor = (liquidity / (current_price ** 2)) * concentration_factor if liquidity > 0 else 0
                
                # Конвертируем в ASTER эквивалент
                gamma_aster = gamma_factor * lp_value_usd / current_price if current_price > 0 else 0
                
                # Ограничиваем разумными пределами
                gamma_aster = max(-aster_in_lp * 2, min(aster_in_lp * 2, gamma_aster))
                
                logger.debug(f"[Gamma] Exposure: {gamma_aster:.4f} ASTER, concentration={concentration_factor:.2f}")
                return gamma_aster
            else:
                return 0.0
                
        except Exception as e:
            logger.warning(f"[Gamma] Error calculating gamma exposure: {e}")
            return 0.0
    
    def calculate_impermanent_loss(
        self,
        initial_price: float,
        current_price: float,
        initial_aster: float,
        initial_usdt: float,
        current_aster: float,
        current_usdt: float
    ) -> Tuple[float, float]:
        """
        Рассчитать Impermanent Loss.
        
        IL = (Value if held) - (Value in LP)
        
        Returns: (il_usd, il_pct)
        """
        try:
            # Стоимость, если бы просто держали
            held_value = initial_aster * current_price + initial_usdt
            
            # Текущая стоимость в LP
            lp_value = current_aster * current_price + current_usdt
            
            # Impermanent Loss
            il_usd = held_value - lp_value
            il_pct = (il_usd / held_value * 100) if held_value > 0 else 0
            
            logger.debug(f"[IL] Held value: {held_value:.2f}, LP value: {lp_value:.2f}, "
                        f"IL: {il_usd:.2f} USDC ({il_pct:.2f}%)")
            
            return il_usd, il_pct
            
        except Exception as e:
            logger.error(f"[IL] Error calculating IL: {e}")
            return 0.0, 0.0
    
    def set_initial_position(
        self,
        aster_amount: float,
        usdt_amount: float,
        price: float,
        initial_fees_token0: float = 0.0,
        initial_fees_token1: float = 0.0,
        initial_funding_total: float = 0.0
    ):
        """
        Установить начальные данные позиции для расчета IL и прибыльности.
        
        Args:
            aster_amount: Начальное количество ASTER в LP
            usdt_amount: Начальное количество USDT в LP
            price: Начальная цена
            initial_fees_token0: Начальные накопленные fees в token0 (ASTER) - для корректного расчета прибыльности
            initial_fees_token1: Начальные накопленные fees в token1 (USDT) - для корректного расчета прибыльности
            initial_funding_total: Начальный cumulative funding - для корректного расчета прибыльности
        """
        self.initial_aster_amount = aster_amount
        self.initial_usdt_amount = usdt_amount
        self.initial_price = price
        self.position_created_time = time.time()
        
        # Сохраняем начальные значения fees и funding для корректного расчета прибыльности
        self.initial_fees_token0 = initial_fees_token0
        self.initial_fees_token1 = initial_fees_token1
        self.initial_funding_total = initial_funding_total
        
        logger.info(f"[Delta] Initial position set: {aster_amount:.4f} ASTER, {usdt_amount:.4f} USDT @ {price:.6f}")
        if initial_fees_token0 > 0 or initial_fees_token1 > 0:
            logger.info(f"[Delta] Initial fees: {initial_fees_token0:.6f} ASTER + {initial_fees_token1:.6f} USDT (будут вычтены из расчета)")
        if initial_funding_total != 0:
            logger.info(f"[Delta] Initial funding: {initial_funding_total:.6f} USDC (будет вычтен из расчета)")
    
    def record_fees(self, fees_usd: float):
        """Записать собранные комиссии"""
        self.fees_history.append((time.time(), fees_usd))
        # Храним только последние 30 дней
        cutoff = time.time() - 30 * 24 * 3600
        self.fees_history = [(t, f) for t, f in self.fees_history if t > cutoff]
    
    def record_funding(self, funding_usd: float):
        """Записать полученный/уплаченный funding"""
        self.funding_history.append((time.time(), funding_usd))
        # Храним только последние 30 дней
        cutoff = time.time() - 30 * 24 * 3600
        self.funding_history = [(t, f) for t, f in self.funding_history if t > cutoff]
    
    def calculate_profitability(
        self,
        current_price: float,
        current_aster: float,
        current_usdt: float,
        fees_token0: float,
        fees_token1: float,
        funding_total: float,
        funding_rate_8h: float,
        trading_fees_usd: float = 0.0,  # НОВОЕ: Комиссии за сделки
        realized_pnl_usd: float = 0.0  # НОВОЕ: Реализованный PnL из закрытых позиций
    ) -> ProfitabilityMetrics:
        """
        Рассчитать полные метрики прибыльности.
        
        Учитывает:
        - Impermanent Loss
        - LP комиссии
        - Funding rate от хеджирования
        """
        try:
            # Impermanent Loss
            if self.initial_price > 0:
                il_usd, il_pct = self.calculate_impermanent_loss(
                    initial_price=self.initial_price,
                    current_price=current_price,
                    initial_aster=self.initial_aster_amount,
                    initial_usdt=self.initial_usdt_amount,
                    current_aster=current_aster,
                    current_usdt=current_usdt
                )
            else:
                il_usd, il_pct = 0.0, 0.0
            
            # Комиссии в USD (вычитаем начальные fees для расчета только за период работы бота)
            fees_token0_earned = fees_token0 - self.initial_fees_token0
            fees_token1_earned = fees_token1 - self.initial_fees_token1
            
            # Валидация: earned не может быть отрицательным (кроме funding, который может быть отрицательным)
            # Если текущие fees меньше начальных, это может означать, что позиция была пересоздана или данные сброшены
            if fees_token0_earned < 0:
                logger.warning(f"[Delta] Текущие fees_token0 ({fees_token0:.6f}) < начальные ({self.initial_fees_token0:.6f}). "
                              f"Возможно, позиция была пересоздана или данные сброшены. Используем 0.")
                fees_token0_earned = 0.0
            
            if fees_token1_earned < 0:
                logger.warning(f"[Delta] Текущие fees_token1 ({fees_token1:.6f}) < начальные ({self.initial_fees_token1:.6f}). "
                              f"Возможно, позиция была пересоздана или данные сброшены. Используем 0.")
                fees_token1_earned = 0.0
            
            fees_usd = fees_token0_earned * current_price + fees_token1_earned
            
            # Funding APR
            # funding_rate_8h - это ставка за 8 часов
            # APR = funding_rate_8h * 3 * 365 (3 раза в день * 365 дней)
            funding_apr = funding_rate_8h * 3 * 365 * 100 if funding_rate_8h else 0
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Правильный расчет funding costs
            # Вычитаем начальный funding для расчета только за период работы бота
            funding_total_earned = funding_total - self.initial_funding_total
            
            # В Hyperliquid для SHORT позиции:
            # - Положительный funding_total = мы ПЛАТИМ funding (затрата, отрицательный доход)
            # - Отрицательный funding_total = мы ПОЛУЧАЕМ funding (доход, положительный)
            # Поэтому: funding_earned = -funding_total_earned (инвертируем знак)
            # Если funding_total_earned положительный (платим) → funding_earned отрицательный (затрата)
            # Если funding_total_earned отрицательный (получаем) → funding_earned положительный (доход)
            funding_earned = -funding_total_earned
            
            # Валидация: если earned слишком большой по модулю - это подозрительно
            if abs(funding_total_earned) > 1000:  # Порог для подозрительно большого значения
                logger.warning(f"[Delta] Подозрительно большой funding_earned: {funding_total_earned:.6f}. "
                              f"Возможно, начальное значение было некорректным.")
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Правильная формула чистой прибыли
            # Realized PnL = LP Fees + Funding (может быть отрицательным) - Trading Fees + Realized PnL (closed) - IL
            # IL - это unrealized, но мы его вычитаем для полной картины
            net_profit = fees_usd + funding_earned - trading_fees_usd + realized_pnl_usd - il_usd
            
            # Начальная стоимость позиции
            initial_value = (self.initial_aster_amount * self.initial_price + self.initial_usdt_amount) if self.initial_price > 0 else 1
            net_profit_pct = (net_profit / initial_value * 100) if initial_value > 0 else 0
            
            # Время жизни позиции
            position_age_hours = (time.time() - self.position_created_time) / 3600 if self.position_created_time > 0 else 0
            
            # Прогноз дневной доходности
            if position_age_hours > 1:
                daily_factor = 24 / position_age_hours
                projected_daily_fees = fees_usd * daily_factor
                projected_daily_funding = funding_earned * daily_factor
            else:
                projected_daily_fees = 0
                projected_daily_funding = 0
            
            # Дней до безубыточности (если убыточно)
            if net_profit < 0 and (projected_daily_fees + projected_daily_funding) > 0:
                break_even_days = abs(net_profit) / (projected_daily_fees + projected_daily_funding)
            else:
                break_even_days = 0
            
            metrics = ProfitabilityMetrics(
                impermanent_loss_usd=il_usd,
                impermanent_loss_pct=il_pct,
                fees_earned_usd=fees_usd,
                fees_earned_token0=fees_token0_earned,  # Используем earned (после вычета начальных)
                fees_earned_token1=fees_token1_earned,  # Используем earned (после вычета начальных)
                funding_earned_usd=funding_earned,
                funding_rate_apr=funding_apr,
                trading_fees_usd=trading_fees_usd,
                realized_pnl_usd=realized_pnl_usd,
                net_profit_usd=net_profit,
                net_profit_pct=net_profit_pct,
                is_profitable=net_profit > 0,
                projected_daily_fees=projected_daily_fees,
                projected_daily_funding=projected_daily_funding,
                break_even_days=break_even_days,
                position_age_hours=position_age_hours
            )
            
            # Логируем только значимые изменения
            status = "✅ ПРИБЫЛЬНО" if metrics.is_profitable else "❌ УБЫТОЧНО"
            logger.info(f"[Profitability] {status}: "
                       f"Net={net_profit:.2f} USDC ({net_profit_pct:.2f}%), "
                       f"IL={il_usd:.2f} USDC, Fees={fees_usd:.2f} USDC (earned за период работы), "
                       f"Funding={funding_earned:.2f} USDC (earned за период работы, APR: {funding_apr:.1f}%), "
                       f"Trading Fees={trading_fees_usd:.2f} USDC, Realized PnL={realized_pnl_usd:.2f} USDC")
            
            # Дополнительное логирование для отладки
            if self.initial_fees_token0 > 0 or self.initial_fees_token1 > 0 or self.initial_funding_total != 0:
                logger.debug(f"[Profitability] Начальные значения (вычтены): fees={self.initial_fees_token0:.6f} ASTER + {self.initial_fees_token1:.6f} USDT, "
                           f"funding={self.initial_funding_total:.6f} USDC")
            
            self._profitability_cache = metrics
            
            return metrics
            
        except Exception as e:
            logger.error(f"[Profitability] Error calculating metrics: {e}", exc_info=True)
            return ProfitabilityMetrics(
                impermanent_loss_usd=0,
                impermanent_loss_pct=0,
                fees_earned_usd=0,
                fees_earned_token0=0,
                fees_earned_token1=0,
                funding_earned_usd=0,
                funding_rate_apr=0,
                trading_fees_usd=0,
                realized_pnl_usd=0,
                net_profit_usd=0,
                net_profit_pct=0,
                is_profitable=False,
                projected_daily_fees=0,
                projected_daily_funding=0,
                break_even_days=0,
                position_age_hours=0
            )
    
    def get_cached_delta(self) -> Optional[DeltaExposure]:
        """Получить кэшированный delta exposure"""
        if self._delta_cache and (time.time() - self._cache_time) < self._cache_ttl:
            return self._delta_cache
        return None
    
    def get_cached_profitability(self) -> Optional[ProfitabilityMetrics]:
        """Получить кэшированные метрики прибыльности"""
        return self._profitability_cache
    
    def calculate_break_even_volatility(
        self,
        lp_value_usd: float,
        fees_per_day_usd: float,
        range_width_pct: float,
        time_days: float = 1.0
    ) -> float:
        """
        Рассчитать break-even волатильность (годовая).
        
        Break-even volatility - это уровень волатильности, при котором:
        Fees_per_day = IL_per_day
        
        Формула IL для concentrated liquidity:
        IL ≈ (1/8) × (Vol² × t) × Gamma × LP_Value
        
        Где Gamma ≈ LP_Value / (range_width²) для упрощения
        
        Откуда:
        Vol_break_even = sqrt(8 × Fees_per_day / (Gamma × LP_Value × t))
        
        Args:
            lp_value_usd: Текущая стоимость LP позиции в USD
            fees_per_day_usd: Средние комиссии за день в USD
            range_width_pct: Ширина диапазона в процентах (0.10 = 10%)
            time_days: Временной период в днях (по умолчанию 1 день)
        
        Returns:
            Break-even волатильность (годовая, в десятичном формате: 0.5 = 50%)
        """
        try:
            if lp_value_usd <= 0 or fees_per_day_usd <= 0 or range_width_pct <= 0:
                return 0.0
            
            # Приближенный Gamma для concentrated liquidity
            # Gamma пропорциональна концентрации позиции
            # Чем уже диапазон, тем больше Gamma
            range_decimal = range_width_pct
            gamma_approx = lp_value_usd / (range_decimal ** 2)
            
            if gamma_approx <= 0:
                return 0.0
            
            # IL за день: IL ≈ (1/8) × Vol² × Gamma × LP_Value
            # При break-even: Fees_per_day = IL_per_day
            # Откуда: Fees_per_day = (1/8) × Vol² × Gamma × LP_Value
            # Vol² = 8 × Fees_per_day / (Gamma × LP_Value)
            
            # Волатильность за день (daily volatility)
            vol_squared_daily = 8 * fees_per_day_usd / (gamma_approx * lp_value_usd * time_days)
            
            if vol_squared_daily <= 0:
                return 0.0
            
            vol_daily = math.sqrt(vol_squared_daily)
            
            # Конвертируем в годовую волатильность (умножаем на sqrt(365))
            # Для логнормального распределения: Vol_annual = Vol_daily × sqrt(365)
            vol_annual = vol_daily * math.sqrt(365)
            
            logger.debug(f"[BreakEvenVol] LP Value: ${lp_value_usd:.2f}, "
                        f"Fees/day: ${fees_per_day_usd:.4f}, Range: {range_width_pct*100:.1f}%, "
                        f"Gamma: {gamma_approx:.2f}, Vol (daily): {vol_daily:.4f}, "
                        f"Vol (annual): {vol_annual:.4%}")
            
            return vol_annual
            
        except Exception as e:
            logger.error(f"[BreakEvenVol] Ошибка расчета break-even volatility: {e}")
            return 0.0
    
    def calculate_rsi(self, price_history: list, period: int = 14) -> Optional[float]:
        """
        Рассчитать Relative Strength Index (RSI) - индикатор перекупленности/перепроданности.
        
        RSI используется для фильтрации ребалансировок:
        - RSI < 30: Oversold (перепроданность) - откладываем ребалансировку
        - RSI > 70: Overbought (перекупленность) - откладываем ребалансировку
        - RSI 30-70: Нейтральная зона - ребалансировка разрешена
        
        Args:
            price_history: Список цен [(timestamp, price), ...] или просто [price, ...]
            period: Период для расчета RSI (по умолчанию 14)
        
        Returns:
            RSI значение (0-100) или None если недостаточно данных
        """
        try:
            # Извлекаем только цены
            prices = []
            if len(price_history) < period + 1:
                return None
            
            if isinstance(price_history[0], (tuple, list)) and len(price_history[0]) >= 2:
                prices = [p[1] for p in price_history[-period-1:]]
            else:
                prices = price_history[-period-1:]
            
            if len(prices) < period + 1:
                return None
            
            # Рассчитываем изменения цены
            changes = []
            for i in range(1, len(prices)):
                if prices[i-1] > 0:
                    change = (prices[i] - prices[i-1]) / prices[i-1]
                    changes.append(change)
            
            if len(changes) < period:
                return None
            
            # Разделяем на gains и losses
            gains = [c if c > 0 else 0.0 for c in changes[-period:]]
            losses = [-c if c < 0 else 0.0 for c in changes[-period:]]
            
            # Рассчитываем средние gain и loss
            avg_gain = sum(gains) / period
            avg_loss = sum(losses) / period
            
            if avg_loss == 0:
                return 100.0  # Все цены растут
            
            # RSI = 100 - (100 / (1 + RS)), где RS = avg_gain / avg_loss
            rs = avg_gain / avg_loss
            rsi = 100 - (100 / (1 + rs))
            
            return rsi
            
        except Exception as e:
            logger.error(f"[RSI] Ошибка расчета RSI: {e}")
            return None
    
    def calculate_atr(self, price_history: list, period: int = 14, days: int = 7) -> float:
        """
        Рассчитать Average True Range (ATR) - средний истинный диапазон.
        
        ATR показывает среднюю волатильность цены за период и используется для
        определения оптимального диапазона LP позиции.
        
        Args:
            price_history: Список цен [(timestamp, price), ...] или просто [price, ...]
            period: Период для расчета ATR (по умолчанию 14)
            days: Количество дней истории для анализа (по умолчанию 7)
        
        Returns:
            ATR в процентах от текущей цены (например, 0.01 = 1%)
        """
        try:
            if len(price_history) < period + 1:
                return 0.0
            
            # Извлекаем только цены с временными метками
            price_data = []
            if isinstance(price_history[0], (tuple, list)) and len(price_history[0]) >= 2:
                cutoff_time = time.time() - (days * 24 * 3600)
                price_data = [(p[0] if len(p) >= 2 else time.time(), p[1]) 
                             for p in price_history 
                             if isinstance(p[1], (int, float)) and (len(p) < 2 or p[0] >= cutoff_time)]
                price_data.sort(key=lambda x: x[0])  # Сортируем по времени
                prices = [p[1] for p in price_data]
            else:
                prices = [p for p in price_history if isinstance(p, (int, float))]
            
            if len(prices) < period + 1:
                return 0.0
            
            # Рассчитываем True Range (TR) для каждого периода
            # TR = max(high - low, abs(high - prev_close), abs(low - prev_close))
            # Для упрощения используем: TR = abs(current - previous) (т.к. нет high/low)
            true_ranges = []
            for i in range(1, len(prices)):
                if prices[i-1] > 0:
                    tr = abs(prices[i] - prices[i-1])
                    true_ranges.append(tr)
            
            if len(true_ranges) < period:
                return 0.0
            
            # Берем последние period значений
            recent_trs = true_ranges[-period:]
            
            # ATR = среднее значение TR за период
            atr_absolute = sum(recent_trs) / len(recent_trs)
            
            # Конвертируем в проценты от текущей цены
            current_price = prices[-1] if prices else 1.0
            atr_pct = atr_absolute / current_price if current_price > 0 else 0.0
            
            logger.debug(f"[ATR] Период: {period}, ATR (absolute): {atr_absolute:.6f}, "
                        f"ATR (%): {atr_pct:.4%}, Текущая цена: {current_price:.6f}")
            
            return atr_pct
            
        except Exception as e:
            logger.error(f"[ATR] Ошибка расчета ATR: {e}", exc_info=True)
            return 0.0
    
    def calculate_realized_volatility(
        self,
        price_history: list,
        days: int = 7
    ) -> float:
        """
        Рассчитать реализованную волатильность из истории цен.
        
        Args:
            price_history: Список цен [(timestamp, price), ...] или просто [price, ...]
            days: Количество дней для расчета (по умолчанию 7)
        
        Returns:
            Реализованная волатильность (годовая, в десятичном формате)
        """
        try:
            if len(price_history) < 2:
                return 0.0
            
            # Извлекаем только цены, если передан список кортежей
            prices = []
            if isinstance(price_history[0], (tuple, list)) and len(price_history[0]) >= 2:
                # Фильтруем по времени, если указан период
                cutoff_time = time.time() - (days * 24 * 3600)
                prices = [p[1] for p in price_history if isinstance(p[1], (int, float)) and 
                         (len(p) < 3 or p[0] >= cutoff_time)]
            else:
                prices = [p for p in price_history if isinstance(p, (int, float))]
            
            if len(prices) < 2:
                return 0.0
            
            # Рассчитываем лог-доходности
            returns = []
            for i in range(1, len(prices)):
                if prices[i-1] > 0:
                    log_return = math.log(prices[i] / prices[i-1])
                    returns.append(log_return)
            
            if len(returns) < 2:
                return 0.0
            
            # Стандартное отклонение лог-доходностей
            mean_return = sum(returns) / len(returns)
            variance = sum((r - mean_return) ** 2 for r in returns) / (len(returns) - 1)
            std_dev = math.sqrt(variance)
            
            # Конвертируем в годовую волатильность
            # Если данные за N дней с K наблюдениями:
            # Vol_annual = Vol_daily × sqrt(252) для торговых дней
            # Или Vol_annual = Vol_per_period × sqrt(365 / period_days)
            
            # Предполагаем, что наблюдения равномерно распределены
            # Если у нас K наблюдений за N дней: период = N/K дней
            period_days = days / len(returns) if returns else 1
            vol_annual = std_dev * math.sqrt(365 / period_days) if period_days > 0 else 0
            
            logger.debug(f"[RealizedVol] Наблюдений: {len(returns)}, Период: {days} дней, "
                        f"Std dev: {std_dev:.4f}, Vol (annual): {vol_annual:.4%}")
            
            return vol_annual
            
        except Exception as e:
            logger.error(f"[RealizedVol] Ошибка расчета реализованной волатильности: {e}")
            return 0.0
    
    def calculate_adaptive_range(
        self,
        base_range: float = 0.02,
        realized_volatility: float = None,
        atr_pct: float = None,
        break_even_volatility: float = None,
        lp_value_usd: float = None,
        fees_per_day_usd: float = None,
        current_range: float = None,
        price_history: list = None
    ) -> Tuple[float, str]:
        """
        Рассчитать адаптивный диапазон LP позиции на основе волатильности и ATR.
        
        ОПТИМИЗАЦИЯ: Использует ATR для точного определения диапазона под текущую волатильность.
        - Если ATR ≈ 1% от цены → диапазон ±1% - ±1.5%
        - При спокойном рынке (ATR < 0.5%) → сузить до ±0.7%
        - При высокой волатильности → расширить до ±2-3%
        
        Использует несколько ступеней (7 уровней) с hysteresis для предотвращения частых изменений.
        
        Args:
            base_range: Базовый диапазон (0.02 = 2% = ±1% от центра)
            realized_volatility: Реализованная волатильность (годовая, десятичное)
            atr_pct: ATR в процентах от текущей цены (если не указан, будет рассчитан)
            break_even_volatility: Break-even волатильность (годовая, десятичное)
            lp_value_usd: Стоимость LP позиции (для расчета break-even, если не указан)
            fees_per_day_usd: Комиссии за день (для расчета break-even, если не указан)
            current_range: Текущий диапазон (для hysteresis)
            price_history: История цен для расчета ATR (если atr_pct не указан)
        
        Returns:
            (optimal_range, reason): оптимальный диапазон и причина изменения
        """
        try:
            # Рассчитываем ATR, если не указан
            if atr_pct is None or atr_pct <= 0:
                if price_history and len(price_history) > 14:
                    atr_pct = self.calculate_atr(price_history, period=14, days=7)
                    logger.debug(f"[AdaptiveRange] ATR рассчитан: {atr_pct:.4%}")
            
            # ОПТИМИЗАЦИЯ: Используем ATR для определения оптимального диапазона
            # Рекомендация: диапазон = ±(2.0 × ATR) от текущей цены для минимизации частых выходов
            if atr_pct and atr_pct > 0:
                # Диапазон должен быть в 2 раза больше ATR для минимизации частых выходов
                optimal_range_from_atr = max(atr_pct * 2.0, 0.01)  # Минимум 1%
                optimal_range_from_atr = min(optimal_range_from_atr, 0.04)  # Максимум 4%
                
                logger.info(f"[AdaptiveRange] ATR-based диапазон: {optimal_range_from_atr:.4%} "
                          f"(ATR: {atr_pct:.4%}, множитель: 2.0)")
                
                # Подгоняем под ближайшую ступень для использования hysteresis
                range_steps = [0.01, 0.015, 0.02, 0.025, 0.03, 0.035, 0.04]
                closest_range = min(range_steps, key=lambda x: abs(x - optimal_range_from_atr))
                
                # Если есть также realized_volatility, используем комбинацию (ATR имеет приоритет для узких диапазонов)
                if realized_volatility and realized_volatility > 0:
                    # Используем ATR как базу, но учитываем realized_vol для корректировки
                    # Для узких диапазонов ATR более точный
                    if closest_range <= 0.02:  # Для узких диапазонов (≤2%)
                        return closest_range, f"atr_based_{atr_pct:.4%}"
                    # Для более широких диапазонов учитываем и realized_vol
                    # Продолжаем расчет с использованием vol_ratio ниже
                else:
                    # Если нет realized_volatility, используем только ATR-based диапазон
                    return closest_range, f"atr_based_{atr_pct:.4%}"
            
            # Если нет данных о волатильности, используем базовый диапазон
            if not realized_volatility or realized_volatility <= 0:
                return base_range, "no_volatility_data"
            
            # Рассчитываем break-even волатильность, если не указана
            if not break_even_volatility or break_even_volatility <= 0:
                if lp_value_usd and fees_per_day_usd and lp_value_usd > 0 and fees_per_day_usd > 0:
                    break_even_volatility = self.calculate_break_even_volatility(
                        lp_value_usd, fees_per_day_usd, base_range, 1.0
                    )
                else:
                    # Если нет данных, используем базовый диапазон
                    return base_range, "no_break_even_data"
            
            if break_even_volatility <= 0:
                return base_range, "invalid_break_even"
            
            # Рассчитываем коэффициент волатильности
            vol_ratio = realized_volatility / break_even_volatility if break_even_volatility > 0 else 1.0
            
            # Определяем ступени диапазона (7 уровней)
            # ОПТИМИЗАЦИЯ: Узкие диапазоны (±0.5% до ±2% от центра) для максимизации комиссий и минимизации IL
            # Диапазон от 1% до 4% с шагом ~0.5%
            range_steps = [
                (0.01, "very_narrow"),   # 1% = ±0.5% от центра - очень узкий (для стейблов)
                (0.015, "narrow"),       # 1.5% = ±0.75% от центра - узкий
                (0.02, "normal"),        # 2% = ±1% от центра - нормальный (базовый для активных пар)
                (0.025, "wide"),         # 2.5% = ±1.25% от центра - широкий
                (0.03, "wider"),         # 3% = ±1.5% от центра - шире
                (0.035, "very_wide"),    # 3.5% = ±1.75% от центра - очень широкий
                (0.04, "maximum")        # 4% = ±2% от центра - максимальный
            ]
            
            # Пороги волатильности для переключения между ступенями
            # Используем разные пороги для увеличения и уменьшения (hysteresis)
            if current_range is None:
                current_range = base_range
            
            # Определяем текущую ступень
            current_step_idx = 0
            for i, (range_val, _) in enumerate(range_steps):
                if abs(current_range - range_val) < 0.01:  # Найденная ступень
                    current_step_idx = i
                    break
                elif current_range < range_val:
                    # Текущий диапазон между ступенями, берем ближайшую меньшую
                    current_step_idx = max(0, i - 1)
                    break
            else:
                # Текущий диапазон больше всех, берем последнюю ступень
                current_step_idx = len(range_steps) - 1
            
            # Пороги для УВЕЛИЧЕНИЯ диапазона (более консервативные - требуют больше уверенности)
            # ОПТИМИЗАЦИЯ: Адаптированы для узких диапазонов (1-4%)
            increase_thresholds = [
                0.0,   # Начало
                0.6,   # 1% → 1.5%
                0.8,   # 1.5% → 2%
                1.1,   # 2% → 2.5%
                1.4,   # 2.5% → 3%
                1.7,   # 3% → 3.5%
                2.0    # 3.5% → 4%
            ]
            
            # Пороги для УМЕНЬШЕНИЯ диапазона (более агрессивные - быстрее реагируют на снижение волатильности)
            # ОПТИМИЗАЦИЯ: Адаптированы для узких диапазонов (1-4%)
            decrease_thresholds = [
                0.0,   # Начало
                0.4,   # 1.5% → 1%
                0.6,   # 2% → 1.5%
                0.9,   # 2.5% → 2%
                1.2,   # 3% → 2.5%
                1.5,   # 3.5% → 3%
                1.8    # 4% → 3.5%
            ]
            
            # Определяем новую ступень
            new_step_idx = current_step_idx
            
            # Проверяем, нужно ли увеличить диапазон (высокая волатильность)
            if current_step_idx < len(range_steps) - 1:
                increase_threshold = increase_thresholds[min(current_step_idx + 1, len(increase_thresholds) - 1)]
                if vol_ratio >= increase_threshold:
                    new_step_idx = current_step_idx + 1
            
            # Проверяем, нужно ли уменьшить диапазон (низкая волатильность)
            if current_step_idx > 0:
                decrease_threshold = decrease_thresholds[current_step_idx]
                if vol_ratio < decrease_threshold:
                    new_step_idx = current_step_idx - 1
            
            # Получаем новый диапазон и причину
            new_range, range_name = range_steps[new_step_idx]
            
            # Определяем причину изменения
            if new_step_idx > current_step_idx:
                reason = f"volatility_increased_{range_name}_vol_ratio_{vol_ratio:.2f}"
            elif new_step_idx < current_step_idx:
                reason = f"volatility_decreased_{range_name}_vol_ratio_{vol_ratio:.2f}"
            else:
                reason = f"range_unchanged_{range_name}_vol_ratio_{vol_ratio:.2f}"
            
            return new_range, reason
            
        except Exception as e:
            logger.error(f"[AdaptiveRange] Ошибка расчета адаптивного диапазона: {e}")
            return base_range, f"error_{str(e)}"
    
    def calculate_volatility_ratio(
        self,
        realized_vol: float,
        break_even_vol: float
    ) -> Tuple[float, str]:
        """
        Рассчитать соотношение реализованной волатильности к break-even.
        
        Returns:
            (ratio, status): соотношение и статус ("safe", "warning", "critical")
        """
        try:
            if break_even_vol <= 0:
                return float('inf'), "unknown"
            
            ratio = realized_vol / break_even_vol
            
            if ratio < 0.8:
                status = "safe"  # Волатильность ниже break-even - прибыльно
            elif ratio < 1.2:
                status = "warning"  # Близко к break-even
            else:
                status = "critical"  # Волатильность превышает break-even - убыточно
            
            return ratio, status
            
        except Exception as e:
            logger.error(f"[VolatilityRatio] Ошибка расчета соотношения: {e}")
            return 0.0, "error"









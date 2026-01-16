"""
Adaptive Capital Manager
Динамическая система масштабирования параметров на основе капитала (Tier 1/2/3)
"""
import math
import logging
from typing import Dict, Tuple
from dataclasses import dataclass

logger = logging.getLogger("adaptive_capital")


@dataclass
class DynamicParams:
    """Динамические параметры стратегии"""
    hedge_ratio: float  # Коэффициент хеджирования (0.40-0.95)
    max_leverage: float  # Максимальное плечо (1.0-5.0)
    threshold_usdt: float  # Порог ребалансировки в USDT (75-140)
    lp_range_pct: float  # Ширина LP диапазона в % (0.05-0.15)
    free_margin_pct: float  # Резерв свободной маржи в % (0.12-0.20)
    tier: int  # Текущий tier (1/2/3)


class AdaptiveCapitalManager:
    """
    Адаптивный менеджер капитала для автоматического масштабирования параметров
    
    Tier 1: Малый капитал (<2,000 USDT) - Выживаемость > Агрессивность
    Tier 2: Средний капитал (2,000-10,000 USDT) - Баланс риска и доходности
    Tier 3: Большой капитал (>10,000 USDT) - Максимизация доходности с контролем риска
    """
    
    def __init__(self):
        self.last_capital = 0.0
        self.last_recalc_time = 0.0
        self.current_tier = 1
        self.current_params: DynamicParams = None
    
    def get_tier(self, capital: float) -> int:
        """Определить tier на основе капитала"""
        if capital < 2000:
            return 1
        elif capital < 10000:
            return 2
        else:
            return 3
    
    def get_current_params(
        self,
        capital: float,
        volatility: float = 0.05,  # Годовая волатильность (5%)
        funding_rate: float = 0.0,  # Funding rate за 8 часов
        atr_pct: float = 0.05  # ATR в % от цены (5%)
    ) -> DynamicParams:
        """
        Рассчитать текущие параметры на основе капитала и рыночных условий
        
        Args:
            capital: Текущий капитал в USDT
            volatility: Годовая волатильность (десятичное, например 0.05 = 5%)
            funding_rate: Funding rate за 8 часов (десятичное)
            atr_pct: ATR в % от текущей цены (десятичное, например 0.05 = 5%)
        
        Returns:
            DynamicParams с рассчитанными параметрами
        """
        tier = self.get_tier(capital)
        
        # TIER 1: Малый капитал (<2,000 USDT)
        if tier == 1:
            # Hedge Ratio: 0.40 + 0.55 * tanh(capital/8000)
            # tanh(x) = (e^x - e^(-x)) / (e^x + e^(-x))
            x = capital / 8000
            tanh_x = (math.exp(x) - math.exp(-x)) / (math.exp(x) + math.exp(-x)) if x != 0 else 0.0
            base_hedge = 0.40 + 0.55 * tanh_x
            # Volatility adjustment
            vol_adjustment = 1.0 + (volatility - 0.07) * 1.5  # ATR ниже базы 7% → снижаем hedge
            vol_adjustment = max(0.90, min(1.10, vol_adjustment))  # Ограничиваем ±10%
            
            # Funding adjustment (нейтральный funding = без изменений)
            if funding_rate > 0.003:
                funding_adjustment = 1.15  # Благоприятный funding
            elif funding_rate < -0.001:
                funding_adjustment = 0.85  # Неблагоприятный funding
            else:
                funding_adjustment = 1.0
            
            hedge_ratio = base_hedge * vol_adjustment * funding_adjustment
            hedge_ratio = max(0.40, min(0.60, hedge_ratio))  # Ограничиваем 40-60%
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Увеличиваем leverage для Tier 1 до 4.5x-5.0x
            # Проблема: leverage 1.5x недостаточен для полного хеджа LP позиции
            # С капиталом ~150 USDT и leverage 1.5x можно хеджировать только ~226 USDT (29% от LP 760 USDT)
            # Для полного хеджа 760 USDT с капиталом 150 USDT нужно leverage ~5.0x
            # Base Leverage: 4.0 + 1.0 * (1 - exp(-capital/2000))
            # Минимум 4.5x для максимального покрытия, максимум 5.0x (как для Tier 3)
            base_leverage = 4.0 + 1.0 * (1 - math.exp(-capital / 2000))
            # Volatility penalty для высоких vol (уменьшаем leverage при высокой волатильности)
            vol_penalty = 0 if volatility < 0.10 else (volatility - 0.07) / 0.05 * 0.2
            max_leverage = max(4.5, min(5.0, base_leverage - vol_penalty))
            
            # Threshold: 140 * exp(-capital/3000) + 50
            base_threshold = 140 * math.exp(-capital / 3000) + 50
            # Volatility modifier (низкая vol = шире threshold)
            if volatility < 0.06:
                vol_modifier = 1.2
            else:
                vol_modifier = 1.0
            threshold_usdt = max(120, min(140, base_threshold * vol_modifier))
            
            # LP Range: 0.10 - 0.04 * (1 - exp(-capital/8000)) + ATR * vol_multiplier
            base_range = 0.10 - 0.04 * (1 - math.exp(-capital / 8000))
            vol_multiplier = 1.9  # Рекомендованный множитель для Tier 1
            lp_range_pct = max(0.06, min(0.12, base_range + atr_pct * vol_multiplier))
            
            # Free Margin: 0.18 - 0.10 * min(1, capital/20000)
            free_margin_pct = 0.18 - 0.10 * min(1, capital / 20000)
            
            logger.info(
                f"[AdaptiveCapital] Tier 1: capital=${capital:.0f}, "
                f"hedge={hedge_ratio:.1%}, leverage={max_leverage:.2f}x, "
                f"threshold=${threshold_usdt:.0f}, range={lp_range_pct:.1%}"
            )
        
        # TIER 2: Средний капитал (2,000-10,000 USDT)
        elif tier == 2:
            # Hedge Ratio: 0.60 + 0.20 * (capital-2000)/8000
            base_hedge = 0.60 + 0.20 * (capital - 2000) / 8000
            hedge_ratio = max(0.60, min(0.80, base_hedge))
            
            # Max Leverage: 2.5 базовый, до 3x при low vol
            max_leverage = 2.5 if volatility > 0.06 else 3.0
            
            # Threshold: 120 - (capital-2000)/200
            threshold_usdt = max(75, min(120, 120 - (capital - 2000) / 200))
            
            # LP Range: 0.06 + ATR * 0.4
            vol_multiplier = 2.0  # Для среднего капитала
            lp_range_pct = max(0.05, min(0.12, 0.06 + atr_pct * vol_multiplier))
            
            # Free Margin: 15%
            free_margin_pct = 0.15
            
            logger.info(
                f"[AdaptiveCapital] Tier 2: capital=${capital:.0f}, "
                f"hedge={hedge_ratio:.1%}, leverage={max_leverage:.2f}x, "
                f"threshold=${threshold_usdt:.0f}, range={lp_range_pct:.1%}"
            )
        
        # TIER 3: Большой капитал (>10,000 USDT)
        else:
            # Hedge Ratio: 0.85 + 0.10 * log10(capital/10000)
            base_hedge = 0.85 + 0.10 * math.log10(capital / 10000)
            hedge_ratio = max(0.85, min(0.95, base_hedge))
            
            # Max Leverage: 4.0 базовый, до 5x при favorable
            max_leverage = 4.0 if volatility > 0.08 else 5.0
            
            # Threshold: 75 USDT абсолютный
            threshold_usdt = 75.0
            
            # LP Range: 0.05 + ATR * 0.3
            vol_multiplier = 2.5  # Для большого капитала можно шире
            lp_range_pct = max(0.05, min(0.15, 0.05 + atr_pct * vol_multiplier))
            
            # Free Margin: 12%
            free_margin_pct = 0.12
            
            logger.info(
                f"[AdaptiveCapital] Tier 3: capital=${capital:.0f}, "
                f"hedge={hedge_ratio:.1%}, leverage={max_leverage:.2f}x, "
                f"threshold=${threshold_usdt:.0f}, range={lp_range_pct:.1%}"
            )
        
        params = DynamicParams(
            hedge_ratio=hedge_ratio,
            max_leverage=max_leverage,
            threshold_usdt=threshold_usdt,
            lp_range_pct=lp_range_pct,
            free_margin_pct=free_margin_pct,
            tier=tier
        )
        
        self.current_params = params
        self.current_tier = tier
        self.last_capital = capital
        self.last_recalc_time = 0  # Будет установлен вызывающей стороной
        
        return params
    
    def should_recalculate(
        self,
        current_capital: float,
        current_time: float,
        volatility: float = None,
        atr_change_pct: float = None
    ) -> bool:
        """
        Определить, нужно ли пересчитать параметры
        
        Триггеры:
        - Equity change >5%
        - Прошло >24 часов с последнего пересчета
        - ATR change >20%
        - Изменение tier
        
        Args:
            current_capital: Текущий капитал
            current_time: Текущее время (timestamp)
            volatility: Текущая волатильность (опционально)
            atr_change_pct: Изменение ATR в % (опционально)
        
        Returns:
            True если нужно пересчитать
        """
        # Первый вызов
        if self.last_capital == 0 or self.last_recalc_time == 0:
            return True
        
        # Изменение капитала >5%
        capital_change = abs(current_capital - self.last_capital) / self.last_capital
        if capital_change >= 0.05:
            logger.info(f"[AdaptiveCapital] Capital change {capital_change:.1%} >= 5%, trigger recalc")
            return True
        
        # Прошло >24 часов
        time_elapsed_hours = (current_time - self.last_recalc_time) / 3600
        if time_elapsed_hours >= 24:
            logger.info(f"[AdaptiveCapital] {time_elapsed_hours:.1f}h elapsed >= 24h, trigger recalc")
            return True
        
        # Изменение ATR >20%
        if atr_change_pct is not None and abs(atr_change_pct) > 0.20:
            logger.info(f"[AdaptiveCapital] ATR change {atr_change_pct:.1%} > 20%, trigger recalc")
            return True
        
        # Изменение tier
        current_tier = self.get_tier(current_capital)
        if current_tier != self.current_tier:
            logger.info(f"[AdaptiveCapital] Tier changed: {self.current_tier} → {current_tier}, trigger recalc")
            return True
        
        return False
    
    def update_recalc_time(self, current_time: float):
        """Обновить время последнего пересчета"""
        self.last_recalc_time = current_time


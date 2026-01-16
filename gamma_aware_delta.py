"""
Gamma-Aware Delta Calculator
Расширенный расчет delta с учетом gamma exposure для более точного хеджирования
"""
import math
import logging
from typing import Tuple

logger = logging.getLogger("gamma_aware_delta")


class GammaAwareDeltaCalculator:
    """Расчет gamma exposure и gamma-adjusted hedge size"""
    
    def __init__(self):
        self.q96 = 2**96
    
    def calculate_gamma(
        self, 
        tick_lower: int, 
        tick_upper: int, 
        current_tick: int
    ) -> float:
        """
        Вычисляет gamma экспозиции для V3 LP позиции.
        
        Gamma показывает, как быстро меняется Delta при изменении цены.
        Negative gamma = short convexity (LP позиция теряет при больших движениях)
        
        Args:
            tick_lower: Нижний тик диапазона
            tick_upper: Верхний тик диапазона
            current_tick: Текущий тик цены
        
        Returns:
            gamma: Нормализованное значение gamma (отрицательное для LP)
        """
        try:
            # Конвертируем тики в цены
            pa = 1.0001 ** tick_lower
            pb = 1.0001 ** tick_upper
            p_current = 1.0001 ** current_tick
            
            # K = sqrt(Pa * Pb) - геометрическая средняя цена
            K = math.sqrt(pa * pb)
            r = math.sqrt(pb / pa)  # Соотношение верхней и нижней цены
            
            # Gamma для concentrated liquidity: -1 / (2K(r-1))
            # Для широких диапазонов gamma ниже (ближе к 0)
            if r <= 1.0:
                gamma = -0.01  # Fallback для очень узких диапазонов
            else:
                gamma = -1 / (2 * K * (r - 1))
            
            # Normalize по концентрации позиции
            # Более концентрированные позиции (узкий диапазон) = higher |gamma|
            tick_range = tick_upper - tick_lower
            if tick_range <= 0:
                concentration_factor = 10.0  # Очень концентрированная
            else:
                # Коэффициент концентрации: обратно пропорционален ширине диапазона
                # Узкий диапазон (мало тиков) = высокая концентрация = высокий |gamma|
                concentration_factor = max(1.0, 100.0 / tick_range)
            
            adjusted_gamma = gamma * concentration_factor
            
            # Ограничиваем разумными пределами (-0.1 до 0)
            adjusted_gamma = max(-0.1, min(0.0, adjusted_gamma))
            
            logger.debug(
                f"[Gamma] tick_range={tick_range}, K={K:.6f}, r={r:.4f}, "
                f"concentration={concentration_factor:.2f}, gamma={adjusted_gamma:.6f}"
            )
            
            return adjusted_gamma
            
        except Exception as e:
            logger.error(f"[Gamma] Ошибка расчета gamma: {e}", exc_info=True)
            return -0.01  # Fallback: небольшая отрицательная gamma
    
    def calculate_gamma_adjusted_hedge(
        self, 
        lp_delta: float,
        gamma: float,
        volatility: float,
        time_horizon_hours: float = 24
    ) -> Tuple[float, float]:
        """
        Gamma adjustment для hedge size.
        
        Higher |gamma| + volatility → увеличиваем hedge для защиты от gamma losses.
        Gamma loss возникает из-за нелинейности LP позиции при больших движениях цены.
        
        Args:
            lp_delta: Базовый delta exposure в ASTER
            gamma: Gamma exposure (отрицательное значение)
            volatility: Текущая волатильность (годовая, десятичное)
            time_horizon_hours: Временной горизонт для расчета (по умолчанию 24 часа)
        
        Returns:
            (total_hedge, gamma_risk): общий размер хеджа и gamma risk premium
        """
        try:
            # Expected gamma loss = 0.5 * |gamma| * volatility² * time
            # Gamma loss возникает из-за отрицательной convexity LP позиции
            vol_per_hour = volatility / math.sqrt(365 * 24)  # Конвертируем годовую волатильность в почасовую
            time_factor = time_horizon_hours / 24  # Нормализуем к 24 часам
            
            gamma_pnl_risk = 0.5 * abs(gamma) * (vol_per_hour ** 2) * time_factor
            
            # Пример: если gamma = -0.05, vol = 8% (0.08), 24h horizon
            # gamma_pnl_risk = 0.5 * 0.05 * (0.08²) * 1 = 0.00016 = 0.016% от notional
            # Это означает, что при движении цены на 1 стандартное отклонение,
            # мы теряем ~0.016% из-за gamma
            
            # Adjust hedge ratio: добавляем buffer для gamma risk
            # Multiplier 10 означает, что для каждого 1% gamma risk мы увеличиваем hedge на 0.1%
            gamma_hedge_adjustment = gamma_pnl_risk * lp_delta * 10
            
            # Базовый hedge
            base_hedge = lp_delta
            
            # Total hedge = base + gamma adjustment
            total_hedge = base_hedge + gamma_hedge_adjustment
            
            # Ограничиваем разумными пределами (не более 120% от base_hedge)
            total_hedge = min(total_hedge, base_hedge * 1.2)
            
            logger.debug(
                f"[GammaAdjust] lp_delta={lp_delta:.4f}, gamma={gamma:.6f}, "
                f"vol={volatility:.4%}, gamma_risk={gamma_pnl_risk:.6f}, "
                f"adjustment={gamma_hedge_adjustment:.4f}, total_hedge={total_hedge:.4f}"
            )
            
            return total_hedge, gamma_pnl_risk
            
        except Exception as e:
            logger.error(f"[GammaAdjust] Ошибка расчета gamma-adjusted hedge: {e}", exc_info=True)
            return lp_delta, 0.0  # Fallback: возвращаем базовый hedge


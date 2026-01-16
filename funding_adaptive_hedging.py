"""
Funding-aware Adaptive Hedging
Динамический hedge ratio на основе funding rates
"""
import logging
import math
from typing import Tuple, Optional, Dict

logger = logging.getLogger("funding_adaptive")


class FundingVolatilityFilter:
    """Защита от экстремальных funding rates и volatility spikes"""
    
    def __init__(
        self,
        max_funding_rate: float = 0.015,      # 1.5%/8h cap (экстремально высоко)
        min_funding_rate: float = -0.010,     # -1.0%/8h floor
        volatility_threshold: float = 0.005   # 0.5%/8h spike
    ):
        self.max_funding = max_funding_rate
        self.min_funding = min_funding_rate
        self.vol_threshold = volatility_threshold
        self.funding_history = []
    
    def check_funding_shock(self, current_funding: float) -> Dict:
        """
        Детектирует funding rate shock и рекомендует protective actions
        
        Args:
            current_funding: Текущий funding rate за 8 часов (десятичное)
        
        Returns:
            dict с полями:
            - shock_detected: bool - обнаружен ли шок
            - capped_funding: float - funding с ограничениями
            - action: str - рекомендуемое действие
            - reason: str - объяснение
        """
        try:
            self.funding_history.append(current_funding)
            
            # Ограничиваем размер истории (последние 10 значений)
            if len(self.funding_history) > 10:
                self.funding_history = self.funding_history[-10:]
            
            # Cap funding в расчетах (замена np.clip)
            capped_funding = max(self.min_funding, min(current_funding, self.max_funding))
            
            # Volatility spike detection (замена np.std)
            if len(self.funding_history) >= 3:
                recent_values = self.funding_history[-3:]
                mean_value = sum(recent_values) / len(recent_values)
                variance = sum((x - mean_value) ** 2 for x in recent_values) / len(recent_values)
                recent_vol = math.sqrt(variance)
                
                if recent_vol > self.vol_threshold:
                    logger.warning(
                        f"[FundingFilter] ⚠️ Funding volatility spike detected: {recent_vol:.4%} "
                        f"exceeds threshold {self.vol_threshold:.4%}"
                    )
                    return {
                        'shock_detected': True,
                        'capped_funding': capped_funding,
                        'action': 'REDUCE_HEDGE',
                        'reason': f'Funding volatility {recent_vol:.4%} exceeds {self.vol_threshold:.4%}'
                    }
            
            # Extreme levels detection
            if current_funding > self.max_funding:
                logger.critical(
                    f"[FundingFilter] 🔴 CRITICAL: Funding rate {current_funding:.4%} > max {self.max_funding:.4%} "
                    f"(extreme positive funding)"
                )
                return {
                    'shock_detected': True,
                    'capped_funding': capped_funding,
                    'action': 'EMERGENCY_CLOSE_SHORTS',
                    'reason': f'Funding {current_funding:.4%} > max {self.max_funding:.4%}'
                }
            
            if current_funding < self.min_funding:
                logger.critical(
                    f"[FundingFilter] 🔴 CRITICAL: Funding rate {current_funding:.4%} < min {self.min_funding:.4%} "
                    f"(extreme negative funding)"
                )
                return {
                    'shock_detected': True,
                    'capped_funding': capped_funding,
                    'action': 'REDUCE_SHORTS_50PCT',
                    'reason': f'Funding {current_funding:.4%} < min {self.min_funding:.4%}'
                }
            
            return {
                'shock_detected': False,
                'capped_funding': capped_funding,
                'action': 'NORMAL',
                'reason': 'Funding within normal range'
            }
            
        except Exception as e:
            logger.error(f"[FundingFilter] Ошибка проверки funding shock: {e}", exc_info=True)
            return {
                'shock_detected': False,
                'capped_funding': current_funding,
                'action': 'NORMAL',
                'reason': f'Error: {str(e)}'
            }

class FundingAdaptiveHedger:
    """Адаптивное хеджирование на основе funding rates"""
    
    def __init__(
        self,
        neutral_funding_threshold: float = 0.001,  # 0.1% для нейтральной зоны
        favorable_funding_threshold: float = 0.001,  # 0.1% благоприятный
        unfavorable_funding_threshold: float = -0.001,  # -0.1% неблагоприятный
        base_hedge_ratio: float = 0.85,  # Базовый hedge ratio (85% для среднего капитала)
        capital: float = 1000.0  # Текущий капитал для масштабирования
    ):
        self.neutral_threshold = neutral_funding_threshold
        self.favorable_threshold = favorable_funding_threshold
        self.unfavorable_threshold = unfavorable_funding_threshold
        self.base_hedge_ratio = base_hedge_ratio
        self.capital = capital
        
        # Funding volatility filter
        self.funding_filter = FundingVolatilityFilter()
    
    async def get_optimal_hedge_ratio(
        self,
        lp_delta_aster: float,
        funding_rate_8h: Optional[float],
        current_short_position: float,
        capital: Optional[float] = None
    ) -> Tuple[float, str]:
        """
        Динамический hedge ratio на основе funding rates с учетом капитала
        
        Args:
            lp_delta_aster: LP exposure в ASTER (требуемый хедж)
            funding_rate_8h: Funding rate за 8 часов (десятичное, например 0.00125 = 0.125%)
            current_short_position: Текущая шорт позиция (положительное число)
            capital: Текущий капитал для масштабирования (опционально)
        
        Returns:
            (optimal_hedge_size, reason) - оптимальный размер хеджа и объяснение
        """
        if capital is None:
            capital = self.capital
        
        # КРИТИЧЕСКОЕ: Проверка на funding shock
        if funding_rate_8h is not None:
            shock_check = self.funding_filter.check_funding_shock(funding_rate_8h)
            
            if shock_check['shock_detected']:
                if shock_check['action'] == 'EMERGENCY_CLOSE_SHORTS':
                    # Экстремальный положительный funding - закрываем шорты
                    logger.critical(
                        f"[FundingAdaptive] 🔴 EMERGENCY: Closing shorts due to extreme funding: {funding_rate_8h:.4%}"
                    )
                    return -current_short_position, shock_check['reason']
                
                elif shock_check['action'] == 'REDUCE_SHORTS_50PCT':
                    # Экстремальный отрицательный funding - уменьшаем на 50%
                    reduced_size = current_short_position * 0.5
                    return current_short_position - reduced_size, shock_check['reason']
                
                elif shock_check['action'] == 'REDUCE_HEDGE':
                    # Volatility spike - уменьшаем hedge
                    funding_rate_8h = shock_check['capped_funding']
                    logger.warning(
                        f"[FundingAdaptive] ⚠️ Reducing hedge due to funding volatility: {shock_check['reason']}"
                    )
            
            # Используем capped funding для расчетов
            funding_rate_8h = shock_check.get('capped_funding', funding_rate_8h)
        
        if funding_rate_8h is None:
            # Fallback: используем базовый hedge ratio если нет данных о funding
            hedge_ratio = self.base_hedge_ratio
            if capital < 1500:
                hedge_ratio = 0.52  # 52% для малого капитала (<1.5k)
            return lp_delta_aster * hedge_ratio, f"Hedge ratio {hedge_ratio:.0%} (no funding data)"
        
        # КОРРЕКТИРОВКА ДЛЯ МАЛОГО КАПИТАЛА (<2k USDT)
        # Для малого капитала используем более консервативный hedge ratio
        if capital < 2000:
            # Базовый hedge ratio для малого капитала: 52% (вместо 85-95%)
            base_ratio = 0.52
            if capital < 1500:
                # Дополнительное снижение для очень малого капитала
                base_ratio *= 0.96  # ~50%
            
            # Положительный funding = longs платят shorts → выгодно держать short
            # Отрицательный funding = shorts платят longs → невыгодно держать short
            
            if funding_rate_8h > self.favorable_threshold:
                # Положительный funding → увеличиваем до 60-65%
                ratio = min(0.65, base_ratio * 1.15)
                reason = (
                    f"Favorable funding for shorts: {funding_rate_8h:.4%} (longs pay shorts). "
                    f"Increasing hedge to {ratio:.0%} from base {base_ratio:.0%}."
                )
            
            elif funding_rate_8h < self.unfavorable_threshold:
                # Отрицательный funding → снижаем до 40-45%
                funding_factor = abs(funding_rate_8h) / 0.01
                reduction = min(0.2, funding_factor * 0.10)  # Максимум -20% для малого капитала
                ratio = max(0.40, base_ratio * (1 - reduction))
                reason = (
                    f"Unfavorable funding for shorts: {funding_rate_8h:.4%} (shorts pay longs). "
                    f"Reducing hedge to {ratio:.0%} to save funding costs (base: {base_ratio:.0%})."
                )
                logger.warning(f"[FundingAdaptive] {reason}")
            
            else:
                # Нейтральная зона → используем базовый ratio для малого капитала
                ratio = base_ratio
                reason = (
                    f"Neutral funding: {funding_rate_8h:.4%}. "
                    f"Base hedge ratio {ratio:.0%} for small capital (<2k)."
                )
        else:
            # Для среднего/большого капитала используем стандартную логику
            base_ratio = self.base_hedge_ratio
            
            if funding_rate_8h > self.favorable_threshold:
                # Положительный funding → full hedge
                ratio = 1.0
                reason = (
                    f"Favorable funding for shorts: {funding_rate_8h:.4%} (longs pay shorts). "
                    f"Full hedge recommended."
                )
            
            elif funding_rate_8h < self.unfavorable_threshold:
                # Отрицательный funding → снижаем hedge
                funding_factor = abs(funding_rate_8h) / 0.01
                reduction = min(0.3, funding_factor * 0.15)
                ratio = max(0.7, base_ratio * (1 - reduction))
                reason = (
                    f"Unfavorable funding for shorts: {funding_rate_8h:.4%} (shorts pay longs). "
                    f"Reducing hedge to {ratio:.1%} to save funding costs."
                )
                logger.warning(f"[FundingAdaptive] {reason}")
            
            else:
                # Нейтральная зона → частичный hedge
                ratio = base_ratio
                reason = (
                    f"Neutral funding: {funding_rate_8h:.4%}. "
                    f"Partial hedge ({ratio:.0%}) to save costs while maintaining protection."
                )
        
        logger.info(f"[FundingAdaptive] Capital: ${capital:.0f}, Funding: {funding_rate_8h:.4%}, "
                   f"Base ratio: {base_ratio:.0%}, Final ratio: {ratio:.0%}")
        
        # Рассчитываем оптимальный размер хеджа
        optimal_hedge_size = lp_delta_aster * ratio
        
        # Рассчитываем требуемую корректировку от текущей позиции
        hedge_delta = optimal_hedge_size - current_short_position
        
        return hedge_delta, reason
    
    def calculate_funding_cost_savings(
        self,
        current_hedge_size: float,
        proposed_hedge_size: float,
        funding_rate_8h: float,
        days: float = 30.0
    ) -> float:
        """
        Рассчитывает экономию на funding costs при изменении размера хеджа
        
        Args:
            current_hedge_size: Текущий размер хеджа
            proposed_hedge_size: Предлагаемый размер хеджа
            funding_rate_8h: Funding rate за 8 часов
            days: Период для расчета (по умолчанию 30 дней)
        
        Returns:
            Экономия в USDC (положительное = экономия, отрицательное = дополнительные затраты)
        """
        if funding_rate_8h >= 0:
            # Положительный funding = shorts получают, не экономия
            return 0.0
        
        # Отрицательный funding = shorts платят
        size_reduction = current_hedge_size - proposed_hedge_size
        if size_reduction <= 0:
            return 0.0
        
        # Рассчитываем экономию
        # Funding rate применяется каждые 8 часов
        periods_per_day = 24 / 8  # 3 периода в день
        total_periods = periods_per_day * days
        
        # Экономия = уменьшение размера * funding rate * количество периодов
        # Используем среднюю цену для конвертации в USDC
        avg_price = 0.7  # Примерная цена ASTER (можно передать как параметр)
        savings_usdc = abs(size_reduction * funding_rate_8h * total_periods * avg_price)
        
        return savings_usdc


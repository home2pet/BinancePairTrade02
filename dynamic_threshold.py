"""
Динамический расчет порогов ребалансировки на основе затрат и волатильности
"""
import logging
import time
from dataclasses import dataclass
from typing import List, Optional, Tuple, Any

logger = logging.getLogger("dynamic_threshold")

@dataclass
class RebalancingThreshold:
    """Динамический расчёт минимального порога ребалансировки"""
    
    base_threshold_usd: float = 50.0  # Базовый порог 50 USDC (было 10)
    min_threshold_usd: float = 30.0   # Абсолютный минимум
    max_threshold_usd: float = 140.0  # Абсолютный максимум
    
    # Коэффициенты
    volatility_multiplier: float = 3.0
    cost_buffer_multiplier: float = 1.5
    
    def calculate_optimal_threshold(
        self,
        position_size_usd: float,
        recent_volatility_pct: float,
        hyperliquid_fee_pct: Optional[float] = None,  # НОВОЕ: Опционально, будет получено из RollingCostModel
        avg_slippage_pct: Optional[float] = None,  # НОВОЕ: Опционально, будет получено из RollingCostModel
        lp_range_width_pct: float = 0.10,  # 10% диапазон LP
        rolling_cost_model: Optional[Any] = None,  # НОВОЕ: RollingCostModel для эмпирических данных
    ) -> float:
        """
        Рассчитывает оптимальный порог на основе:
        1. Стоимости ребаланса (fees + slippage)
        2. Волатильности (частота триггеров)
        3. Ширины LP диапазона (gamma exposure)
        """
        
        # НОВОЕ: Получаем затраты из RollingCostModel если доступен
        if rolling_cost_model:
            try:
                metrics = rolling_cost_model.get_cost_metrics()
                if metrics.data_source == "empirical":
                    # Используем эмпирические данные
                    hyperliquid_fee_pct = metrics.hedge_fee_bps / 10000.0  # bps -> decimal
                    avg_slippage_pct = metrics.hedge_slippage_bps / 10000.0
                    logger.debug(
                        f"[DynamicThreshold] Используются эмпирические затраты: "
                        f"fee={hyperliquid_fee_pct:.4%}, slippage={avg_slippage_pct:.4%}"
                    )
            except Exception as e:
                logger.warning(f"[DynamicThreshold] Ошибка получения затрат из RollingCostModel: {e}, используем fallback")
        
        # Fallback к переданным значениям или консервативным по умолчанию
        if hyperliquid_fee_pct is None:
            hyperliquid_fee_pct = 0.00035  # 0.035% средняя
        if avg_slippage_pct is None:
            avg_slippage_pct = 0.002  # 0.2%
        
        # 1. Стоимость одного ребаланса
        trade_cost_pct = hyperliquid_fee_pct + avg_slippage_pct
        cost_per_trade_usd = position_size_usd * trade_cost_pct
        
        # 2. Минимальный порог = стоимость × буфер
        min_economic_threshold = cost_per_trade_usd * self.cost_buffer_multiplier
        
        # 3. Корректировка на волатильность
        # Высокая волатильность → выше порог (избежать overtrading)
        vol_adjustment = 1.0 + (recent_volatility_pct * self.volatility_multiplier)
        
        # 4. Корректировка на gamma (узкий диапазон)
        # Узкий диапазон → выше порог (меньше чувствительность)
        gamma_factor = max(0.5, 0.10 / max(lp_range_width_pct, 0.01))  # Inverse relationship
        
        # Итоговый расчёт
        optimal_threshold = (
            max(self.base_threshold_usd, min_economic_threshold) 
            * vol_adjustment 
            * gamma_factor
        )
        
        # Ограничения
        optimal_threshold = max(
            self.min_threshold_usd,
            min(self.max_threshold_usd, optimal_threshold)
        )
        
        logger.debug(
            f"[DynamicThreshold] Расчет порога: "
            f"position=${position_size_usd:.0f}, vol={recent_volatility_pct:.2%}, "
            f"range={lp_range_width_pct:.2%}, cost=${cost_per_trade_usd:.2f}, "
            f"threshold=${optimal_threshold:.2f}"
        )
        
        return optimal_threshold


@dataclass
class RebalanceRecord:
    """Запись о выполненном ребалансе"""
    timestamp: float
    cost_usd: float
    delta_usd: float


class RebalancingDecision:
    """Принятие решений о ребалансировке с учётом accumulated costs"""
    
    def __init__(self, threshold_calculator: RebalancingThreshold):
        self.threshold_calc = threshold_calculator
        self.recent_rebalances: List[RebalanceRecord] = []  # История последних ребалансов
        self.accumulated_cost_24h = 0.0
    
    def should_rebalance(
        self,
        current_delta_usd: float,
        position_size_usd: float,
        recent_volatility: float,
        lp_range_width: float,
        max_daily_cost_usd: float = 20.0,  # Лимит затрат 20 USDC/день
        min_cooldown_seconds: int = 300,  # Минимальный cooldown 5 минут
        rolling_cost_model: Optional[Any] = None  # НОВОЕ: RollingCostModel для эмпирических затрат
    ) -> Tuple[bool, str]:
        """
        Возвращает (should_rebalance, reason)
        """
        
        # Рассчитать порог
        threshold = self.threshold_calc.calculate_optimal_threshold(
            position_size_usd=position_size_usd,
            recent_volatility_pct=recent_volatility,
            lp_range_width_pct=lp_range_width,
            rolling_cost_model=rolling_cost_model  # НОВОЕ: Передаем RollingCostModel
        )
        
        # Проверка 1: Дельта превышает порог?
        if abs(current_delta_usd) < threshold:
            return False, f"Delta {current_delta_usd:.2f} < threshold {threshold:.2f} USDC"
        
        # НОВОЕ: Проверка 2: Лимит дневных затрат (используем эмпирические данные если доступны)
        if rolling_cost_model:
            try:
                metrics = rolling_cost_model.get_cost_metrics()
                trade_cost_pct = (metrics.hedge_fee_bps + metrics.hedge_slippage_bps) / 10000.0
                estimated_cost = position_size_usd * trade_cost_pct
            except Exception as e:
                logger.warning(f"[RebalancingDecision] Ошибка получения затрат: {e}, используем fallback")
                estimated_cost = position_size_usd * 0.00235  # ~0.235% per trade (fee + slippage)
        else:
            estimated_cost = position_size_usd * 0.00235  # ~0.235% per trade (fee + slippage)
        if self.accumulated_cost_24h + estimated_cost > max_daily_cost_usd:
            return False, (
                f"Daily cost limit reached: ${self.accumulated_cost_24h:.2f}/"
                f"${max_daily_cost_usd:.2f} (estimated cost: ${estimated_cost:.2f})"
            )
        
        # Проверка 3: Cooldown после последнего ребаланса
        if self.recent_rebalances:
            last_rebalance_time = self.recent_rebalances[-1].timestamp
            # Динамический cooldown: 5-60 минут в зависимости от волатильности
            cooldown_seconds = max(
                min_cooldown_seconds,
                int(3600 / max(recent_volatility * 100, 1))  # 5-60min
            )
            
            time_since_last = time.time() - last_rebalance_time
            if time_since_last < cooldown_seconds:
                remaining = cooldown_seconds - time_since_last
                return False, f"Cooldown active: {remaining:.0f}s remaining (min: {cooldown_seconds}s)"
        
        return True, (
            f"Rebalance approved: delta=${current_delta_usd:.2f}, "
            f"threshold=${threshold:.2f}, estimated_cost=${estimated_cost:.2f}"
        )
    
    def record_rebalance(self, delta_usd: float, cost_usd: float):
        """Записать выполненный ребаланс"""
        now = time.time()
        self.recent_rebalances.append(RebalanceRecord(
            timestamp=now,
            cost_usd=cost_usd,
            delta_usd=delta_usd
        ))
        self.accumulated_cost_24h += cost_usd
        
        # Очистить старые записи (>24h)
        cutoff = now - 86400  # 24 часа
        self.recent_rebalances = [
            r for r in self.recent_rebalances if r.timestamp > cutoff
        ]
        self.accumulated_cost_24h = sum(r.cost_usd for r in self.recent_rebalances)
        
        logger.info(
            f"[RebalancingDecision] Recorded rebalance: delta=${delta_usd:.2f}, "
            f"cost=${cost_usd:.2f}, daily_total=${self.accumulated_cost_24h:.2f}"
        )
    
    def get_stats(self) -> dict:
        """Получить статистику ребалансировок"""
        now = time.time()
        last_24h = [r for r in self.recent_rebalances if r.timestamp > now - 86400]
        
        return {
            "rebalances_24h": len(last_24h),
            "total_cost_24h_usd": self.accumulated_cost_24h,
            "avg_cost_per_rebalance": (
                self.accumulated_cost_24h / len(last_24h) 
                if last_24h else 0.0
            ),
            "last_rebalance_time": (
                last_24h[-1].timestamp if last_24h else None
            )
        }





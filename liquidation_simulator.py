"""
Liquidation Risk Simulator
Monte Carlo симуляция вероятности ликвидации при различных price paths
"""
import math
import random
import logging
from typing import Dict, List, Tuple
from dataclasses import dataclass

logger = logging.getLogger("liquidation_simulator")


@dataclass
class LiquidationRiskMetrics:
    """Метрики риска ликвидации"""
    liquidation_probability: float  # Вероятность ликвидации (0-1)
    average_loss_if_liquidated: float  # Средний loss при ликвидации (USDC)
    var_99_price: float  # 99% VaR цена (для short позиций)
    current_distance_to_liq: float  # Текущее расстояние до ликвидации (%)
    recommendation: str  # Рекомендация по действию


class LiquidationRiskSimulator:
    """
    Симулятор риска ликвидации для периодических контрактов
    
    Использует Monte Carlo симуляцию (Geometric Brownian Motion) для оценки
    вероятности ликвидации при различных price paths.
    """
    
    def __init__(
        self,
        num_simulations: int = 1000,
        time_horizon_hours: int = 24
    ):
        self.num_sims = num_simulations
        self.time_horizon = time_horizon_hours
    
    def simulate_price_paths(
        self,
        current_price: float,
        volatility: float,
        drift: float = 0.0,
        random_seed: int = None
    ) -> List[List[float]]:
        """
        GBM (Geometric Brownian Motion) симуляция price paths
        
        dS/S = μ dt + σ dW
        
        Args:
            current_price: Текущая цена
            volatility: Годовая волатильность (десятичное, например 0.50 = 50%)
            drift: Drift (тренд, десятичное, по умолчанию 0 = без тренда)
            random_seed: Seed для воспроизводимости (опционально)
        
        Returns:
            Список price paths, каждый path - список цен по времени
        """
        if random_seed is not None:
            random.seed(random_seed)
        
        dt = 1.0 / 24  # Hourly steps (1 час)
        steps = int(self.time_horizon)
        
        paths = []
        for _ in range(self.num_sims):
            path = [current_price]
            price = current_price
            
            for t in range(1, steps + 1):
                # Random shock из нормального распределения
                random_shock = random.normalvariate(0, 1)
                
                # GBM формула: S(t+dt) = S(t) * exp((μ - σ²/2) * dt + σ * sqrt(dt) * dW)
                # Конвертируем годовую волатильность в почасовую
                vol_hourly = volatility / math.sqrt(365 * 24)
                drift_hourly = drift / (365 * 24)
                
                price_change = math.exp(
                    (drift_hourly - 0.5 * vol_hourly ** 2) * dt +
                    vol_hourly * math.sqrt(dt) * random_shock
                )
                
                price = price * price_change
                path.append(price)
            
            paths.append(path)
        
        return paths
    
    def calculate_liquidation_probability(
        self,
        current_price: float,
        liquidation_price: float,
        position_size_usdc: float,
        leverage: float,
        volatility: float,
        is_short: bool = True
    ) -> LiquidationRiskMetrics:
        """
        Monte Carlo симуляция вероятности ликвидации
        
        Args:
            current_price: Текущая цена
            liquidation_price: Цена ликвидации
            position_size_usdc: Размер позиции в USDC (notional)
            leverage: Плечо позиции
            volatility: Годовая волатильность (десятичное)
            is_short: True для short позиций (по умолчанию)
        
        Returns:
            LiquidationRiskMetrics с рассчитанными метриками
        """
        try:
            # Симулируем price paths
            paths = self.simulate_price_paths(
                current_price=current_price,
                volatility=volatility,
                drift=0.0  # Без тренда для консервативной оценки
            )
            
            # Для short позиций: ликвидация когда price > liquidation_price
            # Для long позиций: ликвидация когда price < liquidation_price
            liquidated_paths = []
            for path in paths:
                if is_short:
                    # Short ликвидируется при росте цены выше ликвидации
                    liquidated = any(p >= liquidation_price for p in path)
                else:
                    # Long ликвидируется при падении цены ниже ликвидации
                    liquidated = any(p <= liquidation_price for p in path)
                
                liquidated_paths.append(liquidated)
            
            liquidation_prob = sum(liquidated_paths) / len(liquidated_paths)
            
            # Средний loss при ликвидации
            # Loss ≈ position_size * (1 - 1/leverage) для short позиций
            if sum(liquidated_paths) > 0:
                avg_loss = position_size_usdc * (1 - 1/leverage) * 0.9  # 90% от notional как примерный loss
            else:
                avg_loss = 0.0
            
            # 99% VaR (worst 1% scenarios)
            final_prices = [path[-1] for path in paths]
            if is_short:
                # Для short: худший сценарий - максимальная цена (больший loss)
                var_99_price = sorted(final_prices, reverse=True)[int(len(final_prices) * 0.01)]
            else:
                # Для long: худший сценарий - минимальная цена
                var_99_price = sorted(final_prices)[int(len(final_prices) * 0.01)]
            
            # Текущее расстояние до ликвидации
            if is_short:
                # Для short: distance = (liq_price - current) / current
                distance_pct = (liquidation_price - current_price) / current_price
            else:
                # Для long: distance = (current - liq_price) / current
                distance_pct = (current_price - liquidation_price) / current_price
            
            # Рекомендация
            recommendation = self._get_recommendation(liquidation_prob, distance_pct)
            
            metrics = LiquidationRiskMetrics(
                liquidation_probability=liquidation_prob,
                average_loss_if_liquidated=avg_loss,
                var_99_price=var_99_price,
                current_distance_to_liq=distance_pct,
                recommendation=recommendation
            )
            
            logger.info(
                f"[LiquidationSim] Probability: {liquidation_prob:.2%}, "
                f"Distance: {distance_pct:.1%}, VaR 99%: ${var_99_price:.4f}, "
                f"Recommendation: {recommendation}"
            )
            
            return metrics
            
        except Exception as e:
            logger.error(f"[LiquidationSim] Ошибка симуляции: {e}", exc_info=True)
            return LiquidationRiskMetrics(
                liquidation_probability=0.0,
                average_loss_if_liquidated=0.0,
                var_99_price=current_price,
                current_distance_to_liq=0.0,
                recommendation="ERROR: Simulation failed"
            )
    
    def _get_recommendation(self, liq_prob: float, distance_pct: float) -> str:
        """Получить рекомендацию на основе вероятности и расстояния"""
        if liq_prob > 0.20:
            return "CRITICAL: Reduce leverage immediately"
        elif liq_prob > 0.10:
            return "WARNING: Consider reducing position"
        elif liq_prob > 0.05:
            return "CAUTION: Monitor closely"
        elif distance_pct < 0.10:  # Менее 10% до ликвидации
            return "WARNING: Close to liquidation price"
        elif distance_pct < 0.20:  # Менее 20% до ликвидации
            return "CAUTION: Monitor liquidation distance"
        else:
            return "SAFE: Current position acceptable"





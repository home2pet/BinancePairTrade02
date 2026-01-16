"""
LP Backtester - симуляция LP-стратегии на исторических данных
"""
import logging
import math
from typing import List, Dict, Tuple, Optional
from dataclasses import dataclass
from datetime import datetime, timedelta

from .metrics import MetricsCalculator, BacktestMetrics
from .regimes import RegimeDetector, MarketRegime

logger = logging.getLogger("backtest.lp_backtester")


@dataclass
class BacktestConfig:
    """Конфигурация backtest"""
    initial_capital_usd: float
    start_date: str  # YYYY-MM-DD
    end_date: str  # YYYY-MM-DD
    fee_rate: float = 0.003  # 0.3% fee rate
    rebalance_fee_rate: float = 0.002  # 0.2% fee за ребалансировку
    funding_rate_avg: float = 0.0001  # Средний funding rate


@dataclass
class BacktestState:
    """Состояние backtest"""
    timestamp: float
    price: float
    lp_value_usd: float
    hedge_value_usd: float
    total_equity_usd: float
    aster_in_lp: float
    usdt_in_lp: float
    hedge_size_aster: float
    il_usd: float
    fees_collected_usd: float
    funding_costs_usd: float
    in_range: bool


class LPBacktester:
    """
    Backtester для LP-стратегии
    
    Симулирует:
    - LP позицию с IL и fees
    - Hedge позицию с funding costs
    - Rebalancing costs
    - Decision engine решения
    """
    
    def __init__(self, config: BacktestConfig):
        self.config = config
        self.metrics_calculator = MetricsCalculator()
        self.regime_detector = RegimeDetector()
        
        # История для метрик
        self.price_history: List[float] = []
        self.il_history: List[float] = []
        self.equity_curve: List[float] = []
        self.returns: List[float] = []
        self.rebalance_count: int = 0
        
        # Состояние
        self.current_state: Optional[BacktestState] = None
    
    def simulate_lp_position(
        self,
        price: float,
        range_lower: float,
        range_upper: float,
        initial_aster: float,
        initial_usdt: float,
        initial_price: float
    ) -> Tuple[float, float, float]:
        """
        Симулировать LP позицию
        
        Args:
            price: Текущая цена
            range_lower: Нижняя граница диапазона
            range_upper: Верхняя граница диапазона
            initial_aster: Начальное количество ASTER
            initial_usdt: Начальное количество USDT
            initial_price: Начальная цена
            
        Returns:
            (aster_in_lp, usdt_in_lp, il_usd)
        """
        # Упрощенная модель V3 LP
        # Если цена в диапазоне: перераспределение между ASTER и USDT
        # Если цена вне диапазона: вся ликвидность в одном токене
        
        if price < range_lower:
            # Ниже диапазона - вся ликвидность в ASTER
            total_value = initial_aster * initial_price + initial_usdt
            aster_in_lp = total_value / price
            usdt_in_lp = 0.0
        elif price > range_upper:
            # Выше диапазона - вся ликвидность в USDT
            total_value = initial_aster * initial_price + initial_usdt
            aster_in_lp = 0.0
            usdt_in_lp = total_value
        else:
            # В диапазоне - перераспределение
            # Упрощенная формула для V3
            sqrt_price = math.sqrt(price)
            sqrt_lower = math.sqrt(range_lower)
            sqrt_upper = math.sqrt(range_upper)
            
            # Нормализуем к диапазону
            if sqrt_price < sqrt_lower:
                sqrt_price = sqrt_lower
            elif sqrt_price > sqrt_upper:
                sqrt_price = sqrt_upper
            
            # Расчет количества токенов (упрощенно)
            # Более точная формула требует знания liquidity
            total_value = initial_aster * initial_price + initial_usdt
            ratio = (sqrt_price - sqrt_lower) / (sqrt_upper - sqrt_lower) if sqrt_upper > sqrt_lower else 0.5
            
            aster_in_lp = total_value * (1 - ratio) / price
            usdt_in_lp = total_value * ratio
        
        # Рассчитываем IL
        held_value = initial_aster * price + initial_usdt
        lp_value = aster_in_lp * price + usdt_in_lp
        il_usd = held_value - lp_value
        
        return aster_in_lp, usdt_in_lp, il_usd
    
    def simulate_hedge(
        self,
        hedge_size_aster: float,
        price: float,
        funding_rate: float
    ) -> Tuple[float, float]:
        """
        Симулировать hedge позицию
        
        Args:
            hedge_size_aster: Размер hedge в ASTER
            price: Текущая цена
            funding_rate: Funding rate
            
        Returns:
            (hedge_value_usd, funding_cost_usd)
        """
        hedge_value_usd = hedge_size_aster * price
        funding_cost_usd = hedge_value_usd * funding_rate  # Упрощенно: funding за период
        
        return hedge_value_usd, funding_cost_usd
    
    def run_backtest(
        self,
        price_data: List[Tuple[float, float]],  # [(timestamp, price), ...]
        decision_function: callable,  # Функция принятия решений
        range_lower: float,
        range_upper: float,
        initial_aster: float,
        initial_usdt: float
    ) -> BacktestMetrics:
        """
        Запустить backtest
        
        Args:
            price_data: История цен [(timestamp, price), ...]
            decision_function: Функция для принятия решений о ребалансировке
            range_lower: Нижняя граница диапазона
            range_upper: Верхняя граница диапазона
            initial_aster: Начальное количество ASTER
            initial_usdt: Начальное количество USDT
            
        Returns:
            BacktestMetrics
        """
        if not price_data:
            logger.error("[LPBacktester] No price data provided")
            return self.metrics_calculator.calculate_all_metrics(
                [], range_lower, range_upper, [], 0, 0.0, [], [], 0.0, 0.0
            )
        
        # Инициализация
        initial_price = price_data[0][1]
        current_aster = initial_aster
        current_usdt = initial_usdt
        hedge_size_aster = 0.0
        total_fees_collected = 0.0
        total_funding_costs = 0.0
        total_rebalance_costs = 0.0
        
        # История для метрик
        self.price_history = []
        self.il_history = []
        self.equity_curve = []
        self.returns = []
        self.rebalance_count = 0
        
        # Симуляция
        for timestamp, price in price_data:
            self.price_history.append(price)
            
            # Симулируем LP позицию
            aster_in_lp, usdt_in_lp, il_usd = self.simulate_lp_position(
                price, range_lower, range_upper,
                current_aster, current_usdt, initial_price
            )
            
            # Симулируем hedge
            hedge_value, funding_cost = self.simulate_hedge(
                hedge_size_aster, price, self.config.funding_rate_avg
            )
            
            # Рассчитываем fees (упрощенно: пропорционально времени в диапазоне)
            in_range = range_lower <= price <= range_upper
            lp_value = aster_in_lp * price + usdt_in_lp
            fees = lp_value * self.config.fee_rate * (1.0 if in_range else 0.1)  # Меньше fees вне диапазона
            total_fees_collected += fees
            
            # Funding costs
            total_funding_costs += funding_cost
            
            # Принимаем решение о ребалансировке
            # decision_function должна возвращать (should_rebalance, hedge_delta_aster)
            try:
                should_rebalance, hedge_delta = decision_function(
                    price, aster_in_lp, hedge_size_aster, il_usd
                )
                
                if should_rebalance and abs(hedge_delta) > 0.01:
                    # Ребалансировка
                    hedge_size_aster += hedge_delta
                    rebalance_cost = abs(hedge_delta) * price * self.config.rebalance_fee_rate
                    total_rebalance_costs += rebalance_cost
                    self.rebalance_count += 1
            except Exception as e:
                logger.warning(f"[LPBacktester] Error in decision function: {e}")
            
            # Обновляем состояние
            lp_value = aster_in_lp * price + usdt_in_lp
            total_equity = lp_value + hedge_value - total_funding_costs - total_rebalance_costs
            
            self.il_history.append(il_usd)
            self.equity_curve.append(total_equity)
            
            # Returns
            if len(self.equity_curve) > 1:
                prev_equity = self.equity_curve[-2]
                if prev_equity > 0:
                    ret = (total_equity - prev_equity) / prev_equity
                    self.returns.append(ret)
                else:
                    self.returns.append(0.0)
            else:
                self.returns.append(0.0)
        
        # Рассчитываем метрики
        initial_equity = initial_aster * initial_price + initial_usdt
        final_equity = self.equity_curve[-1] if self.equity_curve else initial_equity
        
        return self.metrics_calculator.calculate_all_metrics(
            price_history=self.price_history,
            range_lower=range_lower,
            range_upper=range_upper,
            il_history=self.il_history,
            rebalance_count=self.rebalance_count,
            position_value_usd=initial_equity,
            equity_curve=self.equity_curve,
            returns=self.returns,
            fees_collected_usd=total_fees_collected,
            funding_costs_usd=total_funding_costs
        )




"""
Backtest Engine
Валидация стратегии на исторических данных LP + futures
"""
import math
import logging
from typing import List, Dict, Tuple, Optional
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import time

logger = logging.getLogger("backtester")


@dataclass
class BacktestResult:
    """Результаты backtest"""
    total_pnl: float  # Общий PnL (USDC)
    sharpe_ratio: float  # Sharpe ratio
    sortino_ratio: float  # Sortino ratio
    max_drawdown: float  # Максимальная просадка (%)
    win_rate: float  # Win rate (%)
    total_trades: int  # Общее количество сделок
    avg_trade_pnl: float  # Средний PnL на сделку
    profitability_pct: float  # Прибыльность (%)
    daily_returns: List[float]  # Дневные returns
    equity_curve: List[float]  # Кривая капитала


class LPHedgingBacktester:
    """
    Backtest engine для LP hedging стратегии
    
    Симулирует:
    - LP позицию с IL и fees
    - Hedge позицию на perps с funding costs
    - Rebalancing costs
    - Gas costs
    """
    
    def __init__(
        self,
        initial_capital: float,
        lp_pool_address: str,
        start_date: str,
        end_date: str
    ):
        self.capital = initial_capital
        self.pool = lp_pool_address
        self.start = start_date
        self.end = end_date
        
        # Data sources (placeholder - нужно интегрировать реальные источники)
        self.pool_data = None  # LP reserves from The Graph
        self.price_data = None  # OHLCV from ccxt/CoinGecko
        self.funding_data = None  # Funding rates from Hyperliquid
    
    def load_historical_data(self):
        """
        Fetch historical LP reserves, prices, funding rates
        
        TODO: Интеграция с The Graph, ccxt, Hyperliquid API
        """
        logger.warning("[Backtester] load_historical_data() - TODO: интеграция с источниками данных")
        pass
    
    def simulate_lp_position(
        self,
        price_path: List[float],
        tick_lower: float,
        tick_upper: float,
        initial_amounts: Tuple[float, float]  # (aster, usdt)
    ) -> List[Dict]:
        """
        Симуляция LP value и impermanent loss
        
        Args:
            price_path: Список цен по времени
            tick_lower: Нижняя цена диапазона
            tick_upper: Верхняя цена диапазона
            initial_amounts: Начальные количества (aster, usdt)
        
        Returns:
            Список результатов по времени
        """
        results = []
        
        initial_aster, initial_usdt = initial_amounts
        initial_price = price_path[0] if price_path else 0.7
        initial_value = initial_aster * initial_price + initial_usdt
        
        for i, price in enumerate(price_path):
            # Упрощенный расчет LP value для V3
            # Если price in range: V = sqrt(P/P_lower) * L для token0 + sqrt(P_upper/P) * L для token1
            # Если out of range: V = все в одном токене
            
            if price < tick_lower:
                # Ниже диапазона - вся ликвидность в ASTER
                lp_value = (initial_aster + initial_usdt / initial_price) * price
                hold_value = initial_aster * price + initial_usdt
                
            elif price > tick_upper:
                # Выше диапазона - вся ликвидность в USDT
                lp_value = (initial_aster * initial_price + initial_usdt)
                hold_value = initial_aster * price + initial_usdt
                
            else:
                # В диапазоне - пропорциональное распределение
                sqrt_p = math.sqrt(price)
                sqrt_lower = math.sqrt(tick_lower)
                sqrt_upper = math.sqrt(tick_upper)
                
                # Упрощенный расчет (реальная формула сложнее)
                ratio = (sqrt_upper - sqrt_p) / (sqrt_upper - sqrt_lower)
                lp_value = (
                    (initial_aster * ratio * price) +
                    (initial_usdt * (1 - ratio))
                )
                hold_value = initial_aster * price + initial_usdt
            
            il = (hold_value - lp_value) / hold_value if hold_value > 0 else 0.0
            
            # Fees accrued (упрощенная оценка)
            # Предполагаем 0.05% fee tier и volume/TVL ratio
            volume_estimate = 1000000  # Примерный объем
            tvl_estimate = 10000000   # Примерный TVL
            fees_per_trade = lp_value * 0.0005 * (volume_estimate / tvl_estimate)
            fees = fees_per_trade * (i + 1) / len(price_path)  # Накопленные fees
            
            results.append({
                'timestamp': i,
                'price': price,
                'lp_value': lp_value,
                'hold_value': hold_value,
                'il_pct': il,
                'fees_usd': fees
            })
        
        return results
    
    def simulate_hedge_trades(
        self,
        lp_delta_series: List[float],
        price_series: List[float],
        funding_series: List[float],
        hedge_ratio: float = 0.85,
        rebalance_threshold: float = 0.025  # 2.5%
    ) -> List[Dict]:
        """
        Симуляция hedge orders на perps
        
        Args:
            lp_delta_series: Список delta exposure по времени
            price_series: Список цен по времени
            funding_series: Список funding rates по времени
            hedge_ratio: Коэффициент хеджирования
            rebalance_threshold: Порог для ребалансировки
        
        Returns:
            Список результатов по времени
        """
        hedge_position = 0.0  # Текущий hedge (ASTER)
        hedge_pnl = 0.0
        cumulative_funding = 0.0
        rebalance_count = 0
        
        results = []
        
        for i in range(len(lp_delta_series)):
            target_hedge = lp_delta_series[i] * hedge_ratio
            
            # Rebalance если drift > threshold
            delta_drift = abs(target_hedge - hedge_position) / max(target_hedge, 1.0)
            
            if delta_drift > rebalance_threshold:
                # Execute hedge trade
                trade_size = target_hedge - hedge_position
                
                # Торговая комиссия (0.02-0.03% для maker/taker)
                trade_fee = abs(trade_size) * price_series[i] * 0.00025  # Средняя комиссия
                hedge_pnl -= trade_fee
                
                # Обновляем позицию
                hedge_position = target_hedge
                rebalance_count += 1
            
            # Funding cost (каждые 8 часов)
            if i % 3 == 0:  # Каждые 3 периода (8 часов)
                funding_cost = hedge_position * price_series[i] * funding_series[i] if funding_series[i] < 0 else 0
                cumulative_funding += funding_cost
                hedge_pnl -= funding_cost
            
            # Unrealized PnL от хеджа (при изменении цены)
            if i > 0:
                price_change = (price_series[i] - price_series[i-1]) / price_series[i-1]
                hedge_pnl += hedge_position * price_series[i-1] * price_change  # Short = profit при падении
            
            results.append({
                'timestamp': i,
                'trade_size': trade_size if delta_drift > rebalance_threshold else 0.0,
                'hedge_position': hedge_position,
                'funding_rate': funding_series[i] if i < len(funding_series) else 0.0,
                'cumulative_pnl': hedge_pnl,
                'cumulative_funding': cumulative_funding,
                'rebalance_count': rebalance_count
            })
        
        return results
    
    def run_backtest(
        self,
        hedge_ratio: float = 0.85,
        rebalance_threshold: float = 0.025
    ) -> BacktestResult:
        """
        Full backtest execution
        
        Args:
            hedge_ratio: Коэффициент хеджирования
            rebalance_threshold: Порог ребалансировки
        
        Returns:
            BacktestResult с метриками
        """
        try:
            logger.info(
                f"[Backtester] Запуск backtest: capital=${self.capital:.0f}, "
                f"hedge_ratio={hedge_ratio:.0%}, threshold={rebalance_threshold:.2%}"
            )
            
            # Загружаем данные (TODO: реальная интеграция)
            self.load_historical_data()
            
            # TODO: Использовать реальные данные вместо симуляции
            logger.warning("[Backtester] Используется placeholder симуляция данных")
            
            # Placeholder: симулированные данные
            price_path = [0.7 + 0.05 * math.sin(i / 10) for i in range(100)]
            lp_delta_series = [400 + 50 * math.sin(i / 20) for i in range(100)]
            funding_series = [0.0013] * 100  # Постоянный funding
            
            # Симулируем LP
            lp_results = self.simulate_lp_position(
                price_path=price_path,
                tick_lower=0.689,
                tick_upper=0.745,
                initial_amounts=(400, 350)
            )
            
            # Симулируем hedges
            hedge_results = self.simulate_hedge_trades(
                lp_delta_series=lp_delta_series,
                price_series=price_path,
                funding_series=funding_series,
                hedge_ratio=hedge_ratio,
                rebalance_threshold=rebalance_threshold
            )
            
            # Комбинируем результаты
            total_pnl = 0.0
            equity_curve = [self.capital]
            daily_returns = []
            
            for i in range(len(price_path)):
                lp_row = lp_results[i]
                hedge_row = hedge_results[i]
                
                # Общий PnL = fees - IL + hedge PnL
                period_pnl = (
                    lp_row['fees_usd'] - (lp_row['il_pct'] * equity_curve[-1]) +
                    (hedge_row['cumulative_pnl'] - hedge_row['cumulative_pnl'] / max(i+1, 1))
                )
                
                total_pnl += period_pnl
                new_equity = equity_curve[-1] + period_pnl
                equity_curve.append(new_equity)
                
                # Daily return
                if i > 0:
                    daily_return = (new_equity - equity_curve[-2]) / equity_curve[-2]
                    daily_returns.append(daily_return)
            
            # Рассчитываем метрики
            from profitability_metrics import ProfitabilityMetricsCalculator
            metrics_calc = ProfitabilityMetricsCalculator()
            
            if daily_returns:
                sharpe = metrics_calc.calculate_sharpe_ratio(daily_returns)
                sortino = metrics_calc.calculate_sortino_ratio(daily_returns)
            else:
                sharpe = sortino = 0.0
            
            max_dd, _ = metrics_calc.calculate_max_drawdown(equity_curve)
            
            # Win rate (упрощенный)
            winning_trades = sum(1 for r in daily_returns if r > 0)
            win_rate = winning_trades / len(daily_returns) if daily_returns else 0.0
            
            # Прибыльность
            final_equity = equity_curve[-1] if equity_curve else self.capital
            profitability_pct = ((final_equity - self.capital) / self.capital) * 100
            
            result = BacktestResult(
                total_pnl=total_pnl,
                sharpe_ratio=sharpe,
                sortino_ratio=sortino,
                max_drawdown=max_dd,
                win_rate=win_rate,
                total_trades=len([r for r in hedge_results if r.get('trade_size', 0) != 0]),
                avg_trade_pnl=total_pnl / max(len(hedge_results), 1),
                profitability_pct=profitability_pct,
                daily_returns=daily_returns,
                equity_curve=equity_curve
            )
            
            logger.info(
                f"[Backtester] ✅ Backtest завершен: PnL=${total_pnl:.2f}, "
                f"Sharpe={sharpe:.2f}, Max DD={max_dd:.2%}, Win Rate={win_rate:.1%}"
            )
            
            return result
            
        except Exception as e:
            logger.error(f"[Backtester] Ошибка backtest: {e}", exc_info=True)
            return BacktestResult(
                total_pnl=0.0,
                sharpe_ratio=0.0,
                sortino_ratio=0.0,
                max_drawdown=0.0,
                win_rate=0.0,
                total_trades=0,
                avg_trade_pnl=0.0,
                profitability_pct=0.0,
                daily_returns=[],
                equity_curve=[self.capital]
            )





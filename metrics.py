"""
Метрики для backtest LP-стратегии
"""
import math
from dataclasses import dataclass
from typing import List, Optional


@dataclass
class BacktestMetrics:
    """Метрики backtest"""
    # Основные метрики
    time_in_range_pct: float  # Процент времени в диапазоне (0.0 - 1.0)
    gamma_income_usd: float  # Доход от gamma (fees proxy)
    total_il_usd: float  # Общий IL
    max_il_usd: float  # Максимальный IL
    il_slope_avg: float  # Средний IL slope
    il_recovery_time_hours: float  # Время восстановления после IL
    rebalance_cost_usd: float  # Стоимость ребалансировок
    rebalance_count: int  # Количество ребалансировок
    
    # Risk-adjusted метрики
    risk_adjusted_pnl: float  # PnL с учетом риска
    sharpe_ratio: float  # Sharpe ratio
    sortino_ratio: float  # Sortino ratio
    max_drawdown_pct: float  # Максимальная просадка
    
    # Дополнительные метрики
    total_fees_collected_usd: float  # Всего собрано fees
    total_funding_costs_usd: float  # Всего оплачено funding
    net_profit_usd: float  # Чистая прибыль
    
    # Scoring
    score: float  # Общий score (0.35*TIR + 0.35*gamma_income - 0.20*IL - 0.10*rebalance_cost)


class MetricsCalculator:
    """Калькулятор метрик для backtest"""
    
    def __init__(self):
        pass
    
    def calculate_time_in_range(
        self,
        price_history: List[float],
        range_lower: float,
        range_upper: float
    ) -> float:
        """
        Рассчитать процент времени в диапазоне
        
        Args:
            price_history: История цен
            range_lower: Нижняя граница диапазона
            range_upper: Верхняя граница диапазона
            
        Returns:
            Процент времени в диапазоне (0.0 - 1.0)
        """
        if not price_history:
            return 0.0
        
        in_range_count = sum(
            1 for price in price_history
            if range_lower <= price <= range_upper
        )
        
        return in_range_count / len(price_history)
    
    def calculate_gamma_income(
        self,
        time_in_range_pct: float,
        position_value_usd: float,
        fee_rate: float = 0.003  # 0.3% fee rate
    ) -> float:
        """
        Рассчитать доход от gamma (fees proxy)
        
        Args:
            time_in_range_pct: Процент времени в диапазоне
            position_value_usd: Стоимость позиции
            fee_rate: Fee rate пула
            
        Returns:
            Доход от gamma в USD
        """
        # Упрощенная модель: fees пропорциональны времени в диапазоне
        # Более точная модель требует учета объема торгов
        base_fees = position_value_usd * fee_rate * time_in_range_pct
        return base_fees
    
    def calculate_il_metrics(
        self,
        il_history: List[float]
    ) -> dict:
        """
        Рассчитать метрики IL
        
        Returns:
            dict с метриками IL
        """
        if not il_history:
            return {
                "total_il": 0.0,
                "max_il": 0.0,
                "il_slope_avg": 0.0,
                "il_recovery_time": 0.0
            }
        
        total_il = sum(il_history)
        max_il = max(il_history)
        
        # Средний IL slope
        if len(il_history) >= 2:
            slopes = [
                il_history[i] - il_history[i-1]
                for i in range(1, len(il_history))
            ]
            il_slope_avg = sum(slopes) / len(slopes) if slopes else 0.0
        else:
            il_slope_avg = 0.0
        
        # Время восстановления после IL (упрощенно)
        # Находим максимальный IL и время до возврата к 50% от максимума
        il_recovery_time = 0.0
        if max_il > 0:
            max_idx = il_history.index(max_il)
            recovery_threshold = max_il * 0.5
            
            for i in range(max_idx + 1, len(il_history)):
                if il_history[i] <= recovery_threshold:
                    il_recovery_time = i - max_idx
                    break
        
        return {
            "total_il": total_il,
            "max_il": max_il,
            "il_slope_avg": il_slope_avg,
            "il_recovery_time": il_recovery_time
        }
    
    def calculate_rebalance_cost(
        self,
        rebalance_count: int,
        avg_position_size_usd: float,
        fee_rate: float = 0.002  # 0.2% fee за ребалансировку
    ) -> float:
        """
        Рассчитать стоимость ребалансировок
        
        Args:
            rebalance_count: Количество ребалансировок
            avg_position_size_usd: Средний размер позиции
            fee_rate: Fee rate за ребалансировку
            
        Returns:
            Стоимость ребалансировок в USD
        """
        cost_per_rebalance = avg_position_size_usd * fee_rate
        return rebalance_count * cost_per_rebalance
    
    def calculate_score(
        self,
        time_in_range_pct: float,
        gamma_income_usd: float,
        total_il_usd: float,
        rebalance_cost_usd: float,
        position_value_usd: float
    ) -> float:
        """
        Рассчитать общий score для оптимизации
        
        Формула:
        score = 0.35 * TIR + 0.35 * gamma_income_norm - 0.20 * IL_norm - 0.10 * rebalance_cost_norm
        
        Args:
            time_in_range_pct: Процент времени в диапазоне (0.0 - 1.0)
            gamma_income_usd: Доход от gamma в USD
            total_il_usd: Общий IL в USD
            rebalance_cost_usd: Стоимость ребалансировок в USD
            position_value_usd: Стоимость позиции в USD
            
        Returns:
            Score (чем выше, тем лучше)
        """
        # Нормализуем метрики к [0, 1]
        tir_norm = time_in_range_pct  # Уже в [0, 1]
        
        # Gamma income нормализуем к [0, 1] (предполагаем max = 5% от позиции)
        gamma_income_norm = min(1.0, gamma_income_usd / (position_value_usd * 0.05))
        
        # IL нормализуем к [0, 1] (предполагаем max = 10% от позиции)
        il_norm = min(1.0, abs(total_il_usd) / (position_value_usd * 0.10))
        
        # Rebalance cost нормализуем к [0, 1] (предполагаем max = 2% от позиции)
        rebalance_cost_norm = min(1.0, rebalance_cost_usd / (position_value_usd * 0.02))
        
        # Рассчитываем score
        score = (
            0.35 * tir_norm +
            0.35 * gamma_income_norm -
            0.20 * il_norm -
            0.10 * rebalance_cost_norm
        )
        
        return score
    
    def calculate_risk_adjusted_metrics(
        self,
        equity_curve: List[float],
        returns: List[float]
    ) -> dict:
        """
        Рассчитать risk-adjusted метрики
        
        Args:
            equity_curve: Кривая капитала
            returns: Список returns
            
        Returns:
            dict с метриками
        """
        if not returns or len(returns) < 2:
            return {
                "sharpe_ratio": 0.0,
                "sortino_ratio": 0.0,
                "max_drawdown_pct": 0.0,
                "risk_adjusted_pnl": 0.0
            }
        
        # Sharpe ratio
        mean_return = sum(returns) / len(returns)
        std_return = math.sqrt(sum((r - mean_return) ** 2 for r in returns) / len(returns))
        sharpe_ratio = (mean_return / std_return) if std_return > 0 else 0.0
        
        # Sortino ratio (только отрицательные returns)
        negative_returns = [r for r in returns if r < 0]
        if negative_returns:
            downside_std = math.sqrt(sum(r ** 2 for r in negative_returns) / len(negative_returns))
            sortino_ratio = (mean_return / downside_std) if downside_std > 0 else 0.0
        else:
            sortino_ratio = sharpe_ratio if sharpe_ratio > 0 else 0.0
        
        # Max drawdown
        max_drawdown_pct = 0.0
        if equity_curve:
            peak = equity_curve[0]
            for value in equity_curve:
                if value > peak:
                    peak = value
                drawdown = (peak - value) / peak if peak > 0 else 0.0
                max_drawdown_pct = max(max_drawdown_pct, drawdown)
        
        # Risk-adjusted PnL = итоговый PnL / max_drawdown (если есть)
        if equity_curve and max_drawdown_pct > 0:
            total_pnl = equity_curve[-1] - equity_curve[0]
            risk_adjusted_pnl = total_pnl / max_drawdown_pct if max_drawdown_pct > 0 else total_pnl
        else:
            risk_adjusted_pnl = 0.0
        
        return {
            "sharpe_ratio": sharpe_ratio,
            "sortino_ratio": sortino_ratio,
            "max_drawdown_pct": max_drawdown_pct,
            "risk_adjusted_pnl": risk_adjusted_pnl
        }
    
    def calculate_all_metrics(
        self,
        price_history: List[float],
        range_lower: float,
        range_upper: float,
        il_history: List[float],
        rebalance_count: int,
        position_value_usd: float,
        equity_curve: List[float],
        returns: List[float],
        fees_collected_usd: float = 0.0,
        funding_costs_usd: float = 0.0
    ) -> BacktestMetrics:
        """
        Рассчитать все метрики для backtest
        
        Returns:
            BacktestMetrics
        """
        # Основные метрики
        time_in_range_pct = self.calculate_time_in_range(price_history, range_lower, range_upper)
        gamma_income_usd = self.calculate_gamma_income(time_in_range_pct, position_value_usd)
        
        il_metrics = self.calculate_il_metrics(il_history)
        total_il_usd = il_metrics["total_il"]
        max_il_usd = il_metrics["max_il"]
        il_slope_avg = il_metrics["il_slope_avg"]
        il_recovery_time_hours = il_metrics["il_recovery_time"]
        
        rebalance_cost_usd = self.calculate_rebalance_cost(rebalance_count, position_value_usd)
        
        # Risk-adjusted метрики
        risk_metrics = self.calculate_risk_adjusted_metrics(equity_curve, returns)
        
        # Net profit
        net_profit_usd = fees_collected_usd - funding_costs_usd - total_il_usd - rebalance_cost_usd
        
        # Score
        score = self.calculate_score(
            time_in_range_pct,
            gamma_income_usd,
            total_il_usd,
            rebalance_cost_usd,
            position_value_usd
        )
        
        return BacktestMetrics(
            time_in_range_pct=time_in_range_pct,
            gamma_income_usd=gamma_income_usd,
            total_il_usd=total_il_usd,
            max_il_usd=max_il_usd,
            il_slope_avg=il_slope_avg,
            il_recovery_time_hours=il_recovery_time_hours,
            rebalance_cost_usd=rebalance_cost_usd,
            rebalance_count=rebalance_count,
            risk_adjusted_pnl=risk_metrics["risk_adjusted_pnl"],
            sharpe_ratio=risk_metrics["sharpe_ratio"],
            sortino_ratio=risk_metrics["sortino_ratio"],
            max_drawdown_pct=risk_metrics["max_drawdown_pct"],
            total_fees_collected_usd=fees_collected_usd,
            total_funding_costs_usd=funding_costs_usd,
            net_profit_usd=net_profit_usd,
            score=score
        )




"""
VaR/CVaR Calculator
Value-at-Risk и Conditional VaR для количественных risk limits
"""
import math
import logging
from typing import Dict, List, Tuple
from dataclasses import dataclass

logger = logging.getLogger("var_calculator")


@dataclass
class VaRMetrics:
    """Метрики VaR/CVaR"""
    var_95: float  # Value-at-Risk 95% (USDC)
    var_99: float  # Value-at-Risk 99% (USDC)
    cvar_95: float  # Conditional VaR 95% (Expected Shortfall)
    cvar_99: float  # Conditional VaR 99%
    max_loss: float  # Максимальный loss в симуляции
    expected_return: float  # Ожидаемый return
    volatility: float  # Волатильность returns


class VaRCalculator:
    """
    Калькулятор Value-at-Risk и Conditional VaR
    
    VaR: максимальный loss не превышаемый в (1-α)% случаев
    CVaR (ES): средний loss в worst α% случаев (tail risk)
    """
    
    def __init__(self, confidence_levels: List[float] = [0.95, 0.99]):
        self.confidence_levels = confidence_levels
    
    def calculate_var_cvar(
        self,
        portfolio_value_paths: List[List[float]],  # From simulations
        initial_value: float
    ) -> VaRMetrics:
        """
        Рассчитать VaR и CVaR из симулированных portfolio paths
        
        Args:
            portfolio_value_paths: Список price paths из симуляции [[price1, price2, ...], ...]
            initial_value: Начальная стоимость портфеля (USDC)
        
        Returns:
            VaRMetrics с рассчитанными метриками
        """
        try:
            # Portfolio returns (PnL)
            final_values = [path[-1] for path in portfolio_value_paths]
            pnl_values = [final - initial_value for final in final_values]
            
            if not pnl_values:
                return VaRMetrics(
                    var_95=0.0, var_99=0.0, cvar_95=0.0, cvar_99=0.0,
                    max_loss=0.0, expected_return=0.0, volatility=0.0
                )
            
            # Сортируем PnL для расчета percentiles
            sorted_pnl = sorted(pnl_values)
            
            # VaR: percentile loss
            var_95 = -sorted_pnl[int(len(sorted_pnl) * 0.05)] if len(sorted_pnl) > 0 else 0.0
            var_99 = -sorted_pnl[int(len(sorted_pnl) * 0.01)] if len(sorted_pnl) > 1 else var_95
            
            # CVaR (Expected Shortfall): средний loss в worst α% случаев
            # Для 95% CVaR: средний loss в worst 5% сценариев
            worst_5_pct = sorted_pnl[:max(1, int(len(sorted_pnl) * 0.05))]
            worst_1_pct = sorted_pnl[:max(1, int(len(sorted_pnl) * 0.01))]
            
            cvar_95 = -sum(worst_5_pct) / len(worst_5_pct) if worst_5_pct else var_95
            cvar_99 = -sum(worst_1_pct) / len(worst_1_pct) if worst_1_pct else var_99
            
            # Максимальный loss
            max_loss = -min(sorted_pnl) if sorted_pnl else 0.0
            
            # Ожидаемый return и волатильность
            expected_return = sum(pnl_values) / len(pnl_values) if pnl_values else 0.0
            mean_return = expected_return
            variance = sum((pnl - mean_return) ** 2 for pnl in pnl_values) / len(pnl_values) if pnl_values else 0.0
            volatility = math.sqrt(variance) if variance > 0 else 0.0
            
            metrics = VaRMetrics(
                var_95=var_95,
                var_99=var_99,
                cvar_95=cvar_95,
                cvar_99=cvar_99,
                max_loss=max_loss,
                expected_return=expected_return,
                volatility=volatility
            )
            
            logger.debug(
                f"[VaR] VaR 95%: ${var_95:.2f}, VaR 99%: ${var_99:.2f}, "
                f"CVaR 95%: ${cvar_95:.2f}, CVaR 99%: ${cvar_99:.2f}, "
                f"Max Loss: ${max_loss:.2f}, Expected Return: ${expected_return:.2f}"
            )
            
            return metrics
            
        except Exception as e:
            logger.error(f"[VaR] Ошибка расчета VaR/CVaR: {e}", exc_info=True)
            return VaRMetrics(
                var_95=0.0, var_99=0.0, cvar_95=0.0, cvar_99=0.0,
                max_loss=0.0, expected_return=0.0, volatility=0.0
            )


class RiskLimitEnforcer:
    """
    Enforcer для количественных risk limits на основе VaR/CVaR
    """
    
    def __init__(
        self,
        max_var_usdc: float = 200.0,     # Max VaR для 1k капитала (20%)
        max_cvar_usdc: float = 300.0,    # Max CVaR (30%)
        max_drawdown_pct: float = 0.15   # 15% максимальная просадка
    ):
        self.max_var = max_var_usdc
        self.max_cvar = max_cvar_usdc
        self.max_dd = max_drawdown_pct
        self.var_calc = VaRCalculator()
    
    def check_risk_limits(
        self,
        portfolio_value_paths: List[List[float]],
        current_equity: float,
        liquidation_simulator: 'LiquidationRiskSimulator' = None,
        current_price: float = None,
        liquidation_price: float = None,
        volatility: float = 0.05
    ) -> Dict:
        """
        Проверить соблюдение risk limits
        
        Args:
            portfolio_value_paths: Симулированные price paths
            current_equity: Текущий капитал (USDC)
            liquidation_simulator: Симулятор ликвидации (опционально)
            current_price: Текущая цена (для симуляции ликвидации)
            liquidation_price: Цена ликвидации
            volatility: Волатильность
        
        Returns:
            dict с полями:
            - action: 'NORMAL', 'REDUCE_EXPOSURE', 'EMERGENCY_DELEVERAGE'
            - target_reduction_pct: % уменьшения позиции
            - reason: объяснение
            - metrics: VaRMetrics
        """
        try:
            # Рассчитываем VaR/CVaR
            var_metrics = self.var_calc.calculate_var_cvar(
                portfolio_value_paths,
                current_equity
            )
            
            violations = []
            
            # Проверяем VaR limit
            if var_metrics.var_95 > self.max_var:
                violations.append(f"VaR 95% ${var_metrics.var_95:.0f} > limit ${self.max_var:.0f}")
            
            # Проверяем CVaR limit
            if var_metrics.cvar_95 > self.max_cvar:
                violations.append(f"CVaR 95% ${var_metrics.cvar_95:.0f} > limit ${self.max_cvar:.0f}")
            
            # Проверяем liquidation probability (если есть симулятор)
            if liquidation_simulator and current_price and liquidation_price:
                liq_metrics = liquidation_simulator.calculate_liquidation_probability(
                    current_price=current_price,
                    liquidation_price=liquidation_price,
                    position_size_usdc=current_equity * 0.8,  # Примерная оценка
                    leverage=5.0,  # Примерное плечо
                    volatility=volatility
                )
                
                if liq_metrics.liquidation_probability > 0.15:  # >15% вероятность
                    violations.append(
                        f"Liquidation probability {liq_metrics.liquidation_probability:.1%} > 15%"
                    )
            
            # Определяем действие
            if violations:
                if var_metrics.cvar_95 > self.max_cvar or len(violations) >= 2:
                    action = 'EMERGENCY_DELEVERAGE'
                    target_reduction = 0.50  # Уменьшить на 50%
                    reason = f"CRITICAL: {', '.join(violations)}"
                    logger.critical(f"[RiskLimits] {reason}")
                else:
                    action = 'REDUCE_EXPOSURE'
                    target_reduction = 0.30  # Уменьшить на 30%
                    reason = f"WARNING: {', '.join(violations)}"
                    logger.warning(f"[RiskLimits] {reason}")
                
                return {
                    'action': action,
                    'target_reduction_pct': target_reduction,
                    'reason': reason,
                    'metrics': var_metrics,
                    'violations': violations
                }
            
            return {
                'action': 'NORMAL',
                'target_reduction_pct': 0.0,
                'reason': 'All risk limits within acceptable range',
                'metrics': var_metrics,
                'violations': []
            }
            
        except Exception as e:
            logger.error(f"[RiskLimits] Ошибка проверки risk limits: {e}", exc_info=True)
            return {
                'action': 'NORMAL',
                'target_reduction_pct': 0.0,
                'reason': f'Error: {str(e)}',
                'metrics': None,
                'violations': []
            }





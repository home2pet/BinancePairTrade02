"""
Edge Model: Расчет ExpectedNetPnL и EdgeScore

Edge = ExpectedNetPnL / Capital
EdgeScore = Edge - lambda * RiskPenalty
"""

import logging
import math
from dataclasses import dataclass
from typing import Optional, Dict, Any

logger = logging.getLogger("edge_model")


@dataclass
class EdgeMetrics:
    """Метрики edge для кандидата"""
    expected_net_pnl: float  # Ожидаемый чистый PnL за горизонт
    expected_fees: float  # Ожидаемые fees
    expected_il: float  # Ожидаемый IL
    expected_hedge_pnl: float  # Ожидаемый PnL от хеджа
    expected_funding_cost: float  # Ожидаемая стоимость funding
    expected_rebalance_costs: float  # Ожидаемые costs ребалансировок
    expected_entry_exit_costs: float  # Ожидаемые costs входа/выхода
    
    edge: float  # Edge = ExpectedNetPnL / Capital
    risk_penalty: float  # Штраф за риск
    edge_score: float  # EdgeScore = Edge - lambda * RiskPenalty
    edge_score_normalized: float  # Нормализованный EdgeScore (по цепи)
    
    horizon_hours: int  # Горизонт расчета


class EdgeModel:
    """
    Модель для расчета ExpectedNetPnL и EdgeScore.
    
    ExpectedNetPnL = 
      + ExpectedFees
      + ExpectedGamma (опционально)
      - ExpectedImpermanentLoss
      + ExpectedHedgePnL
      - ExpectedFundingCost
      - ExpectedRebalanceCosts
      - ExpectedEntryExitCosts
    """
    
    def __init__(
        self,
        horizon_hours: int = 24,  # Горизонт расчета (6-24h)
        risk_penalty_lambda: float = 0.5,  # Lambda для risk-adjusted edge
        volatility_lookback_hours: int = 168  # 7 дней для волатильности
    ):
        self.horizon_hours = horizon_hours
        self.risk_penalty_lambda = risk_penalty_lambda
        self.volatility_lookback_hours = volatility_lookback_hours
    
    def compute_edge(
        self,
        capital: float,
        candidate: 'Candidate',  # Из universe_builder
        current_price: float,
        volatility: float,
        funding_rate: float,
        il_estimate: float,  # Ожидаемый IL за горизонт
        gamma_estimate: Optional[float] = None,  # Ожидаемый gamma (опционально)
        rebalance_frequency: float = 0.5,  # Ожидаемая частота ребалансировок (в час)
        position_size_pct: float = 0.5  # Размер позиции (% от капитала)
    ) -> EdgeMetrics:
        """
        Вычислить edge метрики для кандидата.
        
        Args:
            capital: Размер капитала
            candidate: Кандидат из universe
            current_price: Текущая цена
            volatility: Текущая волатильность
            funding_rate: Текущий funding rate
            il_estimate: Ожидаемый IL за горизонт
            gamma_estimate: Ожидаемый gamma (опционально)
            rebalance_frequency: Ожидаемая частота ребалансировок
            position_size_pct: Размер позиции (% от капитала)
        
        Returns:
            EdgeMetrics с расчетными метриками
        """
        position_size_usd = capital * position_size_pct
        
        # 1. Expected Fees
        expected_fees = self._estimate_fees(
            position_size_usd=position_size_usd,
            fee_rate=candidate.lp_fee_rate,
            volume_24h_usd=candidate.lp_volume_24h_usd,
            tvl_usd=candidate.lp_tvl_usd,
            horizon_hours=self.horizon_hours
        )
        
        # 2. Expected IL
        expected_il = il_estimate * position_size_usd / 100.0  # IL в процентах
        
        # 3. Expected Gamma (опционально)
        expected_gamma = gamma_estimate if gamma_estimate is not None else 0.0
        
        # 4. Expected Hedge PnL (от funding)
        expected_hedge_pnl = self._estimate_hedge_pnl(
            position_size_usd=position_size_usd,
            funding_rate=funding_rate,
            horizon_hours=self.horizon_hours
        )
        
        # 5. Expected Funding Cost
        expected_funding_cost = abs(expected_hedge_pnl) if expected_hedge_pnl < 0 else 0.0
        
        # 6. Expected Rebalance Costs
        expected_rebalance_costs = self._estimate_rebalance_costs(
            position_size_usd=position_size_usd,
            rebalance_frequency=rebalance_frequency,
            horizon_hours=self.horizon_hours,
            gas_cost_usd=candidate.estimated_gas_cost_usd
        )
        
        # 7. Expected Entry/Exit Costs (одноразовые затраты, НЕ включаются в per-horizon EdgeScore)
        expected_entry_exit_costs = candidate.estimated_gas_cost_usd * 2  # Вход + выход
        
        # 8. Expected Net PnL (только recurring costs за горизонт)
        # ВАЖНО: entry/exit costs НЕ включаются в expected_net_pnl для EdgeScore,
        # они используются только в hard cost-gate для pool switching
        expected_net_pnl = (
            expected_fees
            + expected_gamma
            - expected_il
            + expected_hedge_pnl
            - expected_funding_cost
            - expected_rebalance_costs
            # expected_entry_exit_costs УБРАНО из per-horizon EdgeScore
        )
        
        # 9. Edge (нормализовано на капитал)
        edge = expected_net_pnl / capital if capital > 0 else 0.0
        
        # 10. Risk Penalty
        risk_penalty = self._calculate_risk_penalty(
            volatility=volatility,
            expected_il=expected_il,
            position_size_usd=position_size_usd
        )
        
        # 11. EdgeScore
        edge_score = edge - self.risk_penalty_lambda * risk_penalty
        
        # 12. Normalized EdgeScore (будет нормализован по цепи позже)
        edge_score_normalized = edge_score
        
        return EdgeMetrics(
            expected_net_pnl=expected_net_pnl,
            expected_fees=expected_fees,
            expected_il=expected_il,
            expected_hedge_pnl=expected_hedge_pnl,
            expected_funding_cost=expected_funding_cost,
            expected_rebalance_costs=expected_rebalance_costs,
            expected_entry_exit_costs=expected_entry_exit_costs,
            edge=edge,
            risk_penalty=risk_penalty,
            edge_score=edge_score,
            edge_score_normalized=edge_score_normalized,
            horizon_hours=self.horizon_hours
        )
    
    def _estimate_fees(
        self,
        position_size_usd: float,
        fee_rate: float,
        volume_24h_usd: float,
        tvl_usd: float,
        horizon_hours: int
    ) -> float:
        """
        Оценить ожидаемые fees за горизонт.
        
        Упрощенная модель: fees пропорциональны объему торговли в пуле.
        """
        if tvl_usd <= 0:
            return 0.0
        
        # Доля нашего капитала в пуле
        our_share = position_size_usd / tvl_usd
        
        # Ожидаемый объем торговли за горизонт
        volume_horizon = volume_24h_usd * (horizon_hours / 24.0)
        
        # Наша доля fees
        expected_fees = volume_horizon * fee_rate * our_share
        
        return max(0.0, expected_fees)
    
    def _estimate_hedge_pnl(
        self,
        position_size_usd: float,
        funding_rate: float,
        horizon_hours: int
    ) -> float:
        """
        Оценить ожидаемый PnL от хеджа (funding).
        
        Если funding_rate положительный, мы платим (short позиция).
        Если отрицательный, мы получаем.
        """
        # Funding rate обычно в день, конвертируем в горизонт
        funding_per_horizon = funding_rate * (horizon_hours / 24.0)
        
        # Short позиция: платим при положительном funding
        hedge_pnl = -position_size_usd * funding_per_horizon
        
        return hedge_pnl
    
    def _estimate_rebalance_costs(
        self,
        position_size_usd: float,
        rebalance_frequency: float,
        horizon_hours: int,
        gas_cost_usd: float
    ) -> float:
        """Оценить ожидаемые costs ребалансировок"""
        # Ожидаемое количество ребалансировок
        expected_rebalances = rebalance_frequency * horizon_hours
        
        # Стоимость одной ребалансировки (gas + slippage)
        cost_per_rebalance = gas_cost_usd + position_size_usd * 0.001  # 0.1% slippage
        
        return expected_rebalances * cost_per_rebalance
    
    def _calculate_risk_penalty(
        self,
        volatility: float,
        expected_il: float,
        position_size_usd: float
    ) -> float:
        """
        Вычислить risk penalty.
        
        Включает:
        - Волатильность returns
        - Drawdown risk (через IL)
        - Tail loss proxy
        """
        # 1. Volatility penalty
        vol_penalty = volatility * 0.5  # Нормализация
        
        # 2. IL penalty (drawdown risk)
        il_penalty = abs(expected_il) / position_size_usd if position_size_usd > 0 else 0.0
        
        # 3. Tail loss proxy (через волатильность)
        tail_penalty = volatility * 1.5  # 1.5x волатильность как proxy для tail
        
        # Комбинированный penalty
        risk_penalty = (vol_penalty + il_penalty + tail_penalty) / 3.0
        
        return max(0.0, risk_penalty)
    
    def normalize_edge_scores(self, edge_scores: list[float]) -> list[float]:
        """
        Нормализовать EdgeScore по цепи используя robust statistics (median / MAD).
        
        MAD = Median Absolute Deviation
        """
        if not edge_scores:
            return []
        
        # Median
        sorted_scores = sorted(edge_scores)
        n = len(sorted_scores)
        median = sorted_scores[n // 2] if n % 2 == 1 else (sorted_scores[n // 2 - 1] + sorted_scores[n // 2]) / 2.0
        
        # MAD
        deviations = [abs(score - median) for score in edge_scores]
        sorted_deviations = sorted(deviations)
        mad = sorted_deviations[n // 2] if n % 2 == 1 else (sorted_deviations[n // 2 - 1] + sorted_deviations[n // 2]) / 2.0
        
        # Нормализация: (score - median) / (MAD + epsilon)
        epsilon = 1e-6
        normalized = [(score - median) / (mad + epsilon) for score in edge_scores]
        
        return normalized


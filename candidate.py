"""
Candidate data structure for optimizer pipeline
Расширенная структура кандидата с поддержкой prefilters и coarse scoring
"""
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any
import time


@dataclass
class OptimizerCandidate:
    """
    Кандидат для оптимизации с полной информацией для prefilters и coarse scoring
    """
    # Идентификация
    candidate_id: str  # Формат: chain:pool_address:hedge_instrument
    chain: str
    pool_address: str
    token0: str
    token1: str
    fee_tier: int
    symbol_pair: str  # e.g., "ASTER/USDT"
    hedge_instrument: str  # e.g., "ASTER-PERP@HYPER"
    
    # Метрики ликвидности (из universe builder или API)
    tvl_usd: float
    vol24_usd: float
    fees24_usd: float
    
    # Метрики hedge
    hedge_vol24_usd: float
    hedge_volume_24h_usd: Optional[float] = None  # Обогащенное значение из Hyperliquid
    hedge_spread_bps: Optional[float] = None
    hedge_tradeable: bool = False  # Обогащенное значение  # Spread в basis points
    
    # Basis (если доступен)
    basis_bps: Optional[float] = None
    
    # Временные метки
    discovered_at_ts: float = field(default_factory=time.time)
    
    # Coarse scoring метрики (заполняются в coarse_scoring)
    coarse_metrics: Dict[str, float] = field(default_factory=dict)
    
    # Prefilter флаги
    prefilter_flags: Dict[str, bool] = field(default_factory=dict)
    
    # Причины отклонения
    rejection_reasons: List[str] = field(default_factory=list)
    
    # Дополнительные метрики (опционально)
    metadata: Dict[str, Any] = field(default_factory=dict)
    
    def add_rejection_reason(self, reason: str):
        """Добавить причину отклонения"""
        if reason not in self.rejection_reasons:
            self.rejection_reasons.append(reason)
    
    def is_rejected(self) -> bool:
        """Проверить, отклонен ли кандидат"""
        return len(self.rejection_reasons) > 0
    
    def to_dict(self) -> Dict:
        """Конвертация в словарь для JSON"""
        return {
            "candidate_id": self.candidate_id,
            "chain": self.chain,
            "pool_address": self.pool_address,
            "token0": self.token0,
            "token1": self.token1,
            "fee_tier": self.fee_tier,
            "symbol_pair": self.symbol_pair,
            "hedge_instrument": self.hedge_instrument,
            "tvl_usd": self.tvl_usd,
            "vol24_usd": self.vol24_usd,
            "fees24_usd": self.fees24_usd,
            "hedge_vol24_usd": self.hedge_vol24_usd,
            "hedge_spread_bps": self.hedge_spread_bps,
            "basis_bps": self.basis_bps,
            "discovered_at_ts": self.discovered_at_ts,
            "coarse_metrics": self.coarse_metrics,
            "prefilter_flags": self.prefilter_flags,
            "rejection_reasons": self.rejection_reasons,
            "metadata": self.metadata
        }
    
    @classmethod
    def from_universe_candidate(cls, candidate, hedge_instrument: str) -> 'OptimizerCandidate':
        """
        Создать OptimizerCandidate из universe_builder.Candidate
        
        Args:
            candidate: Candidate из universe_builder
            hedge_instrument: Hedge instrument символ
        """
        # Формируем candidate_id
        candidate_id = f"{candidate.chain.value}:{candidate.pool_address}:{hedge_instrument}"
        
        # Формируем symbol_pair
        symbol_pair = f"{candidate.token0_symbol}/{candidate.token1_symbol}"
        
        return cls(
            candidate_id=candidate_id,
            chain=candidate.chain.value,
            pool_address=candidate.pool_address,
            token0=candidate.token0_symbol,
            token1=candidate.token1_symbol,
            fee_tier=getattr(candidate, 'fee_tier', 500),
            symbol_pair=symbol_pair,
            hedge_instrument=hedge_instrument,
            tvl_usd=candidate.lp_tvl_usd,
            vol24_usd=candidate.lp_volume_24h_usd,
            fees24_usd=candidate.lp_volume_24h_usd * candidate.lp_fee_rate,  # Приблизительно
            hedge_vol24_usd=candidate.hedge_volume_24h_usd,
            hedge_spread_bps=None,  # Будет заполнено позже если доступно
            basis_bps=None,  # Будет заполнено позже если доступно
            discovered_at_ts=time.time()
        )


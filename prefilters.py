"""
Pre-Filters: Быстрые жесткие фильтры для отсева неподходящих кандидатов
"""
import logging
from typing import List, Dict, Tuple, Any
from collections import defaultdict

from optimizer.candidate import OptimizerCandidate

logger = logging.getLogger("optimizer_prefilters")


def apply_prefilters(
    candidates: List[OptimizerCandidate],
    config: Dict[str, Any]
) -> Tuple[List[OptimizerCandidate], List[OptimizerCandidate], Dict[str, Any]]:
    """
    Применить жесткие фильтры к кандидатам
    
    Args:
        candidates: Список кандидатов
        config: Конфигурация с порогами
    
    Returns:
        (kept, rejected, stats):
        - kept: Кандидаты, прошедшие фильтры
        - rejected: Кандидаты, отклоненные с причинами
        - stats: Статистика по причинам отклонения
    """
    kept = []
    rejected = []
    reason_counts = defaultdict(int)
    
    # Извлекаем пороги из конфига
    min_pool_tvl_usd = config.get("MIN_POOL_TVL_USD", 500_000)
    min_pool_vol24_usd = config.get("MIN_POOL_VOL24_USD", 200_000)
    min_hedge_vol24_usd = config.get("MIN_HEDGE_VOL24_USD", 1_000_000)
    max_basis_bps = config.get("MAX_BASIS_BPS", 100)
    trading_enabled_chains = config.get("trading_enabled_chains", ["BSC"])
    blacklist = config.get("blacklist", [])  # Список pool_address или token символов
    
    for candidate in candidates:
        is_rejected = False
        
        # 1. Hedge availability (mandatory)
        if not candidate.hedge_instrument or candidate.hedge_instrument == "UNKNOWN":
            candidate.add_rejection_reason("NO_HEDGE_INSTRUMENT")
            reason_counts["NO_HEDGE_INSTRUMENT"] += 1
            is_rejected = True
        
        # 2. Chain allowed for trading
        if candidate.chain not in trading_enabled_chains:
            candidate.add_rejection_reason("CHAIN_NOT_TRADEABLE")
            reason_counts["CHAIN_NOT_TRADEABLE"] += 1
            is_rejected = True
        
        # 3. Pool TVL minimum
        if candidate.tvl_usd < min_pool_tvl_usd:
            candidate.add_rejection_reason("LOW_TVL")
            reason_counts["LOW_TVL"] += 1
            is_rejected = True
        
        # 4. Pool volume minimum
        if candidate.vol24_usd < min_pool_vol24_usd:
            candidate.add_rejection_reason("LOW_VOLUME")
            reason_counts["LOW_VOLUME"] += 1
            is_rejected = True
        
        # 5. Hedge venue liquidity minimum
        if candidate.hedge_vol24_usd < min_hedge_vol24_usd:
            candidate.add_rejection_reason("LOW_HEDGE_VOLUME")
            reason_counts["LOW_HEDGE_VOLUME"] += 1
            is_rejected = True
        
        # 6. Basis sanity (если доступен)
        if candidate.basis_bps is not None:
            if abs(candidate.basis_bps) > max_basis_bps:
                candidate.add_rejection_reason("BASIS_TOO_WIDE")
                reason_counts["BASIS_TOO_WIDE"] += 1
                is_rejected = True
        
        # 7. Blacklist check
        if candidate.pool_address in blacklist:
            candidate.add_rejection_reason("BLACKLISTED")
            reason_counts["BLACKLISTED"] += 1
            is_rejected = True
        elif candidate.token0 in blacklist or candidate.token1 in blacklist:
            candidate.add_rejection_reason("BLACKLISTED")
            reason_counts["BLACKLISTED"] += 1
            is_rejected = True
        
        # Сохраняем флаги prefilters
        candidate.prefilter_flags = {
            "has_hedge": bool(candidate.hedge_instrument and candidate.hedge_instrument != "UNKNOWN"),
            "chain_tradeable": candidate.chain in trading_enabled_chains,
            "tvl_ok": candidate.tvl_usd >= min_pool_tvl_usd,
            "vol_ok": candidate.vol24_usd >= min_pool_vol24_usd,
            "hedge_vol_ok": candidate.hedge_vol24_usd >= min_hedge_vol24_usd,
            "basis_ok": candidate.basis_bps is None or abs(candidate.basis_bps) <= max_basis_bps,
            "not_blacklisted": candidate.pool_address not in blacklist and candidate.token0 not in blacklist and candidate.token1 not in blacklist
        }
        
        if is_rejected:
            rejected.append(candidate)
        else:
            kept.append(candidate)
    
    stats = {
        "total": len(candidates),
        "kept": len(kept),
        "rejected": len(rejected),
        "reason_counts": dict(reason_counts)
    }
    
    logger.info(
        f"[Prefilters] {len(kept)}/{len(candidates)} кандидатов прошли фильтры. "
        f"Отклонено: {dict(reason_counts)}"
    )
    
    return kept, rejected, stats


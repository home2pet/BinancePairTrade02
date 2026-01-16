"""
Coarse Scoring: Дешевое ранжирование кандидатов перед дорогим walk-forward backtest
"""
import logging
import math
from typing import List, Dict, Any

from optimizer.candidate import OptimizerCandidate

logger = logging.getLogger("optimizer_coarse_scoring")


def clamp01(value: float) -> float:
    """Ограничить значение в диапазоне [0, 1]"""
    return max(0.0, min(1.0, value))


def normalize(value: float, min_val: float, max_val: float) -> float:
    """Нормализовать значение в диапазон [0, 1]"""
    if max_val <= min_val:
        return 0.0
    return clamp01((value - min_val) / (max_val - min_val))


def compute_coarse_score(
    candidate: OptimizerCandidate,
    config: Dict[str, Any]
) -> Tuple[float, Dict[str, float]]:
    """
    Вычислить coarse score для кандидата
    
    Args:
        candidate: Кандидат
        config: Конфигурация с весами
    
    Returns:
        (score, coarse_metrics):
        - score: Общий score (float)
        - coarse_metrics: Словарь с метриками
    """
    # Извлекаем веса из конфига
    weights = config.get("COARSE_WEIGHTS", {
        "W_FEE_APR": 0.3,
        "W_TURNOVER": 0.2,
        "W_LIQUIDITY": 0.2,
        "W_HEDGE": 0.2,
        "W_BASIS": 0.05,
        "W_SPREAD": 0.05
    })
    
    # Вычисляем прокси метрики
    # 1. Fee APR proxy
    fee_apr_proxy = 0.0
    if candidate.tvl_usd > 0:
        fee_apr_proxy = (candidate.fees24_usd / candidate.tvl_usd) * 365
    fee_apr_normalized = normalize(fee_apr_proxy, 0.0, 0.5)  # 0-50% APR
    
    # 2. Turnover proxy
    turnover_proxy = 0.0
    if candidate.tvl_usd > 0:
        turnover_proxy = candidate.vol24_usd / candidate.tvl_usd
    turnover_normalized = normalize(turnover_proxy, 0.0, 10.0)  # 0-10x turnover
    
    # 3. Liquidity quality
    liquidity_quality = 0.0
    if candidate.tvl_usd > 0:
        liquidity_quality = clamp01(math.log10(candidate.tvl_usd) / math.log10(1e7))  # log scale до 10M
    
    # 4. Hedge quality
    hedge_quality = 0.0
    if candidate.hedge_vol24_usd > 0:
        hedge_quality = clamp01(math.log10(candidate.hedge_vol24_usd) / math.log10(1e8))  # log scale до 100M
    
    # 5. Basis penalty
    basis_penalty = 0.0
    if candidate.basis_bps is not None:
        max_basis_bps = config.get("MAX_BASIS_BPS", 100)
        basis_penalty = clamp01(abs(candidate.basis_bps) / max_basis_bps)
    
    # 6. Spread penalty (если доступен)
    spread_penalty = 0.0
    if candidate.hedge_spread_bps is not None:
        # Предполагаем что spread > 50 bps плохо
        spread_penalty = clamp01(candidate.hedge_spread_bps / 50.0)
    
    # Вычисляем общий score
    score = (
        weights.get("W_FEE_APR", 0.3) * fee_apr_normalized +
        weights.get("W_TURNOVER", 0.2) * turnover_normalized +
        weights.get("W_LIQUIDITY", 0.2) * liquidity_quality +
        weights.get("W_HEDGE", 0.2) * hedge_quality -
        weights.get("W_BASIS", 0.05) * basis_penalty -
        weights.get("W_SPREAD", 0.05) * spread_penalty
    )
    
    # Сохраняем метрики в кандидате
    coarse_metrics = {
        "fee_apr_proxy": fee_apr_proxy,
        "turnover_proxy": turnover_proxy,
        "liquidity_quality": liquidity_quality,
        "hedge_quality": hedge_quality,
        "basis_bps": candidate.basis_bps or 0.0,
        "basis_penalty": basis_penalty,
        "spread_penalty": spread_penalty,
        "tvl_usd": candidate.tvl_usd,
        "vol24_usd": candidate.vol24_usd,
        "hedge_vol24_usd": candidate.hedge_vol24_usd,
        "score": score
    }
    
    candidate.coarse_metrics = coarse_metrics
    
    return score, coarse_metrics


def rank_candidates(candidates: List[OptimizerCandidate]) -> List[OptimizerCandidate]:
    """
    Ранжировать кандидатов по coarse score (по убыванию)
    
    Args:
        candidates: Список кандидатов с заполненными coarse_metrics
    
    Returns:
        Отсортированный список (лучшие первыми)
    """
    # Сортируем по score (по убыванию)
    sorted_candidates = sorted(
        candidates,
        key=lambda c: c.coarse_metrics.get("score", 0.0),
        reverse=True
    )
    
    return sorted_candidates


def select_top_n(
    candidates: List[OptimizerCandidate],
    top_n: int,
    min_score: Optional[float] = None
) -> List[OptimizerCandidate]:
    """
    Выбрать top-N кандидатов с опциональным минимальным score
    
    Args:
        candidates: Отсортированный список кандидатов
        top_n: Количество кандидатов для выбора
        min_score: Минимальный score (опционально)
    
    Returns:
        Список выбранных кандидатов
    """
    selected = []
    
    for candidate in candidates[:top_n]:
        score = candidate.coarse_metrics.get("score", 0.0)
        if min_score is None or score >= min_score:
            selected.append(candidate)
    
    logger.info(
        f"[CoarseScoring] Выбрано {len(selected)}/{top_n} кандидатов "
        f"(min_score={min_score})"
    )
    
    return selected


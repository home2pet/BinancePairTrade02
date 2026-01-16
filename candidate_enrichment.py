"""
Candidate Enrichment: Обогащение кандидатов hedge метриками перед prefilters
"""
import logging
from typing import List, Dict, Any, Tuple, Optional
from optimizer.candidate import OptimizerCandidate

logger = logging.getLogger("optimizer_enrichment")


def enrich_candidates_with_hedge_metrics(
    candidates: List[OptimizerCandidate],
    hyper_client: Any,  # HyperliquidAPI
    config: Dict[str, Any]
) -> Tuple[List[OptimizerCandidate], List[OptimizerCandidate], Dict[str, Any]]:
    """
    Обогатить кандидатов hedge метриками из Hyperliquid
    
    Args:
        candidates: Список кандидатов для обогащения
        hyper_client: HyperliquidAPI клиент
        config: Конфигурация оптимизатора
    
    Returns:
        (enriched_candidates, rejected_candidates, stats)
    """
    logger.info(f"[HedgeEnrichment] Начало обогащения: {len(candidates)} кандидатов")
    
    enriched_candidates: List[OptimizerCandidate] = []
    rejected_candidates: List[OptimizerCandidate] = []
    reason_counts: Dict[str, int] = {}
    
    require_hedge_metrics = config.get("require_hedge_metrics", True)
    min_hedge_vol24_usd = config.get("MIN_HEDGE_VOL24_USD", 1_000_000)
    allow_unknown_hedge_metrics = config.get("allow_unknown_hedge_metrics", False)
    
    # Получаем mapping токенов к hedge инструментам
    hedge_universe = _get_hedge_universe(hyper_client)
    
    for candidate in candidates:
        reject = False
        reasons = []
        
        # 1. Определяем hedge instrument mapping
        hedge_instrument = _map_token_to_hedge_instrument(
            candidate.token0, candidate.token1, hedge_universe
        )
        
        if not hedge_instrument:
            reasons.append("NO_HEDGE_INSTRUMENT")
            reject = True
        else:
            candidate.hedge_instrument = hedge_instrument
        
        if reject:
            candidate.rejection_reasons.extend(reasons)
            rejected_candidates.append(candidate)
            for reason in reasons:
                reason_counts[reason] = reason_counts.get(reason, 0) + 1
            continue
        
        # 2. Получаем hedge метрики из Hyperliquid
        try:
            hedge_metrics = _fetch_hedge_metrics(hyper_client, hedge_instrument)
            
            if hedge_metrics:
                candidate.hedge_volume_24h_usd = hedge_metrics.get("volume_24h_usd")
                candidate.hedge_spread_bps = hedge_metrics.get("spread_bps")
                candidate.hedge_tradeable = hedge_metrics.get("tradeable", False)
            else:
                candidate.hedge_volume_24h_usd = None
                candidate.hedge_spread_bps = None
                candidate.hedge_tradeable = False
            
        except Exception as e:
            logger.warning(f"[HedgeEnrichment] Ошибка получения метрик для {hedge_instrument}: {e}")
            candidate.hedge_volume_24h_usd = None
            candidate.hedge_spread_bps = None
            candidate.hedge_tradeable = False
        
        # 3. Проверяем tradeability
        if not candidate.hedge_tradeable:
            reasons.append("HEDGE_NOT_TRADEABLE")
            reject = True
        
        # 4. Проверяем доступность метрик
        if require_hedge_metrics and candidate.hedge_volume_24h_usd is None:
            if not allow_unknown_hedge_metrics:
                reasons.append("HEDGE_METRICS_UNAVAILABLE")
                reject = True
        
        # 5. Проверяем минимальный объем
        if candidate.hedge_volume_24h_usd is not None:
            if candidate.hedge_volume_24h_usd < min_hedge_vol24_usd:
                reasons.append(f"LOW_HEDGE_VOLUME (Vol24h={candidate.hedge_volume_24h_usd:.0f} < Min={min_hedge_vol24_usd:.0f})")
                reject = True
        
        if reject:
            candidate.rejection_reasons.extend(reasons)
            rejected_candidates.append(candidate)
            for reason in reasons:
                reason_counts[reason] = reason_counts.get(reason, 0) + 1
        else:
            enriched_candidates.append(candidate)
    
    stats = {
        "total_candidates": len(candidates),
        "enriched_count": len(enriched_candidates),
        "rejected_count": len(rejected_candidates),
        "reason_counts": reason_counts
    }
    
    logger.info(
        f"[HedgeEnrichment] Обогащение завершено: "
        f"input={len(candidates)} "
        f"tradeable={len(enriched_candidates)} "
        f"rejected={len(rejected_candidates)}"
    )
    for reason, count in reason_counts.items():
        logger.info(f"  - {reason}: {count}")
    
    return enriched_candidates, rejected_candidates, stats


def _get_hedge_universe(hyper_client: Any) -> Dict[str, str]:
    """
    Получить mapping токенов к hedge инструментам из Hyperliquid
    
    Returns:
        Словарь {token_symbol: hedge_instrument}
    """
    hedge_universe = {}
    
    try:
        if hyper_client and hasattr(hyper_client, 'info'):
            meta = hyper_client.info.meta()
            if meta and 'universe' in meta:
                for coin in meta.get('universe', []):
                    coin_name = coin.get('name', '').upper()
                    if coin_name:
                        # Простое mapping: токен -> токен-PERP
                        hedge_universe[coin_name] = f"{coin_name}-PERP"
                        # Также добавляем без суффикса для совместимости
                        hedge_universe[coin_name.replace('-PERP', '')] = f"{coin_name}-PERP"
    except Exception as e:
        logger.warning(f"[HedgeEnrichment] Ошибка получения hedge universe: {e}")
    
    return hedge_universe


def _map_token_to_hedge_instrument(
    token0: str,
    token1: str,
    hedge_universe: Dict[str, str]
) -> Optional[str]:
    """
    Маппинг токена к hedge инструменту
    
    Args:
        token0: Символ токена 0
        token1: Символ токена 1
        hedge_universe: Mapping токенов к hedge инструментам
    
    Returns:
        Hedge instrument или None
    """
    # Пробуем token0 (обычно base token)
    if token0.upper() in hedge_universe:
        return hedge_universe[token0.upper()]
    
    # Пробуем token1
    if token1.upper() in hedge_universe:
        return hedge_universe[token1.upper()]
    
    # Пробуем без суффиксов
    token0_base = token0.upper().replace('W', '').replace('WETH', 'ETH').replace('WBTC', 'BTC')
    if token0_base in hedge_universe:
        return hedge_universe[token0_base]
    
    return None


def _fetch_hedge_metrics(hyper_client: Any, hedge_instrument: str) -> Optional[Dict[str, Any]]:
    """
    Получить hedge метрики из Hyperliquid
    
    Args:
        hyper_client: HyperliquidAPI клиент
        hedge_instrument: Символ инструмента (например, "ASTER-PERP")
    
    Returns:
        Словарь с метриками или None
    """
    try:
        if not hyper_client or not hasattr(hyper_client, 'info'):
            return None
        
        # Получаем метаданные инструмента
        meta = hyper_client.info.meta()
        if not meta:
            return None
        
        # Ищем инструмент в universe
        coin_name = hedge_instrument.replace('-PERP', '').upper()
        
        # Получаем 24h volume (если доступно)
        volume_24h_usd = None
        try:
            # Пробуем получить из meta или других источников
            # Hyperliquid API может иметь разные методы для получения volume
            # Здесь упрощенная версия
            if 'universe' in meta:
                for coin in meta['universe']:
                    if coin.get('name', '').upper() == coin_name:
                        # Если есть volume данные в meta
                        volume_24h_usd = coin.get('volume24h', 0) * coin.get('markPrice', 0) if coin.get('markPrice') else None
                        break
        except Exception as e:
            logger.debug(f"[HedgeEnrichment] Не удалось получить volume для {hedge_instrument}: {e}")
        
        # Получаем mark price
        mark_price = None
        try:
            # Пробуем получить из meta
            if 'universe' in meta:
                for coin in meta['universe']:
                    if coin.get('name', '').upper() == coin_name:
                        mark_price = coin.get('markPrice')
                        break
        except Exception as e:
            logger.debug(f"[HedgeEnrichment] Не удалось получить mark price для {hedge_instrument}: {e}")
        
        # Spread proxy (опционально)
        spread_bps = None
        
        return {
            "volume_24h_usd": volume_24h_usd,
            "spread_bps": spread_bps,
            "mark_price": mark_price,
            "tradeable": True  # Предполагаем tradeable если инструмент найден
        }
        
    except Exception as e:
        logger.warning(f"[HedgeEnrichment] Ошибка получения метрик для {hedge_instrument}: {e}")
        return None


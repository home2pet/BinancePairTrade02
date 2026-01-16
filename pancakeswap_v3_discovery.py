"""
PancakeSwap V3 Pool Discovery: Обнаружение LP пулов через The Graph Network Gateway + RPC + Seed
"""
import logging
import time
import requests
import os
from dataclasses import dataclass, asdict
from typing import List, Dict, Any, Optional, Tuple
from datetime import datetime, timezone
from pathlib import Path

from universe.discovery.cache import DiscoveryCache

logger = logging.getLogger("universe_discovery")


class DiscoverySourceUnavailable(Exception):
    """Исключение когда источник discovery недоступен"""
    def __init__(self, message: str, summary: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.summary = summary or {}


@dataclass
class PoolInfo:
    """Информация об обнаруженном пуле"""
    chain: str
    dex: str
    pool_address: str
    token0_address: str
    token1_address: str
    token0_symbol: str
    token1_symbol: str
    token0_decimals: int
    token1_decimals: int
    fee_tier: int
    tvl_usd: float
    volume_24h_usd: Optional[float] = None
    fees_24h_usd: Optional[float] = None
    discovered_at_ts: float = 0.0
    coarse_metrics_partial: bool = True
    source: str = "subgraph"
    needs_enrichment: bool = False
    
    def to_dict(self) -> Dict[str, Any]:
        """Конвертация в dict для кэширования"""
        return asdict(self)


class PancakeV3PoolDiscovery:
    """
    Discovery пулов PancakeSwap V3 с полной orchestration:
    cache_fresh -> subgraph -> cache_stale -> rpc -> seed
    """
    
    def __init__(
        self,
        config: Dict[str, Any],
        cache: Optional[DiscoveryCache] = None
    ):
        """
        Args:
            config: Конфигурация из CONFIG["universe"]
            cache: DiscoveryCache instance
        """
        self.config = config
        self.cache = cache
        
        # Subgraph config
        subgraph_cfg = config.get("pancakeswap_v3_bsc", {})
        self.subgraph_enabled = subgraph_cfg.get("enabled", True)
        self.subgraph_ids = subgraph_cfg.get("subgraph_ids", [])
        self.graph_gateway_base = subgraph_cfg.get("graph_gateway_base", "https://gateway.thegraph.com/api")
        self.graph_api_key_env = subgraph_cfg.get("graph_api_key_env", "GRAPH_API_KEY")
        self.subgraph_timeout_sec = subgraph_cfg.get("subgraph_timeout_sec", 15)
        self.subgraph_retry = subgraph_cfg.get("subgraph_retry", 2)
        self.subgraph_backoff_sec = subgraph_cfg.get("subgraph_backoff_sec", [0.5, 1.0, 2.0])
        
        # Filters
        self.max_pools = config.get("max_pools_per_chain", 200)
        self.min_tvl_usd = config.get("min_pool_tvl_usd", 100_000)
        self.min_volume_24h_usd = config.get("min_pool_volume_24h_usd", 50_000)
        self.require_24h_metrics = config.get("require_24h_metrics", False)
    
    def discover_pools(self, config: Optional[Dict[str, Any]] = None) -> Tuple[List[PoolInfo], Dict[str, Any], str]:
        """
        Единая функция discovery с полной orchestration
        
        Порядок:
        0) cache.get_fresh
        1) subgraph (если доступен)
        2) cache.get_stale
        3) rpc fallback
        4) seed fallback
        
        Returns:
            (pools, meta, source)
        
        Raises:
            DiscoverySourceUnavailable: Если все источники недоступны
        """
        logger.info("[UniverseDiscovery] Начало discovery: PancakeSwap V3 (BSC)")
        
        meta = {
            "subgraph_available": False,
            "subgraph_errors": [],
            "rpc_meta": {},
            "seed_errors": [],
            "cache_state": None
        }
        
        # 0) Fresh cache
        if self.cache:
            fresh_result = self.cache.get_fresh()
            if fresh_result:
                pools, cache_meta = fresh_result
                if pools and len(pools) > 0:
                    # Конвертируем dict обратно в PoolInfo
                    pool_infos = [self._dict_to_poolinfo(p) for p in pools]
                    filtered = self._filter_and_sort_pools(pool_infos)
                    if filtered:
                        logger.info(f"[UniverseDiscovery] ✅ Fresh cache: {len(filtered)} pools")
                        meta["cache_state"] = "FRESH"
                        return filtered, meta, "cache_fresh"
        
        # 1) Subgraph
        if self.subgraph_enabled:
            subgraph_result = self._try_subgraph(meta)
            if subgraph_result:
                pools, subgraph_meta = subgraph_result
                if pools:
                    filtered = self._filter_and_sort_pools(pools)
                    if filtered:
                        # Сохраняем в кэш
                        if self.cache:
                            pools_dict = [p.to_dict() for p in filtered]
                            self.cache.put(pools_dict, "subgraph", subgraph_meta)
                        logger.info(f"[UniverseDiscovery] ✅ Subgraph: {len(filtered)} pools")
                        meta.update(subgraph_meta)
                        return filtered, meta, "subgraph"
        
        # 2) Stale cache
        if self.cache:
            stale_result = self.cache.get_stale()
            if stale_result:
                pools, cache_meta = stale_result
                if pools and len(pools) > 0:
                    pool_infos = [self._dict_to_poolinfo(p) for p in pools]
                    filtered = self._filter_and_sort_pools(pool_infos)
                    if filtered:
                        logger.info(f"[UniverseDiscovery] ⚠️ Stale cache: {len(filtered)} pools (age={cache_meta.get('cache_age_sec', 0):.0f}s)")
                        meta["cache_state"] = "STALE"
                        meta.update(cache_meta)
                        return filtered, meta, "cache_stale"
        
        # 3) RPC fallback
        if self.config.get("rpc_fallback_enabled", True):
            rpc_result = self._try_rpc_fallback(meta)
            if rpc_result:
                pools, rpc_meta = rpc_result
                if pools:
                    filtered = self._filter_and_sort_pools(pools)
                    if filtered:
                        # Сохраняем в кэш
                        if self.cache:
                            pools_dict = [p.to_dict() for p in filtered]
                            self.cache.put(pools_dict, "rpc", rpc_meta)
                        logger.info(f"[UniverseDiscovery] ✅ RPC fallback: {len(filtered)} pools")
                        meta["rpc_meta"] = rpc_meta
                        return filtered, meta, "rpc"
        
        # 4) Seed fallback
        if self.config.get("seed_enabled", True):
            seed_result = self._try_seed_fallback(meta)
            if seed_result:
                pools, seed_meta = seed_result
                if pools:
                    filtered = self._filter_and_sort_pools(pools)
                    if filtered:
                        # Сохраняем в кэш
                        if self.cache:
                            pools_dict = [p.to_dict() for p in filtered]
                            self.cache.put(pools_dict, "seed", seed_meta)
                        logger.info(f"[UniverseDiscovery] ✅ Seed fallback: {len(filtered)} pools")
                        meta.update(seed_meta)
                        return filtered, meta, "seed"
        
        # Все источники failed
        summary = {
            "subgraph_errors": meta["subgraph_errors"],
            "rpc_meta": meta.get("rpc_meta", {}),
            "seed_errors": meta["seed_errors"],
            "cache_state": meta.get("cache_state", "NONE")
        }
        raise DiscoverySourceUnavailable(
            "Все источники discovery недоступны",
            summary=summary
        )
    
    def _try_subgraph(self, meta: Dict[str, Any]) -> Optional[Tuple[List[PoolInfo], Dict[str, Any]]]:
        """Попытка discovery через The Graph Network Gateway"""
        api_key = os.getenv(self.graph_api_key_env)
        if not api_key:
            meta["subgraph_available"] = False
            meta["subgraph_errors"].append("missing_api_key")
            logger.warning(f"[UniverseDiscovery] Subgraph недоступен: отсутствует {self.graph_api_key_env}")
            return None
        
        meta["subgraph_available"] = True
        
        for subgraph_id in self.subgraph_ids:
            url = self._build_gateway_url(api_key, subgraph_id)
            logger.info(f"[UniverseDiscovery] Попытка subgraph: {subgraph_id}")
            
            for attempt in range(self.subgraph_retry):
                try:
                    pools_data = self._query_subgraph(url, timeout=self.subgraph_timeout_sec)
                    if pools_data:
                        pool_infos = self._parse_pools_data(pools_data, source="subgraph")
                        subgraph_meta = {
                            "subgraph_id": subgraph_id,
                            "endpoint_used": url,
                            "pools_fetched": len(pools_data)
                        }
                        return pool_infos, subgraph_meta
                except Exception as e:
                    error_msg = str(e)
                    meta["subgraph_errors"].append(f"{subgraph_id}: {error_msg}")
                    if attempt < self.subgraph_retry - 1:
                        backoff = self.subgraph_backoff_sec[min(attempt, len(self.subgraph_backoff_sec) - 1)]
                        time.sleep(backoff)
                    else:
                        logger.warning(f"[UniverseDiscovery] Subgraph {subgraph_id} failed: {e}")
        
        return None
    
    def _build_gateway_url(self, api_key: str, subgraph_id: str) -> str:
        """Построить URL для The Graph Network Gateway"""
        return f"{self.graph_gateway_base}/{api_key}/subgraphs/id/{subgraph_id}"
    
    def _query_subgraph(self, url: str, timeout: int) -> List[Dict[str, Any]]:
        """Запрос к subgraph через GraphQL"""
        query = """
        {
            pools(
                first: 1000,
                orderBy: totalValueLockedUSD,
                orderDirection: desc,
                where: {
                    totalValueLockedUSD_gt: "0"
                }
            ) {
                id
                token0 {
                    id
                    symbol
                    decimals
                }
                token1 {
                    id
                    symbol
                    decimals
                }
                feeTier
                totalValueLockedUSD
                volumeUSD
                feesUSD
            }
        }
        """
        
        response = requests.post(
            url,
            json={"query": query},
            timeout=timeout
        )
        response.raise_for_status()
        
        data = response.json()
        
        if "errors" in data:
            error_msgs = [e.get("message", str(e)) for e in data["errors"]]
            raise Exception(f"Subgraph errors: {error_msgs}")
        
        if "data" not in data or "pools" not in data["data"]:
            raise Exception("Неожиданная структура ответа subgraph")
        
        return data["data"]["pools"]
    
    def _try_rpc_fallback(self, meta: Dict[str, Any]) -> Optional[Tuple[List[PoolInfo], Dict[str, Any]]]:
        """Попытка discovery через RPC fallback"""
        try:
            from universe.discovery.pancakeswap_v3_rpc_fallback import PancakeV3RpcFallbackDiscovery
            
            rpc_urls = self.config.get("bsc_rpc_urls", [])
            factory_address = self.config.get("pancakeswap_v3_factory_address")
            
            if not rpc_urls or not factory_address:
                return None
            
            rpc_config = {
                "rpc_urls": rpc_urls,
                "factory_address": factory_address,
                "lookback_blocks": self.config.get("rpc_event_lookback_blocks", 2000),
                "initial_block_chunk": self.config.get("rpc_initial_block_chunk", 500),
                "min_block_chunk": self.config.get("rpc_min_block_chunk", 50),
                "timeout_sec": self.config.get("rpc_timeout_sec", 15),
                "request_delay_sec": self.config.get("rpc_request_delay_sec", 0.25),
                "backoff_sec": self.config.get("rpc_rate_limit_backoff_sec", [0.5, 1.0, 2.0, 4.0]),
                "max_consecutive_rate_limits": self.config.get("rpc_max_consecutive_rate_limits", 6),
                "max_total_ranges": self.config.get("rpc_max_total_ranges", 250),
                "max_retries_per_range": self.config.get("rpc_max_retries_per_range", 2),
                "max_pools": self.max_pools
            }
            
            rpc_discovery = PancakeV3RpcFallbackDiscovery(**rpc_config)
            pools, rpc_meta = rpc_discovery.discover_pools()
            
            return pools, rpc_meta
            
        except ImportError:
            logger.warning("[UniverseDiscovery] RPC fallback недоступен (web3 не установлен)")
            return None
        except Exception as e:
            logger.error(f"[UniverseDiscovery] Ошибка RPC fallback: {e}", exc_info=True)
            meta["rpc_meta"] = {"error": str(e)}
            return None
    
    def _try_seed_fallback(self, meta: Dict[str, Any]) -> Optional[Tuple[List[PoolInfo], Dict[str, Any]]]:
        """Попытка discovery через seed файлы"""
        try:
            from universe.discovery.seed_loader import load_seed_pools
            
            seed_paths = self.config.get("seed_paths", [])
            if not seed_paths:
                return None
            
            paths = [Path(p) for p in seed_paths]
            pools, seed_meta = load_seed_pools(paths)
            
            if pools:
                return pools, seed_meta
            else:
                meta["seed_errors"] = seed_meta.get("seed_errors", [])
                return None
                
        except ImportError:
            logger.warning("[UniverseDiscovery] Seed loader недоступен")
            return None
        except Exception as e:
            logger.error(f"[UniverseDiscovery] Ошибка seed fallback: {e}", exc_info=True)
            meta["seed_errors"].append(str(e))
            return None
    
    def _parse_pools_data(self, pools_data: List[Dict[str, Any]], source: str) -> List[PoolInfo]:
        """Парсинг списка пулов"""
        pool_infos = []
        for pool_data in pools_data:
            try:
                pool_info = self._parse_pool_data(pool_data, source=source)
                if pool_info:
                    pool_infos.append(pool_info)
            except Exception as e:
                logger.debug(f"[UniverseDiscovery] Ошибка парсинга пула: {e}")
                continue
        return pool_infos
    
    def _parse_pool_data(self, pool_data: Dict[str, Any], source: str = "subgraph") -> Optional[PoolInfo]:
        """Парсинг данных пула"""
        try:
            pool_address = pool_data.get("id", "").lower()
            if not pool_address or not pool_address.startswith("0x"):
                return None
            
            token0 = pool_data.get("token0", {})
            token1 = pool_data.get("token1", {})
            
            token0_address = token0.get("id", "").lower()
            token1_address = token1.get("id", "").lower()
            token0_symbol = token0.get("symbol", "").upper()
            token1_symbol = token1.get("symbol", "").upper()
            token0_decimals = int(token0.get("decimals", 18))
            token1_decimals = int(token1.get("decimals", 18))
            
            fee_tier = int(pool_data.get("feeTier", 0))
            tvl_usd = float(pool_data.get("totalValueLockedUSD", "0") or "0")
            
            # 24h метрики (опционально)
            volume_24h_usd = None
            fees_24h_usd = None
            volume_usd = pool_data.get("volumeUSD")
            fees_usd = pool_data.get("feesUSD")
            
            # Если есть cumulative метрики, но нет точных 24h - помечаем как partial
            coarse_metrics_partial = True
            if volume_usd is not None:
                # Это cumulative, не 24h, поэтому None
                volume_24h_usd = None
            if fees_usd is not None:
                fees_24h_usd = None
            
            if self.require_24h_metrics and volume_24h_usd is None:
                return None
            
            return PoolInfo(
                chain="BSC",
                dex="PancakeSwapV3",
                pool_address=pool_address,
                token0_address=token0_address,
                token1_address=token1_address,
                token0_symbol=token0_symbol,
                token1_symbol=token1_symbol,
                token0_decimals=token0_decimals,
                token1_decimals=token1_decimals,
                fee_tier=fee_tier,
                tvl_usd=tvl_usd,
                volume_24h_usd=volume_24h_usd,
                fees_24h_usd=fees_24h_usd,
                discovered_at_ts=time.time(),
                coarse_metrics_partial=coarse_metrics_partial,
                source=source,
                needs_enrichment=(tvl_usd == 0.0 or volume_24h_usd is None)
            )
            
        except (ValueError, KeyError, TypeError) as e:
            logger.debug(f"[UniverseDiscovery] Ошибка парсинга pool_data: {e}")
            return None
    
    def _filter_and_sort_pools(self, pool_infos: List[PoolInfo]) -> List[PoolInfo]:
        """Фильтрация и сортировка пулов"""
        filtered = []
        for p in pool_infos:
            if p.tvl_usd < self.min_tvl_usd:
                continue
            if p.volume_24h_usd is not None and p.volume_24h_usd < self.min_volume_24h_usd:
                continue
            filtered.append(p)
        
        filtered.sort(key=lambda p: p.tvl_usd, reverse=True)
        return filtered[:self.max_pools]
    
    def _dict_to_poolinfo(self, pool_dict: Dict[str, Any]) -> PoolInfo:
        """Конвертация dict обратно в PoolInfo"""
        return PoolInfo(**pool_dict)

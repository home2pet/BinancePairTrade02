"""
PancakeSwap V3 RPC Fallback Discovery: Обнаружение пулов через Factory PoolCreated events
с поддержкой rotation, adaptive splitting и backoff
"""
import logging
import time
from dataclasses import dataclass
from typing import List, Dict, Any, Optional, Set, Tuple
from web3 import Web3
from web3.exceptions import BlockNotFound, BadFunctionCallOutput

from universe.discovery.pancakeswap_v3_discovery import PoolInfo

logger = logging.getLogger("universe_discovery_rpc")


# PancakeSwap V3 Factory ABI (минимальный для PoolCreated event)
FACTORY_ABI = [
    {
        "anonymous": False,
        "inputs": [
            {"indexed": True, "name": "token0", "type": "address"},
            {"indexed": True, "name": "token1", "type": "address"},
            {"indexed": False, "name": "fee", "type": "uint24"},
            {"indexed": False, "name": "tickSpacing", "type": "int24"},
            {"indexed": False, "name": "pool", "type": "address"}
        ],
        "name": "PoolCreated",
        "type": "event"
    }
]

# ERC20 ABI (минимальный для symbol и decimals)
ERC20_ABI = [
    {
        "constant": True,
        "inputs": [],
        "name": "symbol",
        "outputs": [{"name": "", "type": "string"}],
        "type": "function"
    },
    {
        "constant": True,
        "inputs": [],
        "name": "decimals",
        "outputs": [{"name": "", "type": "uint8"}],
        "type": "function"
    }
]


def _is_rate_limit_error(error: Any) -> bool:
    """Проверка является ли ошибка rate limit"""
    error_str = str(error).lower()
    error_dict = error if isinstance(error, dict) else {}
    
    # JSON-RPC error code
    if error_dict.get("code") == -32005:
        return True
    
    # HTTP 429
    if "429" in error_str or "too many requests" in error_str:
        return True
    
    # Message patterns
    if any(phrase in error_str for phrase in ["limit exceeded", "rate limit", "too many"]):
        return True
    
    return False


class PancakeV3RpcFallbackDiscovery:
    """
    RPC fallback discovery с rotation, adaptive splitting и backoff
    """
    
    def __init__(
        self,
        rpc_urls: List[str],
        factory_address: str,
        lookback_blocks: int = 2000,
        initial_block_chunk: int = 500,
        min_block_chunk: int = 50,
        timeout_sec: int = 15,
        max_pools: int = 200,
        request_delay_sec: float = 0.25,
        backoff_sec: List[float] = None,
        max_consecutive_rate_limits: int = 6,
        max_total_ranges: int = 250,
        max_retries_per_range: int = 2
    ):
        """
        Args:
            rpc_urls: Список BSC RPC endpoints для rotation
            factory_address: PancakeSwap V3 Factory contract address
            lookback_blocks: Количество блоков для поиска назад
            initial_block_chunk: Начальный размер чанка
            min_block_chunk: Минимальный размер чанка (не делить дальше)
            timeout_sec: Таймаут RPC запросов
            max_pools: Максимальное количество пулов для возврата
            request_delay_sec: Задержка между запросами
            backoff_sec: Список задержек при rate limit
            max_consecutive_rate_limits: Максимум последовательных rate limits перед rotation
            max_total_ranges: Максимум диапазонов блоков для обработки
            max_retries_per_range: Максимум попыток для одного диапазона
        """
        self.rpc_urls = rpc_urls
        self.factory_address = Web3.to_checksum_address(factory_address)
        self.lookback_blocks = lookback_blocks
        self.initial_block_chunk = initial_block_chunk
        self.min_block_chunk = min_block_chunk
        self.timeout_sec = timeout_sec
        self.max_pools = max_pools
        self.request_delay_sec = request_delay_sec
        self.backoff_sec = backoff_sec or [0.5, 1.0, 2.0, 4.0]
        self.max_consecutive_rate_limits = max_consecutive_rate_limits
        self.max_total_ranges = max_total_ranges
        self.max_retries_per_range = max_retries_per_range
        
        # Текущий RPC endpoint
        self.current_rpc_idx = 0
        self.w3 = None
        self.factory_contract = None
        self._init_web3()
    
    def _init_web3(self):
        """Инициализация Web3 с текущим RPC endpoint"""
        if self.current_rpc_idx >= len(self.rpc_urls):
            self.current_rpc_idx = 0
        
        rpc_url = self.rpc_urls[self.current_rpc_idx]
        self.w3 = Web3(Web3.HTTPProvider(rpc_url, request_kwargs={'timeout': self.timeout_sec}))
        
        if not self.w3.is_connected():
            raise ValueError(f"Не удалось подключиться к RPC: {rpc_url}")
        
        self.factory_contract = self.w3.eth.contract(
            address=self.factory_address,
            abi=FACTORY_ABI
        )
        
        logger.info(f"[UniverseDiscovery][RPC] Используется endpoint {self.current_rpc_idx + 1}/{len(self.rpc_urls)}: {rpc_url}")
    
    def _rotate_rpc(self):
        """Переключение на следующий RPC endpoint"""
        self.current_rpc_idx = (self.current_rpc_idx + 1) % len(self.rpc_urls)
        self._init_web3()
        logger.info(f"[UniverseDiscovery][RPC] Переключение на endpoint {self.current_rpc_idx + 1}/{len(self.rpc_urls)}")
    
    def discover_pools(self) -> Tuple[List[PoolInfo], Dict[str, Any]]:
        """
        Обнаружить пулы через PoolCreated events с adaptive splitting
        
        Returns:
            (pools, meta) где meta содержит статистику
        """
        logger.info(f"[UniverseDiscovery][RPC] Начало RPC fallback discovery")
        logger.info(f"[UniverseDiscovery][RPC] lookback_blocks={self.lookback_blocks}, factory={self.factory_address}")
        
        meta = {
            "used_urls": [],
            "rate_limit_count": 0,
            "ranges_attempted": 0,
            "ranges_successful": 0,
            "last_error": None,
            "degraded": False
        }
        
        try:
            # Получаем текущий блок
            to_block = self.w3.eth.block_number
            from_block = max(0, to_block - self.lookback_blocks)
            
            logger.info(f"[UniverseDiscovery][RPC] Диапазон блоков: {from_block} -> {to_block}")
            
            # Adaptive splitting: очередь диапазонов для обработки
            ranges_to_process = [(from_block, to_block, self.initial_block_chunk)]
            all_events = []
            consecutive_rate_limits = 0
            
            while ranges_to_process and len(ranges_to_process) < self.max_total_ranges:
                if len(all_events) >= 10000:  # Защита от переполнения
                    logger.warning("[UniverseDiscovery][RPC] Слишком много events, останавливаем обработку")
                    break
                
                from_b, to_b, chunk_size = ranges_to_process.pop(0)
                meta["ranges_attempted"] += 1
                
                # Задержка между запросами
                if meta["ranges_attempted"] > 1:
                    time.sleep(self.request_delay_sec)
                
                # Попытка получить events для диапазона
                success, events, error = self._get_events_with_retry(from_b, to_b, chunk_size)
                
                if success and events is not None:
                    all_events.extend(events)
                    meta["ranges_successful"] += 1
                    consecutive_rate_limits = 0
                    logger.debug(f"[UniverseDiscovery][RPC] Диапазон {from_b}-{to_b}: {len(events)} events")
                else:
                    # Rate limit или другая ошибка
                    if error and _is_rate_limit_error(error):
                        meta["rate_limit_count"] += 1
                        consecutive_rate_limits += 1
                        
                        # Rotation если слишком много последовательных rate limits
                        if consecutive_rate_limits >= self.max_consecutive_rate_limits:
                            logger.warning(f"[UniverseDiscovery][RPC] {consecutive_rate_limits} последовательных rate limits, rotation")
                            self._rotate_rpc()
                            consecutive_rate_limits = 0
                        
                        # Adaptive split: если диапазон большой, делим пополам
                        range_size = to_b - from_b + 1
                        if range_size > self.min_block_chunk * 2:
                            mid = (from_b + to_b) // 2
                            new_chunk = max(self.min_block_chunk, chunk_size // 2)
                            ranges_to_process.append((from_b, mid, new_chunk))
                            ranges_to_process.append((mid + 1, to_b, new_chunk))
                            logger.debug(f"[UniverseDiscovery][RPC] Разделение диапазона {from_b}-{to_b} на {from_b}-{mid} и {mid+1}-{to_b}")
                        else:
                            logger.warning(f"[UniverseDiscovery][RPC] Диапазон {from_b}-{to_b} слишком мал для разделения, пропускаем")
                    else:
                        # Другая ошибка - пропускаем диапазон
                        logger.warning(f"[UniverseDiscovery][RPC] Ошибка для диапазона {from_b}-{to_b}: {error}")
                        meta["last_error"] = str(error)
            
            logger.info(f"[UniverseDiscovery][RPC] Получено {len(all_events)} PoolCreated events")
            
            # Парсим events и обогащаем метаданными токенов
            pool_infos = []
            skipped_metadata = 0
            
            # Сортируем по блоку (новые первыми) и дедуплицируем
            seen_pools: Set[str] = set()
            events_sorted = sorted(all_events, key=lambda e: e.blockNumber, reverse=True)
            
            for event in events_sorted:
                try:
                    pool_address = Web3.to_checksum_address(event.args.pool)
                    
                    if pool_address.lower() in seen_pools:
                        continue
                    seen_pools.add(pool_address.lower())
                    
                    token0_address = Web3.to_checksum_address(event.args.token0)
                    token1_address = Web3.to_checksum_address(event.args.token1)
                    fee_tier = event.args.fee
                    
                    token0_symbol, token0_decimals = self._get_token_metadata(token0_address)
                    token1_symbol, token1_decimals = self._get_token_metadata(token1_address)
                    
                    if not token0_symbol or not token1_symbol:
                        skipped_metadata += 1
                        continue
                    
                    pool_info = PoolInfo(
                        chain="BSC",
                        dex="PancakeSwapV3",
                        pool_address=pool_address.lower(),
                        token0_address=token0_address.lower(),
                        token1_address=token1_address.lower(),
                        token0_symbol=token0_symbol.upper(),
                        token1_symbol=token1_symbol.upper(),
                        token0_decimals=token0_decimals,
                        token1_decimals=token1_decimals,
                        fee_tier=fee_tier,
                        tvl_usd=0.0,
                        volume_24h_usd=None,
                        fees_24h_usd=None,
                        discovered_at_ts=time.time(),
                        coarse_metrics_partial=True,
                        source="rpc_fallback",
                        needs_enrichment=True
                    )
                    
                    pool_infos.append(pool_info)
                    
                    if len(pool_infos) >= self.max_pools:
                        break
                
                except Exception as e:
                    logger.debug(f"[UniverseDiscovery][RPC] Ошибка обработки event: {e}")
                    continue
            
            meta["used_urls"] = [self.rpc_urls[self.current_rpc_idx]]
            meta["degraded"] = (meta["rate_limit_count"] > 0 or meta["ranges_successful"] < meta["ranges_attempted"] * 0.5)
            
            logger.info(
                f"[UniverseDiscovery][RPC] fetched_logs={len(all_events)} "
                f"pools={len(pool_infos)} "
                f"skipped_metadata={skipped_metadata} "
                f"rate_limits={meta['rate_limit_count']}"
            )
            
            return pool_infos, meta
            
        except Exception as e:
            logger.error(f"[UniverseDiscovery][RPC] Ошибка RPC fallback discovery: {e}", exc_info=True)
            meta["last_error"] = str(e)
            meta["degraded"] = True
            return [], meta
    
    def _get_events_with_retry(self, from_block: int, to_block: int, chunk_size: int) -> Tuple[bool, Optional[List], Optional[Any]]:
        """
        Получить events с retry и backoff
        
        Returns:
            (success, events, error)
        """
        for attempt in range(self.max_retries_per_range):
            try:
                events = self.factory_contract.events.PoolCreated.get_logs(
                    fromBlock=from_block,
                    toBlock=to_block
                )
                return True, events, None
                
            except Exception as e:
                if _is_rate_limit_error(e):
                    # Backoff
                    backoff = self.backoff_sec[min(attempt, len(self.backoff_sec) - 1)]
                    logger.debug(f"[UniverseDiscovery][RPC] Rate limit, backoff {backoff}s (попытка {attempt + 1}/{self.max_retries_per_range})")
                    time.sleep(backoff)
                else:
                    # Другая ошибка - не retry
                    return False, None, e
        
        # Все попытки failed
        return False, None, e
    
    def _get_token_metadata(self, token_address: str) -> Tuple[Optional[str], int]:
        """Получить symbol и decimals токена"""
        try:
            token_contract = self.w3.eth.contract(
                address=Web3.to_checksum_address(token_address),
                abi=ERC20_ABI
            )
            
            symbol = token_contract.functions.symbol().call()
            decimals = token_contract.functions.decimals().call()
            
            return symbol, decimals
            
        except (BadFunctionCallOutput, ValueError, Exception) as e:
            logger.debug(f"[UniverseDiscovery][RPC] Не удалось получить метаданные для {token_address}: {e}")
            return None, 18

"""
BNB/USD Price Oracle - получение реальной цены BNB в USD
Использует существующий oracle если доступен, иначе fallback к кэшированному значению из ledger
"""
import logging
import time
from typing import Optional, Callable
from web3 import Web3

logger = logging.getLogger("bnb_price_oracle")

# Chainlink BNB/USD price feed на BSC
CHAINLINK_BNB_USD_FEED = "0x0567F2323251f0Aab15c8dFb1967E4e8A7D42aeE"  # BSC mainnet
CHAINLINK_ABI = [
    {
        "inputs": [],
        "name": "latestRoundData",
        "outputs": [
            {"internalType": "uint80", "name": "roundId", "type": "uint80"},
            {"internalType": "int256", "name": "answer", "type": "int256"},
            {"internalType": "uint256", "name": "startedAt", "type": "uint256"},
            {"internalType": "uint256", "name": "updatedAt", "type": "uint256"},
            {"internalType": "uint80", "name": "answeredInRound", "type": "uint80"}
        ],
        "stateMutability": "view",
        "type": "function"
    },
    {
        "inputs": [],
        "name": "decimals",
        "outputs": [{"internalType": "uint8", "name": "", "type": "uint8"}],
        "stateMutability": "view",
        "type": "function"
    }
]


class BNBPriceOracle:
    """
    Oracle для получения цены BNB в USD
    
    Приоритет источников:
    1. Chainlink BNB/USD feed (on-chain)
    2. Кэшированное значение из ledger (если доступен)
    3. Консервативный fallback из конфига
    """
    
    def __init__(
        self,
        web3: Optional[Web3] = None,
        ledger_callback: Optional[Callable[[], Optional[Dict]]] = None,
        fallback_price_usd: float = 600.0,
        cache_ttl_sec: float = 300.0  # 5 минут кэш
    ):
        """
        Args:
            web3: Web3 instance для on-chain вызовов
            ledger_callback: Функция для чтения последней цены из ledger (опционально)
            fallback_price_usd: Fallback цена если все источники недоступны
            cache_ttl_sec: TTL кэша в секундах
        """
        self.web3 = web3
        self.ledger_callback = ledger_callback
        self.fallback_price_usd = fallback_price_usd
        self.cache_ttl_sec = cache_ttl_sec
        
        # Кэш
        self._cached_price: Optional[float] = None
        self._cache_timestamp: float = 0.0
    
    def get_bnb_usd_price(self) -> float:
        """
        Получить цену BNB в USD
        
        Returns:
            Цена BNB в USD
            
        Raises:
            None - всегда возвращает значение (использует fallback при ошибках)
        """
        # Проверяем кэш
        current_time = time.time()
        if self._cached_price is not None and (current_time - self._cache_timestamp) < self.cache_ttl_sec:
            return self._cached_price
        
        # Попытка 1: Chainlink on-chain feed
        if self.web3:
            try:
                price = self._fetch_from_chainlink()
                if price and price > 0:
                    self._update_cache(price)
                    logger.debug(f"[BNBPriceOracle] Получена цена из Chainlink: ${price:.2f}")
                    return price
            except Exception as e:
                logger.debug(f"[BNBPriceOracle] Chainlink недоступен: {e}")
        
        # Попытка 2: Ledger (последняя записанная цена)
        if self.ledger_callback:
            try:
                price = self._fetch_from_ledger()
                if price and price > 0:
                    self._update_cache(price)
                    logger.debug(f"[BNBPriceOracle] Получена цена из ledger: ${price:.2f}")
                    return price
            except Exception as e:
                logger.debug(f"[BNBPriceOracle] Ledger недоступен: {e}")
        
        # Fallback: консервативная цена с предупреждением
        logger.warning(
            f"[BNBPriceOracle] ⚠️ Все источники недоступны, используем fallback: ${self.fallback_price_usd:.2f}"
        )
        return self.fallback_price_usd
    
    def _fetch_from_chainlink(self) -> Optional[float]:
        """Получить цену из Chainlink BNB/USD feed"""
        if not self.web3:
            return None
        
        try:
            feed_contract = self.web3.eth.contract(
                address=Web3.to_checksum_address(CHAINLINK_BNB_USD_FEED),
                abi=CHAINLINK_ABI
            )
            
            # Получаем decimals
            decimals = feed_contract.functions.decimals().call()
            
            # Получаем latestRoundData
            round_data = feed_contract.functions.latestRoundData().call()
            answer = round_data[1]  # answer - цена в USD с учетом decimals
            
            # Конвертируем в float
            price = float(answer) / (10 ** decimals)
            
            # Валидация: цена должна быть разумной (100-2000 USD)
            if 100.0 <= price <= 2000.0:
                return price
            else:
                logger.warning(f"[BNBPriceOracle] Chainlink вернул неразумную цену: ${price:.2f}")
                return None
                
        except Exception as e:
            logger.debug(f"[BNBPriceOracle] Ошибка получения цены из Chainlink: {e}")
            return None
    
    def _fetch_from_ledger(self) -> Optional[float]:
        """Получить последнюю цену BNB из ledger"""
        if not self.ledger_callback:
            return None
        
        try:
            # Ledger callback должен вернуть последнюю записанную цену BNB
            # Формат: {"bnb_usd_price": float, "timestamp": float}
            result = self.ledger_callback()
            if result and isinstance(result, dict):
                price = result.get("bnb_usd_price")
                timestamp = result.get("timestamp", 0.0)
                
                # Проверяем свежесть данных (максимум 24 часа)
                if price and price > 0:
                    age_hours = (time.time() - timestamp) / 3600.0
                    if age_hours < 24.0:
                        return price
                    else:
                        logger.debug(f"[BNBPriceOracle] Ledger цена устарела: {age_hours:.1f} часов")
            
            return None
        except Exception as e:
            logger.debug(f"[BNBPriceOracle] Ошибка получения цены из ledger: {e}")
            return None
    
    def _update_cache(self, price: float):
        """Обновить кэш"""
        self._cached_price = price
        self._cache_timestamp = time.time()
    
    def get_cached_price(self) -> Optional[float]:
        """Получить кэшированную цену (без обновления)"""
        return self._cached_price if self._cached_price else None


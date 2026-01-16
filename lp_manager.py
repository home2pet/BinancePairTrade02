"""
PancakeSwap V3 LP Manager для управления позициями ликвидности
"""
import logging
import math
import time
from decimal import Decimal, getcontext
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass
from web3 import Web3
from eth_account import Account

# НОВОЕ: Circuit Breaker для защиты от RPC failures
from circuit_breaker import CircuitBreaker

logger = logging.getLogger("lp_manager")

# Rate limiting настройки
RPC_MIN_INTERVAL = 0.3  # Минимальный интервал между RPC вызовами (300мс)
CACHE_TTL_POSITIONS = 5.0  # Кэш позиций на 5 секунд
CACHE_TTL_BALANCES = 3.0  # Кэш балансов на 3 секунды
CACHE_TTL_EXPOSURE = 5.0  # Кэш exposure на 5 секунд

Q96 = 2 ** 96


@dataclass
class LPPosition:
    """Представление LP позиции"""
    token_id: int
    tick_lower: int
    tick_upper: int
    liquidity: int
    token0_amount: float
    token1_amount: float


@dataclass
class TokenBalances:
    """Балансы токенов"""
    token0: float
    token1: float


def tick_to_price(tick: int, token0_decimals: int = 18, token1_decimals: int = 18) -> float:
    """Конвертация тика в цену"""
    return (1.0001 ** tick) * (10 ** (token1_decimals - token0_decimals))


def price_to_tick(price: float, token0_decimals: int = 18, token1_decimals: int = 18) -> int:
    """Конвертация цены в тик"""
    if price <= 0:
        return 0
    adjusted_price = price / (10 ** (token1_decimals - token0_decimals))
    tick = math.log(adjusted_price, 1.0001)
    return int(tick)


class PancakeV3LPManager:
    """Менеджер для работы с PancakeSwap V3 LP позициями (универсальный для любого пула)"""
    
    def __init__(self, web3: Web3, private_key: str, config: Dict[str, Any]):
        self.web3 = web3
        self.config = config
        self.account = Account.from_key(private_key)
        self.account_address = self.account.address
        
        # НОВОЕ: Универсальная конфигурация токенов (token0 и token1 вместо aster_token/usdt_token)
        # Для обратной совместимости поддерживаем оба варианта
        if "aster_token" in config and "usdt_token" in config:
            # Старый формат (для обратной совместимости)
            self.token0_config = config["aster_token"]
            self.token1_config = config["usdt_token"]
            self.is_token0_base = config.get("aster_is_token0", True)
        else:
            # Новый универсальный формат
            self.token0_config = config.get("token0") or config.get("aster_token")
            self.token1_config = config.get("token1") or config.get("usdt_token")
            self.is_token0_base = config.get("token0_is_base", config.get("aster_is_token0", True))
        
        # Валидация: проверяем, что конфигурация токенов загружена
        if not self.token0_config or not self.token1_config:
            raise ValueError(
                "Необходимо указать конфигурацию токенов в config. "
                "Используйте либо token0/token1, либо aster_token/usdt_token"
            )
        
        # Для обратной совместимости
        self.aster_token = self.token0_config
        self.usdt_token = self.token1_config
        self.is_aster_token0 = self.is_token0_base
        
        # DEX конфигурация (универсальная для любого DEX V3)
        dex_name = config.get("dex_name", "pancakeswap").lower()
        if dex_name == "pancakeswap":
            self.dex_config = config.get("pancakeswap_v3", {})
        else:
            # Универсальная конфигурация для других DEX
            self.dex_config = config.get("dex_v3", {})
        
        # Decimals
        self.token0_decimals = config.get("token0_decimals", self.token0_config.get("decimals", 18))
        self.token1_decimals = config.get("token1_decimals", self.token1_config.get("decimals", 18))
        
        # Адреса контрактов
        self.pool_address = Web3.to_checksum_address(self.dex_config["pool_address"])
        self.position_manager = Web3.to_checksum_address(self.dex_config["position_manager"])
        self.factory_address = Web3.to_checksum_address(self.dex_config["factory_address"])
        self.router_address = Web3.to_checksum_address(self.dex_config.get("router_address", "0x13f4EA83D0bd40E75C8222255bc855a974568Dd4"))
        
        # ABI для контрактов
        self._setup_abis()
        
        # Rate limiting и кэширование
        self._last_rpc_call = 0.0
        self._positions_cache = None
        self._positions_cache_time = 0.0
        self._balances_cache = None
        self._balances_cache_time = 0.0
        self._exposure_cache = 0.0
        self._exposure_cache_time = 0.0
        self._exposure_valid = False  # Флаг валидности кэша exposure
        
        # НОВОЕ: BNB price oracle для конвертации газа в USD
        self._bnb_price_oracle = None
        if hasattr(config, 'bnb_price_oracle') or 'bnb_price_oracle' in config:
            self._bnb_price_oracle = config.get('bnb_price_oracle')
        elif hasattr(self, '_financial_ledger_callback'):
            # Создаем oracle с callback для ledger
            from bnb_price_oracle import BNBPriceOracle
            ledger_callback = lambda: self._get_last_bnb_price_from_ledger()
            self._bnb_price_oracle = BNBPriceOracle(
                web3=self.web3,
                ledger_callback=ledger_callback if hasattr(self, '_financial_ledger_callback') else None
            )
        else:
            # Fallback: создаем без callback
            from bnb_price_oracle import BNBPriceOracle
            self._bnb_price_oracle = BNBPriceOracle(web3=self.web3)
        
        # НОВОЕ: PancakeSwap V3 Quoter для разложения swap costs
        self._pancake_quoter = None
        if config.get("use_quoter", True):
            try:
                from pancake_quoter import PancakeQuoter
                self._pancake_quoter = PancakeQuoter(web3=self.web3)
            except Exception as e:
                logger.warning(f"[LPManager] Не удалось инициализировать PancakeQuoter: {e}")
    
    def _get_last_bnb_price_from_ledger(self) -> Optional[Dict]:
        """Получить последнюю цену BNB из ledger (для oracle callback)"""
        if not hasattr(self, '_financial_ledger_callback'):
            return None
        # TODO: Реализовать чтение последней цены BNB из ledger
        # Пока возвращаем None
        return None
    
    def _rate_limited_rpc_call(self, contract_function, *args):
        """
        НОВОЕ: RPC call с Circuit Breaker и rate limiting protection
        
        Args:
            contract_function: Web3 contract function
            *args: Аргументы для функции
        
        Returns:
            Результат вызова функции
        """
        def _call_internal():
            """Внутренняя логика RPC call"""
            # Rate limiting
            current_time = time.time()
            time_since_last = current_time - self._last_rpc_call
            if time_since_last < RPC_MIN_INTERVAL:
                sleep_time = RPC_MIN_INTERVAL - time_since_last
                time.sleep(sleep_time)
            
            self._last_rpc_call = time.time()
            
            # Выполняем RPC call
            return contract_function(*args).call()
        
        try:
            # НОВОЕ: Используем Circuit Breaker для защиты от RPC failures
            import asyncio
            if hasattr(self.rpc_circuit_breaker, 'call'):
                try:
                    return asyncio.run(self.rpc_circuit_breaker.call(_call_internal))
                except Exception as cb_error:
                    logger.error(f"[LPManager] Circuit breaker blocked RPC call: {cb_error}")
                    raise
            else:
                # Sync version (fallback)
                return _call_internal()
        except Exception as e:
            logger.error(f"[LPManager] RPC call failed: {e}")
            raise
        
        logger.info(f"[LPManager] Инициализирован для адреса {self.account_address}")
        logger.info(f"[LPManager] Pool: {self.pool_address}, {self.token0_config.get('symbol', 'TOKEN0')}/{self.token1_config.get('symbol', 'TOKEN1')}, token0 is base: {self.is_token0_base}")
    
    def _setup_abis(self):
        """Настройка ABI для контрактов"""
        # Упрощенные ABI для основных функций
        self.POSITION_MANAGER_ABI = [
            {
                "constant": True,
                "inputs": [{"name": "tokenId", "type": "uint256"}],
        "name": "positions",
        "outputs": [
                    {"name": "nonce", "type": "uint96"},
                    {"name": "operator", "type": "address"},
                    {"name": "token0", "type": "address"},
                    {"name": "token1", "type": "address"},
                    {"name": "fee", "type": "uint24"},
                    {"name": "tickLower", "type": "int24"},
                    {"name": "tickUpper", "type": "int24"},
                    {"name": "liquidity", "type": "uint128"},
                    {"name": "feeGrowthInside0LastX128", "type": "uint256"},
                    {"name": "feeGrowthInside1LastX128", "type": "uint256"},
                    {"name": "tokensOwed0", "type": "uint128"},
                    {"name": "tokensOwed1", "type": "uint128"}
                ],
        "type": "function"
    },
    {
                "constant": True,
                "inputs": [{"name": "owner", "type": "address"}],
        "name": "balanceOf",
                "outputs": [{"name": "", "type": "uint256"}],
        "type": "function"
    },
    {
                "constant": True,
        "inputs": [
                    {"name": "owner", "type": "address"},
                    {"name": "index", "type": "uint256"}
        ],
        "name": "tokenOfOwnerByIndex",
                "outputs": [{"name": "", "type": "uint256"}],
        "type": "function"
    },
    {
                "constant": False,
        "inputs": [
            {
                "components": [
                            {"name": "token0", "type": "address"},
                            {"name": "token1", "type": "address"},
                            {"name": "fee", "type": "uint24"},
                            {"name": "tickLower", "type": "int24"},
                            {"name": "tickUpper", "type": "int24"},
                            {"name": "amount0Desired", "type": "uint256"},
                            {"name": "amount1Desired", "type": "uint256"},
                            {"name": "amount0Min", "type": "uint256"},
                            {"name": "amount1Min", "type": "uint256"},
                            {"name": "recipient", "type": "address"},
                            {"name": "deadline", "type": "uint256"}
                        ],
                "name": "params",
                "type": "tuple"
            }
        ],
                "name": "mint",
        "outputs": [
                    {"name": "tokenId", "type": "uint256"},
                    {"name": "liquidity", "type": "uint128"},
                    {"name": "amount0", "type": "uint256"},
                    {"name": "amount1", "type": "uint256"}
                ],
        "type": "function"
    },
            {
                "inputs": [
            {
                "components": [
                            {"name": "tokenId", "type": "uint256"},
                            {"name": "amount0Desired", "type": "uint256"},
                            {"name": "amount1Desired", "type": "uint256"},
                            {"name": "amount0Min", "type": "uint256"},
                            {"name": "amount1Min", "type": "uint256"},
                            {"name": "deadline", "type": "uint256"}
                        ],
                "name": "params",
                "type": "tuple"
            }
        ],
                "name": "increaseLiquidity",
        "outputs": [
                    {"name": "liquidity", "type": "uint128"},
                    {"name": "amount0", "type": "uint256"},
                    {"name": "amount1", "type": "uint256"}
                ],
        "stateMutability": "payable",
        "type": "function"
            },
            {
                "inputs": [
            {
                "components": [
                            {"name": "tokenId", "type": "uint256"},
                            {"name": "liquidity", "type": "uint128"},
                            {"name": "amount0Min", "type": "uint256"},
                            {"name": "amount1Min", "type": "uint256"},
                            {"name": "deadline", "type": "uint256"}
                        ],
                "name": "params",
                "type": "tuple"
            }
        ],
                "name": "decreaseLiquidity",
        "outputs": [
                    {"name": "amount0", "type": "uint256"},
                    {"name": "amount1", "type": "uint256"}
                ],
        "stateMutability": "nonpayable",
        "type": "function"
            },
            {
                "inputs": [
            {
                "components": [
                            {"name": "tokenId", "type": "uint256"},
                            {"name": "recipient", "type": "address"},
                            # В PancakeSwap V3 NonfungiblePositionManager amount0Max/amount1Max — uint128
                            # (важно для selector'а функции; uint256 здесь ломает вызов)
                            {"name": "amount0Max", "type": "uint128"},
                            {"name": "amount1Max", "type": "uint128"}
                        ],
                "name": "params",
                "type": "tuple"
            }
        ],
                "name": "collect",
        "outputs": [
                    {"name": "amount0", "type": "uint256"},
                    {"name": "amount1", "type": "uint256"}
                ],
        "stateMutability": "nonpayable",
        "type": "function"
            }
        ]
        
        self.POOL_ABI = [
            {
                "constant": True,
                "inputs": [],
                "name": "slot0",
        "outputs": [
                    {"name": "sqrtPriceX96", "type": "uint160"},
                    {"name": "tick", "type": "int24"},
        ],
        "type": "function"
    },
    {
                "constant": True,
        "inputs": [
                    {"name": "tickLower", "type": "int24"},
                    {"name": "tickUpper", "type": "int24"},
                    {"name": "liquidity", "type": "uint128"}
                ],
                "name": "getAmountsForLiquidity",
        "outputs": [
                    {"name": "amount0", "type": "uint256"},
                    {"name": "amount1", "type": "uint256"}
        ],
        "type": "function"
    },
    {
                "constant": True,
                "inputs": [],
                "name": "feeGrowthGlobal0X128",
                "outputs": [{"name": "", "type": "uint256"}],
                "type": "function"
    },
    {
                "constant": True,
                "inputs": [],
                "name": "feeGrowthGlobal1X128",
                "outputs": [{"name": "", "type": "uint256"}],
                "type": "function"
    },
    {
                "constant": True,
                "inputs": [{"name": "tick", "type": "int24"}],
                "name": "ticks",
                "outputs": [
                    {"name": "liquidityGross", "type": "uint128"},
                    {"name": "liquidityNet", "type": "int128"},
                    {"name": "feeGrowthOutside0X128", "type": "uint256"},
                    {"name": "feeGrowthOutside1X128", "type": "uint256"},
                    {"name": "tickCumulativeOutside", "type": "int56"},
                    {"name": "secondsPerLiquidityOutsideX128", "type": "uint160"},
                    {"name": "secondsOutside", "type": "uint32"},
                    {"name": "initialized", "type": "bool"}
                ],
                "type": "function"
    }
]
        
        # Используем POOL_ABI как UNISWAP_V3_POOL_ABI
        self.UNISWAP_V3_POOL_ABI = self.POOL_ABI

        self.ERC20_ABI = [
    {
        "constant": True,
        "inputs": [{"name": "_owner", "type": "address"}],
        "name": "balanceOf",
        "outputs": [{"name": "balance", "type": "uint256"}],
        "type": "function"
    },
    {
        "constant": True,
        "inputs": [
            {"name": "_owner", "type": "address"},
            {"name": "_spender", "type": "address"}
        ],
        "name": "allowance",
        "outputs": [{"name": "", "type": "uint256"}],
        "type": "function"
    },
    {
        "constant": False,
        "inputs": [
                    {"name": "_spender", "type": "address"},
                    {"name": "_value", "type": "uint256"}
        ],
        "name": "approve",
        "outputs": [{"name": "", "type": "bool"}],
        "type": "function"
            }
        ]
        
        # Создаем контракты
        self.position_manager_contract = self.web3.eth.contract(
            address=self.position_manager,
            abi=self.POSITION_MANAGER_ABI
        )
        self.pool_contract = self.web3.eth.contract(
            address=self.pool_address,
            abi=self.POOL_ABI
        )
        
        # PancakeSwap V3 SwapRouter ABI (проще чем Universal Router)
        self.SWAP_ROUTER_ABI = [
            {
                "inputs": [
                    {
                        "components": [
                            {"name": "tokenIn", "type": "address"},
                            {"name": "tokenOut", "type": "address"},
                            {"name": "fee", "type": "uint24"},
                            {"name": "recipient", "type": "address"},
                            {"name": "deadline", "type": "uint256"},
                            {"name": "amountIn", "type": "uint256"},
                            {"name": "amountOutMinimum", "type": "uint256"},
                            {"name": "sqrtPriceLimitX96", "type": "uint160"}
                        ],
                        "name": "params",
                        "type": "tuple"
                    }
                ],
                "name": "exactInputSingle",
                "outputs": [{"name": "amountOut", "type": "uint256"}],
                "stateMutability": "payable",
                "type": "function"
            }
        ]
        
        # Используем стандартный SwapRouter V3 (проще чем Universal Router)
        # Адрес: 0x13f4EA83D0bd40E75C8222255bc855a974568Dd4 (PancakeSwap V3 SwapRouter)
        swap_router_address = Web3.to_checksum_address(self.router_address)
        self.swap_router_contract = self.web3.eth.contract(
            address=swap_router_address,
            abi=self.SWAP_ROUTER_ABI
        )
    
    def _rate_limit(self):
        """Ожидание для соблюдения rate limiting"""
        now = time.time()
        elapsed = now - self._last_rpc_call
        if elapsed < RPC_MIN_INTERVAL:
            sleep_time = RPC_MIN_INTERVAL - elapsed
            time.sleep(sleep_time)
        self._last_rpc_call = time.time()
    
    def find_existing_positions(self, force_refresh: bool = False) -> List[LPPosition]:
        """Найти существующие LP позиции с кэшированием и rate limiting"""
        now = time.time()
        
        # Проверяем кэш (если не force_refresh)
        if not force_refresh and self._positions_cache is not None:
            cache_age = now - self._positions_cache_time
            if cache_age < CACHE_TTL_POSITIONS:
                logger.debug(f"[LPManager] Используем кэш позиций (возраст: {cache_age:.1f}с)")
                return self._positions_cache
        
        try:
            # Rate limiting
            self._rate_limit()
            
            # Получаем количество NFT позиций
            balance = self.position_manager_contract.functions.balanceOf(self.account_address).call()
            
            if balance == 0:
                logger.info("[LPManager] Нет существующих LP позиций")
                self._positions_cache = []
                self._positions_cache_time = now
                return []
            
            positions = []
            for i in range(balance):
                try:
                    # Rate limiting между вызовами
                    self._rate_limit()
                    
                    token_id = self.position_manager_contract.functions.tokenOfOwnerByIndex(
                        self.account_address, i
                    ).call()
                    
                    self._rate_limit()
                    
                    # Получаем данные позиции
                    position_data = self.position_manager_contract.functions.positions(token_id).call()
                    
                    tick_lower = position_data[5]
                    tick_upper = position_data[6]
                    liquidity = position_data[7]
                    
                    # Получаем текущие количества токенов
                    current_price = self._get_current_price()
                    amounts = self._calculate_amounts_from_liquidity(
                        tick_lower, tick_upper, liquidity, current_price
                    )
                    
                    # Игнорируем неактивные позиции (liquidity=0)
                    if liquidity == 0:
                        logger.debug(f"[LPManager] Пропущена неактивная позиция #{token_id}: "
                                   f"ticks=[{tick_lower}, {tick_upper}], liquidity=0")
                        continue
                    
                    position = LPPosition(
                        token_id=token_id,
                        tick_lower=tick_lower,
                        tick_upper=tick_upper,
                        liquidity=liquidity,
                        token0_amount=amounts[0],
                        token1_amount=amounts[1]
                    )
                    positions.append(position)
                    
                    logger.info(f"[LPManager] Найдена активная позиция #{token_id}: "
                              f"ticks=[{tick_lower}, {tick_upper}], liquidity={liquidity}")
                        
                except Exception as e:
                    logger.warning(f"[LPManager] Ошибка при чтении позиции {i}: {e}")
                    continue
            
            if len(positions) == 0:
                logger.info("[LPManager] Активные LP позиции не найдены (все позиции имеют liquidity=0 или позиций нет)")
            else:
                logger.info(f"[LPManager] Всего найдено активных позиций: {len(positions)}")
            
            # Сохраняем в кэш
            self._positions_cache = positions
            self._positions_cache_time = now
            
            return positions
            
        except Exception as e:
            logger.error(f"[LPManager] Ошибка при поиске позиций: {e}")
            # При ошибке возвращаем кэшированные данные, если есть
            if self._positions_cache is not None:
                logger.warning(f"[LPManager] Используем кэшированные позиции из-за ошибки RPC")
                return self._positions_cache
            return []

    def calculate_aster_exposure(self, current_price: float) -> float:
        """Рассчитать экспозицию ASTER в LP позиции с кэшированием"""
        now = time.time()
        
        # Проверяем кэш exposure
        if self._exposure_valid:
            cache_age = now - self._exposure_cache_time
            if cache_age < CACHE_TTL_EXPOSURE:
                logger.debug(f"[LPManager] Используем кэш exposure: {self._exposure_cache:.6f} (возраст: {cache_age:.1f}с)")
                return self._exposure_cache
        
        try:
            positions = self.find_existing_positions()
            
            # КРИТИЧЕСКИ ВАЖНО: Если позиций нет и кэш валиден, используем кэш
            # Это защита от ситуации когда RPC возвращает пустой список из-за ошибки
            if not positions:
                if self._exposure_valid and self._exposure_cache > 0:
                    logger.warning(f"[LPManager] Позиции не найдены, но кэш валиден. Используем кэш: {self._exposure_cache:.6f}")
                    return self._exposure_cache
                return 0.0
            
            total_aster = 0.0
            for pos in positions:
                if self.is_aster_token0:
                    aster_amount = pos.token0_amount
                else:
                    aster_amount = pos.token1_amount
            
                total_aster += aster_amount
            
            logger.debug(f"[LPManager] ASTER exposure: {total_aster:.6f} ASTER @ {current_price:.6f}")
            
            # Сохраняем в кэш
            self._exposure_cache = total_aster
            self._exposure_cache_time = now
            self._exposure_valid = True
            
            return total_aster
            
        except Exception as e:
            logger.error(f"[LPManager] Ошибка расчета экспозиции: {e}")
            # При ошибке используем кэшированное значение, если есть
            if self._exposure_valid and self._exposure_cache > 0:
                logger.warning(f"[LPManager] Используем кэшированный exposure из-за ошибки: {self._exposure_cache:.6f}")
                return self._exposure_cache
            return 0.0
    
    def get_balances(self, force_refresh: bool = False) -> TokenBalances:
        """Получить балансы токенов на кошельке с кэшированием"""
        now = time.time()
        
        # Проверяем кэш (если не force_refresh)
        if not force_refresh and self._balances_cache is not None:
            cache_age = now - self._balances_cache_time
            if cache_age < CACHE_TTL_BALANCES:
                logger.debug(f"[LPManager] Используем кэш балансов (возраст: {cache_age:.1f}с)")
                return self._balances_cache
        
        try:
            # Rate limiting
            self._rate_limit()
            
            aster_address = Web3.to_checksum_address(self.aster_token["address"])
            usdt_address = Web3.to_checksum_address(self.usdt_token["address"])
            
            aster_contract = self.web3.eth.contract(address=aster_address, abi=self.ERC20_ABI)
            usdt_contract = self.web3.eth.contract(address=usdt_address, abi=self.ERC20_ABI)
            
            aster_balance_wei = aster_contract.functions.balanceOf(self.account_address).call()
            
            self._rate_limit()
            
            usdt_balance_wei = usdt_contract.functions.balanceOf(self.account_address).call()
            
            aster_balance = aster_balance_wei / (10 ** self.aster_token["decimals"])
            usdt_balance = usdt_balance_wei / (10 ** self.usdt_token["decimals"])
            
            if self.is_aster_token0:
                result = TokenBalances(token0=aster_balance, token1=usdt_balance)
            else:
                result = TokenBalances(token0=usdt_balance, token1=aster_balance)
            
            # Сохраняем в кэш
            self._balances_cache = result
            self._balances_cache_time = now
            
            return result
                
        except Exception as e:
            logger.error(f"[LPManager] Ошибка получения балансов: {e}")
            # При ошибке возвращаем кэшированные данные, если есть
            if self._balances_cache is not None:
                logger.warning(f"[LPManager] Используем кэшированные балансы из-за ошибки RPC")
                return self._balances_cache
            return TokenBalances(token0=0.0, token1=0.0)
    
    def get_stats(self) -> Dict[str, Any]:
        """Получить статистику LP позиций"""
        try:
            positions = self.find_existing_positions()
            current_price = self._get_current_price()
            
            total_value_usd = 0.0
            total_aster = 0.0
            total_usdt = 0.0
            
            for pos in positions:
                aster_amount = pos.token0_amount if self.is_aster_token0 else pos.token1_amount
                usdt_amount = pos.token1_amount if self.is_aster_token0 else pos.token0_amount
                
                total_aster += aster_amount
                total_usdt += usdt_amount
                total_value_usd += aster_amount * current_price + usdt_amount
            
            return {
                "total_value_usd": total_value_usd,
                "total_aster": total_aster,
                "total_usdt": total_usdt,
                "position_count": len(positions),
                "current_price": current_price
            }
            
        except Exception as e:
            logger.error(f"[LPManager] Ошибка получения статистики: {e}")
            return {
                "total_value_usd": 0.0,
                "total_aster": 0.0,
                "total_usdt": 0.0,
                "position_count": 0,
                "current_price": 0.0
            }
    
    def create_position(self) -> Dict[str, Any]:
        """Создать новую LP позицию с использованием всего доступного баланса"""
        try:
            logger.info("[LPManager] Создание новой LP позиции с использованием всего баланса...")
            
            # Получаем балансы (весь доступный баланс)
            balances = self.get_balances(force_refresh=True)
            current_price = self._get_current_price()
            
            # КРИТИЧЕСКАЯ ОПТИМИЗАЦИЯ: Адаптивные диапазоны на основе волатильности
            # Вместо статичного 2% используем динамический расчет (7-15% на основе ATR)
            current_tick = price_to_tick(current_price, self.token0_decimals, self.token1_decimals)
            
            
            # АДАПТИВНЫЙ ДИАПАЗОН: Используем lp_range_pct из CONFIG
            # Значение устанавливается в trading_bot из adaptive_capital_manager перед вызовом create_position
            tick_range_pct = self.config.get("lp_tick_range", 0.06)  # Fallback: 6% (минимум для Tier 1)
            
            # ИСПРАВЛЕНИЕ: Увеличиваем минимальный spread для надежности
            # В успешной транзакции был spread ~385 тиков (от -3610 до -2840 при current_tick ~-3225)
            # Текущий расчет дает ~368 тиков, что может быть недостаточно при волатильности
            tick_spread = max(int(abs(current_tick) * tick_range_pct), 380)  # минимум 380 тиков (как в успешной транзакции)
            tick_spacing = 10  # fee tier 500
            tick_lower = ((current_tick - tick_spread) // tick_spacing) * tick_spacing
            tick_upper = ((current_tick + tick_spread) // tick_spacing) * tick_spacing
            if tick_lower >= tick_upper:
                tick_upper = tick_lower + tick_spacing
            
            # ДОПОЛНИТЕЛЬНАЯ ПРОВЕРКА: убеждаемся что диапазон достаточно широкий
            actual_spread = tick_upper - tick_lower
            if actual_spread < 700:  # Минимум 700 тиков для надежности (в успешной было 770)
                additional_spread = (700 - actual_spread) // 2
                tick_lower = ((tick_lower - additional_spread) // tick_spacing) * tick_spacing
                tick_upper = ((tick_upper + additional_spread) // tick_spacing) * tick_spacing
                logger.info(f"[LPManager] Расширен диапазон тиков до {tick_upper - tick_lower} тиков для надежности")
            
            logger.info(
                f"[LPManager] Диапазон из adaptive_capital_manager: {tick_range_pct:.1%}, "
                f"current_tick={current_tick}, tick_lower={tick_lower}, tick_upper={tick_upper}"
            )

            # Соотношение токенов считаем для диапазона тиков (range-ratio)
            aster_ratio_usd, usdt_ratio_usd = self._get_range_usd_ratio(tick_lower, tick_upper, current_price)
            logger.info(f"[LPManager] Range-ratio (USD) для диапазона: ASTER={aster_ratio_usd:.4f}, USDT={usdt_ratio_usd:.4f}")
            
            # Рассчитываем количество для LP
            if self.is_aster_token0:
                aster_amount = balances.token0
                usdt_amount = balances.token1
            else:
                aster_amount = balances.token1
                usdt_amount = balances.token0
            
            logger.info(f"[LPManager] Текущие балансы: ASTER={aster_amount:.6f}, USDT={usdt_amount:.6f}")
            
            # Проверяем, есть ли хотя бы один токен
            if aster_amount <= 0 and usdt_amount <= 0:
                return {
                    "status": "error",
                    "message": "Нет баланса токенов для создания позиции"
                }
            
            # Рассчитываем общую стоимость в USD
            total_value_usd = aster_amount * current_price + usdt_amount
            
            # Рассчитываем нужные количества под range-ratio (чтобы хвост был минимальный)
            needed_aster = (total_value_usd * aster_ratio_usd / current_price) if current_price > 0 else 0
            needed_usdt = total_value_usd * usdt_ratio_usd
            
            logger.info(f"[LPManager] Нужные количества для LP (из всего баланса): ASTER={needed_aster:.6f}, USDT={needed_usdt:.6f}")
            
            # Определяем, какой токен нужно свапнуть
            aster_address = Web3.to_checksum_address(self.aster_token["address"])
            usdt_address = Web3.to_checksum_address(self.usdt_token["address"])
            
            # Выполняем swap чтобы привести балансы к нужному соотношению
            # Свапнем ИЗБЫТОК одного токена в недостающий
            if aster_amount < needed_aster * 0.99:  # Нужно больше ASTER, избыток USDT
                # Свапнем избыток USDT в ASTER
                excess_usdt = usdt_amount - needed_usdt
                if excess_usdt > 0.01:  # Есть избыток для свапа
                    logger.info(f"[LPManager] Свап USDT -> ASTER: {excess_usdt:.6f} USDT (избыток)")
                    # Рассчитываем примерное количество ASTER после swap (с учетом slippage)
                    # Используем оптимизированный slippage для экономии (0.3% для V3)
                    swap_slippage = self.config.get("swap_slippage_tolerance", 0.003)  # 0.3% оптимизировано
                    expected_aster = excess_usdt / current_price
                    min_aster_out = expected_aster * (1 - swap_slippage)
                    
                    swap_result = self.swap_tokens(
                        token_in_address=usdt_address,
                        token_out_address=aster_address,
                        amount_in=excess_usdt,
                        amount_out_min=min_aster_out
                    )
                    
                    if swap_result.get("status") != "success":
                        logger.warning(f"[LPManager] Swap не удался: {swap_result.get('message')}, используем текущие балансы без swap")
                    else:
                        # Обновляем балансы после swap
                        balances = self.get_balances(force_refresh=True)
                        if self.is_aster_token0:
                            aster_amount = balances.token0
                            usdt_amount = balances.token1
                        else:
                            aster_amount = balances.token1
                            usdt_amount = balances.token0
                        logger.info(f"[LPManager] Балансы после swap: ASTER={aster_amount:.6f}, USDT={usdt_amount:.6f}")
            
            elif usdt_amount < needed_usdt * 0.99:  # Нужно больше USDT, избыток ASTER
                # Свапнем избыток ASTER в USDT
                excess_aster = aster_amount - needed_aster
                if excess_aster > 0.01:  # Есть избыток для свапа
                    logger.info(f"[LPManager] Свап ASTER -> USDT: {excess_aster:.6f} ASTER (избыток)")
                    # Рассчитываем примерное количество USDT после swap (с учетом slippage)
                    # Используем оптимизированный slippage для экономии (0.3% для V3)
                    swap_slippage = self.config.get("swap_slippage_tolerance", 0.003)  # 0.3% оптимизировано
                    expected_usdt = excess_aster * current_price
                    min_usdt_out = expected_usdt * (1 - swap_slippage)
                    
                    swap_result = self.swap_tokens(
                        token_in_address=aster_address,
                        token_out_address=usdt_address,
                        amount_in=excess_aster,
                        amount_out_min=min_usdt_out
                    )
                    
                    if swap_result.get("status") != "success":
                        logger.warning(f"[LPManager] Swap не удался: {swap_result.get('message')}, используем текущие балансы без swap")
                    else:
                        # Обновляем балансы после swap
                        balances = self.get_balances(force_refresh=True)
                        if self.is_aster_token0:
                            aster_amount = balances.token0
                            usdt_amount = balances.token1
                        else:
                            aster_amount = balances.token1
                            usdt_amount = balances.token0
                        logger.info(f"[LPManager] Балансы после swap: ASTER={aster_amount:.6f}, USDT={usdt_amount:.6f}")
            
            # Используем ВЕСЬ доступный баланс после swap
            # Теперь балансы должны быть в правильном соотношении, используем все
            logger.info(f"[LPManager] Используем ВЕСЬ баланс для LP: ASTER={aster_amount:.6f}, USDT={usdt_amount:.6f}")
            
            if aster_amount <= 0 or usdt_amount <= 0:
                return {
                    "status": "error",
                    "message": "Недостаточно баланса для создания позиции после swap"
                }
            
            # Диапазон тиков уже рассчитан выше (до swap), используем его дальше
            
            # Получаем адреса токенов
            aster_address = Web3.to_checksum_address(self.aster_token["address"])
            usdt_address = Web3.to_checksum_address(self.usdt_token["address"])

            token0_address = aster_address if self.is_aster_token0 else usdt_address
            token1_address = usdt_address if self.is_aster_token0 else aster_address

            # КРИТИЧЕСКОЕ: баланс берем в wei напрямую из контракта, а не через float.
            # Иначе из-за float-округления можно получить amountDesired чуть больше баланса,
            # что приводит к STF (transfer amount exceeds balance) при mint.
            aster_contract = self.web3.eth.contract(address=aster_address, abi=self.ERC20_ABI)
            usdt_contract = self.web3.eth.contract(address=usdt_address, abi=self.ERC20_ABI)
            aster_amount_wei = int(aster_contract.functions.balanceOf(self.account_address).call())
            usdt_amount_wei = int(usdt_contract.functions.balanceOf(self.account_address).call())

            # Для логов пересчитываем точные float (через деление, без умножений)
            aster_amount = aster_amount_wei / (10 ** self.aster_token["decimals"])
            usdt_amount = usdt_amount_wei / (10 ** self.usdt_token["decimals"])
            
            # Подготавливаем параметры для mint
            if self.is_aster_token0:
                amount0_desired = aster_amount_wei
                amount1_desired = usdt_amount_wei
            else:
                amount0_desired = usdt_amount_wei
                amount1_desired = aster_amount_wei

            # Если баланс сильно перекошен, НЕ пытаемся минтить всей суммой избыточного токена.
            # Иначе часто получаем STF (safeTransferFrom) на токене (лимиты/анти‑бот/максTx),
            # и/или mint использует только малую часть избыточного токена (остальное вернёт).
            # Поэтому ограничиваем desired избыточного токена количеством, которое соответствует "редкому" токену по текущей цене.
            try:
                if self.is_aster_token0:
                    value0 = float(aster_amount) * float(current_price)
                    value1 = float(usdt_amount)
                else:
                    value0 = float(usdt_amount)
                    value1 = float(aster_amount) * float(current_price)
                min_value = max(min(value0, value1), 1e-9)
                imbalance_ratio = max(value0, value1) / min_value
                imbalance_threshold = float(self.config.get("mint_imbalance_threshold", 3.0))
                if imbalance_ratio >= imbalance_threshold:
                    # Считаем лимит избыточного токена через "редкий" токен
                    if self.is_aster_token0:
                        # token0=ASTER, token1=USDT
                        # максимальный ASTER, который имеет смысл отправлять при текущем USDT:
                        max_aster = float(usdt_amount) / max(float(current_price), 1e-9)
                        max_aster_wei = int(max_aster * (10 ** self.aster_token["decimals"]))
                        if amount0_desired > max_aster_wei and max_aster_wei > 0:
                            logger.info(f"[LPManager] Перекос баланса {imbalance_ratio:.1f}x: ограничиваем amount0Desired (ASTER) "
                                       f"с {amount0_desired} до {max_aster_wei} (по имеющемуся USDT)")
                            amount0_desired = max_aster_wei
                    else:
                        # token0=USDT, token1=ASTER
                        max_usdt = float(aster_amount) * float(current_price)
                        max_usdt_wei = int(max_usdt * (10 ** self.usdt_token["decimals"]))
                        if amount0_desired > max_usdt_wei and max_usdt_wei > 0:
                            logger.info(f"[LPManager] Перекос баланса {imbalance_ratio:.1f}x: ограничиваем amount0Desired (USDT) "
                                       f"с {amount0_desired} до {max_usdt_wei} (по имеющемуся ASTER)")
                            amount0_desired = max_usdt_wei
            except Exception as e:
                logger.warning(f"[LPManager] Не удалось применить ограничение перекоса для mint: {e}")
            
            # Минимальные количества (amountMin) для mint.
            # ВАЖНО: если баланс сильно перекошен (один токен почти весь капитал),
            # то mint использует ВЕСЬ "редкий" токен и только небольшую часть "избыточного" токена,
            # а остаток вернёт. В этом случае min для избыточного токена НЕ должен быть близок к desired,
            # иначе транзакция будет стабильно ревертиться.
            # ИСПРАВЛЕНО: увеличиваем slippage tolerance для предотвращения ревертов
            # В успешной транзакции использовался ~0.998 (0.2% slippage), но для надежности используем 0.995 (0.5%)
            # Это более консервативно, но предотвращает реверты при волатильности
            slippage_tolerance = float(self.config.get("mint_slippage_tolerance", 0.995))  # 0.5% slippage для надежности
            imbalance_threshold = float(self.config.get("mint_imbalance_threshold", 3.0))  # во сколько раз один токен дороже другого

            # Оценка стоимости в USDT (примерно)
            if self.is_aster_token0:
                value0 = float(aster_amount) * float(current_price)  # ASTER -> USDT
                value1 = float(usdt_amount)
            else:
                value0 = float(usdt_amount)
                value1 = float(aster_amount) * float(current_price)

            min_value = max(min(value0, value1), 1e-9)
            imbalance_ratio = max(value0, value1) / min_value

            if imbalance_ratio >= imbalance_threshold:
                # Сильно перекошенный баланс: ставим min=0 для избыточного токена
                if value0 >= value1:
                    amount0_min = 0
                    amount1_min = int(amount1_desired * slippage_tolerance)
                else:
                    amount1_min = 0
                    amount0_min = int(amount0_desired * slippage_tolerance)
                logger.info(
                    f"[LPManager] Баланс сильно перекошен (ratio={imbalance_ratio:.1f}x). "
                    f"Ставим amountMin=0 для избыточного токена, чтобы mint не ревертился."
                )
            else:
                amount0_min = int(amount0_desired * slippage_tolerance)
                amount1_min = int(amount1_desired * slippage_tolerance)
            
            logger.info(f"[LPManager] Количества: amount0={amount0_desired}, amount1={amount1_desired}, "
                       f"min0={amount0_min}, min1={amount1_min}")
            
            # Утверждаем токены
            self._approve_tokens(token0_address, token1_address)
            
            # Создаем транзакцию mint
            deadline = self.web3.eth.get_block('latest')['timestamp'] + 1800  # 30 минут
            
            mint_params = {
                "token0": token0_address,
                "token1": token1_address,
                "fee": self.dex_config.get("fee_tier", 500),
                "tickLower": tick_lower,
                "tickUpper": tick_upper,
                "amount0Desired": amount0_desired,
                "amount1Desired": amount1_desired,
                "amount0Min": amount0_min,
                "amount1Min": amount1_min,
                "recipient": self.account_address,
                "deadline": deadline
            }
            
            # Строим транзакцию
            # ОПТИМИЗАЦИЯ 9: Оптимизация gas costs - используем оптимальный gas limit
            gas_optimization_factor = self.config.get("gas_optimization_enabled", True)
            gas_limit_factor = self.config.get("gas_limit_optimization_factor", 0.9) if gas_optimization_factor else 1.0
            
            function = self.position_manager_contract.functions.mint(mint_params)
            try:
                gas_estimate = function.estimate_gas({"from": self.account_address})
                gas_limit = int(gas_estimate * 1.15 * gas_limit_factor)  # 15% запас + фактор оптимизации
            except Exception:
                base_gas_limit = 600000  # Fallback
                gas_limit = int(base_gas_limit * gas_limit_factor)  # Применяем фактор оптимизации
            
            tx = function.build_transaction({
                'from': self.account_address,
                'nonce': self.web3.eth.get_transaction_count(self.account_address),
                'gas': gas_limit,
                'gasPrice': self.web3.eth.gas_price
            })
            
            logger.info(f"[LPManager] Параметры транзакции mint: fee={mint_params['fee']}, "
                       f"tickLower={mint_params['tickLower']}, tickUpper={mint_params['tickUpper']}, "
                       f"amount0Desired={mint_params['amount0Desired']}, amount1Desired={mint_params['amount1Desired']}")
            
            # Подписываем и отправляем
            signed_tx = self.account.sign_transaction(tx)
            # В новых версиях web3 используется raw_transaction вместо rawTransaction
            raw_tx = getattr(signed_tx, 'raw_transaction', getattr(signed_tx, 'rawTransaction', None))
            if raw_tx is None:
                raise ValueError("Не удалось получить raw transaction")
            tx_hash = self.web3.eth.send_raw_transaction(raw_tx)
            
            # Ждем подтверждения
            receipt = self.web3.eth.wait_for_transaction_receipt(tx_hash, timeout=300)
            
            if receipt.status == 1:
                # Логируем комиссию за транзакцию
                gas_used = receipt.gasUsed
                gas_price_wei = receipt.effectiveGasPrice if hasattr(receipt, 'effectiveGasPrice') else tx.get('gasPrice', self.web3.eth.gas_price)
                gas_price_gwei = gas_price_wei / 1e9
                fee_bnb = (gas_used * gas_price_wei) / 1e18
                # НОВОЕ: Используем BNB price oracle вместо хардкода
                bnb_usd_price = self._bnb_price_oracle.get_bnb_usd_price() if self._bnb_price_oracle else 600.0
                fee_usd = fee_bnb * bnb_usd_price
                logger.info(f"[LPManager] Позиция создана успешно! TX: {tx_hash.hex()}")
                logger.info(f"[LPManager] 💰 Комиссия: {gas_used:,} gas × {gas_price_gwei:.2f} gwei = {fee_bnb:.6f} BNB (~${fee_usd:.4f} USD)")
                
                # ФИНАНСОВЫЙ УЧЁТ: Записываем gas cost в Ledger (если доступен financial_ledger)
                try:
                    if hasattr(self, '_financial_ledger_callback') and self._financial_ledger_callback:
                        from financial_ledger import TransactionType
                        self._financial_ledger_callback(
                            TransactionType.GAS_COST,
                            -fee_usd,  # Отрицательное (затрата)
                            f"Gas cost for create LP position: {tx_hash.hex()}",
                            metadata={
                                "gas_used": gas_used,
                                "gas_price": gas_price_wei,
                                "gas_bnb": fee_bnb,
                                "bnb_usd": bnb_usd_price,
                                "tx_hash": tx_hash.hex(),
                                "chain": "BSC",
                                "action": "create_position"
                            }
                        )
                except Exception as gas_error:
                    logger.debug(f"[LPManager] Ошибка записи gas cost: {gas_error}")
                
                # Находим созданную позицию
                positions = self.find_existing_positions(force_refresh=True)
                if positions:
                    token_id = positions[-1].token_id
                    return {
                        "status": "success",
                        "token_id": token_id,
                        "tx_hash": tx_hash.hex(),
                        "gas_used": gas_used,
                        "gas_price": gas_price_wei,
                        "fee_usd": fee_usd
                    }
                else:
                    logger.warning("[LPManager] Позиция создана, но не найдена в списке позиций")
                    return {
                        "status": "success",
                        "token_id": None,
                        "tx_hash": tx_hash.hex(),
                        "gas_used": gas_used,
                        "gas_price": gas_price_wei,
                        "fee_usd": fee_usd
                    }
            else:
                # Пытаемся получить больше информации об ошибке
                revert_reason = "Unknown"
                try:
                    # Пытаемся получить revert reason через call
                    try:
                        result = function.call({"from": self.account_address})
                    except Exception as call_error:
                        error_str = str(call_error)
                        # Извлекаем revert reason из ошибки
                        if "execution reverted:" in error_str:
                            revert_reason = error_str.split("execution reverted:")[-1].strip()
                        elif "revert" in error_str.lower():
                            revert_reason = error_str
                        else:
                            revert_reason = error_str[:200]  # Первые 200 символов
                    
                    logger.error(
                        f"[LPManager] Транзакция не прошла. TX: {tx_hash.hex()}, status: {receipt.status}\n"
                        f"Revert reason: {revert_reason}\n"
                        f"Параметры: tickLower={mint_params['tickLower']}, tickUpper={mint_params['tickUpper']}, "
                        f"amount0Min={mint_params['amount0Min']}, amount1Min={mint_params['amount1Min']}"
                    )
                except Exception as e:
                    logger.error(f"[LPManager] Ошибка получения revert reason: {e}")
                
                return {
                    "status": "error", 
                    "message": f"Транзакция не прошла (status: {receipt.status}, tx: {tx_hash.hex()}, reason: {revert_reason})",
                    "revert_reason": revert_reason
                }
                
        except Exception as e:
            logger.error(f"[LPManager] Ошибка создания позиции: {e}")
            return {
                "status": "error",
                "message": str(e)
            }
    
    def _approve_tokens(self, token0_address: str, token1_address: str):
        """Утвердить токены для Position Manager"""
        try:
            token0_contract = self.web3.eth.contract(address=token0_address, abi=self.ERC20_ABI)
            token1_contract = self.web3.eth.contract(address=token1_address, abi=self.ERC20_ABI)
            
            max_approval = 2 ** 256 - 1
            
            # Проверяем текущие утверждения
            allowance0 = token0_contract.functions.allowance(
                self.account_address, self.position_manager
            ).call()
            allowance1 = token1_contract.functions.allowance(
                self.account_address, self.position_manager
            ).call()
            
            if allowance0 < max_approval // 2:
                tx0 = token0_contract.functions.approve(
                    self.position_manager, max_approval
                ).build_transaction({
                    'from': self.account_address,
                    'nonce': self.web3.eth.get_transaction_count(self.account_address),
                    'gas': 100000,
                    'gasPrice': self.web3.eth.gas_price
                })
                signed_tx0 = self.account.sign_transaction(tx0)
                raw_tx0 = getattr(signed_tx0, 'raw_transaction', getattr(signed_tx0, 'rawTransaction', None))
                if raw_tx0 is None:
                    raise ValueError("Не удалось получить raw transaction для token0")
                tx_hash0 = self.web3.eth.send_raw_transaction(raw_tx0)
                self.web3.eth.wait_for_transaction_receipt(tx_hash0, timeout=120)
                logger.info(f"[LPManager] Утвержден token0: {token0_address}")
            
            if allowance1 < max_approval // 2:
                tx1 = token1_contract.functions.approve(
                    self.position_manager, max_approval
            ).build_transaction({
                    'from': self.account_address,
                    'nonce': self.web3.eth.get_transaction_count(self.account_address),
                    'gas': 100000,
                    'gasPrice': self.web3.eth.gas_price
                })
                signed_tx1 = self.account.sign_transaction(tx1)
                raw_tx1 = getattr(signed_tx1, 'raw_transaction', getattr(signed_tx1, 'rawTransaction', None))
                if raw_tx1 is None:
                    raise ValueError("Не удалось получить raw transaction")
                tx_hash1 = self.web3.eth.send_raw_transaction(raw_tx1)
                self.web3.eth.wait_for_transaction_receipt(tx_hash1, timeout=120)
                logger.info(f"[LPManager] Утвержден token1: {token1_address}")
                
        except Exception as e:
            logger.error(f"[LPManager] Ошибка утверждения токенов: {e}")
            raise
    
    def _safe_sub(self, a: int, b: int) -> int:
        """
        Безопасное вычитание для uint256 с обработкой переполнения
        
        Args:
            a: Первое число (uint256)
            b: Второе число (uint256)
        
        Returns:
            Результат вычитания с учетом переполнения uint256
        """
        if a >= b:
            return a - b
        else:
            # Переполнение uint256: результат = (2^256 + a - b) mod 2^256
            return (2 ** 256 + a - b) % (2 ** 256)
    
    def _get_fee_growth_inside(
        self,
        tick_lower: int,
        tick_upper: int,
        current_tick: int,
        fee_growth_global0: int,
        fee_growth_global1: int,
        tick_lower_data: tuple,
        tick_upper_data: tuple
    ) -> tuple:
        """
        Рассчитать feeGrowthInside для диапазона [tick_lower, tick_upper]
        
        Формула из Uniswap V3:
        - Если current_tick < tick_lower: feeGrowthBelow = tick_lower.feeGrowthOutside
        - Если current_tick >= tick_upper: feeGrowthBelow = feeGrowthGlobal - tick_lower.feeGrowthOutside
        - Если tick_lower <= current_tick < tick_upper: feeGrowthBelow = feeGrowthGlobal - tick_lower.feeGrowthOutside
        
        Args:
            tick_lower: Нижняя граница диапазона
            tick_upper: Верхняя граница диапазона
            current_tick: Текущий тик цены
            fee_growth_global0: feeGrowthGlobal0X128 из пула
            fee_growth_global1: feeGrowthGlobal1X128 из пула
            tick_lower_data: Результат ticks(tick_lower) - tuple из 8 элементов
            tick_upper_data: Результат ticks(tick_upper) - tuple из 8 элементов
        
        Returns:
            (feeGrowthInside0, feeGrowthInside1)
        """
        # tick_data[2] = feeGrowthOutside0X128
        # tick_data[3] = feeGrowthOutside1X128
        tick_lower_fee_growth_outside0 = tick_lower_data[2]
        tick_lower_fee_growth_outside1 = tick_lower_data[3]
        tick_upper_fee_growth_outside0 = tick_upper_data[2]
        tick_upper_fee_growth_outside1 = tick_upper_data[3]
        
        # Каноническая формула Uniswap V3:
        # feeGrowthBelow = (currentTick >= tickLower) ? tickLower.feeGrowthOutside : feeGrowthGlobal - tickLower.feeGrowthOutside
        # feeGrowthAbove = (currentTick <  tickUpper) ? tickUpper.feeGrowthOutside : feeGrowthGlobal - tickUpper.feeGrowthOutside
        if current_tick >= tick_lower:
            fee_growth_below0 = tick_lower_fee_growth_outside0
            fee_growth_below1 = tick_lower_fee_growth_outside1
        else:
            fee_growth_below0 = self._safe_sub(fee_growth_global0, tick_lower_fee_growth_outside0)
            fee_growth_below1 = self._safe_sub(fee_growth_global1, tick_lower_fee_growth_outside1)

        if current_tick < tick_upper:
            fee_growth_above0 = tick_upper_fee_growth_outside0
            fee_growth_above1 = tick_upper_fee_growth_outside1
        else:
            fee_growth_above0 = self._safe_sub(fee_growth_global0, tick_upper_fee_growth_outside0)
            fee_growth_above1 = self._safe_sub(fee_growth_global1, tick_upper_fee_growth_outside1)
        
        fee_growth_inside0 = self._safe_sub(
            self._safe_sub(fee_growth_global0, fee_growth_below0),
            fee_growth_above0
        )
        fee_growth_inside1 = self._safe_sub(
            self._safe_sub(fee_growth_global1, fee_growth_below1),
            fee_growth_above1
        )
        
        return (fee_growth_inside0, fee_growth_inside1)
    
    def _get_current_price(self) -> float:
        """Получить текущую цену из пула с rate limiting"""
        try:
            # Rate limiting
            self._rate_limit()
            
            slot0 = self.pool_contract.functions.slot0().call()
            sqrt_price_x96 = slot0[0]
            
            # Конвертируем sqrtPriceX96 в цену
            price = (sqrt_price_x96 / Q96) ** 2
            price = price * (10 ** (self.token1_decimals - self.token0_decimals))
            
            # Сохраняем последнюю известную цену для fallback
            self._last_known_price = float(price)
            
            return float(price)
            
        except Exception as e:
            logger.error(f"[LPManager] Ошибка получения цены: {e}")
            # Возвращаем последнюю известную цену, если есть
            if hasattr(self, '_last_known_price') and self._last_known_price > 0:
                logger.warning(f"[LPManager] Используем последнюю известную цену: {self._last_known_price:.6f}")
                return self._last_known_price
            return 0.0
    
    def _calculate_amounts_from_liquidity(
        self, tick_lower: int, tick_upper: int, liquidity: int, current_price: float
    ) -> Tuple[float, float]:
        """Рассчитать количества токенов из liquidity (Uniswap V3 формулы)
        
        ВАЖНО: предыдущая реализация была упрощённой и могла давать сильные ошибки.
        Здесь используем стандартные формулы Uniswap V3 через sqrtPriceX96 и liquidity.
        
        Возвращает количества в "человеческих" единицах (с учётом decimals токенов).
        """
        try:
            if liquidity <= 0 or current_price <= 0:
                return (0.0, 0.0)
            
            # Увеличиваем точность Decimal для больших чисел и делений
            getcontext().prec = 80
            
            L = Decimal(int(liquidity))
            Q96_dec = Decimal(Q96)
            
            # sqrtPriceX96 для границ диапазона (без учёта decimals — соответствует тик-математике Uniswap V3)
            # sqrt(1.0001^tick) = 1.0001^(tick/2)
            base = Decimal("1.0001")
            sqrtA = (base ** (Decimal(tick_lower) / 2)) * Q96_dec
            sqrtB = (base ** (Decimal(tick_upper) / 2)) * Q96_dec
            
            # Перевод текущей цены в "unadjusted" вид (без *10^(dec1-dec0)), чтобы быть совместимым с sqrt ratios
            # В `_get_current_price` цена масштабируется на 10^(dec1-dec0), поэтому здесь делаем обратное.
            scale = Decimal(10) ** Decimal(self.token1_decimals - self.token0_decimals)
            price_unadjusted = Decimal(str(current_price)) / scale if scale != 0 else Decimal(0)
            if price_unadjusted <= 0:
                return (0.0, 0.0)
            
            sqrtP = price_unadjusted.sqrt() * Q96_dec
            
            # Нормализуем порядок
            if sqrtA > sqrtB:
                sqrtA, sqrtB = sqrtB, sqrtA
            
            # Формулы Uniswap V3 (sqrt значения в Q96):
            # amount0 = L * (sqrtB - sqrtX) * Q96 / (sqrtX * sqrtB)
            # amount1 = L * (sqrtX - sqrtA) / Q96
            if sqrtP <= sqrtA:
                amount0_raw = (L * (sqrtB - sqrtA) * Q96_dec) / (sqrtA * sqrtB)
                amount1_raw = Decimal(0)
            elif sqrtP < sqrtB:
                amount0_raw = (L * (sqrtB - sqrtP) * Q96_dec) / (sqrtP * sqrtB)
                amount1_raw = (L * (sqrtP - sqrtA)) / Q96_dec
            else:
                amount0_raw = Decimal(0)
                amount1_raw = (L * (sqrtB - sqrtA)) / Q96_dec
            
            # Переводим из base units в человеко-читаемые величины
            amount0 = float(amount0_raw / (Decimal(10) ** Decimal(self.token0_decimals)))
            amount1 = float(amount1_raw / (Decimal(10) ** Decimal(self.token1_decimals)))
            
            # Защита от NaN/inf и отрицательных значений из-за округления
            if not math.isfinite(amount0) or amount0 < 0:
                amount0 = 0.0
            if not math.isfinite(amount1) or amount1 < 0:
                amount1 = 0.0
            
            return (amount0, amount1)
            
        except Exception as e:
            logger.error(f"[LPManager] Ошибка расчета количеств: {e}")
            return (0.0, 0.0)

    def _get_range_usd_ratio(self, tick_lower: int, tick_upper: int, current_price: float) -> Tuple[float, float]:
        """
        Рассчитать целевую долю стоимости (USD) в ASTER и USDT для МАКСИМАЛЬНОГО использования баланса
        в заданном диапазоне тиков (tickLower/tickUpper) при текущей цене.

        В Pancake/Uniswap V3 нужное соотношение токенов зависит не от "соотношения пула",
        а от диапазона тиков позиции и текущей цены. Используем это, чтобы уменьшить хвосты.

        Returns:
            (aster_ratio_usd, usdt_ratio_usd) — доли стоимости (0..1), сумма ~1
        """
        try:
            if current_price <= 0:
                return (0.5, 0.5)

            # Берём единичную ликвидность: соотношение не зависит от масштаба L
            unit_liquidity = 10**18
            amount0, amount1 = self._calculate_amounts_from_liquidity(
                tick_lower=tick_lower,
                tick_upper=tick_upper,
                liquidity=unit_liquidity,
                current_price=current_price
            )

            # amount0/amount1 — в token0/token1
            if self.is_aster_token0:
                aster_amt = float(amount0)
                usdt_amt = float(amount1)
            else:
                aster_amt = float(amount1)
                usdt_amt = float(amount0)

            # Цена у нас в формате USDT per ASTER
            aster_value = aster_amt * float(current_price)
            usdt_value = usdt_amt
            total = aster_value + usdt_value
            if total <= 0:
                return (0.5, 0.5)

            aster_ratio = aster_value / total
            usdt_ratio = usdt_value / total

            # Подстраховка на численные погрешности
            aster_ratio = min(max(aster_ratio, 0.0), 1.0)
            usdt_ratio = min(max(usdt_ratio, 0.0), 1.0)
            s = aster_ratio + usdt_ratio
            if s <= 0:
                return (0.5, 0.5)

            return (aster_ratio / s, usdt_ratio / s)

        except Exception as e:
            logger.warning(f"[LPManager] Не удалось рассчитать range-ratio: {e}. Используем get_pool_ratio()")
            try:
                return self.get_pool_ratio()
            except Exception:
                return (0.5, 0.5)
    
    def get_uncollected_fees(self, force_refresh: bool = False) -> Dict[str, float]:
        """
        Получить невыплаченные комиссии (Unclaimed Fees) из LP позиций
        
        Returns:
            {
                "aster_fees": float,  # Комиссии в ASTER
                "usdt_fees": float,   # Комиссии в USDT
                "total_usd": float   # Общая стоимость в USD
            }
        """
        try:
            positions = self.find_existing_positions(force_refresh=force_refresh)
            
            if not positions:
                return {
                    "aster_fees": 0.0,
                    "usdt_fees": 0.0,
                    "total_usd": 0.0
                }
            
            total_aster_fees = 0.0
            total_usdt_fees = 0.0
            
            for pos in positions:
                # Пропускаем позиции с нулевой ликвидностью
                if pos.liquidity == 0:
                    continue
                    
                token_id = pos.token_id
                
                # Получаем данные позиции напрямую из контракта
                position_data = self.position_manager_contract.functions.positions(token_id).call()
                
                # position_data содержит: (nonce, operator, token0, token1, fee, tickLower, tickUpper, liquidity, 
                # feeGrowthInside0LastX128, feeGrowthInside1LastX128, tokensOwed0, tokensOwed1)
                # Индексы: 0=nonce, 1=operator, 2=token0, 3=token1, 4=fee, 5=tickLower, 6=tickUpper, 7=liquidity,
                # 8=feeGrowthInside0LastX128, 9=feeGrowthInside1LastX128, 10=tokensOwed0, 11=tokensOwed1
                fee_growth_inside0_last = position_data[8]   # feeGrowthInside0LastX128
                fee_growth_inside1_last = position_data[9]   # feeGrowthInside1LastX128
                tokens_owed0 = position_data[10]  # tokensOwed0 (uint128)
                tokens_owed1 = position_data[11]  # tokensOwed1 (uint128)
                liquidity = position_data[7]
                tick_lower = pos.tick_lower
                tick_upper = pos.tick_upper
                
                # Логируем сырые значения для отладки
                logger.info(f"[LPManager] position_data для #{token_id}: "
                           f"liquidity={liquidity}, feeGrowth0Last={fee_growth_inside0_last}, "
                           f"feeGrowth1Last={fee_growth_inside1_last}, tokensOwed0={tokens_owed0}, tokensOwed1={tokens_owed1}")
                
                # Конвертируем из wei в обычные единицы
                aster_decimals = self.aster_token.get("decimals", 18)
                usdt_decimals = self.usdt_token.get("decimals", 18)
                
                # В Uniswap V3 unclaimed fees = tokensOwed + fees накопленные через feeGrowth
                # tokensOwed - это fees, которые уже были рассчитаны и накоплены
                # feeGrowth - это fees, которые накопились с момента последнего обновления feeGrowthInsideLast
                
                # Сначала получаем fees из tokensOwed
                # ВАЖНО: tokensOwed хранится как uint128 в wei (с учетом decimals)
                # Конвертируем в обычные единицы
                tokens_owed0_decimal = tokens_owed0 / (10 ** (aster_decimals if self.is_aster_token0 else usdt_decimals))
                tokens_owed1_decimal = tokens_owed1 / (10 ** (usdt_decimals if self.is_aster_token0 else aster_decimals))
                
                if self.is_aster_token0:
                    tokens_owed_aster = tokens_owed0_decimal
                    tokens_owed_usdt = tokens_owed1_decimal
                else:
                    tokens_owed_aster = tokens_owed1_decimal
                    tokens_owed_usdt = tokens_owed0_decimal
                
                # Логируем для отладки с детальной информацией
                logger.info(f"[LPManager] tokensOwed (raw wei): token0={tokens_owed0}, token1={tokens_owed1}")
                logger.info(f"[LPManager] tokensOwed (decimal): ASTER={tokens_owed_aster:.6f}, USDT={tokens_owed_usdt:.6f}")
                logger.info(f"[LPManager] Decimals: aster={aster_decimals}, usdt={usdt_decimals}, is_aster_token0={self.is_aster_token0}")
                logger.info(f"[LPManager] tokensOwed conversion: token0_decimal={tokens_owed0_decimal:.6f}, token1_decimal={tokens_owed1_decimal:.6f}")
                
                # КРИТИЧЕСКИ ВАЖНО: tokensOwed обновляется только при операциях с позицией
                # Между операциями fees накапливаются через feeGrowth, но tokensOwed НЕ обновляется автоматически
                # Поэтому нужно рассчитать fees через feeGrowthInside и добавить к tokensOwed
                
                try:
                    # Rate limiting для RPC вызовов
                    self._rate_limit()
                    
                    # Получаем текущий тик и feeGrowthGlobal из пула
                    pool_contract = self.web3.eth.contract(address=self.pool_address, abi=self.POOL_ABI)
                    slot0 = pool_contract.functions.slot0().call()
                    current_tick = slot0[1]  # текущий тик из slot0
                    
                    self._rate_limit()
                    fee_growth_global0 = pool_contract.functions.feeGrowthGlobal0X128().call()
                    
                    self._rate_limit()
                    fee_growth_global1 = pool_contract.functions.feeGrowthGlobal1X128().call()
                    
                    # Получаем feeGrowthOutside для тиков (для правильного расчета feeGrowthInside)
                    self._rate_limit()
                    tick_lower_data = pool_contract.functions.ticks(tick_lower).call()
                    
                    self._rate_limit()
                    tick_upper_data = pool_contract.functions.ticks(tick_upper).call()
                    
                    # Рассчитываем feeGrowthInside_current для диапазона позиции
                    fee_growth_inside0_current, fee_growth_inside1_current = self._get_fee_growth_inside(
                        tick_lower=tick_lower,
                        tick_upper=tick_upper,
                        current_tick=current_tick,
                        fee_growth_global0=fee_growth_global0,
                        fee_growth_global1=fee_growth_global1,
                        tick_lower_data=tick_lower_data,
                        tick_upper_data=tick_upper_data
                    )
                    
                    # Рассчитываем fees из feeGrowth:
                    # fees_wei = (feeGrowthInside_current - feeGrowthInsideLast) * liquidity / 2^128
                    # Используем целочисленную арифметику (без float), чтобы избежать переполнений/потери точности.
                    Q128 = 2 ** 128
                    
                    # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Правильный расчет fee_growth_delta
                    # В Uniswap V3 после collect, feeGrowthInsideLast обновляется до текущего feeGrowthInsideCurrent
                    # Если feeGrowthInsideLast очень большой (близок к MAX_UINT256), это НОРМАЛЬНО после collect
                    # В этом случае разница между current и last будет маленькой (почти 0), что означает, что fees уже собраны
                    # и накоплены в tokensOwed. Поэтому используем только tokensOwed.
                    
                    MAX_UINT256 = 2**256 - 1
                    # Порог для определения "очень большого" значения (99.9% от MAX_UINT256)
                    # Если last очень близок к MAX_UINT256, это означает, что fees были собраны
                    LARGE_VALUE_THRESHOLD = MAX_UINT256 * 999 // 1000
                    
                    # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Правильный расчет fee_growth_delta с учетом переполнения
                    # В Uniswap V3 feeGrowthInsideLast может быть очень большим, но fees все равно накапливаются
                    # Нужно правильно рассчитать разницу, даже если оба значения близки к MAX_UINT256
                    
                    # Рассчитываем разницу с учетом возможного переполнения uint256
                    if fee_growth_inside0_current >= fee_growth_inside0_last:
                        # Нормальный случай: current >= last, fees накопились
                        fee_growth_delta0 = fee_growth_inside0_current - fee_growth_inside0_last
                    else:
                        # current < last - может быть переполнение uint256
                        # Если разница большая (> 2^255), это переполнение
                        diff = fee_growth_inside0_last - fee_growth_inside0_current
                        HALF_UINT256 = 2**255
                        if diff > HALF_UINT256:
                            # Переполнение: current обернулся, нужно использовать формулу с переполнением
                            fee_growth_delta0 = fee_growth_inside0_current + (MAX_UINT256 - fee_growth_inside0_last + 1)
                            logger.debug(f"[LPManager] Переполнение uint256 для feeGrowth0: last={fee_growth_inside0_last}, current={fee_growth_inside0_current}, delta={fee_growth_delta0}")
                        else:
                            # Маленькая разница - скорее всего fees только что собраны или нет новых fees
                            # Но если tokensOwed = 0, значит fees не были собраны, и нужно проверить, есть ли новые fees
                            # Если разница очень маленькая (< 2^128), это означает, что fees были собраны недавно
                            Q128 = 2 ** 128
                            if diff < Q128:
                                # Очень маленькая разница - fees были собраны недавно, новых fees нет
                                fee_growth_delta0 = 0
                                logger.debug(f"[LPManager] fee_growth_inside0_last > current, diff={diff}, вероятно fees были собраны недавно")
                            else:
                                # Средняя разница - возможно есть новые fees, но нужно проверить переполнение
                                # Используем формулу с переполнением для безопасности
                                fee_growth_delta0 = fee_growth_inside0_current + (MAX_UINT256 - fee_growth_inside0_last + 1)
                                logger.debug(f"[LPManager] fee_growth_inside0_last > current, diff={diff}, используем формулу с переполнением, delta={fee_growth_delta0}")
                    
                    # Аналогично для token1
                    if fee_growth_inside1_current >= fee_growth_inside1_last:
                        fee_growth_delta1 = fee_growth_inside1_current - fee_growth_inside1_last
                    else:
                        diff = fee_growth_inside1_last - fee_growth_inside1_current
                        HALF_UINT256 = 2**255
                        if diff > HALF_UINT256:
                            fee_growth_delta1 = fee_growth_inside1_current + (MAX_UINT256 - fee_growth_inside1_last + 1)
                            logger.debug(f"[LPManager] Переполнение uint256 для feeGrowth1: last={fee_growth_inside1_last}, current={fee_growth_inside1_current}, delta={fee_growth_delta1}")
                        else:
                            Q128 = 2 ** 128
                            if diff < Q128:
                                fee_growth_delta1 = 0
                                logger.debug(f"[LPManager] fee_growth_inside1_last > current, diff={diff}, вероятно fees были собраны недавно")
                            else:
                                fee_growth_delta1 = fee_growth_inside1_current + (MAX_UINT256 - fee_growth_inside1_last + 1)
                                logger.debug(f"[LPManager] fee_growth_inside1_last > current, diff={diff}, используем формулу с переполнением, delta={fee_growth_delta1}")
                    
                    # Проверка на разумные значения (защита от переполнения)
                    # fee_growth_delta не должен быть больше 2^128 (максимальное значение для Q128)
                    max_fee_growth = 2 ** 128
                    if fee_growth_delta0 > max_fee_growth or fee_growth_delta1 > max_fee_growth:
                        logger.warning(f"[LPManager] ⚠️ Подозрительно большое fee_growth_delta: delta0={fee_growth_delta0}, delta1={fee_growth_delta1}. Используем только tokensOwed.")
                        fee_growth_delta0 = 0
                        fee_growth_delta1 = 0
                    
                    # Рассчитываем fees из feeGrowth для каждого токена отдельно
                    # Если delta = 0, fees_from_growth = 0, но tokensOwed все равно должен быть учтен
                    if liquidity > 0:
                        if fee_growth_delta0 > 0:
                            fees_from_growth0_wei = (int(fee_growth_delta0) * int(liquidity)) // Q128
                        else:
                            fees_from_growth0_wei = 0
                        
                        if fee_growth_delta1 > 0:
                            fees_from_growth1_wei = (int(fee_growth_delta1) * int(liquidity)) // Q128
                        else:
                            fees_from_growth1_wei = 0
                    else:
                        fees_from_growth0_wei = 0
                        fees_from_growth1_wei = 0
                    
                    logger.debug(f"[LPManager] fees_from_growth (wei): token0={fees_from_growth0_wei}, token1={fees_from_growth1_wei}")
                    
                    # Конвертируем fees из feeGrowth в обычные единицы
                    if self.is_aster_token0:
                        fees_from_growth_aster = fees_from_growth0_wei / (10 ** aster_decimals)
                        fees_from_growth_usdt = fees_from_growth1_wei / (10 ** usdt_decimals)
                    else:
                        fees_from_growth_aster = fees_from_growth1_wei / (10 ** aster_decimals)
                        fees_from_growth_usdt = fees_from_growth0_wei / (10 ** usdt_decimals)
                    
                    # Общие fees = tokensOwed + fees из feeGrowth
                    aster_fees = tokens_owed_aster + fees_from_growth_aster
                    usdt_fees = tokens_owed_usdt + fees_from_growth_usdt
                    
                    # ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ для диагностики (после всех расчетов)
                    # Вычисляем разницу для диагностики
                    diff0 = abs(fee_growth_inside0_current - fee_growth_inside0_last) if fee_growth_inside0_current >= fee_growth_inside0_last else (MAX_UINT256 - fee_growth_inside0_last + fee_growth_inside0_current)
                    diff1 = abs(fee_growth_inside1_current - fee_growth_inside1_last) if fee_growth_inside1_current >= fee_growth_inside1_last else (MAX_UINT256 - fee_growth_inside1_last + fee_growth_inside1_current)
                    
                    logger.info(f"[LPManager] DEBUG fees calculation для #{token_id}: ")
                    logger.info(f"  feeGrowth0: current={fee_growth_inside0_current}, last={fee_growth_inside0_last}, diff={diff0}, delta={fee_growth_delta0}")
                    logger.info(f"  feeGrowth1: current={fee_growth_inside1_current}, last={fee_growth_inside1_last}, diff={diff1}, delta={fee_growth_delta1}")
                    logger.info(f"  liquidity={liquidity}")
                    logger.info(f"  fees_from_growth: token0_wei={fees_from_growth0_wei}, token1_wei={fees_from_growth1_wei}")
                    logger.info(f"  fees_from_growth: ASTER={fees_from_growth_aster:.6f}, USDT={fees_from_growth_usdt:.6f}")
                    logger.info(f"  tokensOwed: ASTER={tokens_owed_aster:.6f}, USDT={tokens_owed_usdt:.6f}")
                    logger.info(f"  FINAL: aster_fees={aster_fees:.6f}, usdt_fees={usdt_fees:.6f}")
                    
                except Exception as e:
                    logger.warning(f"[LPManager] Ошибка расчета fees через feeGrowth: {e}, используем только tokensOwed", exc_info=True)
                    # Fallback: используем только tokensOwed если расчет feeGrowth не удался
                    aster_fees = tokens_owed_aster
                    usdt_fees = tokens_owed_usdt
                
                # Гарантируем неотрицательные значения
                aster_fees = max(0.0, aster_fees)
                usdt_fees = max(0.0, usdt_fees)
                
                # Логируем с указанием, что это полные fees (tokensOwed + fees_from_feeGrowth)
                logger.info(f"[LPManager] Позиция #{token_id}: Unclaimed fees = {aster_fees:.6f} ASTER + {usdt_fees:.6f} USDT "
                          f"(tokensOwed: {tokens_owed_aster:.6f} ASTER + {tokens_owed_usdt:.6f} USDT, "
                          f"fees_from_growth: {fees_from_growth_aster:.6f} ASTER + {fees_from_growth_usdt:.6f} USDT)")
                
                total_aster_fees += aster_fees
                total_usdt_fees += usdt_fees
            
            # Получаем текущую цену для расчета общей стоимости
            current_price = self._get_current_price()
            
            # Проверка на разумные значения перед расчетом total_usd
            # Гарантируем неотрицательные значения
            total_aster_fees = max(0.0, total_aster_fees)
            total_usdt_fees = max(0.0, total_usdt_fees)
            
            if total_aster_fees > 1_000_000 or total_usdt_fees > 1_000_000:
                logger.error(f"[LPManager] ❌ КРИТИЧЕСКАЯ ОШИБКА: Подозрительно большие fees! "
                           f"aster_fees={total_aster_fees:.2f}, usdt_fees={total_usdt_fees:.2f}")
                return {
                    "aster_fees": 0.0,
                    "usdt_fees": 0.0,
                    "total_usd": 0.0
                }
            
            if current_price <= 0:
                logger.warning(f"[LPManager] Текущая цена некорректна ({current_price}), используем 0 для total_usd")
                total_usd = 0.0
            else:
                total_usd = total_aster_fees * current_price + total_usdt_fees
            
            # Финальная проверка на разумные значения (гарантируем неотрицательное значение)
            total_usd = max(0.0, total_usd)
            
            if total_usd > 1_000_000:
                logger.error(f"[LPManager] ❌ КРИТИЧЕСКАЯ ОШИБКА: Подозрительно большой total_usd={total_usd:.2f}! "
                           f"aster_fees={total_aster_fees:.6f}, usdt_fees={total_usdt_fees:.6f}, price={current_price:.6f}")
                return {
                    "aster_fees": total_aster_fees,
                    "usdt_fees": total_usdt_fees,
                    "total_usd": 0.0  # Возвращаем 0 вместо неправильного значения
                }
            
            return {
                "aster_fees": total_aster_fees,
                "usdt_fees": total_usdt_fees,
                "total_usd": total_usd
            }
            
        except Exception as e:
            logger.error(f"[LPManager] Ошибка получения unclaimed fees: {e}", exc_info=True)
            return {
                "aster_fees": 0.0,
                "usdt_fees": 0.0,
                "total_usd": 0.0
            }
    
    def get_position_fees(self, token_id: int) -> Dict[str, float]:
        """
        Получить полные unclaimed fees для одной позиции (tokensOwed + fees_from_feeGrowth)
        Читает напрямую с контракта и рассчитывает полные fees
        
        Args:
            token_id: ID NFT позиции
            
        Returns:
            {
                "aster_fees": float,  # Комиссии в ASTER
                "usdt_fees": float,   # Комиссии в USDT
                "total_usd": float   # Общая стоимость в USD
            }
        """
        try:
            # Получаем данные позиции напрямую из контракта
            position_data = self.position_manager_contract.functions.positions(token_id).call()
            
            # position_data содержит: (nonce, operator, token0, token1, fee, tickLower, tickUpper, liquidity, 
            # feeGrowthInside0LastX128, feeGrowthInside1LastX128, tokensOwed0, tokensOwed1)
            fee_growth_inside0_last = position_data[8]   # feeGrowthInside0LastX128
            fee_growth_inside1_last = position_data[9]   # feeGrowthInside1LastX128
            tokens_owed0 = position_data[10]  # tokensOwed0 (uint128)
            tokens_owed1 = position_data[11]  # tokensOwed1 (uint128)
            liquidity = position_data[7]
            tick_lower = position_data[5]
            tick_upper = position_data[6]
            
            # ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ сырых данных из контракта
            logger.info(f"[LPManager] get_position_fees #{token_id} - СЫРЫЕ ДАННЫЕ из контракта: "
                       f"tokensOwed0={tokens_owed0}, tokensOwed1={tokens_owed1}, "
                       f"feeGrowth0Last={fee_growth_inside0_last}, feeGrowth1Last={fee_growth_inside1_last}, "
                       f"liquidity={liquidity}")
            
            # Конвертируем из wei в обычные единицы
            aster_decimals = self.aster_token.get("decimals", 18)
            usdt_decimals = self.usdt_token.get("decimals", 18)
            
            # Сначала получаем fees из tokensOwed
            tokens_owed0_decimal = tokens_owed0 / (10 ** (aster_decimals if self.is_aster_token0 else usdt_decimals))
            tokens_owed1_decimal = tokens_owed1 / (10 ** (usdt_decimals if self.is_aster_token0 else aster_decimals))
            
            if self.is_aster_token0:
                tokens_owed_aster = tokens_owed0_decimal
                tokens_owed_usdt = tokens_owed1_decimal
            else:
                tokens_owed_aster = tokens_owed1_decimal
                tokens_owed_usdt = tokens_owed0_decimal
            
            # Рассчитываем fees через feeGrowth (если ликвидность > 0)
            fees_from_growth_aster = 0.0
            fees_from_growth_usdt = 0.0
            
            if liquidity > 0:
                try:
                    self._rate_limit()
                    pool_contract = self.web3.eth.contract(address=self.pool_address, abi=self.POOL_ABI)
                    slot0 = pool_contract.functions.slot0().call()
                    current_tick = slot0[1]
                    
                    self._rate_limit()
                    fee_growth_global0 = pool_contract.functions.feeGrowthGlobal0X128().call()
                    
                    self._rate_limit()
                    fee_growth_global1 = pool_contract.functions.feeGrowthGlobal1X128().call()
                    
                    self._rate_limit()
                    tick_lower_data = pool_contract.functions.ticks(tick_lower).call()
                    
                    self._rate_limit()
                    tick_upper_data = pool_contract.functions.ticks(tick_upper).call()
                    
                    # Рассчитываем feeGrowthInside_current
                    fee_growth_inside0_current, fee_growth_inside1_current = self._get_fee_growth_inside(
                        tick_lower=tick_lower,
                        tick_upper=tick_upper,
                        current_tick=current_tick,
                        fee_growth_global0=fee_growth_global0,
                        fee_growth_global1=fee_growth_global1,
                        tick_lower_data=tick_lower_data,
                        tick_upper_data=tick_upper_data
                    )
                    
                    Q128 = 2 ** 128
                    MAX_UINT256 = 2**256 - 1
                    
                    # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Правильный расчет fee_growth_delta с учетом переполнения
                    # Рассчитываем разницу с учетом возможного переполнения uint256
                    if fee_growth_inside0_current >= fee_growth_inside0_last:
                        # Нормальный случай: current >= last, fees накопились
                        fee_growth_delta0 = fee_growth_inside0_current - fee_growth_inside0_last
                    else:
                        # current < last - может быть переполнение uint256
                        diff = fee_growth_inside0_last - fee_growth_inside0_current
                        HALF_UINT256 = 2**255
                        if diff > HALF_UINT256:
                            # Переполнение: current обернулся, нужно использовать формулу с переполнением
                            fee_growth_delta0 = fee_growth_inside0_current + (MAX_UINT256 - fee_growth_inside0_last + 1)
                        else:
                            # Маленькая разница - скорее всего fees только что собраны или нет новых fees
                            Q128 = 2 ** 128
                            if diff < Q128:
                                # Очень маленькая разница - fees были собраны недавно, новых fees нет
                                fee_growth_delta0 = 0
                            else:
                                # Средняя разница - возможно есть новые fees, но нужно проверить переполнение
                                fee_growth_delta0 = fee_growth_inside0_current + (MAX_UINT256 - fee_growth_inside0_last + 1)
                    
                    # Аналогично для token1
                    if fee_growth_inside1_current >= fee_growth_inside1_last:
                        fee_growth_delta1 = fee_growth_inside1_current - fee_growth_inside1_last
                    else:
                        diff = fee_growth_inside1_last - fee_growth_inside1_current
                        HALF_UINT256 = 2**255
                        if diff > HALF_UINT256:
                            fee_growth_delta1 = fee_growth_inside1_current + (MAX_UINT256 - fee_growth_inside1_last + 1)
                        else:
                            Q128 = 2 ** 128
                            if diff < Q128:
                                fee_growth_delta1 = 0
                            else:
                                fee_growth_delta1 = fee_growth_inside1_current + (MAX_UINT256 - fee_growth_inside1_last + 1)
                    
                    # Рассчитываем fees из feeGrowth
                    if fee_growth_delta0 > 0:
                        fees_from_growth0_wei = (int(fee_growth_delta0) * int(liquidity)) // Q128
                    else:
                        fees_from_growth0_wei = 0
                    
                    if fee_growth_delta1 > 0:
                        fees_from_growth1_wei = (int(fee_growth_delta1) * int(liquidity)) // Q128
                    else:
                        fees_from_growth1_wei = 0
                    
                    # Конвертируем fees из feeGrowth в обычные единицы
                    if self.is_aster_token0:
                        fees_from_growth_aster = fees_from_growth0_wei / (10 ** aster_decimals)
                        fees_from_growth_usdt = fees_from_growth1_wei / (10 ** usdt_decimals)
                    else:
                        fees_from_growth_aster = fees_from_growth1_wei / (10 ** aster_decimals)
                        fees_from_growth_usdt = fees_from_growth0_wei / (10 ** usdt_decimals)
                        
                except Exception as e:
                    logger.debug(f"[LPManager] Ошибка расчета fees через feeGrowth для позиции #{token_id}: {e}, используем только tokensOwed")
            
            # Полные fees = tokensOwed + fees из feeGrowth
            aster_fees = tokens_owed_aster + fees_from_growth_aster
            usdt_fees = tokens_owed_usdt + fees_from_growth_usdt
            
            # ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ для диагностики
            logger.info(f"[LPManager] get_position_fees для #{token_id}: "
                       f"tokensOwed: ASTER={tokens_owed_aster:.6f}, USDT={tokens_owed_usdt:.6f}, "
                       f"fees_from_growth: ASTER={fees_from_growth_aster:.6f}, USDT={fees_from_growth_usdt:.6f}, "
                       f"FINAL: ASTER={aster_fees:.6f}, USDT={usdt_fees:.6f}")
            
            # Гарантируем неотрицательные значения
            aster_fees = max(0.0, aster_fees)
            usdt_fees = max(0.0, usdt_fees)
            
            # Получаем текущую цену для расчета total_usd
            current_price = self._get_current_price()
            if current_price <= 0:
                total_usd = 0.0
            else:
                total_usd = aster_fees * current_price + usdt_fees
            
            return {
                "aster_fees": aster_fees,
                "usdt_fees": usdt_fees,
                "total_usd": max(0.0, total_usd)
            }
            
        except Exception as e:
            logger.error(f"[LPManager] Ошибка получения fees для позиции #{token_id}: {e}", exc_info=True)
            return {
                "aster_fees": 0.0,
                "usdt_fees": 0.0,
                "total_usd": 0.0
            }
    
    def get_pool_ratio(self) -> Tuple[float, float]:
        """
        Получить текущее соотношение токенов в пуле для равной LP позиции
        Возвращает (aster_ratio, usdt_ratio) где сумма = 1.0
        """
        try:
            current_price = self._get_current_price()
            
            # Для равной LP позиции нужно: aster_amount * price = usdt_amount
            # Или: usdt_amount / aster_amount = price
            # Для равного соотношения: aster_ratio = 1 / (1 + price), usdt_ratio = price / (1 + price)
            
            if self.is_aster_token0:
                # price = USDT/ASTER, для равного соотношения нужно price * aster = usdt
                aster_ratio = 1.0 / (1.0 + current_price)
                usdt_ratio = current_price / (1.0 + current_price)
            else:
                # price = ASTER/USDT, для равного соотношения нужно aster = price * usdt
                usdt_ratio = 1.0 / (1.0 + current_price)
                aster_ratio = current_price / (1.0 + current_price)
            
            logger.info(f"[LPManager] Соотношение пула для равной LP: ASTER={aster_ratio:.4f}, USDT={usdt_ratio:.4f}, цена={current_price:.6f}")
            return aster_ratio, usdt_ratio
            
        except Exception as e:
            logger.error(f"[LPManager] Ошибка получения соотношения пула: {e}")
            # Возвращаем равное соотношение по умолчанию
            return 0.5, 0.5
    
    def swap_tokens(self, token_in_address: str, token_out_address: str, amount_in: float, 
                   amount_out_min: float) -> Dict[str, Any]:
        """
        Обмен токенов через PancakeSwap V3 Router (оптимизировано для минимальных комиссий и проскальзывания)
        
        Args:
            token_in_address: Адрес токена для продажи
            token_out_address: Адрес токена для покупки
            amount_in: Количество токена для продажи
            amount_out_min: Минимальное количество токена для покупки (slippage protection)
        
        Returns:
            Dict с результатом транзакции
        """
        try:
            # Используем V3 Router для прямых свапов через V3 пул (0.05% комиссия вместо 0.25% на V2)
            v3_router_address = self.router_address  # PancakeSwap V3 Router
            
            # V3 Router ABI для exactInputSingle
            V3_ROUTER_ABI = [
                {
                    "inputs": [
                        {
                            "components": [
                                {"name": "tokenIn", "type": "address"},
                                {"name": "tokenOut", "type": "address"},
                                {"name": "fee", "type": "uint24"},
                                {"name": "recipient", "type": "address"},
                                {"name": "deadline", "type": "uint256"},
                                {"name": "amountIn", "type": "uint256"},
                                {"name": "amountOutMinimum", "type": "uint256"},
                                {"name": "sqrtPriceLimitX96", "type": "uint160"}
                            ],
                            "name": "params",
                            "type": "tuple"
                        }
                    ],
                    "name": "exactInputSingle",
                    "outputs": [{"name": "amountOut", "type": "uint256"}],
                    "stateMutability": "payable",
                    "type": "function"
                }
            ]
            
            v3_router = self.web3.eth.contract(
                address=Web3.to_checksum_address(v3_router_address),
                abi=V3_ROUTER_ABI
            )
            
            # Получаем decimals токенов
            token_in_decimals = self.aster_token["decimals"] if token_in_address.lower() == self.aster_token["address"].lower() else self.usdt_token["decimals"]
            token_out_decimals = self.aster_token["decimals"] if token_out_address.lower() == self.aster_token["address"].lower() else self.usdt_token["decimals"]
            
            # КРИТИЧЕСКОЕ: amount_in приходит как float, поэтому всегда квантуем через баланс в wei,
            # иначе можно получить rounding-ошибки и неожиданные ревёрты.
            token_in_contract = self.web3.eth.contract(
                address=Web3.to_checksum_address(token_in_address),
                abi=self.ERC20_ABI
            )
            token_out_contract = self.web3.eth.contract(
                address=Web3.to_checksum_address(token_out_address),
                abi=self.ERC20_ABI
            )

            balance_in_wei = int(token_in_contract.functions.balanceOf(self.account_address).call())
            amount_in_wei_raw = int(amount_in * (10 ** token_in_decimals))
            amount_in_wei = min(amount_in_wei_raw, balance_in_wei)
            amount_out_min_wei_base = int(amount_out_min * (10 ** token_out_decimals))
            
            # Утверждаем токен для V3 router
            allowance = token_in_contract.functions.allowance(
                self.account_address, v3_router_address
            ).call()

            if allowance < amount_in_wei:
                logger.info(f"[LPManager] Утверждение токена для V3 Router: amount={amount_in_wei}")
                approve_tx = token_in_contract.functions.approve(
                    v3_router_address, 2**256 - 1
                ).build_transaction({
                    'from': self.account_address,
                    'nonce': self.web3.eth.get_transaction_count(self.account_address),
                    'gas': 120000,
                    'gasPrice': self.web3.eth.gas_price
                })
                signed_approve = self.account.sign_transaction(approve_tx)
                raw_approve = getattr(signed_approve, 'raw_transaction', getattr(signed_approve, 'rawTransaction', None))
                if raw_approve is None:
                    raise ValueError("Не удалось получить raw transaction")
                approve_hash = self.web3.eth.send_raw_transaction(raw_approve)
                approve_receipt = self.web3.eth.wait_for_transaction_receipt(approve_hash, timeout=180)
                if approve_receipt.status != 1:
                    raise ValueError(f"approve не прошёл (status={approve_receipt.status}, tx={approve_hash.hex()})")
                logger.info(f"[LPManager] Токен утвержден для V3 Router: {approve_hash.hex()}")
            
            deadline = self.web3.eth.get_block('latest')['timestamp'] + 1800  # 30 минут
            
            # Получаем fee tier из конфига (500 = 0.05%)
            fee_tier = self.dex_config.get("fee_tier", 500)
            
            # Используем amountOutMin напрямую (уже рассчитан с учетом slippage)
            # sqrtPriceLimitX96 = 0 означает отсутствие ограничения на цену
            sqrt_price_limit = 0
            
            # Ретраи: если своп ревертится (часто из-за слишком высокого amountOutMinimum или проскальзывания),
            # пробуем уменьшить amountOutMinimum и/или уменьшить amountIn.
            # ОПТИМИЗИРОВАНО: меньше попыток и более агрессивные шаги для экономии газа
            max_attempts = int(self.config.get("swap_max_attempts", 3))  # Уменьшено с 4 до 3
            # Дополнительное снижение minOut по попыткам (0%, 1%, 2%) - оптимизировано
            min_out_discount_steps = self.config.get("swap_min_out_discount_steps", [0.0, 0.01, 0.02])
            # Деление amountIn по попыткам (1.0, 0.8, 0.6) - оптимизировано
            amount_in_factor_steps = self.config.get("swap_amount_in_factor_steps", [1.0, 0.8, 0.6])

            last_err = None
            for attempt in range(max_attempts):
                discount = float(min_out_discount_steps[min(attempt, len(min_out_discount_steps) - 1)])
                in_factor = float(amount_in_factor_steps[min(attempt, len(amount_in_factor_steps) - 1)])

                attempt_amount_in_wei = int(amount_in_wei * in_factor)
                if attempt_amount_in_wei <= 0:
                    break

                amount_out_min_wei = int(amount_out_min_wei_base * (1.0 - discount))

                logger.info(
                    f"[LPManager] V3 Swap attempt {attempt+1}/{max_attempts}: "
                    f"amountIn={attempt_amount_in_wei}, amountOutMin={amount_out_min_wei}, "
                    f"fee={fee_tier}, discount={discount*100:.1f}%, in_factor={in_factor:.2f}"
                )

                swap_params = (
                    Web3.to_checksum_address(token_in_address),  # tokenIn
                    Web3.to_checksum_address(token_out_address),  # tokenOut
                    fee_tier,  # fee
                    self.account_address,  # recipient
                    deadline,  # deadline
                    attempt_amount_in_wei,  # amountIn
                    amount_out_min_wei,  # amountOutMinimum
                    sqrt_price_limit  # sqrtPriceLimitX96
                )

                # ОПТИМИЗИРОВАНО: уменьшен gas limit для экономии
                tx = v3_router.functions.exactInputSingle(swap_params).build_transaction({
                    'from': self.account_address,
                    'nonce': self.web3.eth.get_transaction_count(self.account_address),
                    'gas': int(self.config.get("swap_gas_limit", 300000)),  # Уменьшено с 420000 до 300000
                    'gasPrice': self.web3.eth.gas_price,
                    'value': 0
                })

                # ФИНАНСОВЫЙ УЧЁТ: Сохраняем баланс ДО свапа для расчета slippage
                balance_before_swap = None
                try:
                    balance_before_swap = token_out_contract.functions.balanceOf(self.account_address).call()
                except Exception as e:
                    logger.debug(f"[LPManager] Не удалось получить баланс до свапа: {e}")
                
                signed_tx = self.account.sign_transaction(tx)
                raw_tx = getattr(signed_tx, 'raw_transaction', getattr(signed_tx, 'rawTransaction', None))
                if raw_tx is None:
                    raise ValueError("Не удалось получить raw transaction")

                tx_hash = self.web3.eth.send_raw_transaction(raw_tx)
                logger.info(f"[LPManager] V3 Swap транзакция отправлена: {tx_hash.hex()}")

                receipt = self.web3.eth.wait_for_transaction_receipt(tx_hash, timeout=300)
                if receipt.status == 1:
                    # Логируем комиссию и проскальзывание
                    gas_used = receipt.gasUsed
                    gas_price_wei = receipt.effectiveGasPrice if hasattr(receipt, 'effectiveGasPrice') else tx.get('gasPrice', self.web3.eth.gas_price)
                    gas_price_gwei = gas_price_wei / 1e9
                    fee_bnb = (gas_used * gas_price_wei) / 1e18
                    # НОВОЕ: Используем BNB price oracle вместо хардкода
                    bnb_usd_price = self._bnb_price_oracle.get_bnb_usd_price() if self._bnb_price_oracle else 600.0
                    fee_usd = fee_bnb * bnb_usd_price
                    
                    # Рассчитываем проскальзывание (если возможно)
                    amount_out_actual = None
                    expected_out = None
                    slippage_pct = 0.0
                    try:
                        if balance_before_swap is not None:
                            # Получаем баланс ПОСЛЕ транзакции
                            balance_after_swap = token_out_contract.functions.balanceOf(self.account_address).call()
                            amount_out_actual_raw = balance_after_swap - balance_before_swap
                            amount_out_actual = amount_out_actual_raw / (10 ** token_out_decimals)
                            
                            # Получаем текущую цену для расчета ожидаемого выхода
                            current_price = self._get_current_price()
                            if current_price > 0:
                                aster_address = Web3.to_checksum_address(self.aster_token["address"])
                                amount_in_decimal = attempt_amount_in_wei / (10 ** token_in_decimals)
                                
                                if token_in_address.lower() == aster_address.lower():
                                    # ASTER -> USDT: expected = amount_in * price
                                    expected_out = amount_in_decimal * current_price
                                else:
                                    # USDT -> ASTER: expected = amount_in / price
                                    expected_out = amount_in_decimal / current_price
                                
                                if expected_out > 0:
                                    slippage_pct = abs((amount_out_actual - expected_out) / expected_out * 100)
                                else:
                                    slippage_pct = 0.0
                        else:
                            # Fallback: используем amount_out_min для приблизительного расчета
                            amount_out_actual = amount_out_min_wei / (10 ** token_out_decimals)
                            slippage_pct = 0.0  # Не можем точно рассчитать без баланса до/после
                    except Exception as e:
                        logger.debug(f"[LPManager] Не удалось рассчитать проскальзывание: {e}")
                        slippage_pct = 0.0
                    
                    logger.info(f"[LPManager] ✅ V3 Swap успешен! TX: {tx_hash.hex()}")
                    logger.info(f"[LPManager] 💰 Комиссия: {gas_used:,} gas × {gas_price_gwei:.2f} gwei = {fee_bnb:.6f} BNB (~${fee_usd:.4f} USD)")
                    if slippage_pct > 0:
                        logger.info(f"[LPManager] 📉 Проскальзывание: {slippage_pct:.3f}%")
                    
                    # ФИНАНСОВЫЙ УЧЁТ: Записываем gas cost в Ledger с bnb_usd_price
                    try:
                        if hasattr(self, '_financial_ledger_callback') and self._financial_ledger_callback:
                            from financial_ledger import TransactionType
                            self._financial_ledger_callback(
                                TransactionType.GAS_COST,
                                -fee_usd,  # Отрицательное (затрата)
                                f"Gas cost for PancakeSwap swap: {tx_hash.hex()}",
                                metadata={
                                    "gas_used": gas_used,
                                    "gas_price": gas_price_wei,
                                    "gas_bnb": fee_bnb,
                                    "bnb_usd": bnb_usd_price,
                                    "tx_hash": tx_hash.hex(),
                                    "chain": "BSC",
                                    "action": "swap"
                                }
                            )
                    except Exception as gas_error:
                        logger.debug(f"[LPManager] Ошибка записи gas cost: {gas_error}")
                    
                    # НОВОЕ: Разложение swap costs через PancakeQuoter
                    try:
                        if (self._pancake_quoter and amount_out_actual is not None and 
                            expected_out is not None and balance_before_swap is not None):
                            from financial_ledger import TransactionType
                            
                            # Вычисляем oracle_out (ожидаемый выход по oracle цене)
                            oracle_out_decimal = expected_out
                            oracle_out_wei = int(oracle_out_decimal * (10 ** token_out_decimals))
                            
                            # actual_out уже вычислен
                            amount_out_actual_wei = int(amount_out_actual * (10 ** token_out_decimals))
                            
                            # Получаем fee tier
                            fee_tier = self.dex_config.get("fee_tier", 500)
                            
                            # Разложение через Quoter
                            decomposition = self._pancake_quoter.decompose_swap_loss(
                                token_in=token_in_address,
                                token_out=token_out_address,
                                fee=fee_tier,
                                amount_in=attempt_amount_in_wei,
                                oracle_out=oracle_out_wei,
                                actual_out=amount_out_actual_wei,
                                token_out_decimals=token_out_decimals
                            )
                            
                            # Конвертируем в USD
                            current_price_for_usd = self._get_current_price()
                            aster_address_for_usd = Web3.to_checksum_address(self.aster_token["address"])
                            
                            # Определяем цену выходного токена в USD
                            if token_out_address.lower() == aster_address_for_usd.lower():
                                # Выходной токен = ASTER
                                token_out_price_usd = current_price_for_usd
                            else:
                                # Выходной токен = USDT
                                token_out_price_usd = 1.0
                            
                            # Конвертируем потери в USD
                            impact_fee_loss_usd = (decomposition["impact_fee_loss"] / (10 ** token_out_decimals)) * token_out_price_usd
                            exec_slippage_loss_usd = (decomposition["exec_slippage_loss"] / (10 ** token_out_decimals)) * token_out_price_usd
                            total_loss_usd = (decomposition["total_loss"] / (10 ** token_out_decimals)) * token_out_price_usd
                            
                            # Notional в USD
                            amount_in_decimal_for_notional = attempt_amount_in_wei / (10 ** token_in_decimals)
                            if token_in_address.lower() == aster_address_for_usd.lower():
                                notional_usd = amount_in_decimal_for_notional * current_price_for_usd
                            else:
                                notional_usd = amount_in_decimal_for_notional  # USDT
                            
                            # Записываем разложенные затраты в ledger
                            if decomposition["data_source"] == "quoter" and impact_fee_loss_usd > 0.001:
                                # Impact + fee loss
                                self._financial_ledger_callback(
                                    TransactionType.DEX_IMPACT_FEE_COST,
                                    -impact_fee_loss_usd,
                                    f"DEX swap impact+fee: {tx_hash.hex()}",
                                    metadata={
                                        "tx_hash": tx_hash.hex(),
                                        "notional_usd": notional_usd,
                                        "data_source": "quoter",
                                        "token_in": "ASTER" if token_in_address.lower() == aster_address_for_usd.lower() else "USDT",
                                        "token_out": "USDT" if token_in_address.lower() == aster_address_for_usd.lower() else "ASTER"
                                    }
                                )
                            
                            if decomposition["data_source"] == "quoter" and exec_slippage_loss_usd > 0.001:
                                # Execution slippage loss
                                self._financial_ledger_callback(
                                    TransactionType.DEX_EXECUTION_SLIPPAGE,
                                    -exec_slippage_loss_usd,
                                    f"DEX swap execution slippage: {tx_hash.hex()}",
                                    metadata={
                                        "tx_hash": tx_hash.hex(),
                                        "notional_usd": notional_usd,
                                        "data_source": "quoter",
                                        "expected_out": expected_out,
                                        "actual_out": amount_out_actual
                                    }
                                )
                            
                            # Для совместимости записываем total loss (если не разложено)
                            if decomposition["data_source"] != "quoter" and total_loss_usd > 0.001:
                                self._financial_ledger_callback(
                                    TransactionType.DEX_TOTAL_SWAP_LOSS,
                                    -total_loss_usd,
                                    f"DEX swap total loss: {tx_hash.hex()}",
                                    metadata={
                                        "tx_hash": tx_hash.hex(),
                                        "notional_usd": notional_usd,
                                        "data_source": "oracle_vs_actual"
                                    }
                                )
                            
                            logger.debug(
                                f"[LPManager] Swap cost decomposition: "
                                f"impact+fee=${impact_fee_loss_usd:.4f}, "
                                f"exec_slippage=${exec_slippage_loss_usd:.4f}, "
                                f"total=${total_loss_usd:.4f}, "
                                f"source={decomposition['data_source']}"
                            )
                    except Exception as decomposition_error:
                        logger.debug(f"[LPManager] Ошибка разложения swap costs: {decomposition_error}")
                    
                    # ФИНАНСОВЫЙ УЧЁТ: Записываем slippage для PancakeSwap
                    try:
                        if slippage_pct > 0 and amount_out_actual is not None and expected_out is not None and hasattr(self, '_financial_ledger_callback') and self._financial_ledger_callback:
                            from financial_ledger import TransactionType
                            # Рассчитываем slippage loss в USD
                            # Если swap ASTER -> USDT: slippage_loss = (expected_out - actual_out) в USDT
                            # Если swap USDT -> ASTER: slippage_loss = (expected_out - actual_out) * price в USDT
                            current_price_calc = self._get_current_price()
                            if current_price_calc > 0:
                                aster_address_calc = Web3.to_checksum_address(self.aster_token["address"])
                                slippage_loss_usd = 0.0
                                
                                if token_in_address.lower() == aster_address_calc.lower():
                                    # ASTER -> USDT: slippage_loss уже в USDT
                                    # Если получили меньше, чем ожидалось - это loss
                                    slippage_loss_usd = abs(expected_out - amount_out_actual) if expected_out > amount_out_actual else 0.0
                                else:
                                    # USDT -> ASTER: конвертируем в USDT
                                    # Если получили меньше ASTER, чем ожидалось - конвертируем в USDT
                                    slippage_loss_aster = abs(expected_out - amount_out_actual) if expected_out > amount_out_actual else 0.0
                                    slippage_loss_usd = slippage_loss_aster * current_price_calc
                                
                                # Записываем только если loss > 0.01 USD
                                if slippage_loss_usd > 0.01:
                                    self._financial_ledger_callback(
                                        TransactionType.SLIPPAGE_PANCAKE,
                                        -slippage_loss_usd,  # Отрицательное (затрата)
                                        f"Slippage loss on PancakeSwap swap: {tx_hash.hex()}",
                                        metadata={
                                            "slippage_pct": slippage_pct,
                                            "amount_in": attempt_amount_in_wei / (10 ** token_in_decimals),
                                            "expected_out": expected_out,
                                            "actual_out": amount_out_actual,
                                            "tx_hash": tx_hash.hex(),
                                            "token_in": "ASTER" if token_in_address.lower() == aster_address_calc.lower() else "USDT",
                                            "token_out": "USDT" if token_in_address.lower() == aster_address_calc.lower() else "ASTER"
                                        }
                                    )
                                    logger.debug(f"[LPManager] 📉 Slippage записан: {slippage_loss_usd:.4f} USD ({slippage_pct:.3f}%)")
                    except Exception as slippage_error:
                        logger.debug(f"[LPManager] Ошибка записи slippage: {slippage_error}")
                    
                    return {
                        "status": "success",
                        "tx_hash": tx_hash.hex(),
                        "amount_in": attempt_amount_in_wei / (10 ** token_in_decimals),
                        "amount_out_min": amount_out_min_wei / (10 ** token_out_decimals),
                        "attempt": attempt + 1,
                        "gas_used": gas_used,
                        "gas_price": gas_price_wei,
                        "fee_usd": fee_usd,
                        "slippage_pct": slippage_pct
                    }

                # Получаем revert reason для диагностики
                revert_reason = "Unknown"
                try:
                    # Пытаемся получить revert reason через call (симуляция транзакции)
                    try:
                        call_result = v3_router.functions.exactInputSingle(swap_params).call()
                        revert_reason = "Transaction reverted but call succeeded (unexpected)"
                    except Exception as e:
                        error_str = str(e)
                        if "execution reverted:" in error_str:
                            revert_reason = error_str.split("execution reverted:")[-1].strip()
                            # Пытаемся декодировать hex reason
                            if revert_reason.startswith("0x"):
                                try:
                                    # Известные селекторы ошибок
                                    if revert_reason.startswith("0x82b42900"):  # STF (Send Token Failed)
                                        revert_reason = "STF (Send Token Failed) - возможно недостаточный баланс или allowance"
                                    elif revert_reason.startswith("0x4e6b372e"):  # Price slippage check
                                        revert_reason = "Price slippage check failed - слишком большое проскальзывание"
                                    elif revert_reason.startswith("0x"):
                                        revert_reason = f"Revert reason (hex): {revert_reason[:20]}..."
                                except:
                                    pass
                        else:
                            revert_reason = error_str[:200]  # Ограничиваем длину
                except Exception as e2:
                    revert_reason = f"Failed to get revert reason: {str(e2)[:100]}"
                
                last_err = f"V3 Swap транзакция не прошла (status: {receipt.status}, tx: {tx_hash.hex()}, reason: {revert_reason})"
                logger.error(f"[LPManager] ❌ {last_err}")
                logger.error(f"[LPManager] Детали попытки: amountIn={attempt_amount_in_wei}, amountOutMin={amount_out_min_wei}, "
                           f"discount={discount*100:.1f}%, in_factor={in_factor:.2f}")

            return {
                "status": "error",
                "message": last_err or "V3 Swap не выполнен (неизвестная ошибка)"
            }
                
        except Exception as e:
            logger.error(f"[LPManager] Ошибка V3 swap: {e}", exc_info=True)
            return {
                "status": "error",
                "message": str(e)
            }
    
    def increase_position_liquidity(self, token_id: int) -> Dict[str, Any]:
        """Увеличить ликвидность существующей позиции, используя весь доступный баланс"""
        try:
            logger.info(f"[LPManager] Увеличение ликвидности позиции #{token_id} с использованием всего баланса...")
            
            # Получаем данные существующей позиции
            position_data = self.position_manager_contract.functions.positions(token_id).call()
            tick_lower = position_data[5]
            tick_upper = position_data[6]
            existing_liquidity = position_data[7]
            
            # Получаем балансы
            balances = self.get_balances(force_refresh=True)
            current_price = self._get_current_price()
            
            # В V3 соотношение токенов зависит от диапазона тиков позиции
            aster_ratio_usd, usdt_ratio_usd = self._get_range_usd_ratio(tick_lower, tick_upper, current_price)
            logger.info(f"[LPManager] Range-ratio (USD) для диапазона: ASTER={aster_ratio_usd:.4f}, USDT={usdt_ratio_usd:.4f}")
            
            # Рассчитываем количество для LP
            if self.is_aster_token0:
                aster_amount = balances.token0
                usdt_amount = balances.token1
            else:
                aster_amount = balances.token1
                usdt_amount = balances.token0
            
            logger.info(f"[LPManager] Текущие балансы: ASTER={aster_amount:.6f}, USDT={usdt_amount:.6f}")
            
            if aster_amount <= 0 and usdt_amount <= 0:
                return {
                    "status": "error",
                    "message": "Нет баланса токенов для увеличения позиции"
                }
            
            # Рассчитываем общую стоимость в USD
            total_value_usd = aster_amount * current_price + usdt_amount
            
            # Рассчитываем нужные количества под range-ratio
            needed_aster = (total_value_usd * aster_ratio_usd / current_price) if current_price > 0 else 0
            needed_usdt = total_value_usd * usdt_ratio_usd
            
            logger.info(f"[LPManager] Нужные количества для LP (из всего баланса): ASTER={needed_aster:.6f}, USDT={needed_usdt:.6f}")
            
            # Определяем, какой токен нужно свапнуть
            aster_address = Web3.to_checksum_address(self.aster_token["address"])
            usdt_address = Web3.to_checksum_address(self.usdt_token["address"])
            
            # Выполняем swap чтобы привести балансы к нужному соотношению
            if aster_amount < needed_aster * 0.99:  # Нужно больше ASTER, избыток USDT
                excess_usdt = usdt_amount - needed_usdt
                if excess_usdt > 0.01:
                    logger.info(f"[LPManager] Свап USDT -> ASTER: {excess_usdt:.6f} USDT (избыток)")
                    expected_aster = excess_usdt / current_price
                    swap_slippage = self.config.get("swap_slippage_tolerance", 0.003)  # 0.3% оптимизировано
                    min_aster_out = expected_aster * (1 - swap_slippage)
                    
                    swap_result = self.swap_tokens(
                        token_in_address=usdt_address,
                        token_out_address=aster_address,
                        amount_in=excess_usdt,
                        amount_out_min=min_aster_out
                    )
                    
                    if swap_result.get("status") == "success":
                        balances = self.get_balances(force_refresh=True)
                        if self.is_aster_token0:
                            aster_amount = balances.token0
                            usdt_amount = balances.token1
                        else:
                            aster_amount = balances.token1
                            usdt_amount = balances.token0
                        logger.info(f"[LPManager] Балансы после swap: ASTER={aster_amount:.6f}, USDT={usdt_amount:.6f}")
            
            elif usdt_amount < needed_usdt * 0.99:  # Нужно больше USDT, избыток ASTER
                excess_aster = aster_amount - needed_aster
                if excess_aster > 0.01:
                    logger.info(f"[LPManager] Свап ASTER -> USDT: {excess_aster:.6f} ASTER (избыток)")
                    expected_usdt = excess_aster * current_price
                    swap_slippage = self.config.get("swap_slippage_tolerance", 0.003)  # 0.3% оптимизировано
                    min_usdt_out = expected_usdt * (1 - swap_slippage)
                    
                    swap_result = self.swap_tokens(
                        token_in_address=aster_address,
                        token_out_address=usdt_address,
                        amount_in=excess_aster,
                        amount_out_min=min_usdt_out
                    )
                    
                    if swap_result.get("status") == "success":
                        balances = self.get_balances(force_refresh=True)
                        if self.is_aster_token0:
                            aster_amount = balances.token0
                            usdt_amount = balances.token1
                        else:
                            aster_amount = balances.token1
                            usdt_amount = balances.token0
                        logger.info(f"[LPManager] Балансы после swap: ASTER={aster_amount:.6f}, USDT={usdt_amount:.6f}")
            
            # Используем ВЕСЬ доступный баланс
            logger.info(f"[LPManager] Используем ВЕСЬ баланс для увеличения позиции: ASTER={aster_amount:.6f}, USDT={usdt_amount:.6f}")
            
            if aster_amount <= 0 or usdt_amount <= 0:
                return {
                    "status": "error",
                    "message": "Недостаточно баланса для увеличения позиции"
                }
            
            # КРИТИЧЕСКОЕ: берём баланс в wei напрямую из контрактов, а не через float.
            # Иначе из-за округления можно получить amountDesired чуть больше реального баланса -> STF.
            aster_address = Web3.to_checksum_address(self.aster_token["address"])
            usdt_address = Web3.to_checksum_address(self.usdt_token["address"])
            aster_contract = self.web3.eth.contract(address=aster_address, abi=self.ERC20_ABI)
            usdt_contract = self.web3.eth.contract(address=usdt_address, abi=self.ERC20_ABI)
            aster_balance_wei = int(aster_contract.functions.balanceOf(self.account_address).call())
            usdt_balance_wei = int(usdt_contract.functions.balanceOf(self.account_address).call())

            # Небольшой safe margin, чтобы не ловить гонки/округления между чтением и отправкой транзакции
            safe_margin_wei = int(self.config.get("balance_safe_margin_wei", 10))
            aster_amount_wei = max(aster_balance_wei - safe_margin_wei, 0)
            usdt_amount_wei = max(usdt_balance_wei - safe_margin_wei, 0)
            
            # Подготавливаем параметры для increaseLiquidity
            if self.is_aster_token0:
                amount0_desired = aster_amount_wei
                amount1_desired = usdt_amount_wei
            else:
                amount0_desired = usdt_amount_wei
                amount1_desired = aster_amount_wei

            logger.info(
                f"[LPManager] (safe) balances wei: ASTER={aster_balance_wei}, USDT={usdt_balance_wei}, "
                f"desired wei: amount0={amount0_desired}, amount1={amount1_desired}, safe_margin={safe_margin_wei}"
            )
            
            # Минимальные количества (slippage protection)
            # ВАЖНО: Для increaseLiquidity используем 0, так как контракт сам определит
            # оптимальные количества на основе тиков позиции и текущей цены
            # Реально используется будет только часть каждого токена
            amount0_min = 0  # Без ограничения - контракт сам рассчитает
            amount1_min = 0  # Без ограничения - контракт сам рассчитает
            
            logger.info(f"[LPManager] increaseLiquidity params: tokenId={token_id}, "
                       f"amount0Desired={amount0_desired}, amount1Desired={amount1_desired}, "
                       f"amount0Min={amount0_min}, amount1Min={amount1_min}")
            
            deadline = self.web3.eth.get_block('latest')['timestamp'] + 1800
            
            # Утверждаем токены
            self._approve_tokens(
                Web3.to_checksum_address(self.aster_token["address"]),
                Web3.to_checksum_address(self.usdt_token["address"])
            )
            
            # Строим транзакцию increaseLiquidity
            # ВАЖНО: Используем tuple вместо dict, так как web3.py может требовать такой формат
            increase_params = (
                token_id,
                amount0_desired,
                amount1_desired,
                amount0_min,
                amount1_min,
                deadline
            )
            
            function = self.position_manager_contract.functions.increaseLiquidity(increase_params)
            tx = function.build_transaction({
                'from': self.account_address,
                'nonce': self.web3.eth.get_transaction_count(self.account_address),
                'gas': 800000,
                'gasPrice': self.web3.eth.gas_price
            })
            
            # Подписываем и отправляем
            signed_tx = self.account.sign_transaction(tx)
            raw_tx = getattr(signed_tx, 'raw_transaction', getattr(signed_tx, 'rawTransaction', None))
            if raw_tx is None:
                raise ValueError("Не удалось получить raw transaction")
            tx_hash = self.web3.eth.send_raw_transaction(raw_tx)
            
            logger.info(f"[LPManager] Транзакция увеличения ликвидности отправлена: {tx_hash.hex()}")
            
            # Ждем подтверждения
            receipt = self.web3.eth.wait_for_transaction_receipt(tx_hash, timeout=300)
            
            if receipt.status == 1:
                # Логируем комиссию за транзакцию
                gas_used = receipt.gasUsed
                gas_price_wei = receipt.effectiveGasPrice if hasattr(receipt, 'effectiveGasPrice') else tx.get('gasPrice', self.web3.eth.gas_price)
                gas_price_gwei = gas_price_wei / 1e9
                fee_bnb = (gas_used * gas_price_wei) / 1e18
                # НОВОЕ: Используем BNB price oracle вместо хардкода
                bnb_usd_price = self._bnb_price_oracle.get_bnb_usd_price() if self._bnb_price_oracle else 600.0
                fee_usd = fee_bnb * bnb_usd_price
                
                logger.info(f"[LPManager] ✅ Ликвидность позиции #{token_id} успешно увеличена! TX: {tx_hash.hex()}")
                logger.info(f"[LPManager] 💰 Комиссия: {gas_used:,} gas × {gas_price_gwei:.2f} gwei = {fee_bnb:.6f} BNB (~${fee_usd:.4f} USD)")
                
                # ФИНАНСОВЫЙ УЧЁТ: Записываем gas cost в Ledger
                try:
                    if hasattr(self, '_financial_ledger_callback') and self._financial_ledger_callback:
                        from financial_ledger import TransactionType
                        self._financial_ledger_callback(
                            TransactionType.GAS_COST,
                            -fee_usd,  # Отрицательное (затрата)
                            f"Gas cost for increase liquidity: position #{token_id}, {tx_hash.hex()}",
                            metadata={
                                "gas_used": gas_used,
                                "gas_price": gas_price_wei,
                                "gas_bnb": fee_bnb,
                                "bnb_usd": bnb_usd_price,
                                "tx_hash": tx_hash.hex(),
                                "token_id": token_id,
                                "chain": "BSC",
                                "action": "increase_liquidity"
                            }
                        )
                except Exception as gas_error:
                    logger.debug(f"[LPManager] Ошибка записи gas cost: {gas_error}")
                
                return {
                    "status": "success",
                    "tx_hash": tx_hash.hex(),
                    "token_id": token_id,
                    "gas_used": gas_used,
                    "fee_usd": fee_usd
                }
            else:
                logger.error(f"[LPManager] ❌ Ошибка увеличения ликвидности. TX: {tx_hash.hex()}, status: {receipt.status}")
                return {
                    "status": "error",
                    "message": f"Транзакция не прошла (status: {receipt.status})"
                }
                
        except Exception as e:
            logger.error(f"[LPManager] Ошибка увеличения ликвидности: {e}", exc_info=True)
            return {
                "status": "error",
                "message": str(e)
            }
    
    def decrease_position_liquidity(self, token_id: int, liquidity_percent: float = 100.0) -> Dict[str, Any]:
        """
        Уменьшить или полностью вывести ликвидность из позиции
        
        Args:
            token_id: ID позиции
            liquidity_percent: Процент ликвидности для вывода (100 = полностью)
        
        Returns:
            Dict с результатом операции
        """
        try:
            logger.info(f"[LPManager] Уменьшение ликвидности позиции #{token_id} на {liquidity_percent}%...")
            
            # Получаем данные существующей позиции
            position_data = self.position_manager_contract.functions.positions(token_id).call()
            existing_liquidity = position_data[7]
            
            if existing_liquidity == 0:
                return {
                    "status": "error",
                    "message": "Позиция уже пуста (liquidity = 0)"
                }
            
            # Рассчитываем количество ликвидности для вывода
            # КРИТИЧЕСКОЕ: При 100% используем existing_liquidity напрямую, чтобы избежать остаточной ликвидности
            if liquidity_percent >= 100.0:
                liquidity_to_remove = existing_liquidity  # Полное закрытие - используем всю ликвидность
                logger.info(f"[LPManager] Полное закрытие позиции: используем всю ликвидность {existing_liquidity}")
            else:
                liquidity_to_remove = int(existing_liquidity * liquidity_percent / 100.0)
            
            if liquidity_to_remove == 0:
                return {
                    "status": "error",
                    "message": "Рассчитанная ликвидность для вывода = 0"
                }
            
            # КРИТИЧЕСКОЕ: liquidity_to_remove не должен превышать existing_liquidity
            if liquidity_to_remove > existing_liquidity:
                logger.warning(f"[LPManager] liquidity_to_remove ({liquidity_to_remove}) > existing_liquidity ({existing_liquidity}), "
                             f"ограничиваем до existing_liquidity")
                liquidity_to_remove = existing_liquidity
            
            # КРИТИЧЕСКОЕ: liquidity должен быть uint128, ограничиваем максимальным значением
            MAX_UINT128 = 2**128 - 1
            if liquidity_to_remove > MAX_UINT128:
                liquidity_to_remove = MAX_UINT128
                logger.warning(f"[LPManager] liquidity_to_remove превышает uint128, ограничиваем до {MAX_UINT128}")
            
            # Получаем текущую цену для расчета минимальных сумм
            current_price = self._get_current_price()
            tick_lower = position_data[5]
            tick_upper = position_data[6]
            
            # КРИТИЧЕСКОЕ: Получаем реальные amounts из позиции (более точно, чем расчет)
            # Используем текущие amounts из позиции и применяем процент уменьшения
            positions_list = self.find_existing_positions(force_refresh=True)
            current_position = None
            for pos in positions_list:
                if pos.token_id == token_id:
                    current_position = pos
                    break
            
            if current_position:
                # Используем реальные amounts из позиции
                current_amount0 = current_position.token0_amount
                current_amount1 = current_position.token1_amount
                # Применяем процент уменьшения
                amounts = (
                    current_amount0 * liquidity_percent / 100.0,
                    current_amount1 * liquidity_percent / 100.0
                )
                logger.info(f"[LPManager] Используем реальные amounts из позиции: "
                           f"current=({current_amount0:.6f}, {current_amount1:.6f}), "
                           f"after {liquidity_percent}% = ({amounts[0]:.6f}, {amounts[1]:.6f})")
            else:
                # Fallback: рассчитываем через liquidity (менее точно)
                logger.warning(f"[LPManager] Позиция #{token_id} не найдена в списке, используем расчет через liquidity")
                amounts = self._calculate_amounts_from_liquidity(
                    tick_lower, tick_upper, liquidity_to_remove, current_price
                )
            
            # КРИТИЧЕСКОЕ: Проверяем, что amounts рассчитаны правильно
            if amounts[0] < 0 or amounts[1] < 0:
                logger.error(f"[LPManager] ❌ Отрицательные amounts: amount0={amounts[0]}, amount1={amounts[1]}")
                return {
                    "status": "error",
                    "message": f"Отрицательные amounts: amount0={amounts[0]}, amount1={amounts[1]}"
                }
            
            # КРИТИЧЕСКОЕ: При 100% закрытии используем amount0_min=0 и amount1_min=0
            # чтобы гарантировать полное закрытие позиции (даже с проскальзыванием)
            # Для частичного закрытия используем slippage tolerance 0.5%
            if liquidity_percent >= 100.0:
                # Полное закрытие - не требуем минимальных сумм, чтобы гарантировать закрытие
                amount0_min = 0
                amount1_min = 0
                logger.info(f"[LPManager] Полное закрытие: используем amount0_min=0, amount1_min=0 для гарантии закрытия")
            else:
                # Частичное закрытие - используем slippage tolerance
                slippage_tolerance = 0.995  # 0.5% проскальзывание
                amount0_min = int(amounts[0] * slippage_tolerance * (10 ** self.token0_decimals))
                amount1_min = int(amounts[1] * slippage_tolerance * (10 ** self.token1_decimals))
            
            # Защита от слишком больших значений (на случай ошибки расчета)
            MAX_AMOUNT = 10**30  # Максимальное разумное значение
            amount0_min = min(amount0_min, MAX_AMOUNT)
            amount1_min = min(amount1_min, MAX_AMOUNT)
            
            # КРИТИЧЕСКОЕ: amount_min не должен быть 0, если amounts > 0 (минимальное значение = 1 wei)
            # НО: при 100% закрытии мы специально используем 0 для гарантии закрытия
            if liquidity_percent < 100.0:
                if amounts[0] > 0 and amount0_min == 0:
                    amount0_min = 1
                if amounts[1] > 0 and amount1_min == 0:
                    amount1_min = 1
            
            logger.debug(f"[LPManager] decreaseLiquidity params: liquidity={liquidity_to_remove}, "
                       f"amount0_min={amount0_min}, amount1_min={amount1_min}, "
                       f"amounts_calculated=({amounts[0]:.6f}, {amounts[1]:.6f})")
            
            # Подготавливаем параметры для decreaseLiquidity
            # В Uniswap V3 / PancakeSwap V3 decreaseLiquidity принимает структуру DecreaseLiquidityParams
            deadline = int(time.time()) + 1800  # 30 минут
            
            # Передаем как словарь (Web3.py автоматически конвертирует в tuple)
            # ВАЖНО: liquidity должен быть uint128
            decrease_params = {
                "tokenId": token_id,
                "liquidity": liquidity_to_remove,  # uint128
                "amount0Min": amount0_min,  # uint256
                "amount1Min": amount1_min,  # uint256
                "deadline": deadline  # uint256
            }
            
            # Вызываем decreaseLiquidity
            function = self.position_manager_contract.functions.decreaseLiquidity(decrease_params)
            
            # ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ для диагностики
            logger.info(f"[LPManager] decreaseLiquidity params для #{token_id}: "
                       f"liquidity_to_remove={liquidity_to_remove} ({liquidity_percent}%), "
                       f"amount0_min={amount0_min}, amount1_min={amount1_min}, "
                       f"calculated_amounts=({amounts[0]:.6f}, {amounts[1]:.6f}), "
                       f"current_price={current_price:.6f}, "
                       f"tick_lower={tick_lower}, tick_upper={tick_upper}")
            
            # Оцениваем gas
            try:
                gas_estimate = function.estimate_gas({"from": self.account_address})
            except Exception as gas_error:
                logger.error(f"[LPManager] ❌ Ошибка оценки gas для decreaseLiquidity: {gas_error}")
                logger.error(f"[LPManager] Параметры: liquidity={liquidity_to_remove}, "
                           f"amount0Min={amount0_min}, amount1Min={amount1_min}, "
                           f"deadline={deadline}")
                raise
            gas_price = self.web3.eth.gas_price
            tx = function.build_transaction({
                "from": self.account_address,
                "gas": int(gas_estimate * 1.2),
                "gasPrice": gas_price,
                "nonce": self.web3.eth.get_transaction_count(self.account_address)
            })
            
            # Подписываем транзакцию
            signed_tx = self.account.sign_transaction(tx)
            raw_tx = getattr(signed_tx, 'raw_transaction', getattr(signed_tx, 'rawTransaction', None))
            if raw_tx is None:
                raise ValueError("Не удалось получить raw transaction")
            
            # Отправляем транзакцию
            tx_hash = self.web3.eth.send_raw_transaction(raw_tx)
            logger.info(f"[LPManager] Транзакция decreaseLiquidity отправлена: {tx_hash.hex()}")
            
            # Ждем подтверждения
            receipt = self.web3.eth.wait_for_transaction_receipt(tx_hash, timeout=300)
            
            if receipt.status == 1:
                # Логируем комиссию за транзакцию
                gas_used = receipt.gasUsed
                gas_price_wei = receipt.effectiveGasPrice if hasattr(receipt, 'effectiveGasPrice') else tx.get('gasPrice', self.web3.eth.gas_price)
                gas_price_gwei = gas_price_wei / 1e9
                fee_bnb = (gas_used * gas_price_wei) / 1e18
                # НОВОЕ: Используем BNB price oracle вместо хардкода
                bnb_usd_price = self._bnb_price_oracle.get_bnb_usd_price() if self._bnb_price_oracle else 600.0
                fee_usd = fee_bnb * bnb_usd_price
                
                logger.info(f"[LPManager] ✅ Ликвидность успешно уменьшена: {liquidity_to_remove} ({liquidity_percent}%)")
                logger.info(f"[LPManager] 💰 Комиссия: {gas_used:,} gas × {gas_price_gwei:.2f} gwei = {fee_bnb:.6f} BNB (~${fee_usd:.4f} USD)")
                
                # ФИНАНСОВЫЙ УЧЁТ: Записываем gas cost в Ledger
                try:
                    if hasattr(self, '_financial_ledger_callback') and self._financial_ledger_callback:
                        from financial_ledger import TransactionType
                        self._financial_ledger_callback(
                            TransactionType.GAS_COST,
                            -fee_usd,  # Отрицательное (затрата)
                            f"Gas cost for decrease liquidity: position #{token_id}, {tx_hash.hex()}",
                            metadata={
                                "gas_used": gas_used,
                                "gas_price": gas_price_wei,
                                "gas_bnb": fee_bnb,
                                "bnb_usd": bnb_usd_price,
                                "tx_hash": tx_hash.hex(),
                                "token_id": token_id,
                                "liquidity_percent": liquidity_percent,
                                "chain": "BSC",
                                "action": "decrease_liquidity"
                            }
                        )
                except Exception as gas_error:
                    logger.debug(f"[LPManager] Ошибка записи gas cost: {gas_error}")
                
                # КРИТИЧЕСКОЕ: Если это было 100% закрытие, проверяем, что позиция действительно закрыта
                # Иногда из-за округления или особенностей контракта может остаться остаточная ликвидность
                if liquidity_percent >= 100.0:
                    # Даем время на обновление состояния контракта (больше времени для надежности)
                    time.sleep(5)  # Увеличено с 3 до 5 секунд
                    position_data_after = self.position_manager_contract.functions.positions(token_id).call()
                    remaining_liquidity = position_data_after[7]
                    
                    # Порог для остаточной ликвидности (если меньше - считаем закрытым)
                    MIN_LIQUIDITY_THRESHOLD = 10000  # Минимальный порог для "значительной" ликвидности
                    
                    if remaining_liquidity > MIN_LIQUIDITY_THRESHOLD:
                        # Осталась значительная ликвидность - пытаемся закрыть ее полностью
                        logger.warning(f"[LPManager] ⚠️ После 100% закрытия осталась ликвидность {remaining_liquidity} "
                                     f"(порог: {MIN_LIQUIDITY_THRESHOLD}). Пытаемся закрыть остаток...")
                        try:
                            # Рекурсивный вызов для закрытия остатка (но только один раз, чтобы избежать бесконечной рекурсии)
                            if not hasattr(self, '_closing_remainder'):
                                self._closing_remainder = True
                                # Используем amount0_min=0, amount1_min=0 для гарантии закрытия остатка
                                remainder_result = self.decrease_position_liquidity(token_id, 100.0)
                                self._closing_remainder = False
                                if remainder_result.get("status") == "success":
                                    logger.info(f"[LPManager] ✅ Остаточная ликвидность закрыта")
                                else:
                                    logger.error(f"[LPManager] ❌ Не удалось закрыть остаточную ликвидность: {remainder_result.get('message')}")
                                    # Возвращаем ошибку, чтобы бот знал, что позиция не закрыта полностью
                                    return {
                                        "status": "error",
                                        "message": f"Позиция не закрыта полностью, остаток: {remaining_liquidity}",
                                        "remaining_liquidity": remaining_liquidity
                                    }
                        except Exception as e:
                            logger.error(f"[LPManager] ❌ Ошибка при закрытии остаточной ликвидности: {e}")
                            if hasattr(self, '_closing_remainder'):
                                self._closing_remainder = False
                            return {
                                "status": "error",
                                "message": f"Ошибка при закрытии остаточной ликвидности: {e}",
                                "remaining_liquidity": remaining_liquidity
                            }
                    elif remaining_liquidity > 0:
                        # Осталась незначительная ликвидность (меньше порога) - считаем закрытым
                        logger.info(f"[LPManager] ✅ Позиция закрыта (остаточная ликвидность {remaining_liquidity} < порог {MIN_LIQUIDITY_THRESHOLD})")
                    else:
                        # Ликвидность полностью закрыта
                        logger.info(f"[LPManager] ✅ Позиция полностью закрыта (liquidity = 0)")
                
                # КРИТИЧЕСКОЕ: Пытаемся собрать накопленные комиссии и токены
                # Но если collect не удается - это не критично, главное что ликвидность уменьшена
                try:
                    # Формат параметров для collect: collect((tokenId, recipient, amount0Max, amount1Max))
                    # В контракте amount0Max и amount1Max это uint128, используем MAX_UINT128
                    MAX_UINT128 = 2**128 - 1
                    collect_params = (token_id, self.account_address, MAX_UINT128, MAX_UINT128)
                    
                    collect_function = self.position_manager_contract.functions.collect(collect_params)
                    # ОПТИМИЗАЦИЯ 9: Оптимизация gas costs для collect
                    gas_optimization_factor = self.config.get("gas_optimization_enabled", True)
                    gas_limit_factor = self.config.get("gas_limit_optimization_factor", 0.9) if gas_optimization_factor else 1.0
                    
                    try:
                        collect_gas = collect_function.estimate_gas({"from": self.account_address})
                        collect_gas_limit = int(collect_gas * 1.15 * gas_limit_factor)  # 15% запас + фактор оптимизации
                    except Exception:
                        base_collect_gas = 250000  # Fallback
                        collect_gas_limit = int(base_collect_gas * gas_limit_factor)  # Применяем фактор оптимизации
                    collect_tx = collect_function.build_transaction({
                        "from": self.account_address,
                        "gas": collect_gas_limit,
                        "gasPrice": gas_price,
                        "nonce": self.web3.eth.get_transaction_count(self.account_address)
                    })
                    
                    collect_signed = self.account.sign_transaction(collect_tx)
                    collect_raw = getattr(collect_signed, 'raw_transaction', getattr(collect_signed, 'rawTransaction', None))
                    if collect_raw:
                        collect_hash = self.web3.eth.send_raw_transaction(collect_raw)
                        collect_receipt = self.web3.eth.wait_for_transaction_receipt(collect_hash, timeout=300)
                        
                        if collect_receipt.status == 1:
                            logger.info(f"[LPManager] ✅ Токены и комиссии собраны")
                        else:
                            logger.warning(f"[LPManager] ⚠️ Collect транзакция failed (status: {collect_receipt.status}), но ликвидность уменьшена")
                except Exception as collect_error:
                    # Ошибка collect не критична - ликвидность уже уменьшена
                    logger.warning(f"[LPManager] ⚠️ Не удалось собрать fees после уменьшения ликвидности: {collect_error}. "
                                 f"Это не критично - ликвидность уже уменьшена, fees можно собрать позже.")
                
                # КРИТИЧЕСКОЕ: Возвращаем success даже если collect не удался
                # Главное - ликвидность уменьшена, позиция закрыта
                return {
                    "status": "success",
                    "tx_hash": tx_hash.hex(),
                    "liquidity_removed": liquidity_to_remove,
                    "liquidity_percent": liquidity_percent
                }
            else:
                return {
                    "status": "error",
                    "message": f"Транзакция failed (status: {receipt.status})"
                }
                
        except Exception as e:
            logger.error(f"[LPManager] Ошибка уменьшения ликвидности: {e}", exc_info=True)
            return {
                "status": "error",
                "message": str(e)
            }
    
    def collect_fees(self, token_id: int) -> Dict[str, Any]:
        """
        Собрать накопленные комиссии из позиции
        
        Args:
            token_id: ID позиции
        
        Returns:
            Dict с результатом операции
        """
        try:
            logger.info(f"[LPManager] Сбор fees для позиции #{token_id}...")
            
            # Формат параметров для collect: (tokenId, recipient, amount0Max, amount1Max)
            # В контракте amount0Max и amount1Max это uint128, поэтому используем MAX_UINT128
            # Как в ручной транзакции: 0xffffffffffffffffffffffffffffffff
            MAX_UINT128 = 2**128 - 1
            collect_params = (token_id, self.account_address, MAX_UINT128, MAX_UINT128)
            
            logger.info(f"[LPManager] Параметры collect для позиции #{token_id}: "
                       f"recipient={self.account_address}, "
                       f"amount0Max={hex(MAX_UINT128)}, amount1Max={hex(MAX_UINT128)}")
            
            collect_function = self.position_manager_contract.functions.collect(collect_params)
            gas_price = self.web3.eth.gas_price
            # Иногда публичные RPC на BSC возвращают "execution reverted: 0x" на estimate_gas,
            # даже когда транзакция проходит (нестабильная симуляция). Поэтому используем fallback.
            # ОПТИМИЗАЦИЯ 9: Оптимизация gas costs для collect
            gas_optimization_factor = self.config.get("gas_optimization_enabled", True)
            gas_limit_factor = self.config.get("gas_limit_optimization_factor", 0.9) if gas_optimization_factor else 1.0
            
            try:
                collect_gas = collect_function.estimate_gas({"from": self.account_address})
                collect_gas_limit = int(collect_gas * 1.15 * gas_limit_factor)  # 15% запас + фактор оптимизации
            except Exception as e:
                fallback_gas = int(self.config.get("collect_gas_limit", 250000))
                collect_gas_limit = int(fallback_gas * gas_limit_factor)  # Применяем фактор оптимизации
                logger.warning(
                    f"[LPManager] ⚠️ estimate_gas для collect не удался: {e}. "
                    f"Используем fallback gas={collect_gas_limit} (оптимизировано для экономии)."
                )

            collect_tx = collect_function.build_transaction({
                "from": self.account_address,
                "gas": collect_gas_limit,
                "gasPrice": gas_price,
                "nonce": self.web3.eth.get_transaction_count(self.account_address)
            })
            
            collect_signed = self.account.sign_transaction(collect_tx)
            collect_raw = getattr(collect_signed, 'raw_transaction', getattr(collect_signed, 'rawTransaction', None))
            if collect_raw is None:
                raise ValueError("Не удалось получить raw transaction")
            
            collect_hash = self.web3.eth.send_raw_transaction(collect_raw)
            logger.info(f"[LPManager] Транзакция collect отправлена: {collect_hash.hex()}")
            
            collect_receipt = self.web3.eth.wait_for_transaction_receipt(collect_hash, timeout=300)
            
            if collect_receipt.status == 1:
                logger.info(f"[LPManager] ✅ Fees собраны успешно: {collect_hash.hex()}")
                
                # ФИНАНСОВЫЙ УЧЁТ: Записываем gas cost в Ledger (если доступен financial_ledger)
                try:
                    gas_used = collect_receipt.gasUsed
                    gas_price = collect_tx.get("gasPrice", 0)
                    if gas_used and gas_price:
                        # Конвертируем в USD (примерно, нужен курс BNB)
                        gas_cost_wei = gas_used * gas_price
                        gas_cost_bnb = gas_cost_wei / 1e18
                        # НОВОЕ: Используем BNB price oracle
                        bnb_price_usd = self._bnb_price_oracle.get_bnb_usd_price() if self._bnb_price_oracle else 600.0
                        gas_cost_usd = gas_cost_bnb * bnb_price_usd
                        
                        # Записываем в Ledger через callback (если доступен)
                        if hasattr(self, '_financial_ledger_callback') and self._financial_ledger_callback:
                            from financial_ledger import TransactionType
                            self._financial_ledger_callback(
                                TransactionType.GAS_COST,
                                -gas_cost_usd,  # Отрицательное (затрата)
                                f"Gas cost for collect fees: {collect_hash.hex()}",
                                metadata={
                                    "gas_used": gas_used,
                                    "gas_price": gas_price,
                                    "gas_bnb": gas_cost_bnb,
                                    "bnb_usd": bnb_price_usd,
                                    "tx_hash": collect_hash.hex(),
                                    "chain": "BSC",
                                    "action": "collect_fees"
                                }
                            )
                except Exception as gas_error:
                    logger.debug(f"[LPManager] Ошибка записи gas cost: {gas_error}")
                
                return {
                    "status": "success",
                    "tx_hash": collect_hash.hex(),
                    "gas_used": collect_receipt.gasUsed if hasattr(collect_receipt, 'gasUsed') else None,
                    "gas_price": collect_tx.get("gasPrice", 0) if hasattr(collect_tx, 'get') else 0
                }
            else:
                return {
                    "status": "error",
                    "message": f"Транзакция collect failed (status: {collect_receipt.status})"
                }
                
        except Exception as e:
            logger.error(f"[LPManager] Ошибка сбора fees: {e}", exc_info=True)
            return {
                "status": "error",
                "message": str(e)
            }
    
    def close_position(self, token_id: int) -> Dict[str, Any]:
        """
        Полностью закрыть LP позицию (вывести всю ликвидность)
        
        Args:
            token_id: ID позиции
        
        Returns:
            Dict с результатом операции
        """
        return self.decrease_position_liquidity(token_id, 100.0)
    
    def cleanup(self):
        """Очистка ресурсов"""
        logger.info("[LPManager] Cleanup выполнен")
        # Здесь можно добавить закрытие соединений, если нужно

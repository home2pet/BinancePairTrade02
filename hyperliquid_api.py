import requests
import json
import logging
import time
from typing import Dict, Any, Optional, List
from dataclasses import dataclass

try:
    from hyperliquid.info import Info
    from hyperliquid.exchange import Exchange
    from hyperliquid.utils import constants
    from hyperliquid.utils.signing import OrderType
    from eth_account import Account
    from web3 import Web3
    HYPERLIQUID_SDK_AVAILABLE = True
except ImportError:
    HYPERLIQUID_SDK_AVAILABLE = False
    logger = logging.getLogger("hyperliquid_api")
    logger.warning("[HyperliquidAPI] hyperliquid-python-sdk не установлен. Установите: pip install hyperliquid-python-sdk")

# НОВОЕ: Circuit Breaker для защиты от API failures
from circuit_breaker import CircuitBreaker

logger = logging.getLogger("hyperliquid_api")

@dataclass
class OrderResult:
    order_id: str
    status: str
    executed_size: float = 0.0
    average_price: float = 0.0
    message: str = ""
    raw_response: Optional[Dict] = None

class HyperliquidAPI:
    def __init__(self, api_key: str, secret: str, base_url: str = "https://api.hyperliquid.xyz", wallet_address: Optional[str] = None):
        if not HYPERLIQUID_SDK_AVAILABLE:
            raise ImportError("hyperliquid-python-sdk не установлен. Установите: pip install hyperliquid-python-sdk")
        
        self.api_key = api_key
        self.secret = secret
        self.base_url = base_url
        
        # Инициализация официального SDK Hyperliquid
        try:
            # Exchange ожидает LocalAccount объект, а не строку
            # Создаем Account из приватного ключа
            wallet_account = Account.from_key(self.secret)
            
            # Адрес кошелька: приоритет у wallet_address из параметра (если указан и не пустой),
            # иначе используем адрес из приватного ключа (secret)
            # ИСПРАВЛЕНИЕ: проверяем что wallet_address не None и не пустая строка
            # ИСПРАВЛЕНИЕ 2: нормализуем адрес к checksum формату для совместимости с API
            if wallet_address and wallet_address.strip():
                # Нормализуем адрес к checksum формату (как было до изменений)
                try:
                    self.wallet_address = Web3.to_checksum_address(wallet_address.strip())
                except:
                    # Если не удалось нормализовать, используем как есть
                    self.wallet_address = wallet_address.strip()
                logger.info(f"[HyperliquidAPI] Используется адрес из конфигурации (checksum): {self.wallet_address}")
            else:
                # Извлекаем адрес из приватного ключа (secret) - как было до изменений
                # Account.from_key уже возвращает checksum адрес
                self.wallet_address = wallet_account.address
                logger.info(f"[HyperliquidAPI] Используется адрес из HYPERLIQUID_SECRET: {self.wallet_address}")
            
            # Exchange для приватных запросов (ордера)
            # Формат: Exchange(wallet: LocalAccount, base_url=...)
            self.exchange = Exchange(wallet_account, base_url=base_url)
            
            # Info для публичных запросов (баланс, метаданные)
            # Формат: Info(base_url, skip_ws)
            self.info = Info(base_url, True)
            
            logger.info(f"[HyperliquidAPI] Инициализирован с официальным SDK для адреса: {self.wallet_address}")
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка инициализации SDK: {e}", exc_info=True)
            raise
        
        self.balance_cache = {"timestamp": 0, "data": None}
        self.positions_cache = {"timestamp": 0, "data": None}
        
        # Кэш для ASTER монеты (чтобы не искать каждый раз)
        self.aster_coin_name_cache: Optional[str] = None
        self.aster_asset_id_cache: Optional[int] = None
        self.metadata_cache = {"timestamp": 0, "data": None}
        
        # НОВОЕ: Circuit Breaker для защиты от API failures
        self.circuit_breaker = CircuitBreaker(
            failure_threshold=3,  # 3 сбоя подряд для открытия circuit
            timeout_seconds=30,   # 30 секунд блокировки
            success_threshold=2,  # 2 успешных запроса для восстановления
            name="hyperliquid_api"
        )
        logger.info("[HyperliquidAPI] Circuit Breaker инициализирован")
    
    def get_metadata(self, force_refresh: bool = False) -> Dict:
        """Получение метаданных о доступных монетах через SDK"""
        try:
            current_time = time.time()
            if not force_refresh and self.metadata_cache["data"] is not None and current_time - self.metadata_cache["timestamp"] < 60:
                return self.metadata_cache["data"]
            
            # Используем SDK для получения метаданных
            # Формат: meta(dex='')
            metadata = self.info.meta()
            
            if isinstance(metadata, dict):
                self.metadata_cache = {"timestamp": current_time, "data": metadata}
                
                # Не логируем все монеты - это избыточно, используем только ASTER
                if "universe" in metadata:
                    universe = metadata["universe"]
                    logger.debug(f"[HyperliquidAPI] Загружено {len(universe)} монет (используется только ASTER)")
                
                return metadata
            
            return {}
            
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка получения метаданных: {e}")
            return {}
    
    def find_aster_asset_id(self) -> Optional[int]:
        """Найти asset ID для монеты ASTER (с кэшированием)"""
        try:
            # Используем кэш, если уже нашли
            if self.aster_asset_id_cache is not None:
                return self.aster_asset_id_cache
            
            metadata = self.get_metadata()
            if not metadata or "universe" not in metadata:
                logger.error("[HyperliquidAPI] No universe in metadata")
                return None
            
            universe = metadata["universe"]
            
            # Ищем только ASTER, не логируем другие монеты
            for i, asset in enumerate(universe):
                asset_name = asset.get("name", "")
                if asset_name and "ASTER" in asset_name.upper():
                    logger.info(f"[HyperliquidAPI] Найден ASTER: ID={i}, имя={asset_name}")
                    self.aster_asset_id_cache = i  # Кэшируем результат
                    return i  # Asset ID - это индекс в массиве
            
            logger.error("[HyperliquidAPI] Монета ASTER не найдена на Hyperliquid")
            return None
            
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка поиска ASTER: {e}")
            return None
    
    def find_aster_coin_name(self) -> Optional[str]:
        """Поиск точного названия монеты ASTER (с кэшированием)"""
        try:
            # Используем кэш, если уже нашли
            if self.aster_coin_name_cache is not None:
                return self.aster_coin_name_cache
            
            metadata = self.get_metadata()
            if not metadata or "universe" not in metadata:
                return None
            
            # Ищем только ASTER, не логируем другие монеты
            for asset in metadata["universe"]:
                asset_name = asset.get("name", "")
                if asset_name and "ASTER" in asset_name.upper():
                    logger.info(f"[HyperliquidAPI] Найдена монета ASTER: {asset_name}")
                    self.aster_coin_name_cache = asset_name  # Кэшируем результат
                    return asset_name
            
            return None
            
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка поиска ASTER: {e}")
            return None
    
    def get_balance(self) -> float:
        """Получение баланса через SDK (accountValue - полная стоимость аккаунта в USDC) с Circuit Breaker"""
        def _get_balance_internal() -> float:
            """Внутренняя логика получения баланса"""
            current_time = time.time()
            if (self.balance_cache["data"] is not None and 
                current_time - self.balance_cache["timestamp"] < 1):
                # Используем кеш - не логируем на уровне INFO, чтобы не засорять логи
                return self.balance_cache["data"]
            
            # Логируем только при реальном запросе к API (не из кеша)
            logger.debug(f"[HyperliquidAPI] Получение баланса для адреса: {self.wallet_address}")
            
            # Используем SDK для получения состояния аккаунта
            # Формат: user_state(address, dex='')
            # ВАЖНО: адрес должен быть строкой в формате checksum (с заглавными буквами)
            try:
                user_state = self.info.user_state(self.wallet_address)
            except Exception as e:
                logger.error(f"[HyperliquidAPI] Ошибка получения user_state для адреса {self.wallet_address}: {e}")
                # Пробуем с lowercase адресом
                try:
                    logger.info(f"[HyperliquidAPI] Пробуем с lowercase адресом: {self.wallet_address.lower()}")
                    user_state = self.info.user_state(self.wallet_address.lower())
                except Exception as e2:
                    logger.error(f"[HyperliquidAPI] Ошибка и с lowercase адресом: {e2}")
                    raise
            
            balance = 0.0
            
            if isinstance(user_state, dict):
                logger.debug(f"[HyperliquidAPI] Полный ответ баланса: {json.dumps(user_state, indent=2)}")
                
                if "marginSummary" in user_state:
                    margin_summary = user_state["marginSummary"]
                    if "accountValue" in margin_summary:
                        balance = float(margin_summary["accountValue"])
                        logger.debug(f"[HyperliquidAPI] Найден accountValue: {balance:.2f} USDC")
                    elif "totalRawUsd" in margin_summary:
                        balance = float(margin_summary["totalRawUsd"])
                        logger.debug(f"[HyperliquidAPI] Найден totalRawUsd: {balance:.2f} USDC")
                
                elif "crossMarginSummary" in user_state:
                    cross_summary = user_state["crossMarginSummary"]
                    if "accountValue" in cross_summary:
                        balance = float(cross_summary["accountValue"])
                        logger.debug(f"[HyperliquidAPI] Найден accountValue в crossMarginSummary: {balance:.2f} USDC")
            
            self.balance_cache = {"timestamp": current_time, "data": balance}
            
            # Логируем баланс только на уровне DEBUG, чтобы не засорять логи
            if balance > 0:
                logger.debug(f"[HyperliquidAPI] Баланс: {balance:.2f} USDC")
            else:
                logger.warning(f"[HyperliquidAPI] Баланс: {balance:.2f} USDC")
            
            return balance
        
        try:
            # НОВОЕ: Используем Circuit Breaker для защиты от API failures
            import asyncio
            if hasattr(self.circuit_breaker, 'call'):
                # Async version
                try:
                    # Circuit breaker - синхронная обертка
                    return self.circuit_breaker.call_sync(_get_balance_internal)
                except:
                    # Fallback: если circuit breaker блокирует, возвращаем кэш или 0
                    if self.balance_cache["data"] is not None:
                        logger.warning("[HyperliquidAPI] Circuit breaker blocked, using cached balance")
                        return self.balance_cache["data"]
                    return 0.0
            else:
                # Sync version (fallback)
                return _get_balance_internal()
        except Exception as e:
            # Circuit breaker может заблокировать запрос - используем кэш
            if self.balance_cache["data"] is not None:
                logger.warning(f"[HyperliquidAPI] Circuit breaker blocked, using cached balance: {e}")
                return self.balance_cache["data"]
            logger.error(f"[HyperliquidAPI] Ошибка получения баланса: {e}")
            return 0.0
    
    def get_withdrawable_balance(self) -> float:
        """Получение withdrawable баланса (доступного для вывода) в USDC"""
        try:
            user_state = self.info.user_state(self.wallet_address)
            
            if isinstance(user_state, dict):
                # withdrawable - это баланс доступный для вывода
                if "withdrawable" in user_state:
                    withdrawable = float(user_state["withdrawable"])
                    logger.debug(f"[HyperliquidAPI] Withdrawable баланс: {withdrawable:.2f} USDC")
                    return withdrawable
            
            return 0.0
            
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка получения withdrawable баланса: {e}")
            return 0.0
    
    def get_account_value(self) -> Dict[str, float]:
        """Получение полной информации об аккаунте: accountValue, withdrawable, marginUsed"""
        try:
            user_state = self.info.user_state(self.wallet_address)
            
            result = {
                "account_value": 0.0,  # Полная стоимость аккаунта (включает позиции и P&L)
                "withdrawable": 0.0,   # Доступно для вывода
                "margin_used": 0.0,    # Использованная маржа
                "total_raw_usd": 0.0   # Сырой баланс в USD
            }
            
            if isinstance(user_state, dict):
                # Withdrawable баланс
                if "withdrawable" in user_state:
                    result["withdrawable"] = float(user_state["withdrawable"])
                
                # Margin summary
                if "marginSummary" in user_state:
                    margin_summary = user_state["marginSummary"]
                    if "accountValue" in margin_summary:
                        result["account_value"] = float(margin_summary["accountValue"])
                    if "totalMarginUsed" in margin_summary:
                        result["margin_used"] = float(margin_summary["totalMarginUsed"])
                    if "totalRawUsd" in margin_summary:
                        result["total_raw_usd"] = float(margin_summary["totalRawUsd"])
                
                # Cross margin summary (если используется)
                elif "crossMarginSummary" in user_state:
                    cross_summary = user_state["crossMarginSummary"]
                    if "accountValue" in cross_summary:
                        result["account_value"] = float(cross_summary["accountValue"])
                    if "totalMarginUsed" in cross_summary:
                        result["margin_used"] = float(cross_summary["totalMarginUsed"])
                    if "totalRawUsd" in cross_summary:
                        result["total_raw_usd"] = float(cross_summary["totalRawUsd"])
            
            logger.debug(f"[HyperliquidAPI] Account info: {result}")
            return result
            
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка получения account info: {e}")
            return {
                "account_value": 0.0,
                "withdrawable": 0.0,
                "margin_used": 0.0,
                "total_raw_usd": 0.0
            }
    
    def get_positions(self, coin: str = "ASTER") -> List[Dict]:
        """Получение позиций через SDK"""
        try:
            user_state = self.info.user_state(self.wallet_address)
            
            positions = []
            if isinstance(user_state, dict):
                # КРИТИЧЕСКОЕ: Детальное логирование структуры для отладки
                logger.info(f"[HyperliquidAPI] DEBUG user_state keys: {list(user_state.keys())}")
                
                # Логируем полную структуру для отладки
                import json
                try:
                    logger.info(f"[HyperliquidAPI] DEBUG full user_state: {json.dumps(user_state, indent=2)[:2000]}")
                except:
                    logger.info(f"[HyperliquidAPI] DEBUG user_state (raw): {str(user_state)[:2000]}")
                
                # Проверяем оба возможных места для позиций
                asset_positions = user_state.get("assetPositions", [])
                
                # Также проверяем crossMarginSummary для кросс-маржинальных позиций
                if not asset_positions and "crossMarginSummary" in user_state:
                    cross_summary = user_state["crossMarginSummary"]
                    logger.info(f"[HyperliquidAPI] crossMarginSummary найден: keys={list(cross_summary.keys()) if isinstance(cross_summary, dict) else 'not dict'}")
                    if isinstance(cross_summary, dict) and "assetPositions" in cross_summary:
                        asset_positions = cross_summary["assetPositions"]
                        logger.info(f"[HyperliquidAPI] assetPositions из crossMarginSummary: {len(asset_positions) if isinstance(asset_positions, list) else 0}")
                
                # Проверяем marginSummary
                if not asset_positions and "marginSummary" in user_state:
                    margin_summary = user_state["marginSummary"]
                    logger.info(f"[HyperliquidAPI] marginSummary найден: {margin_summary}")
                
                # Проверяем withdrawable и другие поля на наличие позиционных данных
                if not asset_positions:
                    logger.info(f"[HyperliquidAPI] Проверяем все ключи user_state: {list(user_state.keys())}")
                
                logger.info(f"[HyperliquidAPI] Всего assetPositions: {len(asset_positions) if isinstance(asset_positions, list) else 0}")
                
                # Если assetPositions не список, пытаемся найти позиции в других местах
                if not isinstance(asset_positions, list):
                    logger.warning(f"[HyperliquidAPI] assetPositions не является списком: {type(asset_positions)}")
                    # Пытаемся найти позиции напрямую в user_state
                    if "positions" in user_state:
                        asset_positions = user_state["positions"]
                        logger.info(f"[HyperliquidAPI] Найдены позиции в user_state['positions']: {len(asset_positions) if isinstance(asset_positions, list) else 0}")
                
                if isinstance(asset_positions, list):
                    for i, asset in enumerate(asset_positions):
                        if isinstance(asset, dict):
                            position_data = asset.get("position", {})
                            
                            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: coin находится в position_data, а не в asset!
                            coin_name = position_data.get("coin", "") if isinstance(position_data, dict) else asset.get("coin", "")
                            
                            # Детальное логирование только на уровне DEBUG
                            logger.debug(f"[HyperliquidAPI] Позиция #{i}: coin='{coin_name}', "
                                       f"size={position_data.get('szi', 0) if isinstance(position_data, dict) else 'N/A'}")
                            
                            # Проверяем разные варианты названия монеты
                            if coin_name and (coin_name.upper() == coin.upper() or coin.upper() in coin_name.upper()):
                                # КРИТИЧЕСКОЕ: Значения приходят как строки, нужно конвертировать
                                size_raw = position_data.get("szi", 0) if isinstance(position_data, dict) else 0
                                size = float(size_raw) if size_raw else 0.0
                                
                                entry_price_raw = position_data.get("entryPx", 0) if isinstance(position_data, dict) else 0
                                entry_price = float(entry_price_raw) if entry_price_raw else 0.0
                                
                                unrealized_pnl_raw = position_data.get("unrealizedPnl", 0) if isinstance(position_data, dict) else 0
                                unrealized_pnl = float(unrealized_pnl_raw) if unrealized_pnl_raw else 0.0
                                
                                logger.debug(f"[HyperliquidAPI] Найдена позиция ASTER: size={size:.6f}, entry={entry_price:.6f}")
                                
                                if abs(size) > 0.001:  # Игнорируем нулевые позиции
                                    positions.append({
                                        "coin": coin_name,
                                        "size": size,
                                        "entry_price": entry_price,
                                        "unrealized_pnl": unrealized_pnl
                                    })
                                    logger.info(f"[HyperliquidAPI] ✅ Позиция: {size:.2f} ASTER @ {entry_price:.4f} (PnL: {unrealized_pnl:.4f} USDC)")
                                else:
                                    logger.warning(f"[HyperliquidAPI] Пропущена позиция {coin_name} (размер близок к нулю: {size})")
                            else:
                                logger.debug(f"[HyperliquidAPI] Пропущена позиция coin='{coin_name}' (не ASTER, ищем '{coin}')")
                else:
                    logger.warning(f"[HyperliquidAPI] assetPositions не является списком после всех проверок: {type(asset_positions)}")
                    # Попытка найти позиции в другом формате
                    logger.debug(f"[HyperliquidAPI] Полная структура user_state (первые 500 символов): {str(user_state)[:500]}")
            
            if len(positions) > 0:
                # Логируем только краткую сводку
                total_size = sum(abs(p.get('size', 0)) for p in positions)
                logger.info(f"[HyperliquidAPI] ✅ Найдено {len(positions)} позиций ASTER, общий размер: {total_size:.2f} ASTER")
            else:
                logger.warning(f"[HyperliquidAPI] ⚠️ Найдено 0 позиций ASTER (проверьте, есть ли позиция на бирже)")
                # КРИТИЧЕСКОЕ: Если позиции не найдены, но они есть на бирже - используем альтернативный метод
                # Пытаемся получить позиции через exchange API
                try:
                    logger.info(f"[HyperliquidAPI] Пытаемся получить позиции через альтернативный метод...")
                    # Можно попробовать через user_state с другим форматом
                except Exception as e2:
                    logger.debug(f"[HyperliquidAPI] Альтернативный метод не сработал: {e2}")
            
            return positions
            
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка получения позиций: {e}", exc_info=True)
            return []
    
    def place_order(
        self, 
        coin: str, 
        is_buy: bool, 
        size: float, 
        limit_price: float,
        max_size: Optional[float] = None,  # Максимальный размер (например, LP exposure)
        round_up: bool = False,  # Округлять вверх (для хеджирования, чтобы не оставлять нехеджированную часть)
        is_initial_hedge: bool = False,  # Начальное хеджирование - разрешить превышение для минимального ордера
        is_critical: bool = False,  # Критический случай (не используется в этом методе, но принимается для совместимости)
        use_maker_price: bool = True,  # Использовать maker цену (не используется в этом методе, но принимается для совместимости)
        reduce_only: bool = False,  # Только закрытие позиции
        tif: str = "Gtc"  # Time in force: "Gtc" (Good till cancelled) или "Ioc" (Immediate or cancel)
    ) -> OrderResult:
        """
        Размещение ордера через официальный SDK Hyperliquid с Circuit Breaker
        """
        def _place_order_internal() -> OrderResult:
            """Внутренняя логика размещения ордера"""
            # Находим точное имя монеты ASTER
            aster_coin_name = self.find_aster_coin_name()
            if aster_coin_name is None:
                return OrderResult(
                    order_id="",
                    status="error",
                    message="ASTER coin not found on Hyperliquid"
                )
            
            # Получаем информацию о монете из метаданных для правильного округления
            metadata = self.get_metadata()
            sz_decimals = 2  # По умолчанию 2 знака
            px_decimals = 4  # По умолчанию 4 знака для цены
            
            if metadata and "universe" in metadata:
                for asset in metadata["universe"]:
                    if asset.get("name") == aster_coin_name:
                        sz_decimals = asset.get("szDecimals", 2)
                        px_decimals = asset.get("pxDecimals", 4)
                        logger.debug(f"[HyperliquidAPI] ASTER decimals: sz={sz_decimals}, px={px_decimals}")
                        break
            
            # Округляем размер до sz_decimals знаков после запятой
            import math
            
            # Сначала ограничиваем максимумом, если указан
            size_to_round = size
            if max_size is not None:
                # Ограничиваем исходный размер максимумом (округляем максимум вниз)
                max_rounded = math.floor(max_size * (10 ** sz_decimals)) / (10 ** sz_decimals)
                size_to_round = min(size, max_rounded)
            
            # Затем округляем
            if round_up:
                # Округляем вверх для хеджирования (чтобы не оставлять нехеджированную часть)
                rounded_size = math.ceil(size_to_round * (10 ** sz_decimals)) / (10 ** sz_decimals)
                # Но не превышаем максимум
                if max_size is not None:
                    rounded_size = min(rounded_size, max_rounded)
            else:
                # Обычное округление
                rounded_size = round(size_to_round, sz_decimals)
            # Округляем цену до px_decimals знаков после запятой
            rounded_price = round(limit_price, px_decimals)
            
            # ВАЖНО: Ограничиваем размер максимальным значением (например, LP exposure)
            if max_size is not None:
                max_size_rounded = round(max_size, sz_decimals)
                if rounded_size > max_size_rounded:
                    logger.warning(f"[HyperliquidAPI] Размер {rounded_size:.{sz_decimals}f} превышает максимум {max_size_rounded:.{sz_decimals}f}, "
                                 f"ограничиваем до максимума")
                    rounded_size = max_size_rounded
            
            # Проверяем минимальный размер ордера в токенах
            min_size = 10 ** (-sz_decimals)
            if rounded_size < min_size:
                logger.warning(f"[HyperliquidAPI] Размер {rounded_size} меньше минимального {min_size}, увеличиваем до минимума")
                rounded_size = min_size
                # После увеличения до минимума снова проверяем максимум
                if max_size is not None:
                    max_size_rounded = round(max_size, sz_decimals)
                    if rounded_size > max_size_rounded:
                        error_msg = (f"Cannot increase size to minimum {rounded_size:.{sz_decimals}f} - exceeds max {max_size_rounded:.{sz_decimals}f}. "
                                   f"Original size: {size:.{sz_decimals}f}")
                        logger.error(f"[HyperliquidAPI] {error_msg}")
                        return OrderResult(
                            order_id="",
                            status="error",
                            message=error_msg
                        )
            
            # ВАЖНО: Проверяем минимальную стоимость ордера в USD (минимум 10 USDC по правилам Hyperliquid)
            # Увеличиваем размер до минимума, но НЕ превышая max_size (с небольшим допуском для округления)
            order_value_usd = rounded_size * rounded_price
            min_order_value_usd = 10.0  # Минимум 10 USDC
            
            if order_value_usd < min_order_value_usd:
                # Увеличиваем размер до минимума 10 USDC
                # ВАЖНО: округляем ВВЕРХ чтобы гарантированно превысить $10
                min_required_size = (min_order_value_usd + 0.5) / rounded_price  # +$0.5 запас
                min_required_size_rounded = math.ceil(min_required_size * (10 ** sz_decimals)) / (10 ** sz_decimals)
                
                # Для НАЧАЛЬНОГО хеджирования разрешаем превышение max_size
                # Это безопасно, т.к.:
                # 1. Это одноразовое превышение для старта
                # 2. Будущие ребалансы скорректируют позицию
                # 3. НЕ хеджировать вообще - БОЛЕЕ рискованно чем слегка перехеджировать
                if is_initial_hedge:
                    logger.warning(f"[HyperliquidAPI] ⚡ НАЧАЛЬНОЕ ХЕДЖИРОВАНИЕ: увеличиваем до минимума {min_required_size_rounded:.{sz_decimals}f} ASTER "
                                 f"(LP exposure: {max_size:.{sz_decimals}f} если указан)")
                    rounded_size = min_required_size_rounded
                # Проверяем, не превышает ли увеличенный размер максимум
                elif max_size is not None:
                    max_size_rounded = round(max_size, sz_decimals)
                    
                    # Допускаем небольшое превышение (до 5% или 1 ASTER) для достижения минимума 10 USDC
                    # Это необходимо, так как округление и минимум могут требовать небольшого превышения
                    # Для критических случаев (закрытие избытка) допускаем большее превышение
                    base_tolerance = max(max_size_rounded * 0.05, 1.0)  # 5% или 1 ASTER, что больше
                    
                    # Если max_size маленький (< 10 ASTER), увеличиваем tolerance для критических случаев
                    # Это необходимо для закрытия остатков, которые меньше минимума 10 USDC
                    if max_size_rounded < 10.0:
                        # Для маленьких остатков допускаем большее превышение
                        # Достаточно для достижения минимума 10 USDC (примерно 13 ASTER при цене ~0.81)
                        min_required_for_10_usd = 13.0  # ~13 ASTER для минимума 10 USDC при цене 0.8
                        tolerance = max(base_tolerance, min_required_for_10_usd - max_size_rounded)
                        logger.debug(f"[HyperliquidAPI] Маленький остаток {max_size_rounded:.2f} ASTER, увеличен tolerance до {tolerance:.2f} для достижения минимума 10 USDC")
                    else:
                        tolerance = base_tolerance
                    
                    max_allowed_with_tolerance = max_size_rounded + tolerance
                    
                    if min_required_size_rounded > max_allowed_with_tolerance:
                        # Превышение слишком большое - проверяем, не является ли это маленьким остатком
                        # Если остаток < 5% от max_size или < $5, то это незначительный остаток
                        remainder_pct = (max_size_rounded / min_required_size_rounded * 100) if min_required_size_rounded > 0 else 0
                        remainder_value_usd = max_size_rounded * rounded_price
                        
                        if remainder_pct < 30 or remainder_value_usd < 5.0:
                            # Это маленький остаток - возвращаем специальное сообщение для пропуска
                            error_msg = (f"Tiny remainder {max_size_rounded:.{sz_decimals}f} ASTER (${remainder_value_usd:.2f}) "
                                       f"< minimum {min_order_value_usd} USDC, but cannot increase to {min_required_size_rounded:.{sz_decimals}f} "
                                       f"without exceeding max. This remainder can be safely ignored.")
                            logger.warning(f"[HyperliquidAPI] {error_msg}")
                            return OrderResult(
                                order_id="",
                                status="error",
                                message=error_msg
                            )
                        else:
                            # Превышение слишком большое - отклоняем ордер
                            error_msg = (f"Order value {order_value_usd:.2f} USDC < minimum {min_order_value_usd} USDC, "
                                       f"but increasing to {min_required_size_rounded:.{sz_decimals}f} would exceed max {max_size_rounded:.{sz_decimals}f} "
                                       f"(with tolerance {tolerance:.{sz_decimals}f}). Original size: {size:.{sz_decimals}f}")
                            logger.error(f"[HyperliquidAPI] {error_msg}")
                            return OrderResult(
                                order_id="",
                                status="error",
                                message=error_msg
                            )
                    elif min_required_size_rounded > max_size_rounded:
                        # Небольшое превышение допустимо для достижения минимума
                        logger.warning(f"[HyperliquidAPI] Размер {min_required_size_rounded:.{sz_decimals}f} немного превышает max_size {max_size_rounded:.{sz_decimals}f} "
                                     f"для достижения минимума 10 USDC (превышение: {min_required_size_rounded - max_size_rounded:.{sz_decimals}f} ASTER)")
                        rounded_size = min_required_size_rounded
                    else:
                        # В пределах максимума - увеличиваем до минимума
                        rounded_size = min_required_size_rounded
                else:
                    # Нет ограничения max_size - просто увеличиваем до минимума
                    rounded_size = min_required_size_rounded
                
                logger.info(f"[HyperliquidAPI] Стоимость ордера {order_value_usd:.2f} USDC меньше минимума {min_order_value_usd} USDC, "
                           f"увеличиваем размер с {size:.{sz_decimals}f} до {rounded_size:.{sz_decimals}f} ASTER "
                           f"(стоимость: {rounded_size * rounded_price:.2f} USDC)")
            else:
                # Если размер достаточен, логируем для отладки
                logger.debug(f"[HyperliquidAPI] Размер ордера: {rounded_size:.{sz_decimals}f} ASTER, "
                           f"стоимость: {order_value_usd:.2f} USDC (исходный размер: {size:.{sz_decimals}f})")
            
            logger.info(f"[HyperliquidAPI] Размещение ордера через SDK: coin={aster_coin_name} "
                       f"{'BUY' if is_buy else 'SELL'} {rounded_size:.{sz_decimals}f} @ {rounded_price:.{px_decimals}f}")
            
            # Используем официальный SDK для размещения ордера
            # Формат: order(name, is_buy, sz, limit_px, order_type, reduce_only)
            # order_type должен быть объектом OrderType (TypedDict)
            # Создаем лимитный ордер с указанным TIF
            tif_normalized = tif.capitalize() if tif else "Gtc"  # "Gtc" или "Ioc"
            order_type: OrderType = {
                "limit": {
                    "tif": tif_normalized
                }
            }
            
            order_result = self.exchange.order(
                name=aster_coin_name,
                is_buy=is_buy,
                sz=rounded_size,
                limit_px=rounded_price,
                order_type=order_type,
                reduce_only=reduce_only
            )
            
            logger.debug(f"[HyperliquidAPI] Ответ SDK на ордер: {json.dumps(order_result, indent=2)}")
            
            # Обработка ответа SDK
            if isinstance(order_result, dict):
                # Проверяем структуру ответа SDK
                if "status" in order_result:
                    if order_result["status"] == "ok":
                        # Успешный ордер
                        response_data = order_result.get("response", {})
                        if "data" in response_data:
                            statuses = response_data["data"].get("statuses", [])
                            if statuses and len(statuses) > 0:
                                status = statuses[0]
                                
                                if "error" in status:
                                    error_msg = status["error"]
                                    logger.error(f"[HyperliquidAPI] Order error: {error_msg}")
                                    return OrderResult(
                                        order_id="",
                                        status="error",
                                        message=f"Order error: {error_msg}",
                                        raw_response=order_result
                                    )
                                
                                if "resting" in status:
                                    order_id = status["resting"].get("oid", "")
                                    logger.info(f"[HyperliquidAPI] Order placed successfully: {order_id}")
                                    return OrderResult(
                                        order_id=order_id,
                                        status="success",
                                        message="Order placed and resting",
                                        raw_response=order_result
                                    )
                                
                                if "filled" in status:
                                    filled = status["filled"]
                                    logger.info(f"[HyperliquidAPI] Order filled immediately")
                                    return OrderResult(
                                        order_id=status.get("oid", ""),
                                        status="filled",
                                        executed_size=float(filled.get("totalSz", size)),
                                        average_price=float(filled.get("avgPx", limit_price)),
                                        message="Order filled immediately",
                                        raw_response=order_result
                                    )
                    
                    elif order_result["status"] == "err":
                        error_msg = order_result.get("response", "Unknown error")
                        logger.error(f"[HyperliquidAPI] Order placement failed: {error_msg}")
                        return OrderResult(
                            order_id="",
                            status="error",
                            message=str(error_msg),
                            raw_response=order_result
                        )
            
            # Если структура не распознана
            logger.warning(f"[HyperliquidAPI] Unknown response structure: {order_result}")
            return OrderResult(
                order_id="",
                status="error",
                message=f"Unknown response structure: {type(order_result)}",
                raw_response=order_result
            )
        
        try:
            # НОВОЕ: Используем Circuit Breaker для защиты от API failures
            if hasattr(self.circuit_breaker, 'call_sync'):
                try:
                    # Используем синхронную версию circuit breaker для синхронной функции
                    return self.circuit_breaker.call_sync(_place_order_internal)
                except Exception as cb_error:
                    logger.error(f"[HyperliquidAPI] Circuit breaker blocked place_order: {cb_error}")
                    return OrderResult(
                        order_id="",
                        status="error",
                        message=f"Circuit breaker blocked: {str(cb_error)}"
                    )
            else:
                # Sync version (fallback) - вызываем напрямую без circuit breaker
                return _place_order_internal()
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка размещения ордера: {e}", exc_info=True)
            return OrderResult(
                order_id="",
                status="error",
                message=str(e)
            )
    
    def cancel_order(self, coin: str, order_id: str) -> bool:
        """Отмена ордера через SDK"""
        try:
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: exchange.cancel требует oid как int, а не str
            try:
                oid_int = int(order_id)
            except (ValueError, TypeError):
                logger.error(f"[HyperliquidAPI] Не удалось преобразовать order_id '{order_id}' в int")
                return False
            
            result = self.exchange.cancel(coin, oid_int)
            
            if isinstance(result, dict) and result.get("status") == "ok":
                logger.info(f"[HyperliquidAPI] Ордер {order_id} отменен")
                return True
            else:
                logger.error(f"[HyperliquidAPI] Ошибка отмены ордера: {result}")
                return False
                
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка отмены ордера: {e}", exc_info=True)
            return False
    
    def get_open_orders(self, coin: str = "ASTER") -> List[Dict]:
        """Получение открытых ордеров через SDK"""
        try:
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Используем info.open_orders() вместо user_state
            # user_state не содержит openOrders, нужно использовать специальный метод
            open_orders_raw = self.info.open_orders(self.wallet_address)
            logger.debug(f"[HyperliquidAPI] open_orders_raw type: {type(open_orders_raw)}, value: {str(open_orders_raw)[:200]}")
            open_orders = []
            
            # open_orders может быть списком или словарем
            if isinstance(open_orders_raw, list):
                orders_list = open_orders_raw
            elif isinstance(open_orders_raw, dict):
                # Если это словарь, возможно ордера в поле 'orders' или другом
                orders_list = open_orders_raw.get("orders", [])
                if not orders_list and isinstance(open_orders_raw.get("data"), list):
                    orders_list = open_orders_raw["data"]
                # Проверяем все ключи словаря
                if not orders_list:
                    logger.debug(f"[HyperliquidAPI] open_orders_raw keys: {list(open_orders_raw.keys())}")
            else:
                orders_list = []
            
            # Фильтруем по монете
            for order in orders_list:
                if isinstance(order, dict):
                    order_coin = order.get("coin", "")
                    if not coin or order_coin == coin or coin.upper() in order_coin.upper():
                        open_orders.append(order)
            
            if open_orders:
                logger.info(f"[HyperliquidAPI] Найдено {len(open_orders)} открытых ордеров для {coin}")
            else:
                logger.debug(f"[HyperliquidAPI] Нет открытых ордеров для {coin}")
            return open_orders
            
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка получения открытых ордеров: {e}", exc_info=True)
            return []
    
    def has_open_order(self, order_id: str, coin: str = "ASTER") -> bool:
        """Проверка, есть ли открытый ордер с указанным ID"""
        try:
            open_orders = self.get_open_orders(coin)
            order_id_str = str(order_id)
            
            for order in open_orders:
                # Проверяем разные возможные поля для ID ордера
                order_id_candidates = [
                    str(order.get("oid", "")),
                    str(order.get("orderId", "")),
                    str(order.get("id", "")),
                    str(order.get("cloid", "")),
                ]
                
                if order_id_str in order_id_candidates:
                    logger.debug(f"[HyperliquidAPI] Найден открытый ордер: ID={order_id_str}")
                    return True
            
            logger.debug(f"[HyperliquidAPI] Ордер {order_id_str} не найден среди открытых ордеров")
            return False
            
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка проверки открытого ордера: {e}")
            return False
    
    def get_orderbook(self, coin: str) -> Dict:
        """Получение стакана через SDK"""
        try:
            aster_coin_name = self.find_aster_coin_name()
            if not aster_coin_name:
                return {}
            
            # Используем SDK для получения стакана
            orderbook = self.info.l2_snapshot(aster_coin_name)
            
            if isinstance(orderbook, dict):
                return orderbook
            else:
                logger.warning(f"[HyperliquidAPI] Не удалось получить стакан для {aster_coin_name}")
                return {}
                
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка получения стакана: {e}")
            return {}
    
    def get_current_price(self, coin: str) -> float:
        """Получение текущей цены через SDK"""
        try:
            orderbook = self.get_orderbook(coin)
            
            if not orderbook or "levels" not in orderbook:
                logger.warning(f"[HyperliquidAPI] Пустой стакан для {coin}")
                return 0.0
            
            levels = orderbook.get("levels", [])
            if len(levels) >= 2:
                bids = levels[0]
                asks = levels[1]
                
                if bids and len(bids) > 0 and asks and len(asks) > 0:
                    if isinstance(bids[0], dict):
                        best_bid = float(bids[0].get("px", 0))
                    else:
                        best_bid = float(bids[0][0]) if isinstance(bids[0], list) else 0
                    
                    if isinstance(asks[0], dict):
                        best_ask = float(asks[0].get("px", 0))
                    else:
                        best_ask = float(asks[0][0]) if isinstance(asks[0], list) else 0
                    
                    if best_bid > 0 and best_ask > 0:
                        mid_price = (best_bid + best_ask) / 2
                        logger.debug(f"[HyperliquidAPI] Цена {coin}: bid={best_bid:.4f}, ask={best_ask:.4f}, mid={mid_price:.4f}")
                        return mid_price
            
            logger.warning(f"[HyperliquidAPI] Не удалось получить цену из стакана")
            return 0.0
            
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка получения цены: {e}")
            return 0.0
    
    def test_connection(self, use_cache: bool = False) -> bool:
        """Проверка соединения через SDK"""
        try:
            # Используем кэшированный метод поиска ASTER (не перебираем все монеты)
            aster_coin_name = self.find_aster_coin_name()
            if not aster_coin_name:
                logger.error("[HyperliquidAPI] ASTER не найден в списке доступных монет")
                return False
            
            if use_cache:
                # При использовании кеша проверяем только наличие кешированных данных
                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Увеличено время кеша до 1 часа (3600s)
                cache_max_age = 3600  # 1 час вместо 2 минут
                cache_age = time.time() - (self.balance_cache.get("timestamp", 0) or 0)
                if cache_age < cache_max_age and self.balance_cache.get("data") is not None:
                    logger.debug(f"[HyperliquidAPI] test_connection (cached): баланс={self.balance_cache.get('data', 0):.2f} USDC, возраст кеша: {cache_age:.0f}s")
                    return True
                else:
                    logger.warning(f"[HyperliquidAPI] test_connection (cache expired): cache_age={cache_age:.0f}s > {cache_max_age}s")
                    return False
            
            balance = self.get_balance()
            price = self.get_current_price("ASTER")
            
            if balance > 0 and price > 0:
                logger.info(f"[HyperliquidAPI] Соединение OK: баланс={balance:.2f} USDC, цена ASTER={price:.6f}")
                return True
            else:
                logger.warning(f"[HyperliquidAPI] Проблемы с соединением: баланс={balance:.2f}, цена={price:.6f}")
                return False
                
        except Exception as e:
            logger.error(f"[HyperliquidAPI] Ошибка проверки соединения: {e}")
            return False
    
    def get_min_order_size(self, coin: str) -> float:
        """Минимальный размер ордера"""
        min_sizes = {
            "ASTER": 0.01,
            "ETH": 0.001,
            "BTC": 0.0001,
        }
        
        return min_sizes.get(coin.upper(), 0.01)
    
    def debug_order_request(self, is_buy: bool, size: float, limit_price: float) -> Dict:
        """Отладочный метод (оставлен для совместимости)"""
        aster_asset_id = self.find_aster_asset_id()
        if aster_asset_id is None:
            logger.error("[HyperliquidAPI] Cannot find ASTER asset ID")
            return {}
        
        logger.info(f"[HyperliquidAPI DEBUG] Order params: asset_id={aster_asset_id}, "
                   f"side={'BUY' if is_buy else 'SELL'}, size={size}, price={limit_price}")
        return {}

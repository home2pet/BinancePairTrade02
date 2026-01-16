import asyncio
import logging
import time
import random
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass

logger = logging.getLogger("realistic_execution")

@dataclass
class OrderRecord:
    timestamp: float
    coin: str
    side: str
    requested_size: float
    executed_size: float
    limit_price: float
    actual_price: float
    execution_time: float
    status: str

class RealisticOrderExecution:
    """РЕАЛЬНОЕ исполнение ордеров через Hyperliquid API
    
    ОПТИМИЗАЦИЯ: Максимизация соотношения maker ордеров для экономии на комиссиях:
    - Maker комиссия: 0.02% (экономия 33% по сравнению с taker 0.03%)
    - Прогрессивное ценообразование: постепенное сближение с mid ценой
    - Оптимальное время ожидания: 15 секунд между попытками (баланс между скоростью и экономией)
    - Несколько попыток: 5 попыток для maker, 5 попыток для IOC перед отказом
    """
    
    def __init__(self, config: dict, hyper_api, watchdog_callback=None):
        self.config = config
        self.hyper_api = hyper_api
        self.order_history: List[OrderRecord] = []
        # ОПТИМИЗАЦИЯ: Статистика maker/taker для мониторинга
        self.maker_count = 0
        self.taker_count = 0
        self.total_maker_fees_saved = 0.0  # Экономия на комиссиях при maker ордерах
        
        # НОВОЕ: Трекинг pending orders и partial fills
        self.pending_orders = {}  # order_id -> OrderRecord
        self.partial_fills = {}   # order_id -> List[Dict] (fills)
        
        # КРИТИЧЕСКОЕ: Callback для обновления watchdog во время длительных операций
        self.watchdog_callback = watchdog_callback
    
    async def handle_partial_fill(self, order_id: str, fill_data: dict):
        """
        НОВОЕ: Обработка partial fill через WebSocket userFills
        
        Args:
            order_id: ID ордера
            fill_data: Данные о fill из WebSocket
        """
        if order_id not in self.pending_orders:
            logger.debug(f"[RealExecution] Partial fill для неизвестного ордера: {order_id}")
            return
        
        fill_size = float(fill_data.get('sz', 0))
        fill_price = float(fill_data.get('px', 0))
        
        if order_id not in self.partial_fills:
            self.partial_fills[order_id] = []
        
        self.partial_fills[order_id].append({
            'size': fill_size,
            'price': fill_price,
            'timestamp': time.time()
        })
        
        logger.info(
            f"[RealExecution] Partial fill: order_id={order_id}, "
            f"filled={fill_size:.4f}, price={fill_price:.4f}, "
            f"total_fills={len(self.partial_fills[order_id])}"
        )
        
        # Обновляем executed_size в pending order
        order_record = self.pending_orders[order_id]
        order_record.executed_size += fill_size
        
        # Пересчитываем average_price
        total_value = sum(f['size'] * f['price'] for f in self.partial_fills[order_id])
        order_record.actual_price = total_value / order_record.executed_size if order_record.executed_size > 0 else fill_price
        
        # Если полностью заполнен
        if order_record.executed_size >= order_record.requested_size * 0.98:
            logger.info(f"[RealExecution] Order {order_id} полностью исполнен через partial fills")
            order_record.status = "filled"
            # Удаляем из pending
            del self.pending_orders[order_id]
            del self.partial_fills[order_id]
        
    async def execute_order(
        self,
        coin: str,
        is_buy: bool,
        sz: float,
        limit_px: float,
        max_size: Optional[float] = None,
        round_up: bool = False,
        is_initial_hedge: bool = False,
        is_critical: bool = False,
        use_maker_price: bool = True,
        reduce_only: bool = False
    ) -> Dict[str, Any]:
        """РЕАЛЬНОЕ исполнение ордера через Hyperliquid API"""
        
        start_time = time.time()
        
        try:
            logger.info(f"[RealExecution] Executing REAL order: {coin} {'BUY' if is_buy else 'SELL'} {sz:.4f} @ {limit_px:.4f}"
                       f"{' [INITIAL HEDGE]' if is_initial_hedge else ''}")
            
            # ОПТИМИЗАЦИЯ: Параметры управления ордерами для увеличения соотношения maker ордеров
            order_mgmt = self.config.get("order_management", {}) if isinstance(self.config, dict) else {}
            maker_attempts = int(order_mgmt.get("maker_attempts", 5))  # Увеличено до 5 попыток для maker
            maker_wait_sec = float(order_mgmt.get("maker_wait_sec", 15.0))  # 15 секунд ожидания между попытками (оптимально для быстрого исполнения)
            use_progressive_pricing = bool(order_mgmt.get("maker_progressive_pricing", True))
            maker_price_steps = order_mgmt.get("maker_price_steps", [0.0005, 0.001, 0.002])  # Постепенное сближение с mid
            use_ioc_on_fallback = bool(order_mgmt.get("use_ioc_on_fallback", True))
            min_maker_probability = float(order_mgmt.get("min_maker_probability", 0.3))  # 30% вероятность
            
            # Функция для чтения текущего размера шорта (abs) по ASTER
            def _get_short_abs() -> float:
                try:
                    positions = self.hyper_api.get_positions("ASTER")
                    for p in positions:
                        s = float(p.get("size", 0) or 0)
                        if s < 0:
                            return abs(s)
                    return 0.0
                except Exception:
                    return 0.0
            
            before_short_abs = _get_short_abs()
            remaining = float(sz)
            total_executed = 0.0
            last_avg_px = 0.0
            
            # ОПТИМИЗАЦИЯ 7: Оптимизация размера хеджа с учетом slippage
            # ОПТИМИЗИРОВАНО: Разбиваем на 3-5 частей по 20-30% от объема для минимизации slippage
            MAX_ORDER_SIZE_FOR_SLIPPAGE = float(self.config.get("max_order_size_for_slippage_aster", 100.0))
            ORDER_SPLIT_COUNT = int(self.config.get("order_split_count", 3))  # 3-5 частей
            ORDER_SPLIT_RATIO = float(self.config.get("order_split_ratio", 0.25))  # 25% = 4 части
            DISABLE_ORDER_SPLITTING = bool(self.config.get("disable_order_splitting", False))  # Полное отключение разбиения
            
            # КРИТИЧЕСКОЕ: Если разбиение отключено или критический случай - не разбиваем
            should_split_order = (not DISABLE_ORDER_SPLITTING and 
                                 remaining > MAX_ORDER_SIZE_FOR_SLIPPAGE and 
                                 not is_critical)
            split_orders = []
            
            if should_split_order:
                # ОПТИМИЗАЦИЯ: Разбиваем на 3-5 частей по 20-30% от объема
                num_splits = min(max(ORDER_SPLIT_COUNT, 3), 5)  # От 3 до 5 частей
                split_size = remaining / num_splits
                
                # Альтернативный вариант: разбиение по фиксированному соотношению
                # split_size = remaining * ORDER_SPLIT_RATIO
                # num_splits = max(3, int(remaining / split_size))
                
                logger.info(f"[RealExecution] ОПТИМИЗАЦИЯ 7: Разбиваем ордер {remaining:.4f} ASTER на {num_splits} частей "
                           f"по ~{split_size:.4f} ASTER ({split_size/remaining*100:.1f}% от объема) для минимизации slippage")
                split_orders = [split_size] * (num_splits - 1) + [remaining - split_size * (num_splits - 1)]
            else:
                split_orders = [remaining]  # Один ордер
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Используем агрессивную стратегию исполнения
            # 1) Сначала пробуем maker ордер (GTC) с минимальным offset (0.1%) для быстрого исполнения
            # 2) Если не исполняется за 3 секунды - отменяем и переключаемся на IOC с mid price
            # 3) Для критических случаев сразу используем IOC
            
            order_value_usd = remaining * limit_px
            MIN_ORDER_VALUE_USD = 10.0
            
            # Для критических случаев или малых размеров сразу используем IOC
            use_ioc_immediately = is_critical or (order_value_usd < MIN_ORDER_VALUE_USD * 1.2)
            
            if use_ioc_immediately:
                # IOC для критических случаев - быстрое исполнение с агрессивной ценой
                logger.info(f"[RealExecution] 🔥 КРИТИЧЕСКИЙ СЛУЧАЙ: Используем IOC для быстрого исполнения")
                
                # Получаем актуальные bid/ask для агрессивной цены через orderbook
                orderbook = self.hyper_api.get_orderbook(coin)
                best_bid, best_ask = 0.0, 0.0
                if orderbook and "levels" in orderbook:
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
                    # КРИТИЧЕСКОЕ: Для SELL используем цену ЗНАЧИТЕЛЬНО НИЖЕ bid (0.5%) для гарантированного исполнения
                    # Для BUY используем цену ЗНАЧИТЕЛЬНО ВЫШЕ ask (0.5%) для гарантированного исполнения
                    if is_buy:
                        aggressive_price = best_ask * 1.005  # 0.5% выше ask для гарантированного исполнения BUY
                    else:
                        aggressive_price = best_bid * 0.995  # 0.5% ниже bid для гарантированного исполнения SELL
                    
                    logger.info(f"[RealExecution] 🔥 IOC с агрессивной ценой: ${aggressive_price:.6f} (bid: ${best_bid:.6f}, ask: ${best_ask:.6f})")
                    limit_px = aggressive_price  # Используем агрессивную цену
                
                execution_result = self.hyper_api.place_order(
                    coin=coin,
                    is_buy=is_buy,
                    size=remaining,
                    limit_price=limit_px,
                    max_size=max_size,
                    round_up=round_up,
                    is_initial_hedge=is_initial_hedge,
                    is_critical=True,
                    use_maker_price=False,  # Используем агрессивную цену для IOC
                    reduce_only=reduce_only,
                    tif="Ioc"  # IOC для быстрого исполнения
                )
                
                executed_size = execution_result.executed_size if execution_result.executed_size > 0 else 0.0
                avg_price = execution_result.average_price if execution_result.average_price > 0 else limit_px
                is_success = execution_result.status in ("success", "filled")
                
                if is_success and executed_size > 0:
                    trade_value_usd = executed_size * avg_price
                    fee_pct = 0.0003  # IOC = taker комиссия ~0.03% (выше чем maker 0.02%)
                    fee_usd = trade_value_usd * fee_pct
                    slippage_pct = abs((avg_price - limit_px) / limit_px * 100) if limit_px > 0 else 0
                    
                    # ОПТИМИЗАЦИЯ: Отслеживание статистики maker/taker
                    self.taker_count += 1
                    taker_fee = fee_usd
                    maker_fee = trade_value_usd * 0.0002  # Maker комиссия 0.02%
                    saved = taker_fee - maker_fee  # Экономия при использовании maker
                    
                    logger.info(f"[RealExecution] ✅ IOC ордер исполнен (TAKER): {executed_size:.4f} ASTER @ ${avg_price:.6f}, "
                              f"комиссия: ${fee_usd:.4f} ({fee_pct*100:.3f}%), проскальзывание: {slippage_pct:.3f}%")
                    logger.info(f"[RealExecution] 💡 ОПТИМИЗАЦИЯ: При использовании maker комиссия была бы ${maker_fee:.4f} "
                              f"(экономия ${saved:.4f}, maker/taker: {self.maker_count}/{self.taker_count})")
                    
                    # ФИНАНСОВЫЙ УЧЁТ: Записываем slippage в Ledger
                    if hasattr(self, 'slippage_tracker'):
                        from slippage_tracker import DEX
                        self.slippage_tracker.record_slippage(
                            dex=DEX.HYPER,
                            expected_price=limit_px,
                            execution_price=avg_price,
                            notional=trade_value_usd,
                            side="buy" if is_buy else "sell",
                            coin=coin
                        )
                    
                    # НОВОЕ: Записываем hedge execution costs в Financial Ledger
                    try:
                        if hasattr(self, 'financial_ledger') and self.financial_ledger:
                            import time
                            from financial_ledger import TransactionType
                            
                            # Комиссия хеджа
                            self.financial_ledger.record_transaction(
                                TransactionType.HEDGE_TRADE_FEE,
                                -fee_usd,  # Отрицательное (затрата)
                                f"Hedge trade fee: {coin} {executed_size:.4f} @ ${avg_price:.6f}",
                                metadata={
                                    "instrument": coin,
                                    "notional_usd": trade_value_usd,
                                    "fee_usd": fee_usd,
                                    "timestamp": time.time(),
                                    "is_maker": False,  # IOC = taker
                                    "side": "buy" if is_buy else "sell"
                                },
                                notional=trade_value_usd
                            )
                            
                            # Slippage хеджа
                            if slippage_pct > 0 and limit_px > 0:
                                slippage_usd = abs(avg_price - limit_px) * executed_size
                                if slippage_usd > 0.001:  # Минимальный порог
                                    self.financial_ledger.record_transaction(
                                        TransactionType.HEDGE_EXECUTION_SLIPPAGE,
                                        -slippage_usd,  # Отрицательное (затрата)
                                        f"Hedge execution slippage: {coin} {executed_size:.4f}",
                                        metadata={
                                            "instrument": coin,
                                            "notional_usd": trade_value_usd,
                                            "slippage_usd": slippage_usd,
                                            "slippage_pct": slippage_pct,
                                            "expected_price": limit_px,
                                            "execution_price": avg_price,
                                            "timestamp": time.time()
                                        },
                                        expected_price=limit_px,
                                        execution_price=avg_price,
                                        notional=trade_value_usd
                                    )
                    except Exception as ledger_error:
                        logger.debug(f"[RealExecution] Ошибка записи hedge costs в ledger: {ledger_error}")
                    
                    order_record = OrderRecord(
                        timestamp=start_time,
                        coin=coin,
                        side="BUY" if is_buy else "SELL",
                        requested_size=sz,
                        executed_size=executed_size,
                        limit_price=limit_px,
                        actual_price=avg_price,
                        execution_time=time.time() - start_time,
                        status="filled"
                    )
                    self.order_history.append(order_record)
                    
                    return {
                        "status": "ok",
                        "executed_sz": executed_size,
                        "avg_px": avg_price,
                        "order_record": order_record,
                        "message": execution_result.message,
                        "fee_usd": fee_usd,
                        "slippage_pct": slippage_pct
                    }
                else:
                    logger.warning(f"[RealExecution] ⚠️ IOC ордер не исполнен: {execution_result.message}")
                    # КРИТИЧЕСКОЕ: Пробуем несколько раз с все более агрессивными ценами
                    max_ioc_retries = 5  # Максимум 5 попыток с разными ценами
                    ioc_retry = 0
                    ioc_executed = False
                    
                    while ioc_retry < max_ioc_retries and not ioc_executed and remaining > 0:
                        ioc_retry += 1
                        # Получаем СВЕЖИЕ bid/ask для каждой попытки
                        orderbook = self.hyper_api.get_orderbook(coin)
                        best_bid, best_ask = 0.0, 0.0
                        if orderbook and "levels" in orderbook:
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
                            # КРИТИЧЕСКОЕ: Увеличиваем агрессивность с каждой попыткой
                            # Попытка 1: 0.5% выше/ниже
                            # Попытка 2: 1.0% выше/ниже
                            # Попытка 3: 1.5% выше/ниже (максимально агрессивно)
                            price_offset = 0.005 + (ioc_retry - 1) * 0.005  # 0.5%, 1.0%, 1.5%
                            
                            if is_buy:
                                aggressive_price = best_ask * (1.0 + price_offset)  # Выше ask для гарантированного исполнения BUY
                            else:
                                aggressive_price = best_bid * (1.0 - price_offset)  # Ниже bid для гарантированного исполнения SELL
                            
                            logger.warning(f"[RealExecution] 🔥 Попытка IOC #{ioc_retry}/{max_ioc_retries} с АГРЕССИВНОЙ ценой: ${aggressive_price:.6f} "
                                         f"(offset: {price_offset*100:.2f}%, bid: ${best_bid:.6f}, ask: ${best_ask:.6f})")
                            
                            retry_result = self.hyper_api.place_order(
                                coin=coin,
                                is_buy=is_buy,
                                size=remaining,
                                limit_price=aggressive_price,
                                max_size=max_size,
                                round_up=round_up,
                                is_initial_hedge=is_initial_hedge,
                                is_critical=True,
                                use_maker_price=False,
                                reduce_only=reduce_only,
                                tif="Ioc"  # IOC для быстрого исполнения
                            )
                            
                            if retry_result.status in ("success", "filled") and retry_result.executed_size > 0:
                                executed_size = retry_result.executed_size
                                avg_price = retry_result.average_price if retry_result.average_price > 0 else aggressive_price
                                
                                order_record = OrderRecord(
                                    timestamp=start_time,
                                    coin=coin,
                                    side="BUY" if is_buy else "SELL",
                                    requested_size=sz,
                                    executed_size=executed_size,
                                    limit_price=aggressive_price,
                                    actual_price=avg_price,
                                    execution_time=time.time() - start_time,
                                    status="filled"
                                )
                                self.order_history.append(order_record)
                                
                                return {
                                    "status": "ok",
                                    "executed_sz": executed_size,
                                    "avg_px": avg_price,
                                    "order_record": order_record,
                                    "message": retry_result.message,
                                    "fee_usd": executed_size * avg_price * 0.0003,
                                    "slippage_pct": abs((avg_price - limit_px) / limit_px * 100) if limit_px > 0 else 0
                                }
                            elif "could not immediately match" in retry_result.message.lower():
                                logger.warning(f"[RealExecution] ⚠️ IOC попытка #{ioc_retry} не исполнена: {retry_result.message}. Пробуем еще агрессивнее...")
                                await self._sleep_with_watchdog(0.5)  # Небольшая пауза перед следующей попыткой
                            else:
                                logger.warning(f"[RealExecution] ⚠️ IOC попытка #{ioc_retry} ошибка: {retry_result.message}")
                                break
                        else:
                            logger.error(f"[RealExecution] ❌ Не удалось получить bid/ask для попытки #{ioc_retry}")
                            break
            
            # 2) Некритический случай: пробуем maker ордер, но с автоматическим переключением на IOC
            aster_coin_name = None
            try:
                aster_coin_name = self.hyper_api.find_aster_coin_name()
            except Exception:
                aster_coin_name = None
            
            maker_order_id = None
            maker_executed = False
            
            # ОПТИМИЗАЦИЯ: Улучшенная стратегия maker ордеров для увеличения их соотношения
            # Используем постепенное сближение с mid ценой для максимизации шансов на maker исполнение
            logger.info(f"[RealExecution] ОПТИМИЗАЦИЯ: Пробуем maker ордера с прогрессивным ценообразованием...")
            
            # Получаем свежие bid/ask для расчета mid цены
            orderbook = self.hyper_api.get_orderbook(coin)
            best_bid, best_ask, mid_price = 0.0, 0.0, 0.0
            if orderbook and "levels" in orderbook:
                levels = orderbook.get("levels", [])
                if len(levels) >= 2:
                    bids = levels[0]
                    asks = levels[1]
                    if bids and len(bids) > 0 and asks and len(asks) > 0:
                        if isinstance(bids[0], dict):
                            best_bid = float(bids[0].get("px", 0))
                            bid_sz = float(bids[0].get("sz", 0))
                        else:
                            best_bid = float(bids[0][0]) if isinstance(bids[0], list) else 0
                            bid_sz = float(bids[0][1]) if len(bids[0]) > 1 else 0
                        if isinstance(asks[0], dict):
                            best_ask = float(asks[0].get("px", 0))
                            ask_sz = float(asks[0].get("sz", 0))
                        else:
                            best_ask = float(asks[0][0]) if isinstance(asks[0], list) else 0
                            ask_sz = float(asks[0][1]) if len(asks[0]) > 1 else 0
                        
                        # Рассчитываем mid цену (взвешенное среднее для более точного расчета)
                        if best_bid > 0 and best_ask > 0:
                            if bid_sz > 0 and ask_sz > 0:
                                # Взвешенное среднее по размеру ликвидности
                                total_sz = bid_sz + ask_sz
                                mid_price = (best_bid * ask_sz + best_ask * bid_sz) / total_sz
                            else:
                                mid_price = (best_bid + best_ask) / 2.0
            
            if best_bid > 0 and best_ask > 0 and mid_price > 0:
                # ОПТИМИЗАЦИЯ: Используем mid цену как базу для maker ордеров
                # Для BUY: размещаем немного ниже mid (чтобы стать maker)
                # Для SELL: размещаем немного выше mid (чтобы стать maker)
                # Начинаем с минимального offset (0.05%), постепенно увеличиваем при неисполнении
                
                if use_progressive_pricing and len(maker_price_steps) > 0:
                    # Используем первый шаг для начальной попытки (самый близкий к mid)
                    initial_offset = maker_price_steps[0]
                else:
                    initial_offset = maker_price_offset_pct if isinstance(self.config, dict) else 0.001
                
                # ОПТИМИЗАЦИЯ: Размещаем maker ордер ближе к mid цене для большей вероятности исполнения
                if is_buy:
                    # Для BUY: цена чуть ниже mid, чтобы стать maker (другие BUY ордера исполнят наш)
                    maker_price = mid_price * (1.0 - initial_offset)  # 0.05% ниже mid
                else:
                    # Для SELL: цена чуть выше mid, чтобы стать maker (другие SELL ордера исполнят наш)
                    maker_price = mid_price * (1.0 + initial_offset)  # 0.05% выше mid
                
                # Проверяем, что цена все еще в разумных пределах (не слишком далеко от bid/ask)
                if is_buy:
                    # Для BUY не должна быть ниже best_bid (иначе не исполнится как maker)
                    maker_price = max(maker_price, best_bid * 1.0001)  # Минимум 0.01% выше bid
                else:
                    # Для SELL не должна быть выше best_ask (иначе не исполнится как maker)
                    maker_price = min(maker_price, best_ask * 0.9999)  # Максимум 0.01% ниже ask
                
                logger.info(f"[RealExecution] ОПТИМИЗАЦИЯ: Maker ордер с прогрессивной ценой: ${maker_price:.6f} "
                          f"(mid: ${mid_price:.6f}, bid: ${best_bid:.6f}, ask: ${best_ask:.6f}, offset: {initial_offset*100:.3f}%)")
                limit_px = maker_price  # Используем оптимизированную maker цену
            elif best_bid > 0 and best_ask > 0:
                # Fallback: используем старую логику если mid_price не рассчитан
                if is_buy:
                    aggressive_price = best_ask * 1.0005  # 0.05% выше ask
                else:
                    aggressive_price = best_bid * 0.9995  # 0.05% ниже bid
                logger.info(f"[RealExecution] GTC ордер с агрессивной ценой: ${aggressive_price:.6f} (bid: ${best_bid:.6f}, ask: ${best_ask:.6f})")
                limit_px = aggressive_price
            
            # ОПТИМИЗАЦИЯ 7: Выполняем разбитые ордера последовательно для минимизации slippage
            split_order_ids = []  # Трекинг ID всех размещенных ордеров
            for split_idx, split_size in enumerate(split_orders):
                if split_size <= 0:
                    continue
                
                if len(split_orders) > 1:
                    logger.info(f"[RealExecution] ОПТИМИЗАЦИЯ 7: Выполняем часть {split_idx + 1}/{len(split_orders)}: {split_size:.4f} ASTER")
                
                maker_result = self.hyper_api.place_order(
                    coin=coin,
                    is_buy=is_buy,
                    size=split_size,
                    limit_price=limit_px,
                    max_size=max_size,
                    round_up=round_up,
                    is_initial_hedge=is_initial_hedge,
                    is_critical=False,
                    use_maker_price=False,  # Используем агрессивную цену напрямую
                    reduce_only=reduce_only,
                    tif="Gtc"  # GTC для гарантированного исполнения
                )
                
                # Если сразу filled — отлично
                if maker_result.status == "filled":
                    executed = maker_result.executed_size if maker_result.executed_size > 0 else split_size
                    total_executed += executed
                    split_avg_px = maker_result.average_price if maker_result.average_price > 0 else limit_px
                    # Взвешенное среднее для расчета общей средней цены
                    if total_executed > 0:
                        last_avg_px = ((last_avg_px * (total_executed - executed)) + (split_avg_px * executed)) / total_executed
                    else:
                        last_avg_px = split_avg_px
                    remaining = max(0.0, sz - total_executed)
                    if split_idx == len(split_orders) - 1:
                        maker_executed = True
                    logger.info(f"[RealExecution] ✅ Maker ордер часть {split_idx + 1} исполнена: {executed:.4f} ASTER @ ${split_avg_px:.6f}")
                    
                    # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Отменяем все остальные открытые ордера после исполнения
                    if total_executed >= sz * 0.95:  # Если исполнено достаточно
                        try:
                            open_orders = self.hyper_api.get_open_orders(coin)
                            if open_orders:
                                logger.warning(f"[RealExecution] ⚠️ После исполнения найдено {len(open_orders)} открытых ордеров. Отменяем их...")
                                for order in open_orders:
                                    order_id = order.get("oid") or order.get("orderId") or order.get("id") or order.get("cloid")
                                    if order_id:
                                        try:
                                            self.hyper_api.cancel_order(coin, str(order_id))
                                            logger.info(f"[RealExecution] ✅ Отменен ордер {order_id}")
                                        except Exception as e:
                                            logger.warning(f"[RealExecution] Ошибка отмены ордера {order_id}: {e}")
                        except Exception as e:
                            logger.warning(f"[RealExecution] Ошибка проверки открытых ордеров: {e}")
                    
                    # Небольшая пауза между частями для минимизации влияния на рынок
                    if split_idx < len(split_orders) - 1:
                        await asyncio.sleep(0.5)
                elif maker_result.status == "success" and maker_result.order_id:
                    # Ордер размещен, но не исполнен сразу - сохраняем ID и продолжаем
                    split_order_ids.append(maker_result.order_id)
                    if split_idx == len(split_orders) - 1:
                        maker_order_id = maker_result.order_id
                    # Продолжаем обработку после цикла
                else:
                    # Если не исполнен, пробуем IOC для этой части
                    logger.warning(f"[RealExecution] Maker ордер часть {split_idx + 1} не исполнен, пробуем IOC...")
                    # Если это последняя часть - обрабатываем как обычно
                    if split_idx == len(split_orders) - 1 and maker_result.status == "success" and maker_result.order_id:
                        maker_order_id = maker_result.order_id
                    break  # Прерываем цикл разбитых ордеров, переходим к IOC
            
            # Если все разбитые ордера исполнены, возвращаем результат
            if len(split_orders) > 1 and total_executed >= sz * 0.95:  # 95% исполнено
                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Отменяем все открытые ордера после успешного исполнения
                try:
                    open_orders = self.hyper_api.get_open_orders(coin)
                    if open_orders:
                        logger.warning(f"[RealExecution] ⚠️ После исполнения всех частей найдено {len(open_orders)} открытых ордеров. Отменяем их...")
                        for order in open_orders:
                            order_id = order.get("oid") or order.get("orderId") or order.get("id") or order.get("cloid")
                            if order_id:
                                try:
                                    self.hyper_api.cancel_order(coin, str(order_id))
                                    logger.info(f"[RealExecution] ✅ Отменен ордер {order_id}")
                                except Exception as e:
                                    logger.warning(f"[RealExecution] Ошибка отмены ордера {order_id}: {e}")
                except Exception as e:
                    logger.warning(f"[RealExecution] Ошибка проверки открытых ордеров: {e}")
                
                trade_value_usd = total_executed * last_avg_px
                fee_pct = 0.0002  # Maker комиссия ~0.02% (ОПТИМИЗАЦИЯ: maker ордера)
                fee_usd = trade_value_usd * fee_pct
                slippage_pct = abs((last_avg_px - limit_px) / limit_px * 100) if limit_px > 0 else 0
                
                # ОПТИМИЗАЦИЯ: Отслеживание статистики maker/taker
                self.maker_count += 1
                taker_fee = trade_value_usd * 0.0003  # Taker комиссия 0.03%
                saved = taker_fee - fee_usd  # Экономия при использовании maker
                self.total_maker_fees_saved += saved
                
                logger.info(f"[RealExecution] ✅ ОПТИМИЗАЦИЯ 7: Все разбитые ордера исполнены как MAKER: {total_executed:.4f} ASTER @ ${last_avg_px:.6f} "
                          f"(средняя), комиссия: ${fee_usd:.4f} ({fee_pct*100:.3f}%), экономия: ${saved:.4f}")
                logger.info(f"[RealExecution] 📊 Статистика maker/taker: {self.maker_count} maker, {self.taker_count} taker, "
                          f"экономия на комиссиях: ${self.total_maker_fees_saved:.4f} USDC")
                
                order_record = OrderRecord(
                    timestamp=start_time,
                    coin=coin,
                    side="BUY" if is_buy else "SELL",
                    requested_size=sz,
                    executed_size=total_executed,
                    limit_price=limit_px,
                    actual_price=last_avg_px,
                    execution_time=time.time() - start_time,
                    status="filled"
                )
                self.order_history.append(order_record)
                
                return {
                    "status": "ok",
                    "executed_sz": total_executed,
                    "avg_px": last_avg_px,
                    "order_record": order_record,
                    "message": "Split orders executed",
                    "fee_usd": fee_usd,
                    "slippage_pct": slippage_pct
                }
            
            # Продолжаем обычную логику для неисполненных частей
            if remaining <= 0:
                remaining = sz - total_executed
                trade_value_usd = total_executed * last_avg_px
                fee_pct = 0.0002  # Maker комиссия ~0.02% (ОПТИМИЗАЦИЯ: maker ордера)
                fee_usd = trade_value_usd * fee_pct
                slippage_pct = abs((last_avg_px - limit_px) / limit_px * 100) if limit_px > 0 else 0
                
                logger.info(f"[RealExecution] ✅ ОПТИМИЗАЦИЯ 7: Все разбитые ордера исполнены как MAKER: {total_executed:.4f} ASTER @ ${last_avg_px:.6f} "
                          f"(средняя), комиссия: ${fee_usd:.4f} ({fee_pct*100:.3f}%)")
                
                # ФИНАНСОВЫЙ УЧЁТ: Записываем slippage в Ledger
                if hasattr(self, 'slippage_tracker'):
                    from slippage_tracker import DEX
                    trade_value_usd = total_executed * last_avg_px
                    self.slippage_tracker.record_slippage(
                        dex=DEX.HYPER,
                        expected_price=limit_px,
                        execution_price=last_avg_px,
                        notional=trade_value_usd,
                        side="buy" if is_buy else "sell",
                        coin=coin
                    )
                
                order_record = OrderRecord(
                    timestamp=start_time,
                    coin=coin,
                    side="BUY" if is_buy else "SELL",
                    requested_size=sz,
                    executed_size=total_executed,
                    limit_price=limit_px,
                    actual_price=last_avg_px,
                    execution_time=time.time() - start_time,
                    status="filled"
                )
                self.order_history.append(order_record)
                
                return {
                    "status": "ok",
                    "executed_sz": total_executed,
                    "avg_px": last_avg_px,
                    "order_record": order_record,
                    "message": "Split orders executed",
                    "fee_usd": fee_usd,
                    "slippage_pct": slippage_pct
                }
            
            # Обычная логика для неразбитых ордеров или неисполненных частей
            # Если ордера были разбиты и не все исполнены, или это один ордер
            if not use_ioc_immediately and remaining > 0:
                # ОПТИМИЗАЦИЯ: Улучшенная логика maker ордеров с прогрессивным ценообразованием
                # Пробуем несколько раз с постепенным сближением цены к mid для увеличения шансов на maker исполнение
                maker_attempt_made = False
                for maker_attempt in range(maker_attempts):
                    if remaining <= 0:
                        break
                    
                    # Если был размещен ордер в предыдущей попытке, проверяем его статус
                    if 'maker_order_id' in locals() and maker_order_id:
                        # Проверяем, исполнен ли ордер
                        if not self.hyper_api.has_open_order(maker_order_id, coin):
                            logger.info(f"[RealExecution] ✅ Maker ордер #{maker_order_id} исполнен!")
                            # Ордер исполнен - получаем детали из позиции
                            positions = self.hyper_api.get_positions(coin)
                            current_short = 0.0
                            for p in positions:
                                s = float(p.get("size", 0) or 0)
                                if s < 0:
                                    current_short = abs(s)
                                    break
                            
                            # Оцениваем исполненное количество
                            executed_estimate = abs(current_short - before_short_abs)
                            if executed_estimate > 0:
                                total_executed += executed_estimate
                                remaining = max(0.0, sz - total_executed)
                                maker_executed = True
                                logger.info(f"[RealExecution] ✅ Maker ордер исполнен: ~{executed_estimate:.4f} ASTER")
                            break
                        
                        # Ордер все еще открыт - ждем еще
                        wait_time = maker_wait_sec
                        logger.info(f"[RealExecution] ОПТИМИЗАЦИЯ: Maker ордер #{maker_order_id} попытка {maker_attempt+1}/{maker_attempts}, "
                                  f"ждем еще {wait_time} сек...")
                        # КРИТИЧЕСКОЕ: Разбиваем длительное ожидание на короткие интервалы с обновлением watchdog
                        await self._sleep_with_watchdog(wait_time)
                        
                        # После ожидания снова проверяем
                        if not self.hyper_api.has_open_order(maker_order_id, coin):
                            logger.info(f"[RealExecution] ✅ Maker ордер #{maker_order_id} исполнен после ожидания!")
                            maker_executed = True
                            break
                        
                        # Если не исполнен и не последняя попытка - переставляем с лучшей ценой
                        if maker_attempt < maker_attempts - 1:
                            logger.info(f"[RealExecution] ОПТИМИЗАЦИЯ: Maker ордер не исполнен, переставляем с более агрессивной ценой (попытка {maker_attempt+2}/{maker_attempts})...")
                            # Отменяем старый ордер
                            self.hyper_api.cancel_order(aster_coin_name or coin, str(maker_order_id))
                            await self._sleep_with_watchdog(1.0)
                            
                            # Обновляем bid/ask и mid для новой попытки
                            orderbook = self.hyper_api.get_orderbook(coin)
                            if orderbook and "levels" in orderbook:
                                levels = orderbook.get("levels", [])
                                if len(levels) >= 2:
                                    bids = levels[0]
                                    asks = levels[1]
                                    if bids and len(bids) > 0 and asks and len(asks) > 0:
                                        if isinstance(bids[0], dict):
                                            best_bid = float(bids[0].get("px", 0))
                                            bid_sz = float(bids[0].get("sz", 0))
                                        else:
                                            best_bid = float(bids[0][0]) if isinstance(bids[0], list) else 0
                                            bid_sz = float(bids[0][1]) if len(bids[0]) > 1 else 0
                                        if isinstance(asks[0], dict):
                                            best_ask = float(asks[0].get("px", 0))
                                            ask_sz = float(asks[0].get("sz", 0))
                                        else:
                                            best_ask = float(asks[0][0]) if isinstance(asks[0], list) else 0
                                            ask_sz = float(asks[0][1]) if len(asks[0]) > 1 else 0
                                        
                                        if best_bid > 0 and best_ask > 0:
                                            if bid_sz > 0 and ask_sz > 0:
                                                total_sz = bid_sz + ask_sz
                                                mid_price = (best_bid * ask_sz + best_ask * bid_sz) / total_sz
                                            else:
                                                mid_price = (best_bid + best_ask) / 2.0
                            
                            # Используем следующий шаг цены (более агрессивный)
                            if mid_price > 0 and use_progressive_pricing and len(maker_price_steps) > maker_attempt + 1:
                                next_offset = maker_price_steps[maker_attempt + 1]
                                if is_buy:
                                    limit_px = mid_price * (1.0 - next_offset)
                                    limit_px = max(limit_px, best_bid * 1.0001)  # Не ниже bid
                                else:
                                    limit_px = mid_price * (1.0 + next_offset)
                                    limit_px = min(limit_px, best_ask * 0.9999)  # Не выше ask
                                
                                logger.info(f"[RealExecution] ОПТИМИЗАЦИЯ: Перестановка maker ордера с ценой ${limit_px:.6f} "
                                          f"(mid: ${mid_price:.6f}, offset: {next_offset*100:.3f}%)")
                            else:
                                # Fallback: более агрессивная цена
                                if is_buy:
                                    limit_px = best_ask * (1.0 - 0.001 * (maker_attempt + 1))  # Постепенно ближе к ask
                                else:
                                    limit_px = best_bid * (1.0 + 0.001 * (maker_attempt + 1))  # Постепенно ближе к bid
                            
                            # Размещаем новый ордер
                            maker_result = self.hyper_api.place_order(
                                coin=coin,
                                is_buy=is_buy,
                                size=remaining,
                                limit_price=limit_px,
                                max_size=max_size,
                                round_up=round_up,
                                is_initial_hedge=is_initial_hedge,
                                is_critical=False,
                                use_maker_price=False,
                                reduce_only=reduce_only,
                                tif="Gtc"
                            )
                            
                            if maker_result.status == "filled":
                                executed = maker_result.executed_size if maker_result.executed_size > 0 else remaining
                                total_executed += executed
                                last_avg_px = maker_result.average_price if maker_result.average_price > 0 else limit_px
                                remaining = max(0.0, sz - total_executed)
                                maker_executed = True
                                logger.info(f"[RealExecution] ✅ Maker ордер исполнен при перестановке: {executed:.4f} ASTER @ ${last_avg_px:.6f}")
                                
                                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Отменяем все открытые ордера после исполнения
                                try:
                                    open_orders = self.hyper_api.get_open_orders(coin)
                                    if open_orders:
                                        logger.warning(f"[RealExecution] ⚠️ После исполнения найдено {len(open_orders)} открытых ордеров. Отменяем их...")
                                        for order in open_orders:
                                            order_id = order.get("oid") or order.get("orderId") or order.get("id") or order.get("cloid")
                                            if order_id:
                                                try:
                                                    self.hyper_api.cancel_order(coin, str(order_id))
                                                    logger.info(f"[RealExecution] ✅ Отменен ордер {order_id}")
                                                except Exception as e:
                                                    logger.warning(f"[RealExecution] Ошибка отмены ордера {order_id}: {e}")
                                except Exception as e:
                                    logger.warning(f"[RealExecution] Ошибка проверки открытых ордеров: {e}")
                                
                                break
                            elif maker_result.status == "success" and maker_result.order_id:
                                maker_order_id = maker_result.order_id
                                maker_attempt_made = True
                                # Продолжаем цикл ожидания
                            else:
                                logger.warning(f"[RealExecution] ⚠️ Не удалось переставить maker ордер, пробуем следующую попытку...")
                    
                    elif len(split_orders) == 1 and not maker_attempt_made:
                        # Первый ордер - размещаем его
                        # Используем прогрессивную цену для первой попытки
                        if maker_attempt > 0 and use_progressive_pricing and len(maker_price_steps) > maker_attempt:
                            # Используем следующий шаг цены
                            current_offset = maker_price_steps[maker_attempt]
                            if best_bid > 0 and best_ask > 0 and mid_price > 0:
                                if is_buy:
                                    limit_px = mid_price * (1.0 - current_offset)
                                    limit_px = max(limit_px, best_bid * 1.0001)
                                else:
                                    limit_px = mid_price * (1.0 + current_offset)
                                    limit_px = min(limit_px, best_ask * 0.9999)
                                logger.info(f"[RealExecution] ОПТИМИЗАЦИЯ: Maker ордер попытка {maker_attempt+1}/{maker_attempts} "
                                          f"с ценой ${limit_px:.6f} (offset: {current_offset*100:.3f}%)")
                        
                        maker_result = self.hyper_api.place_order(
                            coin=coin,
                            is_buy=is_buy,
                            size=remaining,
                            limit_price=limit_px,
                            max_size=max_size,
                            round_up=round_up,
                            is_initial_hedge=is_initial_hedge,
                            is_critical=False,
                            use_maker_price=False,
                            reduce_only=reduce_only,
                            tif="Gtc"
                        )
                        
                        if maker_result.status == "filled":
                            executed = maker_result.executed_size if maker_result.executed_size > 0 else remaining
                            total_executed += executed
                            last_avg_px = maker_result.average_price if maker_result.average_price > 0 else limit_px
                            remaining = max(0.0, sz - total_executed)
                            maker_executed = True
                            logger.info(f"[RealExecution] ✅ Maker ордер исполнен сразу: {executed:.4f} ASTER @ ${last_avg_px:.6f}")
                            
                            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Отменяем все открытые ордера после исполнения
                            try:
                                open_orders = self.hyper_api.get_open_orders(coin)
                                if open_orders:
                                    logger.warning(f"[RealExecution] ⚠️ После исполнения найдено {len(open_orders)} открытых ордеров. Отменяем их...")
                                    for order in open_orders:
                                        order_id = order.get("oid") or order.get("orderId") or order.get("id") or order.get("cloid")
                                        if order_id:
                                            try:
                                                self.hyper_api.cancel_order(coin, str(order_id))
                                                logger.info(f"[RealExecution] ✅ Отменен ордер {order_id}")
                                            except Exception as e:
                                                logger.warning(f"[RealExecution] Ошибка отмены ордера {order_id}: {e}")
                            except Exception as e:
                                logger.warning(f"[RealExecution] Ошибка проверки открытых ордеров: {e}")
                            
                            break
                        elif maker_result.status == "success" and maker_result.order_id:
                            maker_order_id = maker_result.order_id
                            maker_attempt_made = True
                            wait_time = maker_wait_sec
                            logger.info(f"[RealExecution] ОПТИМИЗАЦИЯ: Maker ордер размещен (ID: {maker_order_id}), попытка {maker_attempt+1}/{maker_attempts}, "
                                      f"ждем исполнения {wait_time} сек...")
                            await self._sleep_with_watchdog(wait_time)
                            
                            # Проверяем, исполнен ли ордер после ожидания
                            if not self.hyper_api.has_open_order(maker_order_id, coin):
                                logger.info(f"[RealExecution] ✅ Maker ордер #{maker_order_id} исполнен после ожидания!")
                                maker_executed = True
                                break
                            # Если не исполнен, продолжит цикл для следующей попытки
                        else:
                            logger.warning(f"[RealExecution] ⚠️ Maker ордер не размещен: {maker_result.message}")
                            break
                
                # После всех попыток maker: если ордер не исполнен, отменяем и переключаемся на IOC
                if not maker_executed and 'maker_order_id' in locals() and maker_order_id:
                    if self.hyper_api.has_open_order(maker_order_id, coin):
                        # Ордер все еще открыт после всех попыток - отменяем и переключаемся на IOC
                        logger.warning(f"[RealExecution] ⚠️ Maker ордер не исполнен после {maker_attempts} попыток ({maker_attempts * maker_wait_sec} сек). "
                                     f"Отменяем и переключаемся на IOC (fallback)...")
                        self.hyper_api.cancel_order(aster_coin_name or coin, str(maker_order_id))
                        await self._sleep_with_watchdog(1.0)
                    
                    # Переключаемся на IOC с агрессивной ценой для гарантированного исполнения
                    # Получаем bid/ask через orderbook
                    orderbook = self.hyper_api.get_orderbook(coin)
                    best_bid, best_ask = 0.0, 0.0
                    if orderbook and "levels" in orderbook:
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
                        # КРИТИЧЕСКОЕ: Для SELL используем цену ЗНАЧИТЕЛЬНО НИЖЕ bid (0.5%) для гарантированного исполнения
                        # Для BUY используем цену ЗНАЧИТЕЛЬНО ВЫШЕ ask (0.5%) для гарантированного исполнения
                        if is_buy:
                            aggressive_price = best_ask * 1.005  # 0.5% выше ask для гарантированного исполнения BUY
                        else:
                            aggressive_price = best_bid * 0.995  # 0.5% ниже bid для гарантированного исполнения SELL
                        
                        logger.info(f"[RealExecution] 🔥 Переключаемся на IOC с АГРЕССИВНОЙ ценой: ${aggressive_price:.6f} (bid: ${best_bid:.6f}, ask: ${best_ask:.6f})")
                        
                        ioc_result = self.hyper_api.place_order(
                            coin=coin,
                            is_buy=is_buy,
                            size=remaining,
                            limit_price=aggressive_price,
                            max_size=max_size,
                            round_up=round_up,
                            is_initial_hedge=is_initial_hedge,
                            is_critical=True,
                            use_maker_price=False,  # Используем агрессивную цену
                            reduce_only=reduce_only,
                            tif="Ioc"  # IOC для быстрого исполнения
                        )
                        
                        if ioc_result.status in ("success", "filled") and ioc_result.executed_size > 0:
                            executed = ioc_result.executed_size
                            total_executed += executed
                            last_avg_px = ioc_result.average_price if ioc_result.average_price > 0 else aggressive_price
                            remaining = max(0.0, sz - total_executed)
                            maker_executed = True
                            logger.info(f"[RealExecution] ✅ IOC ордер исполнен: {executed:.4f} ASTER @ ${last_avg_px:.6f}")
                            
                            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Отменяем все открытые ордера после исполнения
                            try:
                                open_orders = self.hyper_api.get_open_orders(coin)
                                if open_orders:
                                    logger.warning(f"[RealExecution] ⚠️ После исполнения IOC найдено {len(open_orders)} открытых ордеров. Отменяем их...")
                                    for order in open_orders:
                                        order_id = order.get("oid") or order.get("orderId") or order.get("id") or order.get("cloid")
                                        if order_id:
                                            try:
                                                self.hyper_api.cancel_order(coin, str(order_id))
                                                logger.info(f"[RealExecution] ✅ Отменен ордер {order_id}")
                                            except Exception as e:
                                                logger.warning(f"[RealExecution] Ошибка отмены ордера {order_id}: {e}")
                            except Exception as e:
                                logger.warning(f"[RealExecution] Ошибка проверки открытых ордеров: {e}")
                else:
                    # Ордер исполнен - проверяем по изменению позиции
                    after_short_abs = _get_short_abs()
                    if is_buy:
                        executed = max(0.0, before_short_abs - after_short_abs)
                    else:
                        executed = max(0.0, after_short_abs - before_short_abs)
                    
                    if executed > 0:
                        total_executed += executed
                        before_short_abs = after_short_abs
                        remaining = max(0.0, sz - total_executed)
                        last_avg_px = maker_result.average_price if maker_result.average_price > 0 else limit_px
                        maker_executed = True
                        logger.info(f"[RealExecution] ✅ Maker ордер исполнен (по изменению позиции): {executed:.4f} ASTER")
            
            # 3) Если осталось и maker не исполнился - используем IOC с агрессивной ценой
            if remaining > 0 and not maker_executed:
                logger.warning(f"[RealExecution] ⚠️ Maker ордер не исполнился. Используем IOC для оставшихся {remaining:.4f} ASTER...")
                # Получаем bid/ask через orderbook
                orderbook = self.hyper_api.get_orderbook(coin)
                best_bid, best_ask = 0.0, 0.0
                if orderbook and "levels" in orderbook:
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
                    # КРИТИЧЕСКОЕ: Для SELL используем bid (ниже ask) для гарантированного исполнения
                    # Для BUY используем ask (выше bid) для гарантированного исполнения
                    if is_buy:
                        aggressive_price = best_ask * 1.005  # 0.5% выше ask для гарантированного исполнения BUY
                    else:
                        aggressive_price = best_bid * 0.995  # 0.5% ниже bid для гарантированного исполнения SELL
                    
                    logger.info(f"[RealExecution] 🔥 IOC fallback с агрессивной ценой: ${aggressive_price:.6f} (bid: ${best_bid:.6f}, ask: ${best_ask:.6f})")
                    ioc_fallback = self.hyper_api.place_order(
                        coin=coin,
                        is_buy=is_buy,
                        size=remaining,
                        limit_price=aggressive_price,
                        max_size=max_size,
                        round_up=round_up,
                        is_initial_hedge=is_initial_hedge,
                        is_critical=True,
                        use_maker_price=False,  # Используем агрессивную цену для гарантированного исполнения
                        reduce_only=reduce_only,
                        tif="Ioc"  # IOC для быстрого исполнения
                    )
                    
                    if ioc_fallback.status in ("success", "filled") and ioc_fallback.executed_size > 0:
                        executed = ioc_fallback.executed_size
                        total_executed += executed
                        last_avg_px = ioc_fallback.average_price if ioc_fallback.average_price > 0 else aggressive_price
                        remaining = max(0.0, sz - total_executed)
                        logger.info(f"[RealExecution] ✅ IOC fallback исполнен: {executed:.4f} ASTER @ ${last_avg_px:.6f}")
                        
                        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Отменяем все открытые ордера после исполнения
                        try:
                            open_orders = self.hyper_api.get_open_orders(coin)
                            if open_orders:
                                logger.warning(f"[RealExecution] ⚠️ После исполнения IOC fallback найдено {len(open_orders)} открытых ордеров. Отменяем их...")
                                for order in open_orders:
                                    order_id = order.get("oid") or order.get("orderId") or order.get("id") or order.get("cloid")
                                    if order_id:
                                        try:
                                            self.hyper_api.cancel_order(coin, str(order_id))
                                            logger.info(f"[RealExecution] ✅ Отменен ордер {order_id}")
                                        except Exception as e:
                                            logger.warning(f"[RealExecution] Ошибка отмены ордера {order_id}: {e}")
                        except Exception as e:
                            logger.warning(f"[RealExecution] Ошибка проверки открытых ордеров: {e}")
            
            execution_time = time.time() - start_time
            
            # КРИТИЧЕСКОЕ: Если ничего не исполнилось, пробуем IOC с bid/ask напрямую как последнюю попытку
            if total_executed == 0 and remaining > 0:
                logger.warning(f"[RealExecution] ⚠️ Ничего не исполнилось. Последняя попытка: IOC с bid/ask напрямую для {remaining:.4f} ASTER...")
                # Получаем СВЕЖИЕ bid/ask прямо перед размещением
                # Получаем bid/ask через orderbook
                orderbook = self.hyper_api.get_orderbook(coin)
                best_bid, best_ask = 0.0, 0.0
                if orderbook and "levels" in orderbook:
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
                    # КРИТИЧЕСКОЕ: Для SELL используем цену ЗНАЧИТЕЛЬНО НИЖЕ bid (0.5%) для гарантированного исполнения
                    # Для BUY используем цену ЗНАЧИТЕЛЬНО ВЫШЕ ask (0.5%) для гарантированного исполнения
                    if is_buy:
                        aggressive_price = best_ask * 1.005  # 0.5% выше ask для гарантированного исполнения BUY
                    else:
                        aggressive_price = best_bid * 0.995  # 0.5% ниже bid для гарантированного исполнения SELL
                    
                    logger.info(f"[RealExecution] 🔥 Последняя попытка IOC с АГРЕССИВНОЙ ценой: {aggressive_price:.6f} (bid: {best_bid:.6f}, ask: {best_ask:.6f})")
                    final_ioc = self.hyper_api.place_order(
                        coin=coin,
                        is_buy=is_buy,
                        size=remaining,
                        limit_price=aggressive_price,
                        max_size=max_size,
                        round_up=round_up,
                        is_initial_hedge=is_initial_hedge,
                        is_critical=True,
                        use_maker_price=False,  # Используем агрессивную цену
                        reduce_only=reduce_only,
                        tif="Ioc"  # IOC для гарантированного исполнения
                    )
                    
                    if final_ioc.status in ("success", "filled") and final_ioc.executed_size > 0:
                        executed = final_ioc.executed_size
                        total_executed += executed
                        last_avg_px = final_ioc.average_price if final_ioc.average_price > 0 else aggressive_price
                        remaining = max(0.0, sz - total_executed)
                        logger.info(f"[RealExecution] ✅ Финальный IOC исполнен: {executed:.4f} ASTER @ ${last_avg_px:.6f}")
                        
                        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Отменяем все открытые ордера после исполнения
                        try:
                            open_orders = self.hyper_api.get_open_orders(coin)
                            if open_orders:
                                logger.warning(f"[RealExecution] ⚠️ После исполнения финального IOC найдено {len(open_orders)} открытых ордеров. Отменяем их...")
                                for order in open_orders:
                                    order_id = order.get("oid") or order.get("orderId") or order.get("id") or order.get("cloid")
                                    if order_id:
                                        try:
                                            self.hyper_api.cancel_order(coin, str(order_id))
                                            logger.info(f"[RealExecution] ✅ Отменен ордер {order_id}")
                                        except Exception as e:
                                            logger.warning(f"[RealExecution] Ошибка отмены ордера {order_id}: {e}")
                        except Exception as e:
                            logger.warning(f"[RealExecution] Ошибка проверки открытых ордеров: {e}")
            
            # В этом режиме считаем успехом только реальное исполнение (filled или позиция изменилась)
            is_success = total_executed > 0
            executed_size = total_executed
            avg_price = last_avg_px if last_avg_px > 0 else limit_px
            
            # Определяем статус ордера
            if is_success:
                order_status = "filled" if executed_size >= sz * 0.98 else "partial"
            else:
                order_status = "error"
            
            # Создание записи об ордере
            order_record = OrderRecord(
                timestamp=start_time,
                coin=coin,
                side="BUY" if is_buy else "SELL",
                requested_size=sz,
                executed_size=executed_size,
                limit_price=limit_px,
                actual_price=avg_price,
                execution_time=execution_time,
                status=order_status
            )
            
            # Сохраняем в историю ДО возврата результата
            self.order_history.append(order_record)
            
            if is_success:
                logger.info(f"[RealExecution] SUCCESS: executed={executed_size:.4f}/{sz:.4f} {coin} @ ~{avg_price:.4f}")
                
                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Отменяем все открытые ордера после успешного исполнения
                # Это предотвращает накопление неисполненных GTC ордеров
                try:
                    open_orders = self.hyper_api.get_open_orders(coin)
                    if open_orders:
                        logger.warning(f"[RealExecution] ⚠️ После успешного исполнения найдено {len(open_orders)} открытых ордеров. Отменяем их...")
                        for order in open_orders:
                            order_id = order.get("oid") or order.get("orderId") or order.get("id") or order.get("cloid")
                            if order_id:
                                try:
                                    self.hyper_api.cancel_order(coin, str(order_id))
                                    logger.info(f"[RealExecution] ✅ Отменен ордер {order_id}")
                                except Exception as e:
                                    logger.warning(f"[RealExecution] Ошибка отмены ордера {order_id}: {e}")
                except Exception as e:
                    logger.warning(f"[RealExecution] Ошибка проверки открытых ордеров: {e}")
                
                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: order_id может быть не определен, проверяем это
                order_id_value = None
                if 'maker_order_id' in locals() and maker_order_id:
                    order_id_value = maker_order_id
                elif 'final_ioc' in locals() and hasattr(final_ioc, 'order_id') and final_ioc.order_id:
                    order_id_value = final_ioc.order_id
                elif 'ioc_result' in locals() and hasattr(ioc_result, 'order_id') and ioc_result.order_id:
                    order_id_value = ioc_result.order_id
                
                # НОВОЕ: Удаляем из pending orders если полностью исполнен
                if order_status == "filled" and order_id_value and order_id_value in self.pending_orders:
                    del self.pending_orders[order_id_value]
                    if order_id_value in self.partial_fills:
                        del self.partial_fills[order_id_value]
                
                return {
                    "status": "ok", 
                    "executed_sz": executed_size, 
                    "avg_px": avg_price,
                    "order_record": order_record,
                    "order_id": order_id_value if order_status == "partial" else None,  # НОВОЕ: возвращаем order_id для трекинга
                    "message": "executed"
                }
            else:
                logger.error(f"[RealExecution] FAILED: ордер не исполнился (0 исполнено)")
                
                return {
                    "status": "error", 
                    "message": "Ордер не исполнился (0 исполнено)",
                    "executed_sz": 0,
                    "avg_px": 0,
                    "order_record": order_record
                }
            
        except Exception as e:
            logger.error(f"[RealExecution] Order execution error: {e}")
            
            # Создаем запись об ошибке
            error_record = OrderRecord(
                timestamp=start_time,
                coin=coin,
                side="BUY" if is_buy else "SELL",
                requested_size=sz,
                executed_size=0,
                limit_price=limit_px,
                actual_price=0,
                execution_time=time.time() - start_time,
                status="error"
            )
            self.order_history.append(error_record)
            
            return {
                "status": "error", 
                "message": str(e),
                "executed_sz": 0,
                "avg_px": 0,
                "order_record": error_record
            }
    
    async def _sleep_with_watchdog(self, duration: float):
        """
        КРИТИЧЕСКОЕ: Sleep с периодическим обновлением watchdog
        Разбивает длительное ожидание на короткие интервалы (10 сек) с обновлением watchdog
        """
        if duration <= 0:
            return
        
        # Для коротких ожиданий (< 10 сек) просто спим
        if duration <= 10.0:
            await asyncio.sleep(duration)
            if self.watchdog_callback:
                try:
                    self.watchdog_callback()
                except:
                    pass
            return
        
        # Для длительных ожиданий разбиваем на интервалы по 10 секунд
        interval = 10.0
        elapsed = 0.0
        
        while elapsed < duration:
            sleep_time = min(interval, duration - elapsed)
            await asyncio.sleep(sleep_time)
            elapsed += sleep_time
            
            # Обновляем watchdog каждые 10 секунд
            if self.watchdog_callback:
                try:
                    self.watchdog_callback()
                except:
                    pass
    
    def get_execution_stats(self) -> Dict[str, Any]:
        """Статистика исполнения ордеров из РЕАЛЬНОЙ истории"""
        if not self.order_history:
            return {"total_orders": 0, "avg_execution_time_sec": 0}
            
        successful_orders = [o for o in self.order_history if o.status in ("success", "filled", "ok")]
        
        if not successful_orders:
            return {"total_orders": len(self.order_history), "success_rate": 0}
        
        execution_times = [o.execution_time for o in successful_orders]
        executed_sizes = [o.executed_size for o in successful_orders]
        requested_sizes = [o.requested_size for o in self.order_history]
        
        avg_execution_time = sum(execution_times) / len(execution_times)
        total_executed = sum(executed_sizes)
        total_requested = sum(requested_sizes)
        fill_rate = total_executed / total_requested if total_requested > 0 else 0
        success_rate = len(successful_orders) / len(self.order_history)
        
        return {
            "total_orders": len(self.order_history),
            "successful_orders": len(successful_orders),
            "success_rate": success_rate,
            "avg_execution_time_sec": avg_execution_time,
            "total_executed_size": total_executed,
            "fill_rate": fill_rate
        }
    
    def get_recent_orders(self, count: int = 10) -> List[OrderRecord]:
        """Получить последние ордера"""
        return self.order_history[-count:] if self.order_history else []
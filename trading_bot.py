import asyncio
import logging
import time
import math
import json
import random
import contextlib
import os
from typing import Optional, Dict, Any, List
from dataclasses import dataclass
from datetime import datetime

from web3 import Web3
import websockets

from lp_manager import PancakeV3LPManager
from hyperliquid_api import HyperliquidAPI
from state import TradingState
from risk_manager import RiskManager, create_risk_manager, PositionType
from realistic_execution import RealisticOrderExecution
from performance_monitor import PerformanceMonitor
from delta_calculator import DeltaCalculator
from dynamic_threshold import RebalancingThreshold, RebalancingDecision
from batched_rebalancer import BatchedRebalancer
from lp_range_health import LPRangeHealthMonitor
from liquidation_monitor import LiquidationZoneMonitor
from multi_source_oracle import MultiSourceOracle, OracleFailure
from atomic_snapshots import AtomicSnapshotManager
from funding_adaptive_hedging import FundingAdaptiveHedger
from utils import RpcRotator, CircuitBreaker, DataCache
from config import CONFIG
from pool_metrics_config import get_pool_metrics_config

# Логирование настраивается в main.py — здесь только получаем logger
logger = logging.getLogger("trading_bot")
# Предотвращаем дублирование: не распространяем на родительский logger
logger.propagate = True  # Оставляем True, так как handlers на root logger

# ====== DATA FEEDERS =====
class PancakeV3PoolFeed:
    def __init__(self, rotator: RpcRotator, pool_addr: str, token0_decimals: int, token1_decimals: int, aster_is_token0: bool):
        self.rot = rotator
        self.pool_addr = Web3.to_checksum_address(pool_addr)
        self.t0d = token0_decimals
        self.t1d = token1_decimals
        self.aster_is_t0 = aster_is_token0
        self.latest_price: Optional[float] = None
        self.price_history: List[float] = []

    def _contract(self, w3: Web3):
        UNISWAP_V3_POOL_ABI = [
            {
                "constant": True,
                "inputs": [],
                "name": "slot0",
                "outputs": [
                    {"internalType": "uint160", "name": "sqrtPriceX96", "type": "uint160"},
                    {"internalType": "int24", "name": "tick", "type": "int24"},
                ],
                "payable": False,
                "stateMutability": "view",
                "type": "function"
            }
        ]
        return w3.eth.contract(address=self.pool_addr, abi=UNISWAP_V3_POOL_ABI)

    def fetch_once(self) -> Optional[float]:
        Q96 = 2 ** 96
        
        def univ3_price_from_sqrtX96(sqrtPriceX96: int, token0_decimals: int, token1_decimals: int, want_token0_in_token1: bool) -> float:
            ratio = (sqrtPriceX96 / Q96) ** 2
            scale = 10 ** (token1_decimals - token0_decimals)
            p_1_per_0 = ratio * scale
            if want_token0_in_token1:
                return p_1_per_0
            else:
                return 1.0 / max(p_1_per_0, 1e-30)

        max_attempts = len(self.rot.urls) * 2
        for attempt in range(max_attempts):
            w3 = self.rot.current_w3()
            try:
                pool = self._contract(w3)
                slot0 = pool.functions.slot0().call()
                sqrtP = slot0[0]
                
                if self.aster_is_t0:
                    p = univ3_price_from_sqrtX96(sqrtP, self.t0d, self.t1d, want_token0_in_token1=True)
                else:
                    p = univ3_price_from_sqrtX96(sqrtP, self.t0d, self.t1d, want_token0_in_token1=False)
                
                price = float(p)
                self.latest_price = price
                self.price_history.append(price)
                
                if len(self.price_history) > 50:
                    self.price_history.pop(0)
                    
                logger.debug(f"[V3Feed] Price fetched: {price:.6f}")
                return price
                
            except Exception as e:
                logger.warning(f"[V3Feed] Attempt {attempt + 1}/{max_attempts} failed: {e}")
                if (attempt + 1) % 2 == 0:
                    self.rot.rotate()
                time.sleep(0.5 * (attempt + 1))
                continue
                
        logger.error("[V3Feed] All price fetch attempts failed")
        return self.latest_price

    def calculate_volatility(self) -> float:
        if len(self.price_history) < 2:
            return 0.0
        
        returns = []
        for i in range(1, len(self.price_history)):
            prev_price = self.price_history[i-1]
            if prev_price > 0 and math.isfinite(prev_price) and math.isfinite(self.price_history[i]):
                ret = (self.price_history[i] - prev_price) / prev_price
                if math.isfinite(ret):
                    returns.append(ret)
        
        if not returns:
            return 0.0
            
        if not returns or len(returns) == 0:
            return 0.0
        variance = sum(r*r for r in returns) / len(returns)
        if not math.isfinite(variance) or variance < 0:
            return 0.0
        volatility = math.sqrt(variance)
        return volatility if math.isfinite(volatility) else 0.0

class HyperWSFeed:
    def __init__(self, ws_url: str, coin: Optional[str] = None):
        self.ws_url = ws_url
        # Если coin не указан, используем из конфигурации
        if coin is None:
            metrics_config = get_pool_metrics_config()
            coin = metrics_config.hyperliquid_coin
            logger.debug(f"[HyperWSFeed] Используется монета из конфигурации: {coin}")
        self.coin = coin
        self.midPx: Optional[float] = None
        self.impactBid: Optional[float] = None
        self.impactAsk: Optional[float] = None
        self.funding8h: Optional[float] = None

        self._stop = asyncio.Event()
        self._last_update_ts = time.time()
        self._updates_count = 0
        self._last_stats_log_ts = time.time()
        self._connection_active = False
        self._last_successful_data_ts = 0.0
        
        # Для оптимизации логирования цены
        self._last_price_log_ts = 0.0
        self._last_logged_price = None
        self._price_log_interval = 30.0  # Логировать цену раз в 30 секунд или при изменении > 0.1%

    def _coin_matches(self, incoming: Optional[str]) -> bool:
        if incoming is None:
            return True
        want = self.coin
        if incoming == want:
            return True
        return False

    def _mark_update(self):
        self._last_update_ts = time.time()
        self._last_successful_data_ts = time.time()
        self._updates_count += 1

    def stop(self):
        self._stop.set()
        self._connection_active = False

    async def run_forever(self):
        """Бесконечный цикл подключения WebSocket с автоматическими переподключениями"""
        reconnect_delay = 1.0
        max_reconnect_delay = 300.0  # Увеличено до 5 минут для долгих перерывов интернета
        
        while not self._stop.is_set():
            try:
                self._connection_active = False
                logger.info(f"[HyperWS] Подключение к {self.ws_url}...")
                
                async with websockets.connect(
                    self.ws_url, 
                    ping_interval=20, 
                    ping_timeout=10,
                    close_timeout=10
                ) as ws:
                    self._connection_active = True
                    reconnect_delay = 1.0  # Сбрасываем задержку при успешном подключении
                    logger.info("[HyperWS] ✅ Подключено успешно")
                    
                    await self._subscribe(ws)
                    self._last_update_ts = time.time()
                    self._last_successful_data_ts = time.time()
                    
                    async for msg in ws:
                        if self._stop.is_set():
                            break
                        try:
                            self._handle_message(msg)
                        except Exception as msg_error:
                            # Ошибки обработки сообщений не должны прерывать соединение
                            logger.debug(f"[HyperWS] Ошибка обработки сообщения: {msg_error}")
                            continue
                        
            except (ConnectionError, OSError, TimeoutError) as e:
                # Сетевые ошибки - переподключение с экспоненциальной задержкой
                logger.warning(f"[HyperWS] Сетевая ошибка: {e}. Переподключение через {reconnect_delay:.1f}s...")
                self._connection_active = False
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 1.5, max_reconnect_delay)
            except websockets.exceptions.ConnectionClosed as e:
                # Закрытие соединения сервером - переподключение
                logger.warning(f"[HyperWS] Соединение закрыто сервером: {e}. Переподключение через {reconnect_delay:.1f}s...")
                self._connection_active = False
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 1.5, max_reconnect_delay)
            except Exception as e:
                # Другие ошибки - логируем и переподключаемся
                logger.warning(f"[HyperWS] Неожиданная ошибка: {e}. Переподключение через {reconnect_delay:.1f}s...", exc_info=True)
                self._connection_active = False
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 1.5, max_reconnect_delay)

    async def _subscribe(self, ws):
        payloads = [
            {"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": self.coin}},
            {"method": "subscribe", "subscription": {"type": "bbo", "coin": self.coin}},
        ]
        for p in payloads:
            try:
                await ws.send(json.dumps(p))
                logger.info(f"[HyperWS] Subscribed to {p['subscription']['type']}")
                await asyncio.sleep(0.5)
            except Exception as e:
                logger.warning(f"[HyperWS] Subscribe failed: {e}")

    def _handle_message(self, msg: str):
        try:
            data = json.loads(msg)
        except json.JSONDecodeError as e:
            logger.debug(f"[HyperWS] JSON parse error: {e}")
            return

        if isinstance(data, dict) and "channel" in data:
            ch = data.get("channel")
            payload = data.get("data")
            self._process_channel_payload(ch, payload)
            return

        for key in ("data", "d", "payload", "assetCtx", "ctx"):
            if isinstance(data, dict) and key in data:
                self._process_payload(data[key])

    def _process_channel_payload(self, channel: Optional[str], obj: Any):
        if channel in ("bbo", "activeAssetCtx", "activeSpotAssetCtx", "assetCtx"):
            self._process_payload(obj)

    def _process_payload(self, obj: Any):
        if obj is None:
            return
        if isinstance(obj, list):
            for it in obj:
                self._process_payload(it)
            return
        if not isinstance(obj, dict):
            return

        coin = obj.get("coin") or obj.get("name") or obj.get("asset")
        if not self._coin_matches(coin):
            return

        updated = False

        if "ctx" in obj and isinstance(obj["ctx"], dict):
            ctx_data = obj["ctx"]
            
            funding = ctx_data.get("funding")
            if funding is not None:
                try:
                    new_funding = float(funding)
                    old_funding = self.funding8h
                    self.funding8h = new_funding
                    updated = True
                    if old_funding is None or abs(new_funding - old_funding) > 1e-6:  # Логируем только при значительном изменении
                        logger.info(f"[HyperWS] Funding rate: {new_funding:.8f}")
                    else:
                        logger.debug(f"[HyperWS] Funding rate: {new_funding:.8f}")  # Незначительные изменения на DEBUG
                except (ValueError, TypeError) as e:
                    logger.debug(f"[HyperWS] Failed to parse funding: {funding}, error: {e}")

            mid = ctx_data.get("midPx") or ctx_data.get("mid")
            if mid is not None:
                try:
                    new_mid = float(mid)
                    if new_mid > 0:
                        if self.midPx is None or abs(new_mid - self.midPx) / max(self.midPx, 0.1) < 0.5:
                            self.midPx = new_mid
                            updated = True
                            
                            # Оптимизация логирования: логируем только при значительном изменении или раз в N секунд
                            current_time = time.time()
                            should_log = False
                            
                            if self._last_logged_price is None:
                                # Первое обновление - всегда логируем
                                should_log = True
                            elif current_time - self._last_price_log_ts >= self._price_log_interval:
                                # Прошло достаточно времени
                                should_log = True
                            elif self._last_logged_price > 0:
                                # Логируем при изменении > 0.1%
                                price_change_pct = abs(new_mid - self._last_logged_price) / self._last_logged_price * 100
                                if price_change_pct > 0.1:
                                    should_log = True
                            
                            if should_log:
                                change_str = ""
                                if self._last_logged_price is not None and self._last_logged_price > 0:
                                    change = new_mid - self._last_logged_price
                                    change_pct = (change / self._last_logged_price) * 100
                                    sign = "+" if change >= 0 else ""
                                    change_str = f" ({sign}{change:.4f}, {sign}{change_pct:.2f}%)"
                                
                                # Логируем на уровне DEBUG, чтобы не засорять логи
                                logger.debug(f"[HyperWS] Price: {new_mid:.4f}{change_str}")
                                self._last_price_log_ts = current_time
                                self._last_logged_price = new_mid
                except (ValueError, TypeError) as e:
                    logger.debug(f"[HyperWS] Failed to parse mid price: {mid}, error: {e}")

        if updated:
            self._mark_update()

    def is_healthy(self) -> bool:
        time_since_update = time.time() - self._last_successful_data_ts
        return time_since_update < 60

# === REAL TRADING BOT ====
class RealTradingBot:
    def __init__(self):
        self.rotator = RpcRotator(CONFIG["bsc_rpc_urls"], CONFIG["rpc_timeout_sec"])
        
        self.lp_manager = PancakeV3LPManager(
            web3=self.rotator.current_w3(),
            private_key=CONFIG["bsc_private_key"],
            config=CONFIG
        )
        
        self.hyper_api = HyperliquidAPI(
            api_key=CONFIG["hyperliquid_api_key"],
            secret=CONFIG["hyperliquid_secret"],
            wallet_address=CONFIG.get("hyperliquid_wallet_address"),
            base_url=CONFIG.get("hyperliquid", {}).get("base_url", "https://api.hyperliquid.xyz")
        )

        # Проверка консистентности адресов (BSC vs Hyper).
        # У многих пользователей Hyper и BSC — разные кошельки, это допустимо.
        # Поэтому по умолчанию только предупреждаем. Жёсткий стоп — если включён require_hyper_matches_bsc_wallet=True.
        require_match = bool(CONFIG.get("require_hyper_matches_bsc_wallet", False))
        bsc_addr = self.lp_manager.account_address
        hyper_addr = self.hyper_api.wallet_address
        if bsc_addr.lower() != hyper_addr.lower():
            msg = (
                "[Startup] ⚠️ BSC (LP) и Hyperliquid используют РАЗНЫЕ адреса.\n"
                f"  BSC (LP):   {bsc_addr}\n"
                f"  Hyper:      {hyper_addr}\n"
                "Это нормально, если вы осознанно держите LP и хедж на разных кошельках."
            )
            if require_match:
                logger.critical(msg + " Включён require_hyper_matches_bsc_wallet=True → останавливаемся.")
                raise ValueError(msg)
            else:
                logger.warning(msg)
        
        # НОВОЕ: Получаем конфигурацию метрик для универсальности
        self.metrics_config = get_pool_metrics_config()
        self.hyperliquid_coin = self.metrics_config.hyperliquid_coin  # Символ монеты на Hyperliquid
        
        # ===== PROFIT-FIRST ARCHITECTURE (MVP-0, MVP-1) =====
        # Инициализация новых модулей для profit-first системы
        try:
            from profile_manager import ProfileManager
            from deployment_gate import DeploymentGate
            from universe_builder import TradeableUniverseBuilder, Chain
            from edge_model import EdgeModel
            from capital_allocator import AllocationEngine
            from strategy_health import StrategyHealthMonitor
            from fast_edge_decay import FastEdgeDecayDetector
            from strategy_controller import StrategyControllerFSM, StrategyState
            from profile_manager import ProfileStatus
            
            # Profile Manager: управление версионированными профилями
            self.profile_manager = ProfileManager(profiles_dir="profiles")
            
            # Deployment Gate: валидация профилей перед развертыванием
            self.deployment_gate = DeploymentGate(
                profile_manager=self.profile_manager,
                min_oos_sharpe=0.5,
                max_oos_drawdown=0.15,
                min_oos_final_score=0.0,
                deployment_cooldown_hours=24
            )
            
            # Universe Builder: построение списка доступных пулов
            self.universe_builder = TradeableUniverseBuilder(
                min_lp_tvl_usd=100_000,
                min_lp_volume_24h_usd=50_000,
                min_hedge_volume_24h_usd=100_000
            )
            
            # Регистрируем текущий пул в Universe Builder (после загрузки metrics_config)
            # Это будет сделано позже в __init__ после инициализации metrics_config
            
            # Edge Model: расчет ExpectedNetPnL и EdgeScore
            self.edge_model = EdgeModel(
                horizon_hours=24,
                risk_penalty_lambda=0.5
            )
            
            # Capital Allocator: распределение капитала (Kelly)
            self.allocation_engine = AllocationEngine(
                max_allocation_pct=50.0,
                min_allocation_pct=5.0,
                kelly_fraction=0.25
            )
            
            # Health Monitor: мониторинг здоровья стратегии
            self.health_monitor = StrategyHealthMonitor(
                warn_edge_score_threshold=-0.5,
                degraded_edge_score_threshold=-1.0,
                min_fees_ratio=0.7,
                max_cost_ratio=0.5
            )
            
            # Fast Edge Decay Detector: быстрое обнаружение исчезновения edge
            self.decay_detector = FastEdgeDecayDetector(
                warn_threshold=-0.5,
                exit_threshold=-1.0,
                min_fees_ratio=0.7,
                max_cost_ratio=0.5
            )
            
            # Strategy Controller FSM: конечный автомат состояний
            self.strategy_controller = StrategyControllerFSM(
                initial_state=StrategyState.NORMAL
            )
            
            # Switch Decision Engine: anti-churn система переключения кандидатов
            from switch_decision_engine import SwitchDecisionEngine, SwitchCostEstimator
            switch_config = CONFIG.get("switch_decision", {})
            cost_estimator = SwitchCostEstimator(
                lp_exit_gas_cost_usd=switch_config.get("switch_cost_estimator", {}).get("lp_exit_gas_cost_usd", 5.0),
                lp_entry_gas_cost_usd=switch_config.get("switch_cost_estimator", {}).get("lp_entry_gas_cost_usd", 5.0),
                lp_slippage_bps=switch_config.get("switch_cost_estimator", {}).get("lp_slippage_bps", 20.0),
                hedge_close_fee_bps=switch_config.get("switch_cost_estimator", {}).get("hedge_close_fee_bps", 3.5),
                hedge_open_fee_bps=switch_config.get("switch_cost_estimator", {}).get("hedge_open_fee_bps", 3.5),
                hedge_slippage_bps=switch_config.get("switch_cost_estimator", {}).get("hedge_slippage_bps", 10.0),
                latency_penalty_bps=switch_config.get("switch_cost_estimator", {}).get("latency_penalty_bps", 5.0)
            )
            self.switch_decision_engine = SwitchDecisionEngine(
                switch_cooldown_sec=switch_config.get("switch_cooldown_sec", 12 * 3600),
                min_relative_improvement=switch_config.get("min_relative_improvement", 0.15),
                persistence_cycles=switch_config.get("persistence_cycles", 2),
                persistence_hours=switch_config.get("persistence_hours", 6.0),
                safety_multiplier_normal=switch_config.get("safety_multiplier_normal", 1.5),
                safety_multiplier_stress=switch_config.get("safety_multiplier_stress", 2.0),
                block_switch_in_stress=switch_config.get("block_switch_in_stress", True),
                cost_estimator=cost_estimator
            )
            
            # Загружаем активный профиль (если есть)
            # Сначала пробуем получить через get_active_profile (может быть active_profile.json)
            active_profile = self.profile_manager.get_active_profile()
            if active_profile:
                logger.info(f"[ProfitFirst] ✅ Загружен активный профиль: {active_profile.profile_id} v{active_profile.version} (статус: {active_profile.status.value})")
                # Проверяем здоровье профиля
                is_healthy, issues = self.profile_manager.health_check(active_profile)
                if not is_healthy:
                    logger.error(f"[ProfitFirst] ⚠️ Профиль {active_profile.profile_id} имеет проблемы: {', '.join(issues)}")
                    if active_profile.status != ProfileStatus.DEPLOYED:
                        logger.critical("[ProfitFirst] ❌ Активный профиль не DEPLOYED! Бот может работать некорректно.")
            else:
                # Пробуем найти deployed профили
                deployed_profiles = self.profile_manager.get_deployed_profiles()
                if deployed_profiles:
                    # Выбираем последний по версии
                    deployed_sorted = sorted(deployed_profiles, key=lambda p: (p.version, p.created_at_utc), reverse=True)
                    selected = deployed_sorted[0]
                    if self.profile_manager.set_active_profile(selected.profile_id):
                        logger.info(f"[ProfitFirst] ✅ Автоматически активирован deployed профиль: {selected.profile_id} v{selected.version}")
                    else:
                        logger.warning(f"[ProfitFirst] ⚠️ Не удалось активировать профиль {selected.profile_id}")
                else:
                    logger.warning("[ProfitFirst] ⚠️ Нет развернутых профилей. Для использования fallback логики убедитесь, что параметры в CONFIG корректны.")
            
            logger.info("[ProfitFirst] ✅ Инициализированы модули profit-first архитектуры")
        except ImportError as e:
            logger.warning(f"[ProfitFirst] ⚠️ Не удалось импортировать модули: {e}. Продолжаем с существующей логикой.")
            self.profile_manager = None
            self.deployment_gate = None
            self.universe_builder = None
            self.edge_model = None
            self.allocation_engine = None
            self.health_monitor = None
            self.decay_detector = None
            self.strategy_controller = None
            self.switch_decision_engine = None
        
        # КРИТИЧЕСКОЕ: Инициализируем state ДО использования в OptimizerTriggerEngine
        self.state = TradingState()
        logger.info("[TradingBot] Инициализирован TradingState")
        
        # ===== OPTIMIZER TRIGGER ENGINE (SEPARATE PROCESS) =====
        try:
            from optimizer_trigger_engine import OptimizerTriggerEngine
            
            self.optimizer_trigger_engine = OptimizerTriggerEngine(
                state=self.state,
                base_research_dir=None  # Используется из config
            )
            
            logger.info("[OptimizerTrigger] ✅ Инициализирован OptimizerTriggerEngine")
        except ImportError as e:
            logger.warning(f"[OptimizerTrigger] ⚠️ Не удалось импортировать OptimizerTriggerEngine: {e}. Продолжаем без автоматической оптимизации.")
            self.optimizer_trigger_engine = None
        # ===== END OPTIMIZER TRIGGER ENGINE =====
        
        # ===== END PROFIT-FIRST ARCHITECTURE =====
        
        self.realistic_execution = RealisticOrderExecution(CONFIG, self.hyper_api, watchdog_callback=None)
        
        # ФИНАНСОВЫЙ УЧЁТ: Подключаем slippage tracker к realistic_execution
        # (будет установлен после инициализации financial_ledger)
        
        # ОПТИМИЗАЦИЯ: Динамический порог ребалансировки
        self.threshold_calc = RebalancingThreshold(
            base_threshold_usd=CONFIG.get("base_rebalance_threshold_usd", 50.0),  # Увеличено с 10 до 50
            min_threshold_usd=CONFIG.get("min_rebalance_threshold_usd", 30.0),
            max_threshold_usd=CONFIG.get("max_rebalance_threshold_usd", 140.0),
            volatility_multiplier=CONFIG.get("volatility_multiplier", 3.0),
            cost_buffer_multiplier=CONFIG.get("cost_buffer_multiplier", 1.5)
        )
        self.rebalance_decision = RebalancingDecision(self.threshold_calc)
        logger.info(f"[TradingBot] Инициализирован динамический порог ребалансировки: base=${self.threshold_calc.base_threshold_usd:.0f}")
        
        # ОПТИМИЗАЦИЯ: Batching ребалансов для снижения затрат
        self.batched_rebalancer = BatchedRebalancer(
            min_batch_size_usd=CONFIG.get("min_batch_size_usd", 100.0)
        )
        logger.info(f"[TradingBot] Инициализирован BatchedRebalancer: min_batch=${self.batched_rebalancer.min_batch_size:.0f}")
        
        # ОПТИМИЗАЦИЯ: LP Range Health Monitor для автоматического reranging
        self.lp_range_health_monitor = LPRangeHealthMonitor(self.lp_manager, CONFIG)
        logger.info("[TradingBot] Инициализирован LPRangeHealthMonitor")
        
        # ДОПОЛНИТЕЛЬНЫЕ ОПТИМИЗАЦИИ: Защита от каскадных ликвидаций
        self.liquidation_monitor = LiquidationZoneMonitor(
            critical_zone_threshold_usd=CONFIG.get("liquidation_zone_threshold_usd", 3_000_000),
            warning_distance_pct=CONFIG.get("liquidation_warning_distance_pct", 0.05),
            critical_distance_pct=CONFIG.get("liquidation_critical_distance_pct", 0.03)
        )
        logger.info("[TradingBot] Инициализирован LiquidationZoneMonitor")
        
        # ДОПОЛНИТЕЛЬНЫЕ ОПТИМИЗАЦИИ: Multi-source Oracle с консенсусом
        self.multi_source_oracle = MultiSourceOracle(
            max_deviation_pct=CONFIG.get("oracle_max_deviation_pct", 0.005),
            min_sources=CONFIG.get("oracle_min_sources", 2),
            price_timeout_sec=CONFIG.get("oracle_timeout_sec", 5.0)
        )
        logger.info("[TradingBot] Инициализирован MultiSourceOracle")
        
        # ДОПОЛНИТЕЛЬНЫЕ ОПТИМИЗАЦИИ: Atomic Position Snapshots
        self.atomic_snapshot_manager = AtomicSnapshotManager()
        logger.info("[TradingBot] Инициализирован AtomicSnapshotManager")
        
        # Примечание: self.state уже инициализирован выше (перед OptimizerTriggerEngine)
        
        # ДОПОЛНИТЕЛЬНЫЕ ОПТИМИЗАЦИИ: Funding-aware Adaptive Hedging
        # Базовый капитал для масштабирования (будет обновляться динамически)
        initial_capital = self.state.total_equity if hasattr(self.state, 'total_equity') and self.state.total_equity > 0 else 1000.0
        self.funding_adaptive_hedger = FundingAdaptiveHedger(
            neutral_funding_threshold=CONFIG.get("funding_neutral_threshold", 0.001),
            favorable_funding_threshold=CONFIG.get("funding_favorable_threshold", 0.001),
            unfavorable_funding_threshold=CONFIG.get("funding_unfavorable_threshold", -0.001),
            base_hedge_ratio=CONFIG.get("base_hedge_ratio", 0.85),
            capital=initial_capital
        )
        logger.info(f"[TradingBot] Инициализирован FundingAdaptiveHedger (capital=${initial_capital:.0f})")
        
        # НОВОЕ: Adaptive Capital Manager для динамического масштабирования параметров
        from adaptive_capital_manager import AdaptiveCapitalManager
        self.adaptive_capital_manager = AdaptiveCapitalManager()
        logger.info("[TradingBot] Инициализирован AdaptiveCapitalManager")
        
        # НОВОЕ: Gamma-Aware Delta Calculator
        from gamma_aware_delta import GammaAwareDeltaCalculator
        self.gamma_aware_calc = GammaAwareDeltaCalculator()
        logger.info("[TradingBot] Инициализирован GammaAwareDeltaCalculator")
        
        # НОВОЕ: Liquidation Risk Simulator
        from liquidation_simulator import LiquidationRiskSimulator
        self.liquidation_simulator = LiquidationRiskSimulator(
            num_simulations=500,
            time_horizon_hours=24
        )
        logger.info("[TradingBot] Инициализирован LiquidationRiskSimulator")
        
        # НОВОЕ: VaR/CVaR Risk Limits
        from var_calculator import RiskLimitEnforcer
        initial_capital = self.state.total_equity if hasattr(self.state, 'total_equity') and self.state.total_equity > 0 else 1000.0
        self.risk_limit_enforcer = RiskLimitEnforcer(
            max_var_usdc=initial_capital * 0.20,  # 20% от капитала
            max_cvar_usdc=initial_capital * 0.30,  # 30% от капитала
            max_drawdown_pct=0.15  # 15% максимальная просадка
        )
        logger.info(f"[TradingBot] Инициализирован RiskLimitEnforcer (VaR limit: ${initial_capital * 0.20:.0f})")
        
        # НОВОЕ: Regime Detector
        from regime_detector import RegimeDetector
        self.regime_detector = RegimeDetector(
            adx_period=14,
            adx_trend_threshold=25.0,
            adx_range_threshold=20.0,
            bb_period=20,
            bb_std=2.0,
            bb_squeeze_threshold=0.02
        )
        logger.info("[TradingBot] Инициализирован RegimeDetector")
        
        # НОВОЕ: Profitability Metrics Calculator
        from profitability_metrics import ProfitabilityMetricsCalculator
        self.profitability_metrics_calc = ProfitabilityMetricsCalculator(
            risk_free_rate=0.02  # 2% годовых
        )
        logger.info("[TradingBot] Инициализирован ProfitabilityMetricsCalculator")
        
        # НОВОЕ: State Manager
        from state_manager import StateManager
        from pathlib import Path
        # TradingState уже импортирован в начале файла (строка 18)
        self.state_manager = StateManager(
            state_dir=Path("./state_snapshots")
        )
        logger.info("[TradingBot] Инициализирован StateManager")
        
        # PHASE 3: Metrics Ledger для Walk-Forward evaluation
        try:
            from metrics_ledger import MetricsLedger
            self.metrics_ledger = MetricsLedger()
            logger.info("[TradingBot] Инициализирован MetricsLedger")
        except ImportError as e:
            logger.warning(f"[TradingBot] MetricsLedger не доступен: {e}")
            self.metrics_ledger = None
        
        # PHASE 1: Восстанавливаем состояние из последнего снапшота (если есть)
        # Примечание: self.state уже инициализирован выше
        try:
            saved_state_data = self.state_manager.load_state()
            if saved_state_data:
                logger.info("[TradingBot] 🔄 Восстановление состояния из последнего снапшота...")
                # Восстанавливаем TradingState
                restored_state = TradingState.from_dict(saved_state_data)
                
                # Применяем восстановленные поля к self.state
                for key, value in restored_state.to_dict().items():
                    if hasattr(self.state, key):
                        setattr(self.state, key, value)
                
                # Логируем восстановленные критические поля
                logger.info(
                    f"[TradingBot] ✅ Состояние восстановлено:\n"
                    f"  - profit_first_final_multiplier: {self.state.profit_first_final_multiplier:.3f}\n"
                    f"  - last_switch_timestamp: {self.state.last_switch_timestamp}\n"
                    f"  - current_candidate_id: {self.state.current_candidate_id}\n"
                    f"  - consecutive_best_counter: {self.state.consecutive_best_counter}\n"
                    f"  - migration_context: {self.state.migration_context}\n"
                    f"  - last_rebalance_time: {self.state.last_rebalance_time}"
                )
                
                # Восстанавливаем last_hedge_price если был сохранен
                if 'last_hedge_price' in saved_state_data:
                    self.last_hedge_price = saved_state_data['last_hedge_price']
                
                # Проверяем cooldown после переключения кандидата
                if self.state.last_switch_timestamp:
                    switch_cooldown_sec = CONFIG.get("switch_cooldown_sec", 12 * 3600)
                    elapsed_sec = time.time() - self.state.last_switch_timestamp
                    cooldown_remaining = max(0, switch_cooldown_sec - elapsed_sec)
                    if cooldown_remaining > 0:
                        logger.info(f"[TradingBot] ⏱️ Cooldown после переключения: осталось {cooldown_remaining/3600:.1f} часов")
                    else:
                        logger.info("[TradingBot] ✅ Cooldown после переключения истек")
                
                # Проверяем активную миграцию
                if self.state.migration_context and self.state.migration_context.get('stage'):
                    logger.warning(
                        f"[TradingBot] ⚠️ Обнаружена активная миграция: "
                        f"stage={self.state.migration_context.get('stage')}, "
                        f"from={self.state.migration_context.get('from_candidate_id')}, "
                        f"to={self.state.migration_context.get('to_candidate_id')}"
                    )
            else:
                logger.info("[TradingBot] Нет сохраненного состояния, используем начальное состояние")
        except Exception as restore_error:
            logger.warning(f"[TradingBot] ⚠️ Ошибка восстановления состояния: {restore_error}", exc_info=True)
            logger.info("[TradingBot] Используем начальное состояние")
        
        # НОВОЕ: Watchdog и Heartbeat
        from watchdog import Watchdog, HeartbeatMonitor
        self.watchdog = Watchdog(timeout_seconds=600)  # 10 минут таймаут (увеличено для длительных операций: сбор fees, RPC вызовы)
        self.heartbeat = HeartbeatMonitor(
            endpoint_url=CONFIG.get("heartbeat_endpoint_url"),  # Опционально
            interval_seconds=60,  # Каждую минуту
            bot_id="aster-lp-hedger"
        )
        logger.info("[TradingBot] Инициализированы Watchdog и HeartbeatMonitor")
        
        # КРИТИЧЕСКОЕ: Устанавливаем watchdog callback для realistic_execution после инициализации watchdog
        if hasattr(self, 'realistic_execution') and hasattr(self, 'watchdog'):
            self.realistic_execution.watchdog_callback = lambda: self.watchdog.reset()
        
        # НОВОЕ: Config Hot-reload
        from config_hot_reload import ConfigHotReload
        self.config_hot_reload = ConfigHotReload(
            config_module_path="config",
            config_dict_name="CONFIG"
        )
        
        def update_config_on_reload(new_config):
            """Callback для обновления компонентов при reload конфигурации"""
            try:
                logger.info("[ConfigHotReload] 🔄 Обновление компонентов после reload конфигурации...")
                
                # Обновляем funding_adaptive_hedger
                if hasattr(self, 'funding_adaptive_hedger'):
                    self.funding_adaptive_hedger.capital = new_config.get('initial_capital', 1000.0)
                    self.funding_adaptive_hedger.base_hedge_ratio = new_config.get('base_hedge_ratio', 0.85)
                    logger.debug("[ConfigHotReload] FundingAdaptiveHedger обновлен")
                
                # Обновляем risk_limit_enforcer
                if hasattr(self, 'risk_limit_enforcer'):
                    current_capital = self.state.total_equity if hasattr(self.state, 'total_equity') else 1000.0
                    self.risk_limit_enforcer.max_var = current_capital * 0.20
                    self.risk_limit_enforcer.max_cvar = current_capital * 0.30
                    logger.debug("[ConfigHotReload] RiskLimitEnforcer обновлен")
                
                logger.info("[ConfigHotReload] ✅ Компоненты обновлены после reload")
            except Exception as e:
                logger.error(f"[ConfigHotReload] Ошибка обновления компонентов: {e}", exc_info=True)
        
        self.config_hot_reload.register_reload_callback(update_config_on_reload)
        logger.info("[TradingBot] Инициализирован ConfigHotReload (SIGUSR1 для reload)")
        
        # НОВОЕ: Emergency Downscaler для автоматического deleveraging
        from emergency_downscaler import EmergencyDownscaler
        self.emergency_downscaler = EmergencyDownscaler(CONFIG)
        logger.info("[TradingBot] Инициализирован EmergencyDownscaler")
        
        logger.info("=" * 80)
        logger.info("✅ ВСЕ НОВЫЕ КОМПОНЕНТЫ УСПЕШНО ИНИЦИАЛИЗИРОВАНЫ")
        logger.info("=" * 80)
        
        # НОВОЕ: BOOTSTRAP MODE - Проверка и инициализация
        from config import is_bootstrap_mode
        bootstrap_active = is_bootstrap_mode(self.state, self.profile_manager, CONFIG)
        if bootstrap_active:
            self.state.bootstrap_active = True
            self.state.bootstrap_started_ts = time.time()
            self.state.bootstrap_last_status_log_ts = 0.0
            logger.warning("=" * 80)
            logger.warning("🔒 BOOTSTRAP MODE АКТИВЕН")
            logger.warning("=" * 80)
            logger.warning("[Bootstrap] Торговля ЗАБЛОКИРОВАНА до появления deployed профиля")
            logger.warning("[Bootstrap] Бот будет только мониторить рынки и собирать данные")
            logger.warning("[Bootstrap] Optimizer jobs будут эмитироваться для создания профиля")
            logger.warning("=" * 80)
        else:
            self.state.bootstrap_active = False
            if self.state.bootstrap_exited_ts:
                logger.info(f"[Bootstrap] Bootstrap режим был завершен ранее (в {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(self.state.bootstrap_exited_ts))})")
        
        # self.state уже инициализирован выше (строка 413)
        
        risk_config = CONFIG.get("risk_management", {})
        self.risk_manager = create_risk_manager(risk_config)
        self.performance_monitor = PerformanceMonitor(CONFIG)
        
        # Калькулятор рентабельности и адаптивного диапазона
        self.profitability_calculator = DeltaCalculator(
            token0_decimals=CONFIG.get("token0_decimals", 18),
            token1_decimals=CONFIG.get("token1_decimals", 18)
        )
        # Алиас для совместимости
        self.delta_calculator = self.profitability_calculator
        
        # ФИНАНСОВЫЙ УЧЁТ: Financial Ledger (единый источник истины)
        from financial_ledger import FinancialLedger
        self.financial_ledger = FinancialLedger(
            ledger_file=CONFIG.get("financial_ledger_file", "financial_ledger.json")
        )
        logger.info("[TradingBot] Инициализирован Financial Ledger")
        
        # НОВОЕ: Equity/PnL Attribution
        if CONFIG.get("attrib_enabled", True):
            try:
                from attribution.attribution_engine import AttributionEngine
                from attribution.attribution_reporter import AttributionReporter
                from attribution.equity_snapshot import compute_equity_snapshot
                
                self.attribution_engine = AttributionEngine(ledger=self.financial_ledger)
                self.attribution_reporter = AttributionReporter(
                    reports_dir=CONFIG.get("attrib_reports_dir", "reports/attribution")
                )
                self.compute_equity_snapshot = compute_equity_snapshot
                self.last_equity_snapshot = None
                self.last_attrib_ts = 0.0
                self.attrib_enabled = True
                logger.info("[TradingBot] Инициализирован Equity/PnL Attribution")
            except Exception as e:
                logger.warning(f"[TradingBot] Ошибка инициализации Attribution: {e}", exc_info=True)
                self.attribution_engine = None
                self.attribution_reporter = None
                self.attrib_enabled = False
        else:
            self.attribution_engine = None
            self.attribution_reporter = None
            self.attrib_enabled = False
        
        # НОВОЕ: RollingCostModel для эмпирических затрат
        try:
            from rolling_cost_model import RollingCostModel
            ledger_reader = lambda start_ts, end_ts, types: self.financial_ledger.get_entries_by_type(start_ts, end_ts, types)
            self.rolling_cost_model = RollingCostModel(ledger_reader=ledger_reader)
            logger.info("[TradingBot] Инициализирован RollingCostModel")
        except Exception as e:
            logger.warning(f"[TradingBot] Ошибка инициализации RollingCostModel: {e}")
            self.rolling_cost_model = None
        
        # НОВОЕ: BNB Price Oracle
        try:
            from bnb_price_oracle import BNBPriceOracle
            def get_last_bnb_price():
                # Получаем последнюю цену BNB из ledger (если есть записи GAS_COST)
                try:
                    entries = self.financial_ledger.get_entries_by_type(
                        start_ts=time.time() - 86400,  # Последние 24 часа
                        end_ts=time.time(),
                        transaction_types=["gas_cost"]
                    )
                    if entries:
                        # Берем последнюю запись с bnb_usd в metadata
                        for entry in reversed(entries):
                            bnb_usd = entry.metadata.get("bnb_usd")
                            if bnb_usd and bnb_usd > 0:
                                return {"bnb_usd_price": bnb_usd, "timestamp": entry.timestamp}
                except:
                    pass
                return None
            
            self.bnb_price_oracle = BNBPriceOracle(
                web3=self.lp_manager.web3,
                ledger_callback=get_last_bnb_price
            )
            # Передаем oracle в LP Manager
            self.lp_manager._bnb_price_oracle = self.bnb_price_oracle
            logger.info("[TradingBot] Инициализирован BNB Price Oracle")
        except Exception as e:
            logger.warning(f"[TradingBot] Ошибка инициализации BNB Price Oracle: {e}")
            self.bnb_price_oracle = None
        
        # НОВОЕ: Передаем RollingCostModel в компоненты
        if self.rolling_cost_model:
            # В RebalancingThreshold
            if hasattr(self, 'threshold_calc'):
                # Будет передаваться при вызове calculate_optimal_threshold
                pass
            
            # В SwitchCostEstimator (если есть)
            if hasattr(self, 'switch_decision_engine') and self.switch_decision_engine:
                if hasattr(self.switch_decision_engine, 'cost_estimator'):
                    self.switch_decision_engine.cost_estimator.rolling_cost_model = self.rolling_cost_model
                    self.switch_decision_engine.cost_estimator.bnb_price_oracle = self.bnb_price_oracle
        
        # НОВОЕ: Передаем financial_ledger в realistic_execution
        if hasattr(self, 'realistic_execution'):
            self.realistic_execution.financial_ledger = self.financial_ledger
        
        # ФИНАНСОВЫЙ УЧЁТ: Исправленный IL калькулятор
        from il_calculator_fixed import ILCalculatorFixed
        self.il_calculator_fixed = ILCalculatorFixed()
        logger.info("[TradingBot] Инициализирован исправленный IL калькулятор")
        
        # НОВАЯ АРХИТЕКТУРА: IL и Gamma трекеры
        from il_tracker import ILTracker
        from gamma_tracker import GammaTracker
        self.il_tracker = ILTracker(
            il_budget_usd=CONFIG.get("il_budget_usd", 10.0),
            history_window_hours=CONFIG.get("il_history_window_hours", 24.0)
        )
        self.gamma_tracker = GammaTracker(
            price_history_window=CONFIG.get("gamma_price_history_window", 100),
            velocity_period_hours=CONFIG.get("gamma_velocity_period_hours", 1.0)
        )
        logger.info("[TradingBot] Инициализированы ILTracker и GammaTracker")
        
        # НОВАЯ АРХИТЕКТУРА: Decision Engine и Risk Cost Engine
        from decision_engine import DecisionEngine, ILMetrics as DEILMetrics, GammaMetrics as DEGammaMetrics, DeltaMetrics, RiskContext
        from risk_cost_engine import RiskCostEngine, ILState, GammaState, DeltaState
        # НОВОЕ: Использование параметров из активного deployed профиля
        il_soft_pct = CONFIG.get("il_soft_threshold_pct", 0.5)
        il_hard_pct = CONFIG.get("il_hard_threshold_pct", 2.0)
        min_rebalance_cooldown_sec = CONFIG.get("min_rebalance_cooldown_sec", 300)
        
        # Пробуем получить параметры из активного профиля
        if self.profile_manager:
            active_profile = self.profile_manager.get_active_profile()
            if active_profile and active_profile.status == ProfileStatus.DEPLOYED and active_profile.params:
                params = active_profile.params
                
                # Извлекаем параметры (если диапазон - используем среднее)
                def get_param_value(param_name: str, default: float) -> float:
                    if param_name not in params:
                        return default
                    value = params[param_name]
                    if isinstance(value, list) and len(value) >= 2:
                        # Диапазон - используем среднее
                        return (value[0] + value[1]) / 2.0
                    elif isinstance(value, (int, float)):
                        # Финальное значение
                        return float(value)
                    return default
                
                il_soft_pct = get_param_value("il_soft_pct", il_soft_pct)
                il_hard_pct = get_param_value("il_hard_pct", il_hard_pct)
                cooldown_minutes = get_param_value("cooldown_minutes", min_rebalance_cooldown_sec / 60.0)
                min_rebalance_cooldown_sec = int(cooldown_minutes * 60)
                
                logger.info(
                    f"[ProfileParams] Используются параметры из deployed профиля {active_profile.profile_id}: "
                    f"il_soft={il_soft_pct:.2f}%, il_hard={il_hard_pct:.2f}%, cooldown={cooldown_minutes:.1f}min"
                )
            else:
                logger.warning("[ProfileParams] Активный deployed профиль не найден, используются дефолтные значения из CONFIG")
        
        self.decision_engine = DecisionEngine(
            il_soft_threshold_pct=il_soft_pct,
            il_hard_threshold_pct=il_hard_pct,
            il_slope_threshold=CONFIG.get("il_slope_threshold", 0.01),
            gamma_pressure_threshold=CONFIG.get("gamma_pressure_threshold", 0.5),
            delta_drift_threshold_usd=CONFIG.get("delta_drift_threshold_usd", 140.0),
            min_rebalance_cooldown_sec=min_rebalance_cooldown_sec,
            max_rebalance_per_hour=CONFIG.get("max_rebalance_per_hour", 3),
            min_decision_interval_sec=CONFIG.get("min_decision_interval_sec", 600),  # HARDENING
            max_actions_per_hour=CONFIG.get("max_actions_per_hour", 3)  # HARDENING
        )
        self.risk_cost_engine = RiskCostEngine(
            il_cost_multiplier=CONFIG.get("il_cost_multiplier", 1.0),
            gamma_cost_multiplier=CONFIG.get("gamma_cost_multiplier", 0.5),
            delta_cost_multiplier=CONFIG.get("delta_cost_multiplier", 0.1),
            # HARDENING: Пороги для нормализации
            il_hard_threshold_pct=CONFIG.get("il_hard_threshold_pct", 2.0),
            gamma_pressure_threshold=CONFIG.get("gamma_pressure_threshold", 0.5),
            delta_threshold_usd=CONFIG.get("delta_drift_threshold_usd", 140.0),
            # HARDENING: Веса для нормализованных компонентов
            risk_cost_weights=CONFIG.get("risk_cost_weights", {"il": 0.4, "gamma": 0.35, "delta": 0.25})
        )
        logger.info("[TradingBot] Инициализированы DecisionEngine и RiskCostEngine")
        
        # НОВАЯ АРХИТЕКТУРА: AdaptiveRange v2
        from adaptive_range_v2 import AdaptiveRangeV2
        self.adaptive_range_v2 = AdaptiveRangeV2(
            min_range_pct=CONFIG.get("min_lp_range_pct", 0.06),
            max_range_pct=CONFIG.get("max_lp_range_pct", 0.20),
            gamma_target_min=CONFIG.get("gamma_target_min", 0.1),
            gamma_target_max=CONFIG.get("gamma_target_max", 0.5),
            il_budget_max_pct=CONFIG.get("il_budget_max_pct", 2.0),
            range_update_cooldown_minutes=CONFIG.get("range_update_cooldown_minutes", 60.0)  # HARDENING
        )
        logger.info("[TradingBot] Инициализирован AdaptiveRangeV2")
        
        # НОВАЯ АРХИТЕКТУРА: Soft Rebalancer
        from soft_rebalance import SoftRebalancer
        self.soft_rebalancer = SoftRebalancer(
            max_chunks=CONFIG.get("soft_rebalance_max_chunks", 5),
            min_chunk_size_aster=CONFIG.get("soft_rebalance_min_chunk_size", 10.0),
            twap_interval_sec=CONFIG.get("soft_rebalance_twap_interval_sec", 30.0),
            partial_rebalance_ratio=CONFIG.get("partial_rebalance_ratio", 0.7),
            twap_always_reduce_only=CONFIG.get("twap_always_reduce_only", True),  # HARDENING
            twap_cancel_on_vol_expansion=CONFIG.get("twap_cancel_on_vol_expansion", True)  # HARDENING
        )
        logger.info("[TradingBot] Инициализирован SoftRebalancer")
        
        # ФИНАНСОВЫЙ УЧЁТ: Slippage Tracker
        from slippage_tracker import SlippageTracker
        self.slippage_tracker = SlippageTracker(self.financial_ledger)
        # Подключаем к realistic_execution для автоматической записи slippage
        self.realistic_execution.slippage_tracker = self.slippage_tracker
        logger.info("[TradingBot] Инициализирован Slippage Tracker")
        
        # ФИНАНСОВЫЙ УЧЁТ: Gamma Loss Calculator
        from gamma_loss_calculator import GammaLossCalculator
        self.gamma_loss_calculator = GammaLossCalculator(self.financial_ledger)
        logger.info("[TradingBot] Инициализирован Gamma Loss Calculator")
        
        # ФИНАНСОВЫЙ УЧЁТ: Daily Audit Reporter
        from daily_audit_report import DailyAuditReporter
        self.audit_reporter = DailyAuditReporter(self.financial_ledger)
        logger.info("[TradingBot] Инициализирован Daily Audit Reporter")
        
        # Сохраняем типы для использования в методах
        self.DEILMetrics = DEILMetrics
        self.DEGammaMetrics = DEGammaMetrics
        self.DeltaMetrics = DeltaMetrics
        self.RiskContext = RiskContext
        self.ILState = ILState
        self.GammaState = GammaState
        self.DeltaState = DeltaState
        
        # Менеджер истории метрик (сохраняет историю в файл, не удаляется при перезапуске)
        from metrics_history import MetricsHistory
        self.metrics_history = MetricsHistory(history_file="metrics_history.json")
        
        # Трекер ежедневных балансов и статей доходов/расходов
        from daily_balance_tracker import DailyBalanceTracker
        self.daily_tracker = DailyBalanceTracker(log_file="daily_balance_log.json")
        
        self.circuit_breaker = CircuitBreaker()
        self.data_cache = DataCache(CONFIG.get("cache_ttl_sec", 1.0))
        
        # Кеш для LP fees, чтобы не дергать RPC в каждом цикле
        self.lp_fees_cache = {"timestamp": 0.0, "data": None}

        self.v3feed = PancakeV3PoolFeed(
            rotator=self.rotator,
            pool_addr=CONFIG["pool_address"],
            token0_decimals=CONFIG["token0_decimals"],
            token1_decimals=CONFIG["token1_decimals"],
            aster_is_token0=CONFIG.get("aster_is_token0", True),
        )
        
        self.hyper_ws = HyperWSFeed(
            ws_url=CONFIG.get("hyperliquid", {}).get("ws_url", "wss://api.hyperliquid.xyz/ws"), 
            coin=CONFIG["hyper_coin"]
        )

        self.position_created = False
        self.last_rebalance_time = 0
        self.last_lp_rebalance_time = 0
        self.is_running = False
        self.last_degraded_rebalance_time = 0  # Последняя попытка безопасной ребалансировки в деградации
        
        # ОПТИМИЗАЦИЯ 2: Отслеживание последней цены для динамической корректировки хеджа
        self.last_hedge_price = 0.0
        self.last_hedge_price_time = 0.0
        
        # ОПТИМИЗАЦИЯ 6: Мониторинг IL в реальном времени
        self.last_il_value = 0.0
        self.last_il_time = 0.0
        self.il_growth_rate = 0.0  # USD/минуту
        
        # Состояние деградации системы
        self.degradation_status = "HEALTHY"  # HEALTHY, DEGRADED, UNHEALTHY
        self.degraded_components = []  # Список компонентов в деградации
        self.last_degradation_log_time = 0
        
        # Метрики производительности
        self.initial_capital = CONFIG.get("initial_capital_usd", 100.0)
        self.start_time = time.time()
        self.initial_equity = None  # Будет установлен при старте
        
        self.setup_file_logger()
        
        logger.info("[RealTradingBot] Инициализирован успешно")

        # Диагностика Hyperliquid аккаунта: сравниваем адрес из ключа и адрес LP кошелька (часто это ожидаемый адрес Hyper)
        try:
            candidates = list({self.hyper_api.wallet_address, self.lp_manager.account_address})
            diag = self.hyper_api.diagnose_addresses(candidates)
            logger.info(f"[HyperliquidAPI] Диагностика адресов (accountValue/withdrawable): {diag}")
        except Exception as e:
            logger.debug(f"[HyperliquidAPI] Диагностика адресов не удалась: {e}")

    def setup_file_logger(self):
        self.event_logger = logging.getLogger("events")
        # PHASE 2: Используем относительный путь через config
        from config import get_log_dir
        event_handler = logging.FileHandler(str(get_log_dir() / "trading_events.log"), encoding='utf-8')
        event_handler.setFormatter(logging.Formatter(
            '%(asctime)s | %(levelname)-8s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        ))
        self.event_logger.addHandler(event_handler)
        self.event_logger.setLevel(logging.INFO)
        self.event_logger.propagate = False

    def get_adaptive_rebalance_interval(self, realized_vol: float) -> float:
        """
        ОПТИМИЗАЦИЯ 4: Адаптивный интервал ребалансировки на основе волатильности.
        
        Args:
            realized_vol: Реализованная волатильность (0-1, где 0.1 = 10%)
            
        Returns:
            Интервал в секундах
        """
        base_interval = CONFIG.get("medium_rebalance_interval_sec", 300)
        
        if realized_vol > 0.10:  # Высокая волатильность (>10%)
            return base_interval * 0.5  # В 2 раза чаще
        elif realized_vol > 0.05:  # Средняя волатильность (5-10%)
            return base_interval * 0.75  # В 1.33 раза чаще
        else:  # Низкая волатильность (<5%)
            return base_interval  # Стандартный интервал
    
    def get_adaptive_fee_collection_interval(self, realized_vol: float) -> float:
        """
        ОПТИМИЗАЦИЯ 5: Адаптивный интервал сбора комиссий на основе волатильности.
        
        Args:
            realized_vol: Реализованная волатильность (0-1, где 0.1 = 10%)
            
        Returns:
            Интервал в секундах
        """
        base_interval = CONFIG.get("fee_collection_interval_sec", 7200)
        
        if realized_vol > 0.10:  # Высокая волатильность (>10%)
            return base_interval * 0.5  # Каждый час при высокой волатильности
        else:
            return base_interval  # Стандартный интервал
    
    def update_il_and_gamma_metrics(self, current_price: float) -> tuple:
        """
        ФИНАНСОВЫЙ УЧЁТ: Обновление IL и Gamma метрик с записью в Ledger
        
        Args:
            current_price: Текущая цена
            
        Returns:
            (il_metrics, gamma_metrics) для использования в DecisionEngine
        """
        try:
            # Получаем текущие данные LP позиции
            positions = self.lp_manager.find_existing_positions(force_refresh=False)
            if not positions or len(positions) == 0:
                return None, None
            
            position = positions[0]
            current_aster = position.aster_amount
            current_usdt = position.usdt_amount
            
            # ФИНАНСОВЫЙ УЧЁТ: Используем исправленный IL калькулятор
            position_id = str(position.token_id) if hasattr(position, 'token_id') else "default"
            
            # Проверяем, есть ли baseline для этой позиции
            baseline = self.il_calculator_fixed.get_baseline(position_id)
            if not baseline:
                # Устанавливаем baseline при первом вызове
                capital_usd = current_aster * current_price + current_usdt
                self.il_calculator_fixed.set_baseline(position_id, capital_usd, current_price, current_aster, current_usdt)
                baseline = self.il_calculator_fixed.get_baseline(position_id)
            
            # Рассчитываем IL с dynamic baseline
            il_usd, il_pct = self.il_calculator_fixed.calculate_il(
                position_id, current_price, current_aster, current_usdt
            )
            
            # ФИНАНСОВЫЙ УЧЁТ: Записываем IL в Ledger
            from financial_ledger import TransactionType
            previous_il = getattr(self, '_last_il_usd', {}).get(position_id, 0.0)
            il_delta = il_usd - previous_il
            
            if abs(il_delta) > 0.01:  # Записываем только значимые изменения
                self.financial_ledger.record_transaction(
                    TransactionType.IL_USD,
                    il_delta,  # Изменение IL (отрицательное = убыток)
                    f"IL update for position {position_id}",
                    lp_position_id=position_id,
                    il_pct=il_pct,
                    baseline_hodl_value=baseline.capital_usd
                )
                self._last_il_usd = getattr(self, '_last_il_usd', {})
                self._last_il_usd[position_id] = il_usd
            
            # Обновляем IL tracker (для совместимости с DecisionEngine)
            if not self.il_tracker.initial_price:
                # Инициализируем при первом вызове
                initial_aster = self.profitability_calculator.initial_aster_amount
                initial_usdt = self.profitability_calculator.initial_usdt_amount
                initial_price = self.profitability_calculator.initial_price
                if initial_price > 0 and initial_aster > 0:
                    self.il_tracker.set_initial_position(initial_aster, initial_usdt, initial_price)
            
            # Обновляем IL tracker с исправленными значениями
            il_metrics = self.il_tracker.update(current_price, current_aster, current_usdt)
            # Перезаписываем IL значениями из исправленного калькулятора
            il_metrics.current_il_usd = il_usd
            il_metrics.current_il_pct = il_pct
            
            # Обновляем Gamma tracker
            # Получаем gamma exposure из delta_calculator
            try:
                tick_lower = position.tick_lower
                tick_upper = position.tick_upper
                liquidity = position.liquidity
                gamma_exposure = self.delta_calculator.calculate_gamma_exposure(
                    current_price=current_price,
                    tick_lower=tick_lower,
                    tick_upper=tick_upper,
                    liquidity=liquidity,
                    aster_in_lp=current_aster,
                    usdt_in_lp=current_usdt
                )
            except Exception as e:
                logger.debug(f"[Metrics] Ошибка расчета gamma exposure: {e}")
                gamma_exposure = 0.0
            
            self.gamma_tracker.update_price(current_price)
            gamma_metrics = self.gamma_tracker.update(gamma_exposure, current_price)
            
            # Сохраняем в state
            self.state.il_metrics = {
                "current_il_usd": il_metrics.current_il_usd,
                "current_il_pct": il_metrics.current_il_pct,
                "il_slope": il_metrics.il_slope,
                "max_il_per_cycle": il_metrics.max_il_per_cycle,
                "il_budget_remaining": il_metrics.il_budget_remaining
            }
            self.state.gamma_metrics = {
                "gamma_exposure": gamma_metrics.gamma_exposure,
                "gamma_pressure": gamma_metrics.gamma_pressure,
                "price_velocity": gamma_metrics.price_velocity,
                "atr": gamma_metrics.atr,
                "volatility": gamma_metrics.volatility,
                "market_regime": gamma_metrics.market_regime
            }
            self.state.market_regime = gamma_metrics.market_regime
            
            return il_metrics, gamma_metrics
            
        except Exception as e:
            logger.debug(f"[Metrics] Ошибка обновления IL/Gamma метрик: {e}")
            return None, None
    
    def monitor_il_realtime(self, current_price: float) -> None:
        """
        ОПТИМИЗАЦИЯ 6: Мониторинг накопления IL в реальном времени.
        ОБНОВЛЕНО: Использует ILTracker для расширенных метрик
        
        Args:
            current_price: Текущая цена
        """
        try:
            # Получаем текущую LP позицию
            lp_positions = self.lp_manager.find_existing_positions(force_refresh=False)
            if not lp_positions:
                return
            
            active_position = max(lp_positions, key=lambda p: p.liquidity)
            if active_position.liquidity <= 0:
                return
            
            # Получаем текущие балансы
            token0_amount = active_position.token0_amount
            token1_amount = active_position.token1_amount
            
            if self.lp_manager.is_aster_token0:
                current_aster = token0_amount
                current_usdt = token1_amount
            else:
                current_aster = token1_amount
                current_usdt = token0_amount
            
            # Рассчитываем IL
            if self.profitability_calculator.initial_price > 0:
                il_usd, il_pct = self.profitability_calculator.calculate_impermanent_loss(
                    initial_price=self.profitability_calculator.initial_price,
                    current_price=current_price,
                    initial_aster=self.profitability_calculator.initial_aster_amount,
                    initial_usdt=self.profitability_calculator.initial_usdt_amount,
                    current_aster=current_aster,
                    current_usdt=current_usdt
                )
                
                # Рассчитываем скорость роста IL
                current_time = time.time()
                if self.last_il_time > 0:
                    time_diff_minutes = (current_time - self.last_il_time) / 60.0
                    if time_diff_minutes > 0:
                        il_diff = il_usd - self.last_il_value
                        if time_diff_minutes > 0 and math.isfinite(time_diff_minutes):
                            self.il_growth_rate = il_diff / time_diff_minutes  # USD/минуту
                            if not math.isfinite(self.il_growth_rate):
                                self.il_growth_rate = 0.0
                        else:
                            self.il_growth_rate = 0.0
                        
                        # Предупреждения
                        if self.il_growth_rate > 0.10:  # IL растет > $0.10/минуту
                            logger.warning(f"[IL Monitor] ⚠️ Быстрый рост IL: {self.il_growth_rate:.4f} USD/минуту "
                                         f"(текущий IL: ${il_usd:.2f}, {il_pct:.2f}%)")
                        
                        # Проверяем соотношение IL vs Fees
                        if hasattr(self, 'daily_tracker'):
                            try:
                                current_record = self.daily_tracker.records.get(self.daily_tracker.current_date)
                                if current_record:
                                    fees_today = current_record.lp_fees_collected_usd
                                    if il_usd > fees_today and fees_today > 0:
                                        logger.error(f"[IL Monitor] ❌ КРИТИЧНО: IL (${il_usd:.2f}) > Fees за день (${fees_today:.2f})!")
                            except Exception as e:
                                logger.debug(f"[IL Monitor] Ошибка обновления IL метрик: {e}")
                
                self.last_il_value = il_usd
                self.last_il_time = current_time
                
        except Exception as e:
            logger.debug(f"[IL Monitor] Ошибка мониторинга IL: {e}")
    
    def predict_price_movement(self, pool_price: float, hyper_price: float) -> Optional[Dict[str, float]]:
        """
        ОПТИМИЗАЦИЯ 8: Предсказание движения цены для проактивного хеджирования.
        
        Args:
            pool_price: Цена в пуле
            hyper_price: Цена на Hyperliquid
            
        Returns:
            Dict с prediction (направление: 1=вверх, -1=вниз, 0=нейтрально) и confidence (0-1)
            или None если предсказание отключено или недостаточно данных
        """
        if not CONFIG.get("price_prediction_enabled", False):
            return None
        
        try:
            # Базовая логика: анализ спреда и тренда
            spread_pct = abs(hyper_price - pool_price) / pool_price * 100 if pool_price > 0 else 0
            
            # Если спред большой, возможно движение цены для арбитража
            if spread_pct > 0.5:
                # Если цена на Hyper выше - возможно движение вниз (и наоборот)
                if hyper_price > pool_price:
                    prediction = -1  # Вниз
                    confidence = min(0.8, spread_pct / 2.0)  # Уверенность на основе спреда
                else:
                    prediction = 1  # Вверх
                    confidence = min(0.8, spread_pct / 2.0)
                
                if confidence >= CONFIG.get("price_prediction_confidence_threshold", 0.70):
                    logger.info(f"[PricePrediction] Предсказание: направление={prediction}, уверенность={confidence:.2f}, спред={spread_pct:.2f}%")
                    return {"prediction": prediction, "confidence": confidence}
            
            return None
        except Exception as e:
            logger.debug(f"[PricePrediction] Ошибка предсказания: {e}")
            return None
    
    def _get_target_hedge_aster(self, current_price: float, price_change_pct: float = 0.0) -> float:
        """Целевой размер хеджа в ASTER (delta_aster) для основной LP позиции.
        
        Использует DeltaCalculator и данные активной LP позиции (ticks/liquidity/amounts).
        При ошибке возвращает fallback (aster_exposure) и логирует предупреждение.
        """
        try:
            lp_positions = self.lp_manager.find_existing_positions(force_refresh=False)
            if not lp_positions:
                return 0.0
            
            active_position = max(lp_positions, key=lambda p: p.liquidity)
            if active_position.liquidity <= 0:
                return 0.0
            
            token0_amount = active_position.token0_amount
            token1_amount = active_position.token1_amount
            
            if self.lp_manager.is_aster_token0:
                aster_in_lp = token0_amount
                usdt_in_lp = token1_amount
            else:
                aster_in_lp = token1_amount
                usdt_in_lp = token0_amount
            
            delta_exposure = self.profitability_calculator.calculate_delta_exposure(
                current_price=current_price,
                tick_lower=active_position.tick_lower,
                tick_upper=active_position.tick_upper,
                liquidity=active_position.liquidity,
                aster_in_lp=aster_in_lp,
                usdt_in_lp=usdt_in_lp
            )
            
            # ОПТИМИЗАЦИЯ 3: Gamma-Aware Delta корректировка хеджа
            base_hedge = float(delta_exposure.delta_aster)
            
            # НОВОЕ: Используем GammaAwareDeltaCalculator для более точного расчета
            try:
                # Рассчитываем gamma exposure
                current_tick = self.delta_calculator.price_to_tick(current_price)
                gamma = self.gamma_aware_calc.calculate_gamma(
                    tick_lower=active_position.tick_lower,
                    tick_upper=active_position.tick_upper,
                    current_tick=current_tick
                )
                
                # Получаем текущую волатильность для gamma adjustment
                volatility = 0.05  # Fallback 5%
                try:
                    if hasattr(self.v3feed, 'price_history') and len(self.v3feed.price_history) >= 10:
                        volatility = self.delta_calculator.calculate_realized_volatility(
                            [(time.time() - (len(self.v3feed.price_history) - i) * 60, p) 
                             for i, p in enumerate(self.v3feed.price_history[-20:])],
                            days=7
                        )
                except:
                    pass
                
                # Gamma-adjusted hedge calculation
                gamma_adjusted_hedge, gamma_risk = self.gamma_aware_calc.calculate_gamma_adjusted_hedge(
                    lp_delta=base_hedge,
                    gamma=gamma,
                    volatility=volatility,
                    time_horizon_hours=24
                )
                
                # Используем gamma-adjusted hedge если есть значительная gamma risk
                if abs(gamma_risk) > 0.0001:  # Если gamma risk > 0.01%
                    logger.debug(
                        f"[Hedge] Gamma-Aware корректировка: base={base_hedge:.4f}, "
                        f"gamma={gamma:.6f}, vol={volatility:.4%}, gamma_risk={gamma_risk:.6f}, "
                        f"adjusted={gamma_adjusted_hedge:.4f}"
                    )
                    return gamma_adjusted_hedge
                else:
                    logger.debug(f"[Hedge] Gamma risk negligible ({gamma_risk:.6f}), using base hedge")
                    return base_hedge
                    
            except Exception as e:
                logger.debug(f"[Hedge] Ошибка Gamma-Aware расчета: {e}, используем базовый хедж", exc_info=True)
                return base_hedge
        except Exception as e:
            logger.warning(f"[Hedge] Ошибка расчёта целевого хеджа через DeltaCalculator: {e}. Используем fallback.", exc_info=True)
            try:
                return float(self.lp_manager.calculate_aster_exposure(current_price))
            except Exception:
                return 0.0

    async def get_consensus_price(self) -> Optional[float]:
        """
        ДОПОЛНИТЕЛЬНАЯ ОПТИМИЗАЦИЯ: Получение консенсусной цены из нескольких источников
        Используется для критичных операций для защиты от ошибок одного источника
        """
        try:
            result = await self.multi_source_oracle.get_consensus_price(
                lp_manager=self.lp_manager,
                v3feed=self.v3feed,
                pool_address=getattr(self.lp_manager, 'pool_address', None)
            )
            
            if result.confidence > 0.7:  # Высокая уверенность
                logger.debug(
                    f"[MultiSourceOracle] Консенсусная цена: ${result.consensus_price:.6f} "
                    f"(confidence: {result.confidence:.2%}, sources: {result.sources_count}, "
                    f"max_dev: {result.max_deviation_pct:.2%})"
                )
                return result.consensus_price
            else:
                logger.warning(
                    f"[MultiSourceOracle] Низкая уверенность: {result.confidence:.2%}, "
                    f"используем fallback на один источник"
                )
                # Fallback на обычный источник
                return self.v3feed.fetch_once() if self.v3feed else None
                
        except OracleFailure as e:
            logger.warning(f"[MultiSourceOracle] Fallback на один источник: {e}")
            # Fallback на обычный источник
            return self.v3feed.fetch_once() if self.v3feed else None
        except Exception as e:
            logger.debug(f"[MultiSourceOracle] Ошибка получения консенсусной цены: {e}")
            # Fallback на обычный источник
            return self.v3feed.fetch_once() if self.v3feed else None
    
    async def calculate_hedge_delta(self, current_price: float) -> float:
        """Расчет дельты хеджа для LP позиции.
        
        ВАЖНО: Хеджируем не просто количество ASTER в LP, а целевую дельта-экспозицию LP (delta_aster).
        КРИТИЧЕСКОЕ: Использует РЕАЛЬНУЮ позицию с биржи, а не state.
        ОПТИМИЗАЦИЯ 3: Учитывает Gamma Exposure для более точного хеджирования.
        """
        try:
            # ОПТИМИЗАЦИЯ 2: Рассчитываем изменение цены для Gamma корректировки
            price_change_pct = 0.0
            if self.last_hedge_price > 0 and current_price > 0 and math.isfinite(self.last_hedge_price) and math.isfinite(current_price):
                price_change_pct = ((current_price - self.last_hedge_price) / self.last_hedge_price) * 100
                if not math.isfinite(price_change_pct):
                    price_change_pct = 0.0
            
            target_hedge_aster = self._get_target_hedge_aster(current_price, price_change_pct)
            
            # Сохраняем в state для мониторинга
            self.state.lp_aster_exposure = target_hedge_aster
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Используем РЕАЛЬНУЮ позицию с биржи, а не state!
            # Это предотвращает открытие множественных позиций из-за рассинхронизации state
            try:
                real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                real_short = 0.0
                # КРИТИЧЕСКОЕ: Суммируем ВСЕ шорт позиции, а не только первую!
                # Позиция может быть открыта несколькими ордерами
                for pos in real_positions:
                    pos_size = pos.get("size", 0)
                    if pos_size < 0:  # Шорт позиция (отрицательный размер)
                        real_short += abs(pos_size)  # Суммируем все шорт позиции
                
                # ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ для диагностики
                logger.debug(f"[Hedge] get_positions вернул {len(real_positions)} позиций, real_short={real_short:.6f} ASTER")
                if len(real_positions) > 0:
                    logger.debug(f"[Hedge] Детали позиций: {[{'size': p.get('size', 0), 'coin': p.get('coin', 'N/A')} for p in real_positions]}")
                
                # Синхронизируем state с реальной позицией для согласованности
                state_short = abs(self.state.short_position)
                if abs(state_short - real_short) > 0.1:
                    logger.warning(f"[Hedge] ⚠️ State рассинхронизирован! State: {state_short:.6f}, Real: {real_short:.6f}. Синхронизируем...")
                    if real_short > 0:
                        logger.warning(f"[Hedge] ⚠️ ВНИМАНИЕ: Найдена позиция {real_short:.6f} ASTER, но state показывает {state_short:.6f}")
                    self.state.short_position = -real_short if real_short > 0 else 0.0
                
                current_short = real_short
            except Exception as e:
                logger.warning(f"[Hedge] Ошибка получения реальной позиции: {e}. Используем state как fallback.")
                # Fallback на state, но это нежелательно
                current_short = abs(self.state.short_position)
            
            # ЗАЩИТА: Если целевой хедж = 0 или слишком мал, но у нас есть SHORT позиция,
            # нужно проверить, действительно ли позиция закрыта или это ошибка RPC
            if target_hedge_aster < 1.0 and current_short > 1.0:
                # Проверяем, есть ли реальная LP позиция
                try:
                    positions = self.lp_manager.find_existing_positions(force_refresh=False)
                    has_active_position = any(p.liquidity > 0 for p in positions)
                    
                    if not has_active_position:
                        # Реально закрытая позиция - нужно закрыть хедж
                        logger.warning(f"[Hedge] LP позиция закрыта, закрываем хедж: {current_short:.6f} ASTER")
                        return -current_short  # Отрицательная дельта для закрытия
                    else:
                        # Возможная ошибка RPC - пропускаем
                        logger.warning(f"[Hedge] Целевой хедж слишком мал ({target_hedge_aster:.6f}), но позиция существует. "
                                     f"Пропускаем изменение хеджа (возможная ошибка RPC)")
                        return 0.0
                except Exception as e:
                    # В случае ошибки при проверке позиций, пропускаем (безопаснее)
                    logger.warning(f"[Hedge] Ошибка проверки LP позиций: {e}. Пропускаем изменение хеджа")
                    return 0.0
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Убрали hedge ratio - используем простое выравнивание
            # Hedge ratio не нужен - дельта уже учитывает точное соотношение ASTER в LP
            # Простая логика: если LP > Short → открыть (LP - Short), если Short > LP → закрыть (Short - LP)
            delta = target_hedge_aster - current_short
            
            logger.info(
                f"[Hedge] LP exposure: {target_hedge_aster:.6f} ASTER, "
                f"Short: {current_short:.6f} ASTER, "
                f"Delta: {delta:.6f} ASTER ({'+открыть' if delta > 0 else '-закрыть'})"
            )
            
            return delta
            
        except Exception as e:
            logger.error(f"[Hedge] Error calculating delta: {e}")
            return 0.0

    def _validate_price_spread(self, pool_price: float, hyper_price: float, max_spread_pct: float = 2.0) -> bool:
        """
        Проверка спреда между ценами PancakeSwap и Hyperliquid
        
        Args:
            pool_price: Цена из PancakeSwap
            hyper_price: Цена из Hyperliquid
            max_spread_pct: Максимальный допустимый спред в процентах
        
        Returns:
            True если спред в норме, False если слишком большой
        """
        if pool_price <= 0 or hyper_price <= 0:
            logger.warning(f"[PriceValidation] Некорректные цены: pool={pool_price:.6f}, hyper={hyper_price:.6f}")
            return False
        
        spread_pct = abs(hyper_price - pool_price) / pool_price * 100 if pool_price > 0 and math.isfinite(pool_price) and math.isfinite(hyper_price) else 0.0
        if not math.isfinite(spread_pct):
            spread_pct = 0.0
        if spread_pct > max_spread_pct:
            logger.error(f"[PriceValidation] ❌ Слишком большой спред: {spread_pct:.2f}% "
                        f"(pool={pool_price:.6f}, hyper={hyper_price:.6f}, max={max_spread_pct}%)")
            return False
        
        logger.debug(f"[PriceValidation] Спред в норме: {spread_pct:.2f}%")
        return True

    def check_liquidation_risk(self, balance: float, position_size: float, entry_price: float, current_price: float, leverage: float) -> tuple[bool, float, float]:
        """
        Проверка риска ликвидации для шорт позиции.
        Возвращает (is_risk, liquidation_price, risk_level_pct)
        risk_level_pct - процент до ликвидации (положительный = близко, отрицательный = далеко)
        
        ВАЖНО: Если баланс <= 0 (ошибка API), возвращает (False, 0.0, 0.0) 
        чтобы избежать false positive и случайного закрытия позиции.
        """
        try:
            if abs(position_size) == 0:
                return False, 0.0, 0.0
            
            # КРИТИЧЕСКАЯ ЗАЩИТА: Если баланс <= 0, это скорее всего ошибка API, не реальный риск
            # Не закрываем позицию на основе невалидных данных
            if balance <= 0:
                logger.debug(f"[Risk] Баланс <= 0 ({balance:.2f}), пропускаем проверку ликвидации (возможна ошибка API)")
                return False, 0.0, 0.0
            
            # Для шорта ликвидация происходит при росте цены
            # Упрощенный расчет: margin_used = position_size * entry_price / leverage
            margin_used = abs(position_size) * entry_price / leverage
            margin_available = balance - margin_used
            
            # Если margin_available < 0, это может быть реальная проблема ИЛИ ошибка расчета
            # Но только если баланс валидный (проверено выше)
            if margin_available < 0:
                logger.warning(f"[Risk] margin_available < 0 ({margin_available:.2f}), но баланс валидный ({balance:.2f})")
                return True, 0.0, 100.0  # Уже ликвидирован или критический риск
            
            # Расчет цены ликвидации (для шорта - при росте цены)
            # liquidation_price = entry_price * (1 + margin_available / margin_used)
            if margin_used > 0:
                liquidation_price = entry_price * (1 + margin_available / margin_used)
            else:
                liquidation_price = entry_price * 2.0  # Fallback
            
            # Валидация цены ликвидации
            if liquidation_price <= 0 or liquidation_price <= entry_price:
                logger.warning(f"[Risk] Невалидная цена ликвидации: {liquidation_price:.6f} (entry: {entry_price:.6f})")
                return False, 0.0, 0.0  # Невалидные данные - не закрываем позицию
            
            # Расчет уровня риска: процент до ликвидации
            if liquidation_price > entry_price:
                risk_level_pct = ((current_price - entry_price) / (liquidation_price - entry_price)) * 100
            else:
                risk_level_pct = 0.0
            
            # Проверяем, близка ли текущая цена к ликвидации (10% запас)
            is_risk = current_price > liquidation_price * 0.9
            
            return is_risk, liquidation_price, risk_level_pct
            
        except Exception as e:
            logger.error(f"[Risk] Error checking liquidation risk: {e}")
            return False, 0.0, 0.0  # При ошибке не закрываем позицию
    
    async def check_and_manage_liquidation_risk(self, current_price: float):
        """
        Проверка и автоматическое управление риском ликвидации в реальном времени.
        Использует кешированный баланс при ошибках API для предотвращения false positive.
        Использует динамический max_leverage из adaptive_capital_manager.
        """
        try:
            if abs(self.state.short_position) == 0:
                return
            
            # Получаем баланс (использует кеш при ошибках)
            balance = self.hyper_api.get_balance()
            
            # КРИТИЧЕСКАЯ ЗАЩИТА: Если баланс = 0, проверяем кеш
            # Не закрываем позицию на основе невалидных данных
            if balance <= 0:
                cache_age = time.time() - self.hyper_api.balance_cache.get("timestamp", 0)
                cached_balance = self.hyper_api.balance_cache.get("data", 0)
                
                if cache_age < 300 and cached_balance > 0:
                    logger.debug(f"[Risk] Используем кешированный баланс ({cached_balance:.2f} USDC) для проверки ликвидации")
                    balance = cached_balance
                else:
                    logger.warning(f"[Risk] Баланс недоступен (0.00), пропускаем проверку ликвидации для предотвращения false positive")
                    return  # Не проверяем ликвидацию при невалидных данных
            
            # ИСПРАВЛЕНО: Используем динамический max_leverage из adaptive_capital_manager
            current_capital = self.state.total_equity if hasattr(self.state, 'total_equity') and self.state.total_equity > 0 else 1000.0
            try:
                # Получаем параметры из adaptive_capital_manager для динамического leverage
                params = self.adaptive_capital_manager.get_current_params(
                    capital=current_capital,
                    volatility=0.05,  # Fallback
                    funding_rate=self.hyper_ws.funding8h if hasattr(self.hyper_ws, 'funding8h') and self.hyper_ws.funding8h is not None else 0.0,
                    atr_pct=0.05  # Fallback
                )
                leverage = params.max_leverage
            except Exception as e:
                logger.warning(f"[Risk] Ошибка получения max_leverage из adaptive_capital_manager: {e}. Используем fallback из CONFIG.")
                leverage = CONFIG.get("hyperliquid_leverage", 5.0)
            
            entry_price = self.state.entry_price if self.state.entry_price > 0 else current_price
            
            is_risk, liquidation_price, risk_level_pct = self.check_liquidation_risk(
                balance=balance,
                position_size=self.state.short_position,
                entry_price=entry_price,
                current_price=current_price,
                leverage=leverage
            )
            
            if not is_risk:
                # Нет риска, но можем логировать уровень риска периодически
                return
            
            # ДОПОЛНИТЕЛЬНАЯ ЗАЩИТА: Проверяем валидность данных перед закрытием позиции
            if liquidation_price <= 0:
                logger.warning(f"[Risk] Невалидная цена ликвидации ({liquidation_price:.6f}), пропускаем закрытие позиции")
                return  # Не закрываем позицию при невалидных данных
            
            # Есть риск ликвидации
            logger.warning(f"[Risk] Liquidation risk detected: {risk_level_pct:.2f}% to liquidation "
                          f"(current: {current_price:.6f}, liquidation: {liquidation_price:.6f})")
            
            # Автоматическое управление риском
            if risk_level_pct > 10.0:  # Очень критично (>10%)
                # Критический риск - закрываем 75% позиции немедленно
                hedge_close_pct = 0.75
                close_size = abs(self.state.short_position) * hedge_close_pct
                logger.critical(f"[Risk] CRITICAL liquidation risk ({risk_level_pct:.2f}%)! "
                              f"Closing 75% hedge position: {close_size:.6f} ASTER")
                await self.send_alert(f"🚨 CRITICAL liquidation risk ({risk_level_pct:.2f}%)! Closing 75% hedge ({close_size:.6f} ASTER)")
                
                # Закрываем часть позиции (отрицательная дельта = закрытие)
                # КРИТИЧЕСКИЙ СЛУЧАЙ - используем taker для быстрого исполнения
                await self.execute_real_hedge(-close_size, current_price, is_critical=True)
                
                # КРИТИЧЕСКОЕ: Пропорционально уменьшаем LP позицию
                await self._reduce_lp_proportionally(hedge_close_pct, current_price, reason="critical_liquidation_risk")
                
            elif risk_level_pct > 5.0:  # Очень близко к ликвидации (>5%)
                # Критический риск - закрываем 50% позиции немедленно
                hedge_close_pct = 0.50
                close_size = abs(self.state.short_position) * hedge_close_pct
                logger.critical(f"[Risk] CRITICAL liquidation risk ({risk_level_pct:.2f}%)! "
                              f"Closing 50% hedge position: {close_size:.6f} ASTER")
                await self.send_alert(f"🚨 CRITICAL liquidation risk ({risk_level_pct:.2f}%)! Closing 50% hedge ({close_size:.6f} ASTER)")
                
                # Закрываем часть позиции (отрицательная дельта = закрытие)
                # КРИТИЧЕСКИЙ СЛУЧАЙ - используем taker для быстрого исполнения
                await self.execute_real_hedge(-close_size, current_price, is_critical=True)
                
                # КРИТИЧЕСКОЕ: Пропорционально уменьшаем LP позицию
                await self._reduce_lp_proportionally(hedge_close_pct, current_price, reason="critical_liquidation_risk")
                
            elif risk_level_pct > 2.0:  # Близко к ликвидации (2-5%)
                # Высокий риск - закрываем 25% позиции
                hedge_close_pct = 0.25
                close_size = abs(self.state.short_position) * hedge_close_pct
                logger.warning(f"[Risk] High liquidation risk ({risk_level_pct:.2f}%)! "
                             f"Closing 25% hedge position: {close_size:.6f} ASTER")
                await self.send_alert(f"⚠️ High liquidation risk ({risk_level_pct:.2f}%)! Closing 25% hedge ({close_size:.6f} ASTER)")
                
                # Закрываем часть позиции
                # КРИТИЧЕСКИЙ СЛУЧАЙ - используем taker для быстрого исполнения
                await self.execute_real_hedge(-close_size, current_price, is_critical=True)
                
                # КРИТИЧЕСКОЕ: Пропорционально уменьшаем LP позицию
                await self._reduce_lp_proportionally(hedge_close_pct, current_price, reason="high_liquidation_risk")
                
            else:  # Умеренный риск (0-2%)
                # Только предупреждение
                logger.warning(f"[Risk] Moderate liquidation risk: {risk_level_pct:.2f}% to liquidation")
                await self.send_alert(f"⚠️ Liquidation risk: {risk_level_pct:.2f}% to liquidation price {liquidation_price:.6f}")
                
        except Exception as e:
            logger.error(f"[Risk] Error managing liquidation risk: {e}")
    
    def check_lp_price_range(self, current_price: float) -> tuple[bool, str, Optional[float], Optional[float], Optional[float]]:
        """
        Проверка, находится ли цена в диапазоне LP позиции.
        Читает данные напрямую из пула для точного определения диапазона.
        Возвращает (is_in_range, status_message, price_lower, price_upper, distance_to_boundary_pct)
        distance_to_boundary_pct: расстояние до ближайшей границы в % от ширины диапазона (0-50%)
        
        КРИТИЧЕСКОЕ: Проверяет ВСЕ активные позиции и выбирает ту, которая ближе всего к границе диапазона
        (для ребалансировки), или позицию с максимальной ликвидностью (если все далеко от границы).
        """
        try:
            lp_positions = self.lp_manager.find_existing_positions(force_refresh=True)
            
            if not lp_positions:
                return True, "No LP positions", None, None, None
            
            # КРИТИЧЕСКОЕ: Игнорируем позиции с очень маленькой ликвидностью (остатки после закрытия)
            MIN_LIQUIDITY_THRESHOLD = 10000  # Минимальный порог ликвидности для активной позиции
            active_positions = [p for p in lp_positions if p.liquidity > MIN_LIQUIDITY_THRESHOLD]
            
            if not active_positions:
                # Проверяем, есть ли позиции с маленькой ликвидностью (остатки)
                small_liquidity_positions = [p for p in lp_positions if 0 < p.liquidity <= MIN_LIQUIDITY_THRESHOLD]
                if small_liquidity_positions:
                    logger.debug(f"[LP] Найдены позиции с остаточной ликвидностью: {[p.token_id for p in small_liquidity_positions]}")
                return True, "No active positions", None, None, None
            
            # КРИТИЧЕСКОЕ: Проверяем ВСЕ активные позиции и выбираем ту, которая ближе всего к границе
            # Это позволяет ребалансировать старые позиции, даже если они не с максимальной ликвидностью
            from lp_manager import tick_to_price, price_to_tick
            token0_decimals = self.lp_manager.token0_decimals
            token1_decimals = self.lp_manager.token1_decimals
            current_tick = price_to_tick(current_price, token0_decimals, token1_decimals)
            
            min_distance_pct = None
            closest_position = None
            closest_price_lower = None
            closest_price_upper = None
            
            for pos in active_positions:
                price_lower = tick_to_price(pos.tick_lower, token0_decimals, token1_decimals)
                price_upper = tick_to_price(pos.tick_upper, token0_decimals, token1_decimals)
                range_width = price_upper - price_lower
                
                if range_width > 0:
                    distance_to_lower = current_price - price_lower
                    distance_to_upper = price_upper - current_price
                    min_distance = min(distance_to_lower, distance_to_upper)
                    distance_pct = (min_distance / range_width) * 100.0 if range_width > 0 and math.isfinite(range_width) else 0.0
                    if not math.isfinite(distance_pct):
                        distance_pct = 0.0
                    
                    # Выбираем позицию, которая ближе всего к границе (для ребалансировки)
                    if min_distance_pct is None or distance_pct < min_distance_pct:
                        min_distance_pct = distance_pct
                        closest_position = pos
                        closest_price_lower = price_lower
                        closest_price_upper = price_upper
            
            # Если не нашли позицию (все вне диапазона), используем позицию с максимальной ликвидностью
            if closest_position is None:
                closest_position = max(active_positions, key=lambda p: p.liquidity)
                closest_price_lower = tick_to_price(closest_position.tick_lower, token0_decimals, token1_decimals)
                closest_price_upper = tick_to_price(closest_position.tick_upper, token0_decimals, token1_decimals)
                min_distance_pct = 50.0  # По умолчанию, если цена вне диапазона
            
            active_position = closest_position
            price_lower = closest_price_lower
            price_upper = closest_price_upper
            distance_to_boundary_pct = min_distance_pct
            
            # Проверяем, находится ли цена в диапазоне выбранной позиции
            current_tick = price_to_tick(current_price, token0_decimals, token1_decimals)
            
            logger.info(f"[LP] Проверка диапазона: позиция #{active_position.token_id}, "
                      f"цена={current_price:.6f}, tick={current_tick}, "
                      f"диапазон=[{price_lower:.6f}, {price_upper:.6f}], "
                      f"ticks=[{active_position.tick_lower}, {active_position.tick_upper}], "
                      f"liquidity={active_position.liquidity}, "
                      f"расстояние до границы={distance_to_boundary_pct:.1f}%")
            
            if current_tick < active_position.tick_lower:
                # Цена ниже диапазона - вся ликвидность в ASTER
                return False, f"BELOW_RANGE", price_lower, price_upper, 0.0
            elif current_tick > active_position.tick_upper:
                # Цена выше диапазона - вся ликвидность в USDT
                return False, f"ABOVE_RANGE", price_lower, price_upper, 0.0
            else:
                # Цена в диапазоне
                return True, "IN_RANGE", price_lower, price_upper, distance_to_boundary_pct
                
        except Exception as e:
            logger.error(f"[LP] Error checking price range: {e}", exc_info=True)
            return True, "ERROR", None, None, None
    
    def calculate_funding_cost(self, position_size: float, funding_rate: float, hours: float = 8.0) -> float:
        """
        Расчет стоимости funding rate за период
        
        Args:
            position_size: Размер позиции в токенах
            funding_rate: Funding rate (например, 0.00001250)
            hours: Количество часов (по умолчанию 8 для 8-часового funding)
        
        Returns:
            Стоимость funding в USDC
        """
        try:
            # В этой версии функция не используется для принятия решений (только для логов).
            # Возвращаем 0, чтобы не сравнивать разные единицы (нужна цена, чтобы получить USDC).
            return 0.0
        except Exception as e:
            logger.error(f"[Risk] Error calculating funding cost: {e}")
            return 0.0
    
    def get_safe_position_size(self, delta: float, current_price: float) -> float:
        """Безопасный расчет размера позиции с проверкой баланса и учетом плеча и существующих позиций"""
        try:
            # КРИТИЧЕСКОЕ: Сначала получаем реальные позиции с биржи
            real_positions = self.hyper_api.get_positions("ASTER")
            real_short = 0.0
            real_entry_price = 0.0
            
            # КРИТИЧЕСКОЕ: Суммируем ВСЕ шорт позиции, а не только первую!
            # Позиция может быть открыта несколькими ордерами
            for pos in real_positions:
                pos_size = pos.get("size", 0)
                if pos_size < 0:  # Шорт позиция (отрицательный размер)
                    real_short += abs(pos_size)  # Суммируем все шорт позиции
                    # Берем entry_price из первой найденной позиции
                    if real_entry_price == 0.0:
                        real_entry_price = pos.get("entry_price", 0.0)
            
            # Синхронизируем state с реальной позицией
            if abs(abs(self.state.short_position) - real_short) > 0.1:
                logger.warning(f"[SafeSize] Рассинхронизация позиции! State: {abs(self.state.short_position):.6f}, Real: {real_short:.6f}")
                self.state.short_position = -real_short if real_short > 0 else 0.0
                if real_entry_price > 0:
                    self.state.entry_price = real_entry_price
            
            # КРИТИЧЕСКОЕ: Используем динамический leverage из adaptive_capital_manager
            # Получаем текущий капитал и параметры
            available_capital = self.hyper_api.get_balance()
            current_capital = self.state.total_equity if hasattr(self.state, 'total_equity') and self.state.total_equity > 0 else available_capital
            
            try:
                params = self.adaptive_capital_manager.get_current_params(
                    capital=current_capital,
                    volatility=0.05,  # Fallback
                    funding_rate=0.0,  # Fallback
                    atr_pct=0.05  # Fallback
                )
                leverage = params.max_leverage  # Динамический leverage (1.5x-5.0x)
            except Exception as e:
                logger.warning(f"[SafeSize] Ошибка получения динамического leverage: {e}, используем fallback 1.5x")
                leverage = 1.5  # Безопасный fallback для Tier 1
            
            max_capital_usage = CONFIG.get("max_capital_usage", 0.8)
            
            # КРИТИЧЕСКОЕ: Учитываем уже использованную маржу существующими позициями
            # Маржа, используемая текущей позицией = размер_позиции * цена_входа / плечо
            margin_used_by_existing = 0.0
            if real_short > 0 and real_entry_price > 0:
                margin_used_by_existing = real_short * real_entry_price / leverage
            
            # Доступная маржа = баланс - использованная маржа
            available_margin = available_capital - margin_used_by_existing
            
            # С учетом плеча: доступная_маржа * плечо * использование капитала
            max_size_usd = available_margin * leverage * max_capital_usage
            
            max_size_aster = max_size_usd / current_price if current_price > 0 else 0
            
            # Текущая экспозиция = реальная позиция на бирже
            current_exposure = real_short
            
            min_order_size = self.hyper_api.get_min_order_size(self.hyperliquid_coin)
            
            # Максимальный размер новой позиции = максимальный размер - текущая позиция
            max_new_position_size = max_size_aster - current_exposure
            if max_new_position_size <= 0:
                # Нет доступной маржи для увеличения позиции
                return 0.0
            
            # КРИТИЧЕСКОЕ: Для хеджирования НЕ ограничиваем размер сделки - используем всю дельту
            # Ограничиваем только балансом и маржой (для защиты от переторговли)
            safe_size = min(
                abs(delta),  # Берем всю дельту для хеджирования
                max_new_position_size  # Учитываем уже использованную маржу (ограничение по балансу)
                # УБРАНО: max_trade_size_aster - для хеджирования используем всю дельту без ограничений
            )
            
            # Минимальный размер ордера НЕ форсируем, если safe_size уже 0 из-за лимитов
            if safe_size > 0:
                safe_size = max(safe_size, min_order_size)
            
            # Логируем только на уровне DEBUG, чтобы не засорять логи
            logger.debug(f"[SafeSize] Available: {max_size_aster:.2f} ASTER | "
                        f"Balance: {available_capital:.2f} USDC | "
                        f"Margin used: {margin_used_by_existing:.2f} USDC | "
                        f"Available margin: {available_margin:.2f} USDC | "
                        f"Dynamic Leverage: {leverage:.2f}x | "
                        f"Current position: {current_exposure:.2f} | "
                        f"Safe size: {safe_size:.2f} ASTER")
            
            return safe_size
            
        except Exception as e:
            logger.error(f"[SafeSize] Error calculating safe size: {e}")
            return 0.0

    async def cancel_all_open_orders(self, coin: Optional[str] = None) -> int:
        """
        КРИТИЧЕСКОЕ: Принудительная отмена всех открытых ордеров
        
        Args:
            coin: Символ монеты (если None, используется из конфигурации)
        
        Returns:
            int: Количество отмененных ордеров
        """
        if coin is None:
            coin = self.hyperliquid_coin
        try:
            open_orders = self.hyper_api.get_open_orders(coin)
            logger.info(f"[CancelOrders] 🔍 Проверка открытых ордеров для {coin}: найдено {len(open_orders)} ордеров")
            if not open_orders:
                logger.debug(f"[CancelOrders] ✅ Нет открытых ордеров для {coin}")
                return 0
            
            logger.warning(f"[CancelOrders] ⚠️ Найдено {len(open_orders)} открытых ордеров для {coin}. Отменяем все...")
            cancelled_count = 0
            
            for order in open_orders:
                order_id = order.get("oid")
                order_coin = order.get("coin", coin)
                order_size = float(order.get("sz", 0) or 0)
                order_side = order.get("side", "?")
                
                if order_id:
                    try:
                        success = self.hyper_api.cancel_order(order_coin, str(order_id))
                        if success:
                            cancelled_count += 1
                            logger.info(f"[CancelOrders] ✅ Отменен ордер {order_id} ({order_coin}, {order_side}, размер: {order_size:.4f})")
                        else:
                            logger.warning(f"[CancelOrders] ⚠️ Не удалось отменить ордер {order_id}")
                    except Exception as e:
                        logger.error(f"[CancelOrders] ❌ Ошибка отмены ордера {order_id}: {e}")
            
            if cancelled_count > 0:
                logger.info(f"[CancelOrders] ✅ Отменено {cancelled_count} из {len(open_orders)} открытых ордеров")
                await self._sleep_with_watchdog(1)  # Даем время на обработку отмены
            
            return cancelled_count
            
        except Exception as e:
            logger.error(f"[CancelOrders] ❌ Ошибка при отмене открытых ордеров: {e}", exc_info=True)
            return 0
    
    async def initialize_hedging(self):
        """
        Инициализация хеджирования - только синхронизация позиции.
        Хедж НЕ открывается при инициализации - это происходит в главном цикле через check_rebalance_v2()
        (новая логика ребалансировки через DecisionEngine).
        """
        try:
            logger.info("Initializing LP hedging (синхронизация позиции)...")
            
            # КРИТИЧЕСКОЕ: Отменяем все открытые ордера при инициализации
            await self.cancel_all_open_orders("ASTER")
            
            current_price = self.v3feed.fetch_once()
            if current_price is None:
                logger.error("Cannot get price for hedging initialization")
                return
            
            # Синхронизируем позицию с биржей
            await self.sync_position_with_exchange()
            logger.info("✅ LP hedging initialization completed (позиция синхронизирована)")
            
        except Exception as e:
            logger.error(f"Hedging initialization error: {e}")

    async def start_real_trading(self):
        """Запуск торговли с автоматическими переподключениями при ошибках"""
        logger.info("STARTING REAL LP HEDGING BOT")
        self.is_running = True
        
        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обновляем heartbeat в начале инициализации
        if hasattr(self, 'watchdog'):
            self.watchdog.reset()
            self.heartbeat.mark_activity()
        
        max_init_retries = 5  # Максимум попыток инициализации
        init_retry_delay = 10  # Задержка между попытками инициализации
        
        for init_attempt in range(max_init_retries):
            try:
                self.start_time = time.time()
                
                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обновляем heartbeat перед каждой попыткой инициализации
                if hasattr(self, 'watchdog'):
                    self.watchdog.reset()
                    self.heartbeat.mark_activity()
                
                # Инициализация с retry логикой
                try:
                    await self.initialize_lp_position()
                    # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обновляем heartbeat после инициализации LP
                    if hasattr(self, 'watchdog'):
                        self.watchdog.reset()
                        self.heartbeat.mark_activity()
                except (ConnectionError, TimeoutError, OSError) as e:
                    logger.warning(f"[Init] Сетевая ошибка при инициализации LP: {e}. Попытка {init_attempt + 1}/{max_init_retries}")
                    if init_attempt < max_init_retries - 1:
                        await asyncio.sleep(init_retry_delay)
                        continue
                    else:
                        raise
                
                try:
                    await self.initialize_hedging()
                    # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обновляем heartbeat после инициализации хеджирования
                    if hasattr(self, 'watchdog'):
                        self.watchdog.reset()
                        self.heartbeat.mark_activity()
                except (ConnectionError, TimeoutError, OSError) as e:
                    logger.warning(f"[Init] Сетевая ошибка при инициализации хеджирования: {e}. Попытка {init_attempt + 1}/{max_init_retries}")
                    if init_attempt < max_init_retries - 1:
                        await asyncio.sleep(init_retry_delay)
                        continue
                    else:
                        raise
                
                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Рассчитываем реальный начальный капитал на основе реальных активов
                # Это должно быть сделано ПОСЛЕ инициализации LP и хеджирования
                try:
                    await self._calculate_initial_equity()
                except Exception as e:
                    logger.warning(f"[Init] Ошибка расчета начального капитала: {e}. Продолжаем с конфигом.")
                
                # Запуск главного цикла (с автоматическими переподключениями внутри)
                await self.run_real_hedging()
                break  # Успешный запуск - выходим из цикла retry
                
            except (ConnectionError, TimeoutError, OSError) as e:
                logger.error(f"[Init] Критическая сетевая ошибка при запуске: {e}. Попытка {init_attempt + 1}/{max_init_retries}")
                if init_attempt < max_init_retries - 1:
                    await asyncio.sleep(init_retry_delay * (init_attempt + 1))
                    continue
                else:
                    logger.error(f"[Init] Превышено количество попыток инициализации. Завершение работы.")
                    await self.send_alert(f"Не удалось инициализировать бота после {max_init_retries} попыток: {str(e)}")
                    raise
            except Exception as e:
                logger.error(f"[Init] Критическая ошибка при запуске: {e}", exc_info=True)
                await self.send_alert(f"Критическая ошибка при запуске: {str(e)}")
                raise
    
    async def _calculate_initial_equity(self):
        """Расчет реального начального капитала на основе текущих активов"""
        try:
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обновляем heartbeat перед длительной операцией
            if hasattr(self, 'watchdog'):
                self.watchdog.reset()
                self.heartbeat.mark_activity()
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Используем полный расчет экспозиции
            current_price = self.v3feed.fetch_once() or (self.hyper_ws.midPx if self.hyper_ws.midPx else 0.9)
            hyper_price = self.hyper_ws.midPx if self.hyper_ws.midPx else current_price
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обертываем синхронный вызов в asyncio.to_thread
            equity_data = await asyncio.to_thread(self.calculate_total_equity, current_price, hyper_price)
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обновляем heartbeat после длительной операции
            if hasattr(self, 'watchdog'):
                self.watchdog.reset()
                self.heartbeat.mark_activity()
            real_equity = equity_data["total_equity"]
            
            # КРИТИЧЕСКАЯ ПРОВЕРКА: Проверяем на разумные значения
            if real_equity > 1_000_000 or real_equity < -1_000_000:
                logger.error(f"[Performance] ❌ КРИТИЧЕСКАЯ ОШИБКА: Подозрительный real_equity={real_equity:.2f}! "
                           f"LP: {equity_data['lp_value']:.2f}, LP Rewards: {equity_data.get('lp_rewards', 0):.2f}, "
                           f"BSC: {equity_data['bsc_total_usd']:.2f}, Hyper: {equity_data.get('hyper_account_value', 0):.2f}")
                # Используем fallback
                real_equity = CONFIG.get("initial_capital_usd", 100.0)
            
            # Устанавливаем как начальный капитал (если еще не установлен)
            if self.initial_equity is None or self.initial_equity <= 0:
                self.initial_equity = real_equity
                self.state.total_equity = real_equity
                logger.info(f"[Performance] Реальный начальный капитал установлен: {real_equity:.2f} USDC "
                          f"(LP: {equity_data['lp_value']:.2f}, LP Rewards: {equity_data.get('lp_rewards', 0):.6f}, "
                          f"BSC: {equity_data['bsc_total_usd']:.2f}, "
                          f"Hyper: {equity_data.get('hyper_account_value', equity_data.get('hyper_balance', 0)):.2f}, "
                          f"Short: -{equity_data['short_value']:.2f}, Funding: {equity_data['funding_total']:.4f})")
            else:
                # Если уже был установлен, обновляем текущий equity
                self.state.total_equity = real_equity
                logger.debug(f"[Performance] Equity обновлен: {real_equity:.2f} USDC")
                
        except Exception as e:
            logger.error(f"[Performance] Ошибка расчета начального капитала: {e}")
            # Fallback на конфиг, если не удалось рассчитать
            if self.initial_equity is None or self.initial_equity <= 0:
                self.initial_equity = CONFIG.get("initial_capital_usd", 100.0)
                self.state.total_equity = self.initial_equity
                logger.warning(f"[Performance] Использован начальный капитал из конфига: {self.initial_equity:.2f} USDC")

    async def monitor_gamma_risk(self):
        """Периодическая проверка gamma риска для LP позиций"""
        try:
            # Получить текущую LP позицию
            positions = self.lp_manager.get_positions(force_refresh=False)
            if not positions or len(positions) == 0:
                return
            
            position = positions[0]
            tick_lower = position.get('tick_lower', 0)
            tick_upper = position.get('tick_upper', 0)
            liquidity = position.get('liquidity', 0)
            
            if tick_upper <= tick_lower or liquidity == 0:
                return
            
            # Получить текущую цену и тик
            current_price = self.v3feed.fetch_once()
            if not current_price:
                return
            
            current_tick = self.delta_calculator.price_to_tick(current_price)
            
            # Получить историю цен за 24h
            price_history_24h = []
            try:
                if hasattr(self.v3feed, 'price_history') and len(self.v3feed.price_history) >= 2:
                    price_history_24h = self.v3feed.price_history[-50:]  # Последние 50 точек
            except Exception as e:
                logger.debug(f"[GammaMonitor] Ошибка получения истории цен: {e}")
            
            # Рассчитать метрики gamma
            metrics = self.risk_manager.gamma_risk_manager.calculate_gamma_metrics(
                tick_lower=tick_lower,
                tick_upper=tick_upper,
                current_tick=current_tick,
                liquidity=liquidity,
                price_history_24h=price_history_24h,
                token0_decimals=CONFIG.get("token0_decimals", 18),
                token1_decimals=CONFIG.get("token1_decimals", 18)
            )
            
            # Проверить лимиты
            is_ok, violations = self.risk_manager.gamma_risk_manager.check_gamma_risk_limits(metrics)
            
            if not is_ok:
                logger.warning(
                    f"[GammaMonitor] ⚠️ Gamma risk violations: {', '.join(violations)} | "
                    f"gamma={metrics.gamma_normalized:.2f}, IL@10%={metrics.estimated_il_at_10pct_move:.1%}, "
                    f"in_range={metrics.time_in_range_pct_24h:.1%}, range={metrics.range_width_pct:.1%}"
                )
                
                # Действия при нарушении
                if metrics.gamma_normalized > self.risk_manager.config.max_gamma_exposure:
                    logger.critical(
                        f"[GammaMonitor] 🔴 КРИТИЧНО: Gamma exposure {metrics.gamma_normalized:.2f} > "
                        f"limit {self.risk_manager.config.max_gamma_exposure}. Рекомендуется расширить LP диапазон!"
                    )
                
                if min(metrics.distance_to_lower_edge_pct, metrics.distance_to_upper_edge_pct) < 0.03:
                    logger.warning(
                        f"[GammaMonitor] ⚠️ Близко к краю диапазона: {min(metrics.distance_to_lower_edge_pct, metrics.distance_to_upper_edge_pct):.1%}. "
                        f"Рекомендуется ребалансировка LP диапазона."
                    )
            else:
                logger.debug(
                    f"[GammaMonitor] ✅ Gamma metrics OK: gamma={metrics.gamma_normalized:.2f}, "
                    f"IL@10%={metrics.estimated_il_at_10pct_move:.1%}, in_range={metrics.time_in_range_pct_24h:.1%}"
                )
            
        except Exception as e:
            logger.error(f"[GammaMonitor] Ошибка мониторинга gamma риска: {e}", exc_info=True)

    async def check_and_rebalance_lp_position(
        self, 
        pool_price: float, 
        distance_to_boundary_pct: float, 
        is_in_range: bool
    ):
        """
        Проверка и ребалансировка LP позиции, если цена слишком близко к границам диапазона
        
        Args:
            pool_price: Текущая цена в пуле
            distance_to_boundary_pct: Расстояние до ближайшей границы в % от ширины диапазона
            is_in_range: Находится ли цена в диапазоне
        """
        try:
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Если LP вышла за диапазон (is_in_range=False), ребалансировка ВСЕГДА нужна
            # Это критично, так как выход за диапазон означает полную потерю ликвидности в одном из токенов
            # НЕ проверяем интервал времени - ребалансировка выполняется НЕМЕДЛЕННО
            if not is_in_range:
                logger.critical(f"[LP Rebalance] 🚨 КРИТИЧНО: LP вышла за диапазон! Ребалансировка обязательна НЕМЕДЛЕННО!")
                # Продолжаем выполнение ребалансировки БЕЗ проверки интервала
            else:
                # Проверяем интервал времени между ребалансировками (только для IN_RANGE)
                current_time = time.time()
                rebalance_interval = CONFIG.get("lp_rebalance_check_interval_sec", 300)  # 5 минут по умолчанию
                time_since_last = current_time - self.last_lp_rebalance_time
                
                if time_since_last < rebalance_interval:
                    time_remaining = rebalance_interval - time_since_last
                    logger.info(f"[LP Rebalance] Проверка пропущена: прошло {time_since_last:.0f}s, "
                               f"осталось {time_remaining:.0f}s до следующей попытки (интервал: {rebalance_interval}s)")
                    return  # Слишком рано для проверки
                
                # Проверяем близость к границе (если < 5% от ширины диапазона - нужна ребалансировка)
                # 💡 ЛОГИКА: Чем ближе к границе, тем больше fees APR, поэтому ребалансируем только когда очень близко (< 5%)
                min_distance_threshold = CONFIG.get("lp_rebalance_min_distance_pct", 5.0)  # 5% по умолчанию
                
                if distance_to_boundary_pct is None:
                    logger.warning("[LP Rebalance] Проверка пропущена: distance_to_boundary_pct = None")
                    return
                
                # Используем строгое сравнение > вместо >=, чтобы при ровно 5.0% тоже делался ребаланс
                if distance_to_boundary_pct > min_distance_threshold:
                    logger.info(f"[LP Rebalance] Проверка: расстояние {distance_to_boundary_pct:.1f}% > порог {min_distance_threshold}% - ребалансировка не нужна")
                    return  # Цена в комфортной зоне, ребалансировка не нужна
                
                # Цена слишком близко к границе - нужна ребалансировка
                logger.warning(f"[LP Rebalance] ⚠️ Цена близко к границе диапазона: {distance_to_boundary_pct:.1f}% "
                             f"(порог: {min_distance_threshold}%). Запуск ребалансировки...")
            
            # Находим активную позицию
            lp_positions = self.lp_manager.find_existing_positions(force_refresh=True)
            if not lp_positions:
                logger.warning("[LP Rebalance] Нет активных LP позиций для ребалансировки")
                return
            
            # КРИТИЧЕСКОЕ: Находим позицию, которая ближе всего к границе (для ребалансировки)
            # Это может быть не позиция с максимальной ликвидностью!
            MIN_LIQUIDITY_THRESHOLD = 10000
            active_positions = [p for p in lp_positions if p.liquidity > MIN_LIQUIDITY_THRESHOLD]
            
            if not active_positions:
                logger.warning("[LP Rebalance] Нет активных позиций с ликвидностью")
                return
            
            # Находим позицию, которая ближе всего к границе диапазона
            from lp_manager import tick_to_price, price_to_tick
            token0_decimals = self.lp_manager.token0_decimals
            token1_decimals = self.lp_manager.token1_decimals
            current_tick = price_to_tick(pool_price, token0_decimals, token1_decimals)
            
            closest_position = None
            min_distance_pct = None
            
            for pos in active_positions:
                price_lower = tick_to_price(pos.tick_lower, token0_decimals, token1_decimals)
                price_upper = tick_to_price(pos.tick_upper, token0_decimals, token1_decimals)
                range_width = price_upper - price_lower
                
                if range_width > 0:
                    distance_to_lower = pool_price - price_lower
                    distance_to_upper = price_upper - pool_price
                    min_distance = min(distance_to_lower, distance_to_upper)
                    distance_pct = (min_distance / range_width) * 100.0 if range_width > 0 and math.isfinite(range_width) else 0.0
                    if not math.isfinite(distance_pct):
                        distance_pct = 0.0
                    
                    # Выбираем позицию, которая ближе всего к границе
                    if min_distance_pct is None or distance_pct < min_distance_pct:
                        min_distance_pct = distance_pct
                        closest_position = pos
            
            # Если не нашли (все вне диапазона), используем позицию с максимальной ликвидностью
            if closest_position is None:
                closest_position = max(active_positions, key=lambda p: p.liquidity)
            
            active_position = closest_position
            token_id = active_position.token_id
            
            logger.info(f"[LP Rebalance] Выбрана позиция #{token_id} для ребалансировки "
                       f"(liquidity={active_position.liquidity}, расстояние до границы={min_distance_pct:.1f}%)")
            
            # Получаем текущие балансы из позиции (перед закрытием)
            position_stats = self.lp_manager.get_stats()
            current_price = pool_price
            
            # КРИТИЧЕСКОЕ: Сначала собираем fees перед закрытием позиции
            # Это гарантирует, что все накопленные fees будут собраны
            logger.info(f"[LP Rebalance] Сбор fees перед закрытием позиции #{token_id}...")
            fees_before = self.lp_manager.get_uncollected_fees(force_refresh=True)
            if fees_before.get("total_usd", 0) > 5.0:  # Если есть fees > $5.0
                collect_result = self.lp_manager.collect_fees(token_id)
                if collect_result.get("status") == "success":
                    logger.info(f"[LP Rebalance] ✅ Fees собраны: {fees_before.get('aster_fees', 0):.6f} ASTER + {fees_before.get('usdt_fees', 0):.6f} USDT")
                    # НОВОЕ: Атрибуция после сбора fees
                    await self.compute_and_log_attribution(action_id="collect_fees", reason="LP fees collected", force=True)
                else:
                    logger.warning(f"[LP Rebalance] ⚠️ Не удалось собрать fees перед закрытием: {collect_result.get('message')}")
            
            # ФИНАНСОВЫЙ УЧЁТ: Удаляем baseline при закрытии позиции
            position_id = str(token_id)
            if position_id in self.il_calculator_fixed.baselines:
                del self.il_calculator_fixed.baselines[position_id]
                logger.info(f"[FinancialLedger] Baseline удалён для закрытой позиции #{token_id}")
            
            # Закрываем старую позицию (выводим всю ликвидность)
            logger.info(f"[LP Rebalance] Закрытие старой позиции #{token_id}...")
            close_result = self.lp_manager.close_position(token_id)
            
            if close_result.get("status") != "success":
                error_msg = close_result.get("message", "Unknown error")
                logger.error(f"[LP Rebalance] Ошибка закрытия позиции: {error_msg}")
                
                # КРИТИЧЕСКОЕ: Проверяем, действительно ли позиция закрыта
                # Иногда транзакция decreaseLiquidity успешна, но collect падает
                # В этом случае позиция уже закрыта (liquidity=0), нужно проверить
                await self._sleep_with_watchdog(5)  # Даем время на подтверждение транзакции
                positions_after = self.lp_manager.find_existing_positions(force_refresh=True)
                position_still_active = any(p.token_id == token_id and p.liquidity > 0 for p in positions_after)
                
                if not position_still_active:
                    # Позиция закрыта, несмотря на ошибку (вероятно, collect упал)
                    logger.warning(f"[LP Rebalance] ⚠️ Позиция #{token_id} закрыта (liquidity=0), несмотря на ошибку. "
                                 f"Продолжаем создание новой позиции...")
                    # Продолжаем создание новой позиции - НЕ делаем return!
                else:
                    # Позиция все еще активна - реальная ошибка
                    logger.error(f"[LP Rebalance] ❌ Позиция #{token_id} все еще активна (liquidity > 0). "
                               f"Реальная ошибка закрытия. Прерываем ребалансировку.")
                    if "execution reverted" in str(error_msg).lower() or "0x" in str(error_msg):
                        logger.warning(f"[LP Rebalance] Попытка закрытия с увеличенным gas limit...")
                    return  # Только здесь делаем return, если позиция действительно не закрыта
            
            logger.info(f"[LP Rebalance] ✅ Позиция #{token_id} закрыта успешно")
            
            # Небольшая пауза для подтверждения транзакции
            await self._sleep_with_watchdog(5)  # Увеличено с 3 до 5 секунд
            
            # КРИТИЧЕСКОЕ: Проверяем, что позиция действительно закрыта (liquidity = 0 или очень маленькая)
            positions_after_close = self.lp_manager.find_existing_positions(force_refresh=True)
            position_still_exists = any(p.token_id == token_id for p in positions_after_close)
            
            if position_still_exists:
                # Позиция все еще существует - проверяем ликвидность
                remaining_position = next((p for p in positions_after_close if p.token_id == token_id), None)
                MIN_LIQUIDITY_THRESHOLD = 10000  # Минимальный порог ликвидности (очень маленький остаток)
                if remaining_position and remaining_position.liquidity > MIN_LIQUIDITY_THRESHOLD:
                    logger.error(f"[LP Rebalance] ❌ Позиция #{token_id} все еще активна с liquidity={remaining_position.liquidity} "
                               f"(порог: {MIN_LIQUIDITY_THRESHOLD}). Не создаем новую позицию, чтобы избежать дублирования.")
                    return  # Прерываем ребалансировку
                else:
                    logger.warning(f"[LP Rebalance] ⚠️ Позиция #{token_id} имеет остаточную ликвидность "
                                 f"{remaining_position.liquidity if remaining_position else 0} "
                                 f"(порог: {MIN_LIQUIDITY_THRESHOLD}), но она слишком мала. Продолжаем создание новой позиции...")
            
            # КРИТИЧЕСКОЕ: Пытаемся собрать fees из закрытой позиции (даже если collect упал ранее)
            # В Uniswap V3 можно собрать fees даже из закрытой позиции (liquidity=0)
            try:
                # Получаем все позиции и проверяем fees
                all_positions = self.lp_manager.position_manager_contract.functions.balanceOf(self.lp_manager.account_address).call()
                if all_positions > 0:
                    logger.info(f"[LP Rebalance] Проверяем fees в {all_positions} позициях...")
                    fees_collected_count = 0
                    for i in range(all_positions):
                        try:
                            pos_token_id = self.lp_manager.position_manager_contract.functions.tokenOfOwnerByIndex(
                                self.lp_manager.account_address, i
                            ).call()
                            
                            # Проверяем unclaimed fees для этой позиции
                            position_data = self.lp_manager.position_manager_contract.functions.positions(pos_token_id).call()
                            # positions(): [10]tokensOwed0, [11]tokensOwed1
                            tokens_owed0 = position_data[10]
                            tokens_owed1 = position_data[11]
                            
                            # Конвертируем в decimal
                            aster_owed = float(tokens_owed0) / (10 ** self.lp_manager.token0_decimals) if self.lp_manager.is_aster_token0 else float(tokens_owed1) / (10 ** self.lp_manager.token1_decimals)
                            usdt_owed = float(tokens_owed1) / (10 ** self.lp_manager.token1_decimals) if self.lp_manager.is_aster_token0 else float(tokens_owed0) / (10 ** self.lp_manager.token0_decimals)
                            
                            current_price = pool_price or 0.7
                            total_fees_usd = aster_owed * current_price + usdt_owed
                            
                            # Используем настраиваемый порог вместо жестко закодированного 5.0
                            min_fees_on_rebalance = CONFIG.get("min_fees_on_rebalance_usd", 1.0)
                            if total_fees_usd > min_fees_on_rebalance:
                                logger.info(f"[LP Rebalance] Найдены unclaimed fees в позиции #{pos_token_id}: "
                                          f"{aster_owed:.4f} ASTER + {usdt_owed:.4f} USDT (${total_fees_usd:.2f})")
                                collect_result = self.lp_manager.collect_fees(pos_token_id)
                                if collect_result.get("status") == "success":
                                    logger.info(f"[LP Rebalance] ✅ Fees собраны из позиции #{pos_token_id}: ${total_fees_usd:.2f}")
                                    fees_collected_count += 1
                                    # ФИНАНСОВЫЙ УЧЁТ: Записываем fees в Ledger
                                    from financial_ledger import TransactionType
                                    self.financial_ledger.record_transaction(
                                        TransactionType.FEES_EARNED,
                                        total_fees_usd,
                                        f"LP fees collected from position #{pos_token_id}",
                                        metadata={"aster_fees": aster_owed, "usdt_fees": usdt_owed}
                                    )
                                    
                                    # Записываем в daily tracker
                                    if hasattr(self, 'daily_tracker'):
                                        self.daily_tracker.record_lp_fees_collected(
                                            fees_usd=total_fees_usd,
                                            aster_fees=aster_owed,
                                            usdt_fees=usdt_owed
                                        )
                                    await self._sleep_with_watchdog(2)  # Пауза между collect операциями
                                else:
                                    logger.warning(f"[LP Rebalance] ⚠️ Не удалось собрать fees из позиции #{pos_token_id}: {collect_result.get('message')}")
                        except Exception as e:
                            logger.debug(f"[LP Rebalance] Ошибка при проверке позиции {i}: {e}")
                            continue
                    logger.info(f"[LP Rebalance] Собрано fees из {fees_collected_count} позиций")
            except Exception as e:
                logger.warning(f"[LP Rebalance] Ошибка при сборе fees из закрытых позиций: {e}")
            
            # Получаем балансы после закрытия позиции и сбора fees
            logger.info(f"[LP Rebalance] Получение балансов после закрытия позиции...")
            await self._sleep_with_watchdog(2)  # Даем время на подтверждение collect транзакций
            balances = self.lp_manager.get_balances(force_refresh=True)
            if self.lp_manager.is_aster_token0:
                aster_amount = balances.token0
                usdt_amount = balances.token1
            else:
                aster_amount = balances.token1
                usdt_amount = balances.token0
            
            logger.info(f"[LP Rebalance] Балансы после закрытия: ASTER={aster_amount:.6f}, USDT={usdt_amount:.6f}")
            
            if aster_amount <= 0 and usdt_amount <= 0:
                logger.error("[LP Rebalance] ❌ Нет баланса для создания новой позиции")
                await self.send_alert("❌ Нет баланса для создания новой LP позиции после ребалансировки")
                return
            
            # КРИТИЧЕСКОЕ: Финальная проверка - убеждаемся, что нет других активных позиций
            # перед созданием новой (защита от дублирования)
            logger.info(f"[LP Rebalance] Финальная проверка активных позиций перед созданием новой...")
            final_check_positions = self.lp_manager.find_existing_positions(force_refresh=True)
            active_positions_before_create = [p for p in final_check_positions if p.liquidity > 10000]  # Минимальный порог
            
            if len(active_positions_before_create) > 0:
                # Есть другие активные позиции - не создаем новую
                other_positions_str = ", ".join([f"#{p.token_id} (liquidity={p.liquidity})" for p in active_positions_before_create])
                logger.error(f"[LP Rebalance] ❌ Обнаружены другие активные позиции перед созданием новой: {other_positions_str}. "
                           f"Не создаем новую позицию, чтобы избежать дублирования.")
                return  # Прерываем ребалансировку
            
            logger.info(f"[LP Rebalance] ✅ Нет активных позиций, можно создавать новую")
            
            # АДАПТИВНЫЙ ДИАПАЗОН: Используем lp_range_pct из adaptive_capital_manager
            # Это единый источник диапазона, который учитывает капитал и Tier
            current_capital = self.state.total_equity if hasattr(self.state, 'total_equity') and self.state.total_equity > 0 else 1000.0
            
            # Получаем параметры из adaptive_capital_manager
            try:
                # Получаем волатильность и ATR для расчета параметров
                volatility = 0.05  # Fallback
                atr_pct = 0.05  # Fallback
                
                # Пытаемся получить реальные значения волатильности
                if hasattr(self.v3feed, 'price_history') and len(self.v3feed.price_history) >= 14:
                    try:
                        atr_pct = self.delta_calculator.calculate_atr(
                            self.v3feed.price_history[-20:],
                            period=14,
                            days=7
                        )
                        volatility = self.delta_calculator.calculate_realized_volatility(
                            [(time.time() - (len(self.v3feed.price_history) - i) * 60, p) 
                             for i, p in enumerate(self.v3feed.price_history[-20:])],
                            days=7
                        )
                    except Exception as e:
                        logger.debug(f"[LP Rebalance] Ошибка при проверке позиции: {e}")
                
                # Получаем funding rate
                funding_rate = 0.0
                if hasattr(self.hyper_ws, 'funding8h') and self.hyper_ws.funding8h is not None:
                    funding_rate = self.hyper_ws.funding8h
                
                # Получаем параметры из adaptive_capital_manager
                params = self.adaptive_capital_manager.get_current_params(
                    capital=current_capital,
                    volatility=volatility,
                    funding_rate=funding_rate,
                    atr_pct=atr_pct
                )
                
                lp_range_percent = params.lp_range_pct
                range_reason = f"adaptive_capital_Tier{params.tier}"
                
                logger.info(f"[AdaptiveRange] ✅ Используем lp_range_pct из adaptive_capital_manager: "
                          f"{lp_range_percent:.1%} (Tier {params.tier}, капитал=${current_capital:.0f})")
            except Exception as e:
                logger.warning(f"[AdaptiveRange] Ошибка получения lp_range_pct из adaptive_capital_manager: {e}. "
                             f"Используем fallback из CONFIG.")
                lp_range_percent = CONFIG.get("lp_tick_range", 0.02)  # Fallback: 2%
                range_reason = "fallback_config"
            
            logger.info(f"[LP Rebalance] 🚀 Создание новой LP позиции с адаптивным диапазоном ±{lp_range_percent*100:.1f}% "
                       f"вокруг цены {current_price:.6f}...")
            
            # Временно меняем lp_tick_range для создания новой позиции
            original_tick_range = CONFIG.get("lp_tick_range", 0.02)  # ОПТИМИЗАЦИЯ: узкий диапазон по умолчанию (2%)
            CONFIG["lp_tick_range"] = lp_range_percent
            
            # КРИТИЧЕСКОЕ: Retry логика для создания позиции (до 3 попыток)
            max_create_attempts = 3
            create_result = None
            for attempt in range(max_create_attempts):
                # КРИТИЧЕСКОЕ: Проверяем наличие deployed профиля перед созданием позиции
                if self.profile_manager:
                    active_profile = self.profile_manager.get_active_profile()
                    from profile_manager import ProfileStatus
                    if not active_profile or active_profile.status != ProfileStatus.DEPLOYED:
                        logger.error("[LP Rebalance] ❌ КРИТИЧЕСКОЕ: Нет deployed профиля - торговля только по верифицированным кандидатам!")
                        logger.error("[LP Rebalance] ❌ НЕ создаем LP позицию без deployed профиля")
                        return
                    
                    # Проверяем, что пул из deployed профиля совпадает с текущим пулом
                    pool_info = self.metrics_config.pool
                    current_pool_address = pool_info.dex.pool_address
                    if active_profile.pool_address and active_profile.pool_address.lower() != current_pool_address.lower():
                        logger.error(f"[LP Rebalance] ❌ КРИТИЧЕСКОЕ: Пул из deployed профиля ({active_profile.pool_address[:8]}...) не совпадает с текущим пулом ({current_pool_address[:8]}...)")
                        logger.error("[LP Rebalance] ❌ НЕ создаем LP позицию - торговля только по верифицированным кандидатам!")
                        return
                
                logger.info(f"[LP Rebalance] Попытка создания позиции {attempt + 1}/{max_create_attempts}...")
                create_result = self.lp_manager.create_position()
                
                if create_result.get("status") == "success":
                    # НОВОЕ: Атрибуция после создания LP позиции
                    await self.compute_and_log_attribution(action_id="mint_lp", reason="LP position created", force=True)
                    break  # Успешно создано
                else:
                    error_msg = create_result.get("message", "Unknown error")
                    logger.warning(f"[LP Rebalance] Попытка {attempt + 1} не удалась: {error_msg}")
                    if attempt < max_create_attempts - 1:
                        await self._sleep_with_watchdog(5)  # Пауза перед следующей попыткой
                        # Обновляем балансы перед следующей попыткой
                        balances = self.lp_manager.get_balances(force_refresh=True)
                        if self.lp_manager.is_aster_token0:
                            aster_amount = balances.token0
                            usdt_amount = balances.token1
                        else:
                            aster_amount = balances.token1
                            usdt_amount = balances.token0
                        logger.info(f"[LP Rebalance] Балансы перед повторной попыткой: ASTER={aster_amount:.6f}, USDT={usdt_amount:.6f}")
            
            # Восстанавливаем оригинальный параметр
            CONFIG["lp_tick_range"] = original_tick_range
            
            if not create_result or create_result.get("status") != "success":
                error_msg = create_result.get("message", "Unknown error") if create_result else "No result"
                logger.error(f"[LP Rebalance] ❌ Ошибка создания новой позиции после {max_create_attempts} попыток: {error_msg}")
                await self.send_alert(f"❌ КРИТИЧНО: Не удалось создать новую LP позицию после {max_create_attempts} попыток: {error_msg}")
                # КРИТИЧЕСКОЕ: Не прерываем работу - бот должен попытаться создать позицию в следующем цикле
                # через логику "No active positions"
                logger.warning(f"[LP Rebalance] ⚠️ Бот продолжит работу и попытается создать позицию в следующем цикле")
                return
            
            new_token_id = create_result.get("token_id")
            logger.info(f"[LP Rebalance] ✅ Новая LP позиция #{new_token_id} создана успешно с адаптивным диапазоном ±{lp_range_percent*100:.1f}%")
            await self.send_alert(f"✅ LP позиция ребалансирована: #{new_token_id} (адаптивный диапазон ±{lp_range_percent*100:.1f}%, причина: {range_reason})")
            
            # Сохраняем текущий диапазон для следующего расчета (для hysteresis)
            CONFIG["current_lp_range"] = lp_range_percent
            
            # Обновляем время последней ребалансировки
            self.last_lp_rebalance_time = current_time
            
            # КРИТИЧЕСКОЕ: СИНХРОННАЯ ребалансировка хеджа с LP ребалансировкой
            # Закрываем старый хедж и открываем новый СРАЗУ после создания новой LP позиции
            logger.info("[LP Rebalance] 🔄 СИНХРОННАЯ ребалансировка хеджа с LP...")
            
            # Получаем текущий размер хедж-позиции
            current_short = abs(self.state.short_position)
            
            # КРИТИЧЕСКОЕ: Получаем РЕАЛЬНЫЕ данные новой LP позиции сразу после создания
            # для точного расчета хеджа
            await self._sleep_with_watchdog(2)  # Минимальная пауза для подтверждения транзакции создания LP
            new_lp_positions = self.lp_manager.find_existing_positions(force_refresh=True)
            new_lp_position = None
            if new_lp_positions:
                new_lp_position = next((p for p in new_lp_positions if p.token_id == new_token_id), None)
            
            if not new_lp_position:
                logger.warning(f"[LP Rebalance] Не удалось найти новую LP позицию #{new_token_id}. Используем fallback.")
                await self.initialize_hedging()
                logger.info("[LP Rebalance] ✅ Ребалансировка хеджа завершена (fallback)")
                return
            
            # Рассчитываем реальный целевой хедж на основе НОВОЙ LP позиции
            try:
                new_target_hedge = self._get_target_hedge_aster(current_price)
                logger.info(f"[LP Rebalance] Реальный новый хедж (на основе новой LP позиции): {new_target_hedge:.6f} ASTER "
                           f"(текущий хедж: {current_short:.6f} ASTER)")
            except Exception as e:
                logger.warning(f"[LP Rebalance] Ошибка расчета нового хеджа: {e}. Используем initialize_hedging.")
                await self.initialize_hedging()
                logger.info("[LP Rebalance] ✅ Ребалансировка хеджа завершена (fallback)")
                return
            
            # КРИТИЧЕСКОЕ: Закрываем старый хедж, если он не соответствует новому
            hedge_delta = new_target_hedge - current_short
            
            # КРИТИЧЕСКОЕ: Минимальный размер ордера на Hyperliquid = 10 USDC
            MIN_ORDER_USD = 10.0
            min_order_aster = MIN_ORDER_USD / current_price if current_price > 0 else 14.0
            
            if abs(hedge_delta) > 0.1:  # Если разница > 0.1 ASTER
                if current_short > 0.1:
                    # Проверяем минимальный размер для закрытия
                    close_value_usd = current_short * current_price
                    if close_value_usd >= MIN_ORDER_USD:
                        # Закрываем весь старый хедж
                        logger.info(f"[LP Rebalance] Закрытие старого хеджа: {current_short:.6f} ASTER (${close_value_usd:.2f}) "
                                   f"(новый хедж: {new_target_hedge:.6f} ASTER, delta: {hedge_delta:.6f} ASTER)")
                close_result = await self.realistic_execution.execute_order(
                    coin=self.hyperliquid_coin,
                    is_buy=True,  # Покупаем чтобы закрыть шорт
                    sz=current_short,
                    limit_px=current_price * 1.01,  # Fallback цена
                    max_size=current_short,
                            is_critical=False,  # ОПТИМИЗАЦИЯ: Пробуем maker ордера для экономии на комиссиях (33% экономия)
                    use_maker_price=True
                )
                
                if close_result.get("status") == "ok":
                    executed_close = close_result.get("executed_sz", 0)
                    self.state.short_position += executed_close  # Уменьшаем шорт
                    logger.info(f"[LP Rebalance] ✅ Старый хедж закрыт: {executed_close:.6f} ASTER")
                    # Обновляем current_short после закрытия
                    current_short = abs(self.state.short_position)
                    hedge_delta = new_target_hedge - current_short
                else:
                    logger.warning(f"[LP Rebalance] Не удалось закрыть старый хедж: {close_result.get('message')}")
                    # При ошибке закрытия продолжаем с расчетом нового хеджа
                    hedge_delta = new_target_hedge - current_short
                
                # Если хедж < $10, не закрываем, но продолжаем с расчетом нового хеджа
                if close_value_usd < MIN_ORDER_USD:
                    logger.info(f"[LP Rebalance] Старый хедж {current_short:.6f} ASTER (${close_value_usd:.2f}) < минимум ${MIN_ORDER_USD}. "
                               f"Оставляем открытым, будет закрыт при следующей ребалансировке.")
                    # КРИТИЧЕСКОЕ: Если старый хедж < 10 USDC, но дельта >= 10 USDC,
                    # открываем хедж на размер = hedge_delta (разница между целевым и текущим)
                    # Финальный хедж = current_short + hedge_delta = new_target_hedge ✅
                    hedge_delta = new_target_hedge - current_short
                    hedge_delta_value_usd = hedge_delta * current_price
                    if hedge_delta_value_usd >= MIN_ORDER_USD:
                        logger.warning(f"[LP Rebalance] ⚠️ Старый хедж < 10 USDC, но открываем новый на {hedge_delta:.6f} ASTER "
                                     f"(${hedge_delta_value_usd:.2f}) для достижения целевого {new_target_hedge:.6f} ASTER")
                        logger.info(f"[LP Rebalance] Финальный хедж будет: {current_short:.6f} (старый) + {hedge_delta:.6f} (новый) = {new_target_hedge:.6f} ASTER")
                        # Продолжаем обычную логику открытия ниже
                    else:
                        logger.info(f"[LP Rebalance] Дельта {hedge_delta:.6f} ASTER (${hedge_delta_value_usd:.2f}) < минимум ${MIN_ORDER_USD}. "
                                   f"Пропускаем открытие.")
                        hedge_delta = 0  # Устанавливаем в 0, чтобы не открывать
                
                # КРИТИЧЕСКОЕ: Открываем новый хедж СРАЗУ после закрытия старого
                if hedge_delta > 0.1:  # Если нужно открыть новый хедж
                    # Проверяем минимальный размер для открытия
                    hedge_delta_value_usd = hedge_delta * current_price
                    if hedge_delta_value_usd >= MIN_ORDER_USD:
                        logger.info(f"[LP Rebalance] Открытие нового хеджа: {hedge_delta:.6f} ASTER (${hedge_delta_value_usd:.2f}) "
                                   f"(целевой хедж: {new_target_hedge:.6f} ASTER)")
                        hedge_result = await self.realistic_execution.execute_order(
                            coin=self.hyperliquid_coin,
                            is_buy=False,  # Продаем (шорт)
                            sz=hedge_delta,
                            limit_px=current_price * 0.99,  # Fallback цена
                            max_size=new_target_hedge,
                            is_critical=False,  # ОПТИМИЗАЦИЯ: Пробуем maker ордера для экономии на комиссиях
                            use_maker_price=True
                        )
                        
                        if hedge_result.get("status") == "ok":
                            executed_hedge = hedge_result.get("executed_sz", 0)
                            self.state.short_position -= executed_hedge
                            logger.info(f"[LP Rebalance] ✅ Новый хедж открыт: {executed_hedge:.6f} ASTER "
                                       f"(целевой: {new_target_hedge:.6f} ASTER, отклонение: {abs(new_target_hedge - (abs(self.state.short_position))):.6f} ASTER)")
                            
                            # Проверяем синхронизацию
                            final_short = abs(self.state.short_position)
                            sync_error = abs(final_short - new_target_hedge)
                            if sync_error > 1.0:  # Если отклонение > 1 ASTER
                                logger.warning(f"[LP Rebalance] ⚠️ Отклонение хеджа от целевого: {sync_error:.6f} ASTER "
                                             f"(целевой: {new_target_hedge:.6f}, фактический: {final_short:.6f})")
                            else:
                                logger.info(f"[LP Rebalance] ✅ Хедж синхронизирован: отклонение {sync_error:.6f} ASTER")
                    else:
                        logger.warning(f"[LP Rebalance] Не удалось открыть новый хедж: {hedge_result.get('message')}")
                        # Fallback: используем initialize_hedging
                        logger.info("[LP Rebalance] Fallback: используем initialize_hedging для пересчета хеджа...")
                        await self.initialize_hedging()
                else:
                    logger.info(f"[LP Rebalance] Дельта хеджа {hedge_delta:.6f} ASTER (${hedge_delta_value_usd:.2f}) < минимум ${MIN_ORDER_USD}. "
                               f"Пропускаем открытие, будет открыт при следующей ребалансировке.")
                    # Синхронизация не произошла, но это ожидаемо при малой дельте
                    logger.info(f"[LP Rebalance] ⚠️ Синхронизация отложена: дельта {hedge_delta:.6f} ASTER (${hedge_delta_value_usd:.2f}) < ${MIN_ORDER_USD}")
            
            if hedge_delta < -0.1:  # Если нужно уменьшить хедж (не должно быть, но на всякий случай)
                logger.warning(f"[LP Rebalance] ⚠️ Хедж больше целевого: {current_short:.6f} > {new_target_hedge:.6f} ASTER")
                # Это не должно происходить, но если произошло - используем initialize_hedging
                await self.initialize_hedging()
            elif abs(hedge_delta) <= 0.1:
                logger.info(f"[LP Rebalance] ✅ Хедж уже синхронизирован (delta={hedge_delta:.6f} ASTER)")
            
            logger.info("[LP Rebalance] ✅ СИНХРОННАЯ ребалансировка LP и хеджа завершена")
            
        except Exception as e:
            logger.error(f"[LP Rebalance] Ошибка ребалансировки LP позиции: {e}", exc_info=True)
            await self.send_alert(f"❌ Ошибка ребалансировки LP: {str(e)}")
    
    async def check_and_add_free_balance_to_lp(self):
        """Периодическая проверка и добавление свободного баланса в LP"""
        try:
            # Максимально используем остаток на балансе:
            # делаем несколько итераций swap -> increaseLiquidity, пока остаток не станет маленьким.
            max_iters = int(CONFIG.get("max_lp_add_iterations", 5))
            min_value_to_add = float(CONFIG.get("min_free_balance_to_add_usd", 1.0))  # порог $1 по умолчанию
            min_value_to_create = float(CONFIG.get("min_lp_position_usd", 10.0))  # минимум $10 для создания новой позиции

            prev_total_value_usd = None
            for i in range(max_iters):
                balances = self.lp_manager.get_balances(force_refresh=True)
                if self.lp_manager.is_aster_token0:
                    aster_amount = balances.token0
                    usdt_amount = balances.token1
                else:
                    aster_amount = balances.token1
                    usdt_amount = balances.token0

                current_price = self.v3feed.latest_price or 0.7
                total_value_usd = aster_amount * current_price + usdt_amount

                # Проверяем наличие активных LP позиций
                positions = self.lp_manager.find_existing_positions()
                
                # КРИТИЧЕСКОЕ: Если нет активных позиций, но есть достаточно баланса - создаем новую
                if not positions:
                    if total_value_usd >= min_value_to_create:
                        logger.info(f"[LP] 💰 Нет активных LP позиций, но есть баланс ${total_value_usd:.2f}. Создаем новую позицию...")
                        
                        # АДАПТИВНЫЙ ДИАПАЗОН: Получаем lp_range_pct из adaptive_capital_manager
                        lp_range_pct, range_reason = self._get_lp_range_pct_from_adaptive_capital()
                        original_tick_range = CONFIG.get("lp_tick_range", 0.06)
                        CONFIG["lp_tick_range"] = lp_range_pct
                        logger.info(f"[LP] Используем lp_range_pct из adaptive_capital_manager: {lp_range_pct:.1%} ({range_reason})")
                        
                        create_result = self.lp_manager.create_position()
                        
                        # Восстанавливаем оригинальный параметр
                        CONFIG["lp_tick_range"] = original_tick_range
                        if create_result.get("status") == "success":
                            new_token_id = create_result.get("token_id")
                            logger.info(f"[LP] ✅ Новая LP позиция #{new_token_id} создана успешно!")
                            
                            # ФИНАНСОВЫЙ УЧЁТ: Устанавливаем baseline для новой позиции
                            # Получаем текущую цену из пула
                            try:
                                current_price = self.lp_manager._get_current_price()
                            except:
                                current_price = 0.7  # Fallback
                            
                            positions_after = self.lp_manager.find_existing_positions(force_refresh=True)
                            if positions_after:
                                new_position = next((p for p in positions_after if p.token_id == new_token_id), None)
                                if new_position:
                                    capital_usd = new_position.aster_amount * current_price + new_position.usdt_amount
                                    self.il_calculator_fixed.set_baseline(
                                        str(new_token_id),
                                        capital_usd,
                                        current_price,
                                        new_position.aster_amount,
                                        new_position.usdt_amount
                                    )
                                    logger.info(f"[FinancialLedger] Baseline установлен для новой позиции #{new_token_id}")
                            
                            await self.send_alert(f"✅ Создана новая LP позиция #{new_token_id} из свободного баланса")
                            # После создания позиции нужно пересчитать хедж
                            await self._sleep_with_watchdog(3)
                            await self.initialize_hedging()
                            # После создания позиции продолжаем цикл, чтобы добавить оставшийся баланс
                            positions = self.lp_manager.find_existing_positions()
                        else:
                            logger.error(f"[LP] ❌ Не удалось создать новую LP позицию: {create_result.get('message')}")
                            break
                    else:
                        logger.debug(f"[LP] Нет активных LP позиций и недостаточно баланса для создания: ${total_value_usd:.2f} < ${min_value_to_create:.2f}")
                        break

                # Если баланс слишком мал для добавления - выходим
                if total_value_usd <= min_value_to_add:
                    if i == 0:  # Логируем только при первой итерации, чтобы не спамить
                        logger.info(f"[LP] Свободный баланс слишком мал для добавления: ${total_value_usd:.2f} <= ${min_value_to_add:.2f}")
                    break

                # Защита от бесконечного цикла: если остаток не уменьшается — выходим
                if prev_total_value_usd is not None and total_value_usd >= prev_total_value_usd - 0.2:
                    logger.warning(f"[LP] Остаток почти не уменьшается (${prev_total_value_usd:.2f} -> ${total_value_usd:.2f}). "
                                  f"Останавливаем итерации добавления (итерация {i+1}/{max_iters}).")
                    break
                prev_total_value_usd = total_value_usd

                logger.info(f"[LP] 💰 Свободный баланс обнаружен (итерация {i+1}/{max_iters}): ASTER={aster_amount:.4f} (${aster_amount * current_price:.2f}), "
                          f"USDT={usdt_amount:.4f}. Общая стоимость: ${total_value_usd:.2f}. Добавляем в активную LP позицию...")

                # Если после проверки все еще нет позиций - выходим
                if not positions:
                    logger.warning("[LP] Нет активных LP позиций для добавления баланса")
                    break

                # КРИТИЧЕСКОЕ: Выбираем позицию с МАКСИМАЛЬНОЙ ликвидностью, а не первую
                # Это предотвращает добавление ликвидности в старые/закрытые позиции
                active_position = max(positions, key=lambda p: p.liquidity)
                token_id = active_position.token_id
                logger.info(f"[LP] Выбрана активная позиция #{token_id} для добавления баланса (liquidity={active_position.liquidity})")
                
                # Пытаемся добавить баланс в позицию
                result = self.lp_manager.increase_position_liquidity(token_id)

                if result.get("status") == "success":
                    added_liquidity = result.get("liquidity_added", 0)
                    logger.info(f"[LP] ✅ Свободный баланс успешно добавлен в LP позицию #{token_id}! "
                              f"Добавлено ликвидности: {added_liquidity:.0f} (итерация {i+1}/{max_iters})")
                    await self.send_alert(f"✅ Баланс добавлен в LP позицию #{token_id}")
                    # Пауза, чтобы RPC/балансы успели обновиться
                    await self._sleep_with_watchdog(3)
                    continue

                error_msg = result.get('message', 'Неизвестная ошибка')
                logger.warning(f"[LP] ⚠️ Не удалось добавить баланс в LP позицию #{token_id} (итерация {i+1}/{max_iters}): {error_msg}")
                # Не прерываем сразу - возможно, проблема временная, пробуем еще раз в следующем цикле
                break
                
        except Exception as e:
            logger.error(f"[LP] Ошибка при проверке свободного баланса: {e}", exc_info=True)

    async def initialize_lp_position(self):
        try:
            logger.info("Checking existing LP positions...")
            logger.debug("[InitLP] Вызов lp_manager.find_existing_positions()...")
            
            # КРИТИЧЕСКОЕ: Обновляем watchdog ПЕРЕД долгим RPC вызовом
            if hasattr(self, 'watchdog'):
                self.watchdog.reset()
                self.heartbeat.mark_activity()
            
            # КРИТИЧЕСКОЕ: Пробуем получить позиции с очень коротким таймаутом
            # Если RPC зависает, сразу возвращаем пустой список и продолжаем работу
            existing_lp_positions = []
            try:
                logger.debug("[InitLP] Попытка найти существующие LP позиции (таймаут 5s)...")
                existing_lp_positions = await asyncio.wait_for(
                    asyncio.to_thread(self.lp_manager.find_existing_positions),
                    timeout=5.0  # ОЧЕНЬ КОРОТКИЙ таймаут: 5 секунд
                )
                logger.debug(f"[InitLP] find_existing_positions() вернул {len(existing_lp_positions) if existing_lp_positions else 0} позиций")
            except asyncio.TimeoutError:
                logger.warning("[InitLP] ⚠️ Timeout при поиске существующих LP позиций (5s). НЕ создаем новую позицию - возможно, позиции есть, но RPC не ответил вовремя.")
                # НЕ создаем новую позицию при таймауте - это может быть временная проблема RPC
                # Позиции могут существовать, просто RPC не успел ответить
                existing_lp_positions = []
                # Устанавливаем флаг, что нужно повторить проверку позже
                self._lp_position_check_pending = True
            except Exception as e:
                logger.warning(f"[InitLP] ⚠️ Ошибка при поиске существующих LP позиций: {e}. Продолжаем с пустым списком.")
                existing_lp_positions = []
            finally:
                # КРИТИЧЕСКОЕ: ВСЕГДА обновляем watchdog после попытки (успех или ошибка)
                if hasattr(self, 'watchdog'):
                    self.watchdog.reset()
                    self.heartbeat.mark_activity()
            if existing_lp_positions:
                logger.info(f"Found {len(existing_lp_positions)} existing LP positions")
                self.position_created = True
                
                if existing_lp_positions and len(existing_lp_positions) > 0:
                    self.state.lp_position_id = existing_lp_positions[0].token_id
                
                # Инициализируем калькулятор рентабельности с текущей позицией (если еще не инициализирован)
                current_price = self.v3feed.latest_price or 0.72
                if not hasattr(self, '_profitability_initialized'):
                    # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обновляем heartbeat перед синхронными вызовами
                    if hasattr(self, 'watchdog'):
                        self.watchdog.reset()
                        self.heartbeat.mark_activity()
                    
                    # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обертываем синхронные вызовы в asyncio.to_thread
                    lp_stats = await asyncio.to_thread(self.lp_manager.get_stats)
                    if lp_stats.get("total_aster", 0) > 0 or lp_stats.get("total_usdt", 0) > 0:
                        # Получаем начальные fees (если есть накопленные)
                        initial_fees = await asyncio.to_thread(self.lp_manager.get_uncollected_fees, True)
                        
                        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обновляем heartbeat после синхронных вызовов
                        if hasattr(self, 'watchdog'):
                            self.watchdog.reset()
                            self.heartbeat.mark_activity()
                        initial_fees_token0 = initial_fees.get("aster_fees", 0.0)
                        initial_fees_token1 = initial_fees.get("usdt_fees", 0.0)
                        initial_fees_usd = initial_fees_token0 * current_price + initial_fees_token1
                        # Базовая линия для триггера ребаланса по fees (иначе при больших исторических fees бот будет ребалансить постоянно)
                        self._lp_fees_baseline_usd = float(initial_fees_usd)
                        self._lp_fees_last_trigger_usd = float(initial_fees_usd)
                        
                        # Получаем начальный funding (cumulative funding на момент запуска)
                        initial_funding_total = 0.0
                        try:
                            user_state = self.hyper_api.info.user_state(self.hyper_api.wallet_address)
                            if isinstance(user_state, dict) and "assetPositions" in user_state:
                                for asset in user_state["assetPositions"]:
                                    if isinstance(asset, dict):
                                        position_data = asset.get("position", {})
                                        if isinstance(position_data, dict):
                                            coin_name = position_data.get("coin", "")
                                            if coin_name == self.hyperliquid_coin:
                                                cum_funding = position_data.get("cumFunding", {})
                                                if isinstance(cum_funding, dict):
                                                    funding_all_time = cum_funding.get("allTime", 0)
                                                    if funding_all_time:
                                                        initial_funding_total = float(funding_all_time) if isinstance(funding_all_time, str) else funding_all_time
                        except Exception as e:
                            logger.debug(f"[Profitability] Не удалось получить initial funding: {e}")
                        
                        self.profitability_calculator.set_initial_position(
                            aster_amount=lp_stats.get("total_aster", 0),
                            usdt_amount=lp_stats.get("total_usdt", 0),
                            price=current_price,
                            initial_fees_token0=initial_fees_token0,
                            initial_fees_token1=initial_fees_token1,
                            initial_funding_total=initial_funding_total
                        )
                        self._profitability_initialized = True
                        logger.info(f"[Profitability] Initial position set: {lp_stats.get('total_aster', 0):.4f} ASTER, "
                                  f"{lp_stats.get('total_usdt', 0):.4f} USDT @ {current_price:.6f}")
                        logger.info(f"[Profitability] Initial fees: {initial_fees_token0:.6f} ASTER + {initial_fees_token1:.6f} USDT, "
                                  f"Initial funding: {initial_funding_total:.6f} USDC (будут вычтены из расчета прибыльности)")
                    
                # Проверяем, есть ли свободный баланс для добавления в позицию
                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обертываем синхронный вызов в asyncio.to_thread
                if hasattr(self, 'watchdog'):
                    self.watchdog.reset()
                    self.heartbeat.mark_activity()
                
                balances = await asyncio.to_thread(self.lp_manager.get_balances, True)
                
                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Обновляем heartbeat после синхронного вызова
                if hasattr(self, 'watchdog'):
                    self.watchdog.reset()
                    self.heartbeat.mark_activity()
                if self.lp_manager.is_aster_token0:
                    aster_amount = balances.token0
                    usdt_amount = balances.token1
                else:
                    aster_amount = balances.token1
                    usdt_amount = balances.token0
                
                # Проверяем минимальную стоимость свободного баланса (>$5)
                total_value_usd = aster_amount * current_price + usdt_amount
                MIN_VALUE_TO_ADD = 5.0
                
                if total_value_usd > MIN_VALUE_TO_ADD:
                    logger.info(f"Обнаружен свободный баланс: ASTER={aster_amount:.6f} (${aster_amount * current_price:.2f}), USDT={usdt_amount:.6f}. "
                              f"Общая стоимость: ${total_value_usd:.2f}. Добавляем в позицию...")
                    
                    max_attempts = 3
                    for attempt in range(max_attempts):
                        logger.info(f"Попытка увеличения ликвидности {attempt + 1}/{max_attempts}")
                        
                        if existing_lp_positions and len(existing_lp_positions) > 0:
                            result = self.lp_manager.increase_position_liquidity(existing_lp_positions[0].token_id)
                            
                            if result.get("status") == "success":
                                logger.info(f"✅ Ликвидность позиции #{existing_lp_positions[0].token_id} успешно увеличена!")
                            await self.send_alert("LP position liquidity increased successfully")
                            return True
                        else:
                            logger.warning(f"Увеличение ликвидности не удалось на попытке {attempt + 1}: {result.get('message')}")
                            if attempt < max_attempts - 1:
                                await self._sleep_with_watchdog(10)
                    
                    logger.warning("Не удалось увеличить ликвидность позиции, продолжаем с существующей позицией")
                else:
                    logger.info("Свободного баланса для добавления не обнаружено")
                    
                return True
            else:
                # КРИТИЧЕСКОЕ: Проверяем bootstrap mode ПЕРЕД созданием позиции
                if self.state.bootstrap_active:
                    logger.warning("[InitLP] 🔒 Bootstrap mode активен - НЕ создаем новую LP позицию")
                    logger.warning("[InitLP] Бот будет работать в режиме мониторинга до появления deployed профиля")
                    return
                
                # КРИТИЧЕСКОЕ: Если был таймаут при проверке позиций, НЕ создаем новую
                if hasattr(self, '_lp_position_check_pending') and self._lp_position_check_pending:
                    logger.warning("[InitLP] ⚠️ Предыдущая проверка позиций завершилась таймаутом - НЕ создаем новую позицию")
                    logger.warning("[InitLP] Повторим проверку в следующем цикле")
                    return
                
                # КРИТИЧЕСКОЕ: Проверяем наличие deployed профиля (верифицированный кандидат)
                if self.profile_manager:
                    active_profile = self.profile_manager.get_active_profile()
                    from profile_manager import ProfileStatus
                    if not active_profile or active_profile.status != ProfileStatus.DEPLOYED:
                        logger.error("[InitLP] ❌ КРИТИЧЕСКОЕ: Нет deployed профиля - торговля только по верифицированным кандидатам!")
                        logger.error("[InitLP] ❌ НЕ создаем LP позицию без deployed профиля")
                        logger.error("[InitLP] 💡 Запустите optimizer daemon для создания deployed профиля")
                        return
                    
                    # Проверяем, что пул из deployed профиля совпадает с текущим пулом
                    pool_info = self.metrics_config.pool
                    current_pool_address = pool_info.dex.pool_address
                    if active_profile.pool_address and active_profile.pool_address.lower() != current_pool_address.lower():
                        logger.error(f"[InitLP] ❌ КРИТИЧЕСКОЕ: Пул из deployed профиля ({active_profile.pool_address[:8]}...) не совпадает с текущим пулом ({current_pool_address[:8]}...)")
                        logger.error("[InitLP] ❌ НЕ создаем LP позицию - торговля только по верифицированным кандидатам!")
                        return
                    
                    logger.info(f"[InitLP] ✅ Проверка пройдена: deployed профиль {active_profile.profile_id} v{active_profile.version} для пула {current_pool_address[:8]}...")
                else:
                    logger.error("[InitLP] ❌ КРИТИЧЕСКОЕ: ProfileManager недоступен - НЕ создаем LP позицию")
                    return
                
                logger.info("Creating new LP position on PancakeSwap V3...")
                
                # PROFIT-FIRST: Пытаемся найти лучшего кандидата перед созданием LP
                selected_candidate = None
                if self.universe_builder is not None and self.edge_model is not None:
                    try:
                        logger.info("[LP Init] 🔍 Поиск лучшего кандидата через UniverseBuilder...")
                        from universe_builder import Candidate, Chain
                        
                        # Строим universe доступных кандидатов
                        candidates = self.universe_builder.build_universe(chain=Chain.BSC)
                        logger.info(f"[LP Init] Найдено {len(candidates)} eligible кандидатов")
                        
                        if candidates:
                            # Добавляем текущий пул ASTER в список кандидатов
                            pool_info = self.metrics_config.pool
                            current_pool_address = pool_info.dex.pool_address
                            current_price = self.v3feed.latest_price or 0.72
                            
                            # Оценка параметров для EdgeScore
                            lp_tvl_usd = 1_000_000  # Упрощенно для старта
                            lp_volume_24h_usd = lp_tvl_usd * 0.1
                            lp_fee_rate = pool_info.dex.fee_tier / 1_000_000
                            funding_rate = 0.0
                            try:
                                funding_rate = float(self.hyper_api.info.meta_funding_rates().get(self.hyperliquid_coin, {}).get("funding", 0.0))
                            except:
                                pass
                            
                            current_candidate = Candidate(
                                chain=Chain.BSC,
                                pool_address=current_pool_address,
                                token0_symbol=pool_info.token0.symbol,
                                token1_symbol=pool_info.token1.symbol,
                                hedge_instrument=self.hyperliquid_coin,
                                base_token_symbol=pool_info.token0.symbol if pool_info.token0_is_base else pool_info.token1.symbol,
                                lp_tvl_usd=lp_tvl_usd,
                                lp_volume_24h_usd=lp_volume_24h_usd,
                                lp_fee_rate=lp_fee_rate,
                                hedge_volume_24h_usd=lp_volume_24h_usd * 2,
                                hedge_funding_rate=funding_rate,
                                estimated_gas_cost_usd=5.0
                            )
                            current_candidate.is_eligible = True
                            
                            if not any(c.pool_address == current_pool_address for c in candidates):
                                candidates.append(current_candidate)
                            
                            # Вычисляем EdgeScore для каждого кандидата
                            candidate_scores = []
                            current_capital = CONFIG.get("initial_capital_usd", 1000.0)
                            volatility = 0.05  # Упрощенно для старта
                            
                            for candidate in candidates:
                                try:
                                    edge_metrics = self.edge_model.compute_edge(
                                        capital=current_capital,
                                        candidate=candidate,
                                        current_price=current_price,
                                        volatility=volatility,
                                        funding_rate=candidate.hedge_funding_rate if candidate.hedge_funding_rate != 0 else funding_rate,
                                        il_estimate=0.5,  # Упрощенно для старта
                                        gamma_estimate=0.0,  # Упрощенно для старта
                                        rebalance_frequency=0.5,  # Упрощенно для старта
                                        position_size_pct=0.5  # Упрощенно для старта
                                    )
                                    
                                    candidate_scores.append({
                                        'candidate': candidate,
                                        'edge_score': edge_metrics.edge_score,
                                        'edge_metrics': edge_metrics
                                    })
                                except Exception as e:
                                    logger.warning(f"[LP Init] Ошибка расчета EdgeScore для {candidate.pool_address[:8]}...: {e}")
                                    continue
                            
                            if candidate_scores:
                                # Сортируем по EdgeScore и выбираем лучшего
                                sorted_candidates = sorted(candidate_scores, key=lambda x: x['edge_score'], reverse=True)
                                best_candidate_data = sorted_candidates[0]
                                selected_candidate = best_candidate_data['candidate']
                                best_edge_score = best_candidate_data['edge_score']
                                
                                logger.info(
                                    f"[LP Init] ✅ Лучший кандидат: {selected_candidate.pool_address[:8]}... "
                                    f"EdgeScore={best_edge_score:.4f}, "
                                    f"ExpectedNetPnL=${best_candidate_data['edge_metrics'].expected_net_pnl:.2f}"
                                )
                                
                                # Если лучший кандидат - не текущий пул ASTER, логируем это
                                if selected_candidate.pool_address != current_pool_address:
                                    logger.warning(
                                        f"[LP Init] ⚠️ Лучший кандидат ({selected_candidate.pool_address[:8]}...) "
                                        f"отличается от текущего пула ASTER. "
                                        f"Но переключение при старте не реализовано - используем текущий пул."
                                    )
                                else:
                                    logger.info(f"[LP Init] ✅ Текущий пул ASTER является лучшим кандидатом (EdgeScore={best_edge_score:.4f})")
                            else:
                                logger.warning("[LP Init] ⚠️ Не удалось рассчитать EdgeScore для кандидатов, используем текущий пул")
                        else:
                            logger.info("[LP Init] Не найдено других кандидатов, используем текущий пул ASTER")
                    except Exception as e:
                        logger.warning(f"[LP Init] Ошибка поиска кандидатов: {e}. Используем текущий пул ASTER.", exc_info=True)
                else:
                    logger.warning("[LP Init] ⚠️ UniverseBuilder или EdgeModel не инициализированы - используем fallback (текущий пул ASTER)")
                
                # Устанавливаем current_candidate_id для отслеживания
                if selected_candidate:
                    pool_info = self.metrics_config.pool
                    self.state.current_candidate_id = pool_info.dex.pool_address
                    logger.info(f"[LP Init] Установлен current_candidate_id: {self.state.current_candidate_id[:8]}...")

                # КРИТИЧЕСКОЕ: Собираем fees ТОЛЬКО из активных позиций (liquidity > 0).
                # Игнорируем старые закрытые позиции для экономии газа.
                try:
                    pm = self.lp_manager.position_manager_contract
                    owner = self.lp_manager.account_address
                    nft_count = pm.functions.balanceOf(owner).call()
                    if nft_count > 0:
                        active_positions = 0
                        for i in range(nft_count):
                            try:
                                token_id = pm.functions.tokenOfOwnerByIndex(owner, i).call()
                                position_data = pm.functions.positions(token_id).call()
                                liquidity = position_data[7]  # liquidity - индекс 7 в структуре positions
                                
                                # Игнорируем неактивные позиции (liquidity = 0)
                                if int(liquidity) == 0:
                                    logger.debug(f"[LP] Позиция #{token_id} неактивна (liquidity=0), пропускаем сбор fees")
                                    continue
                                
                                active_positions += 1
                                tokens_owed0 = position_data[10]
                                tokens_owed1 = position_data[11]
                                if int(tokens_owed0) > 0 or int(tokens_owed1) > 0:
                                    logger.info(f"[LP] Найдены unclaimed fees в АКТИВНОЙ позиции #{token_id} (liquidity={liquidity}, tokensOwed0={tokens_owed0}, tokensOwed1={tokens_owed1}). Запуск collect...")
                                    collect_res = self.lp_manager.collect_fees(token_id)
                                    if collect_res.get("status") == "success":
                                        logger.info(f"[LP] ✅ Collect выполнен для позиции #{token_id}: {collect_res.get('tx_hash')}")
                                        await self._sleep_with_watchdog(3)
                                    else:
                                        logger.warning(f"[LP] ⚠️ Collect не удался для позиции #{token_id}: {collect_res.get('message')}")
                            except Exception as e:
                                logger.warning(f"[LP] Ошибка при попытке collect для позиции #{i}: {e}")
                                continue
                        
                        if active_positions > 0:
                            logger.info(f"[LP] Проверено NFT позиций: {nft_count}, активных: {active_positions}. Сбор fees выполнен для активных позиций.")
                        else:
                            logger.info(f"[LP] Найдено NFT позиций: {nft_count}, но все неактивны (liquidity=0). Сбор fees пропущен.")
                except Exception as e:
                    logger.warning(f"[LP] Не удалось выполнить предварительный сбор fees: {e}")
                
                # АДАПТИВНЫЙ ДИАПАЗОН: Получаем lp_range_pct из adaptive_capital_manager
                lp_range_pct, range_reason = self._get_lp_range_pct_from_adaptive_capital()
                original_tick_range = CONFIG.get("lp_tick_range", 0.06)
                CONFIG["lp_tick_range"] = lp_range_pct
                logger.info(f"[LP Init] Используем lp_range_pct из adaptive_capital_manager: {lp_range_pct:.1%} ({range_reason})")
                
                max_attempts = 3
                for attempt in range(max_attempts):
                    logger.info(f"LP creation attempt {attempt + 1}/{max_attempts}")
                    
                    result = self.lp_manager.create_position()
                    
                    if result.get("status") == "success":
                        logger.info("REAL LP POSITION CREATED SUCCESSFULLY!")
                        self.position_created = True
                        new_token_id = result.get("token_id")
                        self.state.lp_position_id = new_token_id
                        
                        # ФИНАНСОВЫЙ УЧЁТ: Устанавливаем baseline для новой позиции
                        current_price = self.v3feed.latest_price or 0.72
                        lp_stats = self.lp_manager.get_stats()
                        if lp_stats.get("total_aster", 0) > 0:
                            capital_usd = lp_stats.get("total_aster", 0) * current_price + lp_stats.get("total_usdt", 0)
                            self.il_calculator_fixed.set_baseline(
                                str(new_token_id),
                                capital_usd,
                                current_price,
                                lp_stats.get("total_aster", 0),
                                lp_stats.get("total_usdt", 0)
                            )
                            logger.info(f"[FinancialLedger] Baseline установлен для новой позиции #{new_token_id}")
                        
                        # КРИТИЧЕСКОЕ: Открываем хедж сразу после создания LP позиции через новую логику DecisionEngine
                        logger.info("[LP Init] 🛡️ Открываем хедж на Hyperliquid после создания LP позиции...")
                        try:
                            # КРИТИЧЕСКОЕ: Обновляем lp_aster_exposure ПЕРЕД вызовом check_rebalance_v2
                            # Это гарантирует, что exposure будет рассчитан на основе новой позиции
                            lp_aster_exposure = self.lp_manager.calculate_aster_exposure(current_price)
                            self.state.lp_aster_exposure = lp_aster_exposure
                            logger.info(f"[LP Init] 📊 LP exposure обновлен: {lp_aster_exposure:.4f} ASTER")
                            
                            await self.sync_position_with_exchange()
                            
                            # НОВАЯ ЛОГИКА: Используем check_rebalance_v2 для открытия хеджа через DecisionEngine
                            # DecisionEngine сам решит, нужно ли открывать хедж на основе absolute_delta и strategy_delta
                            logger.info("[LP Init] 🔄 Вызываем DecisionEngine для принятия решения о хедже...")
                            await self.check_rebalance_v2(current_price, current_price, current_price)
                            
                            # КРИТИЧЕСКОЕ: Проверяем, был ли открыт хедж через DecisionEngine
                            # Если нет - используем fallback для начального хеджирования
                            await self.sync_position_with_exchange()
                            real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                            real_short = 0.0
                            for pos in real_positions:
                                pos_size = pos.get("size", 0)
                                if pos_size < 0:
                                    real_short += abs(pos_size)
                            
                            if real_short < 1.0:  # Хедж не открыт
                                logger.warning(f"[LP Init] ⚠️ DecisionEngine не открыл хедж (Short: {real_short:.2f} ASTER). "
                                             f"Используем fallback для начального хеджирования...")
                                # Fallback: открываем хедж напрямую для начального хеджирования
                                delta = await self.calculate_hedge_delta(current_price)
                                MIN_ORDER_VALUE_USD = 10.0
                                delta_value_usd = abs(delta) * current_price
                                
                                if delta_value_usd >= MIN_ORDER_VALUE_USD:
                                    logger.info(f"[LP Init] 🛡️ Fallback: Открываем начальный хедж: delta={delta:.4f} ASTER (${delta_value_usd:.2f})")
                                    await self.execute_real_hedge(delta, current_price, is_critical=False)
                                    logger.info("[LP Init] ✅ Начальный хедж открыт через fallback!")
                                else:
                                    logger.warning(f"[LP Init] ⚠️ Дельта {delta:.4f} ASTER (${delta_value_usd:.2f}) < минимума ${MIN_ORDER_VALUE_USD}. "
                                                 f"Хедж будет открыт при следующей проверке ребалансировки.")
                            else:
                                logger.info(f"[LP Init] ✅ Хедж открыт через DecisionEngine: {real_short:.2f} ASTER")
                        except Exception as hedge_error:
                            logger.error(f"[LP Init] ❌ Ошибка открытия хеджа: {hedge_error}", exc_info=True)
                            logger.warning("[LP Init] ⚠️ Хедж будет открыт при следующей проверке ребалансировки в главном цикле")
                        
                        # Инициализируем калькулятор рентабельности
                        if lp_stats.get("total_aster", 0) > 0:
                            # При создании новой позиции fees и funding = 0
                            self.profitability_calculator.set_initial_position(
                                aster_amount=lp_stats.get("total_aster", 0),
                                usdt_amount=lp_stats.get("total_usdt", 0),
                                price=current_price,
                                initial_fees_token0=0.0,  # Новая позиция - fees = 0
                                initial_fees_token1=0.0,  # Новая позиция - fees = 0
                                initial_funding_total=0.0  # Новая позиция - funding = 0 (будет установлен при инициализации хеджа)
                            )
                            self._profitability_initialized = True
                            logger.info(f"[Profitability] Initial position set: {lp_stats.get('total_aster', 0):.4f} ASTER, "
                                      f"{lp_stats.get('total_usdt', 0):.4f} USDT @ {current_price:.6f}")
                        
                        await self.send_alert("LP position created successfully")
                        # Восстанавливаем оригинальный параметр
                        CONFIG["lp_tick_range"] = original_tick_range
                        return True
                    else:
                        logger.warning(f"LP position creation failed on attempt {attempt + 1}: {result.get('message')}")
                        if attempt < max_attempts - 1:
                            await self._sleep_with_watchdog(10)
                
                # Восстанавливаем оригинальный параметр
                CONFIG["lp_tick_range"] = original_tick_range
                
                logger.error("All LP position creation attempts failed")
                await self.send_alert("Failed to create LP position after multiple attempts")
                return False
                    
        except Exception as e:
            logger.error(f"LP position initialization error: {e}")
            await self.send_alert(f"LP position init failed: {str(e)}")
            return False

    async def _collect_fees_standalone(self, force: bool = False):
        """
        Отдельный сбор LP комиссий (независимо от ребалансировки)
        
        Args:
            force: Если True, собирать даже если fees < порога (принудительно через 24 часа)
        
        Returns:
            bool: True если комиссии были собраны, False иначе
        """
        try:
            # КРИТИЧЕСКОЕ: Сбрасываем watchdog перед длительной операцией
            if hasattr(self, 'watchdog'):
                self.watchdog.reset()
                self.heartbeat.mark_activity()
            
            # Получаем текущую позицию
            positions = self.lp_manager.find_existing_positions(force_refresh=False)
            position = positions[0] if positions else None
            if not position or not hasattr(position, 'token_id'):
                logger.info("[FeeCollection] ⚠️ Нет активной LP позиции для сбора комиссий")
                return False
            
            token_id = position.token_id
            logger.info(f"[FeeCollection] 🔍 Проверка комиссий для позиции #{token_id}...")
            
            # Получаем накопленные комиссии
            fees = await asyncio.to_thread(self.lp_manager.get_uncollected_fees, force_refresh=True)
            
            # КРИТИЧЕСКОЕ: Обновляем heartbeat после получения fees
            if hasattr(self, 'watchdog'):
                self.watchdog.reset()
                self.heartbeat.mark_activity()
            aster_fees = fees.get("aster_fees", 0.0)
            usdt_fees = fees.get("usdt_fees", 0.0)
            total_fees_usd = fees.get("total_usd", 0.0)
            
            # ИСПРАВЛЕНИЕ: Логируем полученные fees для диагностики
            logger.info(f"[FeeCollection] 📊 Накопленные комиссии: {aster_fees:.6f} ASTER + {usdt_fees:.6f} USDT = ${total_fees_usd:.2f}")
            
            # Получаем настройки
            min_fees_threshold = CONFIG.get("min_fees_to_collect_usd", 5.0)
            force_collect_after_hours = CONFIG.get("force_collect_after_hours", 24)
            min_interval_between_collections_hours = 4.0  # Минимальный интервал между сборами (4 часа)
            
            # Проверяем время последнего сбора
            if not hasattr(self, "_last_fee_collect_time"):
                self._last_fee_collect_time = 0
            
            # ИСПРАВЛЕНО: Если это первый запуск (_last_fee_collect_time = 0), устанавливаем на текущее время
            # чтобы не считать огромное количество часов (time.time() - 0 = огромное число)
            if self._last_fee_collect_time == 0:
                self._last_fee_collect_time = time.time()
                hours_since_last_collect = 0
            else:
                hours_since_last_collect = (time.time() - self._last_fee_collect_time) / 3600
            
            # Решение: собирать или нет?
            should_collect = False
            reason = ""
            
            # Проверка минимального интервала между сборами
            if hours_since_last_collect < min_interval_between_collections_hours:
                logger.info(f"[FeeCollection] ⏸️ Пропуск сбора: прошло только {hours_since_last_collect:.1f} часов "
                           f"(минимум {min_interval_between_collections_hours} часов между сборами)")
                return False
            
            if force:
                should_collect = True
                reason = "принудительный сбор"
            elif total_fees_usd >= min_fees_threshold:
                should_collect = True
                reason = f"fees (${total_fees_usd:.2f}) >= порога (${min_fees_threshold:.2f})"
            elif hours_since_last_collect >= force_collect_after_hours and total_fees_usd > 0:
                should_collect = True
                reason = f"прошло {hours_since_last_collect:.1f} часов с последнего сбора"
            else:
                # ИСПРАВЛЕНИЕ: Изменяем debug на info для видимости в логах
                logger.info(f"[FeeCollection] ⏸️ Пропуск сбора: fees=${total_fees_usd:.2f} < ${min_fees_threshold:.2f}, "
                            f"прошло {hours_since_last_collect:.1f} часов (порог: ${min_fees_threshold:.2f}, принудительный сбор через {force_collect_after_hours} часов)")
                return False
            
            # Собираем комиссии
            logger.info(f"[FeeCollection] 🔄 Сбор комиссий: {reason}")
            logger.info(f"[FeeCollection] Накоплено: {aster_fees:.6f} ASTER + {usdt_fees:.6f} USDT = ${total_fees_usd:.2f}")
            
            # КРИТИЧЕСКОЕ: Обновляем heartbeat перед сбором (длительная операция)
            if hasattr(self, 'watchdog'):
                self.watchdog.reset()
                self.heartbeat.mark_activity()
            
            # ФИНАНСОВЫЙ УЧЁТ: Подключаем callback для записи gas costs и slippage
            def record_financial_transaction(transaction_type, amount_usd, description, metadata=None):
                from financial_ledger import TransactionType as TType
                # Поддерживаем как GAS_COST, так и SLIPPAGE_PANCAKE
                self.financial_ledger.record_transaction(
                    transaction_type,  # Уже TransactionType
                    amount_usd,
                    description,
                    metadata=metadata or {}
                )
            
            self.lp_manager._financial_ledger_callback = record_financial_transaction
            
            collect_result = await asyncio.to_thread(self.lp_manager.collect_fees, token_id)
            
            # КРИТИЧЕСКОЕ: Обновляем heartbeat после сбора
            if hasattr(self, 'watchdog'):
                self.watchdog.reset()
                self.heartbeat.mark_activity()
            
            if collect_result.get("status") == "success":
                # ФИНАНСОВЫЙ УЧЁТ: Записываем gas cost вручную, если callback не сработал
                if "gas_used" in collect_result and "gas_price" in collect_result:
                    gas_used = collect_result.get("gas_used")
                    gas_price = collect_result.get("gas_price")
                    if gas_used and gas_price:
                        gas_cost_wei = gas_used * gas_price
                        gas_cost_bnb = gas_cost_wei / 1e18
                        bnb_price_usd = 300.0  # TODO: получать из oracle
                        gas_cost_usd = gas_cost_bnb * bnb_price_usd
                        
                        from financial_ledger import TransactionType
                        self.financial_ledger.record_transaction(
                            TransactionType.GAS_COST,
                            -gas_cost_usd,
                            f"Gas cost for collect fees: {collect_result.get('tx_hash', 'unknown')}",
                            metadata={"gas_used": gas_used, "gas_price": gas_price}
                        )
                # Обновляем время последнего сбора
                self._last_fee_collect_time = time.time()
                
                # Записываем в daily tracker
                if hasattr(self, 'daily_tracker'):
                    self.daily_tracker.record_lp_fees_collected(
                        fees_usd=total_fees_usd,
                        aster_fees=aster_fees,
                        usdt_fees=usdt_fees
                    )
                
                logger.info(f"[FeeCollection] ✅ Комиссии собраны: ${total_fees_usd:.2f}")
                
                # Обновляем кэш комиссий
                if hasattr(self, 'lp_fees_cache'):
                    self.lp_fees_cache = {"timestamp": 0.0, "data": None}  # Инвалидируем кэш
                
                return True
            else:
                error_msg = collect_result.get("message", "Неизвестная ошибка")
                logger.warning(f"[FeeCollection] ⚠️ Не удалось собрать комиссии: {error_msg}")
                return False
                
        except Exception as e:
            logger.error(f"[FeeCollection] Ошибка при сборе комиссий: {e}", exc_info=True)
            return False

    def _get_lp_range_pct_from_profile(self) -> Optional[tuple[float, str]]:
        """
        Получить lp_range_pct из активного профиля (приоритет над adaptive_capital_manager)
        
        Returns:
            (lp_range_pct, reason) если профиль активен, None если профиль отсутствует
        """
        if self.profile_manager is None:
            return None
        
        active_profile = self.profile_manager.get_active_profile()
        if not active_profile:
            return None
        
        # Проверяем статус через значение enum, не через сравнение
        from profile_manager import ProfileStatus
        if active_profile.status != ProfileStatus.DEPLOYED:
            return None
        
        # Извлекаем параметры LP range из профиля
        params = active_profile.params
        if not params:
            return None
        
        # Проверяем наличие lp_range_atr или lp_range_pct
        if 'lp_range_atr' in params:
            lp_range_atr = params['lp_range_atr']
            if isinstance(lp_range_atr, list) and len(lp_range_atr) >= 2:
                # Используем среднее значение диапазона ATR
                atr_min, atr_max = lp_range_atr[0], lp_range_atr[1]
                # Получаем текущий ATR для расчета
                atr_pct = 0.05  # Fallback
                if hasattr(self, 'v3feed') and hasattr(self.v3feed, 'price_history') and len(self.v3feed.price_history) >= 14:
                    try:
                        atr_pct = self.delta_calculator.calculate_atr(
                            self.v3feed.price_history[-20:],
                            period=14,
                            days=7
                        )
                    except:
                        pass
                
                # Конвертируем ATR в процент диапазона
                # lp_range_atr [3.2, 4.8] означает диапазон в ATR единицах
                atr_avg = (atr_min + atr_max) / 2.0
                lp_range_pct = atr_avg * atr_pct if atr_pct > 0 else 0.12  # 12% по умолчанию
                
                # Ограничиваем разумными пределами (7-20%)
                lp_range_pct = max(0.07, min(0.20, lp_range_pct))
                
                logger.info(f"[Profile] LP range из профиля {active_profile.profile_id}: {lp_range_pct:.1%} (ATR-based: {atr_avg:.2f}x{atr_pct:.1%})")
                return (lp_range_pct, f"профиль_{active_profile.profile_id[:8]}_atr")
        
        elif 'lp_range_pct' in params:
            lp_range_pct = float(params['lp_range_pct'])
            if 0.05 <= lp_range_pct <= 0.30:  # Валидация
                logger.info(f"[Profile] LP range из профиля {active_profile.profile_id}: {lp_range_pct:.1%}")
                return (lp_range_pct, f"профиль_{active_profile.profile_id[:8]}_pct")
        
        return None
    
    def _get_lp_range_pct_from_adaptive_capital(self) -> tuple[float, str]:
        """
        Получить lp_range_pct из adaptive_capital_manager (fallback если профиль отсутствует)
        
        Returns:
            (lp_range_pct, reason): диапазон и причина
        """
        # Сначала пробуем получить из профиля
        profile_range = self._get_lp_range_pct_from_profile()
        if profile_range:
            return profile_range
        
        # Fallback: используем adaptive_capital_manager
        try:
            current_capital = self.state.total_equity if hasattr(self.state, 'total_equity') and self.state.total_equity > 0 else 1000.0
            
            # Получаем волатильность и ATR для расчета параметров
            volatility = 0.05  # Fallback
            atr_pct = 0.05  # Fallback
            
            # Пытаемся получить реальные значения волатильности
            if hasattr(self, 'v3feed') and hasattr(self.v3feed, 'price_history') and len(self.v3feed.price_history) >= 14:
                try:
                    atr_pct = self.delta_calculator.calculate_atr(
                        self.v3feed.price_history[-20:],
                        period=14,
                        days=7
                    )
                    volatility = self.delta_calculator.calculate_realized_volatility(
                        [(time.time() - (len(self.v3feed.price_history) - i) * 60, p) 
                         for i, p in enumerate(self.v3feed.price_history[-20:])],
                        days=7
                    )
                except:
                    pass
            
            # Получаем funding rate
            funding_rate = 0.0
            if hasattr(self, 'hyper_ws') and hasattr(self.hyper_ws, 'funding8h') and self.hyper_ws.funding8h is not None:
                funding_rate = self.hyper_ws.funding8h
            
            # Получаем параметры из adaptive_capital_manager
            params = self.adaptive_capital_manager.get_current_params(
                capital=current_capital,
                volatility=volatility,
                funding_rate=funding_rate,
                atr_pct=atr_pct
            )
            
            return params.lp_range_pct, f"adaptive_capital_Tier{params.tier}"
        except Exception as e:
            logger.warning(f"[AdaptiveRange] Ошибка получения lp_range_pct из adaptive_capital_manager: {e}. Используем fallback.")
            return CONFIG.get("lp_tick_range", 0.06), "fallback_config"
    
    def _check_staged_migration_progress(
        self,
        current_time: float,
        edge_score: float,
        health_signal: str,
        decay_signal: str,
        fsm_state
    ):
        """
        Проверяет и обновляет прогресс staged migration.
        
        Этапы миграции:
        - Stage 1: 25% капитала
        - Stage 2: 50% капитала
        - Stage 3: 100% капитала (завершение)
        
        Rollback условия:
        - FSM в состоянии DEGRADED/SAFE_MODE/PAUSED
        - EdgeScore ниже exit threshold
        - Health == BROKEN
        - Decay == HARD_STOP
        """
        if self.state.migration_context is None:
            return
        
        migration = self.state.migration_context
        stage = migration.get('stage', 1)
        stage_start_time = migration.get('stage_start_timestamp', current_time)
        to_candidate_id = migration.get('to_candidate_id')
        from_candidate_id = migration.get('from_candidate_id')
        
        # Получаем конфигурацию миграции
        switch_config = CONFIG.get("switch_decision", {})
        stage_scales = switch_config.get("migration_stage_scales", [0.25, 0.50, 1.00])
        stage_hold_sec = switch_config.get("migration_stage_hold_sec", 6 * 3600)
        
        # Проверяем условия для rollback
        should_rollback = False
        rollback_reason = None
        
        from strategy_controller import StrategyControllerFSM, StrategyState
        if fsm_state and fsm_state in [StrategyState.DEGRADED, 
                                        StrategyState.SAFE_MODE,
                                        StrategyState.PAUSED]:
            should_rollback = True
            rollback_reason = f"FSM state: {fsm_state.value}"
        
        if health_signal == 'broken':
            should_rollback = True
            rollback_reason = "Health: BROKEN"
        
        if decay_signal == 'hard_stop':
            should_rollback = True
            rollback_reason = "Decay: HARD_STOP"
        
        if edge_score < -1.0:  # Exit threshold
            should_rollback = True
            rollback_reason = f"EdgeScore too low: {edge_score:.4f}"
        
        if should_rollback:
            logger.warning(
                f"[Migration] ⚠️ Rollback миграции: {rollback_reason}. "
                f"Возврат к кандидату {from_candidate_id[:8] if from_candidate_id else 'None'}..."
            )
            # Откатываемся к предыдущему кандидату
            self.state.current_candidate_id = from_candidate_id
            self.state.migration_context = None
            # Устанавливаем более длительный cooldown после rollback
            self.state.last_switch_timestamp = current_time
            return
        
        # Проверяем, можно ли продвинуться на следующую стадию
        time_in_stage = current_time - stage_start_time
        
        if time_in_stage >= stage_hold_sec and stage < len(stage_scales):
            # Продвижение на следующую стадию
            next_stage = stage + 1
            next_scale = stage_scales[next_stage - 1] if next_stage <= len(stage_scales) else 1.0
            
            logger.info(
                f"[Migration] Продвижение на стадию {next_stage}/{len(stage_scales)} "
                f"({next_scale*100:.0f}% капитала). "
                f"Время в текущей стадии: {time_in_stage/3600:.2f}ч"
            )
            
            migration['stage'] = next_stage
            migration['stage_start_timestamp'] = current_time
            self.state.migration_context = migration
            
            # Если достигнута финальная стадия, завершаем миграцию
            if next_stage >= len(stage_scales):
                logger.info(
                    f"[Migration] ✅ Миграция завершена. "
                    f"Полностью переключились на кандидата {to_candidate_id[:8] if to_candidate_id else 'None'}..."
                )
                # Можно очистить migration_context или оставить для истории
                # self.state.migration_context = None
        else:
            # Все еще на текущей стадии
            current_scale = stage_scales[stage - 1] if stage <= len(stage_scales) else 1.0
            remaining_time = max(0, stage_hold_sec - time_in_stage)
            
            logger.debug(
                f"[Migration] Стадия {stage}/{len(stage_scales)} ({current_scale*100:.0f}% капитала). "
                f"Осталось времени: {remaining_time/3600:.2f}ч"
            )
    
    async def _sleep_with_watchdog(self, duration: float):
        """
        КРИТИЧЕСКОЕ: Sleep с периодическим обновлением watchdog
        Разбивает длительное ожидание на короткие интервалы (10 сек) с обновлением watchdog
        """
        if duration <= 0:
            return
        
        # Для коротких ожиданий (< 10 сек) просто спим и обновляем watchdog
        if duration <= 10.0:
            await asyncio.sleep(duration)
            if hasattr(self, 'watchdog'):
                self.watchdog.reset()
            if hasattr(self, 'heartbeat'):
                self.heartbeat.mark_activity()
            return
        
        # Для длительных ожиданий разбиваем на интервалы по 10 секунд
        interval = 10.0
        elapsed = 0.0
        
        while elapsed < duration:
            sleep_time = min(interval, duration - elapsed)
            await asyncio.sleep(sleep_time)
            elapsed += sleep_time
            
            # Обновляем watchdog каждые 10 секунд
            if hasattr(self, 'watchdog'):
                self.watchdog.reset()
            if hasattr(self, 'heartbeat'):
                self.heartbeat.mark_activity()
    
    async def run_real_hedging(self):
        """Главный цикл хеджирования с автоматическими переподключениями при сетевых ошибках"""
        cycle = 0
        ws_task = None
        max_retry_delay = 300  # Максимальная задержка перед повторной попыткой (5 минут)
        retry_delay = 5  # Начальная задержка перед повторной попыткой
        
        # Инициализация для отдельного сбора комиссий
        if not hasattr(self, "_last_fee_collect_time"):
            self._last_fee_collect_time = 0
        fee_collection_interval = CONFIG.get("fee_collection_interval_sec", 14400)  # 4 часа
        last_fee_check_time = 0
        
        while self.is_running and not CONFIG.get("emergency_stop_flag", False):
            try:
                # Запуск WebSocket соединения (если еще не запущено)
                if ws_task is None or ws_task.done():
                    logger.info("[Hedging] Запуск WebSocket соединения...")
                    ws_task = asyncio.create_task(self.hyper_ws.run_forever())
                    # Даем время на подключение
                    await self._sleep_with_watchdog(2)
                
                # НОВОЕ: Запуск heartbeat в фоне
                if hasattr(self, 'heartbeat') and not self.heartbeat.running:
                    async def get_current_metrics():
                        """Callback для получения текущих метрик для heartbeat"""
                        try:
                            lp_positions = self.lp_manager.find_existing_positions(force_refresh=False)
                            current_equity = self.state.total_equity if hasattr(self.state, 'total_equity') else 1000.0
                            short_position = abs(self.state.short_position) if hasattr(self.state, 'short_position') else 0.0
                            pool_price = self.v3feed.fetch_once() if self.v3feed else 0.0
                            
                            return {
                                'active_positions': len(lp_positions),
                                'equity_usdc': current_equity,
                                'short_position_aster': short_position,
                                'pool_price': pool_price
                            }
                        except:
                            return {}
                    
                    self.heartbeat.start(metrics_callback=get_current_metrics)
                    logger.info("[Heartbeat] Heartbeat запущен в фоне")
                
                # Основной цикл торговли
                while self.is_running and not CONFIG.get("emergency_stop_flag", False):
                    try:
                        cycle += 1
                        self.performance_monitor.record_cycle_start()
                        
                        # НОВОЕ: Watchdog reset - сброс таймера при каждом цикле
                        if hasattr(self, 'watchdog'):
                            self.watchdog.reset()
                        
                        # НОВОЕ: Heartbeat activity - отметка активности
                        if hasattr(self, 'heartbeat'):
                            self.heartbeat.mark_activity()
                        
                        health_ok, health_status = await self.health_check()
                        if not health_ok:
                            logger.warning(f"Health check failed (status: {health_status}), retrying in 10s (using cache if available)")
                            await self._sleep_with_watchdog(10)  # Уменьшено с 30 до 10 секунд
                            continue
                        
                        # НОВОЕ: BOOTSTRAP MODE - Проверка и обновление статуса
                        from config import is_bootstrap_mode
                        was_bootstrap = self.state.bootstrap_active
                        self.state.bootstrap_active = is_bootstrap_mode(self.state, self.profile_manager, CONFIG)
                        
                        # Если bootstrap только что завершился (профиль появился)
                        if was_bootstrap and not self.state.bootstrap_active:
                            self.state.bootstrap_exited_ts = time.time()
                            active_profile = self.profile_manager.get_active_profile() if self.profile_manager else None
                            profile_id = active_profile.profile_id if active_profile else "unknown"
                            profile_version = active_profile.version if active_profile else "unknown"
                            logger.info("=" * 80)
                            logger.info("✅ BOOTSTRAP MODE ЗАВЕРШЕН")
                            logger.info("=" * 80)
                            logger.info(f"[Bootstrap] Deployed профиль обнаружен: id={profile_id}, version={profile_version}")
                            logger.info("[Bootstrap] Торговля РАЗРЕШЕНА начиная со следующего цикла")
                            logger.info("=" * 80)
                        
                        # Логирование статуса bootstrap (периодически)
                        if self.state.bootstrap_active:
                            current_time = time.time()
                            log_interval = CONFIG.get("bootstrap_log_interval_sec", 300)
                            if current_time - (self.state.bootstrap_last_status_log_ts or 0) >= log_interval:
                                self._log_bootstrap_status()
                                self.state.bootstrap_last_status_log_ts = current_time
                        
                        # Вывод начальных метрик при первом цикле
                        if cycle == 1:
                            # Загружаем и показываем сводку по истории (если есть)
                            try:
                                summary = self.metrics_history.get_metrics_summary()
                                if summary.get("total_records", 0) > 0:
                                    logger.info("=" * 80)
                                    logger.info("📊 ИСТОРИЯ МЕТРИК (из предыдущих запусков):")
                                    logger.info(f"   Всего записей: {summary['total_records']}")
                                    logger.info(f"   Первая запись: {summary.get('first_record_time', 'N/A')}")
                                    logger.info(f"   Последняя запись: {summary.get('last_record_time', 'N/A')}")
                                    logger.info(f"   Начальный капитал: ${summary.get('initial_equity', 0):.2f} USDC")
                                    logger.info(f"   Текущий капитал: ${summary.get('current_equity', 0):.2f} USDC")
                                    logger.info(f"   Общий PnL: ${summary.get('total_pnl', 0):.2f} USDC ({summary.get('roi_pct', 0):.2f}%)")
                                    logger.info(f"   Максимальный капитал: ${summary.get('max_equity', 0):.2f} USDC")
                                    logger.info(f"   Минимальный капитал: ${summary.get('min_equity', 0):.2f} USDC")
                                    logger.info(f"   Время работы: {summary.get('hours_worked', 0):.1f} часов")
                                    status_hist = "✅ ПРИБЫЛЬНО" if summary.get('is_profitable', False) else "❌ УБЫТОЧНО"
                                    logger.info(f"   Статус: {status_hist}")
                                    
                                    # Показываем тренд за последние 7 дней
                                    trend = self.metrics_history.get_profitability_trend(days=7)
                                    if "trend" in trend:
                                        logger.info(f"   Тренд (7 дней): {trend.get('trend', 'N/A')}, "
                                                  f"средний PnL: ${trend.get('avg_pnl', 0):.2f}, "
                                                  f"прибыльность: {trend.get('profitability_pct', 0):.1f}%")
                                    logger.info("=" * 80)
                            except Exception as hist_error:
                                logger.warning(f"[MetricsHistory] Ошибка загрузки истории: {hist_error}")
                            
                            # Получаем начальные цены для вывода
                            initial_pool_price = self.v3feed.fetch_once()
                            initial_hyper_price = self.hyper_ws.midPx if self.hyper_ws.midPx else (initial_pool_price or 0.7)
                            initial_delta = 0.0  # В начале дельта = 0
                            if initial_pool_price:
                                await self.log_trading_state(0, initial_pool_price, initial_hyper_price, initial_delta, health_status)
                            logger.info("=" * 80)
                            logger.info("🚀 БОТ ЗАПУЩЕН - Начальные метрики выше")
                            logger.info("=" * 80)
                        
                        # Получаем статус деградации для приоритизации операций
                        is_degraded = health_status in ["DEGRADED", "UNHEALTHY"]

                        pool_price = self.v3feed.fetch_once()
                        hyper_mid = self.hyper_ws.midPx
                        
                        # ОПТИМИЗАЦИЯ: Регулярная проверка дельты каждый цикл + быстрая реакция на изменение цены
                        if pool_price and pool_price > 0:
                            # Проверяем изменение цены для быстрой реакции
                            price_changed = False
                            if self.last_hedge_price > 0:
                                if self.last_hedge_price > 0 and math.isfinite(self.last_hedge_price) and math.isfinite(pool_price):
                                    price_change_pct = abs((pool_price - self.last_hedge_price) / self.last_hedge_price * 100)
                                    if not math.isfinite(price_change_pct):
                                        price_change_pct = 0.0
                                else:
                                    price_change_pct = 0.0
                                # ОПТИМИЗАЦИЯ: Уменьшен порог с 0.5% до 0.2% для более быстрой реакции
                                if price_change_pct > 0.2:  # Если цена изменилась > 0.2%
                                    logger.info(f"[Hedge] Цена изменилась на {price_change_pct:.2f}% ({self.last_hedge_price:.6f} → {pool_price:.6f}), "
                                              f"пересчитываем хедж...")
                                    price_changed = True
                                    self.last_hedge_price = pool_price
                                    self.last_hedge_price_time = time.time()
                            else:
                                # Первая инициализация
                                self.last_hedge_price = pool_price
                                self.last_hedge_price_time = time.time()
                                price_changed = True
                            
                            # КРИТИЧЕСКОЕ: Регулярная проверка дельты каждый цикл (независимо от изменения цены)
                            # Это гарантирует, что ребалансировка происходит своевременно
                            hedge_check_interval = CONFIG.get("hedge_check_interval_sec", 1)  # 1 секунда
                            current_time = time.time()
                            time_since_last_hedge_check = current_time - (getattr(self, '_last_hedge_check_time', 0) or 0)
                            
                            # Проверяем дельту если:
                            # 1. Цена изменилась > 0.2% (быстрая реакция)
                            # 2. Прошло >= hedge_check_interval секунд с последней проверки (регулярная проверка)
                            should_check_hedge = price_changed or (time_since_last_hedge_check >= hedge_check_interval)
                            
                            if should_check_hedge:
                                # Пересчитываем хедж
                                delta = await self.calculate_hedge_delta(pool_price)
                                
                                # КРИТИЧЕСКОЕ: Синхронизируем позицию перед проверкой избытка
                                try:
                                    real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                                    real_short = 0.0
                                    for pos in real_positions:
                                        pos_size = pos.get("size", 0)
                                        if pos_size < 0:  # Шорт позиция
                                            real_short += abs(pos_size)
                                    
                                    if abs(real_short - abs(self.state.short_position)) > 0.1:
                                        logger.warning(f"[Delta Check] ⚠️ Синхронизация: State={abs(self.state.short_position):.2f}, Real={real_short:.2f}")
                                        self.state.short_position = -real_short if real_short > 0 else 0.0
                                except Exception as sync_err:
                                    logger.warning(f"[Delta Check] Ошибка синхронизации позиции: {sync_err}")
                                
                                # Получаем текущие значения для логирования
                                lp_aster = self.state.lp_aster_exposure if hasattr(self.state, 'lp_aster_exposure') else 0.0
                                current_short = abs(self.state.short_position) if hasattr(self.state, 'short_position') else 0.0
                                
                                # Логируем дельту каждый цикл для мониторинга
                                if cycle % 1 == 0:  # Каждый цикл
                                    logger.info(f"[Delta Check] 🔍 Cycle {cycle}: LP={lp_aster:.2f} ASTER, Short={current_short:.2f} ASTER, "
                                              f"Delta={delta:.4f}, Pool Price={pool_price:.6f}, Hyper Price={hyper_mid or 0:.6f}")
                                
                                # НОВАЯ АРХИТЕКТУРА: Всегда используем DecisionEngine для ребалансировки
                                # DecisionEngine сам решает, нужна ли ребалансировка на основе IL, Gamma, Delta, Risk Cost
                                current_price = hyper_mid or pool_price
                                if current_price <= 0:
                                    logger.warning(f"[Delta Check] Некорректная цена: {current_price}, пропускаем проверку")
                                    self._last_hedge_check_time = current_time
                                    continue
                                
                                # Логируем дельту каждый цикл для мониторинга
                                current_lp_usdt = lp_aster * current_price
                                current_hedge_usdt = current_short * current_price
                                delta_aster = lp_aster - current_short
                                delta_drift_usdt = abs(delta_aster * current_price)
                                logger.info(f"[Delta Check] LP: {lp_aster:.2f} ASTER (${current_lp_usdt:.2f}), "
                                          f"Short: {current_short:.2f} ASTER (${current_hedge_usdt:.2f}), "
                                          f"Delta drift: ${delta_drift_usdt:.2f}")
                                
                                # НОВОЕ: BOOTSTRAP MODE - Пропускаем торговые решения
                                if self.state.bootstrap_active:
                                    logger.debug("[Bootstrap] 🔒 Торговые решения пропущены в bootstrap режиме")
                                else:
                                    # Вызываем DecisionEngine для принятия решения о ребалансировке
                                    await self.check_rebalance_v2(pool_price, pool_price, hyper_mid)
                                
                                # Обновляем время последней проверки
                                self._last_hedge_check_time = current_time
                        
                        # НОВОЕ: Adaptive Capital Manager - пересчет параметров каждые 24 часа
                        current_time_for_recalc = time.time()
                        if not hasattr(self, '_last_recalc_time'):
                            self._last_recalc_time = 0.0
                        
                        if current_time_for_recalc - self._last_recalc_time >= 86400:  # 24 часа = 86400 секунд
                            try:
                                current_capital = self.state.total_equity if hasattr(self.state, 'total_equity') else 1000.0
                                current_time = time.time()
                                
                                # Получаем текущую волатильность для проверки
                                volatility = 0.05  # Fallback
                                atr_pct = 0.05  # Fallback
                                try:
                                    if hasattr(self.v3feed, 'price_history') and len(self.v3feed.price_history) >= 14:
                                        atr_pct = self.delta_calculator.calculate_atr(
                                            self.v3feed.price_history[-20:],
                                            period=14,
                                            days=7
                                        )
                                        volatility = self.delta_calculator.calculate_realized_volatility(
                                            [(time.time() - (len(self.v3feed.price_history) - i) * 60, p) 
                                             for i, p in enumerate(self.v3feed.price_history[-20:])],
                                            days=7
                                        )
                                except:
                                    pass
                                
                                # Проверяем, нужно ли пересчитать параметры
                                if self.adaptive_capital_manager.should_recalculate(
                                    current_capital=current_capital,
                                    current_time=current_time,
                                    volatility=volatility,
                                    atr_change_pct=None  # TODO: отслеживать изменение ATR
                                ):
                                    logger.info(f"[AdaptiveCapital] Пересчет параметров для капитала ${current_capital:.0f}")
                                    
                                    # Получаем funding rate для корректировки
                                    funding_rate = 0.0
                                    if hasattr(self.hyper_ws, 'funding8h') and self.hyper_ws.funding8h is not None:
                                        funding_rate = self.hyper_ws.funding8h
                                    
                                    # Получаем новые параметры
                                    new_params = self.adaptive_capital_manager.get_current_params(
                                        capital=current_capital,
                                        volatility=volatility,
                                        funding_rate=funding_rate,
                                        atr_pct=atr_pct
                                    )
                                    
                                    # Обновляем funding_adaptive_hedger с новым капиталом
                                    self.funding_adaptive_hedger.capital = current_capital
                                    self.funding_adaptive_hedger.base_hedge_ratio = new_params.hedge_ratio
                                    
                                    # Обновляем время последнего пересчета
                                    self.adaptive_capital_manager.update_recalc_time(current_time)
                                    self._last_recalc_time = current_time_for_recalc  # Обновляем локальное время
                                    
                                    logger.info(
                                        f"[AdaptiveCapital] ✅ Параметры обновлены: "
                                        f"Tier {new_params.tier}, hedge={new_params.hedge_ratio:.1%}, "
                                        f"leverage={new_params.max_leverage:.2f}x, "
                                        f"threshold=${new_params.threshold_usdt:.0f}, "
                                        f"range={new_params.lp_range_pct:.1%}"
                                    )
                            except Exception as cap_error:
                                logger.debug(f"[AdaptiveCapital] Ошибка пересчета параметров: {cap_error}")
                        
                        # ОПТИМИЗАЦИЯ 6: Мониторинг IL в реальном времени
                        if pool_price and pool_price > 0:
                            self.monitor_il_realtime(pool_price)
                        
                        # КРИТИЧЕСКАЯ ОПТИМИЗАЦИЯ: Мониторинг gamma риска каждые 5 минут
                        if cycle % 30 == 0:  # Каждые 30 циклов (~5 минут при интервале 10 секунд)
                            try:
                                await self.monitor_gamma_risk()
                            except Exception as gamma_error:
                                logger.debug(f"[GammaMonitor] Ошибка мониторинга gamma: {gamma_error}")
                        
                        # НОВОЕ: Мониторинг риска ликвидации каждые 30 минут
                        if cycle % 180 == 0 and pool_price:  # Каждые 180 циклов (~30 минут)
                            try:
                                # Получаем текущую позицию на Hyperliquid
                                real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                                if real_positions and len(real_positions) > 0:
                                    position = real_positions[0]
                                    liquidation_price = float(position.get("liquidationPx", 0))
                                    position_size_usdc = float(position.get("notional", 0))
                                    leverage = float(position.get("leverage", 1.0))
                                    
                                    if liquidation_price > 0 and pool_price:
                                        # Получаем текущую волатильность
                                        volatility = 0.05  # Fallback
                                        try:
                                            if hasattr(self.v3feed, 'price_history') and len(self.v3feed.price_history) >= 14:
                                                volatility = self.delta_calculator.calculate_realized_volatility(
                                                    [(time.time() - (len(self.v3feed.price_history) - i) * 60, p) 
                                                     for i, p in enumerate(self.v3feed.price_history[-20:])],
                                                    days=7
                                                )
                                        except:
                                            pass
                                        
                                        # Симулируем риск ликвидации
                                        risk_metrics = self.liquidation_simulator.calculate_liquidation_probability(
                                            current_price=pool_price,
                                            liquidation_price=liquidation_price,
                                            position_size_usdc=position_size_usdc,
                                            leverage=leverage,
                                            volatility=volatility,
                                            is_short=True
                                        )
                                        
                                        logger.info(
                                            f"[LiquidationMonitor] Probability: {risk_metrics.liquidation_probability:.2%}, "
                                            f"Distance: {risk_metrics.current_distance_to_liq:.1%}, "
                                            f"VaR 99%: ${risk_metrics.var_99_price:.4f}, "
                                            f"Recommendation: {risk_metrics.recommendation}"
                                        )
                                        
                                        # Критическое действие при высокой вероятности ликвидации
                                        if risk_metrics.liquidation_probability > 0.15:
                                            logger.critical(
                                                f"[LiquidationMonitor] 🔴 CRITICAL: Liquidation probability {risk_metrics.liquidation_probability:.2%} > 15%! "
                                                f"Reducing hedge position..."
                                            )
                                            # Интегрировано с emergency_downscaler
                                            try:
                                                current_short = abs(position.get("size", 0))
                                                if current_short > 0.1:  # Минимальный размер позиции
                                                    deleveraging_result = await self.emergency_downscaler.trigger_deleveraging(
                                                        current_position_size=current_short,
                                                        target_reduction_pct=0.25,  # Сократить на 25%
                                                        reason=f"Liquidation probability {risk_metrics.liquidation_probability:.2%} > 15%",
                                                        hyper_api=self.hyper_api,
                                                        pool_price=pool_price,
                                                        realistic_execution=self.realistic_execution  # НОВОЕ: передаем executor
                                                    )
                                                    if deleveraging_result.get('status') == 'success':
                                                        logger.info(
                                                            f"[EmergencyDownscaler] ✅ Deleveraging успешно: "
                                                            f"Reduced by {deleveraging_result.get('reduction_pct', 0):.0%}"
                                                        )
                                            except Exception as deleveraging_error:
                                                logger.error(
                                                    f"[EmergencyDownscaler] Ошибка deleveraging: {deleveraging_error}",
                                                    exc_info=True
                                                )
                                        
                                        elif risk_metrics.liquidation_probability > 0.10:
                                            logger.warning(
                                                f"[LiquidationMonitor] ⚠️ WARNING: Liquidation probability {risk_metrics.liquidation_probability:.2%} > 10%. "
                                                f"Consider reducing position."
                                            )
                                            
                            except Exception as liq_error:
                                logger.debug(f"[LiquidationMonitor] Ошибка мониторинга ликвидации: {liq_error}")
                        
                        # НОВОЕ: VaR/CVaR Limits проверка каждые 60 минут
                        if cycle % 360 == 0 and pool_price:  # Каждые 360 циклов (~60 минут)
                            try:
                                # Получаем текущую волатильность
                                volatility = 0.05  # Fallback
                                try:
                                    if hasattr(self.v3feed, 'price_history') and len(self.v3feed.price_history) >= 14:
                                        volatility = self.delta_calculator.calculate_realized_volatility(
                                            [(time.time() - (len(self.v3feed.price_history) - i) * 60, p) 
                                             for i, p in enumerate(self.v3feed.price_history[-20:])],
                                            days=7
                                        )
                                except:
                                    pass
                                
                                # Симулируем price paths для расчета VaR
                                price_paths = self.liquidation_simulator.simulate_price_paths(
                                    current_price=pool_price,
                                    volatility=volatility,
                                    drift=0.0
                                )
                                
                                # Упрощенный portfolio value calculation
                                current_equity = self.state.total_equity if hasattr(self.state, 'total_equity') else 1000.0
                                portfolio_paths = [[p * (current_equity / pool_price) for p in path] for path in price_paths] if pool_price > 0 and math.isfinite(pool_price) and math.isfinite(current_equity) else price_paths
                                
                                # Получаем liquidation price
                                liquidation_price = None
                                try:
                                    real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                                    if real_positions and len(real_positions) > 0:
                                        liquidation_price = float(real_positions[0].get("liquidationPx", 0))
                                except:
                                    pass
                                
                                # Проверяем risk limits
                                risk_check = self.risk_limit_enforcer.check_risk_limits(
                                    portfolio_value_paths=portfolio_paths,
                                    current_equity=current_equity,
                                    liquidation_simulator=self.liquidation_simulator,
                                    current_price=pool_price,
                                    liquidation_price=liquidation_price,
                                    volatility=volatility
                                )
                                
                                if risk_check['action'] != 'NORMAL':
                                    logger.warning(
                                        f"[RiskLimits] ⚠️ {risk_check['action']}: {risk_check['reason']}. "
                                        f"Target reduction: {risk_check['target_reduction_pct']:.0%}"
                                    )
                                    
                                    if risk_check['action'] == 'EMERGENCY_DELEVERAGE':
                                        logger.critical(
                                            f"[RiskLimits] 🔴 EMERGENCY DELEVERAGE required: {risk_check['reason']}"
                                        )
                                        # Интегрировано с emergency_downscaler
                                        try:
                                            real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                                            if real_positions and len(real_positions) > 0:
                                                current_short = abs(real_positions[0].get("size", 0))
                                                if current_short > 0.1:  # Минимальный размер позиции
                                                    deleveraging_result = await self.emergency_downscaler.trigger_deleveraging(
                                                        current_position_size=current_short,
                                                        target_reduction_pct=risk_check.get('target_reduction_pct', 0.25),
                                                        reason=f"VaR/CVaR limit exceeded: {risk_check['reason']}",
                                                        hyper_api=self.hyper_api,
                                                        pool_price=pool_price,
                                                        realistic_execution=self.realistic_execution  # НОВОЕ: передаем executor
                                                    )
                                                    if deleveraging_result.get('status') == 'success':
                                                        logger.info(
                                                            f"[EmergencyDownscaler] ✅ Deleveraging успешно: "
                                                            f"Reduced by {deleveraging_result.get('reduction_pct', 0):.0%}"
                                                        )
                                        except Exception as deleveraging_error:
                                            logger.error(
                                                f"[EmergencyDownscaler] Ошибка deleveraging: {deleveraging_error}",
                                                exc_info=True
                                            )
                                else:
                                    logger.debug(
                                        f"[RiskLimits] ✅ All risk limits within acceptable range: "
                                        f"VaR 95%: ${risk_check['metrics'].var_95:.2f}, "
                                        f"CVaR 95%: ${risk_check['metrics'].cvar_95:.2f}"
                                    )
                                    
                            except Exception as var_error:
                                logger.debug(f"[RiskLimits] Ошибка проверки VaR limits: {var_error}")
                        
                        # НОВОЕ: Regime Detection каждые 15 минут
                        if cycle % 90 == 0 and pool_price:  # Каждые 90 циклов (~15 минут)
                            try:
                                # Обновляем историю цен в regime_detector
                                if hasattr(self.v3feed, 'price_history') and len(self.v3feed.price_history) >= 14:
                                    for price in self.v3feed.price_history[-20:]:
                                        self.regime_detector.update_price(price)
                                
                                # Определяем текущий режим
                                regime_metrics = self.regime_detector.detect_regime(pool_price)
                                
                                logger.info(
                                    f"[RegimeDetector] Regime: {regime_metrics.regime}, "
                                    f"Direction: {regime_metrics.direction}, "
                                    f"ADX: {regime_metrics.adx_value:.1f}, "
                                    f"Strength: {regime_metrics.strength:.2f}, "
                                    f"BB width: {regime_metrics.bb_width:.2%}"
                                )
                                
                                # Адаптация стратегии на основе режима (информационное логирование)
                                if regime_metrics.regime == 'range':
                                    logger.info("[RegimeDetector] Range mode detected: используем консервативные параметры")
                                
                                elif regime_metrics.regime == 'trend':
                                    logger.info(f"[RegimeDetector] Trend mode ({regime_metrics.direction}) detected: используем агрессивные параметры")
                                
                                elif regime_metrics.regime in ['breakout_pending', 'breakout_bullish', 'breakout_bearish']:
                                    logger.warning(
                                        f"[RegimeDetector] ⚠️ Breakout mode ({regime_metrics.regime}) detected: "
                                        f"расширяем LP диапазон, увеличиваем hedge"
                                    )
                                
                                logger.debug(f"[RegimeDetector] Recommendation: {regime_metrics.recommendation}")
                                
                            except Exception as regime_error:
                                logger.debug(f"[RegimeDetector] Ошибка детекции режима: {regime_error}")
                        
                        # НОВОЕ: Сохранение state с версионированием каждые 30 минут
                        if cycle % 180 == 0:  # Каждые 180 циклов (~30 минут)
                            try:
                                # PHASE 1: Сохраняем полное состояние TradingState (включая profit-first и anti-churn)
                                state_data = self.state.to_dict()
                                # Добавляем дополнительные поля бота
                                state_data['last_hedge_price'] = self.last_hedge_price if hasattr(self, 'last_hedge_price') else 0.0
                                state_data['snapshot_timestamp'] = time.time()
                                
                                state_file = self.state_manager.save_state(state_data)
                                logger.debug(
                                    f"[StateManager] State сохранен: {state_file.name}, "
                                    f"version={state_file.stem.split('_v')[1].split('_')[0] if '_v' in state_file.stem else 'unknown'}, "
                                    f"profit_first_mult={self.state.profit_first_final_multiplier:.3f}, "
                                    f"last_switch={self.state.last_switch_timestamp}, "
                                    f"migration_stage={self.state.migration_context.get('stage') if self.state.migration_context else None}"
                                )
                            except Exception as state_error:
                                logger.warning(f"[StateManager] Ошибка сохранения state: {state_error}", exc_info=True)
                        
                        # ===== OPTIMIZER TRIGGER ENGINE (SEPARATE PROCESS) =====
                        # Проверяем триггеры оптимизации каждые 60 циклов (~10 минут при интервале 10 сек)
                        if cycle % 60 == 0 and self.optimizer_trigger_engine is not None:
                            try:
                                # Получаем активный профиль
                                active_profile_id = None
                                active_chain = None
                                active_pool = None
                                active_hedge = None
                                
                                if self.profile_manager:
                                    active_profile = self.profile_manager.get_active_profile()
                                    if active_profile:
                                        active_profile_id = active_profile.profile_id
                                        active_chain = active_profile.chain
                                        active_pool = active_profile.pool_address
                                        active_hedge = active_profile.hedge_instrument
                                
                                # Формируем metrics snapshot для контекста
                                metrics_snapshot = {}
                                
                                # Режим рынка
                                if hasattr(self, 'regime_detector') and pool_price:
                                    try:
                                        regime_metrics = self.regime_detector.detect_regime(pool_price)
                                        metrics_snapshot['regime'] = regime_metrics.regime.upper()
                                        metrics_snapshot['regime_duration_sec'] = getattr(regime_metrics, 'duration_sec', 0)
                                    except Exception:
                                        pass
                                
                                # Проверяем изменение режима
                                current_regime = metrics_snapshot.get('regime', 'NORMAL')
                                if self.state.last_regime and current_regime != self.state.last_regime:
                                    self.state.regime_changed_timestamp = time.time()
                                    logger.info(f"[OptimizerTrigger] Режим изменился: {self.state.last_regime} -> {current_regime}")
                                
                                self.state.last_regime = current_regime
                                
                                # Получаем FSM state для universe_empty проверки
                                fsm_state = None
                                if hasattr(self, 'strategy_controller'):
                                    try:
                                        fsm_state = self.strategy_controller.current_state.name if self.strategy_controller.current_state else None
                                    except:
                                        pass
                                
                                # Проверяем триггеры
                                # НОВОЕ: В bootstrap режиме принудительно проверяем UNIVERSE_EMPTY триггер
                                # (игнорируя cooldown) для создания профиля
                                force_universe_empty = self.state.bootstrap_active and CONFIG.get("bootstrap_emit_optimizer_job", True)
                                
                                decision = self.optimizer_trigger_engine.should_trigger_optimization(
                                    metrics_snapshot=metrics_snapshot,
                                    profile_manager=self.profile_manager if hasattr(self, 'profile_manager') else None,
                                    universe_builder=self.universe_builder if hasattr(self, 'universe_builder') else None,
                                    fsm_state=fsm_state,
                                    force_universe_empty=force_universe_empty  # КРИТИЧЕСКОЕ: Передаем force_universe_empty
                                )
                                
                                if decision.should_run:
                                    # Эмитируем job
                                    job_id = self.optimizer_trigger_engine.emit_optimizer_job(
                                        decision=decision,
                                        metrics_snapshot=metrics_snapshot,
                                        active_profile_id=active_profile_id,
                                        active_chain=active_chain,
                                        active_pool=active_pool,
                                        active_hedge=active_hedge
                                    )
                                    
                                    if job_id:
                                        # Обновляем state после эмиссии job
                                        trigger_type = decision.details.get('trigger_type', 'unknown')
                                        self.optimizer_trigger_engine.update_state_after_job_emission(job_id, trigger_type=trigger_type)
                                        logger.info(
                                            f"[OptimizerTrigger] ✅ Job создан: {job_id}, "
                                            f"reason={decision.reason}, trigger_type={decision.details.get('trigger_type', 'unknown')}"
                                        )
                                    else:
                                        logger.warning(f"[OptimizerTrigger] ⚠️ Не удалось создать job: {decision.reason}")
                                else:
                                    # Логируем INFO информацию периодически (каждые 30 минут) с полной диагностикой
                                    if cycle % 180 == 0:
                                        # Проверяем наличие cache
                                        cache_exists = False
                                        try:
                                            from universe.discovery.cache import DiscoveryCache
                                            from config import get_research_dir
                                            cache_dir = get_research_dir() / "universe_cache"
                                            cache = DiscoveryCache(
                                                cache_dir=cache_dir,
                                                source="pancakeswap_v3",
                                                chain="BSC"
                                            )
                                            cache_exists = cache.has_any_cache()
                                        except:
                                            pass
                                        
                                        logger.info(
                                            f"[OptimizerTrigger] Job не создан: reason={decision.reason}, "
                                            f"cooldown_remaining={decision.cooldown_remaining_sec/60:.1f} мин, "
                                            f"last_run_ts={decision.details.get('last_optimizer_run_ts', 'N/A')}, "
                                            f"profiles_count={len(self.profile_manager.list_profiles()) if self.profile_manager else 0}, "
                                            f"cache_exists={cache_exists}, "
                                            f"fsm_state={fsm_state}"
                                        )
                            except Exception as trigger_error:
                                logger.warning(f"[OptimizerTrigger] Ошибка проверки триггеров: {trigger_error}", exc_info=True)
                        # ===== END OPTIMIZER TRIGGER ENGINE =====
                        
                        # PHASE 3: Запись метрик в ledger для Walk-Forward evaluation (по таймеру)
                        # Используем таймер вместо cycle % N для гарантированной записи
                        if not hasattr(self, '_last_ledger_write_ts'):
                            self._last_ledger_write_ts = 0.0
                        
                        ledger_write_interval = CONFIG.get("ledger", {}).get("write_interval_sec", 300)  # 5 минут default
                        if (time.time() - self._last_ledger_write_ts) >= ledger_write_interval and self.metrics_ledger is not None:
                            try:
                                # Определяем candidate_id
                                candidate_id = "system"
                                if self.profile_manager:
                                    active_profile = self.profile_manager.get_active_profile()
                                    if active_profile and active_profile.pool_address:
                                        candidate_id = active_profile.pool_address
                                elif hasattr(self.state, 'current_candidate_id') and self.state.current_candidate_id:
                                    candidate_id = self.state.current_candidate_id
                                
                                # Записываем метрики
                                from metrics_ledger import MetricsLedgerRecord
                                from datetime import datetime, timezone
                                
                                # Получаем текущие метрики
                                fees = self.lp_manager.get_uncollected_fees(force_refresh=False) if hasattr(self, 'lp_manager') else {}
                                fees_usd = fees.get('total_usd', 0.0)
                                
                                # Упрощенные метрики (можно расширить при наличии более детальных трекеров)
                                il_usd = self.state.impermanent_loss if hasattr(self.state, 'impermanent_loss') else 0.0
                                capital_usd = self.state.total_equity if hasattr(self.state, 'total_equity') and self.state.total_equity > 0 else 1000.0
                                
                                # Записываем в ledger (candidate_id уже определен выше)
                                record = MetricsLedgerRecord(
                                    timestamp_utc=datetime.now(timezone.utc).isoformat(),
                                    candidate_id=candidate_id,  # Используем определенный выше candidate_id
                                    fees_usd=fees_usd,
                                    il_usd=il_usd,
                                    hedge_pnl_usd=0.0,  # TODO: получать из hedge tracker
                                    funding_usd=0.0,  # TODO: получать из funding tracker
                                    gas_slippage_usd=0.0,  # TODO: получать из cost tracker
                                    rebalance_cost_usd=0.0,  # TODO: получать из rebalance tracker
                                    rebalance_count=0,  # TODO: получать из decision engine
                                    net_pnl_usd=fees_usd - abs(il_usd),  # Упрощенный расчет
                                    capital_usd=capital_usd
                                )
                                
                                self.metrics_ledger.write_record(record)
                                self._last_ledger_write_ts = time.time()  # Обновляем timestamp
                                logger.debug(f"[MetricsLedger] Записана метрика для candidate={candidate_id}")
                            except Exception as ledger_error:
                                # Rate-limited логирование ошибок
                                if not hasattr(self, '_last_ledger_error_log_ts'):
                                    self._last_ledger_error_log_ts = 0.0
                                if time.time() - self._last_ledger_error_log_ts >= 3600:  # Раз в час
                                    logger.warning(f"[MetricsLedger] Ошибка записи в ledger: {ledger_error}")
                                    self._last_ledger_error_log_ts = time.time()
                        
                        # НОВОЕ: Profitability Metrics (Sharpe, Sortino) расчет каждые 24 часа
                        if cycle % 8640 == 0:  # Каждые 8640 циклов (~24 часа при интервале 10 секунд)
                            try:
                                # Получаем историю daily returns из metrics_history
                                if hasattr(self, 'metrics_history'):
                                    recent_metrics = self.metrics_history.get_recent_metrics(days=30)
                                    if len(recent_metrics) >= 7:  # Минимум 7 дней
                                        daily_returns = []
                                        equity_curve = []
                                        
                                        for metric in recent_metrics:
                                            if 'equity' in metric:
                                                equity_curve.append(metric['equity'])
                                            if 'daily_return' in metric:
                                                daily_returns.append(metric['daily_return'])
                                        
                                        if daily_returns and len(equity_curve) >= 2:
                                            # Рассчитываем risk-adjusted метрики
                                            risk_metrics = self.profitability_metrics_calc.calculate_risk_adjusted_metrics(
                                                returns=daily_returns,
                                                equity_curve=equity_curve,
                                                period_days=365
                                            )
                                            
                                            logger.info(
                                                f"[ProfitabilityMetrics] Risk-adjusted metrics: "
                                                f"Sharpe={risk_metrics.sharpe_ratio:.2f}, "
                                                f"Sortino={risk_metrics.sortino_ratio:.2f}, "
                                                f"Calmar={risk_metrics.calmar_ratio:.2f}, "
                                                f"Max DD={risk_metrics.max_drawdown:.2%}, "
                                                f"DD Duration={risk_metrics.max_drawdown_duration} days"
                                            )
                                            
                                            # Сохраняем в metrics_history
                                            if hasattr(self, 'metrics_history'):
                                                self.metrics_history.save_metric({
                                                    'timestamp': time.time(),
                                                    'sharpe_ratio': risk_metrics.sharpe_ratio,
                                                    'sortino_ratio': risk_metrics.sortino_ratio,
                                                    'calmar_ratio': risk_metrics.calmar_ratio,
                                                    'max_drawdown': risk_metrics.max_drawdown,
                                                    'max_drawdown_duration': risk_metrics.max_drawdown_duration
                                                })
                                                
                            except Exception as metrics_error:
                                logger.debug(f"[ProfitabilityMetrics] Ошибка расчета метрик: {metrics_error}")
                        
                        # НОВОЕ: Обновление unrealized PnL в daily_tracker
                        if cycle % 60 == 0 and pool_price:  # Каждые 60 циклов (~10 минут)
                            try:
                                # Рассчитываем текущий unrealized IL
                                lp_positions = self.lp_manager.find_existing_positions(force_refresh=False)
                                if lp_positions and hasattr(self, 'profitability_calculator'):
                                    active_position = max(lp_positions, key=lambda p: p.liquidity)
                                    if active_position.liquidity > 0:
                                        # Упрощенный расчет unrealized IL (в реальности нужен более точный)
                                        current_aster = active_position.token0_amount if self.lp_manager.is_aster_token0 else active_position.token1_amount
                                        current_usdt = active_position.token1_amount if self.lp_manager.is_aster_token0 else active_position.token0_amount
                                        
                                        if hasattr(self.profitability_calculator, 'initial_aster_amount') and self.profitability_calculator.initial_aster_amount > 0:
                                            il_usd, il_pct = self.profitability_calculator.calculate_impermanent_loss(
                                                initial_price=self.profitability_calculator.initial_price,
                                                current_price=pool_price,
                                                initial_aster=self.profitability_calculator.initial_aster_amount,
                                                initial_usdt=self.profitability_calculator.initial_usdt_amount,
                                                current_aster=current_aster,
                                                current_usdt=current_usdt
                                            )
                                            
                                            # Unrealized hedge PnL (упрощенный расчет)
                                            unrealized_hedge_pnl = 0.0
                                            try:
                                                real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                                                if real_positions and len(real_positions) > 0 and self.profitability_calculator.initial_price > 0:
                                                    # PnL от изменения цены для short позиции
                                                    short_size = abs(real_positions[0].get("size", 0))
                                                    if short_size > 0:
                                                        if self.profitability_calculator.initial_price > 0 and math.isfinite(self.profitability_calculator.initial_price) and math.isfinite(pool_price):
                                                            price_change_pct = (pool_price - self.profitability_calculator.initial_price) / self.profitability_calculator.initial_price
                                                            if not math.isfinite(price_change_pct):
                                                                price_change_pct = 0.0
                                                        else:
                                                            price_change_pct = 0.0
                                                        unrealized_hedge_pnl = -short_size * pool_price * price_change_pct  # Short = profit при падении
                                            except:
                                                pass
                                            
                                            # Обновляем unrealized PnL в daily_tracker
                                            if hasattr(self, 'daily_tracker'):
                                                self.daily_tracker.update_unrealized_pnl(
                                                    unrealized_il_usd=il_usd,
                                                    unrealized_hedge_pnl_usd=unrealized_hedge_pnl
                                                )
                                                
                            except Exception as pnl_error:
                                logger.debug(f"[PnLSplit] Ошибка обновления unrealized PnL: {pnl_error}")
                        
                        # ОПТИМИЗАЦИЯ: LP Range Health Monitor каждые 10 минут
                        if cycle % 60 == 0 and pool_price:  # Каждые 60 циклов (~10 минут)
                            try:
                                positions = self.lp_manager.get_positions(force_refresh=False)
                                if positions and len(positions) > 0:
                                    position = positions[0]
                                    # Получаем uncollected fees
                                    fees = self.lp_manager.get_uncollected_fees(force_refresh=False)
                                    uncollected_fees_usd = fees.get('total_usd', 0.0)
                                    
                                    # Оцениваем здоровье диапазона
                                    health = await self.lp_range_health_monitor.assess_range_health(
                                        position=position,
                                        current_price=pool_price,
                                        uncollected_fees_usd=uncollected_fees_usd
                                    )
                                    
                                    self.lp_range_health_monitor.health_history.append(health)
                                    if len(self.lp_range_health_monitor.health_history) > 144:  # Храним 24ч (144 * 10мин)
                                        self.lp_range_health_monitor.health_history.pop(0)
                                    
                                    # Автоматический rerange при необходимости
                                    if health.action in ['RERANGE_URGENT', 'RERANGE_SOON']:
                                        position_id = position.get('token_id', 0)
                                        lp_value_usd = self.state.lp_value_usd if hasattr(self.state, 'lp_value_usd') and self.state.lp_value_usd > 0 else 750.0
                                        
                                        reranged = await self.lp_range_health_monitor.auto_rerange_if_needed(
                                            position_id=position_id,
                                            position_size_usd=lp_value_usd,
                                            current_price=pool_price,
                                            health=health
                                        )
                                        
                                        if reranged:
                                            logger.info("[LPRangeHealth] ✅ Автоматический rerange выполнен")
                                            await self.send_alert(f"✅ LP диапазон пересоздан (причина: {health.status})")
                            except Exception as health_error:
                                logger.debug(f"[LPRangeHealth] Ошибка мониторинга здоровья диапазона: {health_error}")
                        
                        # ОПТИМИЗАЦИЯ 5: Адаптивный интервал сбора комиссий на основе волатильности
                        current_time = time.time()
                        # Получаем реализованную волатильность для адаптивного интервала
                        realized_vol = 0.0
                        try:
                            if hasattr(self.v3feed, 'price_history') and len(self.v3feed.price_history) >= 10:
                                realized_vol = self.delta_calculator.calculate_realized_volatility(
                                    [(time.time() - (len(self.v3feed.price_history) - i) * 60, price) 
                                     for i, price in enumerate(self.v3feed.price_history)],
                                    days=7
                                )
                        except:
                            pass
                        
                        adaptive_fee_interval = self.get_adaptive_fee_collection_interval(realized_vol)
                        time_since_last_check = current_time - last_fee_check_time
                        
                        # ИСПРАВЛЕНИЕ: Добавляем логирование для диагностики
                        if cycle % 60 == 0:  # Логируем каждые 60 циклов (~1 минута)
                            logger.info(f"[FeeCollection] Проверка сбора: прошло {time_since_last_check:.0f}s, "
                                      f"интервал: {adaptive_fee_interval:.0f}s, осталось: {max(0, adaptive_fee_interval - time_since_last_check):.0f}s")
                        
                        if time_since_last_check >= adaptive_fee_interval:
                            logger.info(f"[FeeCollection] 🔄 Запуск проверки сбора комиссий (прошло {time_since_last_check:.0f}s, интервал: {adaptive_fee_interval:.0f}s)")
                            try:
                                await self._collect_fees_standalone(force=False)
                                last_fee_check_time = current_time
                            except Exception as fee_error:
                                logger.warning(f"[FeeCollection] Ошибка при проверке сбора комиссий: {fee_error}", exc_info=True)
                        
                        # ОПТИМИЗАЦИЯ: ПРИОРИТЕТНАЯ проверка fees - проверяем ТОЛЬКО активные позиции
                        # Используем find_existing_positions(), который уже фильтрует неактивные (liquidity=0)
                        # Это намного быстрее, чем проверка всех NFT позиций по индексу
                        logger.info(f"[LP] 🔥 ПРИОРИТЕТНАЯ проверка fees (cycle {cycle})...")
                        try:
                            # КРИТИЧЕСКОЕ: Сбрасываем watchdog перед длительной операцией
                            if hasattr(self, 'watchdog'):
                                self.watchdog.reset()
                                self.heartbeat.mark_activity()
                            
                            # ОПТИМИЗАЦИЯ: Используем find_existing_positions() - проверяем только активные позиции
                            # Это намного быстрее, чем проверка всех NFT по индексу
                            try:
                                # Обновляем watchdog перед длительной операцией
                                if hasattr(self, 'watchdog'):
                                    self.watchdog.reset()
                                
                                active_positions = await asyncio.wait_for(
                                    asyncio.to_thread(self.lp_manager.find_existing_positions, force_refresh=False),
                                    timeout=30.0  # Таймаут 30 секунд (может быть несколько активных позиций)
                                )
                                
                                # Обновляем watchdog после операции
                                if hasattr(self, 'watchdog'):
                                    self.watchdog.reset()
                            except asyncio.TimeoutError:
                                logger.warning("[LP] ⚠️ Таймаут при получении активных позиций. Пропускаем проверку fees в этом цикле.")
                                active_positions = []
                                # Обновляем watchdog даже при таймауте
                                if hasattr(self, 'watchdog'):
                                    self.watchdog.reset()
                            except (ConnectionError, TimeoutError, OSError) as network_err:
                                logger.warning(f"[LP] ⚠️ Сетевая ошибка при получении позиций: {network_err}. Пропускаем проверку fees.")
                                active_positions = []
                                # Обновляем watchdog при сетевой ошибке
                                if hasattr(self, 'watchdog'):
                                    self.watchdog.reset()
                            
                            logger.info(f"[LP] 🔥 Найдено активных позиций: {len(active_positions)}")
                            
                            if active_positions:
                                for position in active_positions:
                                    try:
                                        token_id = position.token_id
                                        
                                        # КРИТИЧЕСКОЕ: Обновляем heartbeat для каждой позиции
                                        if hasattr(self, 'watchdog'):
                                            self.watchdog.reset()
                                            self.heartbeat.mark_activity()
                                        
                                        logger.info(f"[LP] 🔥 Проверяем активную позицию #{token_id}...")
                                        
                                        # Читаем ПОЛНЫЕ fees напрямую с контракта (tokensOwed + fees_from_feeGrowth)
                                        # Используем функцию get_position_fees, которая правильно рассчитывает полные fees для конкретной позиции
                                        # КРИТИЧЕСКОЕ: Таймаут для расчета fees
                                        try:
                                            # Обновляем watchdog перед длительной операцией
                                            if hasattr(self, 'watchdog'):
                                                self.watchdog.reset()
                                            
                                            fees_data = await asyncio.wait_for(
                                                asyncio.to_thread(self.lp_manager.get_position_fees, token_id),
                                                timeout=10.0  # Таймаут 10 секунд на расчет fees
                                            )
                                            
                                            # Обновляем watchdog после операции
                                            if hasattr(self, 'watchdog'):
                                                self.watchdog.reset()
                                        except asyncio.TimeoutError:
                                            logger.warning(f"[LP] ⚠️ Таймаут при расчете fees для позиции #{token_id}. Пропускаем.")
                                            # Обновляем watchdog даже при таймауте
                                            if hasattr(self, 'watchdog'):
                                                self.watchdog.reset()
                                            continue
                                        except (ConnectionError, TimeoutError, OSError) as network_err:
                                            logger.warning(f"[LP] ⚠️ Сетевая ошибка при расчете fees для позиции #{token_id}: {network_err}. Пропускаем.")
                                            # Обновляем watchdog при сетевой ошибке
                                            if hasattr(self, 'watchdog'):
                                                self.watchdog.reset()
                                            continue
                                        
                                        aster_fees = fees_data.get("aster_fees", 0.0)
                                        usdt_fees = fees_data.get("usdt_fees", 0.0)
                                        total_fees_usd = fees_data.get("total_usd", 0.0)
                                        
                                        logger.info(f"[LP] 🔥 Позиция #{token_id}: fees={aster_fees:.6f} ASTER + {usdt_fees:.6f} USDT = ${total_fees_usd:.2f} (полные fees, читано напрямую с контракта)")
                                        
                                        if total_fees_usd > 5.0:  # Если fees > $5.0
                                            logger.info(f"[LP] 🔥 ПРИОРИТЕТ: Найдены unclaimed fees в позиции #{token_id}: "
                                                      f"{aster_fees:.4f} ASTER + {usdt_fees:.4f} USDT (${total_fees_usd:.2f})")
                                            collect_result = await asyncio.to_thread(self.lp_manager.collect_fees, token_id)
                                            if collect_result.get("status") == "success":
                                                logger.info(f"[LP] ✅ Fees собраны из позиции #{token_id}: ${total_fees_usd:.2f}")
                                                # ФИНАНСОВЫЙ УЧЁТ: Записываем fees в Ledger
                                                from financial_ledger import TransactionType
                                                self.financial_ledger.record_transaction(
                                                    TransactionType.FEES_EARNED,
                                                    total_fees_usd,
                                                    f"LP fees collected from position #{token_id}",
                                                    metadata={"aster_fees": aster_fees, "usdt_fees": usdt_fees}
                                                )
                                                
                                                # Записываем в daily tracker
                                                try:
                                                    self.daily_tracker.record_lp_fees_collected(
                                                        fees_usd=total_fees_usd,
                                                        aster_fees=aster_fees,
                                                        usdt_fees=usdt_fees
                                                    )
                                                except Exception as tracker_error:
                                                    logger.warning(f"[DailyTracker] Ошибка записи LP fees: {tracker_error}")
                                                await self._sleep_with_watchdog(3)  # Пауза после collect
                                            else:
                                                logger.error(f"[LP] ❌ Не удалось собрать fees из позиции #{token_id}: {collect_result.get('message')}")
                                        else:
                                            logger.debug(f"[LP] Позиция #{token_id}: fees слишком малы (${total_fees_usd:.2f} < $5.0)")
                                    except Exception as e:
                                        logger.error(f"[LP] ❌ Ошибка при проверке fees позиции #{position.token_id if hasattr(position, 'token_id') else 'unknown'}: {e}", exc_info=True)
                                        continue  # Продолжаем проверку других позиций
                            else:
                                logger.info(f"[LP] 🔥 Активных позиций не найдено")
                        except Exception as e:
                            logger.error(f"[LP] ❌ Ошибка при проверке активных позиций: {e}", exc_info=True)
                        
                        if pool_price is None or hyper_mid is None:
                            logger.warning("Cannot get prices, skipping cycle")
                            await self._sleep_with_watchdog(10)
                            continue

                        # Проверка спреда между ценами
                        max_spread_pct = CONFIG.get("max_price_spread_pct", 2.0)
                        if not self._validate_price_spread(pool_price, hyper_mid, max_spread_pct):
                            logger.warning("[Hedge] Торговля заблокирована из-за большого спреда цен между PancakeSwap и Hyperliquid")
                            await self._sleep_with_watchdog(10)
                            continue
                        
                        # НОВОЕ: Проверка диапазона LP позиции
                        is_in_range, range_status, price_lower, price_upper, distance_to_boundary_pct = self.check_lp_price_range(pool_price)
                        
                        # КРИТИЧЕСКОЕ: Проверяем наличие нескольких активных позиций и закрываем старые
                        # если есть новая позиция с большей ликвидностью
                        lp_positions = self.lp_manager.find_existing_positions(force_refresh=True)
                        if lp_positions and len(lp_positions) > 1:
                            MIN_LIQUIDITY_THRESHOLD = 10000
                            active_positions = [p for p in lp_positions if p.liquidity > MIN_LIQUIDITY_THRESHOLD]
                            if len(active_positions) > 1:
                                # Сортируем по ликвидности (от большей к меньшей)
                                active_positions_sorted = sorted(active_positions, key=lambda p: p.liquidity, reverse=True)
                                main_position = active_positions_sorted[0]  # Позиция с максимальной ликвидностью
                                old_positions = active_positions_sorted[1:]  # Остальные позиции
                                
                                logger.warning(f"[LP] ⚠️ Обнаружено {len(active_positions)} активных позиций. "
                                             f"Основная: #{main_position.token_id} (liquidity={main_position.liquidity}), "
                                             f"старые: {[f'#{p.token_id}' for p in old_positions]}. "
                                             f"Закрываем старые позиции...")
                                
                                for old_pos in old_positions:
                                    logger.info(f"[LP] Закрытие старой позиции #{old_pos.token_id} (liquidity={old_pos.liquidity})...")
                                    # ФИНАНСОВЫЙ УЧЁТ: Удаляем baseline при закрытии позиции
                                    old_position_id = str(old_pos.token_id)
                                    if old_position_id in self.il_calculator_fixed.baselines:
                                        del self.il_calculator_fixed.baselines[old_position_id]
                                        logger.info(f"[FinancialLedger] Baseline удалён для закрытой позиции #{old_pos.token_id}")
                                    
                                    close_result = self.lp_manager.close_position(old_pos.token_id)
                                    if close_result.get("status") == "success":
                                        logger.info(f"[LP] ✅ Старая позиция #{old_pos.token_id} закрыта успешно")
                                    else:
                                        logger.error(f"[LP] ❌ Ошибка закрытия позиции #{old_pos.token_id}: {close_result.get('message')}")
                                
                                # Обновляем список позиций после закрытия
                                await self._sleep_with_watchdog(5)
                                lp_positions = self.lp_manager.find_existing_positions(force_refresh=True)
                        
                        # КРИТИЧЕСКОЕ: Если нет активных LP позиций - создаем новую
                        if range_status == "No active positions" or range_status == "No LP positions":
                            logger.warning(f"[LP] ⚠️ Нет активных LP позиций (status: {range_status}). Проверяем закрытые позиции для сбора fees...")
                            try:
                                # КРИТИЧЕСКОЕ: Сначала собираем fees из всех позиций (включая закрытые с liquidity=0)
                                # В Uniswap V3 можно собрать fees даже из закрытой позиции
                                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Используем asyncio.to_thread() для синхронных RPC вызовов
                                try:
                                    all_positions = await asyncio.wait_for(
                                        asyncio.to_thread(
                                            self.lp_manager.position_manager_contract.functions.balanceOf(
                                                self.lp_manager.account_address
                                            ).call
                                        ),
                                        timeout=10.0
                                    )
                                except asyncio.TimeoutError:
                                    logger.warning("[LP] ⚠️ Таймаут при получении количества NFT позиций. Пропускаем проверку fees.")
                                    all_positions = 0
                                except Exception as e:
                                    logger.error(f"[LP] Ошибка при получении количества NFT позиций: {e}")
                                    all_positions = 0
                                
                                if all_positions > 0:
                                    logger.info(f"[LP] Найдено {all_positions} NFT позиций. Проверяем fees...")
                                    # ОПТИМИЗАЦИЯ: Ограничиваем проверку максимум 20 позициями
                                    max_positions_to_check = min(all_positions, 20)
                                    for i in range(max_positions_to_check):
                                        try:
                                            # КРИТИЧЕСКОЕ: Используем asyncio.to_thread() для синхронных вызовов
                                            try:
                                                token_id = await asyncio.wait_for(
                                                    asyncio.to_thread(
                                                        self.lp_manager.position_manager_contract.functions.tokenOfOwnerByIndex(
                                                            self.lp_manager.account_address, i
                                                        ).call
                                                    ),
                                                    timeout=5.0
                                                )
                                            except asyncio.TimeoutError:
                                                logger.warning(f"[LP] ⚠️ Таймаут при получении token_id для позиции {i}. Пропускаем.")
                                                continue
                                            
                                            # Проверяем tokensOwed напрямую из контракта
                                            try:
                                                position_data = await asyncio.wait_for(
                                                    asyncio.to_thread(
                                                        self.lp_manager.position_manager_contract.functions.positions(token_id).call
                                                    ),
                                                    timeout=5.0
                                                )
                                                tokens_owed0 = position_data[10]  # tokensOwed0
                                                tokens_owed1 = position_data[11]  # tokensOwed1
                                                
                                                # Конвертируем в decimal
                                                aster_owed = float(tokens_owed0) / (10 ** self.lp_manager.token0_decimals) if self.lp_manager.is_aster_token0 else float(tokens_owed1) / (10 ** self.lp_manager.token1_decimals)
                                                usdt_owed = float(tokens_owed1) / (10 ** self.lp_manager.token1_decimals) if self.lp_manager.is_aster_token0 else float(tokens_owed0) / (10 ** self.lp_manager.token0_decimals)
                                                
                                                current_price = pool_price or 0.7
                                                total_fees_usd = aster_owed * current_price + usdt_owed
                                                
                                                if total_fees_usd > 5.0:  # Если fees > $5.0
                                                    logger.info(f"[LP] Найдены unclaimed fees в позиции #{token_id}: "
                                                              f"{aster_owed:.4f} ASTER + {usdt_owed:.4f} USDT (${total_fees_usd:.2f})")
                                                    # КРИТИЧЕСКОЕ: Используем asyncio.to_thread() для collect_fees
                                                    collect_result = await asyncio.to_thread(self.lp_manager.collect_fees, token_id)
                                                    if collect_result.get("status") == "success":
                                                        logger.info(f"[LP] ✅ Fees собраны из позиции #{token_id}: ${total_fees_usd:.2f}")
                                                        await self._sleep_with_watchdog(2)  # Пауза между collect операциями
                                                    else:
                                                        logger.warning(f"[LP] ⚠️ Не удалось собрать fees из позиции #{token_id}: {collect_result.get('message')}")
                                            except asyncio.TimeoutError:
                                                logger.warning(f"[LP] ⚠️ Таймаут при получении данных позиции #{token_id}. Пропускаем.")
                                                continue
                                            except Exception as e:
                                                logger.debug(f"[LP] Ошибка при проверке fees позиции #{token_id}: {e}")
                                                continue
                                        except Exception as e:
                                            logger.debug(f"[LP] Ошибка при проверке позиции {i}: {e}")
                                            continue
                                
                                # После сбора fees проверяем балансы
                                await asyncio.sleep(3)  # Даем время на подтверждение collect транзакций
                                balances = self.lp_manager.get_balances(force_refresh=True)
                                if self.lp_manager.is_aster_token0:
                                    aster_amount = balances.token0
                                    usdt_amount = balances.token1
                                else:
                                    aster_amount = balances.token1
                                    usdt_amount = balances.token0
                                
                                current_price = pool_price or 0.7
                                total_value_usd = aster_amount * current_price + usdt_amount
                                
                                if total_value_usd > 10.0:  # Минимум $10 для создания позиции
                                    # КРИТИЧЕСКОЕ: Проверяем наличие deployed профиля перед созданием позиции
                                    if self.profile_manager:
                                        active_profile = self.profile_manager.get_active_profile()
                                        from profile_manager import ProfileStatus
                                        if not active_profile or active_profile.status != ProfileStatus.DEPLOYED:
                                            logger.error("[LP] ❌ КРИТИЧЕСКОЕ: Нет deployed профиля - торговля только по верифицированным кандидатам!")
                                            logger.error("[LP] ❌ НЕ создаем LP позицию без deployed профиля")
                                            continue
                                        
                                        # Проверяем, что пул из deployed профиля совпадает с текущим пулом
                                        pool_info = self.metrics_config.pool
                                        current_pool_address = pool_info.dex.pool_address
                                        if active_profile.pool_address and active_profile.pool_address.lower() != current_pool_address.lower():
                                            logger.error(f"[LP] ❌ КРИТИЧЕСКОЕ: Пул из deployed профиля ({active_profile.pool_address[:8]}...) не совпадает с текущим пулом ({current_pool_address[:8]}...)")
                                            logger.error("[LP] ❌ НЕ создаем LP позицию - торговля только по верифицированным кандидатам!")
                                            continue
                                    
                                    logger.info(f"[LP] Создание новой LP позиции: ASTER={aster_amount:.4f}, USDT={usdt_amount:.4f}, Total=${total_value_usd:.2f}")
                                    
                                    # АДАПТИВНЫЙ ДИАПАЗОН: Получаем lp_range_pct из adaptive_capital_manager
                                    lp_range_pct, range_reason = self._get_lp_range_pct_from_adaptive_capital()
                                    original_tick_range = CONFIG.get("lp_tick_range", 0.06)
                                    CONFIG["lp_tick_range"] = lp_range_pct
                                    logger.info(f"[LP] Используем lp_range_pct из adaptive_capital_manager: {lp_range_pct:.1%} ({range_reason})")
                                    
                                    create_result = self.lp_manager.create_position()
                                    
                                    # Восстанавливаем оригинальный параметр
                                    CONFIG["lp_tick_range"] = original_tick_range
                                    if create_result.get("status") == "success":
                                        new_token_id = create_result.get("token_id")
                                        logger.info(f"[LP] ✅ Новая LP позиция #{new_token_id} создана успешно")
                                        await self.send_alert(f"✅ Создана новая LP позиция #{new_token_id}")
                                        # После создания позиции нужно пересчитать хедж
                                        await self._sleep_with_watchdog(3)
                                        await self.initialize_hedging()
                                    else:
                                        logger.error(f"[LP] Ошибка создания новой позиции: {create_result.get('message')}")
                                else:
                                    logger.warning(f"[LP] Недостаточно баланса для создания позиции: ${total_value_usd:.2f} < $10")
                            except Exception as e:
                                logger.error(f"[LP] Ошибка при создании новой позиции: {e}", exc_info=True)
                        
                        if not is_in_range:
                            if range_status == "BELOW_RANGE":
                                logger.warning(f"[LP] ⚠️ Price {pool_price:.6f} BELOW LP range [{price_lower:.6f}, {price_upper:.6f}] - "
                                             f"вся ликвидность в ASTER")
                                await self.send_alert(f"⚠️ LP price below range: {pool_price:.6f} < {price_lower:.6f}")
                                # КРИТИЧЕСКОЕ: При выходе ниже диапазона - delta = 1.0, нужен ПОЛНЫЙ хедж
                                # Проверяем, достаточно ли хеджа для полной экспозиции
                                # calculate_hedge_delta уже рассчитает правильный target_hedge_aster (delta = 1.0)
                                # Поэтому просто продолжаем - хедж будет увеличен автоматически через delta
                            elif range_status == "ABOVE_RANGE":
                                logger.warning(f"[LP] ⚠️ Price {pool_price:.6f} ABOVE LP range [{price_lower:.6f}, {price_upper:.6f}] - "
                                             f"вся ликвидность в USDT")
                                await self.send_alert(f"⚠️ LP price above range: {pool_price:.6f} > {price_upper:.6f}")
                                # КРИТИЧЕСКОЕ: При выходе выше диапазона - закрываем ВЕСЬ хедж, так как нет ASTER в LP
                                # Нужно закрыть полностью, даже если остаток < $10
                                if abs(self.state.short_position) > 0.1:
                                    logger.critical(f"[LP] 🚨 КРИТИЧНО: LP полностью в USDT, закрываем ВЕСЬ хедж: {abs(self.state.short_position):.6f} ASTER")
                                    close_size = abs(self.state.short_position)
                                    
                                    # КРИТИЧЕСКОЕ: Принудительное закрытие всего хеджа, даже если остаток < $10
                                    # Разбиваем на части, чтобы закрыть максимально возможное количество
                                    MIN_ORDER_USD = 10.0
                                    min_order_aster = MIN_ORDER_USD / hyper_mid if hyper_mid > 0 else 14.0
                                    
                                    total_closed = 0.0
                                    remaining_to_close = close_size
                                    
                                    # Сначала закрываем большую часть (если >= $10)
                                    while remaining_to_close >= min_order_aster:
                                        order_size = min(remaining_to_close, 20.0)  # Максимум 20 ASTER за раз
                                        logger.info(f"[LP] Закрываем хедж: {order_size:.6f} ASTER (осталось: {remaining_to_close:.6f})")
                                        
                                        execution_result = await self.realistic_execution.execute_order(
                                            coin=self.hyperliquid_coin,
                                            is_buy=True,  # Покупаем чтобы закрыть шорт
                                            sz=order_size,
                                            limit_px=hyper_mid * 1.02,  # Агрессивная цена для гарантированного исполнения
                                            max_size=order_size,
                                            is_critical=True,  # Критический случай
                                            use_maker_price=False,  # Используем taker для быстрого исполнения
                                            reduce_only=True
                                        )
                                        
                                        if execution_result.get("status") == "ok":
                                            closed_size = execution_result.get("executed_sz", order_size)
                                            total_closed += closed_size
                                            remaining_to_close -= closed_size
                                            self.state.short_position += closed_size  # Уменьшаем шорт
                                            logger.info(f"[LP] ✅ Закрыто: {closed_size:.6f} ASTER (всего: {total_closed:.6f})")
                                            await self._sleep_with_watchdog(2)  # Пауза между ордерами
                                        else:
                                            error_msg = execution_result.get('message', 'Unknown error')
                                            logger.warning(f"[LP] ⚠️ Ошибка закрытия: {error_msg}")
                                            # Если остаток < $10, это нормально - выходим
                                            if remaining_to_close * hyper_mid < MIN_ORDER_USD:
                                                logger.info(f"[LP] Остаток {remaining_to_close:.6f} ASTER (${remaining_to_close * hyper_mid:.2f}) < $10, пропускаем")
                                                break
                                            await self._sleep_with_watchdog(2)
                                    
                                    # КРИТИЧЕСКОЕ: Если остался остаток < $10, просто игнорируем его
                                    # Hyperliquid не позволит закрыть остаток < $10, поэтому не пытаемся
                                    if remaining_to_close > 0.01 and remaining_to_close * hyper_mid < MIN_ORDER_USD:
                                        logger.info(f"[LP] ℹ️ Остаток {remaining_to_close:.6f} ASTER (${remaining_to_close * hyper_mid:.2f}) < $10. "
                                                   f"Игнорируем (Hyperliquid не позволит закрыть). Остаток будет закрыт позже, когда накопится до $10.")
                                    
                                    if total_closed > 0:
                                        logger.info(f"[LP] ✅ Закрыто {total_closed:.6f} ASTER из {close_size:.6f} ASTER. Осталось: {abs(self.state.short_position):.6f} ASTER")
                                        await self.send_alert(f"✅ Закрыт хедж: {total_closed:.6f} ASTER (LP полностью в USDT)")
                                    
                                    await self._sleep_with_watchdog(5)
                                    continue
                        
                        # КРИТИЧЕСКАЯ ОПЕРАЦИЯ: Мониторинг ликвидации - ВСЕГДА выполняется
                        await self.check_and_manage_liquidation_risk(hyper_mid)
                        
                        # КРИТИЧЕСКАЯ ОПЕРАЦИЯ: Ребалансировка LP позиции при выходе за диапазон - ВСЕГДА выполняется
                        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Ребалансировка НЕ пропускается при деградации, если LP вышла за диапазон
                        # Это критично, так как выход за диапазон означает полную потерю ликвидности в одном из токенов
                        if CONFIG.get("auto_lp_rebalance", True) and distance_to_boundary_pct is not None:
                            # КРИТИЧЕСКОЕ: Если LP вышла за диапазон (is_in_range=False) или очень близко к границе (< 1%)
                            # - ребалансировка ВСЕГДА выполняется, даже в режиме UNHEALTHY
                            is_critical_rebalance = not is_in_range or distance_to_boundary_pct < 1.0
                            
                            if not is_degraded:
                                # Нормальный режим - выполняем ребалансировку
                                await self.check_and_rebalance_lp_position(
                                    pool_price=pool_price,
                                    distance_to_boundary_pct=distance_to_boundary_pct,
                                    is_in_range=is_in_range
                                )
                            elif is_critical_rebalance:
                                # КРИТИЧЕСКОЕ: LP вышла за диапазон или очень близко - ребалансируем даже в UNHEALTHY
                                logger.warning(f"[Degradation] 🚨 КРИТИЧНО: LP вышла за диапазон или очень близко к границе "
                                             f"(is_in_range={is_in_range}, distance={distance_to_boundary_pct:.1f}%)! "
                                             f"Ребалансировка выполняется даже в режиме {health_status}")
                                try:
                                    await self.check_and_rebalance_lp_position(
                                        pool_price=pool_price,
                                        distance_to_boundary_pct=distance_to_boundary_pct,
                                        is_in_range=is_in_range
                                    )
                                except Exception as rebalance_err:
                                    logger.error(f"[Degradation] ❌ Ошибка критической ребалансировки LP: {rebalance_err}", exc_info=True)
                            else:
                                # Деградация, но не критично - редкий ребаланс
                                logger.debug(f"[Degradation] Пропуск ребалансировки LP (система в режиме {health_status}, "
                                           f"но не критично: distance={distance_to_boundary_pct:.1f}%)")
                                degraded_rebalance_interval = CONFIG.get("degraded_rebalance_interval_sec", 3600)
                                now_ts = time.time()
                                if (now_ts - self.last_degraded_rebalance_time) >= degraded_rebalance_interval:
                                    try:
                                        logger.info(f"[Degradation] Пытаемся безопасно ребалансировать LP (раз в {degraded_rebalance_interval}s) в режиме {health_status}")
                                        await self.check_and_rebalance_lp_position(
                                            pool_price=pool_price,
                                            distance_to_boundary_pct=distance_to_boundary_pct,
                                            is_in_range=is_in_range
                                        )
                                        self.last_degraded_rebalance_time = now_ts
                                    except Exception as rebalance_err:
                                        logger.warning(f"[Degradation] Ошибка редкого ребаланса в деградации: {rebalance_err}")

                        # КРИТИЧЕСКОЕ: Отменяем все открытые ордера перед расчетом дельты
                        # Это предотвращает ситуацию, когда ордера висят и не исполняются
                        try:
                            open_orders = self.hyper_api.get_open_orders()
                            if open_orders:
                                logger.warning(f"[Hedge] ⚠️ Найдено {len(open_orders)} открытых ордеров. Отменяем их...")
                                for order in open_orders:
                                    order_id = order.get("oid")
                                    coin = order.get("coin", self.hyperliquid_coin)
                                    order_size = float(order.get("sz", 0) or 0)
                                    if order_id:
                                        try:
                                            self.hyper_api.cancel_order(coin, str(order_id))
                                            logger.info(f"[Hedge] ✅ Отменен ордер {order_id} ({coin}, размер: {order_size:.2f} ASTER)")
                                        except Exception as e:
                                            logger.error(f"[Hedge] Ошибка отмены ордера {order_id}: {e}")
                                await self._sleep_with_watchdog(2)  # Даем время на обработку отмены
                        except Exception as cancel_err:
                            logger.warning(f"[Hedge] Ошибка проверки/отмены открытых ордеров: {cancel_err}")
                        
                        # ДОПОЛНИТЕЛЬНАЯ ОПТИМИЗАЦИЯ: Используем атомарный snapshot для критичных расчетов
                        # Это гарантирует согласованность данных между LP и perp позициями
                        use_atomic_snapshot = CONFIG.get("use_atomic_snapshots", True)
                        
                        if use_atomic_snapshot and cycle % 6 == 0:  # Каждые 6 циклов (~1 минута)
                            try:
                                hedge_requirements = await self.calculate_hedge_requirements()
                                snapshot = hedge_requirements.get('snapshot')
                                
                                if snapshot and abs(hedge_requirements['delta_aster']) > 0.01:
                                    # Используем данные из атомарного snapshot
                                    delta_aster = hedge_requirements['delta_aster']
                                    delta_usd = hedge_requirements['delta_usd']
                                    
                                    logger.debug(
                                        f"[AtomicSnapshot] Синхронизированные данные: "
                                        f"LP={snapshot.lp_exposure_aster:.2f} ASTER, "
                                        f"Perp={snapshot.perp_position_aster:.2f} ASTER, "
                                        f"Delta={delta_aster:.2f} ASTER (${delta_usd:.2f})"
                                    )
                                    
                                    # Используем консенсусную цену для критичных операций
                                    consensus_price = await self.get_consensus_price()
                                    if consensus_price and consensus_price > 0:
                                        pool_price = consensus_price
                                        hyper_price = consensus_price  # Используем консенсусную цену
                                    
                                    # Проверяем ребалансировку с синхронизированными данными
                                    # НОВАЯ АРХИТЕКТУРА: Всегда используем DecisionEngine
                                    await self.check_rebalance_v2(pool_price, pool_price, hyper_price)
                            except Exception as snapshot_error:
                                logger.debug(f"[AtomicSnapshot] Ошибка атомарного snapshot: {snapshot_error}")
                                # Продолжаем с обычным расчетом
                        
                        # КРИТИЧЕСКОЕ: Отменяем все открытые ордера перед расчетом дельты
                        # Это предотвращает ситуацию, когда ордера висят и не исполняются
                        try:
                            open_orders = self.hyper_api.get_open_orders()
                            if open_orders:
                                logger.warning(f"[Hedge] ⚠️ Найдено {len(open_orders)} открытых ордеров в цикле #{cycle}. Отменяем их...")
                                total_open_size = 0.0
                                for order in open_orders:
                                    order_id = order.get("oid")
                                    coin = order.get("coin", self.hyperliquid_coin)
                                    order_size = float(order.get("sz", 0) or 0)
                                    is_buy_order = order.get("side", "").upper() == "B"
                                    
                                    # Учитываем размер открытых ордеров для расчета реального хеджа
                                    if coin == self.hyperliquid_coin and not is_buy_order:  # Short ордера (SELL)
                                        total_open_size += order_size
                                    
                                    if order_id:
                                        try:
                                            self.hyper_api.cancel_order(coin, str(order_id))
                                            logger.info(f"[Hedge] ✅ Отменен ордер {order_id} ({coin}, размер: {order_size:.2f} ASTER)")
                                        except Exception as e:
                                            logger.error(f"[Hedge] Ошибка отмены ордера {order_id}: {e}")
                                
                                if total_open_size > 0:
                                    logger.warning(f"[Hedge] ⚠️ В открытых ордерах было {total_open_size:.2f} ASTER. Учитываем при расчете хеджа.")
                                
                                await self._sleep_with_watchdog(2)  # Даем время на обработку отмены
                        except Exception as cancel_err:
                            logger.warning(f"[Hedge] Ошибка проверки/отмены открытых ордеров: {cancel_err}")
                        
                        # КРИТИЧЕСКОЕ: Синхронизируем позицию ПЕРЕД расчетом дельты
                        # Это предотвращает открытие множественных позиций из-за рассинхронизации
                        # УЛУЧШЕНИЕ: Периодическая синхронизация каждые 10 циклов для предотвращения накопления ошибок
                        try:
                            if cycle % 10 == 0 or cycle == 1:
                                # Полная синхронизация каждые 10 циклов
                                await self.sync_position_with_exchange()
                                # Обновляем watchdog после синхронизации
                                if hasattr(self, 'watchdog'):
                                    self.watchdog.reset()
                            else:
                                # Быстрая проверка рассинхронизации (без отмены ордеров)
                                try:
                                    positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                                    real_short = sum(abs(pos.get("size", 0)) for pos in positions if pos.get("size", 0) < 0)
                                    state_short = abs(self.state.short_position)
                                    if abs(state_short - real_short) > max(0.1, state_short * 0.05):
                                        logger.warning(f"[Sync] Быстрая проверка: рассинхронизация обнаружена (State: {state_short:.2f}, Real: {real_short:.2f}), запускаем полную синхронизацию")
                                        await self.sync_position_with_exchange()
                                        if hasattr(self, 'watchdog'):
                                            self.watchdog.reset()
                                except Exception as quick_sync_err:
                                    logger.debug(f"[Sync] Ошибка быстрой проверки: {quick_sync_err}")
                        except Exception as sync_err:
                            logger.warning(f"[Hedge] Ошибка синхронизации перед расчетом дельты: {sync_err}")
                            # Обновляем watchdog даже при ошибке
                            if hasattr(self, 'watchdog'):
                                self.watchdog.reset()

                        delta = await self.calculate_hedge_delta(pool_price)
                        
                        # КРИТИЧЕСКАЯ ПРОВЕРКА: Позиция не должна превышать LP exposure более чем на 5%
                        lp_aster_exposure = self.lp_manager.calculate_aster_exposure(pool_price)
                        current_short = abs(self.state.short_position)
                        
                        # АГРЕССИВНОЕ ЛОГИРОВАНИЕ: Выводим текущее состояние каждую секунду
                        logger.info(f"[Delta Check] 🔍 Cycle {cycle}: LP={lp_aster_exposure:.2f} ASTER, Short={current_short:.2f} ASTER, Delta={delta:.4f}, Pool Price={pool_price:.6f}, Hyper Price={hyper_mid:.6f}")
                        
                        # КРИТИЧЕСКОЕ: Синхронизируем позицию ПЕРЕД проверкой избыточной позиции
                        try:
                            await self.sync_position_with_exchange()
                            # После синхронизации обновляем current_short
                            current_short = abs(self.state.short_position)
                            logger.info(f"[Delta Check] 📊 После синхронизации: Short={current_short:.2f} ASTER")
                        except Exception as sync_err:
                            logger.warning(f"[Delta Check] Ошибка синхронизации: {sync_err}")
                    
                        # КРИТИЧЕСКАЯ ПРОВЕРКА: Незахеджированная или частично незахеджированная LP позиция
                        # Проверяем как полностью незахеджированную, так и частично (<80% хеджа)
                        hedge_coverage_pct = (current_short / lp_aster_exposure * 100) if lp_aster_exposure > 0.1 and math.isfinite(lp_aster_exposure) and math.isfinite(current_short) else 100.0
                        if not math.isfinite(hedge_coverage_pct):
                            hedge_coverage_pct = 100.0
                        
                        if current_short < 0.1 and lp_aster_exposure > 1.0:
                            # Полностью незахеджированная позиция
                            # Проверяем РЕАЛЬНУЮ позицию на бирже (не только state)
                            try:
                                logger.info(f"[Unhedged] 🔍 Проверка незахеджированной позиции: LP exposure={lp_aster_exposure:.2f} ASTER, State short={current_short:.2f} ASTER")
                                real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                                real_short = 0.0
                                # КРИТИЧЕСКОЕ: Суммируем ВСЕ шорт позиции, а не только первую!
                                for pos in real_positions:
                                    pos_size = pos.get("size", 0)
                                    if pos_size < 0:  # Шорт позиция (отрицательный размер)
                                        real_short += abs(pos_size)  # Суммируем все шорт позиции
                                
                                logger.info(f"[Unhedged] 📊 Реальная позиция на Hyperliquid: {real_short:.2f} ASTER (найдено позиций: {len(real_positions)})")
                                
                                # ВАЖНО: Проверяем валидность данных перед действиями
                                balance = self.hyper_api.get_balance()
                                balance_valid = balance > 0  # Баланс должен быть > 0
                                
                                logger.info(f"[Unhedged] 💰 Баланс на Hyperliquid: {balance:.2f} USDC (валидный: {balance_valid})")
                                
                                # Проверяем, что это не сетевая ошибка
                                # Если баланс = 0, но есть кеш - используем кеш для проверки
                                if not balance_valid:
                                    cache_age = time.time() - self.hyper_api.balance_cache.get("timestamp", 0)
                                    cached_balance = self.hyper_api.balance_cache.get("data", 0)
                                    if cache_age < 300 and cached_balance > 0:
                                        balance = cached_balance
                                        balance_valid = True
                                        logger.info(f"[Unhedged] 💾 Используем кешированный баланс: {balance:.2f} USDC (возраст кеша: {cache_age:.0f}s)")
                                
                                # Только если данные валидны И реально нет хеджа - начинаем таймер
                                if balance_valid and real_short < 0.1:
                                    if not hasattr(self, '_unhedged_since'):
                                        self._unhedged_since = time.time()
                                        logger.warning(f"[Unhedged] ⚠️ Обнаружена незахеджированная LP позиция! "
                                                     f"LP: {lp_aster_exposure:.2f} ASTER, Real hedge: {real_short:.2f} ASTER")
                                    
                                    unhedged_time = time.time() - self._unhedged_since
                                    MAX_UNHEDGED_TIME = CONFIG.get("max_unhedged_time_sec", 600)  # 10 минут по умолчанию
                                    
                                    if unhedged_time > MAX_UNHEDGED_TIME:
                                        logger.critical(f"[Unhedged] 🚨 КРИТИЧНО: LP незахеджирована {unhedged_time/60:.1f} минут! "
                                                      f"Выводим ликвидность и конвертируем в USDT...")
                                        logger.critical(f"[Unhedged] 📋 Детали перед emergency_exit_lp: LP={lp_aster_exposure:.2f} ASTER, Real hedge={real_short:.2f} ASTER, Balance={balance:.2f} USDC")
                                        await self.emergency_exit_lp()
                                        # После экстренного выхода останавливаем торговлю
                                        # НО: если swap не прошел, продолжаем работу (токены остались на балансе)
                                        final_balances = self.lp_manager.get_balances(force_refresh=True)
                                        if self.lp_manager.is_aster_token0:
                                            remaining_aster = final_balances.token0
                                        else:
                                            remaining_aster = final_balances.token1
                                        
                                        if remaining_aster > 0.01:
                                            logger.warning(f"[Unhedged] ⚠️ После emergency exit осталось {remaining_aster:.4f} ASTER. "
                                                         f"Бот продолжит работу и попытается восстановить хедж.")
                                            # НЕ останавливаем бот - продолжаем работу
                                        else:
                                            logger.info(f"[Unhedged] ✅ Все токены сконвертированы, останавливаем торговлю")
                                            self.is_running = False
                                            break
                                    else:
                                        logger.warning(f"[Unhedged] ⚠️ LP незахеджирована {unhedged_time:.0f}s "
                                                     f"(лимит: {MAX_UNHEDGED_TIME}s). Пытаемся восстановить хедж...")
                                else:
                                    # Данные невалидны (сетевая ошибка) - сбрасываем таймер
                                    if hasattr(self, '_unhedged_since'):
                                        logger.debug(f"[Unhedged] Данные невалидны (balance={balance:.2f}, real_short={real_short:.2f}), "
                                                   f"сбрасываем таймер незахеджированной позиции")
                                        delattr(self, '_unhedged_since')
                                        
                            except Exception as e:
                                logger.warning(f"[Unhedged] Ошибка проверки незахеджированной позиции: {e}")
                                # При ошибке не начинаем таймер - это может быть сетевая ошибка
                                if hasattr(self, '_unhedged_since'):
                                    delattr(self, '_unhedged_since')
                        elif hedge_coverage_pct < 80.0 and lp_aster_exposure > 1.0:
                            # Частично незахеджированная позиция (<80% хеджа)
                            uncovered_pct = 100.0 - hedge_coverage_pct
                            uncovered_aster = lp_aster_exposure - current_short
                            uncovered_value_usd = uncovered_aster * hyper_mid
                            MIN_ORDER_VALUE_USD = 10.0
                            
                            logger.warning(f"[Unhedged] ⚠️ Частично незахеджированная LP позиция! "
                                         f"Хедж: {current_short:.2f} ASTER ({hedge_coverage_pct:.1f}%), "
                                         f"Незахеджировано: {uncovered_aster:.2f} ASTER ({uncovered_pct:.1f}%)")
                            
                            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: При недохеджировании > 10% пытаемся открыть недостающий хедж
                            # Это приоритетная операция, выполняется даже в режиме DEGRADED
                            if uncovered_pct > 10.0 and uncovered_value_usd >= MIN_ORDER_VALUE_USD:
                                logger.warning(f"[Unhedged] 🚨 КРИТИЧНО: Недохеджировано {uncovered_pct:.1f}% ({uncovered_aster:.2f} ASTER, ${uncovered_value_usd:.2f}). "
                                             f"Открываем недостающий хедж (приоритетная операция, даже в режиме DEGRADED)...")
                                
                                # Пытаемся открыть недостающий хедж
                                try:
                                    hedge_result = await self.realistic_execution.execute_order(
                                        coin=self.hyperliquid_coin,
                                        is_buy=False,
                                        sz=uncovered_aster,
                                        limit_px=hyper_mid * 0.995,
                                        max_size=uncovered_aster,
                                        is_critical=True,  # Критический случай - используем taker для быстрого исполнения
                                        use_maker_price=True,
                                        reduce_only=False
                                    )
                                    
                                    if hedge_result["status"] == "ok":
                                        opened_size = hedge_result.get("executed_sz", 0)
                                        logger.info(f"[Unhedged] ✅ Открыто {opened_size:.6f} ASTER недостающего хеджа")
                                        await self.sync_position_with_exchange()
                                        # КРИТИЧЕСКОЕ: После открытия недостающего хеджа пропускаем ребалансировку в этом цикле
                                        # чтобы избежать немедленного закрытия только что открытой позиции
                                        self._skip_rebalance_this_cycle = True
                                    else:
                                        logger.error(f"[Unhedged] ❌ Не удалось открыть недостающий хедж: {hedge_result.get('message', 'Unknown error')}")
                                        # Если не удалось открыть хедж и недохеджирование критическое (>50%), уменьшаем LP
                                        if uncovered_pct > 50.0:
                                            logger.critical(f"[Unhedged] 🚨 КРИТИЧНО: Не удалось открыть хедж, но недохеджировано >50%! "
                                                          f"Уменьшаем LP на {uncovered_pct:.0f}%...")
                                            await self._reduce_lp_proportionally(
                                                reduction_pct=uncovered_pct / 100.0,
                                                current_price=hyper_mid,
                                                reason="partial_unhedged_critical_cannot_hedge"
                                            )
                                        elif uncovered_pct > 30.0:
                                            logger.warning(f"[Unhedged] ⚠️ Не удалось открыть хедж, но недохеджировано >30%. "
                                                         f"Уменьшаем LP на {uncovered_pct:.0f}%...")
                                            await self._reduce_lp_proportionally(
                                                reduction_pct=uncovered_pct / 100.0,
                                                current_price=hyper_mid,
                                                reason="partial_unhedged_high_cannot_hedge"
                                            )
                                except Exception as hedge_err:
                                    logger.error(f"[Unhedged] ❌ Ошибка при попытке открыть недостающий хедж: {hedge_err}")
                                    # При ошибке и критическом недохеджировании уменьшаем LP
                                    if uncovered_pct > 50.0:
                                        logger.critical(f"[Unhedged] 🚨 КРИТИЧНО: Ошибка при открытии хеджа, но недохеджировано >50%! "
                                                      f"Уменьшаем LP на {uncovered_pct:.0f}%...")
                                        await self._reduce_lp_proportionally(
                                            reduction_pct=uncovered_pct / 100.0,
                                            current_price=hyper_mid,
                                            reason="partial_unhedged_critical_error"
                                        )
                            elif uncovered_pct > 10.0 and uncovered_value_usd < MIN_ORDER_VALUE_USD:
                                logger.debug(f"[Unhedged] Недохеджировано {uncovered_pct:.1f}%, но размер недостающего хеджа "
                                           f"(${uncovered_value_usd:.2f}) < минимума ${MIN_ORDER_VALUE_USD}. Ожидаем накопления.")
                            # Если недохеджировано < 10%, это не критично - будет обработано в check_rebalance
                        else:
                            # Хедж достаточен (>80%) - сбрасываем таймер
                            if hasattr(self, '_unhedged_since'):
                                logger.debug(f"[Unhedged] Хедж восстановлен ({hedge_coverage_pct:.1f}%), сбрасываем таймер")
                                delattr(self, '_unhedged_since')
                        
                        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Если LP позиция закрыта (lp_aster_exposure < 1.0), закрываем ВЕСЬ хедж
                        MIN_ORDER_USD = 10.0
                        if lp_aster_exposure < 1.0:
                            # LP позиция закрыта или отсутствует - закрываем ВЕСЬ хедж
                            if current_short > 0.1:
                                logger.critical(f"[Hedge] 🚨 LP позиция закрыта (exposure={lp_aster_exposure:.6f}), закрываем ВЕСЬ хедж: {current_short:.2f} ASTER")
                                
                                # ИСПРАВЛЕНО: Закрываем ВЕСЬ хедж ОДНИМ ордером для минимизации комиссий
                                close_size = current_short
                                total_closed = 0.0
                                min_order_aster = MIN_ORDER_USD / hyper_mid if hyper_mid > 0 else 14.0
                                
                                # Если позиция >= $10, закрываем всю сразу
                                if close_size >= min_order_aster:
                                    logger.info(f"[Hedge] Закрываем весь хедж одним ордером: {close_size:.6f} ASTER (${close_size * hyper_mid:.2f})")
                                    
                                    close_result = await self.realistic_execution.execute_order(
                                        coin=self.hyperliquid_coin,
                                        is_buy=True,
                                        sz=close_size,  # Закрываем всю позицию сразу
                                        limit_px=hyper_mid * 1.02,  # Агрессивная цена
                                        max_size=close_size,
                                        is_critical=True,
                                        use_maker_price=False,  # Используем taker
                                        reduce_only=True
                                    )
                                    
                                    if close_result["status"] == "ok":
                                        closed_size = close_result.get("executed_sz", close_size)
                                        total_closed = closed_size
                                        self.state.short_position += closed_size
                                        close_size -= closed_size
                                        logger.info(f"[Hedge] ✅ Закрыто одним ордером: {closed_size:.6f} ASTER")
                                    else:
                                        error_msg = close_result.get('message', 'Unknown error')
                                        logger.warning(f"[Hedge] ⚠️ Не удалось закрыть весь хедж одним ордером: {error_msg}")
                                        # Только в случае ошибки пробуем закрыть частями
                                        if "exceed" in error_msg.lower() or "too large" in error_msg.lower():
                                            logger.warning(f"[Hedge] Позиция слишком большая, пробуем закрыть частями...")
                                            # Fallback на разбиение только если ордер действительно слишком большой
                                            max_close_per_order = 100.0  # Увеличиваем до 100 ASTER на ордер
                                            while close_size >= min_order_aster:
                                                order_size = min(close_size, max_close_per_order)
                                                logger.info(f"[Hedge] Закрываем часть: {order_size:.6f} ASTER (осталось: {close_size:.6f})")
                                                close_result = await self.realistic_execution.execute_order(
                                                    coin=self.hyperliquid_coin,
                                                    is_buy=True,
                                                    sz=order_size,
                                                    limit_px=hyper_mid * 1.02,
                                                    max_size=order_size,
                                                    is_critical=True,
                                                    use_maker_price=False,
                                                    reduce_only=True
                                                )
                                    if close_result["status"] == "ok":
                                        closed_size = close_result.get("executed_sz", order_size)
                                        total_closed += closed_size
                                        self.state.short_position += closed_size
                                        close_size -= closed_size
                                        logger.info(f"[Hedge] ✅ Закрыто: {closed_size:.6f} ASTER")
                                        if close_size >= min_order_aster:
                                            await self._sleep_with_watchdog(1)
                                        else:
                                            break
                                else:
                                    # Позиция < $10, игнорируем
                                    logger.info(f"[Hedge] ℹ️ Позиция {close_size:.6f} ASTER (${close_size * hyper_mid:.2f}) < $10. "
                                               f"Игнорируем (Hyperliquid не позволит закрыть).")
                                
                                if total_closed > 0:
                                    logger.info(f"[Hedge] ✅ Закрыт хедж: {total_closed:.6f} ASTER из {abs(self.state.short_position) + total_closed:.6f} ASTER. "
                                              f"Осталось: {abs(self.state.short_position):.6f} ASTER (игнорируется, если < $10)")
                                await self._sleep_with_watchdog(5)
                                continue
                        
                        # РЕБАЛАНСИРОВКА ХЕДЖА: Приоритетная операция при недохеджировании > 10%
                        # Проверяем процент недохеджирования для определения приоритета
                        hedge_coverage_pct = (current_short / lp_aster_exposure * 100) if lp_aster_exposure > 0.1 and math.isfinite(lp_aster_exposure) and math.isfinite(current_short) else 100.0
                        if not math.isfinite(hedge_coverage_pct):
                            hedge_coverage_pct = 100.0
                        uncovered_pct = 100.0 - hedge_coverage_pct
                        
                        # КРИТИЧЕСКОЕ: Если недохеджирование > 10%, ребалансировка - ПРИОРИТЕТНАЯ операция
                        # Выполняется даже в режиме DEGRADED
                        is_critical_unhedged = uncovered_pct > 10.0 and lp_aster_exposure > 1.0
                        
                        if not is_degraded or is_critical_unhedged:
                            if is_critical_unhedged and is_degraded:
                                logger.warning(f"[Degradation] ⚠️ Недохеджирование {uncovered_pct:.1f}% критично! "
                                             f"Ребалансировка хеджа выполняется даже в режиме DEGRADED")
                            # КРИТИЧЕСКОЕ: Пропускаем ребалансировку, если только что открыли недостающий хедж
                            if hasattr(self, '_skip_rebalance_this_cycle') and self._skip_rebalance_this_cycle:
                                logger.debug(f"[Rebalance] ⏸️ Пропуск ребалансировки в этом цикле (только что открыт недостающий хедж)")
                                self._skip_rebalance_this_cycle = False  # Сбрасываем флаг
                            else:
                                # НОВАЯ АРХИТЕКТУРА: Всегда используем DecisionEngine
                                await self.check_rebalance_v2(pool_price, pool_price, hyper_mid)
                        else:
                            logger.debug(f"[Degradation] Пропуск ребалансировки хеджа (система в режиме {health_status}, недохеджирование: {uncovered_pct:.1f}%)")
                        
                        # ВАЖНАЯ ОПЕРАЦИЯ: Добавление свободного баланса в LP
                        # КРИТИЧЕСКОЕ: Проверяем каждые 3 цикла для более частого добавления баланса (каждые ~3 секунды)
                        # Также проверяем при запуске (cycle == 1) для немедленного добавления новых средств
                        check_interval = int(CONFIG.get("lp_free_balance_check_interval_cycles", 3))
                        should_check_balance = (
                            (not is_degraded and cycle % check_interval == 0) or 
                            (cycle == 1)  # Принудительная проверка при первом цикле для новых средств
                        )
                        if should_check_balance:
                            await self.check_and_add_free_balance_to_lp()
                        elif is_degraded and cycle % check_interval == 0:
                            logger.debug(f"[Degradation] Пропуск добавления баланса в LP (система в режиме {health_status})")
                        
                        # Вывод метрик после каждого цикла
                        logger.debug(f"[Cycle] Вызов log_trading_state для цикла {cycle}...")
                        try:
                            await self.log_trading_state(cycle, pool_price, hyper_mid, delta, health_status)
                            
                            # НОВОЕ: Периодическая атрибуция equity
                            await self.compute_and_log_attribution()
                            logger.debug(f"[Cycle] log_trading_state завершен для цикла {cycle}")
                        except Exception as log_error:
                            logger.error(f"[Cycle] Ошибка вывода метрик: {log_error}", exc_info=True)
                        
                        # Обновление RiskManager (equity/price) — нужно для корректной работы лимитов и волатильности
                        try:
                            self.risk_manager.update_price(self.hyperliquid_coin, hyper_mid)
                            self.risk_manager.update_equity(self.state.total_equity)
                        except Exception as e:
                            logger.debug(f"[RiskManager] Не удалось обновить price/equity: {e}")
                        
                        # Дополнительные проверки реже
                        if cycle % 60 == 0:  # Каждые 60 циклов (примерно каждые 10 минут)
                            await self.log_performance_stats()
                            # Синхронизация позиции с биржей каждые 60 циклов
                            await self.sync_position_with_exchange()
                        
                        cycle_metrics = {
                            "pool_price": pool_price,
                            "hyper_price": hyper_mid,
                            "spread_pct": abs(hyper_mid - pool_price) / pool_price * 100 if pool_price else 0,
                            "delta": delta,
                            "position_size": abs(self.state.short_position),
                            "equity": self.state.total_equity
                        }
                        self.performance_monitor.record_cycle_end(cycle_metrics)

                        await asyncio.sleep(CONFIG["poll_interval_sec"])
                    
                    except (ConnectionError, TimeoutError, OSError) as e:
                        # Сетевые ошибки - выходим из вложенного цикла для переподключения
                        logger.warning(f"[Hedging] Сетевая ошибка в цикле: {e}. Выходим для переподключения...")
                        # Обновляем watchdog даже при сетевой ошибке
                        if hasattr(self, 'watchdog'):
                            self.watchdog.reset()
                        break  # Выходим из вложенного цикла, чтобы попасть в внешний except
                    except KeyboardInterrupt:
                        # Пользователь прервал выполнение
                        logger.info("[Hedging] Получен сигнал прерывания (Ctrl+C)")
                        raise
                    except SystemExit:
                        # Системный выход
                        raise
                    except Exception as cycle_error:
                        # КРИТИЧЕСКОЕ: Ловим ВСЕ остальные исключения чтобы бот не упал
                        logger.error(f"[Hedging] ❌ КРИТИЧЕСКАЯ ОШИБКА в цикле торговли: {cycle_error}", exc_info=True)
                        self.performance_monitor.record_error("trading_cycle", str(cycle_error))
                        # Обновляем watchdog даже при ошибке
                        if hasattr(self, 'watchdog'):
                            self.watchdog.reset()
                        # Отправляем алерт о критической ошибке
                        try:
                            await self.send_alert(f"🚨 КРИТИЧЕСКАЯ ОШИБКА в цикле: {str(cycle_error)[:100]}")
                        except:
                            pass  # Игнорируем ошибки отправки алерта
                        # Продолжаем работу после паузы
                        await asyncio.sleep(10)  # Пауза перед продолжением
                        continue  # Продолжаем цикл - бот НЕ должен падать
                    
            except KeyboardInterrupt:
                # Пользователь прервал выполнение
                logger.info("[Hedging] Получен сигнал прерывания (Ctrl+C)")
                break
            except SystemExit:
                # Системный выход
                raise
            except (ConnectionError, TimeoutError, OSError) as e:
                # Сетевые ошибки - пытаемся переподключиться
                logger.warning(f"[Hedging] Сетевая ошибка в главном цикле: {e}. Переподключение через {retry_delay}s...")
                # Обновляем watchdog даже при сетевой ошибке
                if hasattr(self, 'watchdog'):
                    self.watchdog.reset()
                retry_delay = min(retry_delay * 1.5, max_retry_delay)  # Экспоненциальная задержка
                await asyncio.sleep(retry_delay)
            except Exception as main_error:
                # КРИТИЧЕСКОЕ: Ловим ВСЕ остальные исключения чтобы бот не упал
                logger.critical(f"[Hedging] ❌❌❌ КРИТИЧЕСКАЯ ОШИБКА в главном цикле: {main_error}", exc_info=True)
                # Обновляем watchdog даже при критической ошибке
                if hasattr(self, 'watchdog'):
                    self.watchdog.reset()
                # Отправляем алерт о критической ошибке
                try:
                    await self.send_alert(f"🚨🚨🚨 КРИТИЧЕСКАЯ ОШИБКА в главном цикле: {str(main_error)[:100]}")
                except:
                    pass  # Игнорируем ошибки отправки алерта
                # Продолжаем работу после паузы - бот НЕ должен падать
                logger.warning(f"[Hedging] Продолжаем работу после критической ошибки через {retry_delay}s...")
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 1.5, max_retry_delay)
                continue  # Продолжаем главный цикл
                
                # Перезапускаем WebSocket соединение
                if ws_task and not ws_task.done():
                    ws_task.cancel()
                    with contextlib.suppress(Exception):
                        await ws_task
                ws_task = None
                self.hyper_ws.stop()
                await self._sleep_with_watchdog(1)
                self.hyper_ws = HyperWSFeed(
                    ws_url=CONFIG.get("hyperliquid", {}).get("ws_url", "wss://api.hyperliquid.xyz/ws"), 
                    coin=CONFIG["hyper_coin"]
                )
                continue  # Повторяем попытку
                
            except Exception as e:
                # Другие ошибки - логируем и продолжаем
                logger.error(f"[Hedging] Ошибка в главном цикле: {e}", exc_info=True)
                self.performance_monitor.record_error("hedging_cycle", str(e))
                
                # Критические ошибки - отправляем уведомление и делаем паузу
                if "critical" in str(e).lower() or "fatal" in str(e).lower():
                    await self.send_alert(f"Критическая ошибка в цикле хеджирования: {str(e)}")
                    await self._sleep_with_watchdog(30)  # Пауза перед продолжением
                else:
                    await asyncio.sleep(10)  # Короткая пауза для некритических ошибок
                
                retry_delay = min(retry_delay * 1.2, max_retry_delay)
                continue  # Продолжаем работу
            
            # Успешное выполнение цикла - сбрасываем задержку
            retry_delay = 5
        
        # Cleanup (выполняется при выходе из внешнего цикла)
        logger.info("[Hedging] Завершение главного цикла...")
        try:
            self.is_running = False
            if self.hyper_ws:
                self.hyper_ws.stop()
            if ws_task and not ws_task.done():
                ws_task.cancel()
                # На shutdown ws_task почти всегда завершится CancelledError.
                # В Python 3.14 CancelledError может вести себя как BaseException, поэтому подавляем все.
                with contextlib.suppress(BaseException):
                    await asyncio.wait_for(ws_task, timeout=2.0)
            
            await self.generate_final_report()
        except Exception as cleanup_error:
            logger.error(f"[Hedging] Ошибка при cleanup: {cleanup_error}", exc_info=True)

    async def health_check(self) -> tuple[bool, str]:
        """
        Улучшенная проверка здоровья системы:
        - Использует кеш для временных сбоев API
        - Различает критические и некритические проверки
        - Более терпима к временным сетевым проблемам
        - Возвращает (is_healthy, status) где status: "HEALTHY", "DEGRADED", "UNHEALTHY"
        
        Returns:
            (bool, str): (is_healthy, status)
        """
        checks = []
        check_names = []
        critical_checks = []  # Критические проверки (должны пройти)
        warning_checks = []    # Предупреждающие проверки (могут быть False при старте)
        degraded_components = []  # Компоненты в деградации
        
        # Проверка WebSocket (может быть False при первом подключении - не критично)
        ws_healthy = self.hyper_ws.is_healthy()
        warning_checks.append(ws_healthy)
        check_names.append(f"WebSocket: {ws_healthy}")
        if not ws_healthy:
            degraded_components.append("WebSocket")
        
        # Проверка RPC (критическая, но с retry)
        rpc_ok = False
        rpc_using_cache = False
        try:
            w3 = self.rotator.current_w3()
            block = w3.eth.block_number
            rpc_ok = block > 0
            critical_checks.append(rpc_ok)
            check_names.append(f"RPC (block {block}): {rpc_ok}")
        except Exception as e:
            # При ошибке RPC пытаемся повернуть на другой эндпоинт
            try:
                self.rotator.rotate()
                w3 = self.rotator.current_w3()
                block = w3.eth.block_number
                rpc_ok = block > 0
                critical_checks.append(rpc_ok)
                check_names.append(f"RPC (block {block} после rotate): {rpc_ok}")
                if not rpc_ok:
                    degraded_components.append("RPC")
            except Exception as e2:
                critical_checks.append(False)
                check_names.append(f"RPC: False ({e2})")
                degraded_components.append("RPC")
            
        # Проверка circuit breaker (критическая - но теперь более терпима к сетевым ошибкам)
        circuit_ok = self.circuit_breaker.should_allow_trade()
        critical_checks.append(circuit_ok)
        circuit_status = "OK" if circuit_ok else "TRIPPED"
        check_names.append(f"Circuit breaker: {circuit_status} (tripped={self.circuit_breaker.tripped}, errors={self.circuit_breaker.error_count})")
        
        # Проверка API соединения (НЕ критическая - использует кеш при временных сбоях)
        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: API connection не блокирует работу бота, если есть кеш
        api_using_cache = False
        api_connected = False
        try:
            # Используем кеш при проверке соединения
            api_connected = self.hyper_api.test_connection(use_cache=True)
            if api_connected:
                # API работает нормально
                warning_checks.append(True)  # НЕ критическая проверка
                check_names.append(f"API connection: {api_connected}")
            else:
                # API не работает, проверяем кеш
                fallback_cache_max_age = CONFIG.get("fallback_cache_max_age_sec", 3600)  # Увеличено до 1 часа
                cache_age = time.time() - (self.hyper_api.balance_cache.get("timestamp", 0) or 0)
                if cache_age < fallback_cache_max_age and self.hyper_api.balance_cache.get("data") is not None:
                    logger.debug(f"[HealthCheck] API временно недоступен, используем кеш (возраст: {cache_age:.0f}s)")
                    warning_checks.append(True)  # Используем кеш - не критично
                    check_names.append(f"API connection (cached, age={cache_age:.0f}s): True")
                    api_using_cache = True
                    degraded_components.append("HyperliquidAPI(cached)")
                else:
                    warning_checks.append(False)  # НЕ критическая проверка
                    check_names.append(f"API connection: False (cache expired: {cache_age:.0f}s)")
                    degraded_components.append("HyperliquidAPI")
            
            # Проверка цены из WebSocket (может быть None при первом подключении - не критично)
            hyper_price = self.hyper_ws.midPx
            price_ok = hyper_price is not None and hyper_price > 0
            warning_checks.append(price_ok)
            check_names.append(f"Hyper price (midPx={hyper_price}): {price_ok}")
            if not price_ok:
                if "HyperliquidAPI" not in degraded_components:
                    degraded_components.append("HyperPrice")
            
        except Exception as e:
            # При ошибке API все еще пытаемся использовать кеш
            try:
                fallback_cache_max_age = CONFIG.get("fallback_cache_max_age_sec", 3600)  # Увеличено до 1 часа
                # Проверяем, есть ли кешированные данные (моложе fallback_cache_max_age)
                cache_age = time.time() - (self.hyper_api.balance_cache.get("timestamp", 0) or 0)
                if cache_age < fallback_cache_max_age and self.hyper_api.balance_cache.get("data") is not None:
                    logger.debug(f"[HealthCheck] API временно недоступен, используем кеш (возраст: {cache_age:.0f}s)")
                    warning_checks.append(True)  # Используем кеш - не критично
                    check_names.append(f"API connection (cached, age={cache_age:.0f}s): True")
                    api_using_cache = True
                    degraded_components.append("HyperliquidAPI(cached)")
                else:
                    warning_checks.append(False)  # НЕ критическая проверка
                    check_names.append(f"API check: False ({e}, cache_age={cache_age:.0f}s)")
                    degraded_components.append("HyperliquidAPI")
            except:
                warning_checks.append(False)  # НЕ критическая проверка
                check_names.append(f"API check: False ({e})")
                degraded_components.append("HyperliquidAPI")
        
        # Все критические проверки должны пройти
        critical_ok = all(critical_checks)
        
        # Предупреждающие проверки могут быть False при старте
        warnings = [name for i, name in enumerate(check_names) 
                   if (i < len(critical_checks) and not critical_checks[i]) or 
                      (i >= len(critical_checks) and i < len(critical_checks) + len(warning_checks) and not warning_checks[i - len(critical_checks)])]
        
        # Определяем статус системы
        if not critical_ok:
            # UNHEALTHY: критические проверки не прошли
            status = "UNHEALTHY"
            failed_checks = [name for i, name in enumerate(check_names[:len(critical_checks)]) if not critical_checks[i]]
            # ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ: Показываем все проверки для диагностики
            # ИСПРАВЛЕНИЕ: Правильно определяем статус каждой проверки
            all_checks_detail = []
            for i, name in enumerate(check_names):
                if i < len(critical_checks):
                    status = "OK" if critical_checks[i] else "FAILED"
                elif i < len(critical_checks) + len(warning_checks):
                    idx = i - len(critical_checks)
                    status = "OK" if warning_checks[idx] else "FAILED"
                else:
                    status = "UNKNOWN"
                all_checks_detail.append(f"{name}: {status}")
            
            logger.warning(f"[HealthCheck] ❌ UNHEALTHY: Critical checks failed: {', '.join(failed_checks) if failed_checks else 'NO FAILED CHECKS (BUG!)'}")
            logger.warning(f"[HealthCheck] Детали всех проверок: {', '.join(all_checks_detail)}")
            logger.warning(f"[HealthCheck] Critical checks array: {critical_checks}, Warning checks array: {warning_checks}")
        elif degraded_components or api_using_cache:
            # DEGRADED: критические проверки прошли, но есть деградированные компоненты или работаем на кеше
            status = "DEGRADED"
            logger.info(f"[HealthCheck] ⚠️ DEGRADED: Components in degradation mode: {', '.join(degraded_components)}")
            if api_using_cache and "HyperliquidAPI(cached)" not in degraded_components:
                degraded_components.append("HyperliquidAPI(cached)")
        else:
            # HEALTHY: все проверки прошли
            status = "HEALTHY"
            logger.debug(f"[HealthCheck] ✅ HEALTHY: All checks passed")
        
        # Обновляем состояние деградации
        self.degradation_status = status
        self.degraded_components = degraded_components
        
        # Периодическое логирование состояния деградации (каждые 60 секунд)
        current_time = time.time()
        if current_time - self.last_degradation_log_time > 60:
            if status == "DEGRADED":
                logger.warning(f"[Degradation] ⚠️ Система работает в режиме DEGRADED. Компоненты: {', '.join(degraded_components)}")
                logger.warning(f"[Degradation] Некритические операции могут быть пропущены")
            elif status == "UNHEALTHY":
                logger.error(f"[Degradation] ❌ Система UNHEALTHY. Критические компоненты недоступны")
            self.last_degradation_log_time = current_time
        
        return critical_ok, status

    async def _check_rebalance_filters(self, delta_drift_usdt: float, threshold_usdt: float, pool_price: float, delta: float = 0.0) -> bool:
        """
        Проверка фильтров, блокирующих ребалансировку
        
        Фильтры согласно описанию стратегии:
        1. УДАЛЕНО: RSI Extreme Filter (удален по запросу пользователя)
        2. Funding Shock Protection: funding >0.015 или <-0.010 блокирует ребалансировку
        3. Circuit Breaker State: если API в состоянии OPEN, блокирует ребалансировку
        
        Args:
            delta: Дельта в ASTER (отрицательная = закрытие, положительная = открытие)
        
        Returns:
            True если ребалансировка разрешена, False если заблокирована
        """
        try:
            # УДАЛЕНО: RSI фильтр полностью удален по запросу пользователя
            # Теперь ребалансировка не блокируется из-за экстремального RSI
            
            # 1. Funding Shock Protection
            funding_rate_8h = None
            if hasattr(self.hyper_ws, 'funding8h') and self.hyper_ws.funding8h is not None:
                funding_rate_8h = self.hyper_ws.funding8h
            
            if funding_rate_8h is not None:
                if funding_rate_8h > 0.015:
                    logger.critical(f"[RebalanceFilters] Funding rate extreme ({funding_rate_8h:.4%} > 0.015%), halting rebalances")
                    return False
                if funding_rate_8h < -0.010:
                    logger.critical(f"[RebalanceFilters] Funding rate extreme ({funding_rate_8h:.4%} < -0.010%), halting rebalances")
                    return False
            
            # 3. Circuit Breaker State
            if hasattr(self.hyper_api, 'circuit_breaker'):
                from circuit_breaker import CircuitState
                circuit_breaker = self.hyper_api.circuit_breaker
                if hasattr(circuit_breaker, 'state') and circuit_breaker.state == CircuitState.OPEN:
                    logger.error("[RebalanceFilters] Circuit breaker OPEN, skipping rebalance")
                    return False
            
            # Все фильтры пройдены
            return True
            
        except Exception as e:
            logger.error(f"[RebalanceFilters] Ошибка проверки фильтров: {e}", exc_info=True)
            # В случае ошибки разрешаем ребалансировку (безопаснее)
            return True
    
    async def check_rebalance(self, delta: float, hyper_price: float, pool_price: float):
        """
        Система ребалансировки согласно описанию стратегии:
        - Использует threshold_usdt из adaptive_capital_manager (абсолютное значение в USDT)
        - Ребалансирует только если delta_drift > threshold_usdt
        - Учитывает фильтры: RSI, Funding Shock, Circuit Breaker
        
        Примечание: Проверка threshold_usdt должна быть сделана ДО вызова этой функции,
        но мы добавляем дополнительную проверку для безопасности.
        """
        current_price = hyper_price or pool_price
        if current_price <= 0:
            logger.warning(f"[Rebalance] Некорректная цена: {current_price}, пропускаем ребалансировку")
            return
        
        # КРИТИЧЕСКОЕ: Проверяем threshold_usdt ПЕРЕД выполнением ребалансировки
        # Это защита от вызовов из других мест (например, degradation mode)
        try:
            # Получаем текущие значения для расчета delta_drift
            current_short = abs(self.state.short_position) if hasattr(self.state, 'short_position') else 0.0
            try:
                real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                real_short = 0.0
                for pos in real_positions:
                    pos_size = pos.get("size", 0)
                    if pos_size < 0:
                        real_short += abs(pos_size)
                if real_short > 0:
                    current_short = real_short
            except:
                pass
            
            lp_aster = self.state.lp_aster_exposure if hasattr(self.state, 'lp_aster_exposure') else 0.0
            
            # ИСПРАВЛЕНО: Delta drift = (LP - Short) * price
            # Это разница между LP exposure и текущим хеджем в USDT
            delta_aster = lp_aster - current_short
            delta_drift_usdt = abs(delta_aster * current_price)
            
            # Для логирования (убрали hedge_ratio - используем простое сравнение)
            current_lp_delta_usdt = lp_aster * current_price
            current_hedge_usdt = current_short * current_price
            
            # Получаем threshold_usdt из adaptive_capital_manager
            current_capital = self.state.total_equity if hasattr(self.state, 'total_equity') and self.state.total_equity > 0 else 1000.0
            try:
                params = self.adaptive_capital_manager.get_current_params(
                    capital=current_capital,
                    volatility=0.05,
                    funding_rate=self.hyper_ws.funding8h if hasattr(self.hyper_ws, 'funding8h') and self.hyper_ws.funding8h is not None else 0.0,
                    atr_pct=0.05
                )
                threshold_usdt = params.threshold_usdt
            except Exception as e:
                logger.warning(f"[Rebalance] Ошибка получения threshold_usdt: {e}, используем fallback 150 USDT")
                threshold_usdt = 150.0
            
            # ПРОВЕРКА: Если delta_drift <= threshold_usdt, НЕ ребалансируем
            if delta_drift_usdt <= threshold_usdt:
                logger.debug(f"[Rebalance] ⏸️ Ребалансировка пропущена: delta_drift ${delta_drift_usdt:.2f} <= threshold ${threshold_usdt:.2f}")
                return
            
            logger.info(f"[Rebalance] ✅ Ребалансировка разрешена: delta_drift ${delta_drift_usdt:.2f} > threshold ${threshold_usdt:.2f}")
            
        except Exception as e:
            logger.error(f"[Rebalance] Ошибка проверки threshold: {e}", exc_info=True)
            # В случае ошибки пропускаем ребалансировку (безопаснее)
            return
        
        # Если дошли сюда - значит delta_drift > threshold_usdt, выполняем ребалансировку
        delta_abs = abs(delta)  # Абсолютная дельта (в ASTER)
        delta_usd = delta_abs * current_price  # Дельта в USD
        current_time = time.time()
        
        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Проверка cooldown перед ребалансировкой
        # Это предотвращает быстрые открытия/закрытия позиций в одном цикле
        # Cooldown применяется всегда, кроме критических ситуаций (ликвидация), которые обрабатываются отдельно
        min_cooldown_sec = CONFIG.get("min_rebalance_cooldown_sec", 300)  # По умолчанию 5 минут
        if hasattr(self, 'last_rebalance_time') and self.last_rebalance_time > 0:
            time_since_last = current_time - self.last_rebalance_time
            if time_since_last < min_cooldown_sec:
                cooldown_remaining = min_cooldown_sec - time_since_last
                logger.info(f"[Rebalance] ⏸️ Cooldown активен: прошло {time_since_last:.1f}с из {min_cooldown_sec}с. "
                          f"Осталось {cooldown_remaining:.1f}с. Пропускаем ребалансировку.")
                return
        
        # Проверяем минимальный размер ордера на Hyperliquid
        MIN_ORDER_VALUE_USD = CONFIG.get("min_trade_size_usd", 10.0)
        if delta_usd < MIN_ORDER_VALUE_USD:
            logger.debug(f"[Rebalance] Дельта ${delta_usd:.2f} < минимального ордера ${MIN_ORDER_VALUE_USD}, пропускаем")
            return
        
        # Проверяем риски перед ребалансировкой
        position_value = abs(self.state.short_position) * current_price if hasattr(self.state, 'short_position') else 0.0
        # ИСПРАВЛЕНИЕ: Определяем направление сделки для правильной проверки рисков
        is_closing_position = delta < 0  # Закрытие позиции (уменьшение шорта)
        can_trade, risk_reason = self.risk_manager.can_trade(
            equity=self.state.total_equity if hasattr(self.state, 'total_equity') else 1000.0,
            position_value=position_value,
            is_closing_position=is_closing_position
        )
        
        # Проверка ликвидации (дополнительная проверка перед ребалансировкой)
        if hasattr(self.state, 'short_position') and abs(self.state.short_position) > 0:
            is_liquidation_risk, liquidation_price, risk_level_pct = self.check_liquidation_risk(
                balance=self.hyper_api.get_balance(),
                position_size=self.state.short_position,
                entry_price=self.state.entry_price if hasattr(self.state, 'entry_price') and self.state.entry_price > 0 else current_price,
                current_price=current_price,
                leverage=CONFIG.get("hyperliquid_leverage", 5.0)
            )
            if is_liquidation_risk and risk_level_pct > 2.0:  # Блокируем только при высоком риске
                logger.critical(f"[Risk] LIQUIDATION RISK! Current: {current_price:.6f}, Liquidation: {liquidation_price:.6f}, Risk: {risk_level_pct:.2f}%")
                can_trade = False
                risk_reason = f"Риск ликвидации ({risk_level_pct:.2f}% до ликвидации, цена: {liquidation_price:.6f})"
        
        if can_trade and self.circuit_breaker.should_allow_trade():
            logger.info(f"[Rebalance] ✅ Выполняем ребалансировку: delta_drift=${delta_drift_usdt:.2f} > threshold=${threshold_usdt:.2f}, delta=${delta_usd:.2f}")
            await self.execute_real_hedge(delta, current_price, is_critical=False)
            self.last_rebalance_time = current_time
        else:
            logger.warning(f"[Rebalance] Ребалансировка заблокирована: {risk_reason}")

    async def check_rebalance_v2(self, current_price: float, pool_price: float, hyper_price: float):
        """
        НОВАЯ АРХИТЕКТУРА: Ребалансировка через DecisionEngine
        
        Использует IL + gamma + delta + volatility context вместо сырой дельты
        """
        # НОВОЕ: BOOTSTRAP MODE - Блокировка ребалансировки
        if self.state.bootstrap_active:
            logger.debug("[Bootstrap] 🔒 Ребалансировка заблокирована в bootstrap режиме")
            return
        
        try:
            # КРИТИЧЕСКОЕ: Отменяем все открытые ордера перед ребалансировкой
            # Это предотвращает накопление неисполненных ордеров
            await self.cancel_all_open_orders(self.hyperliquid_coin)
            
            # 1. Обновляем IL и Gamma метрики
            il_metrics_obj, gamma_metrics_obj = self.update_il_and_gamma_metrics(pool_price)
            if not il_metrics_obj or not gamma_metrics_obj:
                logger.debug("[RebalanceV2] Не удалось получить IL/Gamma метрики, пропускаем")
                return
            
            # 2. Конвертируем в формат для DecisionEngine
            from decision_engine import ILMetrics, GammaMetrics, DeltaMetrics, RiskContext
            from risk_cost_engine import ILState, GammaState, DeltaState
            
            il_metrics = ILMetrics(
                current_il_usd=il_metrics_obj.current_il_usd,
                current_il_pct=il_metrics_obj.current_il_pct,
                il_slope=il_metrics_obj.il_slope,
                max_il_per_cycle=il_metrics_obj.max_il_per_cycle,
                il_budget_remaining=il_metrics_obj.il_budget_remaining
            )
            
            gamma_metrics = GammaMetrics(
                gamma_exposure=gamma_metrics_obj.gamma_exposure,
                gamma_pressure=gamma_metrics_obj.gamma_pressure,
                price_velocity=gamma_metrics_obj.price_velocity,
                atr=gamma_metrics_obj.atr,
                market_regime=gamma_metrics_obj.market_regime
            )
            
            # 3. Получаем delta метрики
            lp_aster = self.state.lp_aster_exposure if hasattr(self.state, 'lp_aster_exposure') else 0.0
            try:
                real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                real_short = 0.0
                for pos in real_positions:
                    pos_size = pos.get("size", 0)
                    if pos_size < 0:
                        real_short += abs(pos_size)
            except:
                real_short = abs(self.state.short_position) if hasattr(self.state, 'short_position') else 0.0
            
            # КРИТИЧЕСКОЕ: Разделение дельт на absolute и strategy
            # Absolute Delta (для защиты)
            absolute_delta_aster = lp_aster - real_short
            absolute_delta_usd = abs(absolute_delta_aster * current_price)
            
            # Получаем threshold и hedge_ratio для strategy delta
            current_capital = self.state.total_equity if hasattr(self.state, 'total_equity') and self.state.total_equity > 0 else 1000.0
            position_value_usd = lp_aster * pool_price if pool_price > 0 else 0.0
            try:
                params = self.adaptive_capital_manager.get_current_params(
                    capital=current_capital,
                    volatility=gamma_metrics_obj.volatility,
                    funding_rate=self.hyper_ws.funding8h if hasattr(self.hyper_ws, 'funding8h') and self.hyper_ws.funding8h is not None else 0.0,
                    atr_pct=gamma_metrics_obj.atr / current_price if current_price > 0 else 0.05
                )
                threshold_usd = params.threshold_usdt
                hedge_ratio = params.hedge_ratio
            except:
                threshold_usd = 140.0
                hedge_ratio = 0.85  # Fallback
            
            # Strategy Delta (для плановых ребалансов)
            target_short_aster = lp_aster * hedge_ratio
            strategy_delta_aster = target_short_aster - real_short
            strategy_delta_usd = abs(strategy_delta_aster * current_price)
            
            safe_delta_band = (-threshold_usd / current_price, threshold_usd / current_price) if current_price > 0 else (-100.0, 100.0)
            
            # Обратная совместимость (deprecated)
            delta_drift_aster = absolute_delta_aster
            delta_drift_usd = absolute_delta_usd
            
            delta_metrics = DeltaMetrics(
                lp_delta_aster=lp_aster,
                hedge_delta_aster=real_short,
                delta_drift_aster=delta_drift_aster,  # Deprecated
                delta_drift_usd=delta_drift_usd,  # Deprecated
                safe_delta_band=safe_delta_band,
                absolute_delta_aster=absolute_delta_aster,
                absolute_delta_usd=absolute_delta_usd,
                strategy_delta_aster=strategy_delta_aster,
                strategy_delta_usd=strategy_delta_usd,
                target_short_aster=target_short_aster
            )
            
            # 4. Создаем Risk Context
            volatility = gamma_metrics_obj.volatility
            volatility_trend = "increasing" if gamma_metrics_obj.price_velocity > 0 else "decreasing" if gamma_metrics_obj.price_velocity < 0 else "stable"
            funding_rate = self.hyper_ws.funding8h if hasattr(self.hyper_ws, 'funding8h') and self.hyper_ws.funding8h is not None else 0.0
            
            # Position age (упрощенно)
            position_age_hours = 24.0  # TODO: рассчитать реальный возраст
            
            # Time in range (упрощенно)
            time_in_range_pct = 0.8  # TODO: рассчитать реальный TIR
            
            # Recent rebalance count
            recent_rebalance_count = len(self.decision_engine.rebalance_history)
            
            risk_context = RiskContext(
                volatility=volatility,
                volatility_trend=volatility_trend,
                funding_rate=funding_rate,
                position_age_hours=position_age_hours,
                time_in_range_pct=time_in_range_pct,
                recent_rebalance_count=recent_rebalance_count
            )
            
            # ===== PROFIT-FIRST ARCHITECTURE INTEGRATION (MVP-1, MVP-2) =====
            # Проверяем здоровье стратегии и edge decay перед принятием решений
            if self.strategy_controller is not None and self.edge_model is not None:
                # Получаем метрики для health/decay детекторов
                realized_fees = self.profitability_calculator.total_fees_collected if hasattr(self, 'profitability_calculator') else 0.0
                expected_fees = il_metrics_obj.expected_fees_24h if hasattr(il_metrics_obj, 'expected_fees_24h') else 0.0
                costs = il_metrics_obj.rebalance_costs_total if hasattr(il_metrics_obj, 'rebalance_costs_total') else 0.0
                gross_pnl = realized_fees  # Упрощенно
                net_pnl = gross_pnl - costs
                drawdown_pct = self.profitability_calculator.max_drawdown_pct if hasattr(self, 'profitability_calculator') else 0.0
                
                # ===== MVP-2: BUILD UNIVERSE И ВЫБОР ЛУЧШЕГО КАНДИДАТА =====
                best_candidate = None
                best_edge_score = 0.0
                candidate_scores = []
                
                try:
                    from universe_builder import Candidate, Chain
                    
                    # 1. Строим universe доступных кандидатов
                    if self.universe_builder is not None:
                        candidates = self.universe_builder.build_universe(chain=Chain.BSC)
                        logger.debug(f"[UniverseBuilder] Найдено {len(candidates)} eligible кандидатов")
                    else:
                        candidates = []
                    
                    # 2. Добавляем текущий пул в список кандидатов (если его нет в universe)
                    pool_info = self.metrics_config.pool
                    current_pool_address = pool_info.dex.pool_address
                    position_value_usd_for_edge = lp_aster * pool_price if pool_price > 0 else 0.0
                    lp_tvl_usd = position_value_usd_for_edge * 10  # Упрощенно: TVL = 10x позиции
                    lp_volume_24h_usd = lp_tvl_usd * 0.1  # Упрощенно: объем = 10% TVL
                    lp_fee_rate = pool_info.dex.fee_tier / 1_000_000  # fee_tier в basis points
                    
                    current_candidate = Candidate(
                        chain=Chain.BSC,
                        pool_address=current_pool_address,
                        token0_symbol=pool_info.token0.symbol,
                        token1_symbol=pool_info.token1.symbol,
                        hedge_instrument=self.hyperliquid_coin,
                        base_token_symbol=pool_info.token0.symbol if pool_info.token0_is_base else pool_info.token1.symbol,
                        lp_tvl_usd=lp_tvl_usd,
                        lp_volume_24h_usd=lp_volume_24h_usd,
                        lp_fee_rate=lp_fee_rate,
                        hedge_volume_24h_usd=lp_volume_24h_usd * 2,  # Упрощенно
                        hedge_funding_rate=funding_rate,
                        estimated_gas_cost_usd=5.0  # TODO: получить из конфига
                    )
                    current_candidate.is_eligible = True  # Текущий пул всегда eligible
                    
                    # Добавляем текущий пул если его нет в candidates
                    if not any(c.pool_address == current_pool_address for c in candidates):
                        candidates.append(current_candidate)
                    
                    # 3. Вычисляем EdgeScore для каждого кандидата
                    for candidate in candidates:
                        try:
                            # Оцениваем IL за горизонт (используем il_slope для текущего пула, для других - упрощенно)
                            if candidate.pool_address == current_pool_address:
                                il_estimate_pct = abs(il_metrics.il_slope) * self.edge_model.horizon_hours / position_value_usd_for_edge * 100 if position_value_usd_for_edge > 0 else 0.0
                                gamma_estimate = gamma_metrics.gamma_pressure * position_value_usd_for_edge * 0.01
                            else:
                                # Для других пулов используем упрощенные оценки
                                il_estimate_pct = 0.5  # Упрощенно: 0.5% IL
                                gamma_estimate = 0.0  # Упрощенно: нет gamma
                            
                            # Ожидаемая частота ребалансировок
                            rebalance_frequency = recent_rebalance_count / 24.0 if recent_rebalance_count > 0 else 0.5
                            
                            # Размер позиции (% от капитала) - для других пулов используем минимальный
                            if candidate.pool_address == current_pool_address:
                                position_size_pct = position_value_usd / current_capital if current_capital > 0 else 0.5
                            else:
                                position_size_pct = 0.1  # Упрощенно: 10% для новых пулов
                            
                            # Вычисляем Edge через EdgeModel
                            edge_metrics = self.edge_model.compute_edge(
                                capital=current_capital,
                                candidate=candidate,
                                current_price=pool_price,
                                volatility=volatility,
                                funding_rate=candidate.hedge_funding_rate if candidate.hedge_funding_rate != 0 else funding_rate,
                                il_estimate=il_estimate_pct,
                                gamma_estimate=gamma_estimate,
                                rebalance_frequency=rebalance_frequency,
                                position_size_pct=min(position_size_pct, 1.0)
                            )
                            
                            candidate_scores.append({
                                'candidate': candidate,
                                'edge_score': edge_metrics.edge_score,
                                'edge_metrics': edge_metrics,
                                'expected_return': edge_metrics.edge,  # μ
                                'variance': edge_metrics.risk_penalty * 2.0,  # σ² (упрощенно)
                                'candidate_id': candidate.pool_address
                            })
                            
                            logger.debug(
                                f"[EdgeModel] Кандидат {candidate.pool_address[:8]}... EdgeScore={edge_metrics.edge_score:.4f}, "
                                f"ExpectedNetPnL=${edge_metrics.expected_net_pnl:.2f}"
                            )
                        except Exception as e:
                            logger.warning(f"[EdgeModel] Ошибка расчета EdgeScore для кандидата {candidate.pool_address}: {e}")
                            continue
                    
                        # 4. Выбираем лучший кандидат по EdgeScore и логируем top-N для Research
                        if candidate_scores:
                            # Сортируем по edge_score (descending)
                            sorted_candidates = sorted(candidate_scores, key=lambda x: x['edge_score'], reverse=True)
                        
                        # ===== WALK-FORWARD ROBUSTNESS EVALUATION (RESEARCH) =====
                        # Выполняем walk-forward evaluation для top-N кандидатов
                        try:
                            from walk_forward_evaluator import WalkForwardEvaluator
                            from metrics_history import MetricsHistory
                            
                            robustness_config = CONFIG.get("robustness", {})
                            if robustness_config.get("enabled", True):  # По умолчанию включено
                                # PHASE 3: Передаем metrics_ledger в WalkForwardEvaluator
                                wf_evaluator = WalkForwardEvaluator(
                                    lookback_days=robustness_config.get("opt_lookback_days", 30),
                                    train_days=robustness_config.get("wf_train_days", 21),
                                    oos_days=robustness_config.get("wf_oos_days", 7),
                                    metrics_ledger=self.metrics_ledger,
                                    step_days=robustness_config.get("wf_step_days", 7),
                                    objective_weights=robustness_config.get("wf_objective_weights", {})
                                )
                                
                                # Загружаем исторические метрики (если доступны)
                                metrics_history = MetricsHistory()
                                historical_metrics = metrics_history.history if hasattr(metrics_history, 'history') else None
                                
                                # Оцениваем top-N кандидатов (например, top 10)
                                top_n_for_wf = min(10, len(sorted_candidates))
                                wf_results = {}
                                
                                for candidate_data in sorted_candidates[:top_n_for_wf]:
                                    candidate = candidate_data['candidate']
                                    try:
                                        oos_report = wf_evaluator.evaluate_candidate_walk_forward(
                                            candidate=candidate,
                                            candidate_id=candidate.pool_address,
                                            historical_metrics=historical_metrics
                                        )
                                        
                                        # Проверяем robustness
                                        is_robust, reasons = wf_evaluator.is_candidate_robust(
                                            oos_report,
                                            min_windows=robustness_config.get("wf_min_windows", 3),
                                            max_drawdown_cap=robustness_config.get("wf_max_drawdown_cap", 0.12),
                                            min_median_edge=robustness_config.get("wf_min_median_edge", 0.0),
                                            stability_threshold=robustness_config.get("wf_stability_threshold", 0.6)
                                        )
                                        
                                        wf_results[candidate.pool_address] = {
                                            'oos_report': oos_report,
                                            'is_robust': is_robust,
                                            'reasons': reasons,
                                            'robust_score': oos_report.robust_score
                                        }
                                        
                                        # Сохраняем OOS отчет (опционально)
                                        if is_robust:
                                            import json
                                            from pathlib import Path
                                            reports_dir = Path("research/reports")
                                            reports_dir.mkdir(parents=True, exist_ok=True)
                                            report_path = reports_dir / f"oos_report_{candidate.pool_address[:16]}_{oos_report.created_at[:10]}.json"
                                            with open(report_path, 'w') as f:
                                                json.dump({
                                                    'candidate_id': candidate.pool_address,
                                                    'windows_count': oos_report.windows_count,
                                                    'robust_score': oos_report.robust_score,
                                                    'stability_score': oos_report.stability_score,
                                                    'median_oos_net_pnl': oos_report.median_oos_net_pnl,
                                                    'max_oos_drawdown': oos_report.max_oos_drawdown,
                                                    'windows': [
                                                        {
                                                            'oos_start': w.window.oos_start.isoformat(),
                                                            'oos_end': w.window.oos_end.isoformat(),
                                                            'oos_score': w.oos_score,
                                                            'oos_net_pnl': w.oos_net_pnl,
                                                            'oos_max_drawdown': w.oos_max_drawdown
                                                        }
                                                        for w in oos_report.windows
                                                    ]
                                                }, f, indent=2)
                                        
                                    except Exception as e:
                                        logger.warning(f"[WalkForward] Ошибка оценки кандидата {candidate.pool_address[:8]}: {e}")
                                        continue
                                
                                # Переранжируем по robust_score (если доступен)
                                if wf_results:
                                    for candidate_data in sorted_candidates:
                                        candidate_addr = candidate_data['candidate'].pool_address
                                        if candidate_addr in wf_results:
                                            candidate_data['robust_score'] = wf_results[candidate_addr]['robust_score']
                                            candidate_data['oos_report'] = wf_results[candidate_addr]['oos_report']
                                            candidate_data['is_robust'] = wf_results[candidate_addr]['is_robust']
                                        else:
                                            candidate_data['robust_score'] = None
                                            candidate_data['is_robust'] = False
                                    
                                    # Сортируем с приоритетом robust_score (если доступен)
                                    def sort_key(c):
                                        robust = c.get('robust_score')
                                        edge = c.get('edge_score', 0.0)
                                        # Если есть robust_score, используем его, иначе edge_score
                                        return robust if robust is not None else edge
                                    
                                    sorted_candidates = sorted(sorted_candidates, key=sort_key, reverse=True)
                                    
                                    logger.info(
                                        f"[WalkForward] Оценено {len(wf_results)} кандидатов, "
                                        f"робустных: {sum(1 for r in wf_results.values() if r['is_robust'])}"
                                    )
                                
                        except ImportError as e:
                            logger.debug(f"[WalkForward] Модуль не найден: {e}. Пропускаем walk-forward evaluation.")
                        except Exception as e:
                            logger.warning(f"[WalkForward] Ошибка walk-forward evaluation: {e}", exc_info=True)
                        
                        best_candidate_data = sorted_candidates[0]
                        best_candidate = best_candidate_data['candidate']
                        best_edge_score = best_candidate_data['edge_score']
                        best_robust_score = best_candidate_data.get('robust_score')
                        
                        logger.info(
                            f"[UniverseBuilder] Лучший кандидат: {best_candidate.pool_address[:8]}... "
                            f"EdgeScore={best_edge_score:.4f}, "
                            f"RobustScore={best_robust_score:.4f if best_robust_score is not None else 'N/A'}, "
                            f"всего кандидатов={len(candidate_scores)}"
                        )
                        
                        # ===== RESEARCH DISCOVERY LOGGING =====
                        # Логируем top-N кандидатов для анализа неторгуемых возможностей
                        try:
                            from research_discovery_logger import DiscoveryLogger, DiscoveryRecord, UntradeableReason
                            from universe_builder import Chain
                            
                            discovery_config = CONFIG.get("discovery", {})
                            top_n = discovery_config.get("top_n", 20)
                            enabled_chains = discovery_config.get("enabled_chains", ["BSC"])
                            enabled_hedge_venues = discovery_config.get("enabled_hedge_venues", ["Hyperliquid"])
                            
                            # Инициализируем logger (если еще не инициализирован)
                            if not hasattr(self, 'discovery_logger'):
                                log_path = discovery_config.get("log_path", "research/discovery_log.jsonl")
                                self.discovery_logger = DiscoveryLogger(log_path=log_path)
                            
                            # Генерируем run_id
                            run_id = self.discovery_logger.make_run_id()
                            now_utc = self.discovery_logger.now_utc_iso()
                            
                            # Получаем regime
                            regime_str = "range"  # Fallback
                            if hasattr(self, 'regime_detector') and pool_price:
                                try:
                                    regime_metrics = self.regime_detector.detect_regime(pool_price)
                                    regime_str = regime_metrics.regime
                                except:
                                    pass
                            
                            # Логируем top-N кандидатов
                            discovery_records = []
                            for rank, candidate_data in enumerate(sorted_candidates[:top_n], start=1):
                                candidate = candidate_data['candidate']
                                edge_metrics = candidate_data.get('edge_metrics')
                                
                                # Определяем tradeable/untradeable
                                candidate_chain_str = candidate.chain.value if isinstance(candidate.chain, Chain) else str(candidate.chain)
                                enabled_chains_str = enabled_chains  # Уже строки из конфига
                                
                                # Проверяем наличие hedge инструмента: проверяем, что есть hedge_instrument и что hedge venue включен
                                has_hedge_instrument = (
                                    candidate.hedge_instrument and 
                                    candidate.hedge_instrument.strip() != "" and
                                    len(enabled_hedge_venues) > 0  # Есть включенные hedge venues
                                )
                                
                                tradeable, untradeable_reason = self.discovery_logger.determine_untradeable_reason(
                                    chain=candidate_chain_str,
                                    enabled_chains=enabled_chains_str,
                                    has_hedge_instrument=has_hedge_instrument,
                                    has_capital_on_chain=None,  # Будет определено через enabled_chains
                                    enabled_hedge_venues=enabled_hedge_venues
                                )
                                
                                # Rank in chain (упрощенно, можно улучшить)
                                rank_in_chain = rank  # TODO: группировать по цепи
                                
                                # Estimated costs
                                estimated_costs = {
                                    "gas_cost": candidate.estimated_gas_cost_usd if candidate.estimated_gas_cost_usd else 0.0,
                                    "slippage_cost": 0.0,  # TODO: вычислить из edge_metrics
                                    "funding_cost": abs(edge_metrics.expected_funding_cost) if edge_metrics else 0.0,
                                    "rebalance_cost": edge_metrics.expected_rebalance_costs if edge_metrics else 0.0
                                }
                                
                                # Получаем walk-forward метрики (если доступны)
                                oos_report = candidate_data.get('oos_report')
                                robust_score = candidate_data.get('robust_score')
                                
                                # Создаем запись
                                record = DiscoveryRecord(
                                    timestamp_utc=now_utc,
                                    run_id=run_id,
                                    chain=candidate.chain.value if isinstance(candidate.chain, Chain) else str(candidate.chain),
                                    lp_venue="PancakeSwap",  # TODO: определить из candidate
                                    pool_id=candidate.pool_address,
                                    pair=f"{candidate.token0_symbol}/{candidate.token1_symbol}",
                                    hedge_venue="Hyperliquid",  # TODO: определить из candidate
                                    hedge_instrument=candidate.hedge_instrument,
                                    tradeable=tradeable,
                                    untradeable_reason=untradeable_reason,
                                    expected_edge=edge_metrics.edge if edge_metrics else 0.0,
                                    edge_score_norm=edge_metrics.edge_score_normalized if edge_metrics else candidate_data.get('edge_score', 0.0),
                                    expected_net_pnl=edge_metrics.expected_net_pnl if edge_metrics else 0.0,
                                    horizon_hours=self.edge_model.horizon_hours if self.edge_model else 24,
                                    confidence=0.7,  # TODO: вычислить confidence
                                    regime=regime_str,
                                    rank_global=rank,
                                    rank_in_chain=rank_in_chain,
                                    estimated_costs=estimated_costs,
                                    profile_id=None,  # TODO: если есть профиль
                                    oos_report_path=f"research/reports/oos_report_{candidate.pool_address[:16]}_{now_utc[:10]}.json" if oos_report else None,
                                    # Walk-forward robustness метрики
                                    lookback_days=30 if oos_report else None,
                                    windows_count=oos_report.windows_count if oos_report else None,
                                    robust_score=robust_score,
                                    stability_score=oos_report.stability_score if oos_report else None,
                                    median_oos_net_pnl=oos_report.median_oos_net_pnl if oos_report else None,
                                    max_oos_drawdown=oos_report.max_oos_drawdown if oos_report else None
                                )
                                discovery_records.append(record)
                            
                            # Записываем все записи
                            if discovery_records:
                                self.discovery_logger.log_many(discovery_records)
                                logger.debug(f"[DiscoveryLogger] Записано {len(discovery_records)} записей в discovery log (run_id: {run_id})")
                        except ImportError as e:
                            logger.debug(f"[DiscoveryLogger] Модуль не найден: {e}. Пропускаем логирование.")
                        except Exception as e:
                            logger.warning(f"[DiscoveryLogger] Ошибка логирования discovery: {e}", exc_info=True)
                        
                        # 5. Используем Capital Allocator для распределения капитала
                        if self.allocation_engine is not None and len(candidate_scores) > 0:
                            allocations = self.allocation_engine.allocate(
                                total_capital=current_capital,
                                candidates=candidate_scores,
                                current_drawdown_pct=drawdown_pct
                            )
                            
                            if allocations:
                                logger.info(f"[AllocationEngine] Распределено {len(allocations)} аллокаций")
                                # Сохраняем аллокации для использования в decision
                                self.state.profit_first_allocations = allocations
                                
                                # Проверяем нужно ли переключиться на другой пул
                                # Используем SwitchDecisionEngine для anti-churn логики
                                if best_candidate.pool_address != current_pool_address and self.switch_decision_engine is not None:
                                    # Получаем expected_net_pnl для текущего и нового кандидата
                                    best_edge_metrics = best_candidate_data.get('edge_metrics')
                                    expected_net_pnl_new = best_edge_metrics.expected_net_pnl if best_edge_metrics else 0.0
                                    
                                    current_candidate_data = next((c for c in candidate_scores if c['candidate'].pool_address == current_pool_address), None)
                                    expected_net_pnl_current = current_candidate_data.get('edge_metrics').expected_net_pnl if current_candidate_data and current_candidate_data.get('edge_metrics') else 0.0
                                    
                                    # Получаем regime для передачи в SwitchDecisionEngine
                                    regime_str = "range"  # Fallback
                                    if hasattr(self, 'regime_detector') and pool_price:
                                        try:
                                            regime_metrics = self.regime_detector.detect_regime(pool_price)
                                            regime_str = regime_metrics.regime
                                        except Exception as e:
                                            logger.debug(f"[SwitchDecision] Ошибка получения regime: {e}, используем fallback 'range'")
                                    
                                    # Получаем FSM state
                                    from strategy_controller import StrategyControllerFSM, StrategyState
                                    fsm_state = self.strategy_controller.get_current_state() if self.strategy_controller else StrategyState.NORMAL
                                    
                                    # Размер позиции для расчета switch cost
                                    position_size_usd = position_value_usd_for_edge if position_value_usd_for_edge > 0 else current_capital * 0.5
                                    
                                    # Обновляем состояние persistence (проверяем, остался ли кандидат лучшим)
                                    current_time = time.time()
                                    if self.state.current_candidate_id != best_candidate.pool_address:
                                        # Новый кандидат стал лучшим
                                        self.state.candidate_best_since_timestamp = current_time
                                        self.state.consecutive_best_counter = 1
                                    elif self.state.candidate_best_since_timestamp is None:
                                        # Первый раз видим этого кандидата
                                        self.state.candidate_best_since_timestamp = current_time
                                        self.state.consecutive_best_counter = 1
                                    else:
                                        # Кандидат остается лучшим
                                        self.state.consecutive_best_counter += 1
                                    
                                    # Принимаем решение о переключении
                                    switch_decision = self.switch_decision_engine.decide(
                                        current_candidate_id=self.state.current_candidate_id,
                                        new_candidate=best_candidate,
                                        expected_net_pnl_current=expected_net_pnl_current,
                                        expected_net_pnl_new=expected_net_pnl_new,
                                        position_size_usd=position_size_usd,
                                        regime=regime_str,
                                        fsm_state=fsm_state,
                                        last_switch_timestamp=self.state.last_switch_timestamp,
                                        candidate_best_since_timestamp=self.state.candidate_best_since_timestamp,
                                        consecutive_best_counter=self.state.consecutive_best_counter,
                                        current_time=current_time
                                    )
                                    
                                    # Логируем решение
                                    logger.info(
                                        f"[SwitchDecision] Решение: allowed={switch_decision.allowed}, reason={switch_decision.reason.value}, "
                                        f"delta_pnl=${switch_decision.delta_expected_net_pnl:.2f}, "
                                        f"switch_cost=${switch_decision.switch_cost:.2f}, "
                                        f"safety_multiplier={switch_decision.safety_multiplier:.2f}, "
                                        f"cooldown_remaining={switch_decision.cooldown_remaining_sec}s, "
                                        f"persistence_ok={switch_decision.persistence_ok}, "
                                        f"min_improvement_ok={switch_decision.min_improvement_ok}"
                                    )
                                    
                                    # Если переключение разрешено, инициируем миграцию
                                    if switch_decision.allowed:
                                        logger.info(
                                            f"[SwitchDecision] ✅ Переключение разрешено на пул {best_candidate.pool_address[:8]}... "
                                            f"Ожидаемая выгода: ${switch_decision.delta_expected_net_pnl:.2f}"
                                        )
                                        
                                        # Инициируем staged migration (упрощенная версия)
                                        migration_context = {
                                            'from_candidate_id': self.state.current_candidate_id,
                                            'to_candidate_id': best_candidate.pool_address,
                                            'stage': 1,
                                            'stage_start_timestamp': current_time
                                        }
                                        self.state.migration_context = migration_context
                                        self.state.current_candidate_id = best_candidate.pool_address
                                        self.state.last_switch_timestamp = current_time
                                        self.state.candidate_best_since_timestamp = None
                                        self.state.consecutive_best_counter = 0
                                        
                                        logger.info(
                                            f"[SwitchDecision] Миграция начата: stage={migration_context['stage']}, "
                                            f"from={migration_context['from_candidate_id'][:8] if migration_context['from_candidate_id'] else 'None'}..., "
                                            f"to={migration_context['to_candidate_id'][:8]}..."
                                        )
                                        # TODO: Реализовать фактическое переключение пула через staged migration
                                        # self.switch_to_pool(best_candidate, migration_context)
                                    else:
                                        logger.debug(
                                            f"[SwitchDecision] ❌ Переключение блокировано: {switch_decision.reason.value}"
                                        )
                                        
                                        # Обновляем current_candidate_id если он еще не установлен (первый запуск)
                                        if self.state.current_candidate_id is None:
                                            self.state.current_candidate_id = current_pool_address
                                elif best_candidate.pool_address == current_pool_address:
                                    # Обновляем current_candidate_id если он еще не установлен
                                    if self.state.current_candidate_id is None:
                                        self.state.current_candidate_id = current_pool_address
                    else:
                        logger.warning("[UniverseBuilder] Нет валидных кандидатов")
                        best_edge_score = 0.0
                        
                except Exception as e:
                    logger.warning(f"[UniverseBuilder] Ошибка построения universe: {e}, используем текущий пул")
                    best_edge_score = 0.0
                
                # Используем best_edge_score для health/decay проверок
                edge_score = best_edge_score
                
                # Проверяем health
                health_metrics = self.health_monitor.check_health(
                    edge_score=edge_score,
                    realized_fees=realized_fees,
                    expected_fees=expected_fees,
                    costs=costs,
                    gross_pnl=gross_pnl,
                    net_pnl=net_pnl,
                    drawdown_pct=drawdown_pct
                )
                
                # Проверяем decay
                decay_metrics = self.decay_detector.check_decay(
                    edge_score=edge_score,
                    realized_fees=realized_fees,
                    expected_fees=expected_fees,
                    costs=costs,
                    gross_pnl=gross_pnl,
                    net_pnl=net_pnl,
                    drawdown_pct=drawdown_pct
                )
                
                # Проверяем и обновляем staged migration (если активна)
                if self.state.migration_context is not None:
                    self._check_staged_migration_progress(
                        current_time=time.time(),
                        edge_score=edge_score,
                        health_signal=health_metrics.signal if hasattr(health_metrics, 'signal') else 'healthy',
                        decay_signal=decay_metrics.signal if hasattr(decay_metrics, 'signal') else 'clear',
                        fsm_state=self.strategy_controller.get_current_state() if self.strategy_controller else None
                    )
                
                # Обновляем FSM
                transition = self.strategy_controller.update_state(
                    health_signal=health_metrics.signal,
                    decay_signal=decay_metrics.signal,
                    drawdown_pct=drawdown_pct,
                    edge_score=edge_score
                )
                
                if transition:
                    logger.warning(f"[ProfitFirst] Переход состояния: {transition.from_state.value} → {transition.to_state.value}, причина: {transition.reason}")
                
                # Получаем разрешенные действия
                allowed_actions = self.strategy_controller.get_allowed_actions()
                
                if not allowed_actions.get('can_trade', True):
                    logger.warning(f"[ProfitFirst] Торговля заблокирована FSM (состояние: {self.strategy_controller.get_current_state().value})")
                    return
                
                if not allowed_actions.get('can_rebalance', True):
                    logger.warning(f"[ProfitFirst] Ребалансировка заблокирована FSM (состояние: {self.strategy_controller.get_current_state().value})")
                    return
                
                # Применяем capital multiplier
                capital_multiplier = allowed_actions.get('capital_multiplier', 1.0)
                if capital_multiplier < 1.0:
                    logger.info(f"[ProfitFirst] Capital multiplier: {capital_multiplier:.2f} (состояние: {self.strategy_controller.get_current_state().value})")
                
                # STEP 1: Сохраняем sizing multipliers в state
                # Получаем текущий пул для lookup allocation_multiplier
                pool_info = self.metrics_config.pool
                current_pool_address = pool_info.dex.pool_address
                
                # Получаем allocation_multiplier из profit_first_allocations
                allocation_multiplier = 1.0
                if hasattr(self.state, 'profit_first_allocations') and self.state.profit_first_allocations:
                    from capital_allocator import Allocation
                    current_allocation = next((a for a in self.state.profit_first_allocations if a.candidate_id == current_pool_address), None)
                    if current_allocation:
                        allocation_multiplier = current_allocation.allocation_pct / 100.0  # Конвертируем % в множитель
                
                # Получаем drawdown_throttle из AllocationEngine
                drawdown_throttle = 1.0
                if self.allocation_engine is not None:
                    drawdown_throttle = self.allocation_engine.get_drawdown_throttle_factor(drawdown_pct)
                
                # Вычисляем final_multiplier
                final_multiplier = capital_multiplier * allocation_multiplier * drawdown_throttle
                
                # Сохраняем множители в state
                self.state.profit_first_capital_multiplier = capital_multiplier
                self.state.profit_first_allocation_multiplier = allocation_multiplier
                self.state.profit_first_drawdown_throttle = drawdown_throttle
                self.state.profit_first_final_multiplier = final_multiplier
                
                logger.info(
                    f"[ProfitFirst] Sizing multipliers: capital={capital_multiplier:.3f}, "
                    f"allocation={allocation_multiplier:.3f}, drawdown_throttle={drawdown_throttle:.3f}, "
                    f"final={final_multiplier:.3f}"
                )
            # ===== END PROFIT-FIRST ARCHITECTURE INTEGRATION =====
            
            # 5. Рассчитываем risk cost
            il_state = ILState(
                current_il_usd=il_metrics.current_il_usd,
                current_il_pct=il_metrics.current_il_pct,
                il_slope=il_metrics.il_slope,
                max_il_per_cycle=il_metrics.max_il_per_cycle,
                il_history=[snapshot.il_usd for snapshot in il_metrics_obj.il_history[-100:]]
            )
            
            gamma_state = GammaState(
                gamma_exposure=gamma_metrics.gamma_exposure,
                gamma_pressure=gamma_metrics.gamma_pressure,
                price_velocity=gamma_metrics.price_velocity,
                atr=gamma_metrics.atr,
                volatility=volatility
            )
            
            delta_state = DeltaState(
                lp_delta_aster=delta_metrics.lp_delta_aster,
                hedge_delta_aster=delta_metrics.hedge_delta_aster,
                delta_drift_aster=delta_metrics.delta_drift_aster,
                delta_drift_usd=delta_metrics.delta_drift_usd,
                safe_delta_band=delta_metrics.safe_delta_band
            )
            
            position_value_usd = lp_aster * current_price if current_price > 0 else 0.0
            risk_cost = self.risk_cost_engine.calculate_total_risk_cost(
                il_state=il_state,
                gamma_state=gamma_state,
                delta_state=delta_state,
                position_value_usd=position_value_usd,
                current_price=current_price,
                threshold_usd=threshold_usd
            )
            
            # Сохраняем risk cost в state
            self.state.risk_cost_usd = risk_cost.total_risk_cost_usd
            
            # 6. Получаем решение от DecisionEngine
            decision = self.decision_engine.make_decision(
                il_metrics=il_metrics,
                gamma_metrics=gamma_metrics,
                delta_metrics=delta_metrics,
                risk_context=risk_context,
                risk_cost=risk_cost.total_risk_cost_usd,
                current_price=current_price
            )
            
            # Сохраняем решение в state
            self.state.last_decision = {
                "action": decision.action.value,
                "size_aster": decision.size_aster,
                "urgency": decision.urgency,
                "reason": decision.reason,
                "risk_cost": risk_cost.total_risk_cost_usd,
                "confidence": decision.confidence
            }
            
            # 7. HARDENING: Логируем решение с детализацией
            logger.info(
                f"[DecisionEngine] decision_action={decision.action.value}, "
                f"decision_reason={decision.reason}, "
                f"size_aster={decision.size_aster:.4f}, "
                f"urgency={decision.urgency:.2f}, "
                f"confidence={decision.confidence:.2f}"
            )
            logger.info(
                f"[RiskCost] risk_cost_components: "
                f"il_norm={risk_cost.breakdown.get('il', {}).get('il_norm', 0):.3f}, "
                f"gamma_norm={risk_cost.breakdown.get('gamma', {}).get('gamma_norm', 0):.3f}, "
                f"delta_norm={risk_cost.breakdown.get('delta', {}).get('delta_norm', 0):.3f}, "
                f"total_risk_cost_usd=${risk_cost.total_risk_cost_usd:.2f}"
            )
            logger.info(
                f"[IL] current_il_usd=${il_metrics.current_il_usd:.2f}, "
                f"current_il_pct={il_metrics.current_il_pct:.2f}%, "
                f"il_slope={il_metrics.il_slope:.4f} USD/h, "
                f"il_budget_remaining=${il_metrics.il_budget_remaining:.2f}"
            )
            logger.info(
                f"[Gamma] gamma_pressure={gamma_metrics.gamma_pressure:.4f}, "
                f"market_regime={gamma_metrics.market_regime}, "
                f"price_velocity={gamma_metrics.price_velocity:.2f}%/h, "
                f"gamma_paid_for_IL={risk_cost.breakdown.get('gamma_paid_for_il', False)}"
            )
            
            # 8. ЭКОНОМИЧЕСКАЯ ПРОВЕРКА: benefit > costs * safety
            # Проверяем экономическую целесообразность ребалансировки
            if decision.action.value != "no_action" and self.edge_model is not None:
                try:
                    # Оцениваем expected benefit от ребалансировки
                    # Benefit = снижение risk_cost + улучшение edge
                    current_risk_cost = risk_cost.total_risk_cost_usd
                    
                    # Оцениваем risk_cost после ребалансировки (упрощенно: снижение на 50%)
                    expected_risk_cost_after = current_risk_cost * 0.5
                    expected_benefit = current_risk_cost - expected_risk_cost_after
                    
                    # НОВОЕ: Оцениваем costs ребалансировки используя RollingCostModel
                    rebalance_size_usd = abs(decision.size_aster * current_price)
                    
                    # Получаем затраты из RollingCostModel если доступен
                    if hasattr(self, 'rolling_cost_model') and self.rolling_cost_model:
                        try:
                            metrics = self.rolling_cost_model.get_cost_metrics()
                            gas_cost = metrics.gas_cost_usd
                            slippage_cost = rebalance_size_usd * (metrics.hedge_slippage_bps / 10000.0)
                            trading_fee = rebalance_size_usd * (metrics.hedge_fee_bps / 10000.0)
                            logger.debug(
                                f"[Rebalance] Используются эмпирические затраты: "
                                f"gas=${gas_cost:.2f}, slippage={metrics.hedge_slippage_bps:.1f}bps, "
                                f"fee={metrics.hedge_fee_bps:.1f}bps"
                            )
                        except Exception as e:
                            logger.warning(f"[Rebalance] Ошибка получения затрат из RollingCostModel: {e}, используем fallback")
                            gas_cost = 5.0
                            slippage_cost = rebalance_size_usd * 0.002
                            trading_fee = rebalance_size_usd * 0.00035
                    else:
                        # Fallback к консервативным значениям
                        gas_cost = 5.0
                        slippage_cost = rebalance_size_usd * 0.002  # 0.2% slippage
                        trading_fee = rebalance_size_usd * 0.00035  # 0.035% Hyperliquid fee
                    
                    total_rebalance_cost = gas_cost + slippage_cost + trading_fee
                    
                    # Safety multiplier из профиля (если есть)
                    safety_multiplier = 1.5  # По умолчанию
                    active_profile = self.profile_manager.get_active_profile() if self.profile_manager else None
                    if active_profile:
                        safety_multiplier = active_profile.rebalance_cost_multiplier
                    
                    # Проверка: benefit > costs * safety
                    min_benefit_required = total_rebalance_cost * safety_multiplier
                    
                    if expected_benefit < min_benefit_required:
                        logger.warning(
                            f"[ProfitFirst] Ребалансировка экономически нецелесообразна: "
                            f"expected_benefit=${expected_benefit:.2f} < required=${min_benefit_required:.2f} "
                            f"(costs=${total_rebalance_cost:.2f} * safety={safety_multiplier:.2f})"
                        )
                        # Отменяем решение
                        decision.action = RebalanceAction.NO_ACTION
                        decision.reason = f"Economic check failed: benefit ${expected_benefit:.2f} < required ${min_benefit_required:.2f}"
                    else:
                        logger.info(
                            f"[ProfitFirst] ✅ Экономическая проверка пройдена: "
                            f"benefit=${expected_benefit:.2f} > required=${min_benefit_required:.2f}"
                        )
                except Exception as e:
                    logger.warning(f"[ProfitFirst] Ошибка экономической проверки: {e}, пропускаем проверку")
            
            # 9. HARDENING: Safe Mode - ограничения на размер позиций
            safe_mode = CONFIG.get("safe_mode", True)
            if safe_mode and decision.action.value == "full_rebalance":
                # В safe mode запрещаем full_rebalance, используем partial
                logger.warning(f"[SafeMode] Full rebalance blocked in safe mode, using partial instead")
                decision.action = RebalanceAction.PARTIAL_REBALANCE
                decision.size_aster = decision.size_aster * 0.5  # 50% от полной ребалансировки
                decision.reason = f"Safe mode: {decision.reason}"
            
            # STEP 1: Применяем profit-first sizing multipliers к decision.size_aster
            base_size = decision.size_aster
            if hasattr(self.state, 'profit_first_final_multiplier') and self.state.profit_first_final_multiplier is not None:
                final_multiplier = self.state.profit_first_final_multiplier
                decision.size_aster = decision.size_aster * final_multiplier
                logger.info(
                    f"[ProfitFirst] Applied sizing multiplier: base_size={base_size:.4f}, "
                    f"final_multiplier={final_multiplier:.3f}, final_size={decision.size_aster:.4f}"
                )
            
            # 10. Выполняем решение
            if decision.action.value != "no_action":
                from decision_engine import RebalanceAction
                from soft_rebalance import RebalanceType
                
                # Создаем план ребалансировки
                if decision.action == RebalanceAction.PARTIAL_REBALANCE:
                    plan = self.soft_rebalancer.create_partial_rebalance_plan(
                        decision.size_aster, decision.reason
                    )
                elif decision.action == RebalanceAction.RISK_BLEED:
                    plan = self.soft_rebalancer.create_risk_bleed_plan(
                        risk_reduction_pct=0.3,  # 30% снижение риска
                        current_position_aster=real_short,
                        reason=decision.reason
                    )
                elif decision.action == RebalanceAction.FULL_REBALANCE:
                    # HARDENING: В safe mode запрещаем full_rebalance
                    if safe_mode:
                        logger.warning(f"[SafeMode] Full rebalance blocked in safe mode, using partial instead")
                        plan = self.soft_rebalancer.create_partial_rebalance_plan(
                            decision.size_aster, decision.reason
                        )
                    else:
                        # Для full rebalance используем TWAP если размер большой
                        if abs(decision.size_aster) > 100:
                            plan = self.soft_rebalancer.create_twap_plan(
                                decision.size_aster, num_chunks=3, reason=decision.reason
                            )
                        else:
                            plan = self.soft_rebalancer.create_partial_rebalance_plan(
                                decision.size_aster, decision.reason
                            )
                else:
                    # RANGE_UPDATE - не требует ребалансировки хеджа
                    logger.info(f"[DecisionEngine] Range update required: {decision.reason}")
                    # HARDENING: Логируем range_frozen_reason
                    if self.adaptive_range_v2.is_frozen:
                        logger.info(f"[AdaptiveRangeV2] range_frozen_reason={self.adaptive_range_v2.freeze_reason}")
                    return
                
                # Выполняем ребалансировку
                await self.execute_soft_rebalance(plan, current_price, risk_cost.total_risk_cost_usd, gamma_metrics.market_regime)
                
                # Записываем ребалансировку в DecisionEngine
                self.decision_engine.record_rebalance()
            
        except Exception as e:
            logger.error(f"[RebalanceV2] Ошибка в новой архитектуре ребалансировки: {e}", exc_info=True)
            # Fallback: просто логируем ошибку, не делаем ребалансировку при ошибке DecisionEngine
            logger.warning("[RebalanceV2] Ошибка в DecisionEngine, ребалансировка пропущена")

    async def execute_soft_rebalance(
        self, 
        plan, 
        current_price: float,
        current_risk_cost: float = 0.0,
        current_market_regime: str = "ranging"
    ):
        """
        HARDENING: Выполнение мягкой ребалансировки с защитой TWAP
        
        Args:
            plan: SoftRebalancePlan
            current_price: Текущая цена
            current_risk_cost: Текущая стоимость риска (для проверки отмены TWAP)
            current_market_regime: Текущий режим рынка (для проверки отмены TWAP)
        """
        try:
            from soft_rebalance import RebalanceType
            
            if plan.rebalance_type == RebalanceType.TWAP:
                # HARDENING: TWAP - регистрируем план с трекингом risk_cost и market_regime
                plan_id = self.soft_rebalancer.register_twap_plan(
                    plan, 
                    initial_risk_cost=current_risk_cost,
                    initial_market_regime=current_market_regime
                )
                logger.info(f"[SoftRebalance] TWAP план зарегистрирован: {plan_id}, {len(plan.chunks)} частей")
                
                # HARDENING: Проверяем, нужно ли отменить TWAP перед выполнением
                should_cancel, cancel_reason = self.soft_rebalancer.should_cancel_twap(
                    plan_id, current_risk_cost, current_market_regime, volatility_expansion=False
                )
                if should_cancel:
                    logger.warning(f"[SoftRebalance] twap_cancel_reason={cancel_reason}")
                    self.soft_rebalancer.cancel_twap_plan(plan_id, cancel_reason)
                    return
                
                # Выполняем первую часть немедленно
                should_execute, chunk_size = self.soft_rebalancer.execute_twap_chunk(plan_id, 0)
                if should_execute and chunk_size:
                    await self.execute_real_hedge(chunk_size, current_price, is_critical=False)
            else:
                # Partial, Reduce-only, Risk bleed - выполняем сразу
                await self.execute_real_hedge(plan.total_size_aster, current_price, is_critical=False)
                logger.info(f"[SoftRebalance] Выполнена {plan.rebalance_type.value}: {plan.total_size_aster:.4f} ASTER")
                
        except Exception as e:
            logger.error(f"[SoftRebalance] Ошибка выполнения мягкой ребалансировки: {e}", exc_info=True)

    async def execute_real_hedge(self, delta: float, current_price: float, is_critical: bool = False):
        try:
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Синхронизируем позицию ПЕРЕД расчетом дельты
            # Это предотвращает использование устаревших данных после предыдущей сделки
            try:
                await self.sync_position_with_exchange()
                logger.debug(f"[Hedge] Позиция синхронизирована перед ребалансировкой: {abs(self.state.short_position):.6f} ASTER")
            except Exception as e:
                logger.warning(f"[Hedge] Ошибка синхронизации перед ребалансировкой: {e}")
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Отменяем все открытые ордера перед размещением новых
            # Это предотвращает накопление неисполненных ордеров
            try:
                open_orders = self.hyper_api.get_open_orders()
                if open_orders:
                    logger.warning(f"[Hedge] ⚠️ Найдено {len(open_orders)} открытых ордеров. Отменяем их перед размещением нового хеджа...")
                    total_open_size = 0.0
                    for order in open_orders:
                        order_id = order.get("oid")
                        coin = order.get("coin", self.hyperliquid_coin)
                        order_size = float(order.get("sz", 0) or 0)
                        is_buy_order = order.get("side", "").upper() == "B"
                        
                        # Учитываем размер открытых ордеров для расчета реального хеджа
                        if coin == self.hyperliquid_coin and not is_buy_order:  # Short ордера (SELL)
                            total_open_size += order_size
                        
                        if order_id:
                            try:
                                self.hyper_api.cancel_order(coin, str(order_id))
                                logger.info(f"[Hedge] ✅ Отменен ордер {order_id} ({coin}, размер: {order_size:.2f} ASTER)")
                            except Exception as e:
                                logger.error(f"[Hedge] Ошибка отмены ордера {order_id}: {e}")
                    
                    if total_open_size > 0:
                        logger.warning(f"[Hedge] ⚠️ В открытых ордерах было {total_open_size:.2f} ASTER. Учитываем при расчете хеджа.")
                        # Синхронизируем позицию с учетом отмененных ордеров
                        await self.sync_position_with_exchange()
                    
                    await self._sleep_with_watchdog(2)  # Даем время на обработку отмены
            except Exception as e:
                logger.warning(f"[Hedge] Ошибка проверки/отмены открытых ордеров: {e}")
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Пересчитываем дельту после синхронизации
            # Это гарантирует, что используем актуальные данные после предыдущей сделки
            try:
                # Получаем актуальную позицию с биржи
                real_positions = self.hyper_api.get_positions(self.hyperliquid_coin)
                real_short = 0.0
                for pos in real_positions:
                    pos_size = pos.get("size", 0)
                    if pos_size < 0:
                        real_short += abs(pos_size)
                
                # Получаем актуальный LP exposure
                lp_aster = self.state.lp_aster_exposure if hasattr(self.state, 'lp_aster_exposure') else 0.0
                
                # Пересчитываем дельту на основе актуальных данных
                recalculated_delta = lp_aster - real_short
                
                # Если пересчитанная дельта сильно отличается от исходной - используем пересчитанную
                if abs(recalculated_delta - delta) > 10.0:  # Разница > 10 ASTER
                    logger.warning(f"[Hedge] ⚠️ Дельта изменилась после синхронизации: {delta:.6f} → {recalculated_delta:.6f} ASTER. Используем актуальную.")
                    delta = recalculated_delta
                    
                    # Проверяем, нужна ли еще ребалансировка
                    delta_drift_usdt = abs(delta) * current_price
                    try:
                        current_capital = self.state.total_equity if hasattr(self.state, 'total_equity') and self.state.total_equity > 0 else 1000.0
                        params = self.adaptive_capital_manager.get_current_params(
                            capital=current_capital,
                            volatility=0.05,
                            funding_rate=self.hyper_ws.funding8h if hasattr(self.hyper_ws, 'funding8h') and self.hyper_ws.funding8h is not None else 0.0,
                            atr_pct=0.05
                        )
                        threshold_usdt = params.threshold_usdt
                    except:
                        threshold_usdt = 140.0
                    
                    if delta_drift_usdt <= threshold_usdt:
                        logger.info(f"[Hedge] ✅ После синхронизации дельта {delta:.6f} ASTER (${delta_drift_usdt:.2f}) <= threshold ${threshold_usdt:.2f}. Ребалансировка не требуется.")
                        return
            except Exception as e:
                logger.warning(f"[Hedge] Ошибка пересчета дельты после синхронизации: {e}. Используем исходную дельту.")
            
            # КРИТИЧЕСКАЯ ПРОВЕРКА: Минимальная сумма ордера на Hyperliquid = 10 USDC
            MIN_ORDER_VALUE_USD = 10.0
            delta_value_usd = abs(delta) * current_price
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Для критической зоны или если дельта накопилась достаточно,
            # разрешаем попытку ребалансировки даже при дельте < $10
            # В этом случае place_order попытается увеличить размер до минимума или вернет skipped
            if delta_value_usd < MIN_ORDER_VALUE_USD and not is_critical:
                min_aster_needed = MIN_ORDER_VALUE_USD / current_price if current_price > 0 else 0
                # КРИТИЧЕСКОЕ: Если дельта накопилась до 80% от минимума, разрешаем попытку
                # Это предотвращает бесконечное накопление дельты
                if delta_value_usd >= MIN_ORDER_VALUE_USD * 0.8:
                    logger.warning(f"[Hedge] ⚠️ Дельта накопилась до {abs(delta):.4f} ASTER (${delta_value_usd:.2f}) "
                                 f"(80% от минимума ${MIN_ORDER_VALUE_USD}). Пытаемся открыть хедж с IOC.")
                    # Разрешаем попытку с IOC для быстрого исполнения
                    is_critical = True
                else:
                    logger.info(f"[Hedge] Дельта слишком маленькая для ребаланса: {abs(delta):.4f} ASTER "
                              f"(${delta_value_usd:.2f}) < минимум ${MIN_ORDER_VALUE_USD}. "
                              f"Нужно минимум {min_aster_needed:.2f} ASTER. Пропуск ребаланса.")
                    return  # Пропускаем — дельта накопится до минимальной суммы
            elif delta_value_usd < MIN_ORDER_VALUE_USD and is_critical:
                min_aster_needed = MIN_ORDER_VALUE_USD / current_price if current_price > 0 else 0
                logger.warning(f"[Hedge] ⚠️ КРИТИЧЕСКАЯ ЗОНА: Дельта {abs(delta):.4f} ASTER (${delta_value_usd:.2f}) < минимум ${MIN_ORDER_VALUE_USD}, "
                             f"но пытаемся ребалансировать (разрешаем для критической зоны). "
                             f"place_order попытается увеличить до минимума или вернет skipped.")
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Для закрытия позиции (delta < 0) не используем get_safe_position_size,
            # так как он рассчитывает размер для увеличения позиции и вернет 0 для закрытия.
            # Для закрытия используем размер избытка напрямую.
            if delta < 0:
                # Закрытие позиции - используем размер избытка напрямую
                # КРИТИЧЕСКОЕ: Для закрытия хеджа НЕ ограничиваем размер - закрываем весь избыток
                safe_size = abs(delta)
                # УБРАНО: max_trade_size_aster - для закрытия хеджа используем весь избыток
            else:
                # Открытие/увеличение позиции - используем get_safe_position_size
                safe_size = self.get_safe_position_size(abs(delta), current_price)
            
            # Проверка минимального размера после ограничений
            # Для критической зоны разрешаем попытку даже при размере < $10
            # place_order попытается увеличить до минимума или вернет skipped
            order_value_usd = safe_size * current_price
            if order_value_usd < MIN_ORDER_VALUE_USD and not is_critical:
                min_aster_needed = MIN_ORDER_VALUE_USD / current_price if current_price > 0 else 0
                logger.info(f"[Hedge] Размер после ограничений слишком мал: {safe_size:.4f} ASTER "
                          f"(${order_value_usd:.2f}) < минимум ${MIN_ORDER_VALUE_USD}. Пропуск.")
                return
            elif order_value_usd < MIN_ORDER_VALUE_USD and is_critical:
                logger.warning(f"[Hedge] ⚠️ КРИТИЧЕСКАЯ ЗОНА: Размер {safe_size:.4f} ASTER (${order_value_usd:.2f}) < минимум ${MIN_ORDER_VALUE_USD}, "
                             f"но продолжаем (place_order попытается увеличить до минимума или вернет skipped).")
            
            min_trade_qty = CONFIG.get("min_trade_qty", 0.01)
            if safe_size < min_trade_qty:
                logger.debug(f"[Hedge] Size too small: {safe_size:.6f} < {min_trade_qty}")
                return

            # При закрытии позиции (delta < 0) не уменьшаем размер из-за волатильности
            # При открытии/увеличении можно уменьшить для безопасности
            if delta > 0:
                # Открытие/увеличение шорта - можно уменьшить при высокой волатильности
                volatility = self.v3feed.calculate_volatility()
                if volatility > 0.05:
                    adjusted_size = safe_size * 0.5
                elif volatility > 0.02:
                    adjusted_size = safe_size * 0.8
                else:
                    adjusted_size = safe_size
                
                # ДОПОЛНИТЕЛЬНАЯ ОПТИМИЗАЦИЯ: TWAP для крупных ордеров (>50k USDC)
                order_value_usd = adjusted_size * current_price
                use_twap = CONFIG.get("use_twap_for_large_orders", True) and order_value_usd > 50_000 and not is_critical
                
                if use_twap:
                    logger.info(
                        f"[TWAP] Крупный ордер ${order_value_usd:.2f} USDC, используем TWAP execution"
                    )
                    try:
                        twap_results = await self.realistic_execution.execute_large_order_twap(
                            coin=self.hyperliquid_coin,
                            is_buy=False,  # Шорт = продажа
                            total_size=adjusted_size,
                            duration_minutes=CONFIG.get("twap_duration_minutes", 30),
                            max_chunk_usd=CONFIG.get("twap_max_chunk_usd", 50_000),
                            current_price=current_price
                        )
                        
                        if twap_results:
                            total_executed = sum(r.executed_size for r in twap_results)
                            avg_price = sum(r.actual_price * r.executed_size for r in twap_results) / total_executed if total_executed > 0 else current_price
                            
                            logger.info(
                                f"[TWAP] ✅ TWAP завершен: {total_executed:.4f}/{adjusted_size:.4f} ASTER "
                                f"@ средняя цена ${avg_price:.6f}"
                            )
                            
                            # Обновляем state
                            if total_executed > 0:
                                self.state.short_position -= total_executed  # Увеличиваем шорт (отрицательное)
                                # Обновляем среднюю цену входа
                                old_size = abs(self.state.short_position)
                                if old_size > 0 and self.state.entry_price > 0:
                                    self.state.entry_price = (
                                        (old_size - total_executed) * self.state.entry_price + 
                                        total_executed * avg_price
                                    ) / old_size if old_size > 0 else avg_price
                                else:
                                    self.state.entry_price = avg_price
                                
                                self.last_hedge_time = time.time()
                                self.last_hedge_price = current_price
                                self.last_hedge_price_time = time.time()
                                
                                # ФИНАНСОВЫЙ УЧЁТ: Записываем rebalance cost для TWAP
                                # Рассчитываем общую стоимость (можно добавить fees из twap_results если доступны)
                                total_twap_fees = sum(getattr(r, 'fee_usd', 0.0) for r in twap_results if hasattr(r, 'fee_usd'))
                                if hasattr(self, 'financial_ledger') and total_twap_fees > 0:
                                    from financial_ledger import TransactionType
                                    self.financial_ledger.record_transaction(
                                        TransactionType.REBALANCE_COST,
                                        -total_twap_fees,  # Отрицательное (затрата)
                                        f"Rebalance cost for TWAP execution: {total_executed:.4f} ASTER @ ${avg_price:.6f} (multiple chunks)",
                                        metadata={
                                            "action": "twap_open_short",
                                            "executed_qty": total_executed,
                                            "price": avg_price,
                                            "num_chunks": len(twap_results),
                                            "is_critical": is_critical
                                        }
                                    )
                                
                                await self.handle_successful_trade({
                                    "executed_sz": total_executed,
                                    "avg_px": avg_price,
                                    "status": "ok",
                                    "fee_usd": total_twap_fees
                                }, current_price, is_buy=False)
                            return  # Пропускаем обычное исполнение
                    except Exception as twap_error:
                        logger.warning(f"[TWAP] Ошибка TWAP execution: {twap_error}, используем обычное исполнение")
                        # Продолжаем с обычным исполнением
                
                # Обычное исполнение для мелких ордеров или если TWAP не используется
                execution_result = await self.realistic_execution.execute_order(
                    coin=self.hyperliquid_coin,
                    is_buy=False,
                    sz=adjusted_size,
                    limit_px=current_price * 0.995,  # Fallback цена, будет заменена на maker/taker если use_maker_price=True
                    max_size=abs(delta),  # Ограничиваем дельтой
                    round_up=True,
                    is_critical=is_critical,  # Передаем флаг критического случая
                    use_maker_price=True,  # Автоматический расчет maker/taker цены
                    reduce_only=False
                )
                
                if execution_result["status"] == "ok":
                    # ФИНАНСОВЫЙ УЧЁТ: Записываем rebalance cost (общая стоимость ребалансировки)
                    rebalance_cost_usd = execution_result.get("fee_usd", 0.0)  # Trading fee является частью rebalance cost
                    if hasattr(self, 'financial_ledger') and rebalance_cost_usd > 0:
                        from financial_ledger import TransactionType
                        self.financial_ledger.record_transaction(
                            TransactionType.REBALANCE_COST,
                            -rebalance_cost_usd,  # Отрицательное (затрата)
                            f"Rebalance cost for opening/increasing hedge: {execution_result.get('executed_sz', 0):.4f} ASTER @ ${execution_result.get('avg_px', current_price):.6f}",
                            metadata={
                                "action": "open_short",
                                "executed_qty": execution_result.get("executed_sz", 0),
                                "price": execution_result.get("avg_px", current_price),
                                "delta": delta,
                                "is_critical": is_critical
                            }
                        )
                    await self.handle_successful_trade(execution_result, current_price, is_buy=False)
                else:
                    await self.handle_failed_trade(execution_result, "short")
                    
            else:
                # Закрытие позиции - используем полный размер для полного закрытия
                close_amount = min(safe_size, abs(self.state.short_position), abs(delta))
                
                if close_amount > 0:
                    execution_result = await self.realistic_execution.execute_order(
                        coin=self.hyperliquid_coin,
                        is_buy=True,
                        sz=close_amount,
                        limit_px=current_price * 1.005,  # Fallback цена, будет заменена на maker/taker если use_maker_price=True
                        max_size=abs(delta),  # Ограничиваем дельтой
                        is_critical=is_critical,  # Передаем флаг критического случая
                        use_maker_price=True,  # Автоматический расчет maker/taker цены
                        reduce_only=True
                    )
                    
                    if execution_result["status"] == "ok":
                        await self.handle_successful_trade(execution_result, current_price, is_buy=True)
                    else:
                        await self.handle_failed_trade(execution_result, "buy")
                        
        except Exception as e:
            logger.error(f"Hedge execution error: {e}")
            # Определяем, является ли это сетевой ошибкой
            is_network_error = isinstance(e, (ConnectionError, TimeoutError)) or \
                              "Connection" in str(e) or "timeout" in str(e).lower() or \
                              "reset" in str(e).lower()
            self.circuit_breaker.record_error(is_network_error=is_network_error)
            # При критических ошибках (не сетевых) очищаем кеш для принудительного обновления данных
            if not is_network_error:
                self.hyper_api.clear_cache()
            self.performance_monitor.record_error("hedge_execution", str(e))
            await self.send_alert(f"Hedge execution error: {str(e)}")

    async def handle_successful_trade(self, execution_result: Dict, current_price: float, is_buy: bool):
        executed_qty = execution_result.get("executed_sz", 0)
        actual_price = execution_result.get("avg_px", current_price)
        prev_entry_price = self.state.entry_price if self.state.entry_price > 0 else actual_price
        
        # ФИНАНСОВЫЙ УЧЁТ: Записываем trading fee и execution cost
        fee_usd = execution_result.get("fee_usd", 0.0)
        if fee_usd > 0 and hasattr(self, 'financial_ledger'):
            from financial_ledger import TransactionType
            self.financial_ledger.record_transaction(
                TransactionType.TRADING_FEE,
                -fee_usd,  # Отрицательное (затрата)
                f"Trading fee for {'BUY' if is_buy else 'SELL'} {executed_qty:.4f} ASTER @ ${actual_price:.6f}",
                metadata={
                    "side": "buy" if is_buy else "sell",
                    "executed_qty": executed_qty,
                    "price": actual_price,
                    "order_record": str(execution_result.get("order_record", {}))
                }
            )
        
        # ФИНАНСОВЫЙ УЧЁТ: Записываем execution cost (slippage уже записан через slippage_tracker)
        # Execution cost = торговые комиссии + дополнительные затраты на исполнение
        execution_cost_usd = fee_usd  # Пока только trading fee, можно добавить другие затраты
        if execution_cost_usd > 0 and hasattr(self, 'financial_ledger'):
            from financial_ledger import TransactionType
            self.financial_ledger.record_transaction(
                TransactionType.EXECUTION_COST,
                -execution_cost_usd,  # Отрицательное (затрата)
                f"Execution cost for hedge rebalance: {'BUY' if is_buy else 'SELL'} {executed_qty:.4f} ASTER",
                metadata={
                    "side": "buy" if is_buy else "sell",
                    "executed_qty": executed_qty,
                    "price": actual_price,
                    "fee_usd": fee_usd
                }
            )
        
        if is_buy:
            # Закрытие шорта (buy = уменьшение шорта)
            self.state.short_position += executed_qty
            pnl = (self.state.entry_price - actual_price) * executed_qty if self.state.entry_price > 0 else 0
            action = "COVER"
        else:
            # Открытие/увеличение шорта (sell = увеличение шорта)
            old_size = abs(self.state.short_position)
            new_size = old_size + executed_qty
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Пересчитываем среднюю цену входа при добавлении к позиции
            if old_size > 0 and self.state.entry_price > 0:
                # Средневзвешенная цена входа
                self.state.entry_price = (
                    old_size * self.state.entry_price + 
                    executed_qty * actual_price
                ) / new_size
                logger.debug(f"[Hedge] Updated entry price: old={old_size:.6f}@{self.state.entry_price:.6f}, "
                           f"new={executed_qty:.6f}@{actual_price:.6f}, avg={self.state.entry_price:.6f}")
            else:
                # Первая позиция
                self.state.entry_price = actual_price
            
            self.state.short_position -= executed_qty
            pnl = 0
            action = "SHORT"
            
        self.state.record_trade(executed_qty, actual_price, pnl)

        # Обновляем статистику RiskManager (чтобы лимиты/серии/метрики реально работали)
        try:
            trade_id = f"{int(time.time()*1000)}_{action.lower()}"
            self.risk_manager.record_trade(
                trade_id=trade_id,
                symbol="ASTER",
                side="BUY" if is_buy else "SELL",
                size=float(executed_qty),
                entry_price=float(prev_entry_price),
                exit_price=float(actual_price),
                pnl=float(pnl),
                fees=0.0,  # Комиссии можно добавить позже, если появится источник
                position_type=PositionType.HEDGE
            )
        except Exception as e:
            logger.debug(f"[RiskManager] Не удалось записать сделку: {e}")
        
        if "order_record" in execution_result:
            exec_time = execution_result["order_record"].execution_time
            self.performance_monitor.record_trade(exec_time, executed_qty, pnl)
        
        logger.info(f"REAL HEDGE: {action} {executed_qty:.6f} ASTER @ {actual_price:.6f} (PnL: {pnl:.6f})")
        await self.send_alert(f"{action} {executed_qty:.6f} ASTER @ {actual_price:.6f}")
        
        # КРИТИЧЕСКОЕ: Финальная синхронизация позиции после успешной сделки
        # Это гарантирует, что state всегда синхронизирован с реальной позицией на бирже
        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Синхронизируем ПОСЛЕ ЛЮБОЙ сделки (не только закрытия)
        # Это предотвращает рассинхронизацию state и повторные ребалансировки
        try:
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Увеличиваем задержку после сделки до 10 секунд
            # Это предотвращает быстрые открытия/закрытия позиций в одном цикле
            # Бирже нужно время для обработки и обновления позиций
            await self._sleep_with_watchdog(10)
            await self.sync_position_with_exchange()
            logger.debug(f"[Hedge] ✅ Позиция синхронизирована после {action}: {abs(self.state.short_position):.6f} ASTER")
            
            # КРИТИЧЕСКОЕ: Обновляем last_rebalance_time после успешной сделки
            # Это гарантирует, что cooldown будет работать правильно
            import time
            self.last_rebalance_time = time.time()
            logger.debug(f"[Hedge] ✅ last_rebalance_time обновлен: {self.last_rebalance_time:.0f}")
        except Exception as sync_error:
            logger.warning(f"[Hedge] Ошибка финальной синхронизации после сделки: {sync_error}")

    async def handle_failed_trade(self, execution_result: Dict, action: str):
        error_msg = execution_result.get("message", "Unknown error")
        logger.error(f"{action.upper()} trade failed: {error_msg}")
        # Определяем, является ли это сетевой ошибкой
        is_network_error = "Connection" in error_msg or "timeout" in error_msg.lower() or \
                          "reset" in error_msg.lower() or "aborted" in error_msg.lower()
        self.circuit_breaker.record_error(is_network_error=is_network_error)
        await self.send_alert(f"{action.upper()} trade failed: {error_msg}")
    
    async def sync_position_with_exchange(self):
        """Синхронизация позиции с реальной позицией на Hyperliquid"""
        try:
            # КРИТИЧЕСКОЕ: Отменяем все открытые ордера при синхронизации
            # Это предотвращает ситуацию, когда бот думает, что позиции нет, но есть открытые ордера
            try:
                open_orders = self.hyper_api.get_open_orders()
                if open_orders:
                    logger.warning(f"[Sync] ⚠️ Найдено {len(open_orders)} открытых ордеров при синхронизации. Отменяем...")
                    for order in open_orders:
                        order_id = order.get("oid")
                        coin = order.get("coin", self.hyperliquid_coin)
                        order_size = float(order.get("sz", 0) or 0)
                        if order_id:
                            try:
                                self.hyper_api.cancel_order(coin, str(order_id))
                                logger.info(f"[Sync] ✅ Отменен ордер {order_id} ({coin}, размер: {order_size:.2f} ASTER)")
                            except Exception as e:
                                logger.error(f"[Sync] Ошибка отмены ордера {order_id}: {e}")
                    await self._sleep_with_watchdog(1)  # Даем время на обработку отмены
            except Exception as e:
                logger.warning(f"[Sync] Ошибка проверки/отмены открытых ордеров: {e}")
            
            positions = []
            real_short = 0.0
            real_entry_price = 0.0
            
            try:
                positions = self.hyper_api.get_positions("ASTER")
                # КРИТИЧЕСКОЕ: Суммируем ВСЕ шорт позиции, а не только первую!
                for pos in positions:
                    pos_size = pos.get("size", 0)
                    if pos_size < 0:  # Шорт позиция (отрицательный размер)
                        real_short += abs(pos_size)  # Суммируем все шорт позиции
                        # Берем entry_price из первой найденной позиции
                    if real_entry_price == 0.0:
                        real_entry_price = pos.get("entry_price", 0.0)
            except Exception as e:
                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: При ошибке получения позиций обновляем state на 0
                # Это предотвращает ситуацию, когда state показывает позицию, но реальной позиции нет
                logger.error(f"[Sync] Ошибка получения позиций: {e}")
                real_short = 0.0
                real_entry_price = 0.0
                # Обновляем state на 0, так как не можем получить реальную позицию
                state_short = abs(self.state.short_position)
                if state_short > 0.1:
                    logger.warning(f"[Sync] ⚠️ Ошибка API, но state показывает {state_short:.6f} ASTER. "
                                 f"Обновляем state на 0 (реальная позиция недоступна).")
                    self.state.short_position = 0.0
                    self.state.entry_price = 0.0
                return  # Выходим, так как не можем синхронизировать
            
            state_short = abs(self.state.short_position)
            
            # Проверяем рассинхронизацию (больше 0.1 ASTER или 5%)
            # УЛУЧШЕНИЕ: Более чувствительная проверка - синхронизируем даже при малых расхождениях
            diff = abs(state_short - real_short)
            diff_pct = (diff / max(state_short, real_short, 0.1)) * 100 if max(state_short, real_short) > 0 else 0
            
            # Синхронизируем если:
            # 1. Абсолютная разница > 0.1 ASTER
            # 2. Относительная разница > 5%
            # 3. State показывает 0, а реальная позиция > 0
            # 4. State показывает позицию, а реальной нет (real_short == 0)
            should_sync = (
                diff > 0.1 or 
                (diff_pct > 5.0 and max(state_short, real_short) > 1.0) or
                (state_short == 0 and real_short > 0.1) or
                (state_short > 0.1 and real_short == 0)
            )
            
            if should_sync:
                logger.warning(f"[Sync] ⚠️ Position desync detected! State: {state_short:.6f} ASTER, "
                             f"Real: {real_short:.6f} ASTER, diff: {diff:.6f} ({diff_pct:.2f}%)")
                
                # Синхронизируем с реальной позицией
                self.state.short_position = -real_short if real_short > 0 else 0.0
                if real_entry_price > 0:
                    self.state.entry_price = real_entry_price
                elif real_short == 0:
                    self.state.entry_price = 0.0  # Сбрасываем цену входа, если позиции нет
                
                logger.info(f"[Sync] ✅ Position synchronized: {real_short:.6f} ASTER @ {real_entry_price:.6f}")
                await self.send_alert(f"⚠️ Position synchronized: {real_short:.6f} ASTER (было в state: {state_short:.6f})")
                
                # КРИТИЧЕСКОЕ: Проверяем, не превышает ли реальная позиция LP exposure
                # ЗАЩИТА: Если lp_aster_exposure слишком мал, НЕ логируем ошибку - скорее всего ошибка RPC
                current_price = self.v3feed.fetch_once()
                if current_price:
                    target_hedge_aster = self._get_target_hedge_aster(current_price)
                    if target_hedge_aster >= 1.0 and real_short > target_hedge_aster * 1.05:
                        excess = real_short - target_hedge_aster
                        logger.error(
                            f"[Sync] ❌ КРИТИЧЕСКАЯ ОШИБКА: Реальная позиция {real_short:.6f} ASTER превышает target hedge {target_hedge_aster:.6f} ASTER "
                            f"на {excess:.6f} ASTER! Это будет обработано в initialize_hedging."
                        )
            else:
                logger.debug(f"[Sync] Position in sync: {state_short:.6f} ASTER")
                
        except Exception as e:
            logger.error(f"[Sync] Error syncing position: {e}", exc_info=True)
    
    async def _reduce_lp_proportionally(self, reduction_pct: float, current_price: float, reason: str = "liquidation_risk"):
        """
        Пропорциональное уменьшение LP позиции при закрытии части хеджа
        
        Args:
            reduction_pct: Процент уменьшения (0.25 = 25%, 0.5 = 50%, 0.75 = 75%)
            current_price: Текущая цена для расчетов
            reason: Причина уменьшения (для логирования)
        """
        try:
            logger.warning(f"[LP Reduce] Пропорциональное уменьшение LP на {reduction_pct*100:.0f}% (причина: {reason})")
            
            # Находим активные LP позиции
            lp_positions = self.lp_manager.find_existing_positions(force_refresh=True)
            if not lp_positions:
                logger.warning("[LP Reduce] Нет активных LP позиций для уменьшения")
                return
            
            # Используем позицию с максимальной ликвидностью
            active_position = max(lp_positions, key=lambda p: p.liquidity)
            
            if active_position.liquidity == 0:
                logger.warning("[LP Reduce] Позиция уже закрыта (liquidity = 0)")
                return
            
            # Уменьшаем ликвидность на reduction_pct процентов
            # decrease_position_liquidity принимает процент (0-100)
            liquidity_percent = reduction_pct * 100.0
            
            logger.info(f"[LP Reduce] Уменьшаем ликвидность позиции #{active_position.token_id} на {liquidity_percent:.0f}%")
            
            result = self.lp_manager.decrease_position_liquidity(
                token_id=active_position.token_id,
                liquidity_percent=liquidity_percent
            )
            
            if result.get("status") == "success":
                logger.info(f"[LP Reduce] ✅ LP позиция уменьшена на {reduction_pct*100:.0f}% "
                           f"(позиция #{active_position.token_id})")
                await self.send_alert(f"✅ LP позиция уменьшена на {reduction_pct*100:.0f}% (причина: {reason})")
                
                # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Пропорционально уменьшаем хедж при уменьшении LP
                # Это предотвращает ситуацию, когда LP уменьшается, а хедж остается прежним
                current_short = abs(self.state.short_position)
                if current_short > 0:
                    hedge_reduction = current_short * reduction_pct
                    if hedge_reduction > 0.01:  # Минимальный размер для закрытия
                        logger.info(f"[LP Reduce] Пропорционально уменьшаем хедж: {current_short:.4f} ASTER -> "
                                  f"{current_short - hedge_reduction:.4f} ASTER (уменьшение на {hedge_reduction:.4f} ASTER)")
                        try:
                            # Закрываем часть хеджа пропорционально уменьшению LP
                            close_result = await self.realistic_execution.execute_order(
                                coin=self.hyperliquid_coin,
                                is_buy=True,
                                sz=hedge_reduction,
                                limit_px=current_price * 1.005,
                                max_size=hedge_reduction,
                                is_critical=True,  # Критический случай - нужно быстро закрыть
                                use_maker_price=True,
                                reduce_only=True
                            )
                            if close_result.get("status") == "ok":
                                logger.info(f"[LP Reduce] ✅ Хедж пропорционально уменьшен на {hedge_reduction:.4f} ASTER")
                            else:
                                logger.warning(f"[LP Reduce] ⚠️ Не удалось уменьшить хедж: {close_result.get('message')}")
                        except Exception as e:
                            logger.error(f"[LP Reduce] Ошибка уменьшения хеджа: {e}", exc_info=True)
                
                # Обновляем время последней ребалансировки
                self.last_lp_rebalance_time = time.time()
            else:
                logger.error(f"[LP Reduce] ❌ Ошибка уменьшения LP позиции: {result.get('message')}")
                await self.send_alert(f"❌ Ошибка уменьшения LP позиции: {result.get('message')}")
                
        except Exception as e:
            logger.error(f"[LP Reduce] Ошибка пропорционального уменьшения LP: {e}", exc_info=True)
            await self.send_alert(f"❌ Ошибка уменьшения LP позиции: {str(e)}")
    
    async def emergency_exit_lp(self):
        """
        Экстренный выход из LP: вывести ликвидность и свапнуть в USDT
        ВАЖНО: Вызывается только при подтверждении, что хедж действительно отсутствует
        """
        try:
            logger.critical("[Emergency] 🚨 НАЧИНАЕМ ЭКСТРЕННЫЙ ВЫХОД ИЗ LP...")
            await self.send_alert("🚨 КРИТИЧНО: Незахеджированная LP позиция! Выводим ликвидность...")
            
            # 0. Логируем начальные балансы
            initial_balances = self.lp_manager.get_balances(force_refresh=True)
            if self.lp_manager.is_aster_token0:
                initial_aster = initial_balances.token0
                initial_usdt = initial_balances.token1
            else:
                initial_aster = initial_balances.token1
                initial_usdt = initial_balances.token0
            current_price = self.v3feed.latest_price or 0.7
            initial_total_usd = initial_aster * current_price + initial_usdt
            logger.critical(f"[Emergency] 📊 НАЧАЛЬНЫЕ БАЛАНСЫ: ASTER={initial_aster:.4f}, USDT={initial_usdt:.4f}, Total=${initial_total_usd:.2f}")
            
            # Проверяем хедж на Hyperliquid перед закрытием
            hyper_positions = self.hyper_api.get_positions("ASTER")
            hyper_short = 0.0
            # КРИТИЧЕСКОЕ: Суммируем ВСЕ шорт позиции, а не только первую!
            for pos in hyper_positions:
                pos_size = pos.get("size", 0)
                if pos_size < 0:  # Шорт позиция (отрицательный размер)
                    hyper_short += abs(pos_size)  # Суммируем все шорт позиции
            logger.critical(f"[Emergency] 📊 ХЕДЖ НА HYPERLIQUID: {hyper_short:.2f} ASTER")
            
            # 1. Найти LP позиции
            positions = self.lp_manager.find_existing_positions(force_refresh=True)
            if not positions:
                logger.warning("[Emergency] Нет LP позиций для закрытия")
                await self.send_alert("⚠️ Нет LP позиций для закрытия")
                return
            
            logger.info(f"[Emergency] Найдено {len(positions)} LP позиций для закрытия")
            
            # 2. Вывести всю ликвидность из всех позиций
            for position in positions:
                logger.info(f"[Emergency] Закрываем LP позицию #{position.token_id}...")
                # ФИНАНСОВЫЙ УЧЁТ: Удаляем baseline при закрытии позиции
                position_id = str(position.token_id)
                if position_id in self.il_calculator_fixed.baselines:
                    del self.il_calculator_fixed.baselines[position_id]
                    logger.info(f"[FinancialLedger] Baseline удалён для закрытой позиции #{position.token_id}")
                
                result = self.lp_manager.close_position(position.token_id)
                
                if result.get("status") == "success":
                    logger.info(f"[Emergency] ✅ LP позиция #{position.token_id} закрыта успешно")
                    await self.send_alert(f"✅ LP позиция #{position.token_id} закрыта")
                else:
                    logger.error(f"[Emergency] ❌ Не удалось закрыть позицию #{position.token_id}: {result.get('message')}")
                    await self.send_alert(f"❌ Ошибка закрытия LP позиции #{position.token_id}: {result.get('message')}")
            
            # 3. Даем время на обработку транзакций
            await self._sleep_with_watchdog(5)
            
            # 4. Получить балансы после вывода
            balances = self.lp_manager.get_balances(force_refresh=True)
            current_price = self.v3feed.latest_price or 0.7
            
            if self.lp_manager.is_aster_token0:
                aster_amount = balances.token0
                usdt_amount = balances.token1
            else:
                aster_amount = balances.token1
                usdt_amount = balances.token0
            
            total_value_after_close = aster_amount * current_price + usdt_amount
            logger.critical(f"[Emergency] 📊 БАЛАНСЫ ПОСЛЕ ЗАКРЫТИЯ LP: ASTER={aster_amount:.4f}, USDT={usdt_amount:.4f}, Total=${total_value_after_close:.2f}")
            logger.critical(f"[Emergency] 📊 ИЗМЕНЕНИЕ БАЛАНСА: ASTER: {initial_aster:.4f} -> {aster_amount:.4f} (Δ={aster_amount-initial_aster:.4f}), USDT: {initial_usdt:.4f} -> {usdt_amount:.4f} (Δ={usdt_amount-initial_usdt:.4f}), Total: ${initial_total_usd:.2f} -> ${total_value_after_close:.2f} (Δ=${total_value_after_close-initial_total_usd:.2f})")
            
            # 5. Свапнуть весь ASTER в USDT
            if aster_amount > 0.01:  # Минимальное количество
                logger.info(f"[Emergency] Свапаем {aster_amount:.4f} ASTER в USDT...")
                
                aster_address = Web3.to_checksum_address(CONFIG["aster_token"]["address"])
                usdt_address = Web3.to_checksum_address(CONFIG["usdt_token"]["address"])
                
                # Минимальный выход (с учетом проскальзывания 5%)
                amount_out_min = aster_amount * current_price * 0.95
                
                swap_result = self.lp_manager.swap_tokens(
                    token_in_address=aster_address,
                    token_out_address=usdt_address,
                    amount_in=aster_amount,
                    amount_out_min=amount_out_min
                )
                
                if swap_result.get("status") == "success":
                    logger.info(f"[Emergency] ✅ Все токены сконвертированы в USDT")
                    await self.send_alert("✅ Экстренный выход завершен: все в USDT")
                    
                    # Финальные балансы
                    final_balances = self.lp_manager.get_balances(force_refresh=True)
                    if self.lp_manager.is_aster_token0:
                        final_aster = final_balances.token0
                        final_usdt = final_balances.token1
                    else:
                        final_aster = final_balances.token1
                        final_usdt = final_balances.token0
                    
                    final_total_usd = final_aster * current_price + final_usdt
                    logger.critical(f"[Emergency] 📊 ФИНАЛЬНЫЕ БАЛАНСЫ ПОСЛЕ SWAP: ASTER={final_aster:.4f}, USDT={final_usdt:.4f}, Total=${final_total_usd:.2f}")
                    logger.critical(f"[Emergency] 📊 ИТОГОВОЕ ИЗМЕНЕНИЕ: Начало: ${initial_total_usd:.2f} -> Конец: ${final_total_usd:.2f} (Δ=${final_total_usd-initial_total_usd:.2f})")
                else:
                    logger.error(f"[Emergency] ❌ Ошибка свапа: {swap_result.get('message')}")
                    await self.send_alert(f"❌ Ошибка конвертации в USDT: {swap_result.get('message')}")
                    logger.warning(f"[Emergency] ⚠️ Оставляем ASTER на балансе, бот продолжит работу")
            else:
                logger.info(f"[Emergency] ASTER баланс слишком мал для свапа: {aster_amount:.4f}")
            
            logger.critical("[Emergency] ✅ Экстренный выход из LP завершен (бот продолжит работу)")
            
        except Exception as e:
            logger.error(f"[Emergency] ❌ КРИТИЧЕСКАЯ ОШИБКА при экстренном выходе: {e}", exc_info=True)
            await self.send_alert(f"🚨 КРИТИЧЕСКАЯ ОШИБКА при экстренном выходе: {str(e)}")

    def calculate_performance_metrics(self) -> Dict[str, Any]:
        """Расчет метрик производительности: PnL, ROI, APR"""
        try:
            if self.initial_equity is None or self.initial_equity <= 0:
                return {}
            
            current_equity = self.state.total_equity
            total_pnl = current_equity - self.initial_equity
            roi_pct = (total_pnl / self.initial_equity * 100) if self.initial_equity > 0 else 0.0
            
            # Расчет APR за месяц
            uptime_seconds = time.time() - self.start_time
            uptime_days = uptime_seconds / 86400  # Дни
            uptime_hours = uptime_seconds / 3600  # Часы
            
            # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Правильный расчет APR
            # Для очень маленького времени работы используем экстраполяцию, но с ограничениями
            if uptime_days > 0.01:  # Минимум 14.4 минуты
                # APR = (текущая доходность / время работы) * (365 дней / время работы в днях)
                daily_return = roi_pct / uptime_days
                apr_monthly = daily_return * 30  # APR за месяц (30 дней)
                apr_annual = daily_return * 365  # APR за год
                
                # Ограничиваем экстремальные значения (если время работы очень маленькое)
                if uptime_hours < 1:  # Меньше часа
                    # Для очень короткого времени ограничиваем APR разумными значениями
                    max_apr_monthly = abs(roi_pct) * 100  # Максимум 100x от ROI
                    max_apr_annual = abs(roi_pct) * 1200  # Максимум 1200x от ROI
                    apr_monthly = max(-max_apr_monthly, min(max_apr_monthly, apr_monthly))
                    apr_annual = max(-max_apr_annual, min(max_apr_annual, apr_annual))
            else:
                # Если время работы слишком маленькое, не показываем APR
                apr_monthly = 0.0
                apr_annual = 0.0
            
            # Прибыльность стратегии
            is_profitable = total_pnl > 0
            profitability_status = "✅ ПРИБЫЛЬНАЯ" if is_profitable else "❌ УБЫТОЧНАЯ"
            
            return {
                "initial_equity": self.initial_equity,
                "current_equity": current_equity,
                "total_pnl": total_pnl,
                "roi_pct": roi_pct,
                "apr_monthly_pct": apr_monthly,
                "apr_annual_pct": apr_annual,
                "uptime_days": uptime_days,
                "uptime_hours": uptime_hours,
                "is_profitable": is_profitable,
                "profitability_status": profitability_status
            }
        except Exception as e:
            logger.error(f"Error calculating performance metrics: {e}")
            return {}
    
    def calculate_total_equity(self, pool_price: float, hyper_price: float) -> Dict[str, float]:
        """
        Расчет полной экспозиции (Total Equity) с учетом всех активов:
        - LP Value (включая rewards в балансе позиции)
        - LP Rewards (отдельно, если доступны)
        - BSC баланс (USDT + ASTER + BNB + другие токены на кошельке)
        - Hyperliquid Account Value (уже включает P&L и позицию, НЕ вычитаем short_value отдельно!)
        - Funding (cumulative funding от позиции, если нужно отдельно)
        """
        try:
            # 1. LP Value (уже включает стоимость позиции)
            lp_stats = self.lp_manager.get_stats()
            lp_value = lp_stats.get("total_value_usd", 0)
            
            # 2. LP Rewards (Unclaimed Fees) - получаем из позиций
            lp_fees = self.lp_manager.get_uncollected_fees(force_refresh=True)
            lp_rewards_usd = lp_fees.get("total_usd", 0.0)
            
            # 3. BSC баланс на кошельке (USDT + ASTER + BNB + другие токены)
            bsc_balances = self.lp_manager.get_balances(force_refresh=False)
            aster_balance_bsc = bsc_balances.token0 if self.lp_manager.is_aster_token0 else bsc_balances.token1
            usdt_balance_bsc = bsc_balances.token1 if self.lp_manager.is_aster_token0 else bsc_balances.token0
            
            # Конвертируем ASTER в USD
            aster_balance_usd = aster_balance_bsc * pool_price if pool_price else 0
            usdt_balance_usd = usdt_balance_bsc  # USDT = 1 USD
            
            # 4. BNB баланс на кошельке (нужно получить через web3)
            bnb_balance = 0.0
            bnb_balance_usd = 0.0
            try:
                bnb_balance_wei = self.rotator.current_w3().eth.get_balance(self.lp_manager.account_address)
                bnb_balance = bnb_balance_wei / (10 ** 18)  # BNB имеет 18 decimals
                # Получаем цену BNB (используем конфиг или fallback)
                bnb_price = CONFIG.get("bnb_price_usd", 888.0)  # TODO: Подтягивать актуальную цену
                bnb_balance_usd = bnb_balance * bnb_price
            except Exception as e:
                logger.debug(f"[Equity] Не удалось получить BNB баланс: {e}")
            
            # 5. Другие токены на кошельке (EURA и т.д.) - пока пропускаем, так как нет контрактов
            other_tokens_usd = 0.0  # TODO: Добавить получение других токенов если нужно
            
            bsc_total_usd = aster_balance_usd + usdt_balance_usd + bnb_balance_usd + other_tokens_usd
            
            # 6. Hyperliquid Account Value (уже включает P&L и позицию!)
            # КРИТИЧЕСКОЕ: accountValue уже учитывает unrealized P&L и позицию, НЕ вычитаем short_value отдельно!
            hyper_account_value = self.hyper_api.get_balance()  # Это accountValue, который уже включает все
            
            # 7. Funding (cumulative funding от позиции) - обычно уже включен в accountValue
            funding_total = 0.0
            try:
                user_state = self.hyper_api.info.user_state(self.hyper_api.wallet_address)
                if isinstance(user_state, dict) and "assetPositions" in user_state:
                    for asset in user_state["assetPositions"]:
                        if isinstance(asset, dict):
                            position_data = asset.get("position", {})
                            if isinstance(position_data, dict):
                                coin_name = position_data.get("coin", "")
                                if coin_name == self.hyperliquid_coin:
                                    cum_funding = position_data.get("cumFunding", {})
                                    if isinstance(cum_funding, dict):
                                        funding_all_time = cum_funding.get("allTime", 0)
                                        if funding_all_time:
                                            funding_total = float(funding_all_time) if isinstance(funding_all_time, str) else funding_all_time
            except Exception as e:
                logger.debug(f"[Equity] Не удалось получить funding: {e}")
            
            # Итоговый расчет Total Equity
            # КРИТИЧЕСКОЕ: accountValue уже включает позицию и P&L, поэтому НЕ вычитаем short_value!
            # Total Equity = LP Value + LP Rewards + BSC Balance (все токены) + Hyperliquid Account Value + Funding
            # КРИТИЧЕСКАЯ ПРОВЕРКА: Проверяем lp_rewards_usd на разумные значения
            if lp_rewards_usd > 1_000_000 or lp_rewards_usd < -1_000_000:
                logger.error(f"[Equity] ❌ КРИТИЧЕСКАЯ ОШИБКА: Подозрительный lp_rewards_usd={lp_rewards_usd:.2f}! Используем 0.")
                lp_rewards_usd = 0.0
            
            total_equity = (
                lp_value +
                lp_rewards_usd +
                bsc_total_usd +
                hyper_account_value +
                funding_total  # Обычно уже включен в accountValue, но на всякий случай
            )
            
            # Для информации: стоимость шорт позиции (уже учтена в accountValue)
            short_value = abs(self.state.short_position) * hyper_price if abs(self.state.short_position) > 0 else 0.0
            
            # Получаем детальные LP fees для возврата
            lp_fees = self.lp_manager.get_uncollected_fees(force_refresh=False)
            
            return {
                "total_equity": total_equity,
                "lp_value": lp_value,
                "lp_rewards": lp_rewards_usd,
                "lp_rewards_aster": lp_fees.get("aster_fees", 0.0),
                "lp_rewards_usdt": lp_fees.get("usdt_fees", 0.0),
                "bsc_aster_balance": aster_balance_bsc,
                "bsc_aster_balance_usd": aster_balance_usd,
                "bsc_usdt_balance": usdt_balance_bsc,
                "bsc_usdt_balance_usd": usdt_balance_usd,
                "bsc_bnb_balance": bnb_balance,
                "bsc_bnb_balance_usd": bnb_balance_usd,
                "bsc_other_tokens_usd": other_tokens_usd,
                "bsc_total_usd": bsc_total_usd,
                "hyper_account_value": hyper_account_value,  # accountValue (уже включает P&L и позицию)
                "short_value": short_value,  # Для информации (уже учтено в accountValue)
                "funding_total": funding_total
            }
            
        except Exception as e:
            logger.error(f"[Equity] Ошибка расчета Total Equity: {e}", exc_info=True)
            # Fallback на простой расчет
            try:
                hyper_account_value = self.hyper_api.get_balance()  # accountValue уже включает P&L и позицию
                lp_stats = self.lp_manager.get_stats()
                lp_value = lp_stats.get("total_value_usd", 0)
                
                # Простой расчет BSC баланса
                bsc_balances = self.lp_manager.get_balances(force_refresh=False)
                aster_balance_bsc = bsc_balances.token0 if self.lp_manager.is_aster_token0 else bsc_balances.token1
                usdt_balance_bsc = bsc_balances.token1 if self.lp_manager.is_aster_token0 else bsc_balances.token0
                aster_balance_usd = aster_balance_bsc * pool_price if pool_price else 0
                usdt_balance_usd = usdt_balance_bsc
                
                # BNB баланс
                bnb_balance = 0.0
                bnb_balance_usd = 0.0
                try:
                    bnb_balance_wei = self.rotator.current_w3().eth.get_balance(self.lp_manager.account_address)
                    bnb_balance = bnb_balance_wei / (10 ** 18)
                    bnb_balance_usd = bnb_balance * 888.0  # Примерная цена BNB
                except:
                    pass
                
                bsc_total_usd = aster_balance_usd + usdt_balance_usd + bnb_balance_usd
                short_value = abs(self.state.short_position) * hyper_price if abs(self.state.short_position) > 0 else 0.0
                
                # КРИТИЧЕСКОЕ: accountValue уже включает позицию, НЕ вычитаем short_value!
                total_equity = lp_value + bsc_total_usd + hyper_account_value
                
                return {
                    "total_equity": total_equity,
                    "lp_value": lp_value,
                    "lp_rewards": 0,
                    "bsc_aster_balance": aster_balance_bsc,
                    "bsc_aster_balance_usd": aster_balance_usd,
                    "bsc_usdt_balance": usdt_balance_bsc,
                    "bsc_usdt_balance_usd": usdt_balance_usd,
                    "bsc_bnb_balance": bnb_balance,
                    "bsc_bnb_balance_usd": bnb_balance_usd,
                    "bsc_other_tokens_usd": 0,
                    "bsc_total_usd": bsc_total_usd,
                    "hyper_account_value": hyper_account_value,
                    "short_value": short_value,
                    "funding_total": 0
                }
            except:
                return {
                    "total_equity": 0,
                    "lp_value": 0,
                    "lp_rewards": 0,
                    "bsc_aster_balance": 0,
                    "bsc_aster_balance_usd": 0,
                    "bsc_usdt_balance": 0,
                    "bsc_usdt_balance_usd": 0,
                    "bsc_total_usd": 0,
                    "hyper_balance": 0,
                    "short_value": 0,
                    "funding_total": 0
                }
    
    async def compute_and_log_attribution(
        self,
        action_id: Optional[str] = None,
        reason: Optional[str] = None,
        force: bool = False
    ) -> Optional[Any]:
        """
        Вычислить и залогировать атрибуцию изменения equity
        
        Args:
            action_id: ID действия (опционально)
            reason: Причина атрибуции (опционально)
            force: Принудительно выполнить даже если не прошло достаточно времени
        
        Returns:
            AttributionReport или None
        """
        if not self.attrib_enabled or not self.attribution_engine:
            return None
        
        try:
            current_time = time.time()
            attrib_interval = CONFIG.get("attrib_interval_sec", 600)
            min_delta_usd = CONFIG.get("attrib_min_delta_usd", 1.0)
            
            # Проверяем, нужно ли выполнять атрибуцию
            if not force:
                time_since_last = current_time - self.last_attrib_ts
                if time_since_last < attrib_interval:
                    return None
            
            # Получаем текущие цены
            pool_price = self.v3feed.fetch_once() if hasattr(self, 'v3feed') and self.v3feed else (self.hyper_ws.midPx if self.hyper_ws.midPx else 0.9)
            hyper_price = self.hyper_ws.midPx if self.hyper_ws.midPx else pool_price
            
            # Вычисляем equity_data
            equity_data = await asyncio.to_thread(self.calculate_total_equity, pool_price, hyper_price)
            
            # Создаем текущий snapshot
            market_context = {
                "pool_price": pool_price,
                "hyper_price": hyper_price,
                "bnb_price_usd": getattr(self.bnb_price_oracle, '_last_known_price', None) if hasattr(self, 'bnb_price_oracle') and self.bnb_price_oracle else CONFIG.get("bnb_price_usd", 600.0),
                "hedge_instrument": self.hyperliquid_coin
            }
            curr_snapshot = self.compute_equity_snapshot(
                trading_state=self.state,
                market_context=market_context,
                equity_data=equity_data
            )
            
            # Если нет предыдущего snapshot, создаем его из текущего
            if self.last_equity_snapshot is None:
                self.last_equity_snapshot = curr_snapshot
                self.last_attrib_ts = current_time
                logger.debug("[Attribution] Первый snapshot создан, пропускаем атрибуцию")
                return None
            
            # Вычисляем атрибуцию
            ts_from = self.last_equity_snapshot.ts_unix
            ts_to = curr_snapshot.ts_unix
            
            report = self.attribution_engine.compute_attribution(
                prev=self.last_equity_snapshot,
                curr=curr_snapshot,
                ts_from=ts_from,
                ts_to=ts_to,
                action_id=action_id,
                reason=reason
            )
            
            # Логируем и сохраняем
            if abs(report.delta_equity) >= min_delta_usd or force or not report.ok:
                self.attribution_reporter.format_and_log(
                    report,
                    min_delta_usd=min_delta_usd,
                    log_level=logging.INFO
                )
            
            # Всегда записываем в JSONL
            self.attribution_reporter.write_jsonl(report)
            
            # Обновляем последний snapshot
            self.last_equity_snapshot = curr_snapshot
            self.last_attrib_ts = current_time
            
            return report
            
        except Exception as e:
            logger.error(f"[Attribution] Ошибка вычисления атрибуции: {e}", exc_info=True)
            return None
    
    async def log_trading_state(self, cycle: int, pool_price: float, hyper_price: float, delta: float, health_status: str = "HEALTHY"):
        try:
            import sys
            from datetime import datetime
            
            # Расчет полной экспозиции с учетом всех активов
            equity_data = self.calculate_total_equity(pool_price, hyper_price)
            
            self.state.total_equity = equity_data["total_equity"]
            self.state.lp_value_usd = equity_data["lp_value"]
            
            spread_pct = abs(hyper_price - pool_price) / pool_price * 100 if pool_price and pool_price > 0 and math.isfinite(pool_price) and math.isfinite(hyper_price) else 0.0
            if not math.isfinite(spread_pct):
                spread_pct = 0.0
            
            # Расчет метрик производительности
            perf_metrics = self.calculate_performance_metrics()
            
            # Получение LP Rewards (Unclaimed Fees) через новый метод
            try:
                lp_fees_ttl = CONFIG.get("lp_fees_cache_ttl_sec", 300)
                now_ts = time.time()
                lp_fees_cached = None
                if self.lp_fees_cache["data"] is not None and (now_ts - self.lp_fees_cache["timestamp"]) < lp_fees_ttl:
                    lp_fees_cached = self.lp_fees_cache["data"]
                if lp_fees_cached is not None:
                    lp_fees = lp_fees_cached
                else:
                    lp_fees = self.lp_manager.get_uncollected_fees(force_refresh=True)
                    self.lp_fees_cache = {"timestamp": now_ts, "data": lp_fees}
                lp_rewards_aster = lp_fees.get("aster_fees", 0.0)
                lp_rewards_usdt = lp_fees.get("usdt_fees", 0.0)
                lp_rewards_usd = lp_fees.get("total_usd", 0.0)
            except Exception as fees_error:
                logger.error(f"[LogState] Ошибка получения unclaimed fees: {fees_error}. Используем 0.", exc_info=True)
                lp_rewards_aster = 0.0
                lp_rewards_usdt = 0.0
                lp_rewards_usd = 0.0
            
            # Получение LP Exposure
            lp_aster_exposure = self.lp_manager.calculate_aster_exposure(pool_price)
            
            # Расчет Short PnL
            short_size = abs(self.state.short_position)
            short_pnl = 0.0
            if short_size > 0 and self.state.entry_price > 0:
                short_pnl = (self.state.entry_price - hyper_price) * short_size
            
            # Получение Funding Rate и Funding Total
            funding_rate_8h = self.hyper_ws.funding8h if self.hyper_ws.funding8h is not None else 0.0
            funding_total = equity_data.get("funding_total", 0.0)
            
            # Корректировка отображения Funding Total для short позиций
            # Если funding_total отрицательный (получено funding), показываем как положительный
            # Если funding_total положительный (оплачено funding), показываем как отрицательный
            if funding_total < 0:
                funding_display = abs(funding_total)  # Получено funding - показываем как +
            else:
                funding_display = -funding_total  # Оплачено funding - показываем как -
            
            # Расчет метрик рентабельности стратегии
            profitability_metrics = None
            if hasattr(self, '_profitability_initialized') and self._profitability_initialized:
                try:
                    lp_stats = self.lp_manager.get_stats()
                    current_aster_lp = lp_stats.get("total_aster", 0)
                    current_usdt_lp = lp_stats.get("total_usdt", 0)
                    
                    if current_aster_lp > 0 or current_usdt_lp > 0:
                        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Проверяем изменение ликвидности и обновляем начальные значения
                        # если позиция изменилась значительно (более 5%)
                        initial_aster = self.profitability_calculator.initial_aster_amount
                        initial_usdt = self.profitability_calculator.initial_usdt_amount
                        initial_value = initial_aster * pool_price + initial_usdt if initial_aster > 0 or initial_usdt > 0 else 1
                        current_value = current_aster_lp * pool_price + current_usdt_lp
                        
                        # Проверяем изменение позиции (в процентах)
                        if initial_value > 0:
                            position_change_pct = abs((current_value - initial_value) / initial_value * 100)
                            
                            # Если позиция изменилась более чем на 5%, обновляем начальные значения
                            if position_change_pct > 5.0:
                                logger.warning(f"[Profitability] ⚠️ Позиция изменилась на {position_change_pct:.2f}% "
                                             f"(было: {initial_aster:.4f} ASTER + {initial_usdt:.4f} USDT, "
                                             f"стало: {current_aster_lp:.4f} ASTER + {current_usdt_lp:.4f} USDT). "
                                             f"Обновляем начальные значения для корректного расчета IL.")
                                
                                # Получаем текущие fees и funding для обновления базовой линии
                                current_fees = self.lp_manager.get_uncollected_fees(force_refresh=False)
                                current_fees_token0 = current_fees.get("aster_fees", 0.0)
                                current_fees_token1 = current_fees.get("usdt_fees", 0.0)
                                
                                # Обновляем начальные значения на текущие
                                self.profitability_calculator.set_initial_position(
                                    aster_amount=current_aster_lp,
                                    usdt_amount=current_usdt_lp,
                                    price=pool_price,
                                    initial_fees_token0=current_fees_token0,
                                    initial_fees_token1=current_fees_token1,
                                    initial_funding_total=funding_total
                                )
                                logger.info(f"[Profitability] ✅ Начальные значения обновлены для корректного расчета IL")
                        
                        # КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Получаем trading fees из daily_balance_tracker
                        # ВАЖНО: realized_pnl_usd не используем из total_realized_pnl_usd, так как он уже включает fees и funding
                        # Вместо этого используем только closedPnl из закрытых позиций (если будет доступен)
                        trading_fees_usd = 0.0
                        realized_pnl_usd = 0.0  # TODO: Получать closedPnl из закрытых позиций отдельно
                        try:
                            if hasattr(self, 'daily_balance_tracker') and self.daily_balance_tracker:
                                current_record = self.daily_balance_tracker.current_record
                                if current_record:
                                    trading_fees_usd = current_record.trading_fees_hyper_usd
                                    # ВАЖНО: Не используем total_realized_pnl_usd, так как он уже включает fees и funding
                                    # Реализованный PnL из закрытых позиций нужно получать отдельно из risk_manager или state
                                    # Пока оставляем 0, так как closedPnl не хранится отдельно
                        except Exception as e:
                            logger.debug(f"[Profitability] Не удалось получить trading fees: {e}")
                        
                        profitability_metrics = self.profitability_calculator.calculate_profitability(
                            current_price=pool_price,
                            current_aster=current_aster_lp,
                            current_usdt=current_usdt_lp,
                            fees_token0=lp_rewards_aster,
                            fees_token1=lp_rewards_usdt,
                            funding_total=funding_total,
                            funding_rate_8h=funding_rate_8h,
                            trading_fees_usd=trading_fees_usd,
                            realized_pnl_usd=realized_pnl_usd
                        )
                        
                        # ФИНАНСОВЫЙ УЧЁТ: Записываем funding payment в Ledger
                        if profitability_metrics:
                            from financial_ledger import TransactionType
                            # Funding earned может быть отрицательным (платим) или положительным (получаем)
                            funding_delta = profitability_metrics.funding_earned_usd - getattr(self, '_last_funding_earned', 0.0)
                            if abs(funding_delta) > 0.01:
                                self.financial_ledger.record_transaction(
                                    TransactionType.FUNDING_PAYMENT,
                                    funding_delta,  # Может быть отрицательным (платим) или положительным (получаем)
                                    f"Funding payment: rate={funding_rate_8h*100:.4f}% (8h), total={funding_total:.4f}"
                                )
                                self._last_funding_earned = profitability_metrics.funding_earned_usd
                            
                            # ФИНАНСОВЫЙ УЧЁТ: Записываем trading fees в Ledger
                            trading_fees_delta = trading_fees_usd - getattr(self, '_last_trading_fees', 0.0)
                            if abs(trading_fees_delta) > 0.01:
                                self.financial_ledger.record_transaction(
                                    TransactionType.TRADING_FEE,
                                    -abs(trading_fees_delta),  # Всегда отрицательное (затрата)
                                    f"Trading fees on Hyperliquid: {trading_fees_usd:.4f} USD"
                                )
                                self._last_trading_fees = trading_fees_usd
                            
                            # ФИНАНСОВЫЙ УЧЁТ: Записываем realized PnL в Ledger
                            realized_pnl_delta = realized_pnl_usd - getattr(self, '_last_realized_pnl', 0.0)
                            if abs(realized_pnl_delta) > 0.01:
                                self.financial_ledger.record_transaction(
                                    TransactionType.REALIZED_PNL,
                                    realized_pnl_delta,  # Может быть положительным (прибыль) или отрицательным (убыток)
                                    f"Realized PnL from closed positions: {realized_pnl_usd:.4f} USD"
                                )
                                self._last_realized_pnl = realized_pnl_usd
                            
                            # ФИНАНСОВЫЙ УЧЁТ: Рассчитываем и записываем gamma loss
                            try:
                                # Получаем активную позицию для position_id
                                lp_positions = self.lp_manager.find_existing_positions(force_refresh=False)
                                active_position = max(lp_positions, key=lambda p: p.liquidity) if lp_positions else None
                                
                                if active_position and profitability_metrics:
                                    lp_value_usd = current_aster_lp * pool_price + current_usdt_lp
                                    # HODL value (что было бы, если бы просто держали активы)
                                    # Используем baseline из IL калькулятора
                                    position_id = str(active_position.token_id) if hasattr(active_position, 'token_id') else "default"
                                    baseline = self.il_calculator_fixed.get_baseline(position_id)
                                    if baseline:
                                        hodl_value_usd = baseline.aster_amount * pool_price + baseline.usdt_amount
                                        fees_earned_usd = profitability_metrics.fees_earned_usd
                                        
                                        # Получаем предыдущие значения
                                        prev_lp_value = getattr(self, '_last_lp_value', lp_value_usd)
                                        prev_hodl_value = getattr(self, '_last_hodl_value', hodl_value_usd)
                                        prev_fees = getattr(self, '_last_fees_earned', fees_earned_usd)
                                        
                                        # Рассчитываем gamma loss
                                        gamma_loss, _ = self.gamma_loss_calculator.calculate_gamma_loss(
                                            lp_value_usd=lp_value_usd,
                                            hodl_value_usd=hodl_value_usd,
                                            fees_earned_usd=fees_earned_usd,
                                            previous_lp_value_usd=prev_lp_value,
                                            previous_hodl_value_usd=prev_hodl_value,
                                            previous_fees_earned_usd=prev_fees
                                        )
                                        
                                        # Сохраняем текущие значения
                                        self._last_lp_value = lp_value_usd
                                        self._last_hodl_value = hodl_value_usd
                                        self._last_fees_earned = fees_earned_usd
                            except Exception as gamma_error:
                                logger.debug(f"[GammaLoss] Ошибка расчета gamma loss: {gamma_error}")
                except Exception as e:
                    logger.debug(f"[Profitability] Ошибка расчета метрик рентабельности: {e}")
            
            # Получение начального и текущего капитала
            initial_equity = perf_metrics.get('initial_equity', 0) if perf_metrics else (self.initial_equity if hasattr(self, 'initial_equity') and self.initial_equity else equity_data["total_equity"])
            current_equity = equity_data["total_equity"]
            total_pnl = current_equity - initial_equity
            roi_pct = (total_pnl / initial_equity * 100) if initial_equity > 0 else 0.0
            
            # Статус прибыльности
            status_emoji = "✅" if total_pnl >= 0 else "❌"
            status_text = "ПРИБЫЛЬНАЯ" if total_pnl >= 0 else "УБЫТОЧНАЯ"
            
            # Расчет APR
            if perf_metrics:
                apr_monthly = perf_metrics.get('apr_monthly_pct', 0.0)
                apr_annual = perf_metrics.get('apr_annual_pct', 0.0)
                uptime_hours = perf_metrics.get('uptime_hours', 0.0)
                uptime_minutes = int((uptime_hours % 1) * 60)
                uptime_display = f"{int(uptime_hours)}ч {uptime_minutes}м"
            else:
                apr_monthly = 0.0
                apr_annual = 0.0
                uptime_display = "0ч 0м"
            
            # Форматирование времени
            current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            
            # Добавляем статус деградации в вывод
            status_icon = "✅" if health_status == "HEALTHY" else "⚠️" if health_status == "DEGRADED" else "❌"
            degraded_components_str = f" ({', '.join(self.degraded_components)})" if self.degraded_components else ""
            
            # Вывод метрик в нужном формате
            print("=" * 80, flush=True)
            print(f"📊 ЦИКЛ #{cycle} | {current_time} | {status_icon} {health_status}{degraded_components_str}", flush=True)
            print("=" * 80, flush=True)
            
            # БАЛАНСЫ
            print("💰 БАЛАНСЫ:", flush=True)
            print(f"   Начальный: ${initial_equity:.2f} USDC", flush=True)
            print(f"   Текущий:   ${current_equity:.2f} USDC", flush=True)
            pnl_sign = "+" if total_pnl >= 0 else ""
            print(f"   PnL:       ${pnl_sign}{total_pnl:.2f} USDC ({pnl_sign}{roi_pct:.2f}%)", flush=True)
            print(f"   Статус:    {status_emoji} {status_text}", flush=True)
            print("", flush=True)
            
            # ПРОИЗВОДИТЕЛЬНОСТЬ
            print("📈 ПРОИЗВОДИТЕЛЬНОСТЬ:", flush=True)
            roi_sign = "+" if roi_pct >= 0 else ""
            print(f"   ROI:       {roi_sign}{roi_pct:.2f}%", flush=True)
            apr_monthly_sign = "+" if apr_monthly >= 0 else ""
            print(f"   APR (мес): {apr_monthly_sign}{apr_monthly:.2f}%", flush=True)
            apr_annual_sign = "+" if apr_annual >= 0 else ""
            print(f"   APR (год): {apr_annual_sign}{apr_annual:.2f}%", flush=True)
            print(f"   Время:     {uptime_display}", flush=True)
            print("", flush=True)
            
            # РАСПРЕДЕЛЕНИЕ КАПИТАЛА
            print("💼 РАСПРЕДЕЛЕНИЕ КАПИТАЛА:", flush=True)
            print(f"   LP Value:      ${equity_data['lp_value']:.2f} USDC", flush=True)
            # Всегда показываем LP Rewards (Unclaimed Fees), даже если они 0
            print(f"   LP Rewards:    ${lp_rewards_usd:.6f} USDC ({lp_rewards_aster:.6f} ASTER + {lp_rewards_usdt:.6f} USDT)", flush=True)
            print(f"   BSC Balance:   ${equity_data['bsc_total_usd']:.2f} USDC", flush=True)
            print(f"   Hyper Account: ${equity_data['hyper_account_value']:.2f} USDC", flush=True)
            print("", flush=True)
            
            # ПОЗИЦИИ
            print("📊 ПОЗИЦИИ:", flush=True)
            print(f"   LP Exposure:   {lp_aster_exposure:.4f} ASTER", flush=True)
            print(f"   Short Size:    {short_size:.4f} ASTER (${short_size * hyper_price:.2f})", flush=True)
            if short_size > 0:
                short_pnl_sign = "+" if short_pnl >= 0 else ""
                print(f"   Short PnL:    ${short_pnl_sign}{short_pnl:.2f} USDC (Entry: ${self.state.entry_price:.6f})", flush=True)
            else:
                print(f"   Short PnL:    $0.00 USDC (Entry: $0.000000)", flush=True)
            if funding_rate_8h != 0.0:
                print(f"   Funding Rate: {funding_rate_8h * 100:.4f}% (8h)", flush=True)
            funding_sign = "+" if funding_display >= 0 else ""
            print(f"   Funding Total: ${funding_sign}{abs(funding_display):.4f} USDC", flush=True)
            print("", flush=True)
            
            # РЕНТАБЕЛЬНОСТЬ СТРАТЕГИИ
            if profitability_metrics:
                print("💰 РЕНТАБЕЛЬНОСТЬ СТРАТЕГИИ:", flush=True)
                print(f"   LP Fees (доход):      ${profitability_metrics.fees_earned_usd:.6f} USDC", flush=True)
                print(f"   Funding (доход):      ${profitability_metrics.funding_earned_usd:.6f} USDC (APR: {profitability_metrics.funding_rate_apr:.2f}%)", flush=True)
                print(f"   Impermanent Loss:     ${profitability_metrics.impermanent_loss_usd:.6f} USDC ({profitability_metrics.impermanent_loss_pct:.2f}%)", flush=True)
                net_sign = "+" if profitability_metrics.net_profit_usd >= 0 else ""
                print(f"   Чистая прибыль:       ${net_sign}{profitability_metrics.net_profit_usd:.6f} USDC ({net_sign}{profitability_metrics.net_profit_pct:.2f}%)", flush=True)
                status_profit = "✅ ПРИБЫЛЬНО" if profitability_metrics.is_profitable else "❌ УБЫТОЧНО"
                print(f"   Статус:               {status_profit}", flush=True)
                if profitability_metrics.projected_daily_fees > 0 or profitability_metrics.projected_daily_funding > 0:
                    print(f"   Прогноз (день):       Fees: ${profitability_metrics.projected_daily_fees:.4f}, Funding: ${profitability_metrics.projected_daily_funding:.4f}", flush=True)
                if profitability_metrics.break_even_days > 0:
                    print(f"   До безубыточности:    {profitability_metrics.break_even_days:.1f} дней", flush=True)
                
                # Мониторинг IL с алертами
                if profitability_metrics.impermanent_loss_pct > 1.0:  # IL > 1% за период
                    logger.warning(f"⚠️ [IL Alert] IL превысил 1%: {profitability_metrics.impermanent_loss_pct:.2f}% "
                                 f"(${profitability_metrics.impermanent_loss_usd:.2f})")
                
                if profitability_metrics.impermanent_loss_usd > profitability_metrics.fees_earned_usd:
                    logger.error(f"❌ [IL Alert] IL ({profitability_metrics.impermanent_loss_usd:.2f}) > Fees "
                               f"({profitability_metrics.fees_earned_usd:.2f})! Комиссии не компенсируют потери.")
                    await self.send_alert(f"Критично: IL превысил собранные fees! IL: ${profitability_metrics.impermanent_loss_usd:.2f}, "
                                        f"Fees: ${profitability_metrics.fees_earned_usd:.2f}")
                
                # Проверка соотношения Fees/IL
                if profitability_metrics.impermanent_loss_usd > 0:
                    fees_to_il_ratio = profitability_metrics.fees_earned_usd / profitability_metrics.impermanent_loss_usd if profitability_metrics.impermanent_loss_usd > 0 and math.isfinite(profitability_metrics.impermanent_loss_usd) and math.isfinite(profitability_metrics.fees_earned_usd) else 0.0
                    if not math.isfinite(fees_to_il_ratio):
                        fees_to_il_ratio = 0.0
                    if fees_to_il_ratio < 1.5:
                        logger.warning(f"⚠️ [IL Alert] Низкое соотношение Fees/IL: {fees_to_il_ratio:.2f} "
                                     f"(рекомендуется > 1.5)")
                
                print("", flush=True)
            
            # ЦЕНЫ
            print("💱 ЦЕНЫ:", flush=True)
            print(f"   Pool:  ${pool_price:.6f} USDT/ASTER", flush=True)
            print(f"   Hyper: ${hyper_price:.6f} USDC/ASTER", flush=True)
            print(f"   Spread: {spread_pct:.3f}%", flush=True)
            print("=" * 80, flush=True)
            
            # КРИТИЧЕСКОЕ: Сохраняем метрики в историю для мониторинга
            try:
                metric_record = {
                    "cycle": cycle,
                    "timestamp": time.time(),
                    "datetime": current_time,
                    "health_status": health_status,
                    "initial_equity": initial_equity,
                    "current_equity": current_equity,
                    "total_pnl": total_pnl,
                    "roi_pct": roi_pct,
                    "status": status_text,
                    "lp_value": equity_data['lp_value'],
                    "lp_rewards_usd": lp_rewards_usd,
                    "lp_rewards_aster": lp_rewards_aster,
                    "lp_rewards_usdt": lp_rewards_usdt,
                    "bsc_balance": equity_data['bsc_total_usd'],
                    "hyper_account_value": equity_data['hyper_account_value'],
                    "lp_aster_exposure": lp_aster_exposure,
                    "short_size": short_size,
                    "short_pnl": short_pnl,
                    "short_entry_price": self.state.entry_price,
                    "funding_rate_8h": funding_rate_8h,
                    "funding_total": funding_display,
                    "pool_price": pool_price,
                    "hyper_price": hyper_price,
                    "spread_pct": spread_pct,
                    "delta": delta,
                    "apr_monthly": apr_monthly,
                    "apr_annual": apr_annual,
                    "uptime_display": uptime_display
                }
                
                # Добавляем метрики рентабельности если они есть
                if profitability_metrics:
                    metric_record.update({
                        "fees_earned_usd": profitability_metrics.fees_earned_usd,
                        "funding_earned_usd": profitability_metrics.funding_earned_usd,
                        "impermanent_loss_usd": profitability_metrics.impermanent_loss_usd,
                        "impermanent_loss_pct": profitability_metrics.impermanent_loss_pct,
                        "net_profit_usd": profitability_metrics.net_profit_usd,
                        "net_profit_pct": profitability_metrics.net_profit_pct,
                        "is_profitable": profitability_metrics.is_profitable,
                        "projected_daily_fees": profitability_metrics.projected_daily_fees,
                        "projected_daily_funding": profitability_metrics.projected_daily_funding
                    })
                
                # Сохраняем в историю
                self.metrics_history.save_metric(metric_record)
                
                # КРИТИЧЕСКОЕ: Обновляем ежедневный трекер балансов
                try:
                    # Обновляем баланс
                    self.daily_tracker.update_balance(current_equity)
                    
                    # Записываем funding (передаем накопленное значение, трекер сам вычислит изменение)
                    # КРИТИЧЕСКОЕ: funding_total - это cumulative funding, трекер отслеживает изменение
                    self.daily_tracker.record_funding(
                        funding_usd=funding_total,  # ИСПРАВЛЕНО: используем funding_usd вместо funding_total
                        funding_rate_8h=funding_rate_8h  # ИСПРАВЛЕНО: используем funding_rate_8h вместо funding_rate
                    )
                    
                    # Записываем IL если есть метрики
                    if profitability_metrics:
                        self.daily_tracker.record_impermanent_loss(
                            profitability_metrics.impermanent_loss_usd
                        )
                    
                    # Записываем размер позиции
                    if short_size > 0:
                        self.daily_tracker.update_position_size(short_size)
                    
                except Exception as tracker_error:
                    logger.warning(f"[DailyTracker] Ошибка обновления трекера: {tracker_error}")
                
            except Exception as history_error:
                logger.error(f"[MetricsHistory] Ошибка сохранения метрики в историю: {history_error}", exc_info=True)
            
        except Exception as e:
            logger.error(f"Error logging state: {e}", exc_info=True)

    async def log_performance_stats(self):
        stats = self.performance_monitor.get_performance_stats()
        state_stats = self.state.get_stats()
        
        logger.info(f"[Performance] Cycles: {stats.get('total_cycles', 0)}, "
                   f"Trades: {state_stats.get('total_trades', 0)}, "
                   f"Errors: {stats.get('total_errors', 0)}")
        
        logger.info(f"[Risk] Total PnL: {state_stats.get('total_pnl', 0):.6f}, "
                   f"Win Rate: {state_stats.get('win_rate', 0):.1f}%, "
                   f"Position: {state_stats.get('short_position', 0):.6f}")

    async def generate_final_report(self):
        report = self.performance_monitor.generate_performance_report()
        state_stats = self.state.get_stats()
        
        logger.info(f"\nFINAL TRADING REPORT\n{report}")
        logger.info(f"\nTRADING STATS:")
        logger.info(f"Total Trades: {state_stats.get('total_trades', 0)}")
        logger.info(f"Win Rate: {state_stats.get('win_rate', 0):.1f}%")
        logger.info(f"Total PnL: ${state_stats.get('total_pnl', 0):.6f}")
        logger.info(f"Final Position: {state_stats.get('short_position', 0):.6f} ASTER")

    async def send_alert(self, message: str):
        if CONFIG.get("telegram_bot_token") and CONFIG.get("telegram_chat_id"):
            logger.info(f"[Alert] {message}")
        else:
            logger.info(f"[Alert] {message}")
    
    async def cleanup(self):
        logger.info("Cleaning up resources...")
        self.is_running = False
        self.hyper_ws.stop()
        
        if hasattr(self.lp_manager, 'cleanup'):
            self.lp_manager.cleanup()
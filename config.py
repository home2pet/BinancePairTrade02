"""
Конфигурация бота для хеджирования LP позиций
Использует pool_metrics_config для централизованного управления метриками
"""
import os
import logging
from typing import List, Dict, Any
from pathlib import Path
from dotenv import load_dotenv

# Импортируем модуль конфигурации метрик
from pool_metrics_config import get_pool_metrics_config, PoolMetricsConfig

# Сначала создаем логгер
logger = logging.getLogger("config")

# Загружаем переменные окружения из my.env файла в текущей директории
# Если my.env не найден, пытаемся загрузить .env (fallback для совместимости)
my_env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "my.env")
env_loaded = load_dotenv(dotenv_path=my_env_path)
if not env_loaded:
    # Пробуем загрузить .env как fallback для совместимости
    env_file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    env_loaded = load_dotenv(dotenv_path=env_file_path)
    if env_loaded:
        logger.info(f"[Config] Загружены переменные окружения из {env_file_path}")
    else:
        logger.warning(f"[Config] my.env или .env файл не найден. Убедитесь, что переменные окружения установлены.")

def get_env(name: str, default=None, required: bool = False) -> Any:
    """Безопасное получение переменной окружения"""
    value = os.environ.get(name, default)
    if required and value is None:
        raise ValueError(f"Требуется переменная окружения: {name}")
    return value


# PHASE 2: Определение корня проекта (относительно config.py)
def get_project_root() -> Path:
    """
    Возвращает корневую директорию проекта.
    Предполагает, что config.py находится в корне проекта.
    """
    return Path(__file__).parent.resolve()


# PHASE 2: Определение режима работы (dev/prod)
ENV_MODE = get_env("ENV", "dev").lower()  # dev или prod
PROJECT_ROOT = get_project_root()

# PHASE 2: Пути на основе env vars или относительные к project root
def get_data_dir() -> Path:
    """Возвращает директорию для данных"""
    data_dir = get_env("DATA_DIR")
    if data_dir:
        return Path(data_dir).expanduser().resolve()
    return PROJECT_ROOT / "data"


def get_log_dir() -> Path:
    """Возвращает директорию для логов"""
    log_dir = get_env("LOG_DIR")
    if log_dir:
        return Path(log_dir).expanduser().resolve()
    return PROJECT_ROOT / "logs"


def get_state_dir() -> Path:
    """Возвращает директорию для state snapshots"""
    state_dir = get_env("STATE_DIR")
    if state_dir:
        return Path(state_dir).expanduser().resolve()
    return PROJECT_ROOT / "state_snapshots"


def get_profiles_dir() -> Path:
    """Возвращает директорию для профилей"""
    profiles_dir = get_env("PROFILES_DIR")
    if profiles_dir:
        return Path(profiles_dir).expanduser().resolve()
    return PROJECT_ROOT / "profiles"


def get_research_dir() -> Path:
    """Возвращает директорию для research"""
    research_dir = get_env("RESEARCH_DIR")
    if research_dir:
        return Path(research_dir).expanduser().resolve()
    return PROJECT_ROOT / "research"


# PHASE 2: Создаем директории если не существуют
for dir_path in [get_data_dir(), get_log_dir(), get_state_dir(), get_profiles_dir(), get_research_dir()]:
    dir_path.mkdir(parents=True, exist_ok=True)

# НОВОЕ: Risk Profiles для удобной настройки параметров
RISK_PROFILES = {
    'low': {
        'hedge_ratio': 0.85,
        'max_leverage': 2.0,
        'lp_range_pct': 0.12,  # Широкий диапазон (12%)
        'rebalance_threshold_pct': 0.03,
        'max_gamma_exposure': 0.10,
        'vol_multiplier': 1.5,
        'min_lp_range_pct': 0.10,
        'max_lp_range_pct': 0.20
    },
    'mid': {
        'hedge_ratio': 0.90,
        'max_leverage': 3.0,
        'lp_range_pct': 0.08,  # Средний диапазон (8%)
        'rebalance_threshold_pct': 0.025,
        'max_gamma_exposure': 0.15,
        'vol_multiplier': 1.9,
        'min_lp_range_pct': 0.06,
        'max_lp_range_pct': 0.15
    },
    'high': {
        'hedge_ratio': 0.95,
        'max_leverage': 5.0,
        'lp_range_pct': 0.06,  # Узкий диапазон (6%)
        'rebalance_threshold_pct': 0.02,
        'max_gamma_exposure': 0.20,
        'vol_multiplier': 2.5,
        'min_lp_range_pct': 0.04,
        'max_lp_range_pct': 0.12
    }
}

# Основная конфигурация
CONFIG = {
    # ===== РЕЖИМЫ РАБОТЫ =====
    "mode": "LIVE",  # LIVE или TEST
    "dry_run": False,  # Режим без реальных сделок
    
    # НОВОЕ: Risk Profile (low/mid/high)
    "risk_profile": get_env("RISK_PROFILE", "mid").lower(),  # low/mid/high
    
    # ===== НОВАЯ АРХИТЕКТУРА (Decision Engine) =====
    "use_decision_engine": True,  # Включить новую архитектуру ребалансировки
    "safe_mode": True,  # Безопасный режим включения (ограничения на размер позиций)
    
    # IL Tracker (будет переопределено из pool_metrics_config)
    "il_budget_usd": 10.0,
    "il_history_window_hours": 24.0,
    
    # Gamma Tracker (будет переопределено из pool_metrics_config)
    "gamma_price_history_window": 100,
    "gamma_velocity_period_hours": 1.0,
    
    # Decision Engine (будет переопределено из pool_metrics_config)
    "il_soft_threshold_pct": 0.5,
    "il_hard_threshold_pct": 2.0,
    "il_slope_threshold": 0.01,
    "gamma_pressure_threshold": 0.5,
    "delta_drift_threshold_usd": 140.0,
    "max_rebalance_per_hour": 3,
    "min_decision_interval_sec": 600,  # 10 минут - HARDENING: decision hysteresis
    "max_actions_per_hour": 3,  # HARDENING: action budget
    
    # Risk Cost Engine (будет переопределено из pool_metrics_config)
    "il_cost_multiplier": 1.0,
    "gamma_cost_multiplier": 0.5,
    "delta_cost_multiplier": 0.1,
    "risk_cost_weights": {
        "il": 0.4,
        "gamma": 0.35,
        "delta": 0.25
    },
    
    # AdaptiveRange v2 (будет переопределено из pool_metrics_config)
    "min_lp_range_pct": 0.06,
    "max_lp_range_pct": 0.20,
    "gamma_target_min": 0.1,
    "gamma_target_max": 0.5,
    "il_budget_max_pct": 2.0,
    "range_update_cooldown_minutes": 60,  # HARDENING: cooldown для range updates
    "gamma_freeze_threshold": 0.8,  # HARDENING: freeze при высоком gamma
    
    # Soft Rebalancer (будет переопределено из pool_metrics_config)
    "soft_rebalance_max_chunks": 5,
    "soft_rebalance_min_chunk_size": 10.0,
    "soft_rebalance_twap_interval_sec": 30.0,
    "partial_rebalance_ratio": 0.7,
    "twap_always_reduce_only": True,  # HARDENING: TWAP всегда reduce-only
    "twap_cancel_on_vol_expansion": True,  # HARDENING: отмена TWAP при vol expansion
    
    # Backtest Profile (HARDENING: runtime params)
    "use_backtest_profile": False,  # Использовать параметры из backtest профиля
    "backtest_profile_path": "profiles/ASTER_USDT.json",
    
    # ===== БЕЗОПАСНОСТЬ И КЛЮЧИ =====
    "bsc_private_key": get_env("BSC_PRIVATE_KEY", required=True),
    "hyperliquid_api_key": get_env("HYPERLIQUID_API_KEY", required=True),
    "hyperliquid_secret": get_env("HYPERLIQUID_SECRET", required=True),
    # Адрес Hyperliquid для чтения баланса/позиций.
    # Если не задан в .env, будет использован адрес из HYPERLIQUID_SECRET.
    # Если задан - используется он (даже если отличается от адреса ключа).
    "hyperliquid_wallet_address": get_env("HYPERLIQUID_WALLET_ADDRESS", default=None),  # Опционально: если не указан или пустой, будет автоматически извлечен из HYPERLIQUID_SECRET
    # ВАЖНО: если LP кошелёк (BSC_PRIVATE_KEY) и Hyperliquid-кошелёк (HYPERLIQUID_SECRET) отличаются,
    # это почти всегда означает, что бот будет видеть баланс/позиции не там, где вы ожидаете.
    # По умолчанию требуем совпадение адресов, чтобы избежать торговли "вслепую".
    # Если True — требовать, чтобы BSC кошелёк (LP) и Hyperliquid кошелёк совпадали.
    # У вас Hyper и BSC разные — поэтому по умолчанию False.
    "require_hyper_matches_bsc_wallet": False,
    
    # ===== УВЕДОМЛЕНИЯ =====
    "telegram_bot_token": get_env("TELEGRAM_BOT_TOKEN"),
    "telegram_chat_id": get_env("TELEGRAM_CHAT_ID"),
    
    # ===== КАПИТАЛ И РИСКИ =====
    "initial_capital_usd": float(get_env("INITIAL_CAPITAL_USD", "100.0")),
    "max_capital_usage": 0.7,  # Максимальное использование капитала (70%)
    "max_daily_loss_pct": 5.0,  # Максимальная дневная просадка (5%)
    "max_position_size_pct": 20.0,  # Максимальный размер позиции от капитала (20%)
    
    # ===== ТОКЕНЫ И КОНТРАКТЫ BSC =====
    # НОВОЕ: Загружаем конфигурацию из pool_metrics_config
    # Временная заглушка - будет заполнена после загрузки pool_metrics_config
    "bsc_network": "mainnet",
    "bsc_chain_id": 56,
    
    # ASTER токен (будет переопределено из pool_metrics_config)
    "aster_token": {
        "address": "0x000ae314e2a2172a039b26378814c252734f556a",
        "symbol": "ASTER",
        "decimals": 18
    },
    
    # USDT токен (будет переопределено из pool_metrics_config)
    "usdt_token": {
        "address": "0x55d398326f99059fF775485246999027B3197955",
        "symbol": "USDT",
        "decimals": 18
    },
    
    # PancakeSwap V3 контракты (будет переопределено из pool_metrics_config)
    "pancakeswap_v3": {
        "pool_address": "0x7E58f160B5B77b8B24Cd9900C09A3E730215aC47",
        "factory_address": "0x0BFbCF9fa4f9C56B0F40a671Ad40E0805A091865",
        "router_address": "0x1b81D678ffb9C0263b24A97847620C99d213eB14",
        "position_manager": "0x46A15B0b27311cedF172AB29E4f4766fbE7F4364",
        "fee_tier": 500
    },
    
    # ===== HYPERLIQUID КОНФИГУРАЦИЯ =====
    "hyperliquid": {
        "base_url": "https://api.hyperliquid.xyz",
        "ws_url": "wss://api.hyperliquid.xyz/ws",
        "perp_coin": "ASTER",  # Будет переопределено из pool_metrics_config
        "timeout": 30,
        "leverage": 5.0
    },
    "hyperliquid_leverage": 5.0,  # Будет переопределено из pool_metrics_config
    
    # ===== RPC ENDPOINTS =====
    # Более надежные публичные RPC
    "bsc_rpc_urls": [
        # Приоритетные публичные RPC (более надёжные)
        "https://bsc.publicnode.com",
        "https://bsc-rpc.publicnode.com",
        "https://rpc.ankr.com/bsc",
        "https://binance.llamarpc.com",
        # Официальные Binance dataeed
        "https://bsc-dataseed1.bnbchain.org",
        "https://bsc-dataseed2.bnbchain.org",
        "https://bsc-dataseed3.bnbchain.org",
        "https://bsc-dataseed4.bnbchain.org",
        # Дополнительные публичные RPC
        "https://bsc-dataseed.bnbchain.org",
        "https://bsc-dataseed1.defibit.io",
        "https://bsc-dataseed2.defibit.io",
        "https://bsc-dataseed1.ninicoin.io",
        "https://bsc-dataseed2.ninicoin.io",
    ],
    "rpc_timeout_sec": 30,
    
    # ===== ИНТЕРВАЛЫ И ТАЙМЕРЫ =====
    "poll_interval_sec": 1,
    
    # ===== EQUITY/PnL ATTRIBUTION =====
    "attrib_enabled": True,  # Включить атрибуцию equity
    "attrib_interval_sec": 600,  # Интервал периодической атрибуции (10 минут)
    "attrib_min_delta_usd": 1.0,  # Минимальная дельта для логирования
    "attrib_log_every_sec": 3600,  # Периодический лог даже при малых дельтах (1 час)
    
    # ===== ОПТИМИЗАЦИЯ: Адаптивные диапазоны LP =====
    "use_adaptive_lp_range": True,  # Использовать адаптивные диапазоны на основе волатильности
    # НОВОЕ: Применение Risk Profile к параметрам (если указан в env)
    "risk_profile": get_env("RISK_PROFILE", "mid").lower(),  # low/mid/high
    
    # Применяем параметры из профиля риска
    **{k: v for k, v in RISK_PROFILES.get(
        get_env("RISK_PROFILE", "mid").lower(),
        RISK_PROFILES['mid']
    ).items() if k not in ['hedge_ratio', 'lp_range_pct']},  # Эти параметры задаются отдельно
    
    "base_hedge_ratio": RISK_PROFILES.get(
        get_env("RISK_PROFILE", "mid").lower(),
        RISK_PROFILES['mid']
    )['hedge_ratio'],
    "lp_tick_range": RISK_PROFILES.get(
        get_env("RISK_PROFILE", "mid").lower(),
        RISK_PROFILES['mid']
    )['lp_range_pct'],
    
    "min_lp_range_pct": 0.06,  # 6% минимум (снижено с 7% для лучшей fee capture)
    "max_lp_range_pct": 0.15,  # 15% максимум (снижено с 20% для минимизации IL)
    "vol_multiplier": 1.9,  # Множитель волатильности для расчета диапазона (снижено с 2.5 для узких диапазонов)
    
    # ===== ОПТИМИЗАЦИЯ: Динамический порог ребалансировки =====
    "use_dynamic_rebalance_threshold": True,  # Использовать динамический порог
    "base_rebalance_threshold_usd": 50.0,  # Базовый порог 50 USDC (было 10)
    "min_rebalance_threshold_usd": 30.0,  # Абсолютный минимум
    "max_rebalance_threshold_usd": 140.0,  # Абсолютный максимум
    # КОРРЕКТИРОВКА ДЛЯ МАЛОГО КАПИТАЛА (<2k USDT)
    "tier1_threshold_usd": 150.0,  # Порог для Tier 1 (малый капитал <2k): 150 USDT
    "volatility_multiplier": 3.0,  # Множитель волатильности
    "cost_buffer_multiplier": 1.5,  # Буфер стоимости
    "max_daily_rebalance_cost_usd": 20.0,  # Лимит затрат $20/день
    "min_rebalance_cooldown_sec": 300,  # Минимальный cooldown 5 минут
    
    # ===== ОПТИМИЗАЦИЯ: Batching ребалансов =====
    "use_batched_rebalancing": True,  # Использовать батчинг для мелких дельт
    "min_batch_size_usd": 100.0,  # Минимальный размер батча
    
    # ===== ОПТИМИЗАЦИЯ: LP Range Health Monitor =====
    "use_lp_range_health_monitor": True,  # Использовать мониторинг здоровья диапазона
    
    # ===== ДОПОЛНИТЕЛЬНЫЕ ОПТИМИЗАЦИИ =====
    # Защита от каскадных ликвидаций
    "liquidation_zone_threshold_usd": 3_000_000,  # 3M USDC порог критической зоны
    "liquidation_warning_distance_pct": 0.05,  # 5% до зоны = warning
    "liquidation_critical_distance_pct": 0.03,  # 3% до зоны = critical
    
    # Multi-source Oracle
    "use_multi_source_oracle": True,  # Использовать multi-source oracle
    "oracle_max_deviation_pct": 0.005,  # 0.5% максимальное отклонение
    "oracle_min_sources": 2,  # Минимум источников для консенсуса
    "oracle_timeout_sec": 5.0,  # Таймаут для каждого источника
    
    # Atomic Position Snapshots
    "use_atomic_snapshots": True,  # Использовать атомарные снимки позиций
    
    # Funding-aware Adaptive Hedging
    "use_funding_adaptive_hedging": True,  # Использовать адаптивное хеджирование
    "funding_neutral_threshold": 0.001,  # 0.1% нейтральная зона
    "funding_favorable_threshold": 0.001,  # 0.1% благоприятный
    "funding_unfavorable_threshold": -0.001,  # -0.1% неблагоприятный
    
    # TWAP для крупных ордеров
    "use_twap_for_large_orders": True,  # Использовать TWAP для крупных ордеров
    "twap_duration_minutes": 30,  # Длительность TWAP исполнения
    "twap_max_chunk_usd": 50_000,  # Максимальный размер chunk в USDC,  # Интервал проверки дельты (секунды) - ОПТИМИЗИРОВАНО: каждую секунду для быстрой реакции на резкие скачки цены
    
    # Трехзональная система ребалансировки для баланса дельта-нейтральности и прибыльности
    # ОПТИМИЗАЦИЯ: Пороги дельты для узких диапазонов LP (2-3% согласно рекомендациям)
    # ВАЖНО: Минимальный ордер на Hyperliquid = $10 USDC, поэтому хедж-коррекция должна быть >= $10 USDC
    # 0-2% (0-0.02): Почти нейтрально, комиссии покрывают отклонения → не ребалансировать
    # 2-5% (0.02-0.05): Ребалансировать если экономически оправдано → порог 2.5% (0.025)
    # >5% (>0.05): Значительное смещение, IL растет экспоненциально → ребалансировать немедленно
    "delta_rebalance_threshold": 0.025,  # Порог дельты для ребаланса (2.5% = 0.025) - ОПТИМИЗАЦИЯ
    "critical_delta_pct": 5.0,  # Критическая дельта (>5%) - ребалансировать немедленно
    "medium_delta_pct": 2.5,  # Средняя дельта (2.5-5%) - ребалансировать при экономической целесообразности
    "safe_delta_pct": 2.0,  # Безопасная дельта (2-2.5%) - начальная зона внимания
    "critical_delta_usd": 0,  # Без ограничения USD для критической зоны (может быть < $10 для критических случаев)
    "medium_delta_usd": 10.0,  # Минимум $10 для средней зоны (ограничение Hyperliquid: минимальный ордер $10 USDC)
    "safe_delta_usd": 10.0,  # Минимум $10 для безопасной зоны (ограничение Hyperliquid: минимальный ордер $10 USDC)
    "critical_rebalance_interval_sec": 0,  # Немедленная ребалансировка в критической зоне
    "medium_rebalance_interval_sec": 300,  # 5 минут для средней зоны
    "safe_rebalance_interval_sec": 900,  # 15 минут для безопасной зоны
    "max_rebalance_interval_sec": 3600,  # 1 час - принудительная ребалансировка
    "health_check_interval": 300,  # Интервал проверки здоровья (секунды)
    "max_unhedged_time_sec": 600,  # Максимальное время незахеджированной LP позиции (10 минут) перед экстренным выходом
    
    # ===== ПАРАМЕТРЫ ТОРГОВЛИ =====
    "min_trade_size_usd": 1.0,  # Минимальный размер сделки в USD
    "max_trade_size_usd": 50.0,  # Максимальный размер сделки в USD
    # min_delta_usd теперь зависит от зоны (см. выше в ИНТЕРВАЛЫ И ТАЙМЕРЫ)
    "optimal_delta_usd": 100.0,  # Оптимальная дельта для торговли (USD) - оптимальный размер для минимизации издержек
    "min_lp_fees_for_rebalance_usd": 0.4,  # При текущих объёмах (fees ~$0.4-0.5/день) иначе условие почти никогда не сработает
    "max_trade_size_aster": 250.0,  # Максимальный размер сделки в ASTER (увеличено для полного хеджирования больших LP позиций)
    "min_trade_qty": 0.01,  # Минимальное количество для торговли
    "max_price_spread_pct": 2.0,  # Максимальный допустимый спред между ценами (2%)
    
    # Параметры ордеров (ОПТИМИЗИРОВАНО для maker комиссий)
    # ОПТИМИЗАЦИЯ: Увеличение соотношения maker ордеров для экономии на комиссиях
    "order_slippage": 0.002,  # Проскальзывание для ордеров (0.2%) - было 0.5%, для maker ордеров
    "maker_price_offset_pct": 0.001,  # Смещение цены для maker ордеров (0.1% - меньше offset для быстрого исполнения)
    "maker_wait_time_sec": 60.0,  # Время ожидания maker ордера (60 сек - ОПТИМИЗАЦИЯ: увеличено с 30 для большего % maker)
    "maker_price_steps": [0.0005, 0.001, 0.002],  # Постепенное сближение с mid для maker (0.05%, 0.1%, 0.2%)
    "maker_max_attempts": 3,  # Максимум попыток maker перед IOC (ОПТИМИЗАЦИЯ: увеличено с 2)
    "swap_slippage_tolerance": 0.002,  # Slippage tolerance для свапов (0.2% - ОПТИМИЗАЦИЯ: снижено для минимизации потерь)
    "mint_slippage_tolerance": 0.998,  # Slippage tolerance для mint LP (0.2% - ОПТИМИЗАЦИЯ: снижено)
    "max_swap_slippage_pct": 0.2,  # Максимальное проскальзывание для свапов (0.2%) - используется для проверки
    "swap_max_attempts": 3,  # Максимум попыток для swap (уменьшено для экономии газа)
    "swap_min_out_discount_steps": [0.0, 0.01, 0.02],  # Более агрессивные шаги снижения minOut (0%, 1%, 2%)
    "swap_amount_in_factor_steps": [1.0, 0.8, 0.6],  # Более агрессивные шаги деления amountIn (1.0, 0.8, 0.6)
    "swap_gas_limit": 300000,  # Оптимизированный gas limit для swap (уменьшено с 420000)
    "order_timeout": 30,  # Таймаут ордера (секунды) - устарело, используем maker_wait_time_sec
    "max_order_retries": 3,  # Максимальное количество попыток
    "order_retry_price_steps": [0.002, 0.003, 0.005, 0.01],  # Шаги увеличения цены для повторных попыток (0.2%, 0.3%, 0.5%, 1.0%)
    
    # ОПТИМИЗАЦИЯ КОМИССИЙ: Накопление дельт
    "delta_accumulation": {
        "enabled": True,  # Включить накопление маленьких дельт
        "min_accumulation_usd": 20.0,  # Минимум для накопления
        "optimal_accumulation_usd": 30.0,  # Оптимальный размер для торговли
        "max_accumulation_usd": 50.0,  # Максимум накопления перед торговлей
        "max_accumulation_time_sec": 3600,  # Максимум 1 час накопления
    },
    
    # Приоритеты торговли
    "trading_priorities": {
        "critical_delta_usd": 50.0,  # Критическая дельта (торгуем немедленно)
        "ignore_delta_usd": 5.0,  # Игнорируем дельты < $5 (не окупит комиссии)
    },
    
    # ===== ПАРАМЕТРЫ LP ПОЗИЦИИ =====
    # Дублируем для совместимости (используется в некоторых местах как shortcut)
    "pool_address": "0x7E58f160B5B77b8B24Cd9900C09A3E730215aC47",
    "token0_decimals": 18,
    "token1_decimals": 18,
    "aster_is_token0": True,
    
    "lp_allocation": 0.5,  # Доля капитала для LP (50%)
    "lp_tick_range": 0.02,  # Базовый диапазон тиков для LP позиции (2% = ±1% от центра) - ОПТИМИЗАЦИЯ: узкий диапазон для максимизации комиссий и минимизации IL
    "current_lp_range": 0.02,  # Текущий адаптивный диапазон (используется для hysteresis при адаптации)
    "lp_min_value_usd": 10.0,  # Минимальная стоимость LP позиции
    "min_lp_position_usd": 10.0,  # Минимум для создания новой LP позиции
    "min_free_balance_to_add_usd": 1.0,  # Минимум свободного баланса для добавления в существующую позицию
    
    # Настройки сбора комиссий
    # ИСПРАВЛЕНО: Увеличено для уменьшения частоты сбора
    "min_fees_to_collect_usd": 5.0,  # Минимум для отдельного сбора комиссий (увеличено до $5.0)
    "min_fees_on_rebalance_usd": 3.0,  # Минимум для сбора при ребалансировке (увеличено до $3.0)
    "fee_collection_interval_sec": 14400,  # Интервал проверки отдельного сбора комиссий (4 часа)
    "force_collect_after_hours": 24,  # Принудительный сбор каждые 24 часа, даже если fees < порога
    "collect_gas_limit": 250000,  # Оптимизированный gas limit для collect (уменьшено с 350000)
    
    # НОВОЕ: Автоматический ребаланс LP
    # ⚠️ ВНИМАНИЕ: Ребаланс стоит ~$3-10 в gas fees!
    # 💡 ЛОГИКА: Узкий диапазон (±1-2%) максимизирует комиссии и минимизирует IL
    # Ребалансируем когда цена выходит за ±0.5% от центра диапазона (≈25% от ширины для диапазона 2%)
    "auto_lp_rebalance": True,  # Включить автоматический ребаланс
    "lp_rebalance_check_interval_sec": 60,  # Интервал проверки (1 минута) - ОПТИМИЗАЦИЯ: более частые проверки для узких диапазонов
    "lp_rebalance_min_distance_pct": 25.0,  # ОПТИМИЗАЦИЯ: Ребалансируем когда расстояние до границы < 25% от ширины диапазона (это ≈±0.5% от центра для диапазона 2%)
    "lp_range_percent": 0.01,  # Диапазон для "максимум доходности" (1% = ±0.5% от центра)
    
    # ОПТИМИЗАЦИЯ: Хеджирование только при выходе цены за ±1% от центра диапазона
    "hedge_only_on_price_deviation": True,  # Хеджировать только при значительном отклонении цены
    "hedge_price_deviation_pct": 1.0,  # Минимальное отклонение цены для хеджирования (±1% от центра диапазона)
    "hedge_check_interval_sec": 10,  # Интервал проверки дельты для хеджирования (10 секунд для частой проверки)

    # Управление ордерами на Hyperliquid (для максимальной доходности и контроля дельты)
    # ОПТИМИЗАЦИЯ: Увеличение соотношения maker ордеров для экономии на комиссиях (maker: 0.02%, taker: 0.03%)
    "order_management": {
        "maker_attempts": 5,  # Сколько раз пробуем maker перед IOC (увеличено до 5 для лучшего исполнения)
        "maker_wait_sec": 15.0,  # Сколько ждём исполнение maker перед отменой/перестановкой (15 сек - оптимальный баланс между скоростью и экономией)
        "maker_progressive_pricing": True,  # Использовать постепенное сближение с mid для maker
        "maker_price_steps": [0.0005, 0.001, 0.002],  # Шаги цены для maker (0.05%, 0.1%, 0.2% от mid)
        "use_ioc_on_fallback": True,  # Если maker не исполнился — добиваем IOC/taker
        "min_maker_probability": 0.3  # Минимальная вероятность исполнения maker для попытки (30%)
    },
    "lp_use_balance_percent": 0.95,  # Какой % баланса использовать для LP (0.95 = 95%)
    "min_value_to_add_usd": 1.0,  # Минимальная сумма для добавления к существующей LP позиции
    
    # НОВОЕ: Автоматическое добавление ликвидности при появлении новых средств
    "lp_auto_add": {
        "enabled": True,  # Включить автоматическое добавление
        "min_amount_usd": 10.0,  # Минимальная сумма для добавления ($10)
        "check_interval_cycles": 12,  # Проверка каждые 12 циклов (примерно каждые 2 минуты)
    },
    "lp_free_balance_check_interval_cycles": 3,  # Проверка свободного баланса каждые 3 цикла (~3 секунды)
    "max_lp_add_iterations": 5,  # Максимальное количество итераций добавления баланса за раз
    
    # ОПТИМИЗАЦИЯ 7: Параметры оптимизации slippage
    "max_order_size_for_slippage_aster": 500.0,  # Максимальный размер ордера без разбиения (ASTER) - УВЕЛИЧЕНО до 500 для избежания разбиения обычных ребалансировок
    "order_split_count": 3,  # Количество частей для разбиения больших ордеров (3-5 частей по 20-30% от объема)
    "order_split_ratio": 0.25,  # Размер каждой части при разбиении (25% = 4 части, можно настроить)
    "disable_order_splitting": False,  # Полностью отключить разбиение ордеров (если True, все ордера выполняются одним ордером)
    
    # ОПТИМИЗАЦИЯ 8: Предсказание движения цены (базовая поддержка)
    "price_prediction_enabled": False,  # Включить предсказание движения цены
    "price_prediction_confidence_threshold": 0.70,  # Минимальная уверенность для проактивного хеджирования (70%)
    
    # ОПТИМИЗАЦИЯ 9: Оптимизация gas costs
    "gas_optimization_enabled": True,  # Включить оптимизацию gas
    "gas_limit_optimization_factor": 0.9,  # Фактор оптимизации gas limit (0.9 = уменьшение на 10%)
    
    # ОПТИМИЗАЦИЯ 10: A/B тестирование параметров
    "ab_testing_enabled": False,  # Включить A/B тестирование
    "ab_test_config": None,  # Конфигурация A/B теста (если включено)
    
    # Оптимальные параметры ребалансировки для максимизации прибыли
    "lp_rebalance": {
        # Критические условия (обязательный ребаланс)
        "min_distance_to_edge": 0.05,  # 5% от края диапазона
        
        # Оптимальные условия (максимизация прибыли)
        "min_fees_threshold_usd": 10.0,  # Минимум $10 комиссий для ребаланса
        "optimal_fees_threshold_usd": 15.0,  # Оптимально $15 комиссий
        "max_il_threshold_pct": 5.0,  # Максимум 5% IL перед ребалансом
        
        # Временные интервалы
        "min_rebalance_interval_hours": 24,  # Минимум 24 часа между ребалансами
        "optimal_rebalance_interval_hours": 72,  # Оптимально 3 дня
        "max_rebalance_interval_hours": 720,  # Максимум 30 дней
        
        # Gas cost
        "estimated_gas_cost_usd": 5.0,  # Примерная стоимость gas для ребаланса
    },
    
    # ===== HYPERLIQUID КОНКРЕТНЫЕ НАСТРОЙКИ =====
    "hyperliquid_ws_url": "wss://api.hyperliquid.xyz/ws",
    "hyper_coin": "ASTER",  # Торгуемая монета на Hyperliquid
    "capital_usd": 100.0,  # Начальный капитал
    
    # ===== УПРАВЛЕНИЕ РИСКАМИ =====
    "risk_management": {
        # ОПТИМИЗАЦИЯ: LP-специфичные лимиты для контроля IL и gamma
        "max_il_per_position_pct": 0.08,  # 8% max IL на позицию
        "max_daily_rebalance_cost_usd": 20.0,  # $20/день на ребалансы
        "max_gamma_exposure": 0.15,  # Максимальная gamma (normalized)
        
        # LP range ограничения
        "min_lp_range_width_pct": 0.07,  # 7% минимум
        "max_lp_range_width_pct": 0.20,  # 20% максимум
        
        # Out-of-range лимиты
        "max_out_of_range_time_pct": 0.30,  # Max 30% времени вне диапазона
        "rebalance_range_threshold_pct": 0.03,  # Ребаланс если <3% до края
        # Базовые лимиты
        "max_daily_loss_pct": 5.0,
        "max_position_size_pct": 20.0,
        "max_capital_usage_pct": 70.0,
        
        # Стоп-лосс и тейк-профит
        "stop_loss_pct": 3.0,
        "trailing_stop_pct": 2.0,
        "take_profit_pct": 5.0,
        
        # Серии сделок
        "max_consecutive_losses": 3,
        "max_daily_trades": 50,
        "cooldown_after_loss_sec": 300,
        
        # Волатильность
        "volatility_lookback": 50,
        "volatility_threshold_high": 0.05,
        "volatility_threshold_extreme": 0.10,
        
        # Другие параметры
        "min_position_value_usd": 1.0,
        "max_drawdown_pct": 15.0,
        "margin_call_threshold": 0.85,
        
        # DCA параметры
        "dca_enabled": True,
        "dca_levels": 3,
        "dca_step_pct": 0.02,
        "dca_position_size_pct": 0.3,
        
        # Хеджирование
        "hedge_ratio_max": 1.0,
        "hedge_rebalance_threshold_pct": 10.0,
        
        # Мониторинг
        "health_check_interval": 60,
        "risk_check_interval": 10
    },
    
    # ===== DCA СТРАТЕГИЯ =====
    "dca_strategy": {
        "enabled": True,
        "levels": 3,  # Количество уровней DCA
        "step_pct": 0.02,  # Шаг между уровнями (2%)
        "size_multiplier": 1.5  # Множитель размера для каждого уровня
    },
    
    # ===== ЛОГИРОВАНИЕ И МОНИТОРИНГ =====
    "log_to_file": True,
    "log_file_path": str(get_log_dir() / "trading_bot.log"),  # PHASE 2: Относительный путь
    "logging": {
        "level": "INFO",
        "file": "/Users/andriy/Desktop/ASTER0/trading_bot.log",
        "max_file_size_mb": 10,
        "backup_count": 5,
        "cleanup_on_start": True,  # Очистка старых логов при запуске
        "keep_days": 7,  # Хранить логи за последние 7 дней
        "max_log_files": 10  # Максимальное количество файлов логов (включая ротированные)
    },
    
    # ===== ВЕБ-МОНИТОРИНГ =====
    "web_monitor_enabled": True,  # Включить веб-мониторинг
    "web_monitor_port": 5001,  # Порт для веб-монитора (изменено на 5001, т.к. 5000 занят AirPlay на macOS)
    "web_monitor_host": "0.0.0.0",  # Хост для веб-монитора (0.0.0.0 = доступ извне)
    "web_monitor_create_public_url": False,  # Автоматически создавать публичную ссылку (ngrok/localtunnel)
    
    # ===== ЭКСТРЕННАЯ ОСТАНОВКА =====
    "emergency_stop_flag": False,
    
    # ===== КЭШИРОВАНИЕ =====
    "cache_ttl_sec": 1.0,
    
    # ===== ТЕСТИРОВАНИЕ =====
    "test_mode": {
        "simulate_orders": False,
        "simulate_price_movement": False,
        "test_initial_balance": 1000.0
    },
    
    # ===== ANTI-CHURN CANDIDATE SWITCHING =====
    "switch_decision": {
        "switch_cooldown_sec": 12 * 3600,  # 12 часов cooldown после переключения
        "min_relative_improvement": 0.15,  # Минимум 15% относительного улучшения
        "persistence_cycles": 2,  # Кандидат должен быть лучшим N последовательных циклов
        "persistence_hours": 6.0,  # ИЛИ оставаться лучшим T часов
        "safety_multiplier_normal": 1.5,  # Безопасный множитель для нормального режима
        "safety_multiplier_stress": 2.0,  # Безопасный множитель для стрессового режима
        "block_switch_in_stress": True,  # Блокировать переключение в стрессовом режиме
        "migration_stage_scales": [0.25, 0.50, 1.00],  # Этапы миграции: 25%, 50%, 100%
        "migration_stage_hold_sec": 6 * 3600,  # Время удержания на каждом этапе (6 часов)
        "switch_cost_estimator": {
            "lp_exit_gas_cost_usd": 5.0,
            "lp_entry_gas_cost_usd": 5.0,
            "lp_slippage_bps": 20.0,  # 0.2% slippage
            "hedge_close_fee_bps": 3.5,  # 0.035% Hyperliquid fee
            "hedge_open_fee_bps": 3.5,
            "hedge_slippage_bps": 10.0,  # 0.1% slippage
            "latency_penalty_bps": 5.0  # 0.05% latency penalty (опционально)
        }
    },
    
    # ===== RESEARCH DISCOVERY LOGGING =====
    "discovery": {
        "log_path": "research/discovery_log.jsonl",
        "top_n": 20,  # Количество топ-кандидатов для логирования
        "summary_days_default": 7,
        "expansion_lookback_days_default": 30,
        "expansion_min_top1_days_14": 3,
        "expansion_min_top5_runs_30": 10,
        "expansion_min_median_confidence": 0.6,
        "enabled_chains": ["BSC"],  # Список включенных цепей
        "enabled_hedge_venues": ["Hyperliquid"]  # Список включенных hedge venues
    },
    
    # ===== WALK-FORWARD ROBUSTNESS EVALUATION (RESEARCH) =====
    "robustness": {
        "opt_lookback_days": 30,  # Период для оценки робастности
        "wf_train_days": 21,  # Дни для training окна
        "wf_oos_days": 7,  # Дни для out-of-sample окна
        "wf_step_days": 7,  # Шаг для rolling windows
        "wf_min_windows": 3,  # Минимум OOS окон для принятия кандидата
        "wf_max_drawdown_cap": 0.12,  # 12% максимальная просадка
        "wf_min_median_edge": 0.0,  # Минимум медианного edge (должен быть >0)
        "wf_stability_threshold": 0.6,  # Минимум 60% окон с положительным score
        "wf_objective_weights": {
            "pnl": 1.0,
            "drawdown": 0.7,
            "churn": 0.4,
            "costs": 0.6
        }
    },
    
    # ===== BOOTSTRAP MODE (FIRST-RUN SAFETY) =====
    "bootstrap_mode_enabled": True,  # Включить bootstrap режим
    "bootstrap_require_deployed_profile": True,  # Требовать deployed профиль для выхода из bootstrap
    "bootstrap_min_ledger_hours": 0,  # Минимальное количество часов данных в ledger (для будущего расширения)
    "bootstrap_log_interval_sec": 300,  # Интервал логирования статуса bootstrap (5 минут)
    "bootstrap_emit_optimizer_job": True,  # Эмитировать optimizer jobs в bootstrap режиме
    "bootstrap_allow_close_only": True,  # Разрешить закрытие позиций в bootstrap (но не открытие)
    
    # ===== OPTIMIZER JOB QUEUE (SEPARATE PROCESS) =====
    "optimizer": {
        "periodic_interval_sec": 12 * 3600,  # Периодический запуск: 12 часов
        "run_cooldown_sec": 2 * 3600,  # Cooldown между запусками: 2 часа
        "regime_shift_persist_sec": 2 * 3600,  # Режим должен сохраняться >= 2 часа
        "edge_below_exit_persist_sec": 6 * 3600,  # Edge ниже exit >= 6 часов
        "strategy_broke_stability_th": 0.55,  # Порог стабильности для "strategy broke"
        "strategy_broke_safe_mode_count_24h": 3,  # Количество входов в safe_mode за 24ч
        "new_universe_persist_sec": 6 * 3600,  # Новый пул должен сохраняться >= 6 часов
        "max_runtime_sec": 3600,  # Максимальное время выполнения job: 1 час
        "job_poll_sec": 10,  # Интервал опроса pending директории (daemon)
        "log_interval_sec": 3600,  # Интервал логирования observability (1 час)
        "min_liquidity_threshold": 100_000,  # Минимальный TVL для new universe trigger (USD)
        
        # НОВОЕ: Pre-Filters + Coarse Scoring
        "MIN_POOL_TVL_USD": 500_000,  # Минимальный TVL пула
        "MIN_POOL_VOL24_USD": 200_000,  # Минимальный объем пула за 24ч
        "MIN_HEDGE_VOL24_USD": 1_000_000,  # Минимальный объем hedge инструмента за 24ч
        "MAX_BASIS_BPS": 100,  # Максимальный basis в basis points
        "COARSE_LOOKBACK_HOURS": 72,  # Lookback для coarse scoring (часы)
        "COARSE_TOP_N": 20,  # Количество топ кандидатов для WF stage
        "COARSE_MIN_SCORE": None,  # Минимальный coarse score (опционально)
        "COARSE_WEIGHTS": {
            "W_FEE_APR": 0.3,
            "W_TURNOVER": 0.2,
            "W_LIQUIDITY": 0.2,
            "W_HEDGE": 0.2,
            "W_BASIS": 0.05,
            "W_SPREAD": 0.05
        },
        "PROGRESS_PRINT_EVERY_N": 50,  # Печатать прогресс каждые N элементов
        "PROGRESS_PRINT_EVERY_SEC": 2.0,  # Печатать прогресс каждые N секунд
        "trading_enabled_chains": ["BSC"],  # Цепи, разрешенные для торговли
        "blacklist": []  # Черный список pool_address или token символов
    },
    
    # ===== METRICS LEDGER =====
    "ledger": {
        "write_interval_sec": 300  # 5 минут default
    },
    
    # ===== UNIVERSE DISCOVERY =====
    "universe": {
        "enable_discovery": True,  # Включить discovery пулов
        "discovery_sources": ["pancakeswap_v3"],  # Источники discovery
        "max_pools_per_chain": 200,  # Максимальное количество пулов на цепь
        "min_pool_tvl_usd": 100_000,  # Минимальный TVL для discovery-level фильтрации
        "min_pool_volume_24h_usd": 50_000,  # Минимальный объем за 24ч
        "require_24h_metrics": False,
        
        # Subgraph (The Graph Network Gateway)
        "pancakeswap_v3_bsc": {
            "enabled": True,
            "subgraph_ids": ["QmXoypizjW3WknFiJnKLwHCnL72vedxjQkDDP1mXWo6uco"],  # PancakeSwap V3 BSC subgraph ID (пример, нужно обновить)
            "graph_gateway_base": "https://gateway.thegraph.com/api",
            "graph_api_key_env": "GRAPH_API_KEY",
            "subgraph_timeout_sec": 15,
            "subgraph_retry": 2,
            "subgraph_backoff_sec": [0.5, 1.0, 2.0]
        },
        
        # Cache
        "cache_enabled": True,
        "cache_ttl_sec": 21600,  # 6h: fresh
        "cache_max_stale_sec": 172800,  # 48h: usable if endpoint down
        
        # RPC Fallback
        "rpc_fallback_enabled": True,
        "bsc_rpc_urls": [
            "https://bsc-rpc.publicnode.com",
            "https://rpc.ankr.com/bsc",
            "https://bsc-dataseed.binance.org/"
        ],
        "pancakeswap_v3_factory_address": "0x0BFbCF9fa4f9C56B0F40a671Ad40E0805A091865",  # PancakeSwap V3 Factory BSC
        "rpc_timeout_sec": 15,
        "rpc_event_lookback_blocks": 2000,  # ~8 часов
        "rpc_initial_block_chunk": 500,
        "rpc_min_block_chunk": 50,
        "rpc_request_delay_sec": 0.25,
        "rpc_rate_limit_backoff_sec": [0.5, 1.0, 2.0, 4.0],
        "rpc_max_consecutive_rate_limits": 6,
        "rpc_max_total_ranges": 250,
        "rpc_max_retries_per_range": 2,
        
        # Seed fallback
        "seed_enabled": True,
        "seed_paths": [
            "research/seed_pools.json"  # Путь к seed файлу
        ]
    }
}

def load_metrics_from_pool_config():
    """Загрузить метрики из pool_metrics_config и интегрировать в CONFIG"""
    try:
        metrics_config = get_pool_metrics_config()
        
        # Валидация критических полей
        if not metrics_config.pool.token0.address or not metrics_config.pool.token1.address:
            raise ValueError("Адреса токенов не могут быть пустыми в pool_metrics_config")
        if not metrics_config.pool.dex.pool_address:
            raise ValueError("Адрес пула не может быть пустым в pool_metrics_config")
        if not metrics_config.hyperliquid_coin:
            raise ValueError("Символ монеты Hyperliquid не может быть пустым")
        
        # Обновляем конфигурацию пула
        CONFIG["aster_token"] = {
            "address": metrics_config.pool.token0.address,
            "symbol": metrics_config.pool.token0.symbol,
            "decimals": metrics_config.pool.token0.decimals
        }
        CONFIG["usdt_token"] = {
            "address": metrics_config.pool.token1.address,
            "symbol": metrics_config.pool.token1.symbol,
            "decimals": metrics_config.pool.token1.decimals
        }
        
        # Обновляем DEX конфигурацию
        dex_name = metrics_config.pool.dex.name.lower()
        if dex_name == "pancakeswap":
            CONFIG["pancakeswap_v3"] = {
                "pool_address": metrics_config.pool.dex.pool_address,
                "factory_address": metrics_config.pool.dex.factory_address,
                "router_address": metrics_config.pool.dex.router_address,
                "position_manager": metrics_config.pool.dex.position_manager,
                "fee_tier": metrics_config.pool.dex.fee_tier
            }
        
        CONFIG["pool_address"] = metrics_config.pool.dex.pool_address
        CONFIG["token0_decimals"] = metrics_config.pool.token0.decimals
        CONFIG["token1_decimals"] = metrics_config.pool.token1.decimals
        CONFIG["aster_is_token0"] = metrics_config.pool.token0_is_base
        
        # Обновляем Hyperliquid конфигурацию
        CONFIG["hyperliquid"]["perp_coin"] = metrics_config.hyperliquid_coin
        CONFIG["hyperliquid"]["leverage"] = metrics_config.hyperliquid_leverage
        CONFIG["hyperliquid_leverage"] = metrics_config.hyperliquid_leverage
        CONFIG["hyper_coin"] = metrics_config.hyperliquid_coin
        
        # Обновляем метрики IL
        CONFIG["il_budget_usd"] = metrics_config.il.il_budget_usd
        CONFIG["il_history_window_hours"] = metrics_config.il.il_history_window_hours
        CONFIG["il_soft_threshold_pct"] = metrics_config.il.il_soft_threshold_pct
        CONFIG["il_hard_threshold_pct"] = metrics_config.il.il_hard_threshold_pct
        CONFIG["il_slope_threshold"] = metrics_config.il.il_slope_threshold
        CONFIG["il_budget_max_pct"] = metrics_config.il.il_budget_max_pct
        
        # Обновляем метрики Gamma
        CONFIG["gamma_price_history_window"] = metrics_config.gamma.gamma_price_history_window
        CONFIG["gamma_velocity_period_hours"] = metrics_config.gamma.gamma_velocity_period_hours
        CONFIG["gamma_pressure_threshold"] = metrics_config.gamma.gamma_pressure_threshold
        CONFIG["gamma_target_min"] = metrics_config.gamma.gamma_target_min
        CONFIG["gamma_target_max"] = metrics_config.gamma.gamma_target_max
        CONFIG["gamma_freeze_threshold"] = metrics_config.gamma.gamma_freeze_threshold
        
        # Обновляем метрики Delta
        CONFIG["delta_drift_threshold_usd"] = metrics_config.delta.delta_drift_threshold_usd
        CONFIG["delta_rebalance_threshold"] = metrics_config.delta.delta_rebalance_threshold
        CONFIG["critical_delta_pct"] = metrics_config.delta.critical_delta_pct
        CONFIG["medium_delta_pct"] = metrics_config.delta.medium_delta_pct
        CONFIG["safe_delta_pct"] = metrics_config.delta.safe_delta_pct
        CONFIG["critical_delta_usd"] = metrics_config.delta.critical_delta_usd
        CONFIG["medium_delta_usd"] = metrics_config.delta.medium_delta_usd
        CONFIG["safe_delta_usd"] = metrics_config.delta.safe_delta_usd
        
        # Обновляем метрики ребалансировки
        CONFIG["max_rebalance_per_hour"] = metrics_config.rebalance.max_rebalance_per_hour
        CONFIG["max_actions_per_hour"] = metrics_config.rebalance.max_actions_per_hour
        CONFIG["min_decision_interval_sec"] = metrics_config.rebalance.min_decision_interval_sec
        CONFIG["min_rebalance_cooldown_sec"] = metrics_config.rebalance.min_rebalance_cooldown_sec
        CONFIG["critical_rebalance_interval_sec"] = metrics_config.rebalance.critical_rebalance_interval_sec
        CONFIG["medium_rebalance_interval_sec"] = metrics_config.rebalance.medium_rebalance_interval_sec
        CONFIG["safe_rebalance_interval_sec"] = metrics_config.rebalance.safe_rebalance_interval_sec
        CONFIG["max_rebalance_interval_sec"] = metrics_config.rebalance.max_rebalance_interval_sec
        CONFIG["partial_rebalance_ratio"] = metrics_config.rebalance.partial_rebalance_ratio
        CONFIG["soft_rebalance_max_chunks"] = metrics_config.rebalance.soft_rebalance_max_chunks
        CONFIG["soft_rebalance_min_chunk_size"] = metrics_config.rebalance.soft_rebalance_min_chunk_size
        CONFIG["soft_rebalance_twap_interval_sec"] = metrics_config.rebalance.soft_rebalance_twap_interval_sec
        CONFIG["twap_always_reduce_only"] = metrics_config.rebalance.twap_always_reduce_only
        CONFIG["twap_cancel_on_vol_expansion"] = metrics_config.rebalance.twap_cancel_on_vol_expansion
        
        # Обновляем метрики LP
        CONFIG["min_lp_range_pct"] = metrics_config.lp.min_lp_range_pct
        CONFIG["max_lp_range_pct"] = metrics_config.lp.max_lp_range_pct
        CONFIG["lp_tick_range"] = metrics_config.lp.lp_tick_range
        CONFIG["lp_range_percent"] = metrics_config.lp.lp_range_percent
        CONFIG["auto_lp_rebalance"] = metrics_config.lp.auto_lp_rebalance
        CONFIG["lp_rebalance_check_interval_sec"] = metrics_config.lp.lp_rebalance_check_interval_sec
        CONFIG["lp_rebalance_min_distance_pct"] = metrics_config.lp.lp_rebalance_min_distance_pct
        CONFIG["lp_min_value_usd"] = metrics_config.lp.lp_min_value_usd
        CONFIG["min_lp_position_usd"] = metrics_config.lp.min_lp_position_usd
        CONFIG["min_free_balance_to_add_usd"] = metrics_config.lp.min_free_balance_to_add_usd
        CONFIG["min_fees_to_collect_usd"] = metrics_config.lp.min_fees_to_collect_usd
        CONFIG["min_fees_on_rebalance_usd"] = metrics_config.lp.min_fees_on_rebalance_usd
        CONFIG["fee_collection_interval_sec"] = metrics_config.lp.fee_collection_interval_sec
        CONFIG["force_collect_after_hours"] = metrics_config.lp.force_collect_after_hours
        CONFIG["lp_use_balance_percent"] = metrics_config.lp.lp_use_balance_percent
        CONFIG["lp_allocation"] = metrics_config.lp.lp_allocation
        CONFIG["min_value_to_add_usd"] = metrics_config.lp.min_value_to_add_usd
        
        # Обновляем метрики риска
        CONFIG["max_daily_loss_pct"] = metrics_config.risk.max_daily_loss_pct
        CONFIG["max_position_size_pct"] = metrics_config.risk.max_position_size_pct
        CONFIG["max_capital_usage"] = metrics_config.risk.max_capital_usage_pct / 100.0
        
        # Обновляем метрики адаптивного диапазона
        CONFIG["use_adaptive_lp_range"] = metrics_config.adaptive_range.use_adaptive_lp_range
        CONFIG["vol_multiplier"] = metrics_config.adaptive_range.vol_multiplier
        CONFIG["range_update_cooldown_minutes"] = metrics_config.adaptive_range.range_update_cooldown_minutes
        
        # Обновляем метрики funding
        CONFIG["use_funding_adaptive_hedging"] = metrics_config.funding.use_funding_adaptive_hedging
        CONFIG["funding_neutral_threshold"] = metrics_config.funding.funding_neutral_threshold
        CONFIG["funding_favorable_threshold"] = metrics_config.funding.funding_favorable_threshold
        CONFIG["funding_unfavorable_threshold"] = metrics_config.funding.funding_unfavorable_threshold
        
        # Обновляем метрики Risk Cost
        CONFIG["il_cost_multiplier"] = metrics_config.risk_cost.il_cost_multiplier
        CONFIG["gamma_cost_multiplier"] = metrics_config.risk_cost.gamma_cost_multiplier
        CONFIG["delta_cost_multiplier"] = metrics_config.risk_cost.delta_cost_multiplier
        CONFIG["risk_cost_weights"] = metrics_config.risk_cost.risk_cost_weights
        
        # Обновляем метрики торговли
        CONFIG["min_trade_size_usd"] = metrics_config.trading.min_trade_size_usd
        CONFIG["max_trade_size_usd"] = metrics_config.trading.max_trade_size_usd
        CONFIG["min_trade_qty"] = metrics_config.trading.min_trade_qty
        CONFIG["optimal_delta_usd"] = metrics_config.trading.optimal_delta_usd
        CONFIG["order_slippage"] = metrics_config.trading.order_slippage
        CONFIG["swap_slippage_tolerance"] = metrics_config.trading.swap_slippage_tolerance
        CONFIG["mint_slippage_tolerance"] = metrics_config.trading.mint_slippage_tolerance
        CONFIG["max_swap_slippage_pct"] = metrics_config.trading.max_swap_slippage_pct
        CONFIG["maker_price_offset_pct"] = metrics_config.trading.maker_price_offset_pct
        CONFIG["maker_wait_time_sec"] = metrics_config.trading.maker_wait_time_sec
        CONFIG["maker_price_steps"] = metrics_config.trading.maker_price_steps
        CONFIG["maker_max_attempts"] = metrics_config.trading.maker_max_attempts
        CONFIG["order_timeout"] = metrics_config.trading.order_timeout
        CONFIG["max_order_retries"] = metrics_config.trading.max_order_retries
        CONFIG["order_retry_price_steps"] = metrics_config.trading.order_retry_price_steps
        
        # Обновляем hedge настройки
        CONFIG["hedge_only_on_price_deviation"] = metrics_config.hedge_only_on_price_deviation
        CONFIG["hedge_price_deviation_pct"] = metrics_config.hedge_price_deviation_pct
        CONFIG["hedge_check_interval_sec"] = metrics_config.hedge_check_interval_sec
        
        # Обновляем chain_id и network
        CONFIG["bsc_chain_id"] = metrics_config.pool.chain_id
        CONFIG["bsc_network"] = metrics_config.pool.network
        
        logger.info(f"[Config] Метрики загружены из pool_metrics_config для пула {metrics_config.pool.token0.symbol}/{metrics_config.pool.token1.symbol} на {metrics_config.pool.dex.name}")
        
    except Exception as e:
        logger.error(f"[Config] Ошибка загрузки метрик из pool_metrics_config: {e}")
        logger.warning("[Config] Используются значения по умолчанию из CONFIG")


# PHASE 2: Валидация структуры конфигурации
def is_bootstrap_mode(state: Any, profile_manager: Any, config: Dict[str, Any]) -> bool:
    """
    Проверяет, активен ли bootstrap режим
    
    Args:
        state: TradingState объект
        profile_manager: ProfileManager объект (может быть None)
        config: CONFIG словарь
    
    Returns:
        True если bootstrap режим активен, False иначе
    """
    # Проверяем, включен ли bootstrap режим
    if not config.get("bootstrap_mode_enabled", True):
        return False
    
    # Проверяем, требуется ли deployed профиль
    if not config.get("bootstrap_require_deployed_profile", True):
        return False
    
    # Если profile_manager не доступен, считаем что bootstrap активен (безопасно)
    if profile_manager is None:
        return True
    
    # Проверяем наличие deployed профиля
    try:
        active_profile = profile_manager.get_active_profile()
        if active_profile is None:
            return True  # Нет активного профиля -> bootstrap
        
        # Проверяем статус профиля
        from profile_manager import ProfileStatus
        if active_profile.status != ProfileStatus.DEPLOYED:
            return True  # Профиль не deployed -> bootstrap
        
        # Проверяем базовую валидацию (наличие обязательных ключей)
        # Простая проверка: профиль должен иметь profile_id и version
        if not hasattr(active_profile, 'profile_id') or not active_profile.profile_id:
            return True
        
        if not hasattr(active_profile, 'version') or not active_profile.version:
            return True
        
        # Профиль deployed и валиден -> не bootstrap
        return False
        
    except Exception as e:
        # При ошибке считаем что bootstrap активен (безопасно)
        import logging
        logger = logging.getLogger("config")
        logger.warning(f"[Bootstrap] Ошибка проверки профиля: {e}. Считаем bootstrap активным.")
        return True


def validate_config_structure(config: Dict[str, Any]) -> List[str]:
    """
    Валидирует структуру конфигурации и возвращает список ошибок.
    
    Returns:
        Список строк с ошибками валидации (пустой если все ок)
    """
    errors = []
    
    # Проверка обязательных полей
    required_fields = {
        "bsc_private_key": str,
        "hyperliquid_api_key": str,
        "hyperliquid_secret": str,
    }
    
    for field, expected_type in required_fields.items():
        if field not in config:
            errors.append(f"Отсутствует обязательное поле: {field}")
        elif not isinstance(config[field], expected_type):
            errors.append(f"Поле {field} должно быть типа {expected_type.__name__}, получено {type(config[field]).__name__}")
    
    # Проверка числовых полей (должны быть >= 0)
    non_negative_fields = [
        "initial_capital_usd", "max_capital_usage", "max_daily_loss_pct",
        "poll_interval_sec", "min_trade_size_usd", "max_trade_size_usd"
    ]
    
    for field in non_negative_fields:
        if field in config:
            value = config[field]
            if isinstance(value, (int, float)) and value < 0:
                errors.append(f"Поле {field} должно быть >= 0, получено {value}")
    
    # Проверка дробных значений (должны быть 0..1)
    fraction_fields = ["max_capital_usage", "order_slippage"]
    
    for field in fraction_fields:
        if field in config:
            value = config[field]
            if isinstance(value, (int, float)) and (value < 0 or value > 1):
                errors.append(f"Поле {field} должно быть в диапазоне [0, 1], получено {value}")
    
    # Проверка путей (должны быть строками или Path)
    path_fields = ["log_file_path"]
    
    for field in path_fields:
        if field in config:
            value = config[field]
            if not isinstance(value, (str, Path)):
                errors.append(f"Поле {field} должно быть str или Path, получено {type(value).__name__}")
    
    # Проверка robustness настроек (если есть)
    if "robustness" in config:
        robustness = config["robustness"]
        required_wf_fields = ["opt_lookback_days", "wf_train_days", "wf_oos_days", "wf_step_days"]
        for field in required_wf_fields:
            if field not in robustness:
                errors.append(f"Отсутствует поле robustness.{field}")
            elif not isinstance(robustness[field], int) or robustness[field] <= 0:
                errors.append(f"robustness.{field} должно быть положительным int")
    
    return errors


def validate_config() -> bool:
    """Валидация конфигурации - вызывается явно после настройки логгера"""
    try:
        # Загружаем метрики из pool_metrics_config
        load_metrics_from_pool_config()
        
        # PHASE 2: Валидируем структуру конфигурации
        validation_errors = validate_config_structure(CONFIG)
        if validation_errors:
            logger.error(f"[Config] Ошибки валидации конфигурации ({len(validation_errors)}):")
            for error in validation_errors:
                logger.error(f"  - {error}")
            logger.error("[Config] Исправьте ошибки в конфигурации перед запуском")
            return False
        
        # Проверка обязательных ключей
        required_keys = [
            "bsc_private_key",
            "hyperliquid_api_key", 
            "hyperliquid_secret"
        ]
        
        for key in required_keys:
            if not CONFIG[key]:
                raise ValueError(f"Отсутствует обязательный параметр: {key}")
        
        # Проверка адресов (теперь используем универсальные имена)
        address_fields = [
            ("aster_token", "address"),
            ("usdt_token", "address"),
            ("pancakeswap_v3", "pool_address"),
            ("pancakeswap_v3", "position_manager")
        ]
        
        for obj_key, field in address_fields:
            if obj_key in CONFIG and field in CONFIG[obj_key]:
                address = CONFIG[obj_key][field]
                if not address.startswith("0x") or len(address) != 42:
                    raise ValueError(f"Неверный адрес для {obj_key}.{field}: {address}")
        
        # Проверка числовых значений
        if CONFIG["initial_capital_usd"] <= 0:
            raise ValueError("Начальный капитал должен быть больше 0")
        
        if not 0 < CONFIG["max_capital_usage"] <= 1:
            raise ValueError("max_capital_usage должен быть между 0 и 1")
        
        logger.info("[Config] Конфигурация успешно валидирована")
        return True
        
    except Exception as e:
        logger.error(f"[Config] Ошибка валидации: {e}")
        return False
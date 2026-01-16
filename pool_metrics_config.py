"""
Модуль управления метриками и конфигурацией пула
Централизованное место для всех метрик проекта и настроек пула
Позволяет легко переключаться между разными пулами и DEX
"""
import os
import logging
from typing import Dict, Any, Optional
from dataclasses import dataclass, asdict
from dotenv import load_dotenv

logger = logging.getLogger("pool_metrics_config")

# Загружаем переменные окружения
my_env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "my.env")
env_loaded = load_dotenv(dotenv_path=my_env_path)
if not env_loaded:
    env_file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    load_dotenv(dotenv_path=env_file_path)


def get_env(name: str, default=None, required: bool = False) -> Any:
    """Безопасное получение переменной окружения"""
    value = os.environ.get(name, default)
    if required and value is None:
        raise ValueError(f"Требуется переменная окружения: {name}")
    return value


@dataclass
class TokenConfig:
    """Конфигурация токена"""
    address: str
    symbol: str
    decimals: int


@dataclass
class DEXConfig:
    """Конфигурация DEX (Pancakeswap, Uniswap и т.д.)"""
    name: str  # "pancakeswap", "uniswap", и т.д.
    pool_address: str
    factory_address: str
    position_manager: str
    router_address: str
    fee_tier: int  # 500 = 0.05%, 3000 = 0.3%, 10000 = 1%


@dataclass
class PoolConfig:
    """Конфигурация пула"""
    token0: TokenConfig
    token1: TokenConfig
    dex: DEXConfig
    token0_is_base: bool  # True если token0 - базовый токен (например, ASTER)
    chain_id: int  # 56 для BSC, 1 для Ethereum, и т.д.
    network: str  # "mainnet", "testnet"


@dataclass
class TradingMetrics:
    """Метрики торговли"""
    # Минимальные/максимальные размеры
    min_trade_size_usd: float = 1.0
    max_trade_size_usd: float = 50.0
    min_trade_qty: float = 0.01
    optimal_delta_usd: float = 100.0
    
    # Slippage
    order_slippage: float = 0.002  # 0.2%
    swap_slippage_tolerance: float = 0.002  # 0.2%
    mint_slippage_tolerance: float = 0.998
    max_swap_slippage_pct: float = 0.2
    
    # Maker ордера
    maker_price_offset_pct: float = 0.001  # 0.1%
    maker_wait_time_sec: float = 60.0
    maker_price_steps: list = None  # [0.0005, 0.001, 0.002]
    maker_max_attempts: int = 3
    
    # Order management
    order_timeout: int = 30
    max_order_retries: int = 3
    order_retry_price_steps: list = None  # [0.002, 0.003, 0.005, 0.01]
    
    def __post_init__(self):
        if self.maker_price_steps is None:
            self.maker_price_steps = [0.0005, 0.001, 0.002]
        if self.order_retry_price_steps is None:
            self.order_retry_price_steps = [0.002, 0.003, 0.005, 0.01]


@dataclass
class ILMetrics:
    """Метрики Impermanent Loss"""
    il_budget_usd: float = 10.0
    il_history_window_hours: float = 24.0
    il_soft_threshold_pct: float = 0.5
    il_hard_threshold_pct: float = 2.0
    il_slope_threshold: float = 0.01  # USD/час
    il_budget_max_pct: float = 2.0


@dataclass
class GammaMetrics:
    """Метрики Gamma Exposure"""
    gamma_price_history_window: int = 100
    gamma_velocity_period_hours: float = 1.0
    gamma_pressure_threshold: float = 0.5
    gamma_target_min: float = 0.1
    gamma_target_max: float = 0.5
    gamma_freeze_threshold: float = 0.8
    max_gamma_exposure: float = 0.15


@dataclass
class DeltaMetrics:
    """Метрики Delta Exposure"""
    delta_drift_threshold_usd: float = 140.0
    delta_rebalance_threshold: float = 0.025  # 2.5%
    critical_delta_pct: float = 5.0
    medium_delta_pct: float = 2.5
    safe_delta_pct: float = 2.0
    critical_delta_usd: float = 0.0
    medium_delta_usd: float = 10.0
    safe_delta_usd: float = 10.0
    
    # Hysteresis для DELTA_CONTROL
    delta_trigger_usd: float = 140.0
    delta_reset_usd: float = 100.0
    
    # Critical threshold (Priority 1)
    critical_absolute_delta_multiplier: float = 2.5  # 2.5 × threshold


@dataclass
class RebalanceMetrics:
    """Метрики ребалансировки"""
    # Частота и лимиты
    max_rebalance_per_hour: int = 3
    max_actions_per_hour: int = 3
    min_decision_interval_sec: int = 600  # 10 минут
    min_rebalance_cooldown_sec: int = 300  # 5 минут
    
    # Интервалы по зонам
    critical_rebalance_interval_sec: int = 0
    medium_rebalance_interval_sec: int = 300  # 5 минут
    safe_rebalance_interval_sec: int = 900  # 15 минут
    max_rebalance_interval_sec: int = 3600  # 1 час
    
    # Partial rebalance fractions
    partial_rebalance_high_vol: float = 0.35  # 35% для высокой волатильности
    partial_rebalance_normal_vol: float = 0.50  # 50% для нормальной волатильности
    partial_rebalance_ratio: float = 0.7  # 70% для STRATEGIC
    
    # Soft rebalancer
    soft_rebalance_max_chunks: int = 5
    soft_rebalance_min_chunk_size: float = 10.0
    soft_rebalance_twap_interval_sec: float = 30.0
    twap_always_reduce_only: bool = True
    twap_cancel_on_vol_expansion: bool = True


@dataclass
class LPMetrics:
    """Метрики LP позиции"""
    # Диапазоны
    min_lp_range_pct: float = 0.06
    max_lp_range_pct: float = 0.20
    lp_tick_range: float = 0.02  # 2%
    lp_range_percent: float = 0.01  # 1%
    
    # Ребалансировка LP
    auto_lp_rebalance: bool = True
    lp_rebalance_check_interval_sec: int = 60
    lp_rebalance_min_distance_pct: float = 25.0
    min_distance_to_edge: float = 0.05
    
    # Минимальные значения
    lp_min_value_usd: float = 10.0
    min_lp_position_usd: float = 10.0
    min_free_balance_to_add_usd: float = 1.0
    min_value_to_add_usd: float = 1.0
    
    # Сбор комиссий
    min_fees_to_collect_usd: float = 5.0
    min_fees_on_rebalance_usd: float = 3.0
    fee_collection_interval_sec: int = 14400  # 4 часа
    force_collect_after_hours: int = 24
    
    # Использование баланса
    lp_use_balance_percent: float = 0.95  # 95%
    lp_allocation: float = 0.5  # 50% капитала
    
    # Автоматическое добавление
    lp_auto_add_enabled: bool = True
    lp_auto_add_min_amount_usd: float = 10.0
    lp_auto_add_check_interval_cycles: int = 12
    lp_free_balance_check_interval_cycles: int = 3
    max_lp_add_iterations: int = 5


@dataclass
class RiskMetrics:
    """Метрики управления рисками"""
    # IL и Gamma лимиты
    max_il_per_position_pct: float = 0.08
    max_daily_rebalance_cost_usd: float = 20.0
    
    # LP range ограничения
    min_lp_range_width_pct: float = 0.07
    max_lp_range_width_pct: float = 0.20
    max_out_of_range_time_pct: float = 0.30
    rebalance_range_threshold_pct: float = 0.03
    
    # Базовые лимиты
    max_daily_loss_pct: float = 5.0
    max_position_size_pct: float = 20.0
    max_capital_usage_pct: float = 70.0
    
    # Стоп-лосс и тейк-профит
    stop_loss_pct: float = 3.0
    trailing_stop_pct: float = 2.0
    take_profit_pct: float = 5.0
    
    # Серии сделок
    max_consecutive_losses: int = 3
    max_daily_trades: int = 50
    cooldown_after_loss_sec: int = 300
    
    # Волатильность
    volatility_lookback: int = 50
    volatility_threshold_high: float = 0.05
    volatility_threshold_extreme: float = 0.10
    
    # Другие параметры
    min_position_value_usd: float = 1.0
    max_drawdown_pct: float = 15.0
    margin_call_threshold: float = 0.85


@dataclass
class AdaptiveRangeMetrics:
    """Метрики адаптивного диапазона"""
    use_adaptive_lp_range: bool = True
    vol_multiplier: float = 1.9
    range_update_cooldown_minutes: int = 60


@dataclass
class FundingMetrics:
    """Метрики funding rate"""
    use_funding_adaptive_hedging: bool = True
    funding_neutral_threshold: float = 0.001  # 0.1%
    funding_favorable_threshold: float = 0.001  # 0.1%
    funding_unfavorable_threshold: float = -0.001  # -0.1%


@dataclass
class RiskCostMetrics:
    """Метрики Risk Cost Engine"""
    il_cost_multiplier: float = 1.0
    gamma_cost_multiplier: float = 0.5
    delta_cost_multiplier: float = 0.1
    risk_cost_weights: dict = None  # {"il": 0.4, "gamma": 0.35, "delta": 0.25}
    
    def __post_init__(self):
        if self.risk_cost_weights is None:
            self.risk_cost_weights = {"il": 0.4, "gamma": 0.35, "delta": 0.25}


@dataclass
class PoolMetricsConfig:
    """Главный класс конфигурации метрик и пула"""
    pool: PoolConfig
    trading: TradingMetrics
    il: ILMetrics
    gamma: GammaMetrics
    delta: DeltaMetrics
    rebalance: RebalanceMetrics
    lp: LPMetrics
    risk: RiskMetrics
    adaptive_range: AdaptiveRangeMetrics
    funding: FundingMetrics
    risk_cost: RiskCostMetrics
    
    # Дополнительные настройки
    hedge_only_on_price_deviation: bool = True
    hedge_price_deviation_pct: float = 1.0
    hedge_check_interval_sec: int = 10
    
    # Hyperliquid настройки
    hyperliquid_coin: str = "ASTER"  # Символ монеты на Hyperliquid
    hyperliquid_leverage: float = 5.0
    
    @classmethod
    def from_dict(cls, config_dict: Dict[str, Any]) -> 'PoolMetricsConfig':
        """Создать конфигурацию из словаря"""
        # Извлекаем конфигурацию пула
        pool_config = PoolConfig(
            token0=TokenConfig(**config_dict["pool"]["token0"]),
            token1=TokenConfig(**config_dict["pool"]["token1"]),
            dex=DEXConfig(**config_dict["pool"]["dex"]),
            token0_is_base=config_dict["pool"]["token0_is_base"],
            chain_id=config_dict["pool"]["chain_id"],
            network=config_dict["pool"]["network"]
        )
        
        return cls(
            pool=pool_config,
            trading=TradingMetrics(**config_dict.get("trading", {})),
            il=ILMetrics(**config_dict.get("il", {})),
            gamma=GammaMetrics(**config_dict.get("gamma", {})),
            delta=DeltaMetrics(**config_dict.get("delta", {})),
            rebalance=RebalanceMetrics(**config_dict.get("rebalance", {})),
            lp=LPMetrics(**config_dict.get("lp", {})),
            risk=RiskMetrics(**config_dict.get("risk", {})),
            adaptive_range=AdaptiveRangeMetrics(**config_dict.get("adaptive_range", {})),
            funding=FundingMetrics(**config_dict.get("funding", {})),
            risk_cost=RiskCostMetrics(**config_dict.get("risk_cost", {})),
            hedge_only_on_price_deviation=config_dict.get("hedge_only_on_price_deviation", True),
            hedge_price_deviation_pct=config_dict.get("hedge_price_deviation_pct", 1.0),
            hedge_check_interval_sec=config_dict.get("hedge_check_interval_sec", 10),
            hyperliquid_coin=config_dict.get("hyperliquid_coin", "ASTER"),
            hyperliquid_leverage=config_dict.get("hyperliquid_leverage", 5.0)
        )
    
    def to_dict(self) -> Dict[str, Any]:
        """Преобразовать конфигурацию в словарь"""
        return {
            "pool": {
                "token0": asdict(self.pool.token0),
                "token1": asdict(self.pool.token1),
                "dex": asdict(self.pool.dex),
                "token0_is_base": self.pool.token0_is_base,
                "chain_id": self.pool.chain_id,
                "network": self.pool.network
            },
            "trading": asdict(self.trading),
            "il": asdict(self.il),
            "gamma": asdict(self.gamma),
            "delta": asdict(self.delta),
            "rebalance": asdict(self.rebalance),
            "lp": asdict(self.lp),
            "risk": asdict(self.risk),
            "adaptive_range": asdict(self.adaptive_range),
            "funding": asdict(self.funding),
            "risk_cost": asdict(self.risk_cost),
            "hedge_only_on_price_deviation": self.hedge_only_on_price_deviation,
            "hedge_price_deviation_pct": self.hedge_price_deviation_pct,
            "hedge_check_interval_sec": self.hedge_check_interval_sec,
            "hyperliquid_coin": self.hyperliquid_coin,
            "hyperliquid_leverage": self.hyperliquid_leverage
        }


# ===== ПРЕДУСТАНОВЛЕННЫЕ КОНФИГУРАЦИИ =====

def get_default_aster_usdt_pancakeswap_config() -> PoolMetricsConfig:
    """Конфигурация по умолчанию для ASTER/USDT на Pancakeswap"""
    return PoolMetricsConfig(
        pool=PoolConfig(
            token0=TokenConfig(
                address="0x000ae314e2a2172a039b26378814c252734f556a",
                symbol="ASTER",
                decimals=18
            ),
            token1=TokenConfig(
                address="0x55d398326f99059fF775485246999027B3197955",
                symbol="USDT",
                decimals=18
            ),
            dex=DEXConfig(
                name="pancakeswap",
                pool_address="0x7E58f160B5B77b8B24Cd9900C09A3E730215aC47",
                factory_address="0x0BFbCF9fa4f9C56B0F40a671Ad40E0805A091865",
                position_manager="0x46A15B0b27311cedF172AB29E4f4766fbE7F4364",
                router_address="0x1b81D678ffb9C0263b24A97847620C99d213eB14",
                fee_tier=500  # 0.05%
            ),
            token0_is_base=True,  # ASTER - базовый токен
            chain_id=56,  # BSC
            network="mainnet"
        ),
        trading=TradingMetrics(),
        il=ILMetrics(),
        gamma=GammaMetrics(),
        delta=DeltaMetrics(),
        rebalance=RebalanceMetrics(),
        lp=LPMetrics(),
        risk=RiskMetrics(),
        adaptive_range=AdaptiveRangeMetrics(),
        funding=FundingMetrics(),
        risk_cost=RiskCostMetrics(),
        hyperliquid_coin="ASTER",
        hyperliquid_leverage=5.0
    )


def load_config_from_env() -> PoolMetricsConfig:
    """Загрузить конфигурацию из переменных окружения"""
    # Пока используем конфигурацию по умолчанию
    # В будущем можно добавить загрузку из .env файла
    config = get_default_aster_usdt_pancakeswap_config()
    
    # Переопределяем из env если задано
    if get_env("POOL_TOKEN0_ADDRESS"):
        config.pool.token0.address = get_env("POOL_TOKEN0_ADDRESS")
    if get_env("POOL_TOKEN0_SYMBOL"):
        config.pool.token0.symbol = get_env("POOL_TOKEN0_SYMBOL")
    if get_env("POOL_TOKEN0_DECIMALS"):
        config.pool.token0.decimals = int(get_env("POOL_TOKEN0_DECIMALS"))
    
    if get_env("POOL_TOKEN1_ADDRESS"):
        config.pool.token1.address = get_env("POOL_TOKEN1_ADDRESS")
    if get_env("POOL_TOKEN1_SYMBOL"):
        config.pool.token1.symbol = get_env("POOL_TOKEN1_SYMBOL")
    if get_env("POOL_TOKEN1_DECIMALS"):
        config.pool.token1.decimals = int(get_env("POOL_TOKEN1_DECIMALS"))
    
    if get_env("DEX_NAME"):
        config.pool.dex.name = get_env("DEX_NAME")
    if get_env("POOL_ADDRESS"):
        config.pool.dex.pool_address = get_env("POOL_ADDRESS")
    if get_env("HYPERLIQUID_COIN"):
        config.hyperliquid_coin = get_env("HYPERLIQUID_COIN")
    
    return config


# Глобальный экземпляр конфигурации (загружается при импорте)
POOL_METRICS_CONFIG: Optional[PoolMetricsConfig] = None


def get_pool_metrics_config() -> PoolMetricsConfig:
    """Получить глобальную конфигурацию метрик"""
    global POOL_METRICS_CONFIG
    if POOL_METRICS_CONFIG is None:
        POOL_METRICS_CONFIG = load_config_from_env()
        logger.info(f"[PoolMetricsConfig] Загружена конфигурация для пула {POOL_METRICS_CONFIG.pool.token0.symbol}/{POOL_METRICS_CONFIG.pool.token1.symbol} на {POOL_METRICS_CONFIG.pool.dex.name}")
    return POOL_METRICS_CONFIG


def set_pool_metrics_config(config: PoolMetricsConfig):
    """Установить глобальную конфигурацию метрик"""
    global POOL_METRICS_CONFIG
    POOL_METRICS_CONFIG = config
    logger.info(f"[PoolMetricsConfig] Установлена новая конфигурация для пула {config.pool.token0.symbol}/{config.pool.token1.symbol} на {config.pool.dex.name}")



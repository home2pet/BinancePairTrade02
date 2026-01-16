"""
EquitySnapshot - тонкая обертка над существующими вычислениями equity
Использует те же компоненты, что и trading_bot.calculate_total_equity
"""
import logging
import time
from dataclasses import dataclass, field
from typing import Dict, Optional, Any
from datetime import datetime

logger = logging.getLogger("equity_snapshot")


@dataclass
class EquitySnapshot:
    """
    Снимок equity в определенный момент времени
    
    Компоненты equity:
    - wallet_cash_usd: Наличные на кошельках (BSC + Hyperliquid account value)
    - lp_inventory_value_usd: Стоимость LP позиции (inventory, без uncollected fees)
    - lp_uncollected_fees_value_usd: Стоимость не собранных LP fees
    - hedge_unrealized_pnl_usd: Нереализованный PnL хеджа
    - other_assets_usd: Другие активы (опционально)
    - liabilities_usd: Обязательства (опционально)
    - total_equity_usd: Общий equity (вычисляется)
    
    КРИТИЧЕСКОЕ: IL/gamma не включаются как аддитивные компоненты (только аналитика)
    """
    ts_utc: str  # ISO format timestamp
    ts_unix: float  # Unix timestamp
    
    # Компоненты equity
    wallet_cash_usd: float  # BSC балансы + Hyperliquid account value
    lp_inventory_value_usd: float  # LP позиция (inventory value)
    lp_uncollected_fees_value_usd: float  # Не собранные LP fees
    hedge_unrealized_pnl_usd: float  # Нереализованный PnL хеджа
    other_assets_usd: float = 0.0  # Другие активы
    liabilities_usd: float = 0.0  # Обязательства
    
    # Вычисляемый total equity
    total_equity_usd: float = 0.0  # Будет вычислен в __post_init__
    
    # Метаданные (опционально)
    prices: Dict[str, float] = field(default_factory=dict)  # aster_usd, usdt_usd, bnb_usd
    lp_position_id: Optional[int] = None
    hedge_instrument: Optional[str] = None
    hedge_size: float = 0.0  # Размер хеджа в ASTER
    
    def __post_init__(self):
        """Вычисляем total_equity_usd если не задан"""
        if self.total_equity_usd == 0.0:
            self.total_equity_usd = (
                self.wallet_cash_usd +
                self.lp_inventory_value_usd +
                self.lp_uncollected_fees_value_usd +
                self.hedge_unrealized_pnl_usd +
                self.other_assets_usd -
                self.liabilities_usd
            )
    
    def to_dict(self) -> Dict[str, Any]:
        """Сериализация для сохранения в state"""
        return {
            "ts_utc": self.ts_utc,
            "ts_unix": self.ts_unix,
            "wallet_cash_usd": self.wallet_cash_usd,
            "lp_inventory_value_usd": self.lp_inventory_value_usd,
            "lp_uncollected_fees_value_usd": self.lp_uncollected_fees_value_usd,
            "hedge_unrealized_pnl_usd": self.hedge_unrealized_pnl_usd,
            "other_assets_usd": self.other_assets_usd,
            "liabilities_usd": self.liabilities_usd,
            "total_equity_usd": self.total_equity_usd,
            "prices": self.prices,
            "lp_position_id": self.lp_position_id,
            "hedge_instrument": self.hedge_instrument,
            "hedge_size": self.hedge_size
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'EquitySnapshot':
        """Десериализация из state"""
        return cls(
            ts_utc=data.get("ts_utc", ""),
            ts_unix=data.get("ts_unix", 0.0),
            wallet_cash_usd=data.get("wallet_cash_usd", 0.0),
            lp_inventory_value_usd=data.get("lp_inventory_value_usd", 0.0),
            lp_uncollected_fees_value_usd=data.get("lp_uncollected_fees_value_usd", 0.0),
            hedge_unrealized_pnl_usd=data.get("hedge_unrealized_pnl_usd", 0.0),
            other_assets_usd=data.get("other_assets_usd", 0.0),
            liabilities_usd=data.get("liabilities_usd", 0.0),
            total_equity_usd=data.get("total_equity_usd", 0.0),
            prices=data.get("prices", {}),
            lp_position_id=data.get("lp_position_id"),
            hedge_instrument=data.get("hedge_instrument"),
            hedge_size=data.get("hedge_size", 0.0)
        )


def compute_equity_snapshot(
    trading_state: Any,
    market_context: Dict[str, Any],
    equity_data: Optional[Dict[str, float]] = None
) -> EquitySnapshot:
    """
    Вычислить EquitySnapshot из trading_state и market_context
    
    Args:
        trading_state: TradingState объект
        market_context: Словарь с рыночными данными:
            - pool_price: float
            - hyper_price: float
            - bnb_price_usd: float (опционально)
        equity_data: Опционально предвычисленные данные equity (из calculate_total_equity)
    
    Returns:
        EquitySnapshot
    """
    try:
        current_time = time.time()
        ts_utc = datetime.utcnow().isoformat() + "Z"
        
        # Если equity_data не передан, используем значения из state
        if equity_data is None:
            # Извлекаем компоненты из state и market_context
            pool_price = market_context.get("pool_price", 0.0)
            hyper_price = market_context.get("hyper_price", 0.0)
            bnb_price_usd = market_context.get("bnb_price_usd", 600.0)
            
            # LP inventory value (из state или вычисляем)
            lp_inventory_value_usd = getattr(trading_state, 'lp_value_usd', 0.0)
            
            # Uncollected fees (нужно получить из lp_manager, но здесь используем 0 как fallback)
            lp_uncollected_fees_value_usd = 0.0  # Будет установлено при вызове с equity_data
            
            # Hedge unrealized PnL
            hedge_unrealized_pnl_usd = 0.0
            if hasattr(trading_state, 'short_position') and trading_state.short_position != 0:
                short_size = abs(trading_state.short_position)
                entry_price = getattr(trading_state, 'entry_price', 0.0)
                if entry_price > 0:
                    # Unrealized PnL = (entry_price - current_price) * size для шорта
                    hedge_unrealized_pnl_usd = (entry_price - hyper_price) * short_size
            
            # Wallet cash (BSC балансы + Hyperliquid account value)
            # Это будет установлено из equity_data
            wallet_cash_usd = 0.0
            
            snapshot = EquitySnapshot(
                ts_utc=ts_utc,
                ts_unix=current_time,
                wallet_cash_usd=wallet_cash_usd,
                lp_inventory_value_usd=lp_inventory_value_usd,
                lp_uncollected_fees_value_usd=lp_uncollected_fees_value_usd,
                hedge_unrealized_pnl_usd=hedge_unrealized_pnl_usd,
                prices={
                    "aster_usd": pool_price,
                    "usdt_usd": 1.0,
                    "bnb_usd": bnb_price_usd
                },
                lp_position_id=getattr(trading_state, 'lp_position_id', None),
                hedge_instrument=market_context.get("hedge_instrument", "ASTER"),
                hedge_size=abs(getattr(trading_state, 'short_position', 0.0))
            )
        else:
            # Используем предвычисленные данные из calculate_total_equity
            # equity_data содержит:
            # - lp_value: LP inventory value
            # - lp_rewards: uncollected fees
            # - bsc_total_usd: BSC балансы
            # - hyper_account_value: Hyperliquid account value
            # - short_value: стоимость шорта (для информации)
            # - funding_total: cumulative funding
            
            lp_inventory_value_usd = equity_data.get("lp_value", 0.0)
            lp_uncollected_fees_value_usd = equity_data.get("lp_rewards", 0.0)
            bsc_total_usd = equity_data.get("bsc_total_usd", 0.0)
            hyper_account_value = equity_data.get("hyper_account_value", 0.0)
            
            # Wallet cash = BSC балансы + Hyperliquid account value
            wallet_cash_usd = bsc_total_usd + hyper_account_value
            
            # Hedge unrealized PnL вычисляется из позиции
            hedge_unrealized_pnl_usd = 0.0
            if hasattr(trading_state, 'short_position') and trading_state.short_position != 0:
                short_size = abs(trading_state.short_position)
                entry_price = getattr(trading_state, 'entry_price', 0.0)
                hyper_price = market_context.get("hyper_price", 0.0)
                if entry_price > 0 and hyper_price > 0:
                    # Unrealized PnL = (entry_price - current_price) * size для шорта
                    hedge_unrealized_pnl_usd = (entry_price - hyper_price) * short_size
            
            pool_price = market_context.get("pool_price", 0.0)
            bnb_price_usd = market_context.get("bnb_price_usd", equity_data.get("bnb_price", 600.0))
            
            snapshot = EquitySnapshot(
                ts_utc=ts_utc,
                ts_unix=current_time,
                wallet_cash_usd=wallet_cash_usd,
                lp_inventory_value_usd=lp_inventory_value_usd,
                lp_uncollected_fees_value_usd=lp_uncollected_fees_value_usd,
                hedge_unrealized_pnl_usd=hedge_unrealized_pnl_usd,
                prices={
                    "aster_usd": pool_price,
                    "usdt_usd": 1.0,
                    "bnb_usd": bnb_price_usd
                },
                lp_position_id=getattr(trading_state, 'lp_position_id', None),
                hedge_instrument=market_context.get("hedge_instrument", "ASTER"),
                hedge_size=abs(getattr(trading_state, 'short_position', 0.0))
            )
        
        logger.debug(
            f"[EquitySnapshot] Создан snapshot: equity=${snapshot.total_equity_usd:.2f}, "
            f"wallet=${snapshot.wallet_cash_usd:.2f}, "
            f"lp_inventory=${snapshot.lp_inventory_value_usd:.2f}, "
            f"lp_fees=${snapshot.lp_uncollected_fees_value_usd:.2f}, "
            f"hedge_pnl=${snapshot.hedge_unrealized_pnl_usd:.2f}"
        )
        
        return snapshot
        
    except Exception as e:
        logger.error(f"[EquitySnapshot] Ошибка создания snapshot: {e}", exc_info=True)
        # Возвращаем минимальный snapshot при ошибке
        return EquitySnapshot(
            ts_utc=datetime.utcnow().isoformat() + "Z",
            ts_unix=time.time(),
            wallet_cash_usd=0.0,
            lp_inventory_value_usd=0.0,
            lp_uncollected_fees_value_usd=0.0,
            hedge_unrealized_pnl_usd=0.0
        )


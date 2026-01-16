"""
Slippage Tracker - отслеживание проскальзывания по DEX
КРИТИЧЕСКОЕ: Каждая сделка должна фиксировать slippage и записывать в Ledger
"""
import logging
import time
from dataclasses import dataclass
from typing import Optional
from enum import Enum

logger = logging.getLogger("slippage_tracker")


class DEX(Enum):
    """DEX площадки"""
    HYPER = "hyper"
    PANCAKE = "pancake"


@dataclass
class SlippageRecord:
    """Запись о проскальзывании"""
    timestamp: float
    dex: DEX
    expected_price: float
    execution_price: float
    notional: float  # Размер сделки в USD
    slippage_usd: float  # Проскальзывание в USD
    slippage_pct: float  # Проскальзывание в процентах
    side: str  # "buy" или "sell"
    coin: str  # Торгуемый актив


class SlippageTracker:
    """
    Трекер проскальзывания
    
    КРИТИЧЕСКОЕ:
    - Каждая сделка должна фиксировать slippage
    - Slippage записывается в Financial Ledger
    - Раздельный учёт по DEX (Hyper vs PancakeSwap)
    """
    
    def __init__(self, financial_ledger):
        self.financial_ledger = financial_ledger
        logger.info("[SlippageTracker] Инициализирован трекер проскальзывания")
    
    def record_slippage(
        self,
        dex: DEX,
        expected_price: float,
        execution_price: float,
        notional: float,
        side: str,
        coin: str = "ASTER"
    ) -> SlippageRecord:
        """
        Записать проскальзывание
        
        КРИТИЧЕСКОЕ: Вызывается после каждой сделки
        
        Args:
            dex: DEX площадка
            expected_price: Ожидаемая цена
            execution_price: Цена исполнения
            notional: Размер сделки в USD
            side: "buy" или "sell"
            coin: Торгуемый актив
            
        Returns:
            SlippageRecord
        """
        # Рассчитываем slippage
        if expected_price <= 0:
            logger.warning(f"[SlippageTracker] Invalid expected_price: {expected_price}")
            slippage_pct = 0.0
            slippage_usd = 0.0
        else:
            slippage_pct = ((execution_price - expected_price) / expected_price) * 100.0
            
            # Для buy: положительный slippage = хуже (платим больше)
            # Для sell: отрицательный slippage = хуже (получаем меньше)
            if side.lower() == "buy":
                slippage_usd = (execution_price - expected_price) * (notional / execution_price)
            else:  # sell
                slippage_usd = (expected_price - execution_price) * (notional / execution_price)
        
        record = SlippageRecord(
            timestamp=time.time(),
            dex=dex,
            expected_price=expected_price,
            execution_price=execution_price,
            notional=notional,
            slippage_usd=slippage_usd,
            slippage_pct=slippage_pct,
            side=side,
            coin=coin
        )
        
        # ФИНАНСОВЫЙ УЧЁТ: Записываем slippage в Ledger
        from financial_ledger import TransactionType
        
        if dex == DEX.HYPER:
            transaction_type = TransactionType.SLIPPAGE_HYPER
        else:
            transaction_type = TransactionType.SLIPPAGE_PANCAKE
        
        # Slippage всегда отрицательный (потеря)
        self.financial_ledger.record_transaction(
            transaction_type,
            -abs(slippage_usd),  # Всегда отрицательное (потеря)
            f"Slippage on {dex.value}: {side} {coin}, expected={expected_price:.6f}, exec={execution_price:.6f}",
            dex=dex.value,
            expected_price=expected_price,
            execution_price=execution_price,
            notional=notional
        )
        
        logger.info(
            f"[SlippageTracker] Recorded slippage: {dex.value}, {side} {coin}, "
            f"expected={expected_price:.6f}, exec={execution_price:.6f}, "
            f"slippage={slippage_usd:+.4f} USD ({slippage_pct:+.4f}%)"
        )
        
        return record




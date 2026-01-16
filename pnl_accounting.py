"""
PnL Accounting - правильное разделение realized/unrealized PnL на основе ledger
Ledger является единственным источником истины для realized PnL
"""
import logging
import time
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass

logger = logging.getLogger("pnl_accounting")

# Канонические типы ledger entries для realized PnL
REALIZED_TYPES = [
    "fees_collected",  # LP fees когда собраны/реализованы
    "funding_payment",  # Funding получен/оплачен
    "gas_cost",  # Затраты на газ
    "dex_impact_fee_cost",  # DEX impact + fee
    "dex_execution_slippage",  # DEX execution slippage
    "hedge_trade_fee",  # Комиссия хеджа
    "hedge_execution_slippage",  # Slippage хеджа
    "rebalance_cost",  # Затраты на ребаланс (если отдельно)
    "switch_cost",  # Затраты на переключение (если отдельно)
]

# Unrealized типы (MTM, производные каждый тик; не аддитивные в ledger)
UNREALIZED_TYPES = [
    "hedge_unrealized_pnl",  # Нереализованный PnL хеджа
    "il_unrealized",  # Нереализованный IL
    "uncollected_fees_value",  # Стоимость не собранных fees (опционально)
]


@dataclass
class PnLBreakdown:
    """Разбивка PnL на realized и unrealized"""
    realized_pnl: float  # Реализованный PnL (из ledger)
    unrealized_pnl: float  # Нереализованный PnL (из state snapshot)
    total_pnl: float  # Общий PnL
    
    # Детализация realized
    realized_fees: float  # Собранные LP fees
    realized_funding: float  # Полученный/оплаченный funding
    realized_costs: float  # Все затраты (gas, swap, hedge, etc.)
    
    # Детализация unrealized
    unrealized_il: float  # Нереализованный IL
    unrealized_hedge_pnl: float  # Нереализованный PnL хеджа
    uncollected_fees_value: float  # Стоимость не собранных fees (опционально)


class PnLAccounting:
    """
    Калькулятор PnL на основе ledger
    
    КРИТИЧЕСКОЕ: Ledger является единственным источником истины для realized PnL
    Unrealized PnL вычисляется из текущего state snapshot
    """
    
    def __init__(self, ledger_reader: callable):
        """
        Args:
            ledger_reader: Функция для чтения entries из ledger
                Должна принимать: (start_ts, end_ts, transaction_types) -> List[LedgerEntry]
        """
        self.ledger_reader = ledger_reader
    
    def compute_realized_pnl(
        self,
        start_ts: float,
        end_ts: float
    ) -> float:
        """
        Вычислить realized PnL из ledger за период
        
        Args:
            start_ts: Начало периода (timestamp)
            end_ts: Конец периода (timestamp)
        
        Returns:
            Realized PnL в USD (положительное = прибыль, отрицательное = убыток)
        """
        try:
            # Читаем все realized типы из ledger
            entries = self.ledger_reader(start_ts, end_ts, REALIZED_TYPES)
            
            # Суммируем все entries
            # amount_usd: положительное = доход, отрицательное = расход
            realized_pnl = sum(entry.amount_usd for entry in entries)
            
            logger.debug(
                f"[PnLAccounting] Realized PnL за период [{start_ts:.0f} - {end_ts:.0f}]: "
                f"${realized_pnl:.2f} ({len(entries)} entries)"
            )
            
            return realized_pnl
            
        except Exception as e:
            logger.error(f"[PnLAccounting] Ошибка вычисления realized PnL: {e}", exc_info=True)
            return 0.0
    
    def compute_unrealized_pnl(
        self,
        state_snapshot: Dict
    ) -> float:
        """
        Вычислить unrealized PnL из state snapshot
        
        Args:
            state_snapshot: Снимок состояния с полями:
                - hedge_unrealized_pnl: float
                - il_unrealized: float
                - uncollected_fees_value: float (опционально)
        
        Returns:
            Unrealized PnL в USD
        """
        try:
            hedge_unrealized = state_snapshot.get("hedge_unrealized_pnl", 0.0)
            il_unrealized = state_snapshot.get("il_unrealized", 0.0)
            uncollected_fees = state_snapshot.get("uncollected_fees_value", 0.0)
            
            unrealized_pnl = hedge_unrealized + il_unrealized + uncollected_fees
            
            logger.debug(
                f"[PnLAccounting] Unrealized PnL: "
                f"hedge=${hedge_unrealized:.2f}, il=${il_unrealized:.2f}, "
                f"uncollected_fees=${uncollected_fees:.2f}, total=${unrealized_pnl:.2f}"
            )
            
            return unrealized_pnl
            
        except Exception as e:
            logger.error(f"[PnLAccounting] Ошибка вычисления unrealized PnL: {e}", exc_info=True)
            return 0.0
    
    def compute_total_pnl(
        self,
        realized_pnl: float,
        unrealized_pnl: float
    ) -> float:
        """
        Вычислить общий PnL
        
        Args:
            realized_pnl: Реализованный PnL
            unrealized_pnl: Нереализованный PnL
        
        Returns:
            Общий PnL
        """
        return realized_pnl + unrealized_pnl
    
    def split_realized_unrealized_pnl(
        self,
        start_ts: float,
        end_ts: float,
        state_snapshot: Dict
    ) -> PnLBreakdown:
        """
        Разделить PnL на realized и unrealized с полной детализацией
        
        Args:
            start_ts: Начало периода для realized PnL
            end_ts: Конец периода для realized PnL
            state_snapshot: Снимок состояния для unrealized PnL
        
        Returns:
            PnLBreakdown с полной разбивкой
        """
        try:
            # Realized PnL из ledger
            realized_pnl = self.compute_realized_pnl(start_ts, end_ts)
            
            # Детализация realized
            entries = self.ledger_reader(start_ts, end_ts, REALIZED_TYPES)
            
            realized_fees = sum(
                entry.amount_usd for entry in entries
                if entry.transaction_type.value == "fees_collected"
            )
            
            realized_funding = sum(
                entry.amount_usd for entry in entries
                if entry.transaction_type.value == "funding_payment"
            )
            
            # Все затраты (отрицательные amount_usd)
            realized_costs = sum(
                abs(entry.amount_usd) for entry in entries
                if entry.amount_usd < 0
            )
            
            # Unrealized PnL из state
            unrealized_pnl = self.compute_unrealized_pnl(state_snapshot)
            
            # Детализация unrealized
            unrealized_il = state_snapshot.get("il_unrealized", 0.0)
            unrealized_hedge_pnl = state_snapshot.get("hedge_unrealized_pnl", 0.0)
            uncollected_fees_value = state_snapshot.get("uncollected_fees_value", 0.0)
            
            # Общий PnL
            total_pnl = self.compute_total_pnl(realized_pnl, unrealized_pnl)
            
            breakdown = PnLBreakdown(
                realized_pnl=realized_pnl,
                unrealized_pnl=unrealized_pnl,
                total_pnl=total_pnl,
                realized_fees=realized_fees,
                realized_funding=realized_funding,
                realized_costs=realized_costs,
                unrealized_il=unrealized_il,
                unrealized_hedge_pnl=unrealized_hedge_pnl,
                uncollected_fees_value=uncollected_fees_value
            )
            
            logger.info(
                f"[PnLAccounting] PnL Breakdown:\n"
                f"  Realized: ${realized_pnl:.2f} "
                f"(fees: ${realized_fees:.2f}, funding: ${realized_funding:.2f}, costs: ${realized_costs:.2f})\n"
                f"  Unrealized: ${unrealized_pnl:.2f} "
                f"(IL: ${unrealized_il:.2f}, hedge: ${unrealized_hedge_pnl:.2f}, "
                f"uncollected: ${uncollected_fees_value:.2f})\n"
                f"  Total: ${total_pnl:.2f}"
            )
            
            return breakdown
            
        except Exception as e:
            logger.error(f"[PnLAccounting] Ошибка разделения PnL: {e}", exc_info=True)
            return PnLBreakdown(
                realized_pnl=0.0,
                unrealized_pnl=0.0,
                total_pnl=0.0,
                realized_fees=0.0,
                realized_funding=0.0,
                realized_costs=0.0,
                unrealized_il=0.0,
                unrealized_hedge_pnl=0.0,
                uncollected_fees_value=0.0
            )


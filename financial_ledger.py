"""
Financial Ledger - единый источник истины для финансового учёта
КРИТИЧЕСКОЕ: Все финансовые расчёты проходят ТОЛЬКО через Ledger
"""
import logging
import time
import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple
from enum import Enum
from collections import defaultdict
import json

logger = logging.getLogger("financial_ledger")


class TransactionType(Enum):
    """Типы транзакций в Ledger"""
    # Рыночная переоценка
    PRICE_PNL_HODL = "price_pnl_hodl"
    LP_VALUE_CHANGE = "lp_value_change"
    
    # Impermanent Loss
    IL_USD = "il_usd"
    
    # Gamma Loss
    GAMMA_LOSS = "gamma_loss"
    
    # Fees
    FEES_EARNED = "fees_earned"
    FEES_COLLECTED = "fees_collected"  # НОВОЕ: LP fees когда собраны/реализованы
    
    # Slippage
    SLIPPAGE_HYPER = "slippage_hyper"
    SLIPPAGE_PANCAKE = "slippage_pancake"
    
    # Execution costs
    REBALANCE_COST = "rebalance_cost"
    EXECUTION_COST = "execution_cost"
    EMERGENCY_EXECUTION_LOSS = "emergency_execution_loss"
    
    # Gas / Network
    GAS_COST = "gas_cost"
    
    # Opportunity costs
    IDLE_CAPITAL_COST = "idle_capital_cost"
    
    # Другие
    FUNDING_PAYMENT = "funding_payment"
    TRADING_FEE = "trading_fee"
    REALIZED_PNL = "realized_pnl"
    
    # НОВОЕ: DEX swap cost decomposition
    DEX_IMPACT_FEE_COST = "dex_impact_fee_cost"  # Impact + fee loss (oracle - quote)
    DEX_EXECUTION_SLIPPAGE = "dex_execution_slippage"  # Execution slippage (quote - actual)
    DEX_TOTAL_SWAP_LOSS = "dex_total_swap_loss"  # Total swap loss (oracle - actual, для совместимости)
    
    # НОВОЕ: Hedge execution costs
    HEDGE_TRADE_FEE = "hedge_trade_fee"  # Комиссия хеджа
    HEDGE_EXECUTION_SLIPPAGE = "hedge_execution_slippage"  # Slippage хеджа
    
    # НОВОЕ: Switch costs (если отдельно)
    SWITCH_COST = "switch_cost"


@dataclass
class LedgerEntry:
    """Запись в Ledger"""
    timestamp: float
    transaction_type: TransactionType
    amount_usd: float  # Положительное = доход, отрицательное = расход
    description: str
    metadata: Dict = field(default_factory=dict)
    
    # Для slippage
    dex: Optional[str] = None  # "hyper" или "pancake"
    expected_price: Optional[float] = None
    execution_price: Optional[float] = None
    notional: Optional[float] = None
    
    # Для IL
    lp_position_id: Optional[str] = None
    il_pct: Optional[float] = None
    baseline_hodl_value: Optional[float] = None
    
    # Для gamma
    gamma_loss_usd: Optional[float] = None
    lp_pnl: Optional[float] = None
    hodl_pnl: Optional[float] = None
    fees: Optional[float] = None


@dataclass
class DailyAudit:
    """Ежедневный аудит"""
    date: str  # YYYY-MM-DD
    equity_start: float
    equity_end: float
    delta_equity: float
    
    # Breakdown по категориям
    il_total: float = 0.0
    gamma_loss_total: float = 0.0
    slippage_hyper_total: float = 0.0
    slippage_pancake_total: float = 0.0
    rebalance_cost_total: float = 0.0
    execution_cost_total: float = 0.0
    emergency_execution_loss_total: float = 0.0
    gas_cost_total: float = 0.0
    fees_earned_total: float = 0.0
    funding_payment_total: float = 0.0
    trading_fee_total: float = 0.0
    realized_pnl_total: float = 0.0
    idle_capital_cost_total: float = 0.0
    price_pnl_hodl_total: float = 0.0
    lp_value_change_total: float = 0.0
    
    # Проверка
    total_explained: float = 0.0
    unexplained_drift: float = 0.0
    is_balanced: bool = False


class FinancialLedger:
    """
    Единый источник истины для финансового учёта
    
    КРИТИЧЕСКОЕ: Все финансовые расчёты проходят ТОЛЬКО через Ledger
    """
    
    def __init__(self, ledger_file: str = "financial_ledger.json"):
        self.ledger_file = ledger_file
        self.entries: List[LedgerEntry] = []
        self.current_equity: float = 0.0
        self.last_equity_update: float = 0.0
        
        # Кумулятивные счётчики (в USD)
        self.cumulative_il: float = 0.0
        self.cumulative_gamma_loss: float = 0.0
        self.cumulative_slippage_hyper: float = 0.0
        self.cumulative_slippage_pancake: float = 0.0
        self.cumulative_rebalance_cost: float = 0.0
        self.cumulative_execution_cost: float = 0.0
        self.cumulative_emergency_loss: float = 0.0
        self.cumulative_gas_cost: float = 0.0
        self.cumulative_fees_earned: float = 0.0
        self.cumulative_fees_collected: float = 0.0  # НОВОЕ
        self.cumulative_funding_payment: float = 0.0
        self.cumulative_trading_fee: float = 0.0
        self.cumulative_realized_pnl: float = 0.0
        self.cumulative_idle_capital_cost: float = 0.0
        self.cumulative_price_pnl_hodl: float = 0.0
        self.cumulative_lp_value_change: float = 0.0
        # НОВОЕ: DEX swap cost decomposition
        self.cumulative_dex_impact_fee_cost: float = 0.0
        self.cumulative_dex_execution_slippage: float = 0.0
        self.cumulative_dex_total_swap_loss: float = 0.0
        # НОВОЕ: Hedge execution costs
        self.cumulative_hedge_trade_fee: float = 0.0
        self.cumulative_hedge_execution_slippage: float = 0.0
        # НОВОЕ: Switch costs
        self.cumulative_switch_cost: float = 0.0
        
        # Baseline для IL (dynamic HODL)
        self.il_baselines: Dict[str, Tuple[float, float, float]] = {}  # {position_id: (timestamp, capital_usd, price)}
        
        # Загружаем существующий ledger
        self.load_ledger()
        
        logger.info("[FinancialLedger] Инициализирован единый финансовый учёт")
    
    def load_ledger(self):
        """Загрузить ledger из файла"""
        try:
            if not os.path.exists(self.ledger_file):
                logger.info(f"[FinancialLedger] Ledger file not found: {self.ledger_file}, starting fresh")
                return
            
            with open(self.ledger_file, 'r') as f:
                data = json.load(f)
            
            # Восстанавливаем entries
            self.entries = []
            for entry_data in data.get("entries", []):
                entry = LedgerEntry(
                    timestamp=entry_data["timestamp"],
                    transaction_type=TransactionType(entry_data["transaction_type"]),
                    amount_usd=entry_data["amount_usd"],
                    description=entry_data["description"],
                    metadata=entry_data.get("metadata", {}),
                    dex=entry_data.get("dex"),
                    expected_price=entry_data.get("expected_price"),
                    execution_price=entry_data.get("execution_price"),
                    notional=entry_data.get("notional"),
                    lp_position_id=entry_data.get("lp_position_id"),
                    il_pct=entry_data.get("il_pct"),
                    baseline_hodl_value=entry_data.get("baseline_hodl_value"),
                    gamma_loss_usd=entry_data.get("gamma_loss_usd"),
                    lp_pnl=entry_data.get("lp_pnl"),
                    hodl_pnl=entry_data.get("hodl_pnl"),
                    fees=entry_data.get("fees")
                )
                self.entries.append(entry)
            
            # Восстанавливаем кумулятивные счётчики
            self.current_equity = data.get("current_equity", 0.0)
            self.cumulative_il = data.get("cumulative_il", 0.0)
            self.cumulative_gamma_loss = data.get("cumulative_gamma_loss", 0.0)
            self.cumulative_slippage_hyper = data.get("cumulative_slippage_hyper", 0.0)
            self.cumulative_slippage_pancake = data.get("cumulative_slippage_pancake", 0.0)
            self.cumulative_rebalance_cost = data.get("cumulative_rebalance_cost", 0.0)
            self.cumulative_execution_cost = data.get("cumulative_execution_cost", 0.0)
            self.cumulative_emergency_loss = data.get("cumulative_emergency_loss", 0.0)
            self.cumulative_gas_cost = data.get("cumulative_gas_cost", 0.0)
            self.cumulative_fees_earned = data.get("cumulative_fees_earned", 0.0)
            self.cumulative_fees_collected = data.get("cumulative_fees_collected", 0.0)  # НОВОЕ
            self.cumulative_funding_payment = data.get("cumulative_funding_payment", 0.0)
            self.cumulative_trading_fee = data.get("cumulative_trading_fee", 0.0)
            self.cumulative_realized_pnl = data.get("cumulative_realized_pnl", 0.0)
            self.cumulative_idle_capital_cost = data.get("cumulative_idle_capital_cost", 0.0)
            self.cumulative_price_pnl_hodl = data.get("cumulative_price_pnl_hodl", 0.0)
            self.cumulative_lp_value_change = data.get("cumulative_lp_value_change", 0.0)
            # НОВОЕ: DEX swap cost decomposition
            self.cumulative_dex_impact_fee_cost = data.get("cumulative_dex_impact_fee_cost", 0.0)
            self.cumulative_dex_execution_slippage = data.get("cumulative_dex_execution_slippage", 0.0)
            self.cumulative_dex_total_swap_loss = data.get("cumulative_dex_total_swap_loss", 0.0)
            # НОВОЕ: Hedge execution costs
            self.cumulative_hedge_trade_fee = data.get("cumulative_hedge_trade_fee", 0.0)
            self.cumulative_hedge_execution_slippage = data.get("cumulative_hedge_execution_slippage", 0.0)
            # НОВОЕ: Switch costs
            self.cumulative_switch_cost = data.get("cumulative_switch_cost", 0.0)
            
            # Восстанавливаем baselines
            self.il_baselines = {
                k: tuple(v) for k, v in data.get("il_baselines", {}).items()
            }
            
            logger.info(f"[FinancialLedger] Loaded {len(self.entries)} entries from {self.ledger_file}")
            
        except Exception as e:
            logger.error(f"[FinancialLedger] Error loading ledger: {e}", exc_info=True)
    
    def save_ledger(self):
        """Сохранить ledger в файл"""
        try:
            data = {
                "entries": [
                    {
                        "timestamp": e.timestamp,
                        "transaction_type": e.transaction_type.value,
                        "amount_usd": e.amount_usd,
                        "description": e.description,
                        "metadata": e.metadata,
                        "dex": e.dex,
                        "expected_price": e.expected_price,
                        "execution_price": e.execution_price,
                        "notional": e.notional,
                        "lp_position_id": e.lp_position_id,
                        "il_pct": e.il_pct,
                        "baseline_hodl_value": e.baseline_hodl_value,
                        "gamma_loss_usd": e.gamma_loss_usd,
                        "lp_pnl": e.lp_pnl,
                        "hodl_pnl": e.hodl_pnl,
                        "fees": e.fees
                    }
                    for e in self.entries
                ],
                "current_equity": self.current_equity,
                "cumulative_il": self.cumulative_il,
                "cumulative_gamma_loss": self.cumulative_gamma_loss,
                "cumulative_slippage_hyper": self.cumulative_slippage_hyper,
                "cumulative_slippage_pancake": self.cumulative_slippage_pancake,
                "cumulative_rebalance_cost": self.cumulative_rebalance_cost,
                "cumulative_execution_cost": self.cumulative_execution_cost,
                "cumulative_emergency_loss": self.cumulative_emergency_loss,
                "cumulative_gas_cost": self.cumulative_gas_cost,
                "cumulative_fees_earned": self.cumulative_fees_earned,
                "cumulative_fees_collected": self.cumulative_fees_collected,  # НОВОЕ
                "cumulative_funding_payment": self.cumulative_funding_payment,
                "cumulative_trading_fee": self.cumulative_trading_fee,
                "cumulative_realized_pnl": self.cumulative_realized_pnl,
                "cumulative_idle_capital_cost": self.cumulative_idle_capital_cost,
                "cumulative_price_pnl_hodl": self.cumulative_price_pnl_hodl,
                "cumulative_lp_value_change": self.cumulative_lp_value_change,
                # НОВОЕ: DEX swap cost decomposition
                "cumulative_dex_impact_fee_cost": self.cumulative_dex_impact_fee_cost,
                "cumulative_dex_execution_slippage": self.cumulative_dex_execution_slippage,
                "cumulative_dex_total_swap_loss": self.cumulative_dex_total_swap_loss,
                # НОВОЕ: Hedge execution costs
                "cumulative_hedge_trade_fee": self.cumulative_hedge_trade_fee,
                "cumulative_hedge_execution_slippage": self.cumulative_hedge_execution_slippage,
                # НОВОЕ: Switch costs
                "cumulative_switch_cost": self.cumulative_switch_cost,
                "il_baselines": {
                    k: list(v) for k, v in self.il_baselines.items()
                }
            }
            
            with open(self.ledger_file, 'w') as f:
                json.dump(data, f, indent=2)
            
        except Exception as e:
            logger.error(f"[FinancialLedger] Error saving ledger: {e}", exc_info=True)
    
    def record_transaction(
        self,
        transaction_type: TransactionType,
        amount_usd: float,
        description: str,
        metadata: Optional[Dict] = None,
        **kwargs
    ) -> LedgerEntry:
        """
        Записать транзакцию в Ledger
        
        КРИТИЧЕСКОЕ: Все финансовые операции должны проходить через этот метод
        """
        entry = LedgerEntry(
            timestamp=time.time(),
            transaction_type=transaction_type,
            amount_usd=amount_usd,
            description=description,
            metadata=metadata or {},
            **kwargs
        )
        
        self.entries.append(entry)
        
        # Обновляем кумулятивные счётчики
        if transaction_type == TransactionType.IL_USD:
            self.cumulative_il += amount_usd
        elif transaction_type == TransactionType.GAMMA_LOSS:
            self.cumulative_gamma_loss += amount_usd
        elif transaction_type == TransactionType.SLIPPAGE_HYPER:
            self.cumulative_slippage_hyper += amount_usd
        elif transaction_type == TransactionType.SLIPPAGE_PANCAKE:
            self.cumulative_slippage_pancake += amount_usd
        elif transaction_type == TransactionType.REBALANCE_COST:
            self.cumulative_rebalance_cost += amount_usd
        elif transaction_type == TransactionType.EXECUTION_COST:
            self.cumulative_execution_cost += amount_usd
        elif transaction_type == TransactionType.EMERGENCY_EXECUTION_LOSS:
            self.cumulative_emergency_loss += amount_usd
        elif transaction_type == TransactionType.GAS_COST:
            self.cumulative_gas_cost += amount_usd
        elif transaction_type == TransactionType.FEES_EARNED:
            self.cumulative_fees_earned += amount_usd
        elif transaction_type == TransactionType.FEES_COLLECTED:  # НОВОЕ
            self.cumulative_fees_collected += amount_usd
        elif transaction_type == TransactionType.FUNDING_PAYMENT:
            self.cumulative_funding_payment += amount_usd
        elif transaction_type == TransactionType.TRADING_FEE:
            self.cumulative_trading_fee += amount_usd
        elif transaction_type == TransactionType.REALIZED_PNL:
            self.cumulative_realized_pnl += amount_usd
        elif transaction_type == TransactionType.IDLE_CAPITAL_COST:
            self.cumulative_idle_capital_cost += amount_usd
        elif transaction_type == TransactionType.PRICE_PNL_HODL:
            self.cumulative_price_pnl_hodl += amount_usd
        elif transaction_type == TransactionType.LP_VALUE_CHANGE:
            self.cumulative_lp_value_change += amount_usd
        # НОВОЕ: DEX swap cost decomposition
        elif transaction_type == TransactionType.DEX_IMPACT_FEE_COST:
            self.cumulative_dex_impact_fee_cost += amount_usd
        elif transaction_type == TransactionType.DEX_EXECUTION_SLIPPAGE:
            self.cumulative_dex_execution_slippage += amount_usd
        elif transaction_type == TransactionType.DEX_TOTAL_SWAP_LOSS:
            self.cumulative_dex_total_swap_loss += amount_usd
        # НОВОЕ: Hedge execution costs
        elif transaction_type == TransactionType.HEDGE_TRADE_FEE:
            self.cumulative_hedge_trade_fee += amount_usd
        elif transaction_type == TransactionType.HEDGE_EXECUTION_SLIPPAGE:
            self.cumulative_hedge_execution_slippage += amount_usd
        # НОВОЕ: Switch costs
        elif transaction_type == TransactionType.SWITCH_COST:
            self.cumulative_switch_cost += amount_usd
        
        # Обновляем equity
        self.current_equity += amount_usd
        
        # Сохраняем ledger
        self.save_ledger()
        
        logger.debug(
            f"[FinancialLedger] Recorded {transaction_type.value}: "
            f"{amount_usd:+.2f} USD, Equity: {self.current_equity:.2f} USD"
        )
        
        return entry
    
    def set_equity(self, equity_usd: float):
        """
        Установить текущий equity
        
        КРИТИЧЕСКОЕ: Используется только для инициализации или синхронизации
        """
        delta = equity_usd - self.current_equity
        if abs(delta) > 0.01:
            logger.warning(
                f"[FinancialLedger] Equity mismatch: ledger={self.current_equity:.2f}, "
                f"actual={equity_usd:.2f}, delta={delta:.2f}"
            )
            # Записываем как unexplained drift (временно)
            self.record_transaction(
                TransactionType.LP_VALUE_CHANGE,
                delta,
                f"Equity synchronization: unexplained drift {delta:.2f} USD"
            )
        
        self.current_equity = equity_usd
        self.last_equity_update = time.time()
    
    def get_net_pnl(self) -> float:
        """
        Получить чистый PnL из Ledger
        
        КРИТИЧЕСКОЕ: Это единственный источник истины для PnL
        """
        return (
            self.cumulative_fees_earned +
            self.cumulative_funding_payment +
            self.cumulative_realized_pnl +
            self.cumulative_price_pnl_hodl +
            self.cumulative_lp_value_change -
            self.cumulative_il -
            self.cumulative_gamma_loss -
            self.cumulative_slippage_hyper -
            self.cumulative_slippage_pancake -
            self.cumulative_rebalance_cost -
            self.cumulative_execution_cost -
            self.cumulative_emergency_loss -
            self.cumulative_gas_cost -
            self.cumulative_trading_fee -
            self.cumulative_idle_capital_cost
        )
    
    def get_entries_by_type(
        self,
        start_ts: float,
        end_ts: float,
        transaction_types: List[str]
    ) -> List[LedgerEntry]:
        """
        Получить entries по типам транзакций за период
        
        Args:
            start_ts: Начало периода (timestamp)
            end_ts: Конец периода (timestamp)
            transaction_types: Список типов транзакций (значения TransactionType.value)
        
        Returns:
            Список LedgerEntry за период с указанными типами
        """
        return [
            entry for entry in self.entries
            if start_ts <= entry.timestamp < end_ts
            and entry.transaction_type.value in transaction_types
        ]
    
    def generate_daily_audit(self, date: str) -> DailyAudit:
        """
        Сгенерировать ежедневный аудит
        
        Args:
            date: Дата в формате YYYY-MM-DD
            
        Returns:
            DailyAudit с полной разбивкой
        """
        # Фильтруем entries за день
        from datetime import datetime
        try:
            date_obj = datetime.strptime(date, "%Y-%m-%d")
            day_start = date_obj.timestamp()
            day_end = day_start + 86400  # 24 часа
        except:
            logger.error(f"[FinancialLedger] Invalid date format: {date}")
            return DailyAudit(
                date=date,
                equity_start=0.0,
                equity_end=0.0,
                delta_equity=0.0
            )
        
        day_entries = [
            e for e in self.entries
            if day_start <= e.timestamp < day_end
        ]
        
        # Находим equity в начале и конце дня
        equity_start = self.current_equity
        equity_end = self.current_equity
        
        # Идём назад от конца дня
        for entry in reversed(self.entries):
            if entry.timestamp < day_start:
                # Нашли последнюю запись до начала дня
                equity_start = self.current_equity - sum(
                    e.amount_usd for e in self.entries
                    if e.timestamp >= day_start
                )
                break
        
        # Считаем breakdown
        audit = DailyAudit(
            date=date,
            equity_start=equity_start,
            equity_end=equity_end,
            delta_equity=equity_end - equity_start
        )
        
        for entry in day_entries:
            if entry.transaction_type == TransactionType.IL_USD:
                audit.il_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.GAMMA_LOSS:
                audit.gamma_loss_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.SLIPPAGE_HYPER:
                audit.slippage_hyper_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.SLIPPAGE_PANCAKE:
                audit.slippage_pancake_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.REBALANCE_COST:
                audit.rebalance_cost_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.EXECUTION_COST:
                audit.execution_cost_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.EMERGENCY_EXECUTION_LOSS:
                audit.emergency_execution_loss_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.GAS_COST:
                audit.gas_cost_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.FEES_EARNED:
                audit.fees_earned_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.FUNDING_PAYMENT:
                audit.funding_payment_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.TRADING_FEE:
                audit.trading_fee_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.REALIZED_PNL:
                audit.realized_pnl_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.IDLE_CAPITAL_COST:
                audit.idle_capital_cost_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.PRICE_PNL_HODL:
                audit.price_pnl_hodl_total += entry.amount_usd
            elif entry.transaction_type == TransactionType.LP_VALUE_CHANGE:
                audit.lp_value_change_total += entry.amount_usd
        
        # Суммируем все объяснённые изменения
        audit.total_explained = (
            audit.il_total +
            audit.gamma_loss_total +
            audit.slippage_hyper_total +
            audit.slippage_pancake_total +
            audit.rebalance_cost_total +
            audit.execution_cost_total +
            audit.emergency_execution_loss_total +
            audit.gas_cost_total +
            audit.fees_earned_total +
            audit.funding_payment_total +
            audit.trading_fee_total +
            audit.realized_pnl_total +
            audit.idle_capital_cost_total +
            audit.price_pnl_hodl_total +
            audit.lp_value_change_total
        )
        
        # Проверяем баланс
        audit.unexplained_drift = audit.delta_equity - audit.total_explained
        audit.is_balanced = abs(audit.unexplained_drift) < 0.01
        
        return audit
    
    def format_daily_audit(self, audit: DailyAudit) -> str:
        """
        Форматировать ежедневный аудит для вывода
        
        Returns:
            Отформатированная строка отчёта
        """
        lines = [
            f"Equity yesterday: {audit.equity_start:.2f}",
            f"Equity today:     {audit.equity_end:.2f}",
            f"ΔEquity:          {audit.delta_equity:+.2f}",
            "",
            "Breakdown:",
            f"- IL:                  {audit.il_total:+.2f}",
            f"- Gamma loss:          {audit.gamma_loss_total:+.2f}",
            f"- Slippage (Hyper):    {audit.slippage_hyper_total:+.2f}",
            f"- Slippage (Pancake):  {audit.slippage_pancake_total:+.2f}",
            f"- Rebalance costs:     {audit.rebalance_cost_total:+.2f}",
            f"- Execution costs:     {audit.execution_cost_total:+.2f}",
            f"- Emergency loss:      {audit.emergency_execution_loss_total:+.2f}",
            f"- Gas:                 {audit.gas_cost_total:+.2f}",
            f"- Fees earned:         {audit.fees_earned_total:+.2f}",
            f"- Funding payment:     {audit.funding_payment_total:+.2f}",
            f"- Trading fees:        {audit.trading_fee_total:+.2f}",
            f"- Realized PnL:        {audit.realized_pnl_total:+.2f}",
            f"- Idle capital cost:   {audit.idle_capital_cost_total:+.2f}",
            f"- Price PnL (HODL):   {audit.price_pnl_hodl_total:+.2f}",
            f"- LP value change:     {audit.lp_value_change_total:+.2f}",
            "-" * 40,
            f"Total explained:      {audit.total_explained:+.2f}",
        ]
        
        if not audit.is_balanced:
            lines.append(f"⚠️ UNEXPLAINED DRIFT: {audit.unexplained_drift:+.2f}")
        else:
            lines.append("✅ Balance verified")
        
        return "\n".join(lines)


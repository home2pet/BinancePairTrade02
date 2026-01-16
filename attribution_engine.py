"""
AttributionEngine - объясняет изменения equity через realized (ledger) + unrealized (MTM deltas)
"""
import logging
from dataclasses import dataclass, field
from typing import List, Dict, Any, Optional
from collections import defaultdict

from attribution.equity_snapshot import EquitySnapshot
from financial_ledger import FinancialLedger, TransactionType

logger = logging.getLogger("attribution_engine")


@dataclass
class AttributionComponent:
    """Компонент атрибуции"""
    name: str  # Человекочитаемое имя
    type: str  # "realized" или "unrealized"
    usd: float  # Сумма в USD (положительная = доход, отрицательная = расход)


@dataclass
class AttributionReport:
    """Отчет об атрибуции изменения equity"""
    ts_from: float
    ts_to: float
    equity_from: float
    equity_to: float
    delta_equity: float
    
    realized: List[AttributionComponent] = field(default_factory=list)
    unrealized: List[AttributionComponent] = field(default_factory=list)
    
    components_sum: float = 0.0
    residual: float = 0.0
    ok: bool = False
    
    # Метаданные
    action_id: Optional[str] = None  # ID действия (если есть)
    reason: Optional[str] = None  # Причина атрибуции


# Маппинг типов транзакций на человекочитаемые имена
TRANSACTION_TYPE_NAMES = {
    TransactionType.FEES_COLLECTED: "Fees collected",
    TransactionType.FEES_EARNED: "Fees earned",  # Legacy
    TransactionType.FUNDING_PAYMENT: "Funding",
    TransactionType.GAS_COST: "Gas",
    TransactionType.DEX_IMPACT_FEE_COST: "DEX impact+fee",
    TransactionType.DEX_EXECUTION_SLIPPAGE: "DEX execution slippage",
    TransactionType.DEX_TOTAL_SWAP_LOSS: "DEX total swap loss",
    TransactionType.HEDGE_TRADE_FEE: "Hedge fee",
    TransactionType.HEDGE_EXECUTION_SLIPPAGE: "Hedge execution slippage",
    TransactionType.REBALANCE_COST: "Rebalance cost",
    TransactionType.SWITCH_COST: "Switch cost",
    TransactionType.SLIPPAGE_HYPER: "Hyper slippage",  # Legacy
    TransactionType.SLIPPAGE_PANCAKE: "Pancake slippage",  # Legacy
    TransactionType.TRADING_FEE: "Trading fee",  # Legacy
}


class AttributionEngine:
    """
    Движок атрибуции изменений equity
    
    Объясняет ΔEquity через:
    1. Realized компоненты (из ledger)
    2. Unrealized компоненты (MTM deltas из snapshots)
    3. Residual (необъясненная часть)
    """
    
    def __init__(self, ledger: FinancialLedger):
        """
        Args:
            ledger: FinancialLedger для чтения realized транзакций
        """
        self.ledger = ledger
    
    def compute_attribution(
        self,
        prev: EquitySnapshot,
        curr: EquitySnapshot,
        ts_from: float,
        ts_to: float,
        action_id: Optional[str] = None,
        reason: Optional[str] = None
    ) -> AttributionReport:
        """
        Вычислить атрибуцию изменения equity между двумя snapshots
        
        Args:
            prev: Предыдущий snapshot
            curr: Текущий snapshot
            ts_from: Начало периода (Unix timestamp)
            ts_to: Конец периода (Unix timestamp)
            action_id: ID действия (опционально)
            reason: Причина атрибуции (опционально)
        
        Returns:
            AttributionReport с полной разбивкой
        """
        try:
            # 1. Вычисляем delta equity
            delta_equity = curr.total_equity_usd - prev.total_equity_usd
            
            # 2. Realized компоненты из ledger
            realized = self._compute_realized_components(ts_from, ts_to)
            
            # 3. Unrealized компоненты из snapshot diffs
            unrealized = self._compute_unrealized_components(prev, curr)
            
            # 4. Суммируем компоненты
            realized_sum = sum(c.usd for c in realized)
            unrealized_sum = sum(c.usd for c in unrealized)
            components_sum = realized_sum + unrealized_sum
            
            # 5. Вычисляем residual
            residual = delta_equity - components_sum
            
            # 6. Проверяем tolerance
            tolerance = max(0.01, 0.0001 * max(abs(curr.total_equity_usd), 1.0))
            ok = abs(residual) <= tolerance
            
            # 7. Если residual превышает tolerance, добавляем как компонент для отображения
            if not ok:
                logger.warning(
                    f"[AttributionEngine] Residual превышает tolerance: "
                    f"residual=${residual:.4f}, tolerance=${tolerance:.4f}, "
                    f"delta_equity=${delta_equity:.2f}, components_sum=${components_sum:.2f}"
                )
                # Добавляем UNEXPLAINED_RESIDUAL как unrealized компонент для отображения
                unrealized.append(AttributionComponent(
                    name="UNEXPLAINED_RESIDUAL",
                    type="unrealized",
                    usd=residual
                ))
            
            report = AttributionReport(
                ts_from=ts_from,
                ts_to=ts_to,
                equity_from=prev.total_equity_usd,
                equity_to=curr.total_equity_usd,
                delta_equity=delta_equity,
                realized=realized,
                unrealized=unrealized,
                components_sum=components_sum,
                residual=residual,
                ok=ok,
                action_id=action_id,
                reason=reason
            )
            
            logger.debug(
                f"[AttributionEngine] Атрибуция: Δequity=${delta_equity:.2f}, "
                f"realized=${realized_sum:.2f}, unrealized=${unrealized_sum:.2f}, "
                f"residual=${residual:.4f}, ok={ok}"
            )
            
            return report
            
        except Exception as e:
            logger.error(f"[AttributionEngine] Ошибка вычисления атрибуции: {e}", exc_info=True)
            # Возвращаем минимальный отчет при ошибке
            return AttributionReport(
                ts_from=ts_from,
                ts_to=ts_to,
                equity_from=prev.total_equity_usd,
                equity_to=curr.total_equity_usd,
                delta_equity=curr.total_equity_usd - prev.total_equity_usd,
                ok=False
            )
    
    def _compute_realized_components(
        self,
        ts_from: float,
        ts_to: float
    ) -> List[AttributionComponent]:
        """
        Вычислить realized компоненты из ledger
        
        Args:
            ts_from: Начало периода
            ts_to: Конец периода
        
        Returns:
            Список AttributionComponent, отсортированный по абсолютной величине
        """
        try:
            # Читаем entries из ledger за период
            entries = [
                e for e in self.ledger.entries
                if ts_from < e.timestamp <= ts_to
            ]
            
            # Группируем по типам транзакций
            type_sums = defaultdict(float)
            for entry in entries:
                type_sums[entry.transaction_type] += entry.amount_usd
            
            # Создаем компоненты
            components = []
            for tx_type, total_usd in type_sums.items():
                # Пропускаем нулевые суммы
                if abs(total_usd) < 0.001:
                    continue
                
                # Получаем человекочитаемое имя
                name = TRANSACTION_TYPE_NAMES.get(tx_type, tx_type.value.replace("_", " ").title())
                
                components.append(AttributionComponent(
                    name=name,
                    type="realized",
                    usd=total_usd
                ))
            
            # Сортируем по абсолютной величине (по убыванию)
            components.sort(key=lambda c: abs(c.usd), reverse=True)
            
            return components
            
        except Exception as e:
            logger.error(f"[AttributionEngine] Ошибка вычисления realized компонентов: {e}", exc_info=True)
            return []
    
    def _compute_unrealized_components(
        self,
        prev: EquitySnapshot,
        curr: EquitySnapshot
    ) -> List[AttributionComponent]:
        """
        Вычислить unrealized компоненты из snapshot diffs
        
        КРИТИЧЕСКОЕ: НЕ включаем wallet_cash_usd delta (двойной подсчет с realized flows)
        
        Args:
            prev: Предыдущий snapshot
            curr: Текущий snapshot
        
        Returns:
            Список AttributionComponent
        """
        components = []
        
        # 1. LP Inventory MTM
        lp_inventory_delta = curr.lp_inventory_value_usd - prev.lp_inventory_value_usd
        if abs(lp_inventory_delta) >= 0.001:
            components.append(AttributionComponent(
                name="LP Inventory MTM",
                type="unrealized",
                usd=lp_inventory_delta
            ))
        
        # 2. Uncollected Fees MTM
        lp_fees_delta = curr.lp_uncollected_fees_value_usd - prev.lp_uncollected_fees_value_usd
        if abs(lp_fees_delta) >= 0.001:
            components.append(AttributionComponent(
                name="Uncollected Fees MTM",
                type="unrealized",
                usd=lp_fees_delta
            ))
        
        # 3. Hedge MTM
        hedge_delta = curr.hedge_unrealized_pnl_usd - prev.hedge_unrealized_pnl_usd
        if abs(hedge_delta) >= 0.001:
            components.append(AttributionComponent(
                name="Hedge MTM",
                type="unrealized",
                usd=hedge_delta
            ))
        
        # 4. Other assets/liabilities deltas (если используются)
        other_assets_delta = curr.other_assets_usd - prev.other_assets_usd
        if abs(other_assets_delta) >= 0.001:
            components.append(AttributionComponent(
                name="Other Assets MTM",
                type="unrealized",
                usd=other_assets_delta
            ))
        
        liabilities_delta = curr.liabilities_usd - prev.liabilities_usd
        if abs(liabilities_delta) >= 0.001:
            # Liabilities delta инвертирован (увеличение liabilities = уменьшение equity)
            components.append(AttributionComponent(
                name="Liabilities MTM",
                type="unrealized",
                usd=-liabilities_delta  # Инвертируем
            ))
        
        # Сортируем по абсолютной величине
        components.sort(key=lambda c: abs(c.usd), reverse=True)
        
        return components


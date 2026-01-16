"""
Rolling Cost Model - вычисление скользящих медианных затрат из ledger
Заменяет плейсхолдеры в экономических проверках на реальные эмпирические данные
"""
import logging
import time
import statistics
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass
from collections import defaultdict

logger = logging.getLogger("rolling_cost_model")


@dataclass
class CostMetrics:
    """Метрики затрат"""
    dex_swap_cost_per_1k_usd: float  # Стоимость DEX swap на $1000
    hedge_slippage_bps: float  # Slippage на хедже в базисных пунктах (bps)
    hedge_fee_bps: float  # Комиссия хеджа в базисных пунктах (bps)
    gas_cost_usd: float  # Медианная стоимость газа в USD
    sample_count: int  # Количество образцов
    data_source: str  # "empirical" или "fallback"


class RollingCostModel:
    """
    Модель скользящих затрат на основе эмпирических данных из ledger
    
    Вычисляет медианные затраты за последние 7 дней (или минимум N образцов)
    Использует консервативные fallback значения если недостаточно данных
    """
    
    def __init__(
        self,
        ledger_reader: callable,
        window_days: float = 7.0,
        min_samples: int = 20,
        fallback_config: Optional[Dict] = None
    ):
        """
        Args:
            ledger_reader: Функция для чтения entries из ledger
                Должна принимать: (start_ts, end_ts, transaction_types) -> List[LedgerEntry]
            window_days: Окно для расчета (дни)
            min_samples: Минимум образцов для использования эмпирических данных
            fallback_config: Конфиг с fallback значениями
        """
        self.ledger_reader = ledger_reader
        self.window_days = window_days
        self.min_samples = min_samples
        self.fallback_config = fallback_config or {
            "dex_swap_cost_per_1k_usd": 2.0,  # 0.2% на $1000
            "hedge_slippage_bps": 20.0,  # 0.2% = 20 bps
            "hedge_fee_bps": 3.5,  # 0.035% = 3.5 bps
            "gas_cost_usd": 5.0
        }
        
        # Кэш для результатов
        self._cached_metrics: Optional[CostMetrics] = None
        self._cache_timestamp: float = 0.0
        self._cache_ttl_sec: float = 300.0  # 5 минут
    
    def get_cost_metrics(self) -> CostMetrics:
        """
        Получить текущие метрики затрат
        
        Returns:
            CostMetrics с эмпирическими или fallback значениями
        """
        # Проверяем кэш
        current_time = time.time()
        if self._cached_metrics and (current_time - self._cache_timestamp) < self._cache_ttl_sec:
            return self._cached_metrics
        
        # Вычисляем метрики
        metrics = self._calculate_metrics()
        
        # Обновляем кэш
        self._cached_metrics = metrics
        self._cache_timestamp = current_time
        
        return metrics
    
    def _calculate_metrics(self) -> CostMetrics:
        """Вычислить метрики из ledger"""
        try:
            # Временное окно
            end_ts = time.time()
            start_ts = end_ts - (self.window_days * 86400)
            
            # Читаем entries из ledger
            entries = self.ledger_reader(start_ts, end_ts)
            
            if not entries:
                logger.warning(
                    f"[RollingCostModel] Нет entries в ledger за последние {self.window_days} дней, "
                    f"используем fallback значения"
                )
                return self._create_fallback_metrics()
            
            # Группируем по типам транзакций
            gas_costs: List[float] = []
            dex_swap_costs: List[Tuple[float, float]] = []  # (cost_usd, notional_usd)
            hedge_fees: List[Tuple[float, float]] = []  # (fee_usd, notional_usd)
            hedge_slippages: List[Tuple[float, float]] = []  # (slippage_usd, notional_usd)
            
            for entry in entries:
                # GAS_COST
                if entry.transaction_type.value == "gas_cost" and entry.amount_usd < 0:
                    gas_costs.append(abs(entry.amount_usd))
                
                # DEX swap costs (impact + fee + slippage)
                elif entry.transaction_type.value in ["dex_impact_fee_cost", "dex_execution_slippage", "dex_total_swap_loss"]:
                    cost_usd = abs(entry.amount_usd) if entry.amount_usd < 0 else 0.0
                    notional = entry.metadata.get("notional_usd", 0.0) or entry.notional or 0.0
                    if cost_usd > 0 and notional > 0:
                        dex_swap_costs.append((cost_usd, notional))
                
                # HEDGE_TRADE_FEE
                elif entry.transaction_type.value == "hedge_trade_fee":
                    fee_usd = abs(entry.amount_usd) if entry.amount_usd < 0 else 0.0
                    notional = entry.metadata.get("notional_usd", 0.0) or entry.notional or 0.0
                    if fee_usd > 0 and notional > 0:
                        hedge_fees.append((fee_usd, notional))
                
                # HEDGE_EXECUTION_SLIPPAGE
                elif entry.transaction_type.value == "hedge_execution_slippage":
                    slippage_usd = abs(entry.amount_usd) if entry.amount_usd < 0 else 0.0
                    notional = entry.metadata.get("notional_usd", 0.0) or entry.notional or 0.0
                    if slippage_usd > 0 and notional > 0:
                        hedge_slippages.append((slippage_usd, notional))
            
            # Вычисляем метрики
            metrics = CostMetrics(
                dex_swap_cost_per_1k_usd=self._calculate_dex_swap_cost(dex_swap_costs),
                hedge_slippage_bps=self._calculate_hedge_slippage_bps(hedge_slippages),
                hedge_fee_bps=self._calculate_hedge_fee_bps(hedge_fees),
                gas_cost_usd=self._calculate_median_gas_cost(gas_costs),
                sample_count=len(entries),
                data_source="empirical" if self._has_enough_samples(
                    gas_costs, dex_swap_costs, hedge_fees, hedge_slippages
                ) else "fallback"
            )
            
            # Если недостаточно образцов, используем fallback для некоторых метрик
            if metrics.data_source == "fallback":
                logger.warning(
                    f"[RollingCostModel] Недостаточно образцов для эмпирических данных "
                    f"(gas: {len(gas_costs)}, dex: {len(dex_swap_costs)}, "
                    f"hedge_fee: {len(hedge_fees)}, hedge_slip: {len(hedge_slippages)}), "
                    f"используем fallback где необходимо"
                )
                # Заменяем на fallback если недостаточно образцов
                if len(gas_costs) < self.min_samples:
                    metrics.gas_cost_usd = self.fallback_config["gas_cost_usd"]
                if len(dex_swap_costs) < self.min_samples:
                    metrics.dex_swap_cost_per_1k_usd = self.fallback_config["dex_swap_cost_per_1k_usd"]
                if len(hedge_fees) < self.min_samples:
                    metrics.hedge_fee_bps = self.fallback_config["hedge_fee_bps"]
                if len(hedge_slippages) < self.min_samples:
                    metrics.hedge_slippage_bps = self.fallback_config["hedge_slippage_bps"]
            
            logger.debug(
                f"[RollingCostModel] Метрики: "
                f"dex_swap=${metrics.dex_swap_cost_per_1k_usd:.2f}/1k, "
                f"hedge_slip={metrics.hedge_slippage_bps:.1f}bps, "
                f"hedge_fee={metrics.hedge_fee_bps:.1f}bps, "
                f"gas=${metrics.gas_cost_usd:.2f}, "
                f"samples={metrics.sample_count}, source={metrics.data_source}"
            )
            
            return metrics
            
        except Exception as e:
            logger.error(f"[RollingCostModel] Ошибка вычисления метрик: {e}", exc_info=True)
            return self._create_fallback_metrics()
    
    def _calculate_dex_swap_cost(self, swap_costs: List[Tuple[float, float]]) -> float:
        """Вычислить стоимость DEX swap на $1000"""
        if len(swap_costs) < self.min_samples:
            return self.fallback_config["dex_swap_cost_per_1k_usd"]
        
        # Вычисляем cost_per_1k для каждого swap
        costs_per_1k = []
        for cost_usd, notional_usd in swap_costs:
            if notional_usd > 0:
                cost_per_1k = (cost_usd / notional_usd) * 1000.0
                costs_per_1k.append(cost_per_1k)
        
        if not costs_per_1k:
            return self.fallback_config["dex_swap_cost_per_1k_usd"]
        
        # Медиана
        median_cost = statistics.median(costs_per_1k)
        return median_cost
    
    def _calculate_hedge_slippage_bps(self, slippages: List[Tuple[float, float]]) -> float:
        """Вычислить slippage хеджа в базисных пунктах"""
        if len(slippages) < self.min_samples:
            return self.fallback_config["hedge_slippage_bps"]
        
        # Вычисляем slippage в bps для каждого trade
        slippage_bps_list = []
        for slippage_usd, notional_usd in slippages:
            if notional_usd > 0:
                slippage_pct = (slippage_usd / notional_usd) * 100.0
                slippage_bps = slippage_pct * 100.0  # Конвертируем в bps
                slippage_bps_list.append(slippage_bps)
        
        if not slippage_bps_list:
            return self.fallback_config["hedge_slippage_bps"]
        
        # Медиана
        median_slippage_bps = statistics.median(slippage_bps_list)
        return median_slippage_bps
    
    def _calculate_hedge_fee_bps(self, fees: List[Tuple[float, float]]) -> float:
        """Вычислить комиссию хеджа в базисных пунктах"""
        if len(fees) < self.min_samples:
            return self.fallback_config["hedge_fee_bps"]
        
        # Вычисляем fee в bps для каждого trade
        fee_bps_list = []
        for fee_usd, notional_usd in fees:
            if notional_usd > 0:
                fee_pct = (fee_usd / notional_usd) * 100.0
                fee_bps = fee_pct * 100.0  # Конвертируем в bps
                fee_bps_list.append(fee_bps)
        
        if not fee_bps_list:
            return self.fallback_config["hedge_fee_bps"]
        
        # Медиана
        median_fee_bps = statistics.median(fee_bps_list)
        return median_fee_bps
    
    def _calculate_median_gas_cost(self, gas_costs: List[float]) -> float:
        """Вычислить медианную стоимость газа"""
        if len(gas_costs) < self.min_samples:
            return self.fallback_config["gas_cost_usd"]
        
        median_gas = statistics.median(gas_costs)
        return median_gas
    
    def _has_enough_samples(
        self,
        gas_costs: List,
        dex_swap_costs: List,
        hedge_fees: List,
        hedge_slippages: List
    ) -> bool:
        """Проверить, достаточно ли образцов для эмпирических данных"""
        return (
            len(gas_costs) >= self.min_samples or
            len(dex_swap_costs) >= self.min_samples or
            len(hedge_fees) >= self.min_samples or
            len(hedge_slippages) >= self.min_samples
        )
    
    def _create_fallback_metrics(self) -> CostMetrics:
        """Создать метрики с fallback значениями"""
        return CostMetrics(
            dex_swap_cost_per_1k_usd=self.fallback_config["dex_swap_cost_per_1k_usd"],
            hedge_slippage_bps=self.fallback_config["hedge_slippage_bps"],
            hedge_fee_bps=self.fallback_config["hedge_fee_bps"],
            gas_cost_usd=self.fallback_config["gas_cost_usd"],
            sample_count=0,
            data_source="fallback"
        )


"""
Модуль для ежедневного учета балансов и статей доходов/расходов
Позволяет отслеживать динамику прибыльности в реальном времени
"""
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional
from dataclasses import dataclass, field, asdict

logger = logging.getLogger("daily_balance_tracker")


@dataclass
class DailyBalanceRecord:
    """Запись баланса за день"""
    date: str  # YYYY-MM-DD
    start_balance_usd: float = 0.0  # Баланс на начало дня
    end_balance_usd: float = 0.0  # Баланс на конец дня
    
    # ДОХОДЫ
    lp_fees_collected_usd: float = 0.0  # LP комиссии собранные
    funding_revenue_usd: float = 0.0  # Положительный funding (когда получаем)
    
    # РАСХОДЫ
    gas_costs_usd: float = 0.0  # Gas для BSC транзакций
    trading_fees_hyper_usd: float = 0.0  # Комиссии на Hyperliquid
    funding_costs_usd: float = 0.0  # Отрицательный funding (когда платим)
    slippage_costs_usd: float = 0.0  # Проскальзывание при торговле
    impermanent_loss_usd: float = 0.0  # Impermanent Loss за день
    
    # СТАТИСТИКА
    lp_collections_count: int = 0  # Количество сборов fees
    bsc_transactions_count: int = 0  # Количество BSC транзакций
    hyper_trades_count: int = 0  # Количество сделок на Hyperliquid
    lp_rebalances_count: int = 0  # Количество ребалансировок LP
    
    # ДОПОЛНИТЕЛЬНЫЕ МЕТРИКИ
    avg_funding_rate: float = 0.0  # Средний funding rate за день
    max_position_size_aster: float = 0.0  # Максимальный размер позиции
    min_position_size_aster: float = 0.0  # Минимальный размер позиции
    
    # НОВОЕ: Realized vs Unrealized PnL split
    realized_pnl_usd: float = 0.0  # Реализованная прибыль/убыток (fees + funding - costs)
    unrealized_pnl_usd: float = 0.0  # Нереализованная прибыль/убыток (IL + hedge PnL)
    unrealized_il_usd: float = 0.0  # Нереализованный IL
    unrealized_hedge_pnl_usd: float = 0.0  # Нереализованный PnL от хеджа
    
    # ВРЕМЕННЫЕ МЕТКИ
    start_timestamp: float = 0.0
    end_timestamp: float = 0.0
    last_update_timestamp: float = 0.0
    
    @property
    def total_revenue_usd(self) -> float:
        """Общий доход"""
        return self.lp_fees_collected_usd + self.funding_revenue_usd
    
    @property
    def total_costs_usd(self) -> float:
        """Общие расходы"""
        return (self.gas_costs_usd + 
                self.trading_fees_hyper_usd + 
                self.funding_costs_usd + 
                self.slippage_costs_usd + 
                self.impermanent_loss_usd)
    
    @property
    def net_profit_usd(self) -> float:
        """Чистая прибыль (realized + unrealized)"""
        return self.realized_pnl_usd + self.unrealized_pnl_usd
    
    @property
    def total_realized_pnl_usd(self) -> float:
        """Общий realized PnL (fees + funding - costs, без IL)"""
        return self.lp_fees_collected_usd + self.funding_revenue_usd - (
            self.gas_costs_usd + self.trading_fees_hyper_usd + self.funding_costs_usd + self.slippage_costs_usd
        )
    
    @property
    def balance_change_usd(self) -> float:
        """Изменение баланса"""
        return self.end_balance_usd - self.start_balance_usd
    
    @property
    def roi_pct(self) -> float:
        """ROI в процентах"""
        if self.start_balance_usd <= 0:
            return 0.0
        return (self.net_profit_usd / self.start_balance_usd) * 100.0
    
    def to_dict(self) -> Dict[str, Any]:
        """Конвертация в словарь"""
        return {
            "date": self.date,
            "balance": {
                "start_usd": self.start_balance_usd,
                "end_usd": self.end_balance_usd,
                "change_usd": self.balance_change_usd,
            },
            "revenue": {
                "lp_fees_collected_usd": self.lp_fees_collected_usd,
                "funding_revenue_usd": self.funding_revenue_usd,
                "total_usd": self.total_revenue_usd,
            },
            "costs": {
                "gas_costs_usd": self.gas_costs_usd,
                "trading_fees_hyper_usd": self.trading_fees_hyper_usd,
                "funding_costs_usd": self.funding_costs_usd,
                "slippage_costs_usd": self.slippage_costs_usd,
                "impermanent_loss_usd": self.impermanent_loss_usd,
                "total_usd": self.total_costs_usd,
            },
            "profitability": {
                "net_profit_usd": self.net_profit_usd,
                "realized_pnl_usd": self.realized_pnl_usd,
                "unrealized_pnl_usd": self.unrealized_pnl_usd,
                "roi_pct": self.roi_pct,
            },
            "unrealized_breakdown": {
                "il_usd": self.unrealized_il_usd,
                "hedge_pnl_usd": self.unrealized_hedge_pnl_usd,
            },
            "statistics": {
                "lp_collections_count": self.lp_collections_count,
                "bsc_transactions_count": self.bsc_transactions_count,
                "hyper_trades_count": self.hyper_trades_count,
                "lp_rebalances_count": self.lp_rebalances_count,
            },
            "metrics": {
                "avg_funding_rate": self.avg_funding_rate,
                "max_position_size_aster": self.max_position_size_aster,
                "min_position_size_aster": self.min_position_size_aster,
            },
            "timestamps": {
                "start": self.start_timestamp,
                "end": self.end_timestamp,
                "last_update": self.last_update_timestamp,
            }
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'DailyBalanceRecord':
        """Создание объекта из словаря (конвертация из вложенной структуры)"""
        # Извлекаем данные из вложенной структуры
        balance = data.get("balance", {})
        revenue = data.get("revenue", {})
        costs = data.get("costs", {})
        profitability = data.get("profitability", {})
        unrealized_breakdown = data.get("unrealized_breakdown", {})
        statistics = data.get("statistics", {})
        metrics = data.get("metrics", {})
        timestamps = data.get("timestamps", {})
        
        return cls(
            date=data.get("date", ""),
            start_balance_usd=balance.get("start_usd", 0.0),
            end_balance_usd=balance.get("end_usd", 0.0),
            lp_fees_collected_usd=revenue.get("lp_fees_collected_usd", 0.0),
            funding_revenue_usd=revenue.get("funding_revenue_usd", 0.0),
            gas_costs_usd=costs.get("gas_costs_usd", 0.0),
            trading_fees_hyper_usd=costs.get("trading_fees_hyper_usd", 0.0),
            funding_costs_usd=costs.get("funding_costs_usd", 0.0),
            slippage_costs_usd=costs.get("slippage_costs_usd", 0.0),
            impermanent_loss_usd=costs.get("impermanent_loss_usd", 0.0),
            lp_collections_count=statistics.get("lp_collections_count", 0),
            bsc_transactions_count=statistics.get("bsc_transactions_count", 0),
            hyper_trades_count=statistics.get("hyper_trades_count", 0),
            lp_rebalances_count=statistics.get("lp_rebalances_count", 0),
            avg_funding_rate=metrics.get("avg_funding_rate", 0.0),
            max_position_size_aster=metrics.get("max_position_size_aster", 0.0),
            min_position_size_aster=metrics.get("min_position_size_aster", 0.0),
            realized_pnl_usd=profitability.get("realized_pnl_usd", 0.0),
            unrealized_pnl_usd=profitability.get("unrealized_pnl_usd", 0.0),
            unrealized_il_usd=unrealized_breakdown.get("il_usd", 0.0),
            unrealized_hedge_pnl_usd=unrealized_breakdown.get("hedge_pnl_usd", 0.0),
            start_timestamp=timestamps.get("start", 0.0),
            end_timestamp=timestamps.get("end", 0.0),
            last_update_timestamp=timestamps.get("last_update", 0.0),
        )


class DailyBalanceTracker:
    """Трекер ежедневных балансов и статей доходов/расходов"""
    
    def __init__(self, log_file: str = "daily_balance_log.json"):
        """
        Инициализация трекера
        
        Args:
            log_file: Путь к файлу логов (по умолчанию daily_balance_log.json)
        """
        project_root = Path(__file__).parent
        self.log_file = project_root / log_file
        self.records: Dict[str, DailyBalanceRecord] = {}  # date -> record
        
        # Текущий день
        self.current_date: Optional[str] = None
        self.current_record: Optional[DailyBalanceRecord] = None
        
        # КРИТИЧЕСКОЕ: Отслеживание начального funding_total для каждого дня
        # чтобы записывать только изменение, а не накопленное значение
        self._initial_funding_total: Optional[float] = None
        
        # Загружаем существующие записи
        self.load_records()
        
        # Инициализируем текущий день
        self._initialize_current_day()
    
    def load_records(self):
        """Загрузить записи из файла"""
        try:
            if self.log_file.exists():
                with open(self.log_file, 'r') as f:
                    data = json.load(f)
                    for date_str, record_dict in data.items():
                        try:
                            # Пробуем загрузить через from_dict (для вложенной структуры)
                            self.records[date_str] = DailyBalanceRecord.from_dict(record_dict)
                        except Exception as e1:
                            try:
                                # Fallback: пробуем напрямую (для плоской структуры)
                                self.records[date_str] = DailyBalanceRecord(**record_dict)
                            except Exception as e2:
                                logger.warning(f"[DailyTracker] Не удалось загрузить запись {date_str}: {e1}, {e2}")
                logger.info(f"[DailyTracker] Загружено {len(self.records)} записей из {self.log_file}")
        except Exception as e:
            logger.warning(f"[DailyTracker] Ошибка загрузки записей: {e}, создаем новый файл")
    
    def save_records(self):
        """Сохранить записи в файл"""
        try:
            data = {date: record.to_dict() for date, record in self.records.items()}
            with open(self.log_file, 'w') as f:
                json.dump(data, f, indent=2)
            logger.debug(f"[DailyTracker] Сохранено {len(self.records)} записей в {self.log_file}")
        except Exception as e:
            logger.error(f"[DailyTracker] Ошибка сохранения записей: {e}", exc_info=True)
    
    def _initialize_current_day(self):
        """Инициализировать запись для текущего дня"""
        current_date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        
        if self.current_date != current_date_str:
            # Сохраняем предыдущий день
            if self.current_record:
                self.records[self.current_date] = self.current_record
                self.save_records()
            
            # Создаем новый день
            self.current_date = current_date_str
            
            if current_date_str in self.records:
                # Продолжаем существующий день
                self.current_record = self.records[current_date_str]
                logger.debug(f"[DailyTracker] Продолжаем день {current_date_str}")
            else:
                # Новый день
                self.current_record = DailyBalanceRecord(
                    date=current_date_str,
                    start_timestamp=time.time(),
                    last_update_timestamp=time.time()
                )
                logger.info(f"[DailyTracker] Инициализирован новый день: {current_date_str}")
            
            # Сбрасываем начальное funding_total для нового дня
            self._initial_funding_total = None
    
    def update_unrealized_pnl(
        self,
        unrealized_il_usd: float,
        unrealized_hedge_pnl_usd: float
    ):
        """
        НОВОЕ: Обновить unrealized PnL (IL + hedge PnL)
        
        Args:
            unrealized_il_usd: Нереализованный IL в USDC
            unrealized_hedge_pnl_usd: Нереализованный PnL от хеджа в USDC
        """
        self._initialize_current_day()
        
        if self.current_record:
            self.current_record.unrealized_il_usd = unrealized_il_usd
            self.current_record.unrealized_hedge_pnl_usd = unrealized_hedge_pnl_usd
            self.current_record.unrealized_pnl_usd = unrealized_il_usd + unrealized_hedge_pnl_usd
            
            # Обновляем impermanent_loss_usd (это тоже unrealized, но оставляем для совместимости)
            self.current_record.impermanent_loss_usd = unrealized_il_usd
            
            self.current_record.last_update_timestamp = time.time()
            
            logger.debug(
                f"[DailyTracker] Unrealized PnL обновлен: IL=${unrealized_il_usd:.2f}, "
                f"Hedge PnL=${unrealized_hedge_pnl_usd:.2f}, Total=${self.current_record.unrealized_pnl_usd:.2f}"
            )
    
    def update_realized_pnl(self):
        """
        НОВОЕ: Обновить realized PnL на основе собранных fees и funding
        (вызывается автоматически при сохранении записи)
        """
        self._initialize_current_day()
        
        if self.current_record:
            # Realized PnL = fees + funding - costs (без IL, т.к. IL - это unrealized)
            self.current_record.realized_pnl_usd = (
                self.current_record.lp_fees_collected_usd +
                self.current_record.funding_revenue_usd -
                self.current_record.gas_costs_usd -
                self.current_record.trading_fees_hyper_usd -
                self.current_record.funding_costs_usd -
                self.current_record.slippage_costs_usd
            )
    
    def record_lp_fees_collected(self, fees_usd: float, aster_fees: float = 0.0, usdt_fees: float = 0.0) -> None:
        """Запись собранных LP комиссий (REALIZED)"""
        self._initialize_current_day()
        
        if self.current_record and fees_usd > 0:
            self.current_record.lp_fees_collected_usd += fees_usd
            self.current_record.lp_collections_count += 1
            self.current_record.last_update_timestamp = time.time()
            self.update_realized_pnl()
            
            logger.info(f"[DailyTracker] LP fees: +${fees_usd:.2f} (realized)")
    
    def record_funding(self, funding_usd: float, funding_rate_8h: float = 0.0) -> None:
        """
        Запись funding (REALIZED)
        
        Args:
            funding_usd: Изменение funding (положительное = получаем, отрицательное = платим)
            funding_rate_8h: Funding rate за 8 часов
        """
        self._initialize_current_day()
        
        if self.current_record:
            # Инициализация начального funding для нового дня
            if self._initial_funding_total is None:
                # Предполагаем, что funding_usd - это накопленное значение
                # В первый раз записываем как 0, а потом отслеживаем изменения
                self._initial_funding_total = funding_usd
                logger.debug(f"[DailyTracker] Инициализирован начальный funding: ${funding_usd:.2f}")
                return
            
            # Рассчитываем изменение funding с начала дня
            funding_change = funding_usd - self._initial_funding_total
            
            if funding_change > 0:
                self.current_record.funding_revenue_usd += funding_change
            else:
                self.current_record.funding_costs_usd += abs(funding_change)
            
            # Обновляем средний funding rate
            if funding_rate_8h != 0:
                if self.current_record.avg_funding_rate == 0:
                    self.current_record.avg_funding_rate = funding_rate_8h
                else:
                    # Среднее значение
                    self.current_record.avg_funding_rate = (
                        (self.current_record.avg_funding_rate + funding_rate_8h) / 2.0
                    )
            
            self.current_record.last_update_timestamp = time.time()
            self.update_realized_pnl()
            
            logger.debug(
                f"[DailyTracker] Funding: ${funding_change:.2f} "
                f"(revenue: ${self.current_record.funding_revenue_usd:.2f}, "
                f"costs: ${self.current_record.funding_costs_usd:.2f}, realized)"
            )
    
    def record_gas_cost(self, gas_cost_usd: float) -> None:
        """Запись затрат на gas (REALIZED cost)"""
        self._initialize_current_day()
        
        if self.current_record:
            self.current_record.gas_costs_usd += gas_cost_usd
            self.current_record.bsc_transactions_count += 1
            self.current_record.last_update_timestamp = time.time()
            self.update_realized_pnl()
            
            logger.debug(f"[DailyTracker] Gas cost: -${gas_cost_usd:.2f} (realized cost)")
    
    def record_trading_fee(self, fee_usd: float) -> None:
        """Запись комиссии за торговлю на Hyperliquid (REALIZED cost)"""
        self._initialize_current_day()
        
        if self.current_record:
            self.current_record.trading_fees_hyper_usd += fee_usd
            self.current_record.hyper_trades_count += 1
            self.current_record.last_update_timestamp = time.time()
            self.update_realized_pnl()
            
            logger.debug(f"[DailyTracker] Trading fee: -${fee_usd:.2f} (realized cost)")
    
    def record_slippage_cost(self, slippage_usd: float) -> None:
        """Запись проскальзывания (REALIZED cost)"""
        self._initialize_current_day()
        
        if self.current_record:
            self.current_record.slippage_costs_usd += slippage_usd
            self.current_record.last_update_timestamp = time.time()
            self.update_realized_pnl()
            
            logger.debug(f"[DailyTracker] Slippage: -${slippage_usd:.2f} (realized cost)")
    
    def record_impermanent_loss(self, il_usd: float) -> None:
        """
        Запись Impermanent Loss (UNREALIZED)
        Теперь это часть unrealized_pnl_usd
        """
        self._initialize_current_day()
        
        if self.current_record:
            self.current_record.impermanent_loss_usd = il_usd
            self.current_record.unrealized_il_usd = il_usd
            # unrealized_pnl будет обновлен через update_unrealized_pnl
            self.current_record.last_update_timestamp = time.time()
            
            logger.debug(f"[DailyTracker] IL: -${il_usd:.2f} (unrealized)")
    
    def record_lp_rebalance(self) -> None:
        """Запись ребалансировки LP"""
        self._initialize_current_day()
        
        if self.current_record:
            self.current_record.lp_rebalances_count += 1
            self.current_record.last_update_timestamp = time.time()
    
    def update_balance(self, balance_usd: float) -> None:
        """Обновление баланса"""
        self._initialize_current_day()
        
        if self.current_record:
            if self.current_record.start_balance_usd == 0:
                self.current_record.start_balance_usd = balance_usd
                logger.info(f"[DailyTracker] Баланс на начало дня: ${balance_usd:.2f}")
            
            self.current_record.end_balance_usd = balance_usd
            self.current_record.last_update_timestamp = time.time()
            
            logger.debug(f"[DailyTracker] Баланс на конец дня: ${balance_usd:.2f}")
    
    def update_position_size(self, size_aster: float) -> None:
        """Обновление размера позиции"""
        self._initialize_current_day()
        
        if self.current_record:
            if self.current_record.max_position_size_aster == 0 or size_aster > self.current_record.max_position_size_aster:
                self.current_record.max_position_size_aster = size_aster
            
            if self.current_record.min_position_size_aster == 0 or size_aster < self.current_record.min_position_size_aster:
                self.current_record.min_position_size_aster = size_aster
    
    def get_today_record(self) -> Optional[DailyBalanceRecord]:
        """Получить запись за сегодня"""
        self._initialize_current_day()
        return self.current_record
    
    def get_all_records(self) -> Dict[str, DailyBalanceRecord]:
        """Получить все записи"""
        # Сохраняем текущий день перед возвратом
        if self.current_record:
            self.records[self.current_date] = self.current_record
            self.save_records()
        
        return self.records.copy()

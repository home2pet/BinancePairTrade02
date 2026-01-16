"""
Metrics Ledger: Хранение временных рядов метрик для Walk-Forward evaluation

Записывает метрики по времени (почасово/подневно) для каждого кандидата,
чтобы Walk-Forward evaluator мог использовать реальные исторические данные
вместо proxy formulas.
"""

import json
import logging
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional
from dataclasses import dataclass, asdict

logger = logging.getLogger("metrics_ledger")


@dataclass
class MetricsLedgerRecord:
    """Запись метрик за временной интервал (час или день)"""
    timestamp_utc: str  # ISO8601 string
    candidate_id: str  # pool_address или другой ID
    # Метрики
    fees_usd: float = 0.0
    il_usd: float = 0.0  # Impermanent Loss (отрицательное значение = потеря)
    hedge_pnl_usd: float = 0.0  # PnL от хеджа
    funding_usd: float = 0.0  # Funding fees (положительное = получаем, отрицательное = платим)
    gas_slippage_usd: float = 0.0  # Gas + slippage costs
    rebalance_cost_usd: float = 0.0  # Стоимость ребалансировки
    rebalance_count: int = 0  # Количество ребалансировок
    net_pnl_usd: float = 0.0  # Чистый PnL = fees + funding + hedge_pnl - il - costs
    capital_usd: float = 0.0  # Капитал на конец периода
    
    def to_dict(self) -> Dict[str, Any]:
        """Сериализация в словарь для JSON"""
        return asdict(self)
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'MetricsLedgerRecord':
        """Десериализация из словаря"""
        return cls(**data)


class MetricsLedger:
    """
    Ledger для хранения метрик по времени.
    
    Использует JSONL формат (одна запись на строку) для эффективной append-only записи.
    """
    
    def __init__(self, ledger_path: Optional[Path] = None):
        """
        Инициализация ledger.
        
        Args:
            ledger_path: Путь к файлу ledger (JSONL). Если None, использует default.
        """
        if ledger_path is None:
            from config import get_research_dir
            ledger_dir = get_research_dir() / "ledger"
            ledger_dir.mkdir(parents=True, exist_ok=True)
            ledger_path = ledger_dir / "metrics_ledger.jsonl"
        
        self.ledger_path = Path(ledger_path)
        self.ledger_path.parent.mkdir(parents=True, exist_ok=True)
        # КРИТИЧЕСКОЕ: Гарантируем существование файла
        self.ledger_path.touch(exist_ok=True)
        
        logger.info(f"[MetricsLedger] Инициализирован: {self.ledger_path}")
    
    def write_record(self, record: MetricsLedgerRecord) -> None:
        """
        Записать запись в ledger (append-only).
        
        Args:
            record: Запись метрик
        """
        try:
            record_dict = record.to_dict()
            json_line = json.dumps(record_dict, ensure_ascii=False, default=str)
            
            with open(self.ledger_path, 'a', encoding='utf-8') as f:
                f.write(json_line + '\n')
            
            logger.debug(
                f"[MetricsLedger] Записана запись: candidate={record.candidate_id}, "
                f"timestamp={record.timestamp_utc}, net_pnl={record.net_pnl_usd:.2f} USD"
            )
            
        except Exception as e:
            logger.error(f"[MetricsLedger] Ошибка записи в ledger: {e}", exc_info=True)
    
    def write_records(self, records: List[MetricsLedgerRecord]) -> None:
        """Записать несколько записей за раз"""
        try:
            with open(self.ledger_path, 'a', encoding='utf-8') as f:
                for record in records:
                    record_dict = record.to_dict()
                    json_line = json.dumps(record_dict, ensure_ascii=False, default=str)
                    f.write(json_line + '\n')
            
            logger.debug(f"[MetricsLedger] Записано {len(records)} записей")
            
        except Exception as e:
            logger.error(f"[MetricsLedger] Ошибка записи записей: {e}", exc_info=True)
    
    def load_records(
        self,
        candidate_id: Optional[str] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None
    ) -> List[MetricsLedgerRecord]:
        """
        Загрузить записи из ledger с фильтрацией.
        
        Args:
            candidate_id: Фильтр по candidate_id (если None, загружает все)
            start_time: Начальное время (включительно)
            end_time: Конечное время (включительно)
        
        Returns:
            Список записей, отсортированных по времени
        """
        records = []
        
        if not self.ledger_path.exists():
            logger.debug(f"[MetricsLedger] Ledger файл не найден: {self.ledger_path}")
            return records
        
        try:
            with open(self.ledger_path, 'r', encoding='utf-8') as f:
                for line_num, line in enumerate(f, 1):
                    line = line.strip()
                    if not line:
                        continue
                    
                    try:
                        data = json.loads(line)
                        record = MetricsLedgerRecord.from_dict(data)
                        
                        # Фильтры
                        if candidate_id and record.candidate_id != candidate_id:
                            continue
                        
                        record_time = datetime.fromisoformat(
                            record.timestamp_utc.replace('Z', '+00:00')
                        )
                        
                        if start_time and record_time < start_time:
                            continue
                        
                        if end_time and record_time > end_time:
                            continue
                        
                        records.append(record)
                        
                    except (json.JSONDecodeError, KeyError, ValueError) as e:
                        logger.warning(
                            f"[MetricsLedger] Ошибка парсинга строки {line_num}: {e}"
                        )
                        continue
            
            # Сортируем по времени
            records.sort(key=lambda r: r.timestamp_utc)
            
            logger.debug(
                f"[MetricsLedger] Загружено {len(records)} записей "
                f"(candidate={candidate_id}, start={start_time}, end={end_time})"
            )
            
        except Exception as e:
            logger.error(f"[MetricsLedger] Ошибка загрузки ledger: {e}", exc_info=True)
        
        return records
    
    def aggregate_window_metrics(
        self,
        records: List[MetricsLedgerRecord]
    ) -> Dict[str, Any]:
        """
        Агрегирует метрики по окну записей.
        
        Args:
            records: Список записей для агрегации
        
        Returns:
            Словарь с агрегированными метриками
        """
        if not records:
            return {
                "net_pnl": 0.0,
                "max_drawdown": 0.0,
                "costs_total": 0.0,
                "churn": 0,
                "edge_median": 0.0
            }
        
        net_pnls = [r.net_pnl_usd for r in records]
        costs_total = sum(
            r.gas_slippage_usd + r.rebalance_cost_usd for r in records
        )
        churn = sum(r.rebalance_count for r in records)
        
        # Простой расчет drawdown (максимальная просадка от пика)
        max_drawdown = 0.0
        if net_pnls:
            peak = net_pnls[0]
            for pnl in net_pnls:
                if pnl > peak:
                    peak = pnl
                drawdown = peak - pnl
                if drawdown > max_drawdown:
                    max_drawdown = drawdown
        
        # Edge median (простой proxy - нормализованный net_pnl)
        capital_avg = sum(r.capital_usd for r in records) / len(records) if records else 1.0
        edge_values = [
            (r.net_pnl_usd / max(capital_avg, 1.0)) * 100  # В процентах
            for r in records
        ]
        import statistics
        edge_median = statistics.median(edge_values) if edge_values else 0.0
        
        return {
            "net_pnl": sum(net_pnls),
            "max_drawdown": max_drawdown,
            "costs_total": costs_total,
            "churn": churn,
            "edge_median": edge_median,
            "records_count": len(records)
        }



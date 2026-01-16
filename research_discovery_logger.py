"""
Discovery Logger: Логирование неторгуемых возможностей для Research-side анализа

Реализует append-only JSONL лог для записи всех кандидатов, найденных Optimizer,
включая те, которые не могут быть исполнены из-за инфраструктурных ограничений.
"""

import json
import logging
import os
import time
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Optional, Dict, Any, List

logger = logging.getLogger("discovery_logger")


class UntradeableReason(Enum):
    """Причины неторгуемости кандидата"""
    TRADEABLE = ""  # Пустая строка если торгуемый
    NOT_ENABLED_CHAIN = "NOT_ENABLED_CHAIN"
    NO_CAPITAL_ON_CHAIN = "NO_CAPITAL_ON_CHAIN"
    NO_HEDGE_INSTRUMENT = "NO_HEDGE_INSTRUMENT"
    NO_LP_POOL_ACCESS = "NO_LP_POOL_ACCESS"
    BRIDGE_NOT_SUPPORTED = "BRIDGE_NOT_SUPPORTED"
    VENUE_DISABLED = "VENUE_DISABLED"


@dataclass
class EstimatedCosts:
    """Оцененные затраты на кандидата"""
    gas_cost: float = 0.0
    slippage_cost: float = 0.0
    funding_cost: float = 0.0
    rebalance_cost: float = 0.0


@dataclass
class DiscoveryRecord:
    """Запись об открытии кандидата"""
    timestamp_utc: str  # ISO8601 string
    run_id: str  # Unique ID for optimizer run
    chain: str
    lp_venue: str
    pool_id: str  # pool_address
    pair: str  # e.g., "ASTER/USDT"
    hedge_venue: str  # e.g., "Hyperliquid"
    hedge_instrument: str  # symbol/id
    tradeable: bool
    untradeable_reason: str  # Empty if tradeable, enum value otherwise
    expected_edge: float
    edge_score_norm: float
    expected_net_pnl: float  # Same units as other optimizer outputs
    horizon_hours: int
    confidence: float
    rank_global: int  # Rank among all candidates in this run
    regime: str = ""  # Optional
    rank_in_chain: int = 0  # Optional
    estimated_costs: Dict[str, float] = None  # gas_cost, slippage_cost, funding_cost, rebalance_cost
    profile_id: Optional[str] = None
    oos_report_path: Optional[str] = None
    
    # Walk-forward robustness метрики (опционально, для обратной совместимости)
    lookback_days: Optional[int] = None
    windows_count: Optional[int] = None
    robust_score: Optional[float] = None
    stability_score: Optional[float] = None
    median_oos_net_pnl: Optional[float] = None
    max_oos_drawdown: Optional[float] = None
    
    def __post_init__(self):
        if self.estimated_costs is None:
            self.estimated_costs = {
                "gas_cost": 0.0,
                "slippage_cost": 0.0,
                "funding_cost": 0.0,
                "rebalance_cost": 0.0
            }
    
    def to_dict(self) -> Dict[str, Any]:
        """Конвертировать в словарь для JSON"""
        data = asdict(self)
        return data


class DiscoveryLogger:
    """
    Логгер для записи открытий кандидатов в append-only JSONL файл.
    """
    
    def __init__(self, log_path: str = "research/discovery_log.jsonl"):
        """
        Инициализировать логгер.
        
        Args:
            log_path: Путь к JSONL файлу лога
        """
        self.log_path = Path(log_path)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        logger.info(f"[DiscoveryLogger] Инициализирован, log_path: {self.log_path}")
    
    @staticmethod
    def make_run_id() -> str:
        """Генерировать уникальный ID для запуска оптимизатора"""
        return f"run_{int(time.time())}_{uuid.uuid4().hex[:8]}"
    
    @staticmethod
    def now_utc_iso() -> str:
        """Получить текущее время в формате ISO8601 UTC"""
        return datetime.now(timezone.utc).isoformat()
    
    def log(self, record: DiscoveryRecord) -> None:
        """
        Записать запись в лог (append-only).
        
        Args:
            record: DiscoveryRecord для записи
        """
        try:
            # Конвертируем в словарь
            data = record.to_dict()
            
            # Сериализуем в JSON строку
            json_line = json.dumps(data, ensure_ascii=False)
            
            # Append-only запись
            with open(self.log_path, 'a', encoding='utf-8') as f:
                f.write(json_line + '\n')
            
            logger.debug(f"[DiscoveryLogger] Записана запись: chain={record.chain}, pair={record.pair}, tradeable={record.tradeable}, rank={record.rank_global}")
        except Exception as e:
            logger.error(f"[DiscoveryLogger] Ошибка записи записи: {e}", exc_info=True)
    
    def log_many(self, records: List[DiscoveryRecord]) -> None:
        """
        Записать несколько записей в лог.
        
        Args:
            records: Список DiscoveryRecord для записи
        """
        try:
            json_lines = []
            for record in records:
                data = record.to_dict()
                json_line = json.dumps(data, ensure_ascii=False)
                json_lines.append(json_line)
            
            # Append-only запись всех строк
            with open(self.log_path, 'a', encoding='utf-8') as f:
                for line in json_lines:
                    f.write(line + '\n')
            
            logger.info(f"[DiscoveryLogger] Записано {len(records)} записей в лог")
        except Exception as e:
            logger.error(f"[DiscoveryLogger] Ошибка записи записей: {e}", exc_info=True)
    
    def determine_untradeable_reason(
        self,
        chain: str,
        enabled_chains: List[str],
        has_hedge_instrument: bool,
        has_capital_on_chain: Optional[bool] = None,
        enabled_hedge_venues: Optional[List[str]] = None
    ) -> tuple[bool, str]:
        """
        Определить, торгуем ли кандидат и причину, если нет.
        
        Args:
            chain: Цепь кандидата (может быть Chain enum или string)
            enabled_chains: Список включенных цепей (может содержать Chain enum или strings)
            has_hedge_instrument: Есть ли hedge инструмент
            has_capital_on_chain: Есть ли капитал на цепи (None = проверить через enabled_chains)
            enabled_hedge_venues: Список включенных hedge venues (опционально)
        
        Returns:
            (tradeable: bool, untradeable_reason: str)
        """
        # Нормализуем chain и enabled_chains к строкам
        chain_str = chain.value if hasattr(chain, 'value') else str(chain)
        enabled_chains_str = [
            c.value if hasattr(c, 'value') else str(c)
            for c in enabled_chains
        ]
        
        # Проверка 1: Цепь включена
        if chain_str not in enabled_chains_str:
            return False, UntradeableReason.NOT_ENABLED_CHAIN.value
        
        # Проверка 2: Капитал на цепи
        if has_capital_on_chain is None:
            # По умолчанию: включенная цепь = есть капитал
            has_capital = chain_str in enabled_chains_str
        else:
            has_capital = has_capital_on_chain
        
        if not has_capital:
            return False, UntradeableReason.NO_CAPITAL_ON_CHAIN.value
        
        # Проверка 3: Hedge инструмент доступен
        if not has_hedge_instrument:
            return False, UntradeableReason.NO_HEDGE_INSTRUMENT.value
        
        # Все проверки пройдены - торгуем
        return True, UntradeableReason.TRADEABLE.value


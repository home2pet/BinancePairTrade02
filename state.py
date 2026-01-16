"""
Управление состоянием торгового бота
"""
from dataclasses import dataclass, field, asdict
from typing import Optional, Dict, Any, List
import time
import logging

logger = logging.getLogger("state")

@dataclass
class TradingState:
    """Состояние торгового бота"""
    # Позиции
    short_position: float = 0.0  # Текущая короткая позиция (отрицательное значение для шорта)
    entry_price: float = 0.0     # Средняя цена входа
    total_equity: float = 0.0    # Общая стоимость портфеля
    
    # Временные метки
    last_trade_time: float = 0.0
    last_rebalance_time: float = 0.0
    last_price_update: float = 0.0
    
    # Статистика
    total_trades: int = 0
    winning_trades: int = 0
    losing_trades: int = 0
    total_pnl: float = 0.0
    
    # Текущие данные
    current_pool_price: Optional[float] = None
    current_hyper_price: Optional[float] = None
    current_spread_pct: float = 0.0
    
    # LP позиция
    lp_position_id: Optional[int] = None
    lp_aster_exposure: float = 0.0
    lp_value_usd: float = 0.0
    
    # Кэш данных
    cached_balances: Dict[str, float] = field(default_factory=dict)
    cached_positions: Dict[str, Any] = field(default_factory=dict)
    
    # Накопление маленьких дельт для минимального размера ордера
    accumulated_delta: float = 0.0  # Накопленная дельта в ASTER
    accumulated_delta_usd: float = 0.0  # Накопленная дельта в USD
    
    # НОВОЕ: Метрики прибыльности
    total_fees_collected: float = 0.0  # Всего собрано LP комиссий
    total_funding_received: float = 0.0  # Всего получено/уплачено funding
    impermanent_loss: float = 0.0  # Текущий IL
    net_profit: float = 0.0  # Чистая прибыль (fees + funding - IL)
    
    # НОВОЕ: IL и Gamma tracking (для новой архитектуры)
    il_metrics: Optional[Dict[str, Any]] = None  # Метрики IL из il_tracker
    gamma_metrics: Optional[Dict[str, Any]] = None  # Метрики Gamma из gamma_tracker
    market_regime: str = "ranging"  # Режим рынка: "trending", "ranging", "volatile"
    risk_cost_usd: float = 0.0  # Стоимость риска из risk_cost_engine
    last_decision: Optional[Dict[str, Any]] = None  # Последнее решение decision_engine
    
    # STEP 1: Profit-First Sizing Context
    profit_first_capital_multiplier: float = 1.0  # FSM capital multiplier
    profit_first_allocation_multiplier: float = 1.0  # Allocation multiplier from AllocationEngine
    profit_first_drawdown_throttle: float = 1.0  # Drawdown throttle factor
    profit_first_final_multiplier: float = 1.0  # Final multiplier = capital * allocation * throttle
    profit_first_allocations: Optional[List[Any]] = None  # Аллокации капитала из AllocationEngine
    
    # Anti-Churn Candidate Switching
    last_switch_timestamp: Optional[float] = None  # Время последнего переключения кандидата (Unix timestamp)
    current_candidate_id: Optional[str] = None  # ID текущего кандидата (pool_address)
    candidate_best_since_timestamp: Optional[float] = None  # Время, когда текущий кандидат стал лучшим (Unix timestamp)
    consecutive_best_counter: int = 0  # Счетчик последовательных циклов, когда кандидат остается лучшим
    migration_context: Optional[Dict[str, Any]] = None  # Контекст миграции (from_candidate_id, to_candidate_id, stage, stage_start_timestamp)
    
    # Optimizer Job Queue Tracking
    last_optimizer_run_timestamp: Optional[float] = None  # Время последнего запуска оптимизатора (Unix timestamp)
    last_optimizer_run_id: Optional[str] = None  # ID последнего запуска оптимизатора (job_id)
    last_optimizer_result: Optional[str] = None  # Результат последнего запуска: "improved" | "not_improved" | "failed"
    consecutive_no_improve_runs: int = 0  # Счетчик последовательных запусков без улучшения
    last_regime: Optional[str] = None  # Последний режим рынка
    regime_changed_timestamp: Optional[float] = None  # Время последнего изменения режима
    safe_mode_entries_24h: int = 0  # Количество входов в safe_mode за последние 24 часа
    edge_below_exit_hours: float = 0.0  # Часы, когда edge_score < exit_threshold
    universe_empty_triggered_timestamp: Optional[float] = None  # Время последнего срабатывания universe_empty триггера
    seen_universe_ids: Optional[List[str]] = None  # Список ID пулов/инструментов, которые уже видели
    new_universe_elements: Optional[Dict[str, float]] = None  # Новые элементы universe: element_id -> first_seen_timestamp
    
    # BOOTSTRAP MODE (First-Run Safety)
    bootstrap_active: bool = False  # Активен ли bootstrap режим
    bootstrap_started_ts: Optional[float] = None  # Время начала bootstrap режима
    bootstrap_last_status_log_ts: Optional[float] = None  # Время последнего логирования статуса bootstrap
    bootstrap_exited_ts: Optional[float] = None  # Время выхода из bootstrap (если был)
    
    def update_price_data(self, pool_price: float, hyper_price: float):
        """Обновление ценовых данных"""
        self.current_pool_price = pool_price
        self.current_hyper_price = hyper_price
        self.last_price_update = time.time()
        
        if pool_price and hyper_price:
            self.current_spread_pct = abs(hyper_price - pool_price) / pool_price * 100
    
    def record_trade(self, size: float, price: float, pnl: float = 0):
        """Запись сделки"""
        self.total_trades += 1
        self.total_pnl += pnl
        
        if pnl > 0:
            self.winning_trades += 1
        elif pnl < 0:
            self.losing_trades += 1
            
        self.last_trade_time = time.time()
    
    def update_position(self, new_size: float, new_price: float):
        """Обновление позиции"""
        # Для шортов: negative size
        if self.short_position != 0 and new_size != 0:
            # Пересчитываем среднюю цену
            total_size = abs(self.short_position) + abs(new_size)
            self.entry_price = (
                abs(self.short_position) * self.entry_price + 
                abs(new_size) * new_price
            ) / total_size if total_size > 0 else 0
        
        self.short_position = -abs(new_size) if new_size < 0 else new_size
    
    def get_stats(self) -> Dict[str, Any]:
        """Получение статистики"""
        win_rate = (self.winning_trades / self.total_trades * 100) if self.total_trades > 0 else 0
        
        return {
            "total_trades": self.total_trades,
            "winning_trades": self.winning_trades,
            "losing_trades": self.losing_trades,
            "win_rate": win_rate,
            "total_pnl": self.total_pnl,
            "short_position": self.short_position,
            "entry_price": self.entry_price,
            "current_equity": self.total_equity,
            "lp_aster_exposure": self.lp_aster_exposure,
            "lp_value_usd": self.lp_value_usd,
            "current_spread_pct": self.current_spread_pct,
            # НОВОЕ: Метрики прибыльности
            "total_fees_collected": self.total_fees_collected,
            "total_funding_received": self.total_funding_received,
            "impermanent_loss": self.impermanent_loss,
            "net_profit": self.net_profit
        }
    
    def reset(self):
        """Сброс состояния"""
        self.short_position = 0.0
        self.entry_price = 0.0
        self.total_trades = 0
        self.winning_trades = 0
        self.losing_trades = 0
        self.total_pnl = 0.0
        self.lp_aster_exposure = 0.0
        self.lp_value_usd = 0.0
    
    def to_dict(self) -> Dict[str, Any]:
        """
        Сериализация TradingState в словарь для сохранения.
        
        Включает все поля, включая profit-first и anti-churn state.
        """
        try:
            state_dict = asdict(self)
            # Убеждаемся, что все поля присутствуют (для обратной совместимости)
            return state_dict
        except Exception as e:
            logger.error(f"[TradingState] Ошибка сериализации: {e}", exc_info=True)
            raise
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'TradingState':
        """
        Десериализация TradingState из словаря с безопасными значениями по умолчанию.
        
        Поддерживает обратную совместимость: если поля отсутствуют (старые снапшоты),
        устанавливаются безопасные значения по умолчанию.
        """
        try:
            # Безопасные значения по умолчанию для старых снапшотов
            defaults = {
                # Profit-First Sizing (PHASE 1)
                'profit_first_capital_multiplier': 1.0,
                'profit_first_allocation_multiplier': 1.0,
                'profit_first_drawdown_throttle': 1.0,
                'profit_first_final_multiplier': 1.0,
                'profit_first_allocations': None,
                
                # Anti-Churn Switching (PHASE 1)
                'last_switch_timestamp': None,
                'current_candidate_id': None,
                'candidate_best_since_timestamp': None,
                'consecutive_best_counter': 0,
                'migration_context': None,
                
                # Optimizer Job Queue Tracking
                'last_optimizer_run_timestamp': None,
                'last_optimizer_run_id': None,
                'last_optimizer_result': None,
                'consecutive_no_improve_runs': 0,
                'last_regime': None,
                'regime_changed_timestamp': None,
                'safe_mode_entries_24h': 0,
                'edge_below_exit_hours': 0.0,
                'universe_empty_triggered_timestamp': None,
                'seen_universe_ids': None,
                'new_universe_elements': None,
                
                # Legacy fields
                'il_metrics': None,
                'gamma_metrics': None,
                'market_regime': 'ranging',
                'risk_cost_usd': 0.0,
                'last_decision': None,
                'cached_balances': {},
                'cached_positions': {},
                'current_pool_price': None,
                'current_hyper_price': None,
            }
            
            # Объединяем defaults с загруженными данными
            merged_data = {**defaults, **data}
            
            # Создаем экземпляр TradingState
            state = cls(**merged_data)
            
            logger.info(
                f"[TradingState] Восстановлено состояние: "
                f"profit_first_final_multiplier={state.profit_first_final_multiplier:.3f}, "
                f"last_switch_timestamp={state.last_switch_timestamp}, "
                f"consecutive_best_counter={state.consecutive_best_counter}, "
                f"migration_stage={state.migration_context.get('stage') if state.migration_context else None}"
            )
            
            return state
            
        except Exception as e:
            logger.error(f"[TradingState] Ошибка десериализации: {e}", exc_info=True)
            # Возвращаем пустое состояние при ошибке
            return cls()
"""
Risk Manager - Полная версия
Комплексное управление рисками для торгового бота
"""
import logging
import time
import math
import statistics
from typing import Dict, List, Optional, Tuple, Any, Deque
from dataclasses import dataclass, asdict, field
from datetime import datetime, timedelta
from collections import deque, defaultdict
from enum import Enum
import json

logger = logging.getLogger("risk_manager")

class RiskLevel(Enum):
    """Уровни риска"""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    EXTREME = "extreme"

class TradingState(Enum):
    """Состояние торговли"""
    ACTIVE = "active"
    PAUSED = "paused"
    STOPPED = "stopped"
    EMERGENCY = "emergency"


class RiskMode(Enum):
    """Режимы риск-менеджмента (для новой архитектуры)"""
    NORMAL = "normal"  # Нормальный режим - все операции разрешены
    DEFENSIVE = "defensive"  # Защитный режим - только reduce-only и partial rebalance
    HALT = "halt"  # Остановка - только risk bleed, никаких новых позиций

class PositionType(Enum):
    """Тип позиции"""
    LONG = "long"
    SHORT = "short"
    HEDGE = "hedge"

@dataclass
class RiskConfig:
    """Конфигурация риск-менеджмента"""
    # Базовые лимиты
    max_daily_loss_pct: float = 5.0
    max_position_size_pct: float = 20.0
    max_capital_usage_pct: float = 70.0
    
    # Стоп-лосс и тейк-профит
    stop_loss_pct: float = 3.0
    trailing_stop_pct: float = 2.0
    take_profit_pct: float = 5.0
    
    # Серии сделок
    max_consecutive_losses: int = 3
    max_daily_trades: int = 50
    cooldown_after_loss_sec: int = 300
    
    # Волатильность
    volatility_lookback: int = 50
    volatility_threshold_high: float = 0.05
    volatility_threshold_extreme: float = 0.10
    
    # Другие параметры
    min_position_value_usd: float = 1.0
    max_drawdown_pct: float = 15.0
    margin_call_threshold: float = 0.85
    
    # DCA параметры
    dca_enabled: bool = True
    dca_levels: int = 3
    dca_step_pct: float = 0.02
    dca_position_size_pct: float = 0.3
    
    # Хеджирование
    hedge_ratio_max: float = 1.0
    hedge_rebalance_threshold_pct: float = 10.0
    
    # ОПТИМИЗАЦИЯ: LP-специфичные лимиты для контроля IL и gamma
    max_il_per_position_pct: float = 0.08  # 8% max IL на позицию
    max_daily_rebalance_cost_usd: float = 20.0  # $20/день на ребалансы
    max_gamma_exposure: float = 0.15  # Максимальная gamma (normalized)
    
    # LP range ограничения
    min_lp_range_width_pct: float = 0.07  # 7% минимум
    max_lp_range_width_pct: float = 0.20  # 20% максимум
    
    # Out-of-range лимиты
    max_out_of_range_time_pct: float = 0.30  # Max 30% времени вне диапазона
    rebalance_range_threshold_pct: float = 0.03  # Ребаланс если <3% до края
    
    # Мониторинг
    health_check_interval: int = 60
    risk_check_interval: int = 10

@dataclass
class PositionRisk:
    """Риски позиции"""
    position_id: str
    position_type: PositionType
    size: float
    entry_price: float
    current_price: float
    stop_loss_price: float
    take_profit_price: float
    trailing_stop_price: float
    unrealized_pnl_pct: float
    risk_reward_ratio: float
    margin_ratio: float
    liquidation_price: float
    volatility_adjustment: float
    
    def to_dict(self) -> Dict:
        return asdict(self)

@dataclass
class TradeRecord:
    """Запись о сделке"""
    trade_id: str
    timestamp: float
    symbol: str
    side: str
    size: float
    entry_price: float
    exit_price: float
    pnl: float
    pnl_pct: float
    fees: float
    position_type: PositionType
    risk_level: RiskLevel
    
    def to_dict(self) -> Dict:
        return asdict(self)

@dataclass
class RiskMetrics:
    """Метрики риска"""
    sharpe_ratio: float
    sortino_ratio: float
    max_drawdown_pct: float
    win_rate: float
    avg_win: float
    avg_loss: float
    profit_factor: float
    recovery_factor: float
    ulcer_index: float
    calmar_ratio: float
    
    def to_dict(self) -> Dict:
        return asdict(self)

@dataclass
class RiskAlert:
    """Алерт риска"""
    alert_id: str
    timestamp: float
    level: str
    category: str
    message: str
    data: Dict
    acknowledged: bool = False
    
    def to_dict(self) -> Dict:
        return asdict(self)

@dataclass
class GammaMetrics:
    """Метрики gamma exposure для LP позиции"""
    gamma_normalized: float  # 0-1, где 1 = максимальный gamma (очень узкий диапазон)
    delta_sensitivity_pct: float  # % изменения дельты на 1% движения цены
    estimated_il_at_5pct_move: float  # Расчётный IL при 5% движении
    estimated_il_at_10pct_move: float  # Расчётный IL при 10% движении
    range_width_pct: float  # Текущая ширина диапазона
    distance_to_lower_edge_pct: float  # Расстояние до нижней границы
    distance_to_upper_edge_pct: float  # Расстояние до верхней границы
    time_in_range_pct_24h: float  # % времени in-range за 24h
    
    def to_dict(self) -> Dict:
        return asdict(self)

class CircuitBreaker:
    """Автоматический выключатель цепи"""
    
    def __init__(self, max_errors: int = 5, reset_timeout: int = 300):
        self.max_errors = max_errors
        self.reset_timeout = reset_timeout
        self.error_count = 0
        self.last_error_time = 0
        self.tripped = False
        self.trip_reason = ""
        
    def record_error(self, error_msg: str = ""):
        """Запись ошибки"""
        self.error_count += 1
        self.last_error_time = time.time()
        
        if self.error_count >= self.max_errors:
            self.tripped = True
            self.trip_reason = error_msg or f"Достигнут лимит ошибок: {self.error_count}"
            logger.critical(f"[CircuitBreaker] Сработал! Причина: {self.trip_reason}")
    
    def record_success(self):
        """Запись успешной операции"""
        if self.error_count > 0:
            self.error_count = max(0, self.error_count - 1)
    
    def should_allow(self) -> Tuple[bool, str]:
        """Проверка разрешения на операцию"""
        if self.tripped:
            if time.time() - self.last_error_time > self.reset_timeout:
                self.reset()
                return True, ""
            return False, f"CircuitBreaker сработал: {self.trip_reason}"
        return True, ""
    
    def reset(self):
        """Сброс"""
        self.error_count = 0
        self.tripped = False
        self.trip_reason = ""
        logger.info("[CircuitBreaker] Сброшен")

class VolatilityManager:
    """Менеджер волатильности"""
    
    def __init__(self, lookback_period: int = 50):
        self.lookback_period = lookback_period
        self.price_history: Deque[float] = deque(maxlen=lookback_period)
        self.returns_history: Deque[float] = deque(maxlen=lookback_period - 1)
        self.volatility_history: Deque[float] = deque(maxlen=lookback_period)
        
    def update_price(self, price: float):
        """Обновление цены"""
        if len(self.price_history) > 0:
            prev_price = self.price_history[-1]
            if prev_price > 0:
                returns = (price - prev_price) / prev_price
                self.returns_history.append(returns)
        
        self.price_history.append(price)
        
        # Рассчитываем волатильность
        if len(self.returns_history) >= 2:
            volatility = statistics.stdev(self.returns_history) if len(self.returns_history) > 1 else 0
            self.volatility_history.append(volatility)
    
    def get_current_volatility(self) -> float:
        """Получение текущей волатильности"""
        if not self.volatility_history:
            return 0.0
        return self.volatility_history[-1]
    
    def get_volatility_level(self) -> RiskLevel:
        """Определение уровня волатильности"""
        volatility = self.get_current_volatility()
        
        if volatility > 0.10:
            return RiskLevel.EXTREME
        elif volatility > 0.05:
            return RiskLevel.HIGH
        elif volatility > 0.02:
            return RiskLevel.MEDIUM
        else:
            return RiskLevel.LOW
    
    def get_position_size_adjustment(self, base_size: float) -> float:
        """Корректировка размера позиции на основе волатильности"""
        volatility = self.get_current_volatility()
        
        if volatility > 0.10:  # Экстремальная волатильность
            return base_size * 0.3
        elif volatility > 0.05:  # Высокая волатильность
            return base_size * 0.5
        elif volatility > 0.02:  # Средняя волатильность
            return base_size * 0.8
        else:  # Низкая волатильность
            return base_size * 1.2
    
    def get_stats(self) -> Dict:
        """Статистика волатильности"""
        if not self.volatility_history:
            return {}
        
        return {
            "current_volatility": self.get_current_volatility(),
            "avg_volatility": statistics.mean(self.volatility_history) if self.volatility_history else 0,
            "max_volatility": max(self.volatility_history) if self.volatility_history else 0,
            "volatility_level": self.get_volatility_level().value,
            "samples": len(self.volatility_history)
        }

class DrawdownMonitor:
    """Монитор просадки"""
    
    def __init__(self, max_drawdown_pct: float = 15.0):
        self.max_drawdown_pct = max_drawdown_pct
        self.equity_history: Deque[float] = deque(maxlen=1000)
        self.peak_equity = 0.0
        self.current_drawdown_pct = 0.0
        self.max_observed_drawdown_pct = 0.0
        self.drawdown_start_time = 0.0
        self.in_drawdown = False
        
    def update_equity(self, equity: float):
        """Обновление капитала"""
        self.equity_history.append(equity)
        
        # Обновляем пик
        if equity > self.peak_equity:
            self.peak_equity = equity
            self.in_drawdown = False
            self.drawdown_start_time = 0.0
        else:
            # Рассчитываем просадку
            if self.peak_equity > 0:
                drawdown_pct = (self.peak_equity - equity) / self.peak_equity * 100
                self.current_drawdown_pct = drawdown_pct
                
                if drawdown_pct > self.max_observed_drawdown_pct:
                    self.max_observed_drawdown_pct = drawdown_pct
                
                if drawdown_pct > 1.0 and not self.in_drawdown:  # Начало просадки
                    self.in_drawdown = True
                    self.drawdown_start_time = time.time()
        
        # Проверяем максимальную просадку
        if self.current_drawdown_pct > self.max_drawdown_pct:
            logger.warning(f"[DrawdownMonitor] Превышена максимальная просадка: "
                          f"{self.current_drawdown_pct:.2f}% > {self.max_drawdown_pct}%")
    
    def should_stop_trading(self) -> Tuple[bool, str]:
        """Следует ли остановить торговлю из-за просадки"""
        if self.current_drawdown_pct > self.max_drawdown_pct:
            return True, f"Просадка {self.current_drawdown_pct:.2f}% превышает лимит {self.max_drawdown_pct}%"
        
        # Дополнительная логика: длительная просадка
        if self.in_drawdown and self.drawdown_start_time > 0:
            drawdown_duration = time.time() - self.drawdown_start_time
            if drawdown_duration > 3600 and self.current_drawdown_pct > 5.0:  # 1 час при просадке >5%
                return True, f"Длительная просадка: {self.current_drawdown_pct:.2f}% в течение {drawdown_duration/60:.0f} минут"
        
        return False, ""
    
    def get_stats(self) -> Dict:
        """Статистика просадки"""
        return {
            "current_drawdown_pct": self.current_drawdown_pct,
            "max_observed_drawdown_pct": self.max_observed_drawdown_pct,
            "peak_equity": self.peak_equity,
            "in_drawdown": self.in_drawdown,
            "drawdown_duration_sec": time.time() - self.drawdown_start_time if self.in_drawdown else 0,
            "equity_samples": len(self.equity_history)
        }

class PositionSizer:
    """Расчет размера позиции"""
    
    def __init__(self, config: RiskConfig):
        self.config = config
        
    def calculate_position_size(
        self,
        capital: float,
        entry_price: float,
        stop_loss_price: float,
        risk_per_trade_pct: float = 1.0
    ) -> float:
        """
        Расчет размера позиции на основе риска
        
        Формула: Position Size = (Capital * Risk%) / (Entry - Stop Loss)
        """
        try:
            # Рассчитываем риск в деньгах
            risk_amount = capital * (risk_per_trade_pct / 100)
            
            # Рассчитываем риск на единицу
            risk_per_unit = abs(entry_price - stop_loss_price)
            
            if risk_per_unit <= 0:
                logger.warning(f"[PositionSizer] Нулевой или отрицательный риск на единицу: {risk_per_unit}")
                return 0.0
            
            # Размер позиции
            position_size = risk_amount / risk_per_unit
            
            # Проверяем максимальный размер позиции
            max_position_size = capital * (self.config.max_position_size_pct / 100) / entry_price
            position_size = min(position_size, max_position_size)
            
            # Проверяем минимальный размер
            position_value = position_size * entry_price
            if position_value < self.config.min_position_value_usd:
                return 0.0
            
            logger.debug(f"[PositionSizer] Размер позиции: {position_size:.4f}, "
                        f"риск: ${risk_amount:.2f}, риск/единицу: ${risk_per_unit:.4f}")
            
            return position_size
            
        except Exception as e:
            logger.error(f"[PositionSizer] Ошибка расчета размера позиции: {e}")
            return 0.0
    
    def calculate_hedge_size(
        self,
        lp_exposure: float,
        current_position: float,
        hedge_ratio: float = 1.0,
        max_hedge_ratio: float = 1.0
    ) -> float:
        """
        Расчет размера хеджа
        
        Args:
            lp_exposure: Экспозиция LP позиции
            current_position: Текущая фьючерсная позиция
            hedge_ratio: Желаемый коэффициент хеджирования
            max_hedge_ratio: Максимальный коэффициент хеджирования
        """
        try:
            # Ограничиваем коэффициент хеджирования
            actual_hedge_ratio = min(hedge_ratio, max_hedge_ratio)
            
            # Рассчитываем целевой хедж
            target_hedge = lp_exposure * actual_hedge_ratio
            
            # Рассчитываем дельту
            hedge_delta = target_hedge - current_position
            
            # Применяем минимальный порог
            min_hedge_size = 0.1  # Минимальный размер хеджа
            if abs(hedge_delta) < min_hedge_size:
                return 0.0
            
            return hedge_delta
            
        except Exception as e:
            logger.error(f"[PositionSizer] Ошибка расчета размера хеджа: {e}")
            return 0.0

class GammaRiskManager:
    """Управление gamma risk и IL для LP позиций"""
    
    def __init__(self, risk_config: RiskConfig):
        self.config = risk_config
    
    def calculate_gamma_metrics(
        self,
        tick_lower: int,
        tick_upper: int,
        current_tick: int,
        liquidity: int,
        price_history_24h: List[float],
        token0_decimals: int = 18,
        token1_decimals: int = 18
    ) -> GammaMetrics:
        """Рассчитывает метрики gamma exposure"""
        
        # 1. Range width
        price_lower = (1.0001 ** tick_lower) * (10 ** (token1_decimals - token0_decimals))
        price_upper = (1.0001 ** tick_upper) * (10 ** (token1_decimals - token0_decimals))
        current_price = (1.0001 ** current_tick) * (10 ** (token1_decimals - token0_decimals))
        
        if current_price <= 0:
            current_price = (price_lower + price_upper) / 2.0
        
        range_width_pct = (price_upper - price_lower) / current_price if current_price > 0 else 0.0
        
        # 2. Normalized gamma (inverse of range width)
        # Узкий диапазон = высокий gamma
        gamma_normalized = min(1.0, 0.10 / max(range_width_pct, 0.01))
        
        # 3. Delta sensitivity (сколько % дельта меняется на 1% цены)
        # Для V3: delta change ≈ liquidity / (price² × range_width)
        delta_sensitivity = 1.0 / (max(range_width_pct, 0.01) ** 2)
        
        # 4. Estimated IL (упрощённая формула)
        def estimate_il(price_change_pct: float) -> float:
            if abs(price_change_pct) > range_width_pct / 2:
                # Out of range scenario
                il = abs(price_change_pct) * 0.5  # Приблизительно
            else:
                # In range scenario (convexity loss)
                il = (price_change_pct ** 2) / (2 * max(range_width_pct, 0.01))
            return min(il, 0.50)  # Cap at 50%
        
        il_at_5pct = estimate_il(0.05)
        il_at_10pct = estimate_il(0.10)
        
        # 5. Distance to edges
        distance_lower = (current_price - price_lower) / current_price if current_price > 0 else 0.0
        distance_upper = (price_upper - current_price) / current_price if current_price > 0 else 0.0
        
        # 6. Time in range (за последние 24h)
        time_in_range = 0.0
        if price_history_24h and len(price_history_24h) >= 2:
            in_range_count = sum(
                1 for p in price_history_24h 
                if price_lower <= p <= price_upper
            )
            time_in_range = in_range_count / len(price_history_24h)
        else:
            # Fallback: предполагаем, что цена в диапазоне, если она между границами
            if price_lower <= current_price <= price_upper:
                time_in_range = 1.0
        
        return GammaMetrics(
            gamma_normalized=gamma_normalized,
            delta_sensitivity_pct=delta_sensitivity,
            estimated_il_at_5pct_move=il_at_5pct,
            estimated_il_at_10pct_move=il_at_10pct,
            range_width_pct=range_width_pct,
            distance_to_lower_edge_pct=distance_lower,
            distance_to_upper_edge_pct=distance_upper,
            time_in_range_pct_24h=time_in_range
        )
    
    def check_gamma_risk_limits(self, metrics: GammaMetrics) -> Tuple[bool, List[str]]:
        """
        Проверяет соблюдение gamma/IL лимитов
        Returns: (is_within_limits, violations)
        """
        violations = []
        
        # 1. Gamma exposure
        if metrics.gamma_normalized > self.config.max_gamma_exposure:
            violations.append(
                f"Gamma {metrics.gamma_normalized:.2f} > limit {self.config.max_gamma_exposure}"
            )
        
        # 2. Range width
        if metrics.range_width_pct < self.config.min_lp_range_width_pct:
            violations.append(
                f"Range {metrics.range_width_pct:.1%} < min {self.config.min_lp_range_width_pct:.1%}"
            )
        
        # 3. Projected IL
        if metrics.estimated_il_at_10pct_move > self.config.max_il_per_position_pct:
            violations.append(
                f"Projected IL@10% {metrics.estimated_il_at_10pct_move:.1%} > limit {self.config.max_il_per_position_pct:.1%}"
            )
        
        # 4. Out of range time
        min_in_range_pct = 1.0 - self.config.max_out_of_range_time_pct
        if metrics.time_in_range_pct_24h < min_in_range_pct:
            violations.append(
                f"In-range time {metrics.time_in_range_pct_24h:.1%} < min {min_in_range_pct:.1%}"
            )
        
        # 5. Edge proximity
        min_distance = min(
            metrics.distance_to_lower_edge_pct,
            metrics.distance_to_upper_edge_pct
        )
        if min_distance < self.config.rebalance_range_threshold_pct:
            violations.append(
                f"Too close to range edge: {min_distance:.1%} < {self.config.rebalance_range_threshold_pct:.1%}"
            )
        
        return len(violations) == 0, violations

class DCAStrategy:
    """Стратегия усреднения (DCA)"""
    
    def __init__(self, config: RiskConfig):
        self.config = config
        self.dca_levels: Dict[float, Dict] = {}  # price -> level info
        self.active_positions: List[Dict] = []
        
    def setup_dca_levels(self, base_price: float, base_size: float) -> List[Dict]:
        """Настройка уровней DCA"""
        self.dca_levels.clear()
        
        levels = []
        for i in range(self.config.dca_levels):
            level_price = base_price * (1 - (i + 1) * self.config.dca_step_pct)
            level_size = base_size * self.config.dca_position_size_pct * (i + 1)
            
            level_info = {
                "level": i + 1,
                "price": level_price,
                "size": level_size,
                "triggered": False,
                "trigger_time": 0
            }
            
            self.dca_levels[level_price] = level_info
            levels.append(level_info)
            
            logger.info(f"[DCA] Уровень {i + 1}: цена={level_price:.4f}, размер={level_size:.4f}")
        
        return levels
    
    def check_dca_levels(self, current_price: float) -> Optional[Dict]:
        """Проверка срабатывания уровней DCA"""
        for price, level_info in sorted(self.dca_levels.items()):
            if not level_info["triggered"] and current_price <= price:
                level_info["triggered"] = True
                level_info["trigger_time"] = time.time()
                
                logger.info(f"[DCA] Сработал уровень {level_info['level']}: "
                           f"цена={current_price:.4f} <= {price:.4f}")
                
                return level_info
        
        return None
    
    def reset_dca_levels(self):
        """Сброс уровней DCA"""
        self.dca_levels.clear()
        logger.info("[DCA] Уровни сброшены")

class RiskManager:
    """Главный класс риск-менеджера"""
    
    def __init__(self, config: RiskConfig):
        self.config = config
        self.state = TradingState.ACTIVE
        self.risk_mode = RiskMode.NORMAL  # НОВОЕ: Режим риск-менеджмента
        
        # Компоненты
        self.circuit_breaker = CircuitBreaker(max_errors=5, reset_timeout=300)
        self.volatility_manager = VolatilityManager(lookback_period=config.volatility_lookback)
        self.drawdown_monitor = DrawdownMonitor(max_drawdown_pct=config.max_drawdown_pct)
        self.position_sizer = PositionSizer(config)
        self.dca_strategy = DCAStrategy(config)
        self.gamma_risk_manager = GammaRiskManager(config)  # ОПТИМИЗАЦИЯ: Gamma risk management
        
        # Торговая статистика
        self.daily_pnl = 0.0
        self.weekly_pnl = 0.0
        self.monthly_pnl = 0.0
        self.total_pnl = 0.0
        
        self.daily_trades = 0
        self.weekly_trades = 0
        self.monthly_trades = 0
        self.total_trades = 0
        
        self.consecutive_losses = 0
        self.consecutive_wins = 0
        
        self.winning_trades = 0
        self.losing_trades = 0
        
        self.trade_history: List[TradeRecord] = []
        self.risk_alerts: List[RiskAlert] = []
        
        # Временные метки
        self.daily_reset_time = self._get_next_daily_reset()
        self.weekly_reset_time = self._get_next_weekly_reset()
        self.monthly_reset_time = self._get_next_monthly_reset()
        self.last_trade_time = 0
        self.last_risk_check = 0
        
        # Активные позиции
        self.active_positions: Dict[str, PositionRisk] = {}
        
        logger.info("[RiskManager] Инициализирован")
    
    def _get_next_daily_reset(self) -> float:
        """Время следующего ежедневного сброса"""
        now = datetime.now()
        tomorrow = now + timedelta(days=1)
        reset_time = datetime(tomorrow.year, tomorrow.month, tomorrow.day, 0, 0, 0)
        return reset_time.timestamp()
    
    def _get_next_weekly_reset(self) -> float:
        """Время следующего еженедельного сброса"""
        now = datetime.now()
        days_until_monday = (7 - now.weekday()) % 7
        next_monday = now + timedelta(days=days_until_monday)
        reset_time = datetime(next_monday.year, next_monday.month, next_monday.day, 0, 0, 0)
        return reset_time.timestamp()
    
    def _get_next_monthly_reset(self) -> float:
        """Время следующего ежемесячного сброса"""
        now = datetime.now()
        if now.month == 12:
            next_month = datetime(now.year + 1, 1, 1, 0, 0, 0)
        else:
            next_month = datetime(now.year, now.month + 1, 1, 0, 0, 0)
        return next_month.timestamp()
    
    def _reset_daily_stats(self):
        """Сброс ежедневной статистики"""
        self.daily_pnl = 0.0
        self.daily_trades = 0
        self.daily_reset_time = self._get_next_daily_reset()
        logger.info("[RiskManager] Ежедневная статистика сброшена")
    
    def _reset_weekly_stats(self):
        """Сброс еженедельной статистики"""
        self.weekly_pnl = 0.0
        self.weekly_trades = 0
        self.weekly_reset_time = self._get_next_weekly_reset()
        logger.info("[RiskManager] Еженедельная статистика сброшена")
    
    def _reset_monthly_stats(self):
        """Сброс ежемесячной статистики"""
        self.monthly_pnl = 0.0
        self.monthly_trades = 0
        self.monthly_reset_time = self._get_next_monthly_reset()
        logger.info("[RiskManager] Ежемесячная статистика сброшена")
    
    def _check_resets(self):
        """Проверка необходимости сброса статистики"""
        current_time = time.time()
        
        if current_time >= self.daily_reset_time:
            self._reset_daily_stats()
        
        if current_time >= self.weekly_reset_time:
            self._reset_weekly_stats()
        
        if current_time >= self.monthly_reset_time:
            self._reset_monthly_stats()
    
    def update_price(self, symbol: str, price: float):
        """Обновление цены для всех компонентов"""
        self.volatility_manager.update_price(price)
        
        # Обновляем активные позиции
        for position_id, position_risk in self.active_positions.items():
            if symbol in position_id:  # Упрощенная проверка
                position_risk.current_price = price
                position_risk.unrealized_pnl_pct = (
                    (price - position_risk.entry_price) / position_risk.entry_price * 100
                    if position_risk.entry_price > 0 else 0
                )
    
    def update_equity(self, equity: float):
        """Обновление капитала"""
        self.drawdown_monitor.update_equity(equity)
        self._check_resets()
    
    def can_trade(self, equity: float, position_value: float = 0.0, is_closing_position: bool = False) -> Tuple[bool, str]:
        """
        Проверка разрешения на торговлю
        
        Args:
            equity: Текущий капитал
            position_value: Текущая стоимость позиции
            is_closing_position: True если закрываем позицию (уменьшаем использование капитала)
        
        Returns:
            (разрешено, причина)
        """
        # Проверяем circuit breaker
        allowed, reason = self.circuit_breaker.should_allow()
        if not allowed:
            return False, reason
        
        # Проверяем состояние
        if self.state == TradingState.EMERGENCY:
            return False, "Экстренная остановка"
        elif self.state == TradingState.STOPPED:
            return False, "Торговля остановлена"
        elif self.state == TradingState.PAUSED:
            return False, "Торговля приостановлена"
        
        # НОВОЕ: Проверка режима риск-менеджмента
        if self.risk_mode == RiskMode.HALT:
            # HALT режим: только risk bleed, никаких новых позиций
            if not is_closing_position:
                return False, "HALT режим: только закрытие позиций"
        elif self.risk_mode == RiskMode.DEFENSIVE:
            # DEFENSIVE режим: только reduce-only и partial rebalance
            if not is_closing_position and position_value == 0.0:
                return False, "DEFENSIVE режим: запрещено открытие новых позиций"
        
        # Проверяем ежедневный лимит убытков
        if equity > 0 and self.daily_pnl < 0:
            daily_loss_pct = abs(self.daily_pnl) / equity * 100
            if daily_loss_pct >= self.config.max_daily_loss_pct:
                return False, f"Достигнут дневной лимит убытков: {daily_loss_pct:.1f}%"
        
        # Проверяем просадку
        should_stop, dd_reason = self.drawdown_monitor.should_stop_trading()
        if should_stop:
            return False, dd_reason
        
        # Проверяем дневной лимит сделок
        if self.daily_trades >= self.config.max_daily_trades:
            return False, f"Достигнут дневной лимит сделок: {self.daily_trades}"
        
        # Проверяем серию убытков
        if self.consecutive_losses >= self.config.max_consecutive_losses:
            cooldown_time = time.time() - self.last_trade_time
            if cooldown_time < self.config.cooldown_after_loss_sec:
                remaining = self.config.cooldown_after_loss_sec - cooldown_time
                return False, f"Кулдаун после серии убытков: {int(remaining)}с осталось"
        
        # УДАЛЕНО: Проверка использования капитала удалена по запросу пользователя
        # Теперь ребалансировка не блокируется из-за превышения лимита использования капитала
        
        # Проверяем волатильность
        volatility_level = self.volatility_manager.get_volatility_level()
        if volatility_level == RiskLevel.EXTREME:
            return False, "Экстремальная волатильность"
        
        return True, ""
    
    def record_trade(
        self,
        trade_id: str,
        symbol: str,
        side: str,
        size: float,
        entry_price: float,
        exit_price: float,
        pnl: float,
        fees: float,
        position_type: PositionType
    ):
        """Запись сделки"""
        try:
            current_time = time.time()
            
            # Рассчитываем PnL в процентах
            pnl_pct = (pnl / (size * entry_price)) * 100 if size * entry_price > 0 else 0
            
            # Определяем уровень риска
            volatility = self.volatility_manager.get_current_volatility()
            if volatility > 0.10:
                risk_level = RiskLevel.EXTREME
            elif volatility > 0.05:
                risk_level = RiskLevel.HIGH
            elif volatility > 0.02:
                risk_level = RiskLevel.MEDIUM
            else:
                risk_level = RiskLevel.LOW
            
            # Создаем запись
            trade_record = TradeRecord(
                trade_id=trade_id,
                timestamp=current_time,
                symbol=symbol,
                side=side,
                size=size,
                entry_price=entry_price,
                exit_price=exit_price,
                pnl=pnl,
                pnl_pct=pnl_pct,
                fees=fees,
                position_type=position_type,
                risk_level=risk_level
            )
            
            # Обновляем статистику
            self.total_trades += 1
            self.daily_trades += 1
            self.weekly_trades += 1
            self.monthly_trades += 1
            
            self.total_pnl += pnl
            self.daily_pnl += pnl
            self.weekly_pnl += pnl
            self.monthly_pnl += pnl
            
            if pnl > 0:
                self.winning_trades += 1
                self.consecutive_wins += 1
                self.consecutive_losses = 0
            else:
                self.losing_trades += 1
                self.consecutive_losses += 1
                self.consecutive_wins = 0
            
            # Обновляем временные метки
            self.last_trade_time = current_time
            
            # Добавляем в историю
            self.trade_history.append(trade_record)
            
            # Ограничиваем размер истории
            if len(self.trade_history) > 1000:
                self.trade_history = self.trade_history[-1000:]
            
            # Circuit breaker
            if pnl < 0:
                self.circuit_breaker.record_error(f"Убыточная сделка: -${abs(pnl):.2f}")
            else:
                self.circuit_breaker.record_success()
            
            logger.info(f"[RiskManager] Сделка записана: {symbol} {side} "
                       f"{size:.4f} @ {entry_price:.4f}, PnL: ${pnl:.2f} ({pnl_pct:.2f}%)")
            
        except Exception as e:
            logger.error(f"[RiskManager] Ошибка записи сделки: {e}")
    
    def calculate_position_risk(
        self,
        position_id: str,
        position_type: PositionType,
        size: float,
        entry_price: float,
        current_price: float,
        margin_ratio: float = 0.1,
        liquidation_price: float = 0.0
    ) -> PositionRisk:
        """Расчет рисков позиции"""
        try:
            # Рассчитываем цены стоп-лосс и тейк-профит
            if position_type == PositionType.LONG:
                stop_loss_price = entry_price * (1 - self.config.stop_loss_pct / 100)
                take_profit_price = entry_price * (1 + self.config.take_profit_pct / 100)
                trailing_stop_price = current_price * (1 - self.config.trailing_stop_pct / 100)
            elif position_type == PositionType.SHORT:
                stop_loss_price = entry_price * (1 + self.config.stop_loss_pct / 100)
                take_profit_price = entry_price * (1 - self.config.take_profit_pct / 100)
                trailing_stop_price = current_price * (1 + self.config.trailing_stop_pct / 100)
            else:  # HEDGE
                stop_loss_price = entry_price * (1 - self.config.stop_loss_pct / 200)  # Половина для хеджа
                take_profit_price = entry_price * (1 + self.config.take_profit_pct / 200)
                trailing_stop_price = current_price * (1 - self.config.trailing_stop_pct / 200)
            
            # Рассчитываем unrealized PnL
            if position_type == PositionType.LONG:
                unrealized_pnl_pct = (current_price - entry_price) / entry_price * 100
            elif position_type == PositionType.SHORT:
                unrealized_pnl_pct = (entry_price - current_price) / entry_price * 100
            else:
                unrealized_pnl_pct = 0
            
            # Рассчитываем риск-ривард
            risk_amount = abs(entry_price - stop_loss_price) * size
            reward_amount = abs(take_profit_price - entry_price) * size
            risk_reward_ratio = reward_amount / risk_amount if risk_amount > 0 else 0
            
            # Корректировка на волатильность
            volatility_adjustment = self.volatility_manager.get_position_size_adjustment(1.0)
            
            position_risk = PositionRisk(
                position_id=position_id,
                position_type=position_type,
                size=size,
                entry_price=entry_price,
                current_price=current_price,
                stop_loss_price=stop_loss_price,
                take_profit_price=take_profit_price,
                trailing_stop_price=trailing_stop_price,
                unrealized_pnl_pct=unrealized_pnl_pct,
                risk_reward_ratio=risk_reward_ratio,
                margin_ratio=margin_ratio,
                liquidation_price=liquidation_price,
                volatility_adjustment=volatility_adjustment
            )
            
            # Сохраняем позицию
            self.active_positions[position_id] = position_risk
            
            return position_risk
            
        except Exception as e:
            logger.error(f"[RiskManager] Ошибка расчета рисков позиции: {e}")
            raise
    
    def check_position_risk(self, position_id: str) -> Optional[RiskAlert]:
        """Проверка рисков конкретной позиции"""
        if position_id not in self.active_positions:
            return None
        
        position = self.active_positions[position_id]
        current_time = time.time()
        
        # Проверяем стоп-лосс
        if (position.position_type == PositionType.LONG and 
            position.current_price <= position.stop_loss_price):
            return RiskAlert(
                alert_id=f"stop_loss_{position_id}",
                timestamp=current_time,
                level="high",
                category="stop_loss",
                message=f"Стоп-лосс сработал для позиции {position_id}",
                data=position.to_dict()
            )
        
        # Проверяем тейк-профит
        if (position.position_type == PositionType.LONG and 
            position.current_price >= position.take_profit_price):
            return RiskAlert(
                alert_id=f"take_profit_{position_id}",
                timestamp=current_time,
                level="medium",
                category="take_profit",
                message=f"Тейк-профит сработал для позиции {position_id}",
                data=position.to_dict()
            )
        
        # Проверяем трейлинг-стоп
        if (position.position_type == PositionType.LONG and 
            position.current_price <= position.trailing_stop_price):
            return RiskAlert(
                alert_id=f"trailing_stop_{position_id}",
                timestamp=current_time,
                level="high",
                category="trailing_stop",
                message=f"Трейлинг-стоп сработал для позиции {position_id}",
                data=position.to_dict()
            )
        
        # Проверяем риск ликвидации
        if position.liquidation_price > 0:
            if (position.position_type == PositionType.LONG and 
                position.current_price <= position.liquidation_price * 1.05):  # 5% запас
                return RiskAlert(
                    alert_id=f"liquidation_warning_{position_id}",
                    timestamp=current_time,
                    level="extreme",
                    category="liquidation",
                    message=f"Риск ликвидации для позиции {position_id}",
                    data=position.to_dict()
                )
        
        # Проверяем margin ratio
        if position.margin_ratio > self.config.margin_call_threshold:
            return RiskAlert(
                alert_id=f"margin_warning_{position_id}",
                timestamp=current_time,
                level="high",
                category="margin",
                message=f"Высокий margin ratio для позиции {position_id}: {position.margin_ratio:.2f}",
                data=position.to_dict()
            )
        
        return None
    
    def check_system_risk(self) -> List[RiskAlert]:
        """Проверка системных рисков"""
        alerts = []
        current_time = time.time()
        
        # Проверяем волатильность
        volatility_level = self.volatility_manager.get_volatility_level()
        if volatility_level == RiskLevel.HIGH:
            alerts.append(RiskAlert(
                alert_id=f"high_volatility_{int(current_time)}",
                timestamp=current_time,
                level="high",
                category="volatility",
                message="Высокая волатильность рынка",
                data=self.volatility_manager.get_stats()
            ))
        elif volatility_level == RiskLevel.EXTREME:
            alerts.append(RiskAlert(
                alert_id=f"extreme_volatility_{int(current_time)}",
                timestamp=current_time,
                level="extreme",
                category="volatility",
                message="Экстремальная волатильность рынка",
                data=self.volatility_manager.get_stats()
            ))
        
        # Проверяем просадку
        dd_stats = self.drawdown_monitor.get_stats()
        if dd_stats["current_drawdown_pct"] > 5.0:
            alerts.append(RiskAlert(
                alert_id=f"drawdown_warning_{int(current_time)}",
                timestamp=current_time,
                level="medium",
                category="drawdown",
                message=f"Текущая просадка: {dd_stats['current_drawdown_pct']:.2f}%",
                data=dd_stats
            ))
        
        # Проверяем серию убытков
        if self.consecutive_losses >= 2:
            alerts.append(RiskAlert(
                alert_id=f"consecutive_losses_{int(current_time)}",
                timestamp=current_time,
                level="medium",
                category="performance",
                message=f"Серия убыточных сделок: {self.consecutive_losses}",
                data={
                    "consecutive_losses": self.consecutive_losses,
                    "cooldown_remaining": max(0, self.config.cooldown_after_loss_sec - 
                                              (current_time - self.last_trade_time))
                }
            ))
        
        # Проверяем лимит сделок
        if self.daily_trades >= self.config.max_daily_trades * 0.8:  # 80% от лимита
            alerts.append(RiskAlert(
                alert_id=f"daily_trades_warning_{int(current_time)}",
                timestamp=current_time,
                level="low",
                category="limits",
                message=f"Близко к дневному лимиту сделок: {self.daily_trades}/{self.config.max_daily_trades}",
                data={"daily_trades": self.daily_trades, "limit": self.config.max_daily_trades}
            ))
        
        return alerts
    
    def calculate_risk_metrics(self) -> RiskMetrics:
        """Расчет метрик риска"""
        try:
            if len(self.trade_history) < 2:
                return RiskMetrics(
                    sharpe_ratio=0.0,
                    sortino_ratio=0.0,
                    max_drawdown_pct=0.0,
                    win_rate=0.0,
                    avg_win=0.0,
                    avg_loss=0.0,
                    profit_factor=0.0,
                    recovery_factor=0.0,
                    ulcer_index=0.0,
                    calmar_ratio=0.0
                )
            
            # Извлекаем PnL
            pnls = [trade.pnl for trade in self.trade_history]
            returns = [trade.pnl_pct / 100 for trade in self.trade_history]  # Десятичные доли
            
            # Рассчитываем equity curve
            equity_curve = []
            running_equity = 10000  # Начальный капитал для расчета
            for ret in returns:
                running_equity *= (1 + ret)
                equity_curve.append(running_equity)
            
            # Sharpe Ratio (без risk-free rate)
            if returns:
                avg_return = statistics.mean(returns)
                std_return = statistics.stdev(returns) if len(returns) > 1 else 0
                sharpe_ratio = avg_return / std_return if std_return > 0 else 0
            else:
                sharpe_ratio = 0.0
            
            # Sortino Ratio (только отрицательные returns)
            negative_returns = [r for r in returns if r < 0]
            if negative_returns:
                downside_deviation = statistics.stdev(negative_returns) if len(negative_returns) > 1 else 0
                sortino_ratio = avg_return / downside_deviation if downside_deviation > 0 else 0
            else:
                sortino_ratio = 0.0
            
            # Максимальная просадка
            max_drawdown_pct = self.drawdown_monitor.max_observed_drawdown_pct
            
            # Win rate
            win_rate = self.winning_trades / len(self.trade_history) * 100 if self.trade_history else 0
            
            # Средний выигрыш и проигрыш
            winning_pnls = [trade.pnl for trade in self.trade_history if trade.pnl > 0]
            losing_pnls = [trade.pnl for trade in self.trade_history if trade.pnl < 0]
            
            avg_win = statistics.mean(winning_pnls) if winning_pnls else 0
            avg_loss = abs(statistics.mean(losing_pnls)) if losing_pnls else 0
            
            # Profit Factor
            total_wins = sum(winning_pnls)
            total_losses = abs(sum(losing_pnls))
            profit_factor = total_wins / total_losses if total_losses > 0 else 0
            
            # Recovery Factor
            recovery_factor = self.total_pnl / max_drawdown_pct if max_drawdown_pct > 0 else 0
            
            # Ulcer Index (упрощенно)
            if equity_curve:
                peak = equity_curve[0]
                sum_squared_dd = 0
                count = 0
                
                for equity in equity_curve:
                    if equity > peak:
                        peak = equity
                    drawdown = (peak - equity) / peak * 100 if peak > 0 else 0
                    sum_squared_dd += drawdown ** 2
                    count += 1
                
                ulcer_index = math.sqrt(sum_squared_dd / count) if count > 0 else 0
            else:
                ulcer_index = 0.0
            
            # Calmar Ratio (годовой)
            # Упрощенный расчет: используем общий PnL
            calmar_ratio = (self.total_pnl / 10000) / (max_drawdown_pct / 100) if max_drawdown_pct > 0 else 0
            
            return RiskMetrics(
                sharpe_ratio=sharpe_ratio,
                sortino_ratio=sortino_ratio,
                max_drawdown_pct=max_drawdown_pct,
                win_rate=win_rate,
                avg_win=avg_win,
                avg_loss=avg_loss,
                profit_factor=profit_factor,
                recovery_factor=recovery_factor,
                ulcer_index=ulcer_index,
                calmar_ratio=calmar_ratio
            )
            
        except Exception as e:
            logger.error(f"[RiskManager] Ошибка расчета метрик риска: {e}")
            return RiskMetrics(
                sharpe_ratio=0.0,
                sortino_ratio=0.0,
                max_drawdown_pct=0.0,
                win_rate=0.0,
                avg_win=0.0,
                avg_loss=0.0,
                profit_factor=0.0,
                recovery_factor=0.0,
                ulcer_index=0.0,
                calmar_ratio=0.0
            )
    
    def get_position_size(
        self,
        capital: float,
        entry_price: float,
        stop_loss_price: float,
        risk_per_trade_pct: float = 1.0
    ) -> float:
        """Получение размера позиции с учетом рисков"""
        # Базовая калькуляция
        base_size = self.position_sizer.calculate_position_size(
            capital, entry_price, stop_loss_price, risk_per_trade_pct
        )
        
        # Корректировка на волатильность
        volatility_adjustment = self.volatility_manager.get_position_size_adjustment(1.0)
        adjusted_size = base_size * volatility_adjustment
        
        # Дополнительная корректировка при серии убытков
        if self.consecutive_losses >= 2:
            reduction_factor = 1.0 - (self.consecutive_losses * 0.1)  # -10% за каждый убыток
            adjusted_size *= max(0.5, reduction_factor)  # Не менее 50%
        
        logger.debug(f"[RiskManager] Размер позиции: база={base_size:.4f}, "
                    f"скорректированный={adjusted_size:.4f}, волатильность={volatility_adjustment:.2f}")
        
        return adjusted_size
    
    def get_hedge_size(
        self,
        lp_exposure: float,
        current_position: float,
        hedge_ratio: float = 1.0
    ) -> float:
        """Получение размера хеджа"""
        return self.position_sizer.calculate_hedge_size(
            lp_exposure, current_position, hedge_ratio, self.config.hedge_ratio_max
        )
    
    def setup_dca(self, base_price: float, base_size: float) -> List[Dict]:
        """Настройка DCA"""
        return self.dca_strategy.setup_dca_levels(base_price, base_size)
    
    def check_dca(self, current_price: float) -> Optional[Dict]:
        """Проверка DCA"""
        return self.dca_strategy.check_dca_levels(current_price)
    
    def reset_dca(self):
        """Сброс DCA"""
        self.dca_strategy.reset_dca_levels()
    
    def set_state(self, state: TradingState):
        """Установка состояния торговли"""
        old_state = self.state
        self.state = state
    
    def set_risk_mode(self, mode: RiskMode, reason: str = ""):
        """
        НОВОЕ: Установка режима риск-менеджмента
        
        Args:
            mode: Режим (NORMAL, DEFENSIVE, HALT)
            reason: Причина изменения режима
        """
        old_mode = self.risk_mode
        self.risk_mode = mode
        
        if old_mode != mode:
            logger.warning(f"[RiskManager] Режим изменен: {old_mode.value} → {mode.value}. Причина: {reason}")
    
    def get_risk_mode(self) -> RiskMode:
        """Получить текущий режим риск-менеджмента"""
        return self.risk_mode
        
        if old_state != state:
            logger.info(f"[RiskManager] Состояние изменено: {old_state.value} -> {state.value}")
            
            if state == TradingState.EMERGENCY:
                alert = RiskAlert(
                    alert_id=f"emergency_stop_{int(time.time())}",
                    timestamp=time.time(),
                    level="extreme",
                    category="system",
                    message="ЭКСТРЕННАЯ ОСТАНОВКА АКТИВИРОВАНА",
                    data={"old_state": old_state.value, "new_state": state.value}
                )
                self.risk_alerts.append(alert)
    
    def add_alert(self, alert: RiskAlert):
        """Добавление алерта"""
        self.risk_alerts.append(alert)
        
        # Ограничиваем размер
        if len(self.risk_alerts) > 100:
            self.risk_alerts = self.risk_alerts[-100:]
        
        # Логируем важные алерты
        if alert.level in ["high", "extreme"]:
            logger.warning(f"[RiskManager] {alert.level.upper()} alert: {alert.message}")
    
    def get_alerts(self, unacknowledged_only: bool = False) -> List[RiskAlert]:
        """Получение алертов"""
        if unacknowledged_only:
            return [alert for alert in self.risk_alerts if not alert.acknowledged]
        return self.risk_alerts
    
    def acknowledge_alert(self, alert_id: str):
        """Подтверждение алерта"""
        for alert in self.risk_alerts:
            if alert.alert_id == alert_id:
                alert.acknowledged = True
                break
    
    def get_stats(self) -> Dict[str, Any]:
        """Получение полной статистики"""
        risk_metrics = self.calculate_risk_metrics()
        
        return {
            "state": self.state.value,
            "daily_pnl": self.daily_pnl,
            "weekly_pnl": self.weekly_pnl,
            "monthly_pnl": self.monthly_pnl,
            "total_pnl": self.total_pnl,
            "daily_trades": self.daily_trades,
            "weekly_trades": self.weekly_trades,
            "monthly_trades": self.monthly_trades,
            "total_trades": self.total_trades,
            "winning_trades": self.winning_trades,
            "losing_trades": self.losing_trades,
            "win_rate": self.winning_trades / self.total_trades * 100 if self.total_trades > 0 else 0,
            "consecutive_wins": self.consecutive_wins,
            "consecutive_losses": self.consecutive_losses,
            "last_trade_time": self.last_trade_time,
            "active_positions": len(self.active_positions),
            "risk_metrics": risk_metrics.to_dict(),
            "volatility_stats": self.volatility_manager.get_stats(),
            "drawdown_stats": self.drawdown_monitor.get_stats(),
            "circuit_breaker": {
                "tripped": self.circuit_breaker.tripped,
                "error_count": self.circuit_breaker.error_count,
                "trip_reason": self.circuit_breaker.trip_reason
            },
            "unacknowledged_alerts": len([a for a in self.risk_alerts if not a.acknowledged])
        }
    
    def generate_report(self) -> str:
        """Генерация отчета"""
        stats = self.get_stats()
        
        report = []
        report.append("=" * 60)
        report.append("ОТЧЕТ ПО УПРАВЛЕНИЮ РИСКАМИ")
        report.append("=" * 60)
        
        report.append(f"\n📊 ОБЩАЯ СТАТИСТИКА:")
        report.append(f"  Состояние: {stats['state']}")
        report.append(f"  Всего сделок: {stats['total_trades']}")
        report.append(f"  Win Rate: {stats['win_rate']:.1f}%")
        report.append(f"  Общий PnL: ${stats['total_pnl']:.2f}")
        
        report.append(f"\n📈 МЕТРИКИ РИСКА:")
        metrics = stats['risk_metrics']
        report.append(f"  Sharpe Ratio: {metrics['sharpe_ratio']:.2f}")
        report.append(f"  Sortino Ratio: {metrics['sortino_ratio']:.2f}")
        report.append(f"  Макс. просадка: {metrics['max_drawdown_pct']:.2f}%")
        report.append(f"  Profit Factor: {metrics['profit_factor']:.2f}")
        report.append(f"  Recovery Factor: {metrics['recovery_factor']:.2f}")
        
        report.append(f"\n⚠️  АКТИВНЫЕ РИСКИ:")
        report.append(f"  Серия убытков: {stats['consecutive_losses']}")
        report.append(f"  Circuit Breaker: {'СРАБОТАЛ' if stats['circuit_breaker']['tripped'] else 'норма'}")
        report.append(f"  Неподтвержденных алертов: {stats['unacknowledged_alerts']}")
        
        report.append(f"\n📊 ВОЛАТИЛЬНОСТЬ:")
        vol_stats = stats['volatility_stats']
        if vol_stats:
            report.append(f"  Текущая: {vol_stats.get('current_volatility', 0):.3%}")
            report.append(f"  Уровень: {vol_stats.get('volatility_level', 'N/A')}")
        
        report.append(f"\n📉 ПРОСАДКА:")
        dd_stats = stats['drawdown_stats']
        report.append(f"  Текущая: {dd_stats.get('current_drawdown_pct', 0):.2f}%")
        report.append(f"  Максимальная: {dd_stats.get('max_observed_drawdown_pct', 0):.2f}%")
        
        report.append("\n" + "=" * 60)
        
        return "\n".join(report)
    
    def save_state(self, filepath: str):
        """Сохранение состояния"""
        try:
            state = {
                "config": asdict(self.config),
                "stats": self.get_stats(),
                "trade_history": [trade.to_dict() for trade in self.trade_history[-100:]],
                "risk_alerts": [alert.to_dict() for alert in self.risk_alerts],
                "active_positions": {pid: pos.to_dict() for pid, pos in self.active_positions.items()},
                "timestamp": time.time()
            }
            
            with open(filepath, 'w') as f:
                json.dump(state, f, indent=2, default=str)
            
            logger.info(f"[RiskManager] Состояние сохранено в {filepath}")
            
        except Exception as e:
            logger.error(f"[RiskManager] Ошибка сохранения состояния: {e}")
    
    def load_state(self, filepath: str) -> bool:
        """Загрузка состояния"""
        try:
            with open(filepath, 'r') as f:
                state = json.load(f)
            
            # Загружаем основные статистики
            stats = state.get("stats", {})
            
            # Восстанавливаем историю сделок
            trade_history = state.get("trade_history", [])
            self.trade_history = []
            for trade_dict in trade_history:
                # Конвертируем строки обратно в объекты TradeRecord
                # (упрощенная реализация)
                pass
            
            # Восстанавливаем алерты
            risk_alerts = state.get("risk_alerts", [])
            self.risk_alerts = []
            for alert_dict in risk_alerts:
                # Конвертируем строки обратно в объекты RiskAlert
                pass
            
            logger.info(f"[RiskManager] Состояние загружено из {filepath}")
            return True
            
        except Exception as e:
            logger.error(f"[RiskManager] Ошибка загрузки состояния: {e}")
            return False
    
    def cleanup(self):
        """Очистка ресурсов"""
        logger.info("[RiskManager] Очистка ресурсов...")
        self.trade_history.clear()
        self.risk_alerts.clear()
        self.active_positions.clear()

# Фабричная функция
def create_risk_manager(config: Dict) -> RiskManager:
    """Создание экземпляра риск-менеджера"""
    risk_config = RiskConfig(**config)
    return RiskManager(risk_config)
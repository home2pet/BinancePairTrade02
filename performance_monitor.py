import time
import logging
from collections import deque
from typing import Dict, Any, List
from dataclasses import dataclass

logger = logging.getLogger("performance_monitor")

@dataclass
class CycleMetrics:
    timestamp: float
    cycle_duration: float
    pool_price: float
    hyper_price: float
    spread_pct: float
    delta: float
    position_size: float
    equity: float

class PerformanceMonitor:
    """Улучшенный мониторинг производительности с алертами"""
    
    def __init__(self, config: dict):
        self.config = config
        self.cycle_metrics: deque = deque(maxlen=1000)
        self.start_time = time.time()
        self.cycle_count = 0
        self.error_count = 0
        self.trade_count = 0
        self.consecutive_errors = 0
        
        # Производительность
        self.cycle_times: deque = deque(maxlen=100)
        self.trade_execution_times: deque = deque(maxlen=50)
        
        # Статус системы
        self.last_health_check = time.time()
        self.health_status = "HEALTHY"
        
    def record_cycle_start(self):
        """Запись начала цикла"""
        self.current_cycle_start = time.time()
        
    def record_cycle_end(self, metrics: Dict[str, Any]):
        """Запись метрик цикла с проверкой аномалий"""
        try:
            cycle_duration = time.time() - self.current_cycle_start
            self.cycle_times.append(cycle_duration)
            
            cycle_metric = CycleMetrics(
                timestamp=time.time(),
                cycle_duration=cycle_duration,
                pool_price=metrics.get("pool_price", 0),
                hyper_price=metrics.get("hyper_price", 0),
                spread_pct=metrics.get("spread_pct", 0),
                delta=metrics.get("delta", 0),
                position_size=metrics.get("position_size", 0),
                equity=metrics.get("equity", 0)
            )
            
            self.cycle_metrics.append(cycle_metric)
            self.cycle_count += 1
            
            # Сброс счетчика ошибок при успешном цикле
            self.consecutive_errors = 0
            
            # Проверка аномалий в цикле
            self._check_cycle_anomalies(cycle_metric)
            
        except Exception as e:
            logger.error(f"[Performance] Error recording cycle: {e}")
            self.record_error("cycle_recording", str(e))
        
    def _check_cycle_anomalies(self, cycle_metric: CycleMetrics):
        """Проверка аномалий в метриках цикла"""
        warnings = []
        
        # Проверка длительности цикла
        if cycle_metric.cycle_duration > 30:
            warnings.append(f"Long cycle: {cycle_metric.cycle_duration:.2f}s")
            
        # Проверка спреда
        if cycle_metric.spread_pct > 5.0:  # 5% спред
            warnings.append(f"High spread: {cycle_metric.spread_pct:.2f}%")
            
        # Проверка дельты
        if abs(cycle_metric.delta) > 1000:  # Большая дельта
            warnings.append(f"Large delta: {cycle_metric.delta:.2f}")
            
        if warnings:
            logger.warning(f"[Performance] Cycle anomalies: {', '.join(warnings)}")
        
    def record_trade(self, execution_time: float, trade_size: float, pnl: float = 0):
        """Запись сделки с валидацией"""
        try:
            if execution_time < 0:
                logger.warning("[Performance] Invalid execution time")
                return
                
            self.trade_execution_times.append(execution_time)
            self.trade_count += 1
            
            logger.info(f"[Performance] Trade recorded: {trade_size:.2f}, "
                       f"execution: {execution_time:.2f}s, PnL: {pnl:.2f}")
                       
        except Exception as e:
            logger.error(f"[Performance] Error recording trade: {e}")
            self.record_error("trade_recording", str(e))
            
    def record_error(self, error_type: str, details: str = ""):
        """Запись ошибки с эскалацией"""
        self.error_count += 1
        self.consecutive_errors += 1
        
        logger.error(f"[Performance] Error #{self.error_count}: {error_type} - {details}")
        
        # Эскалация при множественных ошибках
        if self.consecutive_errors >= 5:
            logger.critical(f"[Performance] CRITICAL: {self.consecutive_errors} consecutive errors!")
            self.health_status = "CRITICAL"
        elif self.consecutive_errors >= 3:
            logger.warning(f"[Performance] WARNING: {self.consecutive_errors} consecutive errors")
            self.health_status = "DEGRADED"
        
    def get_performance_stats(self) -> Dict[str, Any]:
        """Получение расширенной статистики производительности"""
        if not self.cycle_times:
            return {"status": "NO_DATA"}
            
        try:
            uptime = time.time() - self.start_time
            
            # Статистика циклов
            avg_cycle_time = sum(self.cycle_times) / len(self.cycle_times)
            max_cycle_time = max(self.cycle_times) if self.cycle_times else 0
            min_cycle_time = min(self.cycle_times) if self.cycle_times else 0
            cycles_per_hour = self.cycle_count / (uptime / 3600)
            
            # Статистика исполнения
            avg_trade_time = (sum(self.trade_execution_times) / len(self.trade_execution_times) 
                            if self.trade_execution_times else 0)
            
            # Статистика ошибок
            error_rate = self.error_count / max(self.cycle_count, 1)
            
            # Финансовые метрики
            equity_changes = []
            spreads = []
            deltas = []
            
            for i in range(1, len(self.cycle_metrics)):
                metric = self.cycle_metrics[i]
                prev_metric = self.cycle_metrics[i-1]
                
                if metric.equity > 0 and prev_metric.equity > 0:
                    equity_change = (metric.equity - prev_metric.equity) / prev_metric.equity
                    equity_changes.append(equity_change)
                    
                spreads.append(metric.spread_pct)
                deltas.append(metric.delta)
            
            avg_spread = sum(spreads) / len(spreads) if spreads else 0
            avg_return = sum(equity_changes) / len(equity_changes) if equity_changes else 0
            volatility = (sum((r - avg_return) ** 2 for r in equity_changes) / len(equity_changes)) ** 0.5 if equity_changes else 0
            
            sharpe_ratio = avg_return / volatility if volatility > 0 else 0
            
            # Статистика здоровья
            health_score = self._calculate_health_score(error_rate, avg_cycle_time)
            
            stats = {
                "uptime_hours": uptime / 3600,
                "total_cycles": self.cycle_count,
                "total_trades": self.trade_count,
                "total_errors": self.error_count,
                "consecutive_errors": self.consecutive_errors,
                
                # Производительность
                "avg_cycle_time_sec": avg_cycle_time,
                "min_cycle_time_sec": min_cycle_time,
                "max_cycle_time_sec": max_cycle_time,
                "cycles_per_hour": cycles_per_hour,
                "avg_trade_time_sec": avg_trade_time,
                "error_rate": error_rate,
                
                # Финансовые метрики
                "avg_spread_pct": avg_spread,
                "avg_delta": sum(deltas) / len(deltas) if deltas else 0,
                "avg_return_pct": avg_return * 100,
                "volatility_pct": volatility * 100,
                "sharpe_ratio": sharpe_ratio,
                
                # Статус
                "health_score": health_score,
                "status": self.health_status,
                "last_health_check": self.last_health_check
            }
            
            return stats
            
        except Exception as e:
            logger.error(f"[Performance] Error calculating stats: {e}")
            return {"status": "ERROR", "message": str(e)}
    
    def _calculate_health_score(self, error_rate: float, avg_cycle_time: float) -> float:
        """Расчет оценки здоровья системы (0-100)"""
        score = 100.0
        
        # Штраф за ошибки
        if error_rate > 0.2:
            score -= 40
        elif error_rate > 0.1:
            score -= 20
        elif error_rate > 0.05:
            score -= 10
            
        # Штраф за медленные циклы
        if avg_cycle_time > 30:
            score -= 30
        elif avg_cycle_time > 15:
            score -= 15
        elif avg_cycle_time > 10:
            score -= 5
            
        # Штраф за последовательные ошибки
        score -= min(self.consecutive_errors * 5, 20)
        
        return max(score, 0)
    
    def generate_performance_report(self) -> str:
        """Генерация детального отчета о производительности"""
        stats = self.get_performance_stats()
        
        if stats.get("status") == "NO_DATA":
            return "📊 No performance data available"
            
        report = [
            "📊 PERFORMANCE REPORT",
            f"⏱️  Uptime: {stats.get('uptime_hours', 0):.1f}h",
            f"🔄 Cycles: {stats.get('total_cycles', 0)}",
            f"💰 Trades: {stats.get('total_trades', 0)}",
            f"❌ Errors: {stats.get('total_errors', 0)}",
            f"⚡ Avg Cycle: {stats.get('avg_cycle_time_sec', 0):.2f}s",
            f"📈 Avg Return: {stats.get('avg_return_pct', 0):.3f}%",
            f"📊 Sharpe Ratio: {stats.get('sharpe_ratio', 0):.2f}",
            f"🏥 Health Score: {stats.get('health_score', 0):.0f}/100",
            f"🔧 Status: {stats.get('status', 'UNKNOWN')}"
        ]
        
        return "\n".join(report)
    
    def check_health(self) -> bool:
        """Расширенная проверка здоровья системы"""
        self.last_health_check = time.time()
        stats = self.get_performance_stats()
        
        if stats.get("status") in ["NO_DATA", "ERROR"]:
            return False
            
        # Критерии здоровья
        health_ok = True
        
        if stats.get("error_rate", 0) > 0.2:  # Более 20% ошибок
            logger.error("[Performance] Health check failed: High error rate")
            health_ok = False
            
        if stats.get("avg_cycle_time_sec", 0) > 30:  # Слишком медленные циклы
            logger.warning("[Performance] Health warning: Slow cycle times")
            health_ok = False
            
        if stats.get("uptime_hours", 0) > 24 and stats.get("total_trades", 0) == 0:
            logger.warning("[Performance] Health warning: No trades in 24h")
            health_ok = False
            
        if stats.get("health_score", 0) < 50:
            logger.warning("[Performance] Health warning: Low health score")
            health_ok = False
            
        # Обновление статуса
        self.health_status = "HEALTHY" if health_ok else "DEGRADED"
        
        return health_ok
    
    def reset(self):
        """Сброс статистики (для тестирования)"""
        self.cycle_metrics.clear()
        self.cycle_times.clear()
        self.trade_execution_times.clear()
        self.cycle_count = 0
        self.error_count = 0
        self.trade_count = 0
        self.consecutive_errors = 0
        self.start_time = time.time()
        self.health_status = "HEALTHY"
        logger.info("[Performance] Statistics reset")
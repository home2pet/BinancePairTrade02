"""
Централизованная обработка ошибок с категоризацией
"""
import logging
import time
from typing import Dict, Optional, Callable
from enum import Enum
from dataclasses import dataclass, field

logger = logging.getLogger("error_handler")

class ErrorLevel(Enum):
    """Уровни ошибок"""
    CRITICAL = "critical"
    WARNING = "warning"
    INFO = "info"
    DEBUG = "debug"

@dataclass
class ErrorContext:
    """Контекст ошибки"""
    error_type: str
    error_message: str
    component: str
    level: ErrorLevel
    timestamp: float = field(default_factory=time.time)
    metadata: Dict = field(default_factory=dict)
    retry_count: int = 0
    max_retries: int = 3

class ErrorHandler:
    """Централизованный обработчик ошибок"""
    
    def __init__(self, alert_callback: Optional[Callable] = None):
        self.alert_callback = alert_callback
        self.error_history: list[ErrorContext] = []
        self.max_history = 100
        
        # Статистика ошибок
        self.error_counts: Dict[str, int] = {}
        self.critical_errors_count = 0
        
    async def handle_error(
        self,
        error: Exception,
        component: str,
        level: ErrorLevel = ErrorLevel.WARNING,
        context: Optional[Dict] = None,
        retry: bool = False,
        max_retries: int = 3
    ) -> ErrorContext:
        """Обработка ошибки с категоризацией"""
        error_type = type(error).__name__
        error_message = str(error)
        
        error_context = ErrorContext(
            error_type=error_type,
            error_message=error_message,
            component=component,
            level=level,
            metadata=context or {},
            max_retries=max_retries
        )
        
        # Обновляем статистику
        error_key = f"{component}:{error_type}"
        self.error_counts[error_key] = self.error_counts.get(error_key, 0) + 1
        
        if level == ErrorLevel.CRITICAL:
            self.critical_errors_count += 1
        
        # Логирование в зависимости от уровня
        if level == ErrorLevel.CRITICAL:
            logger.critical(
                f"[{component}] CRITICAL ERROR: {error_type}: {error_message}",
                exc_info=True,
                extra={"context": context}
            )
        elif level == ErrorLevel.WARNING:
            logger.warning(
                f"[{component}] WARNING: {error_type}: {error_message}",
                extra={"context": context}
            )
        elif level == ErrorLevel.INFO:
            logger.info(
                f"[{component}] INFO: {error_type}: {error_message}",
                extra={"context": context}
            )
        else:
            logger.debug(
                f"[{component}] DEBUG: {error_type}: {error_message}",
                extra={"context": context}
            )
        
        # Отправка алерта для критических ошибок
        if level == ErrorLevel.CRITICAL and self.alert_callback:
            try:
                await self.alert_callback(
                    f"🚨 CRITICAL ERROR in {component}: {error_type}\n{error_message}"
                )
            except Exception as e:
                logger.error(f"Failed to send alert: {e}")
        
        # Сохранение в историю
        self.error_history.append(error_context)
        if len(self.error_history) > self.max_history:
            self.error_history.pop(0)
        
        return error_context
    
    def should_retry(self, error_context: ErrorContext) -> bool:
        """Проверка, следует ли повторить операцию"""
        if error_context.retry_count >= error_context.max_retries:
            return False
        
        # Критические ошибки не повторяем
        if error_context.level == ErrorLevel.CRITICAL:
            return False
        
        # Повторяем только определенные типы ошибок
        retryable_errors = [
            "TimeoutError",
            "ConnectionError",
            "HTTPError",
            "RateLimitError"
        ]
        
        return error_context.error_type in retryable_errors
    
    def get_error_stats(self) -> Dict:
        """Получение статистики ошибок"""
        return {
            "total_errors": len(self.error_history),
            "critical_errors": self.critical_errors_count,
            "error_counts": self.error_counts.copy(),
            "recent_errors": [
                {
                    "type": e.error_type,
                    "component": e.component,
                    "level": e.level.value,
                    "timestamp": e.timestamp
                }
                for e in self.error_history[-10:]
            ]
        }
    
    def reset_stats(self):
        """Сброс статистики"""
        self.error_history.clear()
        self.error_counts.clear()
        self.critical_errors_count = 0

















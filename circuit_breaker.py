"""
Circuit Breaker для защиты от API failures и cascading errors
"""
import time
import logging
from enum import Enum
from typing import Any, Callable, Optional
import asyncio

logger = logging.getLogger("circuit_breaker")


class CircuitState(Enum):
    """Состояния circuit breaker"""
    CLOSED = "closed"      # Нормальная работа
    OPEN = "open"          # Сбой, блокировка запросов
    HALF_OPEN = "half_open"  # Тестирование восстановления


class CircuitBreaker:
    """
    Circuit Breaker pattern для защиты от повторяющихся сбоев API
    
    Работает в трех состояниях:
    - CLOSED: Нормальная работа, запросы проходят
    - OPEN: После N последовательных сбоев - блокируем все запросы на timeout
    - HALF_OPEN: После timeout - тестируем восстановление (если M успешных → CLOSED, иначе → OPEN)
    """
    
    def __init__(
        self,
        failure_threshold: int = 5,      # Количество сбоев для открытия circuit
        timeout_seconds: int = 60,       # Время ожидания в OPEN state
        success_threshold: int = 2,      # Успешных запросов для закрытия из HALF_OPEN
        name: str = "default"
    ):
        self.failure_threshold = failure_threshold
        self.timeout = timeout_seconds
        self.success_threshold = success_threshold
        self.name = name
        
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.success_count = 0
        self.last_failure_time = None
        self.last_success_time = None
        self.total_failures = 0
        self.total_successes = 0
    
    def call_sync(self, func: Callable, *args, **kwargs) -> Any:
        """
        Синхронная версия call() для использования в синхронных функциях
        """
        # Проверяем состояние перед выполнением
        if self.state == CircuitState.OPEN:
            # Проверяем, истек ли timeout
            if self.last_failure_time and (time.time() - self.last_failure_time) > self.timeout:
                logger.info(f"[CircuitBreaker:{self.name}] Timeout expired, moving to HALF_OPEN")
                self.state = CircuitState.HALF_OPEN
                self.success_count = 0
            else:
                elapsed = time.time() - self.last_failure_time if self.last_failure_time else 0
                remaining = max(0, self.timeout - elapsed)
                raise Exception(
                    f"Circuit breaker {self.name} is OPEN. "
                    f"Remaining cooldown: {remaining:.0f}s"
                )
        
        # Выполняем функцию (синхронно)
        try:
            result = func(*args, **kwargs)
            self._on_success()
            return result
        except Exception as e:
            self._on_failure()
            raise e
    
    async def call(self, func: Callable, *args, **kwargs) -> Any:
        """
        Выполнить функцию с защитой circuit breaker
        
        Args:
            func: Асинхронная функция для выполнения
            *args, **kwargs: Аргументы функции
        
        Returns:
            Результат выполнения функции
        
        Raises:
            Exception: Если circuit breaker OPEN или функция упала
        """
        # Проверяем состояние перед выполнением
        if self.state == CircuitState.OPEN:
            # Проверяем, истек ли timeout
            if self.last_failure_time and (time.time() - self.last_failure_time) > self.timeout:
                logger.info(f"[CircuitBreaker:{self.name}] Timeout expired, moving to HALF_OPEN")
                self.state = CircuitState.HALF_OPEN
                self.success_count = 0
            else:
                elapsed = time.time() - self.last_failure_time if self.last_failure_time else 0
                remaining = max(0, self.timeout - elapsed)
                raise Exception(
                    f"Circuit breaker {self.name} is OPEN. "
                    f"Remaining cooldown: {remaining:.0f}s"
                )
        
        # Выполняем функцию
        try:
            if asyncio.iscoroutinefunction(func):
                result = await func(*args, **kwargs)
            else:
                result = func(*args, **kwargs)
            
            self._on_success()
            return result
        
        except Exception as e:
            self._on_failure()
            raise e
    
    def _on_success(self):
        """Обработка успешного выполнения"""
        self.last_success_time = time.time()
        self.total_successes += 1
        
        if self.state == CircuitState.HALF_OPEN:
            # В HALF_OPEN состоянии считаем успехи
            self.success_count += 1
            if self.success_count >= self.success_threshold:
                logger.info(
                    f"[CircuitBreaker:{self.name}] ✅ Recovery confirmed "
                    f"({self.success_threshold} successes), moving to CLOSED"
                )
                self.state = CircuitState.CLOSED
                self.failure_count = 0
                self.success_count = 0
        
        elif self.state == CircuitState.CLOSED:
            # В CLOSED состоянии сбрасываем счетчик сбоев
            if self.failure_count > 0:
                logger.debug(
                    f"[CircuitBreaker:{self.name}] Success after {self.failure_count} failures, "
                    f"resetting failure count"
                )
                self.failure_count = 0
    
    def _on_failure(self):
        """Обработка сбоя"""
        self.failure_count += 1
        self.last_failure_time = time.time()
        self.total_failures += 1
        
        if self.state == CircuitState.HALF_OPEN:
            # В HALF_OPEN состоянии сбой → сразу в OPEN
            logger.warning(
                f"[CircuitBreaker:{self.name}] ❌ Failure in HALF_OPEN, moving to OPEN"
            )
            self.state = CircuitState.OPEN
            self.success_count = 0
        
        elif self.state == CircuitState.CLOSED:
            # В CLOSED состоянии проверяем порог
            if self.failure_count >= self.failure_threshold:
                logger.critical(
                    f"[CircuitBreaker:{self.name}] 🔴 Circuit breaker OPEN after "
                    f"{self.failure_count} consecutive failures. "
                    f"Blocking requests for {self.timeout}s"
                )
                self.state = CircuitState.OPEN
                self.success_count = 0
    
    def reset(self):
        """Сбросить circuit breaker в CLOSED состояние (для тестов/emergency)"""
        logger.warning(f"[CircuitBreaker:{self.name}] Manual reset to CLOSED")
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.success_count = 0
        self.last_failure_time = None
    
    def get_stats(self) -> dict:
        """Получить статистику circuit breaker"""
        return {
            'name': self.name,
            'state': self.state.value,
            'failure_count': self.failure_count,
            'success_count': self.success_count,
            'total_failures': self.total_failures,
            'total_successes': self.total_successes,
            'last_failure_time': self.last_failure_time,
            'last_success_time': self.last_success_time,
            'timeout_remaining': (
                max(0, self.timeout - (time.time() - self.last_failure_time))
                if self.state == CircuitState.OPEN and self.last_failure_time
                else 0
            )
        }


"""
Progress reporting для optimizer pipeline
Легковесная реализация без тяжелых зависимостей
"""
import logging
import time
from typing import Optional

logger = logging.getLogger("optimizer_progress")


class ProgressReporter:
    """Репортер прогресса для optimizer pipeline"""
    
    def __init__(
        self,
        print_every_n: int = 50,
        print_every_sec: float = 2.0
    ):
        """
        Args:
            print_every_n: Печатать прогресс каждые N элементов
            print_every_sec: Печатать прогресс каждые N секунд
        """
        self.print_every_n = print_every_n
        self.print_every_sec = print_every_sec
        self.stage_start_time = None
        self.last_print_time = 0.0
        self.last_print_count = 0
    
    def stage_start(self, stage_name: str, total: Optional[int] = None):
        """Начало стадии"""
        self.stage_start_time = time.time()
        self.last_print_time = time.time()
        self.last_print_count = 0
        
        if total is not None:
            logger.info(f"[{stage_name}] Начало: {total} элементов")
        else:
            logger.info(f"[{stage_name}] Начало")
    
    def stage_progress(self, current: int, total: Optional[int] = None, extra: str = ""):
        """Прогресс стадии"""
        current_time = time.time()
        
        # Проверяем нужно ли печатать
        should_print = False
        
        # По количеству элементов
        if current - self.last_print_count >= self.print_every_n:
            should_print = True
        
        # По времени
        if current_time - self.last_print_time >= self.print_every_sec:
            should_print = True
        
        if should_print:
            if total is not None:
                pct = (current / total) * 100 if total > 0 else 0
                logger.info(f"[Progress] {current}/{total} ({pct:.1f}%) {extra}")
            else:
                logger.info(f"[Progress] {current} {extra}")
            
            self.last_print_time = current_time
            self.last_print_count = current
    
    def stage_done(self, summary: str = ""):
        """Завершение стадии"""
        if self.stage_start_time:
            elapsed = time.time() - self.stage_start_time
            logger.info(f"[Stage Done] {summary} (took {elapsed:.2f}s)")
            self.stage_start_time = None
        else:
            logger.info(f"[Stage Done] {summary}")


# Глобальный экземпляр для удобства
_default_reporter = ProgressReporter()


def stage_start(name: str, total: Optional[int] = None):
    """Начало стадии (глобальная функция)"""
    _default_reporter.stage_start(name, total)


def stage_progress(current: int, total: Optional[int] = None, extra: str = ""):
    """Прогресс стадии (глобальная функция)"""
    _default_reporter.stage_progress(current, total, extra)


def stage_done(summary: str = ""):
    """Завершение стадии (глобальная функция)"""
    _default_reporter.stage_done(summary)


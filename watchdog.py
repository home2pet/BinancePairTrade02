"""
Watchdog и Heartbeat для мониторинга здоровья бота
"""
import asyncio
import threading
import time
import os
import signal
import logging
import aiohttp
from datetime import datetime
from typing import Dict, Any, Optional

logger = logging.getLogger("watchdog")


class Watchdog:
    """
    Watchdog для внутреннего мониторинга зависаний бота
    
    Следит за активностью бота и убивает процесс при зависании
    (systemd/supervisor перезапустит автоматически)
    """
    
    def __init__(self, timeout_seconds: int = 300):
        """
        Args:
            timeout_seconds: Таймаут без активности перед kill (по умолчанию 5 минут)
        """
        self.timeout = timeout_seconds
        self.last_progress_time = time.time()
        self.running = True
        self.process_id = os.getpid()
        
        # Запускаем monitoring thread
        self.thread = threading.Thread(target=self._monitor, daemon=True)
        self.thread.start()
        
        logger.info(
            f"[Watchdog] Инициализирован: timeout={timeout_seconds}s, PID={self.process_id}"
        )
    
    def reset(self):
        """Сбросить watchdog timer (вызывать при каждом успешном действии)"""
        self.last_progress_time = time.time()
    
    def _monitor(self):
        """Мониторинг зависания бота"""
        while self.running:
            try:
                elapsed = time.time() - self.last_progress_time
                
                if elapsed > self.timeout:
                    logger.critical(
                        f"[Watchdog] 🔴 TIMEOUT: нет активности {elapsed:.0f}s >= {self.timeout}s, "
                        f"убиваем процесс {self.process_id} для systemd restart"
                    )
                    # Kill процесс для автоматического перезапуска через systemd
                    os.kill(self.process_id, signal.SIGKILL)
                
                # Проверяем каждые 30 секунд
                time.sleep(30)
                
            except Exception as e:
                logger.error(f"[Watchdog] Ошибка мониторинга: {e}", exc_info=True)
                time.sleep(60)  # При ошибке ждем дольше
    
    def stop(self):
        """Остановить watchdog"""
        self.running = False
        logger.info("[Watchdog] Watchdog остановлен")


class HeartbeatMonitor:
    """
    Heartbeat для отправки периодических сигналов в monitoring service
    """
    
    def __init__(
        self,
        endpoint_url: Optional[str] = None,
        interval_seconds: int = 60,
        bot_id: str = "aster-lp-hedger"
    ):
        """
        Args:
            endpoint_url: URL для отправки heartbeat (опционально, если None - только логирование)
            interval_seconds: Интервал отправки heartbeat
            bot_id: Идентификатор бота
        """
        self.endpoint = endpoint_url
        self.interval = interval_seconds
        self.bot_id = bot_id
        self.start_time = time.time()
        self.last_activity_time = datetime.utcnow()
        self.running = False
        self.task = None
        
        logger.info(
            f"[Heartbeat] Инициализирован: interval={interval_seconds}s, "
            f"endpoint={'configured' if endpoint_url else 'local only'}"
        )
    
    async def send_heartbeat(self, metrics_callback: Optional[callable] = None):
        """
        Отправка периодического heartbeat в monitoring service
        
        Args:
            metrics_callback: Функция для получения текущих метрик (опционально)
        """
        self.running = True
        
        while self.running:
            try:
                # Собираем метрики
                metrics = await self._gather_metrics(metrics_callback)
                
                # Отправляем heartbeat
                if self.endpoint:
                    try:
                        async with aiohttp.ClientSession() as session:
                            payload = {
                                'bot_id': self.bot_id,
                                'timestamp': datetime.utcnow().isoformat(),
                                'status': 'alive',
                                'metrics': metrics
                            }
                            
                            async with session.post(
                                self.endpoint,
                                json=payload,
                                timeout=aiohttp.ClientTimeout(total=5)
                            ) as response:
                                if response.status == 200:
                                    logger.debug("[Heartbeat] ✅ Heartbeat отправлен успешно")
                                else:
                                    logger.warning(f"[Heartbeat] ⚠️ Heartbeat failed: {response.status}")
                    except Exception as e:
                        logger.debug(f"[Heartbeat] Ошибка отправки heartbeat: {e}")
                else:
                    # Локальный режим - только логирование
                    logger.debug(
                        f"[Heartbeat] 💓 Heartbeat: uptime={metrics['uptime_seconds']:.0f}s, "
                        f"last_activity={metrics['last_activity']}"
                    )
                
                # Ждем до следующего heartbeat
                await asyncio.sleep(self.interval)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[Heartbeat] Ошибка heartbeat: {e}", exc_info=True)
                await asyncio.sleep(self.interval)
    
    async def _gather_metrics(self, metrics_callback: Optional[callable] = None) -> Dict[str, Any]:
        """Собрать текущие метрики для heartbeat"""
        try:
            uptime_seconds = time.time() - self.start_time
            
            # Если есть callback, получаем дополнительные метрики
            additional_metrics = {}
            if metrics_callback:
                try:
                    if asyncio.iscoroutinefunction(metrics_callback):
                        additional_metrics = await metrics_callback()
                    else:
                        additional_metrics = metrics_callback()
                except:
                    pass
            
            metrics = {
                'uptime_seconds': uptime_seconds,
                'last_activity': self.last_activity_time.isoformat(),
                'bot_id': self.bot_id,
                **additional_metrics
            }
            
            return metrics
            
        except Exception as e:
            logger.error(f"[Heartbeat] Ошибка сбора метрик: {e}", exc_info=True)
            return {
                'uptime_seconds': time.time() - self.start_time,
                'last_activity': self.last_activity_time.isoformat(),
                'bot_id': self.bot_id
            }
    
    def mark_activity(self):
        """Отметить активность бота (вызывать при каждом trade/rebalance)"""
        self.last_activity_time = datetime.utcnow()
    
    def start(self, metrics_callback: Optional[callable] = None):
        """Запустить heartbeat в фоне"""
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self.send_heartbeat(metrics_callback))
            logger.info("[Heartbeat] Heartbeat запущен")
    
    def stop(self):
        """Остановить heartbeat"""
        self.running = False
        if self.task and not self.task.done():
            self.task.cancel()
        logger.info("[Heartbeat] Heartbeat остановлен")





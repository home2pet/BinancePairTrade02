import asyncio
import logging
import logging.handlers
import signal
import sys
import os
import subprocess
import time
from pathlib import Path
from typing import Optional

from config import CONFIG, validate_config
from utils import cleanup_old_logs

# Настройка логирования ОДИН РАЗ — до импорта других модулей
# PHASE 2: Используем относительные пути через config
from config import get_log_dir
log_file_path = str(get_log_dir() / "trading_bot.log")
log_max_bytes = CONFIG.get("logging", {}).get("max_file_size_mb", 10) * 1024 * 1024
log_backup_count = CONFIG.get("logging", {}).get("backup_count", 5)

# Используем basicConfig с force=True для переопределения любых существующих настроек
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(name)-25s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.handlers.RotatingFileHandler(
            log_file_path,
            maxBytes=log_max_bytes,
            backupCount=log_backup_count,
            encoding='utf-8'
        ),
        logging.StreamHandler()
    ],
    force=True  # Перезаписывает любые существующие настройки
)

logger = logging.getLogger("main")

# Теперь импортируем модули, которые используют logging
from trading_bot import RealTradingBot
from web_monitor import WebMonitor
from system_utils import CaffeineManager


class ProcessLock:
    """Менеджер блокировки процесса для предотвращения параллельных запусков"""
    
    def __init__(self, lock_file_path: str = "/tmp/trading_bot.lock"):
        self.lock_file_path = Path(lock_file_path)
        self.lock_file = None
    
    def _kill_all_bot_processes(self) -> int:
        """
        УБИВАЕТ ВСЕ процессы бота перед установкой блокировки.
        Возвращает количество остановленных процессов.
        """
        killed_count = 0
        try:
            # Ищем все процессы Python, которые запускают main.py
            import subprocess
            result = subprocess.run(
                ["ps", "aux"],
                capture_output=True,
                text=True,
                timeout=5
            )
            
            if result.returncode == 0:
                lines = result.stdout.split('\n')
                for line in lines:
                    if 'main.py' in line and 'python' in line.lower():
                        parts = line.split()
                        if len(parts) >= 2:
                            try:
                                pid = int(parts[1])
                                # Не убиваем текущий процесс
                                if pid != os.getpid():
                                    try:
                                        os.kill(pid, 9)  # SIGKILL
                                        killed_count += 1
                                        logger.warning(f"[ProcessLock] ⚠️ Остановлен старый процесс бота (PID: {pid})")
                                    except ProcessLookupError:
                                        # Процесс уже не существует
                                        pass
                                    except PermissionError:
                                        logger.warning(f"[ProcessLock] Нет прав для остановки процесса {pid}")
                            except (ValueError, IndexError):
                                pass
        except Exception as e:
            logger.warning(f"[ProcessLock] Ошибка при поиске процессов: {e}")
        
        return killed_count
    
    def acquire(self) -> bool:
        """
        Получить блокировку. Возвращает True если блокировка получена, False если уже запущен другой процесс.
        УБИВАЕТ все старые процессы бота перед установкой блокировки.
        """
        try:
            # КРИТИЧЕСКОЕ: Сначала убиваем ВСЕ процессы бота
            killed = self._kill_all_bot_processes()
            if killed > 0:
                logger.warning(f"[ProcessLock] ⚠️ Остановлено {killed} старых процессов бота")
                # Даем время процессам завершиться
                time.sleep(2)
            
            # Удаляем старый lock файл (если есть)
            if self.lock_file_path.exists():
                try:
                    self.lock_file_path.unlink()
                    logger.debug(f"[ProcessLock] Удален старый lock файл")
                except Exception as e:
                    logger.warning(f"[ProcessLock] Не удалось удалить старый lock файл: {e}")
            
            # Проверяем еще раз, нет ли запущенных процессов
            if self._find_running_bot_processes():
                logger.error(f"[ProcessLock] ❌ Обнаружены запущенные процессы бота! Остановите их вручную:")
                logger.error(f"[ProcessLock]   pkill -9 -f 'python3 main.py'")
                logger.error(f"[ProcessLock]   rm {self.lock_file_path}")
                return False
            
            # Создаем новый lock файл с текущим PID
            current_pid = os.getpid()
            with open(self.lock_file_path, 'w') as f:
                f.write(str(current_pid))
            
            self.lock_file = self.lock_file_path
            logger.info(f"[ProcessLock] ✅ Блокировка установлена (PID: {current_pid})")
            return True
            
        except Exception as e:
            logger.error(f"[ProcessLock] Ошибка при установке блокировки: {e}")
            return False
    
    def _find_running_bot_processes(self) -> bool:
        """Проверяет, есть ли запущенные процессы бота (кроме текущего)"""
        try:
            import subprocess
            result = subprocess.run(
                ["pgrep", "-f", "python3 main.py"],
                capture_output=True,
                timeout=3
            )
            
            if result.returncode == 0:
                pids = result.stdout.decode().strip().split('\n')
                current_pid = str(os.getpid())
                # Фильтруем текущий процесс
                other_pids = [pid for pid in pids if pid and pid != current_pid]
                if other_pids:
                    logger.warning(f"[ProcessLock] Найдены другие процессы: {', '.join(other_pids)}")
                    return True
            return False
        except Exception:
            return False
    
    def release(self):
        """Освободить блокировку (удалить lock файл)"""
        try:
            if self.lock_file_path.exists():
                self.lock_file_path.unlink()
                logger.info("[ProcessLock] Блокировка снята")
        except Exception as e:
            logger.warning(f"[ProcessLock] Ошибка при снятии блокировки: {e}")
    
    def _is_process_running(self, pid: int) -> bool:
        """Проверяет, запущен ли процесс с указанным PID"""
        try:
            if sys.platform == "darwin":  # macOS
                # Используем ps для проверки
                result = subprocess.run(
                    ["ps", "-p", str(pid), "-o", "pid="],
                    capture_output=True,
                    timeout=2
                )
                return result.returncode == 0 and result.stdout.strip() != b""
            elif sys.platform.startswith("linux"):
                # Linux
                result = subprocess.run(
                    ["ps", "-p", str(pid), "-o", "pid="],
                    capture_output=True,
                    timeout=2
                )
                return result.returncode == 0 and result.stdout.strip() != b""
            else:
                # Windows или другая система
                try:
                    os.kill(pid, 0)  # Отправляем сигнал 0 (проверка существования)
                    return True
                except OSError:
                    return False
        except Exception:
            return False
    
    def force_cleanup(self):
        """Принудительная очистка: убивает все процессы и удаляет lock файл"""
        try:
            killed = self._kill_all_bot_processes()
            if self.lock_file_path.exists():
                self.lock_file_path.unlink()
            logger.info(f"[ProcessLock] Принудительная очистка: остановлено {killed} процессов, lock файл удален")
        except Exception as e:
            logger.error(f"[ProcessLock] Ошибка при принудительной очистке: {e}")
    
    def __enter__(self):
        """Контекстный менеджер"""
        if not self.acquire():
            raise RuntimeError("Не удалось получить блокировку процесса")
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Выход из контекстного менеджера"""
        self.release()

class GracefulShutdown:
    """Обработчик graceful shutdown"""
    def __init__(self, process_lock=None):
        self.shutdown = False
        self.bot = None
        self.process_lock = process_lock
        # Не устанавливаем обработчики сигналов здесь - они устанавливаются в __main__
        # чтобы сначала удалить lock файл

    def set_bot(self, bot):
        """Установить ссылку на бота для остановки"""
        self.bot = bot
    
    def set_process_lock(self, process_lock):
        """Установить ссылку на process lock для удаления при shutdown"""
        self.process_lock = process_lock

    def _signal_handler(self, signum, frame):
        logger.info(f"\n[Shutdown] Получен сигнал {signum} (Ctrl+C). Завершение работы...")
        self.shutdown = True
        # Останавливаем бота напрямую, если он доступен
        if self.bot:
            self.bot.is_running = False
        # Удаляем lock файл
        if self.process_lock:
            self.process_lock.release()

async def main():
    """Главная функция с улучшенным управлением и мониторингом"""
    
    # Проверка наличия .env файла
    import os
    env_file_path = "/Users/andriy/Desktop/ASTER0/.env"
    if not os.path.exists(env_file_path):
        logger.warning(f"[Startup] .env файл не найден по пути {env_file_path}. Убедитесь, что переменные окружения установлены.")
        logger.warning("[Startup] Обязательные переменные: BSC_PRIVATE_KEY, HYPERLIQUID_API_KEY, HYPERLIQUID_SECRET")
    
    # Валидация конфигурации
    if not validate_config():
        logger.error("Configuration validation failed. Exiting.")
        logger.error("Проверьте наличие всех обязательных переменных окружения в .env файле.")
        return
    
    # Очистка старых логов при запуске
    log_config = CONFIG.get("logging", {})
    if log_config.get("cleanup_on_start", True):
        log_file_path_cleanup = CONFIG.get("log_file_path", "/Users/andriy/Desktop/ASTER0/trading_bot.log")
        keep_days = log_config.get("keep_days", 7)
        max_files = log_config.get("max_log_files", 10)
        additional_logs = ["/Users/andriy/Desktop/ASTER0/trading_events.log"]
        
        logger.info(f"[Startup] Очистка старых логов (храним {keep_days} дней, макс. {max_files} файлов)...")
        cleanup_old_logs(log_file_path_cleanup, keep_days, max_files, additional_logs)
    
    logger.info("STARTING REAL TRADING BOT")
    logger.info("LIVE TRADING MODE - Real trades enabled")
    
    # Получаем process_lock из глобального контекста (передается через замыкание)
    # Если не передан - создаем заглушку
    process_lock = getattr(main, '_process_lock', None)
    
    shutdown_handler = GracefulShutdown(process_lock=process_lock)
    bot: Optional[RealTradingBot] = None
    web_monitor: Optional[WebMonitor] = None
    caffeine: Optional[CaffeineManager] = None
    
    # Активация кофеина (предотвращение сна)
    try:
        caffeine = CaffeineManager()
        caffeine.start()
    except Exception as e:
        logger.warning(f"[Startup] Не удалось активировать кофеин: {e}. Продолжаем работу.")
        caffeine = None
    
    try:
        # Инициализация бота
        bot = RealTradingBot()
        
        # Передаем ссылку на бота в shutdown handler для корректной остановки
        shutdown_handler.set_bot(bot)
        
        # Запуск веб-монитора (если включен)
        if CONFIG.get("web_monitor_enabled", True):
            try:
                web_port = CONFIG.get("web_monitor_port", 5000)
                web_host = CONFIG.get("web_monitor_host", "0.0.0.0")
                create_public_url = CONFIG.get("web_monitor_create_public_url", False)
                web_monitor = WebMonitor(bot_instance=bot, port=web_port, host=web_host)
                web_monitor.start(create_public_url=create_public_url)
                logger.info(f"🌐 Web monitor доступен по адресу: http://localhost:{web_port}")
            except Exception as e:
                logger.error(f"Не удалось запустить веб-монитор: {e}")
                web_monitor = None
        else:
            logger.info("Web monitor отключен в конфигурации")
            web_monitor = None
        
        # Запуск основной торговой логики
        logger.info("LIVE TRADING MODE - Real trades enabled")
        logger.info("Для остановки бота нажмите Ctrl+C")
        logger.info("[Startup] Запуск основной торговой логики...")
        try:
            logger.info("[Startup] Вызов bot.start_real_trading()...")
            await bot.start_real_trading()
            logger.info("[Startup] bot.start_real_trading() завершился (не должно произойти в нормальном режиме)")
        except Exception as trading_error:
            logger.error(f"[Startup] ❌ КРИТИЧЕСКАЯ ОШИБКА в start_real_trading: {trading_error}", exc_info=True)
            raise
        except BaseException as base_error:
            logger.critical(f"[Startup] ❌ БАЗОВОЕ ИСКЛЮЧЕНИЕ в start_real_trading: {base_error}", exc_info=True)
            raise
            
    except KeyboardInterrupt:
        logger.info("\n[Shutdown] Получен сигнал остановки (Ctrl+C). Завершение работы...")
        if bot:
            bot.is_running = False
    except Exception as e:
        logger.error(f"Bot crashed with error: {e}", exc_info=True)
        logger.error(f"[Crash] Тип ошибки: {type(e).__name__}")
        logger.error(f"[Crash] Сообщение: {str(e)}")
        import traceback
        logger.error(f"[Crash] Traceback:\n{traceback.format_exc()}")
        # Отправка уведомления об ошибке
        if bot and hasattr(bot, 'send_alert'):
            try:
                await bot.send_alert(f"Bot crashed: {str(e)}")
            except Exception as alert_error:
                logger.warning(f"[Crash] Не удалось отправить уведомление: {alert_error}")
        raise
    finally:
        # Graceful shutdown
        logger.info("[Shutdown] Выполняется корректное завершение работы...")
        
        # Останавливаем бота (если еще не остановлен)
        if bot:
            logger.info("[Shutdown] Остановка бота...")
            bot.is_running = False
            try:
                await bot.cleanup()
            except Exception as e:
                logger.error(f"[Shutdown] Ошибка при cleanup бота: {e}", exc_info=True)
        
        # Останавливаем веб-монитор
        if web_monitor:
            logger.info("[Shutdown] Остановка веб-монитора...")
            try:
                web_monitor.stop()
            except Exception as e:
                logger.error(f"[Shutdown] Ошибка при остановке веб-монитора: {e}")
        
        # Деактивируем кофеин
        if caffeine:
            logger.info("[Shutdown] Деактивация кофеина...")
            try:
                caffeine.stop()
            except Exception as e:
                logger.error(f"[Shutdown] Ошибка при деактивации кофеина: {e}")
        
        logger.info("[Shutdown] ✅ Завершение работы завершено успешно")

if __name__ == "__main__":
    # Проверка на параллельный запуск
    lock_file_path = CONFIG.get("lock_file_path", "/tmp/trading_bot.lock")
    process_lock = ProcessLock(lock_file_path)
    
    if not process_lock.acquire():
        logger.error("[Startup] ❌ Не удалось запустить бота: уже запущен другой экземпляр!")
        logger.error("[Startup] Остановите существующий процесс или удалите файл блокировки:")
        logger.error(f"[Startup]   rm {lock_file_path}")
        sys.exit(1)
    
    try:
        # Передаем process_lock в main через замыкание
        # (используем атрибут функции для передачи контекста)
        main._process_lock = process_lock
        
        # Регистрируем обработчик для удаления lock файла при выходе
        def cleanup_lock(signum=None, frame=None):
            logger.info(f"[Shutdown] Получен сигнал {signum}. Удаляем lock файл...")
            process_lock.release()
            if signum:
                sys.exit(0)
        
        signal.signal(signal.SIGINT, cleanup_lock)
        signal.signal(signal.SIGTERM, cleanup_lock)
        
        # Запускаем основную функцию с обработкой всех исключений
        logger.info("[Startup] Запуск async event loop...")
        try:
            asyncio.run(main())
        except RuntimeError as e:
            if "Event loop is closed" in str(e):
                logger.warning("[Shutdown] Event loop закрыт, это нормально при завершении")
            else:
                logger.critical(f"Runtime error in asyncio.run: {e}", exc_info=True)
                raise
        except BaseException as e:
            logger.critical(f"Base exception in asyncio.run: {e}", exc_info=True)
            raise
        
    except KeyboardInterrupt:
        logger.info("[Shutdown] Получен KeyboardInterrupt")
        process_lock.release()
        sys.exit(0)
    except Exception as e:
        logger.critical(f"Critical error in main: {e}", exc_info=True)
        process_lock.release()
        sys.exit(1)
    finally:
        # Гарантируем удаление lock файла при любом выходе
        process_lock.release()
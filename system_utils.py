"""
Утилиты для работы с системой: кофеин, предотвращение сна и т.д.
"""

import subprocess
import platform
import logging
import ctypes
import sys
import threading
import time

logger = logging.getLogger("system_utils")


class CaffeineManager:
    """Менеджер для предотвращения сна системы (кофеин)"""
    
    def __init__(self):
        self.is_active = False
        self.process = None
        self.system = platform.system()
        self.mouse_activity_thread = None
        self.mouse_activity_running = False
    
    def start(self):
        """Запуск кофеина (предотвращение сна, включая закрытую крышку)"""
        try:
            if self.system == "Darwin":  # macOS
                # Используем агрессивные флаги caffeinate для предотвращения сна даже при закрытой крышке:
                # -d: предотвращает сон диска
                # -i: предотвращает idle sleep (сон при простое)
                # -m: предотвращает сон дисплея
                # -s: предотвращает сон системы при работе от сети (AC power)
                # -u: предотвращает сон системы (требует активного пользователя, работает даже при закрытой крышке если есть внешние устройства)
                # Комбинация этих флагов максимально предотвращает сон
                self.process = subprocess.Popen(
                    ["caffeinate", "-d", "-i", "-m", "-s", "-u"],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE
                )
                self.is_active = True
                logger.info("[Caffeine] ✅ Кофеин активирован с максимальной защитой (MacBook не будет засыпать даже при закрытой крышке)")
                
                # Дополнительно: настраиваем pmset для предотвращения сна при закрытой крышке
                # Это работает если MacBook подключен к внешнему монитору/клавиатуре
                try:
                    # Проверяем текущие настройки
                    result = subprocess.run(
                        ["pmset", "-g"],
                        capture_output=True,
                        text=True,
                        timeout=5
                    )
                    logger.debug(f"[Caffeine] Текущие настройки pmset: {result.stdout[:200]}")
                    
                    # Примечание: полное отключение сна через pmset требует sudo,
                    # поэтому полагаемся на caffeinate с максимальными флагами
                    logger.info("[Caffeine] 💡 Совет: для работы при закрытой крышке подключи внешний монитор/клавиатуру")
                except Exception as e:
                    logger.debug(f"[Caffeine] Не удалось проверить pmset: {e}")
                
                # Запускаем фоновый поток для эмуляции активности мыши
                # Это предотвращает сон даже если мышь физически не двигается
                self._start_mouse_activity_emulation()
                
            elif self.system == "Linux":
                # Для Linux используем systemd-inhibit или xdg-screensaver (если доступен)
                try:
                    # Пробуем systemd-inhibit (системный способ)
                    self.process = subprocess.Popen(
                        ["systemd-inhibit", "--what=idle:sleep", "--why=Trading bot running", "--mode=block", "sleep", "infinity"],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE
                    )
                    self.is_active = True
                    logger.info("[Caffeine] ✅ Кофеин активирован (systemd-inhibit)")
                except FileNotFoundError:
                    logger.warning("[Caffeine] systemd-inhibit не найден, кофеин не активирован")
                    # Можно попробовать xdg-screensaver, но это работает только для GUI
                    self.is_active = False
                    
            elif self.system == "Windows":
                # Для Windows используем SetThreadExecutionState API
                try:
                    # ES_CONTINUOUS | ES_SYSTEM_REQUIRED | ES_AWAYMODE_REQUIRED
                    # ES_SYSTEM_REQUIRED - система не уйдет в спящий режим
                    # ES_AWAYMODE_REQUIRED - предотвращает away mode (не всегда работает на домашних версиях)
                    ES_CONTINUOUS = 0x80000000
                    ES_SYSTEM_REQUIRED = 0x00000001
                    ES_AWAYMODE_REQUIRED = 0x00000040
                    
                    kernel32 = ctypes.windll.kernel32
                    result = kernel32.SetThreadExecutionState(
                        ES_CONTINUOUS | ES_SYSTEM_REQUIRED | ES_AWAYMODE_REQUIRED
                    )
                    if result:
                        self.is_active = True
                        logger.info("[Caffeine] ✅ Кофеин активирован (Windows API)")
                    else:
                        logger.warning("[Caffeine] Не удалось активировать кофеин на Windows")
                except Exception as e:
                    logger.warning(f"[Caffeine] Ошибка активации кофеина на Windows: {e}")
            else:
                logger.warning(f"[Caffeine] Неподдерживаемая система: {self.system}")
                
        except Exception as e:
            logger.error(f"[Caffeine] Ошибка запуска кофеина: {e}")
            self.is_active = False
    
    def _start_mouse_activity_emulation(self):
        """Запуск фонового потока для эмуляции активности мыши (предотвращает сон при закрытой крышке)"""
        if self.system != "Darwin":
            return  # Только для macOS
        
        self.mouse_activity_running = True
        
        def mouse_activity_loop():
            """Периодически эмулирует движение мыши через AppleScript"""
            while self.mouse_activity_running:
                try:
                    # Используем AppleScript для перемещения курсора на 1 пиксель и обратно
                    # Это эмулирует активность пользователя и предотвращает сон
                    script = '''
                    tell application "System Events"
                        set currentPosition to position of mouse
                        set x to item 1 of currentPosition
                        set y to item 2 of currentPosition
                        -- Перемещаем на 1 пиксель вправо
                        set position of mouse to {x + 1, y}
                        delay 0.01
                        -- Возвращаем обратно
                        set position of mouse to {x, y}
                    end tell
                    '''
                    
                    subprocess.run(
                        ["osascript", "-e", script],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        timeout=5
                    )
                    
                    # Ждем 45 секунд перед следующим движением
                    # Это достаточно часто, чтобы система не заснула, но не слишком навязчиво
                    for _ in range(45):
                        if not self.mouse_activity_running:
                            break
                        time.sleep(1)
                        
                except subprocess.TimeoutExpired:
                    logger.debug("[Caffeine] Таймаут при эмуляции активности мыши")
                except Exception as e:
                    logger.debug(f"[Caffeine] Ошибка эмуляции активности мыши: {e}")
                    # При ошибке ждем немного и пробуем снова
                    time.sleep(5)
        
        self.mouse_activity_thread = threading.Thread(
            target=mouse_activity_loop,
            daemon=True,
            name="MouseActivityEmulator"
        )
        self.mouse_activity_thread.start()
        logger.info("[Caffeine] ✅ Эмуляция активности мыши запущена (каждые 45 сек) для предотвращения сна при закрытой крышке")
    
    def stop(self):
        """Остановка кофеина"""
        # Останавливаем эмуляцию активности мыши
        self.mouse_activity_running = False
        if self.mouse_activity_thread and self.mouse_activity_thread.is_alive():
            self.mouse_activity_thread.join(timeout=2)
        
        try:
            if self.process:
                if self.system == "Darwin":
                    # Завершаем процесс caffeinate
                    self.process.terminate()
                    self.process.wait(timeout=5)
                elif self.system == "Linux":
                    self.process.terminate()
                    self.process.wait(timeout=5)
                elif self.system == "Windows":
                    # Для Windows восстанавливаем нормальное состояние
                    try:
                        ES_CONTINUOUS = 0x80000000
                        kernel32 = ctypes.windll.kernel32
                        kernel32.SetThreadExecutionState(ES_CONTINUOUS)
                    except:
                        pass
                
                self.process = None
                self.is_active = False
                logger.info("[Caffeine] Кофеин деактивирован")
        except Exception as e:
            logger.warning(f"[Caffeine] Ошибка остановки кофеина: {e}")
    
    def __enter__(self):
        """Контекстный менеджер для использования с 'with'"""
        self.start()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Выход из контекстного менеджера"""
        self.stop()
        return False


# Глобальный экземпляр кофеина
_caffeine_manager: CaffeineManager = None


def enable_caffeine():
    """Глобальная функция для включения кофеина"""
    global _caffeine_manager
    if _caffeine_manager is None:
        _caffeine_manager = CaffeineManager()
    _caffeine_manager.start()


def disable_caffeine():
    """Глобальная функция для выключения кофеина"""
    global _caffeine_manager
    if _caffeine_manager:
        _caffeine_manager.stop()







"""
Hot-Reload Config
Поддержка SIGUSR1 для перезагрузки конфигурации без restart
"""
import signal
import logging
import importlib
from typing import Dict, Any, Optional, Callable

logger = logging.getLogger("config_hot_reload")


class ConfigHotReload:
    """
    Hot-reload конфигурации через сигнал SIGUSR1
    
    Позволяет обновлять параметры без перезапуска бота
    """
    
    def __init__(self, config_module_path: str = "config", config_dict_name: str = "CONFIG"):
        """
        Args:
            config_module_path: Путь к модулю конфигурации (например, "config")
            config_dict_name: Имя словаря конфигурации (например, "CONFIG")
        """
        self.config_module_path = config_module_path
        self.config_dict_name = config_dict_name
        self.reload_callbacks: list[Callable] = []
        self.original_handler = None
        
        # Регистрируем handler для SIGUSR1
        self.original_handler = signal.signal(signal.SIGUSR1, self._reload_handler)
        
        logger.info(
            f"[ConfigHotReload] Инициализирован: модуль={config_module_path}, "
            f"dict={config_dict_name}, SIGUSR1 handler зарегистрирован"
        )
        logger.info("[ConfigHotReload] Для перезагрузки конфигурации отправьте SIGUSR1: kill -SIGUSR1 <PID>")
    
    def _reload_handler(self, signum, frame):
        """Handler для SIGUSR1 сигнала"""
        logger.info("[ConfigHotReload] 🔄 Получен SIGUSR1, перезагружаем конфигурацию...")
        
        try:
            # Перезагружаем модуль конфигурации
            config_module = importlib.import_module(self.config_module_path)
            importlib.reload(config_module)
            
            # Обновляем CONFIG
            new_config = getattr(config_module, self.config_dict_name, None)
            
            if new_config:
                # Вызываем callbacks для обновления компонентов
                for callback in self.reload_callbacks:
                    try:
                        callback(new_config)
                    except Exception as e:
                        logger.error(f"[ConfigHotReload] Ошибка callback: {e}", exc_info=True)
                
                logger.info(
                    f"[ConfigHotReload] ✅ Конфигурация перезагружена успешно, "
                    f"callbacks вызваны: {len(self.reload_callbacks)}"
                )
            else:
                logger.error(
                    f"[ConfigHotReload] ❌ Не найден {self.config_dict_name} в модуле {self.config_module_path}"
                )
                
        except Exception as e:
            logger.error(f"[ConfigHotReload] ❌ Ошибка перезагрузки конфигурации: {e}", exc_info=True)
    
    def register_reload_callback(self, callback: Callable[[Dict[str, Any]], None]):
        """
        Зарегистрировать callback для обновления компонентов при reload
        
        Args:
            callback: Функция, которая получает новый CONFIG и обновляет компонент
        """
        self.reload_callbacks.append(callback)
        logger.debug(f"[ConfigHotReload] Зарегистрирован callback: {callback.__name__}")
    
    def cleanup(self):
        """Восстановить оригинальный signal handler"""
        if self.original_handler is not None:
            signal.signal(signal.SIGUSR1, self.original_handler)
            logger.info("[ConfigHotReload] Original signal handler восстановлен")





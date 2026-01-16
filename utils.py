import logging
import time
import os
import glob
import re
from typing import List
from datetime import datetime, timedelta

logger = logging.getLogger("utils")

class RpcRotator:
    def __init__(self, urls: List[str], timeout_sec: int):
        assert len(urls) > 0
        self.urls = urls
        self.idx = 0
        self.timeout = timeout_sec
        self._w3 = self._make_w3(self.urls[self.idx])

    def _make_w3(self, url: str):
        from web3 import Web3
        
        w3 = Web3(Web3.HTTPProvider(url, request_kwargs={"timeout": self.timeout}))
        
        # Для BSC нужно добавить POA middleware (BSC использует POA консенсус)
        try:
            # Пробуем новый способ (web3 >= 6.0)
            from web3.middleware import ExtraDataToPOAMiddleware
            w3.middleware_onion.inject(ExtraDataToPOAMiddleware, layer=0)
            logger.debug("[RPC] POA middleware добавлен (ExtraDataToPOAMiddleware)")
        except (ImportError, AttributeError):
            try:
                # Старый способ (web3 < 6.0)
                from web3.middleware import geth_poa_middleware
                w3.middleware_onion.inject(geth_poa_middleware, layer=0)
                logger.debug("[RPC] POA middleware добавлен (geth_poa_middleware)")
            except ImportError:
                try:
                    # Альтернативный способ
                    from web3.middleware import extra_poa_middleware
                    w3.middleware_onion.inject(extra_poa_middleware, layer=0)
                    logger.debug("[RPC] POA middleware добавлен (extra_poa_middleware)")
                except ImportError:
                    logger.warning("[RPC] POA middleware not available, continuing without it")
        
        return w3

    def current_w3(self):
        return self._w3

    def rotate(self):
        self.idx = (self.idx + 1) % len(self.urls)
        url = self.urls[self.idx]
        logger.warning(f"[RPC] rotating to {url}")
        self._w3 = self._make_w3(url)
        return self._w3

class CircuitBreaker:
    def __init__(self, max_errors: int = 10, reset_timeout: int = 60, max_network_errors: int = 20):
        """
        Улучшенный Circuit Breaker:
        - Различает сетевые ошибки (не блокируют торговлю) и критические ошибки (блокируют)
        - Сетевые ошибки накапливаются отдельно и не триггерят circuit breaker
        """
        self.error_count = 0  # Критические ошибки
        self.network_error_count = 0  # Сетевые ошибки (не блокируют)
        self.max_errors = max_errors
        self.max_network_errors = max_network_errors
        self.reset_timeout = reset_timeout
        self.last_error_time = 0
        self.last_network_error_time = 0
        self.tripped = False
    
    def record_error(self, is_network_error: bool = False):
        """
        Запись ошибки
        
        Args:
            is_network_error: True для сетевых ошибок (ConnectionError, Timeout), 
                            False для критических ошибок (ошибки бизнес-логики)
        """
        if is_network_error:
            current_time = time.time()
            self.network_error_count += 1
            self.last_network_error_time = current_time
            # Автоматически сбрасываем счетчик сетевых ошибок через 5 минут
            # (проверка выполняется в should_allow_trade)
            # Сетевые ошибки не триггерят circuit breaker
            logger.debug(f"[CircuitBreaker] Network error recorded (count: {self.network_error_count}/{self.max_network_errors})")
            return
        
        # Критическая ошибка
        self.error_count += 1
        self.last_error_time = time.time()
        
        if self.error_count >= self.max_errors:
            self.tripped = True
            logger.critical(f"[CircuitBreaker] Tripped! Trading suspended. Critical errors: {self.error_count}")
    
    def should_allow_trade(self) -> bool:
        """Проверка разрешения на торговлю"""
        current_time = time.time()
        
        # Автоматически сбрасываем счетчик сетевых ошибок через 5 минут
        if self.network_error_count > 0 and self.last_network_error_time > 0:
            if current_time - self.last_network_error_time > 300:
                self.network_error_count = 0
                logger.debug("[CircuitBreaker] Network error counter reset (5 minutes passed)")
        
        # Проверяем, не превышен ли лимит сетевых ошибок (предупреждение, но не блокировка)
        if self.network_error_count >= self.max_network_errors and self.last_network_error_time > 0:
            time_since_network_error = current_time - self.last_network_error_time
            if time_since_network_error < 60:  # Блокируем только если много ошибок в последнюю минуту
                logger.warning(f"[CircuitBreaker] Many network errors ({self.network_error_count}), but allowing trade")
                # Не блокируем торговлю при сетевых ошибках - они временные
        
        # Проверяем критический circuit breaker
        if self.tripped:
            # Если last_error_time не был установлен (0), сбрасываем сразу
            if self.last_error_time == 0:
                logger.warning("[CircuitBreaker] Tripped but last_error_time=0, resetting immediately")
                self.reset()
                return True
            
            # Проверяем, прошло ли достаточно времени для сброса
            time_since_error = current_time - self.last_error_time
            # Принудительный сброс через 5 минут, даже если reset_timeout больше
            max_reset_time = max(self.reset_timeout, 300)  # Минимум 5 минут
            if time_since_error > max_reset_time:
                logger.warning(f"[CircuitBreaker] Force reset after {time_since_error:.1f}s (exceeded max {max_reset_time}s). Error count was: {self.error_count}")
                self.reset()
                return True
            elif time_since_error > self.reset_timeout:
                logger.info(f"[CircuitBreaker] Auto-reset after {time_since_error:.1f}s (timeout: {self.reset_timeout}s). Error count was: {self.error_count}")
                self.reset()
                return True
            else:
                # Логируем только раз в минуту, чтобы не засорять логи
                if not hasattr(self, '_last_log_time') or current_time - self._last_log_time > 60:
                    logger.warning(f"[CircuitBreaker] Still tripped! {time_since_error:.1f}s since last error (need {self.reset_timeout}s). Error count: {self.error_count}, last_error_time: {self.last_error_time}")
                    self._last_log_time = current_time
                return False
        
        # Сбрасываем счетчик критических ошибок через reset_timeout (если не tripped)
        if self.error_count > 0 and self.last_error_time > 0:
            if current_time - self.last_error_time > self.reset_timeout:
                old_count = self.error_count
                self.error_count = 0
                logger.info(f"[CircuitBreaker] Error count reset ({old_count} -> 0) after {self.reset_timeout}s")
        
        return True
    
    def reset(self):
        """Сброс circuit breaker"""
        self.error_count = 0
        self.network_error_count = 0
        self.tripped = False
        logger.info("[CircuitBreaker] Reset")

class DataCache:
    def __init__(self, ttl: float = 1.0):
        self.cache = {}
        self.ttl = ttl
    
    def get(self, key: str):
        """Получение данных из кэша"""
        if key in self.cache:
            data, timestamp = self.cache[key]
            if time.time() - timestamp < self.ttl:
                return data
        return None
    
    def set(self, key: str, value):
        """Сохранение данных в кэш"""
        self.cache[key] = (value, time.time())


def cleanup_old_logs(log_file_path: str = "/Users/andriy/Desktop/ASTER0/trading_bot.log", keep_days: int = 7, max_files: int = 10, 
                     additional_log_files: List[str] = None):
    """
    Очистка старых логов при запуске бота
    
    Args:
        log_file_path: Путь к основному файлу логов
        keep_days: Количество дней для хранения логов
        max_files: Максимальное количество файлов логов (включая ротированные)
        additional_log_files: Дополнительные файлы логов для очистки
    """
    try:
        # КРИТИЧЕСКОЕ: Очистка содержимого основного файла логов
        # Удаляем строки старше keep_days из основного файла
        if os.path.exists(log_file_path):
            try:
                cutoff_date = datetime.now() - timedelta(days=keep_days)
                cutoff_timestamp = cutoff_date.strftime('%Y-%m-%d')
                
                # Читаем все строки
                with open(log_file_path, 'r', encoding='utf-8') as f:
                    all_lines = f.readlines()
                
                # Фильтруем строки - оставляем только те, что новее cutoff_date
                # Формат лога: 2025-12-15 14:09:08 | ...
                filtered_lines = []
                removed_count = 0
                
                for line in all_lines:
                    # Проверяем дату в начале строки
                    if len(line) >= 10:
                        log_date = line[:10]  # Первые 10 символов - дата YYYY-MM-DD
                        try:
                            log_datetime = datetime.strptime(log_date, '%Y-%m-%d')
                            if log_datetime >= cutoff_date:
                                filtered_lines.append(line)
                            else:
                                removed_count += 1
                        except ValueError:
                            # Если не удалось распарсить дату, оставляем строку (заголовки и т.д.)
                            filtered_lines.append(line)
                    else:
                        # Короткие строки оставляем
                        filtered_lines.append(line)
                
                # Если были удалены строки, перезаписываем файл
                if removed_count > 0:
                    with open(log_file_path, 'w', encoding='utf-8') as f:
                        f.writelines(filtered_lines)
                    
                    logger.info(f"[LogCleanup] Очищено {removed_count} старых строк из {log_file_path} "
                              f"(оставлено {len(filtered_lines)} строк за последние {keep_days} дней)")
            except Exception as e:
                logger.warning(f"[LogCleanup] Не удалось очистить содержимое {log_file_path}: {e}")
        
        # Очистка ротированных файлов и дополнительных файлов
        base_dir = os.path.dirname(log_file_path) if os.path.dirname(log_file_path) else "."
        log_filename = os.path.basename(log_file_path)
        log_name_without_ext = os.path.splitext(log_filename)[0]
        log_ext = os.path.splitext(log_filename)[1] or ".log"
        
        # Находим все файлы логов (основной + ротированные)
        log_pattern = os.path.join(base_dir, f"{log_name_without_ext}{log_ext}*")
        log_files = glob.glob(log_pattern)
        
        if not log_files:
            logger.debug(f"[LogCleanup] Логи не найдены: {log_pattern}")
            return
        
        # Сортируем файлы по времени модификации (новые первыми)
        log_files_with_time = []
        for log_file in log_files:
            try:
                mtime = os.path.getmtime(log_file)
                log_files_with_time.append((log_file, mtime))
            except OSError:
                continue
        
        log_files_with_time.sort(key=lambda x: x[1], reverse=True)
        
        current_time = time.time()
        cutoff_time = current_time - (keep_days * 24 * 3600)
        deleted_count = 0
        deleted_size = 0
        
        # КРИТИЧЕСКОЕ: При запуске удаляем ВСЕ ротированные файлы (trading_bot.log.1, .log.2 и т.д.)
        # Оставляем только основной файл (trading_bot.log) для нового запуска
        # Это гарантирует чистый старт без накопления старых логов
        main_log_basename = os.path.basename(log_file_path)
        
        for log_file, mtime in log_files_with_time:
            log_basename = os.path.basename(log_file)
            
            # Пропускаем основной файл логов - его не удаляем (если только он не очень старый)
            if log_basename == main_log_basename:
                # Проверяем возраст основного файла - удаляем только если старше keep_days
                if mtime < cutoff_time:
                    try:
                        file_size = os.path.getsize(log_file)
                        os.remove(log_file)
                        deleted_count += 1
                        deleted_size += file_size
                        logger.info(f"[LogCleanup] Удален старый основной лог: {log_basename} "
                                  f"(возраст: {(current_time - mtime) / 86400:.1f} дней, размер: {file_size / 1024:.1f} KB)")
                    except OSError as e:
                        logger.warning(f"[LogCleanup] Не удалось удалить {log_file}: {e}")
                continue
            
            # Проверяем, является ли файл ротированным (имеет паттерн .log.N, где N - число)
            # Ротированные файлы имеют формат: trading_bot.log.1, trading_bot.log.2 и т.д.
            # Проверяем, что файл начинается с основного имени+расширения и заканчивается на .число
            base_name_with_ext = log_name_without_ext + log_ext
            if log_basename.startswith(base_name_with_ext + '.') and log_basename[len(base_name_with_ext) + 1:].isdigit():
                # Это ротированный файл - удаляем его при запуске
                try:
                    file_size = os.path.getsize(log_file)
                    os.remove(log_file)
                    deleted_count += 1
                    deleted_size += file_size
                    logger.info(f"[LogCleanup] Удален ротированный лог при запуске: {log_basename} "
                              f"(размер: {file_size / 1024:.1f} KB)")
                except OSError as e:
                    logger.warning(f"[LogCleanup] Не удалось удалить {log_file}: {e}")
            else:
                # Другие файлы - проверяем только по возрасту
                if mtime < cutoff_time:
                    try:
                        file_size = os.path.getsize(log_file)
                        os.remove(log_file)
                        deleted_count += 1
                        deleted_size += file_size
                        logger.info(f"[LogCleanup] Удален старый лог: {log_basename} "
                                  f"(возраст: {(current_time - mtime) / 86400:.1f} дней, размер: {file_size / 1024:.1f} KB)")
                    except OSError as e:
                        logger.warning(f"[LogCleanup] Не удалось удалить {log_file}: {e}")
        
        # Очистка дополнительных файлов логов
        if additional_log_files:
            for additional_log in additional_log_files:
                if os.path.exists(additional_log):
                    try:
                        mtime = os.path.getmtime(additional_log)
                        if mtime < cutoff_time:
                            file_size = os.path.getsize(additional_log)
                            os.remove(additional_log)
                            deleted_count += 1
                            deleted_size += file_size
                            logger.info(f"[LogCleanup] Удален старый лог: {os.path.basename(additional_log)} "
                                      f"(возраст: {(current_time - mtime) / 86400:.1f} дней, размер: {file_size / 1024:.1f} KB)")
                    except OSError as e:
                        logger.warning(f"[LogCleanup] Не удалось удалить {additional_log}: {e}")
        
        if deleted_count > 0:
            logger.info(f"[LogCleanup] ✅ Очистка завершена: удалено {deleted_count} файлов, "
                       f"освобождено {deleted_size / 1024 / 1024:.2f} MB")
        else:
            logger.debug(f"[LogCleanup] Старые логи не найдены (храним {keep_days} дней, макс. {max_files} файлов)")
        
        # Показываем оставшиеся файлы
        remaining_files = [f for f, _ in log_files_with_time if os.path.exists(f)]
        if remaining_files:
            logger.debug(f"[LogCleanup] Осталось файлов логов: {len(remaining_files)}")
            for log_file in remaining_files[:5]:  # Показываем первые 5
                try:
                    mtime = os.path.getmtime(log_file)
                    file_size = os.path.getsize(log_file)
                    age_days = (current_time - mtime) / 86400
                    logger.debug(f"[LogCleanup]   - {os.path.basename(log_file)}: "
                               f"{file_size / 1024:.1f} KB, возраст: {age_days:.1f} дней")
                except OSError:
                    pass
        
    except Exception as e:
        logger.error(f"[LogCleanup] Ошибка при очистке логов: {e}", exc_info=True)
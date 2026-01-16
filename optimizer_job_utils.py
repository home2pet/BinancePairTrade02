"""
Утилиты для работы с job queue и атомарными операциями
"""

import json
import os
import time
import uuid
import logging
from pathlib import Path
from typing import Dict, Any, Optional, List
from contextlib import contextmanager
from datetime import datetime, timezone

logger = logging.getLogger("optimizer_job_utils")


def ensure_directories(base_dir: Path) -> Dict[str, Path]:
    """
    Создать необходимые директории для job queue.
    
    Returns:
        Словарь с путями к директориям
    """
    dirs = {
        'pending': base_dir / "jobs" / "pending",
        'running': base_dir / "jobs" / "running",
        'done': base_dir / "jobs" / "done",
        'failed': base_dir / "jobs" / "failed",
        'locks': base_dir / "locks",
        'reports': base_dir / "reports",
        'candidates': base_dir / ".." / "profiles" / "candidates",
        'deployed': base_dir / ".." / "profiles" / "deployed",
    }
    
    for dir_path in dirs.values():
        dir_path.mkdir(parents=True, exist_ok=True)
    
    return dirs


def atomic_write_json(filepath: Path, data: Dict[str, Any]) -> None:
    """
    Атомарная запись JSON файла (tmp -> rename).
    
    Args:
        filepath: Путь к файлу для записи
        data: Данные для записи
    """
    # Создаем директорию если не существует (ДО записи файла)
    filepath.parent.mkdir(parents=True, exist_ok=True)
    
    # Используем абсолютный путь для tmp файла
    tmp_path = filepath.parent / (filepath.name + '.tmp')
    
    # Удаляем старый tmp файл если существует
    if tmp_path.exists():
        try:
            tmp_path.unlink()
        except:
            pass
    
    try:
        # Записываем во временный файл
        # Открываем файл явно и закрываем после fsync для надежности
        f = open(tmp_path, 'w', encoding='utf-8')
        try:
            json.dump(data, f, indent=2, default=str, ensure_ascii=False)
            f.flush()
            # Проверяем что файловый дескриптор валиден перед fsync
            if f.fileno() >= 0:
                try:
                    os.fsync(f.fileno())  # Принудительная запись на диск
                except (OSError, IOError) as sync_err:
                    # Если fsync не удался, продолжаем - файл все равно записан
                    logger.warning(f"[JobUtils] fsync failed for {tmp_path}: {sync_err}")
        finally:
            f.close()
        
        # Проверяем, что временный файл существует перед переименованием
        if not tmp_path.exists():
            raise IOError(f"Временный файл {tmp_path} не существует после записи")
        
        # Атомарное переименование
        os.replace(str(tmp_path), str(filepath))
        
        # Проверяем, что файл успешно создан
        if not filepath.exists():
            raise IOError(f"Файл {filepath} не существует после переименования")
        
    except Exception as e:
        # Удаляем временный файл при ошибке
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except:
                pass
        raise


def atomic_read_json(filepath: Path) -> Optional[Dict[str, Any]]:
    """
    Безопасное чтение JSON файла (игнорирует частичные файлы).
    
    Args:
        filepath: Путь к файлу для чтения
    
    Returns:
        Данные из файла или None если файл не существует/невалиден
    """
    if not filepath.exists():
        return None
    
    # Проверяем, что это не временный файл
    if filepath.suffix == '.tmp':
        logger.debug(f"[JobUtils] Пропускаем временный файл: {filepath}")
        return None
    
    try:
        with open(filepath, 'r', encoding='utf-8') as f:
            data = json.load(f)
        return data
    except (json.JSONDecodeError, IOError) as e:
        logger.warning(f"[JobUtils] Ошибка чтения {filepath}: {e}")
        return None


def write_lock_file(lock_path: Path, lock_data: dict) -> None:
    """
    Простая запись lock файла без атомарности.
    
    Lock файлы не требуют атомарной записи или fsync.
    Им достаточно простого существования с timestamp и PID.
    
    Args:
        lock_path: Путь к lock файлу
        lock_data: Данные для записи (dict с pid, timestamp, created_at)
    """
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_path, "w", encoding="utf-8") as f:
        json.dump(lock_data, f, indent=2, default=str, ensure_ascii=False)


@contextmanager
def file_lock(lock_path: Path, timeout_sec: int = 3600, stale_threshold_sec: int = 7200):
    """
    Контекстный менеджер для файловой блокировки.
    
    Args:
        lock_path: Путь к файлу блокировки
        timeout_sec: Таймаут ожидания блокировки (если уже занята)
        stale_threshold_sec: Время, после которого блокировка считается устаревшей
    
    Yields:
        True если блокировка получена
    
    Raises:
        TimeoutError: Если блокировка не получена за timeout_sec
    """
    lock_acquired = False
    lock_dir = lock_path.parent
    lock_dir.mkdir(parents=True, exist_ok=True)
    
    try:
        # Проверяем существующую блокировку
        if lock_path.exists():
            try:
                with open(lock_path, 'r') as f:
                    lock_data = json.load(f)
                lock_pid = lock_data.get('pid')
                lock_timestamp = lock_data.get('timestamp', 0)
                
                # Проверяем, что процесс еще жив
                if lock_pid:
                    try:
                        os.kill(lock_pid, 0)  # Проверка существования процесса
                        # Процесс жив
                        elapsed = time.time() - lock_timestamp
                        if elapsed < stale_threshold_sec:
                            # Блокировка валидна, ждем timeout
                            start_wait = time.time()
                            while time.time() - start_wait < timeout_sec:
                                if not lock_path.exists():
                                    break
                                time.sleep(1)
                            
                            if lock_path.exists():
                                raise TimeoutError(f"Блокировка {lock_path} не освобождена за {timeout_sec} сек")
                    except ProcessLookupError:
                        # Процесс не существует, удаляем устаревшую блокировку
                        logger.warning(f"[JobUtils] Удаляем устаревшую блокировку от PID {lock_pid}")
                        if lock_path.exists():
                            try:
                                lock_path.unlink()
                            except Exception as e:
                                logger.warning(f"[JobUtils] Не удалось удалить устаревшую блокировку: {e}")
                    except PermissionError:
                        # Нет прав для проверки процесса, пропускаем
                        pass
                else:
                    # Нет PID, проверяем только timestamp
                    elapsed = time.time() - lock_timestamp
                    if elapsed >= stale_threshold_sec:
                        logger.warning(f"[JobUtils] Удаляем устаревшую блокировку (timestamp: {lock_timestamp})")
                        if lock_path.exists():
                            try:
                                lock_path.unlink()
                            except Exception as e:
                                logger.warning(f"[JobUtils] Не удалось удалить устаревшую блокировку: {e}")
                    elif elapsed < stale_threshold_sec:
                        raise TimeoutError(f"Блокировка {lock_path} активна (timestamp: {lock_timestamp})")
            except (json.JSONDecodeError, IOError):
                # Файл блокировки поврежден, удаляем его (если существует)
                logger.warning(f"[JobUtils] Файл блокировки поврежден, удаляем: {lock_path}")
                if lock_path.exists():
                    try:
                        lock_path.unlink()
                    except Exception as e:
                        logger.warning(f"[JobUtils] Не удалось удалить поврежденный lock файл: {e}")
        
        # Создаем блокировку
        lock_data = {
            'pid': os.getpid(),
            'timestamp': time.time(),
            'created_at': datetime.now(timezone.utc).isoformat()
        }
        
        write_lock_file(lock_path, lock_data)
        lock_acquired = True
        logger.debug(f"[Lock] acquired {lock_path.name} pid={os.getpid()}")
        
        yield True
    
    finally:
        # Освобождаем блокировку
        if lock_acquired and lock_path.exists():
            try:
                lock_path.unlink()
                logger.debug(f"[Lock] released {lock_path.name}")
            except Exception as e:
                logger.warning(f"[JobUtils] Ошибка удаления блокировки {lock_path}: {e}")


def generate_job_id() -> str:
    """Сгенерировать уникальный ID для job"""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    unique_id = str(uuid.uuid4())[:8]
    return f"{timestamp}_{unique_id}"


def create_job_filename(job_id: str) -> str:
    """Создать имя файла для job"""
    return f"job_{job_id}.json"


def move_job_file(source_dir: Path, dest_dir: Path, job_filename: str) -> bool:
    """
    Атомарно переместить job файл из одной директории в другую.
    
    Args:
        source_dir: Исходная директория
        dest_dir: Целевая директория
        job_filename: Имя файла job
    
    Returns:
        True если перемещение успешно
    """
    source_path = source_dir / job_filename
    dest_path = dest_dir / job_filename
    
    if not source_path.exists():
        logger.warning(f"[JobUtils] Job файл не найден: {source_path}")
        return False
    
    try:
        # Атомарное перемещение
        os.replace(str(source_path), str(dest_path))
        return True
    except Exception as e:
        logger.error(f"[JobUtils] Ошибка перемещения job {job_filename}: {e}")
        return False


def list_jobs(job_dir: Path, sort_by_time: bool = True) -> List[Path]:
    """
    Получить список job файлов в директории.
    
    Args:
        job_dir: Директория с job файлами
        sort_by_time: Сортировать по времени создания (старые первые)
    
    Returns:
        Список путей к job файлам
    """
    if not job_dir.exists():
        return []
    
    jobs = [p for p in job_dir.iterdir() if p.suffix == '.json' and 'job_' in p.name]
    
    if sort_by_time:
        # Сортируем по времени создания файла (старые первые)
        jobs.sort(key=lambda p: p.stat().st_mtime)
    
    return jobs


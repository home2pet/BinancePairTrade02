"""
State Manager
Версионирование состояния с checksum validation для integrity
"""
import json
import hashlib
import logging
import time
from pathlib import Path
from typing import Dict, Optional, Any, List
from datetime import datetime

logger = logging.getLogger("state_manager")


class StateManager:
    """
    Менеджер состояния с версионированием и checksum validation
    
    Обеспечивает:
    - Versioning состояния для rollback при ошибках
    - Checksum validation для integrity
    - Snapshot history для восстановления
    """
    
    def __init__(self, state_dir: Path = None):
        if state_dir is None:
            state_dir = Path("./state_snapshots")
        
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(exist_ok=True)
        self.version = 1
        self.max_snapshots = 100  # Храним последние 100 snapshots
    
    def save_state(self, state_data: Dict[str, Any], version: Optional[int] = None) -> Path:
        """
        Сохранить state с versioning и checksum
        
        Args:
            state_data: Данные состояния для сохранения
            version: Версия состояния (автоматически увеличивается если None)
        
        Returns:
            Path к сохраненному файлу
        """
        try:
            if version is None:
                version = self.version
                self.version += 1
            
            # Добавляем метаданные
            state_with_meta = {
                'version': version,
                'timestamp': datetime.utcnow().isoformat(),
                'timestamp_unix': time.time(),
                'data': state_data
            }
            
            # Рассчитываем checksum
            state_json = json.dumps(state_with_meta, sort_keys=True, default=str)
            checksum = hashlib.sha256(state_json.encode()).hexdigest()
            state_with_meta['checksum'] = checksum
            
            # Сохраняем в файл
            filename = f"state_v{version}_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json"
            filepath = self.state_dir / filename
            
            with open(filepath, 'w') as f:
                json.dump(state_with_meta, f, indent=2, default=str)
            
            logger.info(
                f"[StateManager] State saved: {filepath.name}, "
                f"version: {version}, checksum: {checksum[:8]}"
            )
            
            # Очищаем старые snapshots
            self._cleanup_old_snapshots()
            
            return filepath
            
        except Exception as e:
            logger.error(f"[StateManager] Ошибка сохранения state: {e}", exc_info=True)
            raise
    
    def load_state(self, filepath: Optional[Path] = None, validate: bool = True) -> Optional[Dict[str, Any]]:
        """
        Загрузить state с checksum validation
        
        Args:
            filepath: Путь к файлу (если None, загружается latest)
            validate: Валидировать checksum (по умолчанию True)
        
        Returns:
            Данные состояния или None при ошибке
        """
        try:
            if filepath is None:
                # Загружаем latest
                files = sorted(self.state_dir.glob("state_v*.json"))
                if not files:
                    logger.warning("[StateManager] Нет сохраненных snapshots")
                    return None
                filepath = files[-1]
            
            with open(filepath, 'r') as f:
                state_with_meta = json.load(f)
            
            # Валидируем checksum
            if validate:
                saved_checksum = state_with_meta.pop('checksum')
                state_json = json.dumps(state_with_meta, sort_keys=True, default=str)
                calculated_checksum = hashlib.sha256(state_json.encode()).hexdigest()
                
                if saved_checksum != calculated_checksum:
                    logger.error(
                        f"[StateManager] ❌ Checksum mismatch для {filepath.name}: "
                        f"saved={saved_checksum[:8]}, calculated={calculated_checksum[:8]}"
                    )
                    return None
            
            logger.info(
                f"[StateManager] State loaded: {filepath.name}, "
                f"version: {state_with_meta.get('version', 'unknown')}, "
                f"timestamp: {state_with_meta.get('timestamp', 'unknown')}"
            )
            
            return state_with_meta.get('data')
            
        except Exception as e:
            logger.error(f"[StateManager] Ошибка загрузки state: {e}", exc_info=True)
            return None
    
    def get_latest_state(self) -> Optional[Dict[str, Any]]:
        """Получить последнее состояние"""
        return self.load_state()
    
    def rollback_to_version(self, target_version: int) -> bool:
        """
        Откатиться к конкретной версии
        
        Args:
            target_version: Целевая версия для отката
        
        Returns:
            True если откат успешен
        """
        try:
            files = sorted(self.state_dir.glob(f"state_v{target_version}_*.json"))
            if not files:
                logger.warning(f"[StateManager] Версия {target_version} не найдена")
                return False
            
            state_data = self.load_state(files[-1])
            if state_data:
                self.version = target_version + 1
                logger.info(f"[StateManager] ✅ Откат к версии {target_version}")
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"[StateManager] Ошибка отката: {e}", exc_info=True)
            return False
    
    def _cleanup_old_snapshots(self):
        """Удалить старые snapshots, сохраняя последние N"""
        try:
            files = sorted(self.state_dir.glob("state_v*.json"))
            if len(files) > self.max_snapshots:
                for old_file in files[:-self.max_snapshots]:
                    old_file.unlink()
                    logger.debug(f"[StateManager] Удален старый snapshot: {old_file.name}")
        except Exception as e:
            logger.warning(f"[StateManager] Ошибка очистки snapshots: {e}")
    
    def get_state_history(self) -> List[Dict[str, Any]]:
        """Получить историю состояний"""
        try:
            files = sorted(self.state_dir.glob("state_v*.json"))
            history = []
            
            for filepath in files:
                try:
                    with open(filepath, 'r') as f:
                        state_with_meta = json.load(f)
                    
                    history.append({
                        'version': state_with_meta.get('version'),
                        'timestamp': state_with_meta.get('timestamp'),
                        'checksum': state_with_meta.get('checksum', '')[:8],
                        'filepath': str(filepath)
                    })
                except:
                    continue
            
            return history
            
        except Exception as e:
            logger.error(f"[StateManager] Ошибка получения истории: {e}", exc_info=True)
            return []





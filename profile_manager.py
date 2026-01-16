"""
Profile Manager: Versioned, Immutable Strategy Profiles

LIVE система загружает только валидированные, неизменяемые профили.
RESEARCH система создает новые профили через walk-forward оптимизацию.
"""

import json
import logging
import os
import hashlib
from dataclasses import dataclass, asdict, field
from datetime import datetime
from typing import Dict, Any, Optional, List
from enum import Enum

logger = logging.getLogger("profile_manager")


class ProfileStatus(Enum):
    """Статус профиля"""
    DRAFT = "draft"  # Создан, но не валидирован
    CANDIDATE = "candidate"  # Кандидат для валидации
    VALIDATED = "validated"  # Прошел OOS валидацию
    DEPLOYED = "deployed"  # Развернут в LIVE
    DISABLED = "disabled"  # Отключен
    DEPRECATED = "deprecated"  # Устарел, заменен новым
    REJECTED = "rejected"  # Не прошел валидацию
    ARCHIVED = "archived"  # Архивирован


@dataclass
class StrategyProfile:
    """
    Неизменяемый профиль стратегии с версионированием.
    
    Содержит все параметры для принятия решений:
    - Пороги для edge detection
    - Параметры капитал аллокации
    - Параметры risk management
    - Chain/pool специфичные настройки
    """
    # Идентификация (REQUIRED)
    profile_id: str  # Уникальный ID (hash от параметров)
    version: int = 1  # Версия (начинается с 1)
    chain: str = "BSC"  # BSC, Arbitrum, etc.
    lp_venue: str = "PancakeSwapV3"  # LP платформа
    pool_address: str = ""  # Адрес LP пула
    token0: str = ""  # Адрес или символ token0
    token1: str = ""  # Адрес или символ token1
    fee_tier: int = 500  # Fee tier в basis points
    hedge_venue: str = "Hyperliquid"  # Hedge платформа
    hedge_instrument: str = "ASTER"  # Символ на hedge платформе
    
    # Временные метки
    created_at_utc: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    updated_at_utc: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    
    # Статус (REQUIRED - без него профиль не загружается)
    status: ProfileStatus = ProfileStatus.CANDIDATE
    
    # Оптимизационные параметры (старые params-only JSON идут сюда)
    params: Dict[str, Any] = field(default_factory=dict)  # lp_range_atr, il_soft_pct, etc.
    
    # Edge thresholds (если не указаны, используются из params или defaults)
    edge_thresholds: Dict[str, float] = field(default_factory=dict)  # enter_edge_norm, warn_edge_norm, exit_edge_norm
    horizon_hours: int = 24  # Горизонт расчета edge
    
    # Risk management
    risk: Dict[str, Any] = field(default_factory=dict)  # max_drawdown_pct, rebalance_caps, switching_safety_multiplier
    
    # Capital allocation
    capital_allocation: Dict[str, Any] = field(default_factory=dict)  # base_size_pct, scaling_mode, max_cap_per_pool
    
    # Walk-forward метрики (OOS)
    oos_sharpe: Optional[float] = None
    oos_max_drawdown: Optional[float] = None
    oos_net_pnl: Optional[float] = None
    oos_rebalance_count: Optional[int] = None
    oos_total_costs: Optional[float] = None
    oos_tail_loss_p5: Optional[float] = None
    oos_final_score: Optional[float] = None  # Robust selection score
    
    # Метаданные
    created_by: str = "research_system"
    confidence_score: float = 0.0  # 0-1, на основе OOS стабильности
    notes: Optional[str] = None  # Дополнительные заметки
    
    def to_dict(self) -> Dict[str, Any]:
        """Сериализация в словарь"""
        data = asdict(self)
        data['status'] = self.status.value
        # Удаляем None значения для чистоты JSON
        return {k: v for k, v in data.items() if v is not None}
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'StrategyProfile':
        """Десериализация из словаря с валидацией"""
        # Обрабатываем статус
        if isinstance(data.get('status'), str):
            data['status'] = ProfileStatus(data['status'])
        elif 'status' not in data:
            # Если статус отсутствует, это старая версия - установим CANDIDATE
            data['status'] = ProfileStatus.CANDIDATE
        
        # Обеспечиваем наличие обязательных полей
        if 'version' not in data:
            data['version'] = 1
        if 'created_at_utc' not in data and 'created_at' in data:
            data['created_at_utc'] = data.pop('created_at')
        if 'updated_at_utc' not in data:
            data['updated_at_utc'] = data.get('created_at_utc', datetime.utcnow().isoformat())
        
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})
    
    def compute_hash(self) -> str:
        """Вычислить hash профиля для идентификации"""
        # Исключаем метаданные из hash
        core_data = {
            'version': self.version,
            'chain': self.chain,
            'pool_address': self.pool_address,
            'hedge_instrument': self.hedge_instrument,
            'params': self.params,
        }
        json_str = json.dumps(core_data, sort_keys=True)
        return hashlib.sha256(json_str.encode()).hexdigest()[:16]
    
    def is_valid(self) -> bool:
        """Проверка валидности профиля"""
        if not self.profile_id:
            return False
        if not self.pool_address:
            return False
        if not self.hedge_instrument:
            return False
        if self.status not in [ProfileStatus.DEPLOYED, ProfileStatus.CANDIDATE, ProfileStatus.VALIDATED]:
            # Для live используем только DEPLOYED
            pass  # Это не ошибка валидности, просто не готов для live
        return True


class ProfileManager:
    """
    Менеджер версионированных профилей.
    
    LIVE: загружает только DEPLOYED профили
    RESEARCH: создает новые профили и валидирует их
    """
    
    def __init__(self, profiles_dir: str = "profiles"):
        self.profiles_dir = profiles_dir
        self.profiles: Dict[str, StrategyProfile] = {}  # profile_id -> Profile
        self.active_profile: Optional[StrategyProfile] = None
        
        # Создаем директорию если не существует
        os.makedirs(profiles_dir, exist_ok=True)
        
        # Загружаем существующие профили
        self._load_profiles()
    
    def _load_profiles(self):
        """Загрузить все профили из директории с автоматической миграцией"""
        if not os.path.exists(self.profiles_dir):
            return
        
        for filename in os.listdir(self.profiles_dir):
            if not filename.endswith('.json'):
                continue
            
            # Пропускаем служебные файлы
            if filename in ['active_profile.json', 'profile_context_map.json']:
                continue
            
            # Пропускаем backup файлы (они могут перезаписать статус deployed)
            if '.backup' in filename:
                continue
            
            filepath = os.path.join(self.profiles_dir, filename)
            try:
                with open(filepath, 'r') as f:
                    data = json.load(f)
                
                # Проверяем, является ли это params-only профилем (нужна миграция)
                if self._is_params_only_profile(data):
                    logger.info(f"[ProfileManager] Обнаружен params-only профиль {filename}, выполняю миграцию...")
                    migrated_data = self._migrate_params_only_to_profile(data, filename)
                    
                    # Сохраняем мигрированный профиль
                    backup_filepath = filepath.replace('.json', '.backup.json')
                    try:
                        import shutil
                        shutil.copy2(filepath, backup_filepath)
                        logger.info(f"[ProfileManager] Создан backup: {backup_filepath}")
                    except Exception as e:
                        logger.warning(f"[ProfileManager] Не удалось создать backup: {e}")
                    
                    # Перезаписываем файл полным профилем
                    with open(filepath, 'w') as f:
                        json.dump(migrated_data, f, indent=2)
                    
                    data = migrated_data
                    logger.info(f"[ProfileManager] ✅ Профиль {filename} мигрирован в полный формат")
                
                # Загружаем профиль
                profile = StrategyProfile.from_dict(data)
                
                # Вычисляем profile_id если отсутствует
                if not profile.profile_id:
                    profile.profile_id = profile.compute_hash()
                
                self.profiles[profile.profile_id] = profile
                logger.info(f"[ProfileManager] Загружен профиль {profile.profile_id} v{profile.version} ({profile.status.value})")
            except Exception as e:
                logger.error(f"[ProfileManager] Ошибка загрузки профиля {filename}: {e}", exc_info=True)
    
    def _is_params_only_profile(self, data: Dict[str, Any]) -> bool:
        """Проверка, является ли профиль params-only (требует миграции)"""
        # Если отсутствует статус или основные поля - это params-only
        if 'status' not in data:
            return True
        if 'profile_id' not in data:
            return True
        if 'chain' not in data and 'pool_address' not in data:
            return True
        # Если есть только params-подобные ключи - тоже params-only
        params_only_keys = ['lp_range_atr', 'il_soft_pct', 'il_hard_pct', 'gamma_target', 'cooldown_minutes']
        if any(k in data for k in params_only_keys) and 'pool_address' not in data:
            return True
        return False
    
    def _migrate_params_only_to_profile(self, params_data: Dict[str, Any], filename: str) -> Dict[str, Any]:
        """Миграция params-only JSON в полный StrategyProfile"""
        from config import CONFIG
        from pool_metrics_config import get_pool_metrics_config
        
        # Пытаемся получить контекст из config/pool_metrics_config
        try:
            metrics_config = get_pool_metrics_config()
            pool_info = metrics_config.pool
            
            chain = "BSC"
            lp_venue = "PancakeSwapV3"
            pool_address = pool_info.dex.pool_address
            token0 = pool_info.token0.symbol
            token1 = pool_info.token1.symbol
            fee_tier = pool_info.dex.fee_tier
            hedge_venue = "Hyperliquid"
            hedge_instrument = CONFIG.get("hyper_coin", "ASTER")
        except Exception as e:
            logger.warning(f"[ProfileManager] Не удалось получить контекст из config: {e}")
            # Пытаемся загрузить из profile_context_map.json
            context_map_path = os.path.join(self.profiles_dir, 'profile_context_map.json')
            if os.path.exists(context_map_path):
                try:
                    with open(context_map_path, 'r') as f:
                        context_map = json.load(f)
                    base_name = filename.replace('.json', '')
                    if base_name in context_map:
                        ctx = context_map[base_name]
                        chain = ctx.get('chain', 'BSC')
                        lp_venue = ctx.get('lp_venue', 'PancakeSwapV3')
                        pool_address = ctx.get('pool_address', '')
                        token0 = ctx.get('token0', 'ASTER')
                        token1 = ctx.get('token1', 'USDT')
                        fee_tier = ctx.get('fee_tier', 500)
                        hedge_venue = ctx.get('hedge_venue', 'Hyperliquid')
                        hedge_instrument = ctx.get('hedge_instrument', 'ASTER')
                    else:
                        raise ValueError(f"Контекст для {base_name} не найден в profile_context_map.json")
                except Exception as e2:
                    logger.error(f"[ProfileManager] Не удалось загрузить context map: {e2}")
                    raise ValueError(f"Не удалось определить контекст для профиля {filename}. Создайте profile_context_map.json")
            else:
                raise ValueError(f"Не удалось определить контекст для профиля {filename}. Создайте profile_context_map.json")
        
        # Формируем полный профиль
        profile_id = f"{chain.lower()}_{lp_venue.lower()}_{token0.lower()}_{token1.lower()}_{hedge_venue.lower()}_v1"
        
        # Извлекаем edge thresholds из params или используем defaults
        edge_thresholds = {
            'enter_edge_norm': params_data.get('edge_enter_threshold', 0.5),
            'warn_edge_norm': params_data.get('edge_warn_threshold', 0.0),
            'exit_edge_norm': params_data.get('edge_exit_threshold', -0.5),
        }
        
        # Формируем risk dict
        risk = {
            'max_drawdown_pct': params_data.get('max_drawdown_pct', 10.0),
            'switching_safety_multiplier': params_data.get('switch_safety_multiplier', 1.5),
            'rebalance_caps_per_day': params_data.get('rebalance_caps_per_day', 3),
        }
        
        # Формируем capital_allocation
        capital_allocation = {
            'base_size_pct': params_data.get('base_size_pct', 50.0),
            'scaling_mode': params_data.get('scaling_mode', 'phase'),
            'max_cap_per_pool': params_data.get('max_cap_per_pool', 100.0),
        }
        
        # Полный профиль
        full_profile = {
            'profile_id': profile_id,
            'version': 1,
            'chain': chain,
            'lp_venue': lp_venue,
            'pool_address': pool_address,
            'token0': token0,
            'token1': token1,
            'fee_tier': fee_tier,
            'hedge_venue': hedge_venue,
            'hedge_instrument': hedge_instrument,
            'created_at_utc': datetime.utcnow().isoformat(),
            'updated_at_utc': datetime.utcnow().isoformat(),
            'status': 'candidate',  # По умолчанию candidate, нужно явно установить deployed
            'params': params_data,  # Сохраняем оригинальные params
            'edge_thresholds': edge_thresholds,
            'horizon_hours': params_data.get('horizon_hours', 24),
            'risk': risk,
            'capital_allocation': capital_allocation,
            'created_by': 'migration_system',
            'notes': f'Мигрирован из params-only файла {filename}',
        }
        
        return full_profile
    
    def save_profile(self, profile: StrategyProfile) -> bool:
        """Сохранить профиль в файл"""
        if not profile.is_valid():
            logger.error(f"[ProfileManager] Профиль {profile.profile_id} невалиден")
            return False
        
        # Вычисляем hash если не задан
        if not profile.profile_id:
            profile.profile_id = profile.compute_hash()
        
        filename = f"{profile.profile_id}_{profile.version}.json"
        filepath = os.path.join(self.profiles_dir, filename)
        
        try:
            with open(filepath, 'w') as f:
                json.dump(profile.to_dict(), f, indent=2)
            
            self.profiles[profile.profile_id] = profile
            logger.info(f"[ProfileManager] Сохранен профиль {profile.profile_id} v{profile.version}")
            return True
        except Exception as e:
            logger.error(f"[ProfileManager] Ошибка сохранения профиля: {e}")
            return False
    
    def get_profile(self, profile_id: str) -> Optional[StrategyProfile]:
        """Получить профиль по ID"""
        return self.profiles.get(profile_id)
    
    def get_deployed_profiles(self, chain: Optional[str] = None) -> List[StrategyProfile]:
        """Получить все DEPLOYED профили (для LIVE системы)"""
        deployed = [
            p for p in self.profiles.values()
            if p.status == ProfileStatus.DEPLOYED
        ]
        
        if chain:
            deployed = [p for p in deployed if p.chain == chain]
        
        return deployed
    
    def set_active_profile(self, profile_id: str, skip_health_check: bool = False) -> bool:
        """Установить активный профиль (только DEPLOYED) с проверкой здоровья"""
        profile = self.get_profile(profile_id)
        if not profile:
            logger.error(f"[ProfileManager] Профиль {profile_id} не найден")
            return False
        
        if profile.status != ProfileStatus.DEPLOYED:
            logger.error(f"[ProfileManager] Профиль {profile_id} не DEPLOYED (статус: {profile.status.value})")
            return False
        
        # Проверка здоровья профиля
        if not skip_health_check:
            is_healthy, issues = self.health_check(profile)
            if not is_healthy:
                logger.error(f"[ProfileManager] Профиль {profile_id} не прошел health check: {', '.join(issues)}")
                # В production можно здесь выбросить исключение или перейти в safe mode
                # Сейчас только логируем предупреждение
                logger.warning(f"[ProfileManager] ⚠️ Профиль {profile_id} будет использован несмотря на проблемы")
        
        self.active_profile = profile
        # Сохраняем указатель
        self.save_active_profile_pointer(profile_id)
        logger.info(f"[ProfileManager] Активирован профиль {profile_id} v{profile.version}")
        return True
    
    def get_active_profile(self) -> Optional[StrategyProfile]:
        """Получить активный профиль (использует active_profile.json если существует, иначе выбирает deployed)"""
        # Проверяем active_profile.json указатель
        active_profile_path = os.path.join(self.profiles_dir, 'active_profile.json')
        if os.path.exists(active_profile_path):
            try:
                with open(active_profile_path, 'r') as f:
                    active_data = json.load(f)
                    profile_id = active_data.get('profile_id')
                    if profile_id and profile_id in self.profiles:
                        profile = self.profiles[profile_id]
                        if profile.status == ProfileStatus.DEPLOYED:
                            self.active_profile = profile
                            return profile
                        else:
                            logger.warning(f"[ProfileManager] Профиль {profile_id} в active_profile.json не DEPLOYED (статус: {profile.status.value})")
            except Exception as e:
                logger.warning(f"[ProfileManager] Не удалось загрузить active_profile.json: {e}")
        
        # Если active_profile не установлен или невалиден, выбираем deployed профиль
        if self.active_profile is None:
            deployed = self.get_deployed_profiles()
            if deployed:
                # Выбираем последний по версии
                deployed_sorted = sorted(deployed, key=lambda p: (p.version, p.created_at_utc), reverse=True)
                self.active_profile = deployed_sorted[0]
                logger.info(f"[ProfileManager] Автоматически выбран deployed профиль: {self.active_profile.profile_id} v{self.active_profile.version}")
        
        return self.active_profile
    
    def list_deployed_profiles(self, chain: Optional[str] = None) -> List[StrategyProfile]:
        """Список всех DEPLOYED профилей (алиас для get_deployed_profiles)"""
        return self.get_deployed_profiles(chain)
    
    def save_active_profile_pointer(self, profile_id: str) -> bool:
        """Сохранить указатель на активный профиль в active_profile.json"""
        active_profile_path = os.path.join(self.profiles_dir, 'active_profile.json')
        try:
            with open(active_profile_path, 'w') as f:
                json.dump({'profile_id': profile_id}, f, indent=2)
            logger.info(f"[ProfileManager] Сохранен указатель на активный профиль: {profile_id}")
            return True
        except Exception as e:
            logger.error(f"[ProfileManager] Ошибка сохранения active_profile.json: {e}")
            return False
    
    def health_check(self, profile: StrategyProfile) -> tuple[bool, List[str]]:
        """Проверка здоровья профиля (hedge instrument существует, pool существует)"""
        issues = []
        
        # Проверка базовых полей
        if not profile.profile_id:
            issues.append("profile_id отсутствует")
        if not profile.pool_address:
            issues.append("pool_address отсутствует")
        if not profile.hedge_instrument:
            issues.append("hedge_instrument отсутствует")
        
        # Проверка валидности параметров
        if not profile.is_valid():
            issues.append("Профиль не прошел валидацию")
        
        # Проверка статуса (для live нужен DEPLOYED)
        if profile.status != ProfileStatus.DEPLOYED:
            issues.append(f"Статус не DEPLOYED (текущий: {profile.status.value})")
        
        return len(issues) == 0, issues
    
    def deprecate_profile(self, profile_id: str, reason: str = "") -> bool:
        """Пометить профиль как DEPRECATED"""
        profile = self.get_profile(profile_id)
        if not profile:
            return False
        
        profile.status = ProfileStatus.DEPRECATED
        self.save_profile(profile)
        logger.info(f"[ProfileManager] Профиль {profile_id} помечен как DEPRECATED: {reason}")
        return True
    
    def list_profiles(self, status: Optional[ProfileStatus] = None) -> List[StrategyProfile]:
        """Список профилей с фильтром по статусу"""
        profiles = list(self.profiles.values())
        if status:
            profiles = [p for p in profiles if p.status == status]
        return sorted(profiles, key=lambda p: p.created_at, reverse=True)


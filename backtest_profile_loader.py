"""
Backtest Profile Loader - загрузка параметров из backtest профиля
HARDENING: Runtime sampling вместо фиксированных значений
"""
import json
import logging
import random
import os
from typing import Dict, Tuple, Any, Optional

logger = logging.getLogger("backtest_profile_loader")


class BacktestProfileLoader:
    """
    Загрузчик параметров из backtest профиля
    
    HARDENING: Реализует runtime sampling для параметров из диапазонов
    """
    
    def __init__(self, profile_path: str = "profiles/ASTER_USDT.json"):
        self.profile_path = profile_path
        self.profile: Optional[Dict[str, Any]] = None
        self.load_profile()
    
    def load_profile(self) -> bool:
        """Загрузить профиль из файла"""
        try:
            if not os.path.exists(self.profile_path):
                logger.warning(f"[BacktestProfile] Profile not found: {self.profile_path}, using defaults")
                return False
            
            with open(self.profile_path, 'r') as f:
                self.profile = json.load(f)
            
            logger.info(f"[BacktestProfile] Profile loaded from {self.profile_path}")
            return True
            
        except Exception as e:
            logger.error(f"[BacktestProfile] Error loading profile: {e}", exc_info=True)
            return False
    
    def sample_uniform(self, param_name: str, default_range: Tuple[float, float]) -> float:
        """
        HARDENING: Сэмплировать значение из диапазона равномерно
        
        Args:
            param_name: Имя параметра
            default_range: Диапазон по умолчанию (min, max)
            
        Returns:
            Сэмплированное значение
        """
        if not self.profile or param_name not in self.profile:
            # Используем default_range
            min_val, max_val = default_range
            return random.uniform(min_val, max_val)
        
        range_list = self.profile[param_name]
        if not isinstance(range_list, list) or len(range_list) != 2:
            logger.warning(f"[BacktestProfile] Invalid range for {param_name}, using default")
            min_val, max_val = default_range
            return random.uniform(min_val, max_val)
        
        min_val, max_val = range_list[0], range_list[1]
        if min_val > max_val:
            min_val, max_val = max_val, min_val
        
        sampled_value = random.uniform(min_val, max_val)
        logger.debug(f"[BacktestProfile] Sampled {param_name}={sampled_value:.4f} from range [{min_val:.4f}, {max_val:.4f}]")
        return sampled_value
    
    def get_runtime_params(self) -> Dict[str, float]:
        """
        HARDENING: Получить runtime параметры через sampling
        
        Returns:
            Словарь параметров
        """
        if not self.profile:
            logger.warning("[BacktestProfile] No profile loaded, using defaults")
            return {}
        
        params = {}
        
        # Сэмплируем параметры из профиля
        if "lp_range_atr" in self.profile:
            params["lp_range_atr"] = self.sample_uniform("lp_range_atr", (3.2, 4.8))
        
        if "il_soft_pct" in self.profile:
            params["il_soft_pct"] = self.sample_uniform("il_soft_pct", (0.4, 0.6))
        
        if "il_hard_pct" in self.profile:
            params["il_hard_pct"] = self.sample_uniform("il_hard_pct", (0.9, 1.2))
        
        if "gamma_target" in self.profile:
            params["gamma_target"] = self.sample_uniform("gamma_target", (0.62, 0.68))
        
        if "cooldown_minutes" in self.profile:
            params["cooldown_minutes"] = self.sample_uniform("cooldown_minutes", (15, 30))
        
        logger.info(f"[BacktestProfile] Runtime params sampled: {params}")
        return params




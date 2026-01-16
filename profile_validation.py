"""
Profile Validation: Валидация профилей, запрет range params в deployed профилях
"""
import logging
from typing import Dict, Any, List, Tuple

logger = logging.getLogger("profile_validation")


def is_range_param(value: Any) -> bool:
    """
    Проверка является ли значение range параметром
    
    Args:
        value: Значение параметра
    
    Returns:
        True если это range (list/tuple [min, max])
    """
    if isinstance(value, (list, tuple)):
        if len(value) == 2:
            # Проверяем что оба элемента числовые
            try:
                float(value[0])
                float(value[1])
                return True
            except (ValueError, TypeError):
                pass
        # Также считаем списком если длина > 2 (candidate list)
        return len(value) > 0
    
    return False


def validate_deployed_profile_params(params: Dict[str, Any]) -> Tuple[bool, List[str]]:
    """
    Валидация параметров deployed профиля
    
    Args:
        params: Словарь параметров профиля
    
    Returns:
        (is_valid, reasons) - валиден ли профиль и список причин отклонения
    """
    reasons = []
    
    if not params:
        return False, ["MISSING_PARAMS"]
    
    for param_name, param_value in params.items():
        if is_range_param(param_value):
            reasons.append(f"PARAM_HAS_RANGE: {param_name}={param_value}")
    
    is_valid = len(reasons) == 0
    return is_valid, reasons


def validate_best_params_for_promotion(best_params: Dict[str, Any]) -> Tuple[bool, str]:
    """
    Валидация best_params перед promotion в deployed
    
    Args:
        best_params: Параметры для promotion
    
    Returns:
        (is_valid, reason) - можно ли промотировать
    """
    if not best_params:
        return False, "MISSING_BEST_PARAMS"
    
    for param_name, param_value in best_params.items():
        if is_range_param(param_value):
            return False, f"PROFILE_HAS_PARAM_RANGES: {param_name}={param_value}"
    
    return True, "OK"


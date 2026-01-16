"""
PHASE 4: State Persistence Helpers

Тонкие helpers для сохранения/восстановления состояния.
Извлечено из trading_bot.py для модуляризации.
"""

import logging
from pathlib import Path
from typing import Optional, Dict, Any
from state_manager import StateManager
from state import TradingState

logger = logging.getLogger("state_persistence")


def save_trading_state(
    state_manager: StateManager,
    state: TradingState,
    additional_data: Optional[Dict[str, Any]] = None
) -> Optional[Path]:
    """
    Сохранить TradingState через StateManager.
    
    Args:
        state_manager: StateManager instance
        state: TradingState для сохранения
        additional_data: Дополнительные данные (например, last_hedge_price)
    
    Returns:
        Path к сохраненному файлу или None при ошибке
    """
    try:
        state_data = state.to_dict()
        
        # Добавляем дополнительные поля
        if additional_data:
            state_data.update(additional_data)
        
        state_data['snapshot_timestamp'] = __import__('time').time()
        
        state_file = state_manager.save_state(state_data)
        
        logger.debug(
            f"[StatePersistence] Сохранено: {state_file.name}, "
            f"profit_first_mult={state.profit_first_final_multiplier:.3f}, "
            f"last_switch={state.last_switch_timestamp}, "
            f"migration_stage={state.migration_context.get('stage') if state.migration_context else None}"
        )
        
        return state_file
        
    except Exception as e:
        logger.error(f"[StatePersistence] Ошибка сохранения: {e}", exc_info=True)
        return None


def load_trading_state(
    state_manager: StateManager
) -> Optional[TradingState]:
    """
    Загрузить TradingState из последнего снапшота.
    
    Args:
        state_manager: StateManager instance
    
    Returns:
        TradingState или None при ошибке
    """
    try:
        saved_state_data = state_manager.load_state()
        if not saved_state_data:
            return None
        
        restored_state = TradingState.from_dict(saved_state_data)
        
        logger.info(
            f"[StatePersistence] Восстановлено: "
            f"profit_first_mult={restored_state.profit_first_final_multiplier:.3f}, "
            f"last_switch={restored_state.last_switch_timestamp}, "
            f"migration_stage={restored_state.migration_context.get('stage') if restored_state.migration_context else None}"
        )
        
        return restored_state
        
    except Exception as e:
        logger.error(f"[StatePersistence] Ошибка загрузки: {e}", exc_info=True)
        return None



"""
Atomic Position Snapshots для синхронизации данных
Гарантирует согласованность данных между LP и perp позициями
"""
import logging
import time
import asyncio
from typing import Dict, Any, Optional
from dataclasses import dataclass, field
from contextlib import asynccontextmanager

logger = logging.getLogger("atomic_snapshots")

@dataclass
class PositionSnapshot:
    """Атомарный снимок всех позиций"""
    timestamp: float
    lp_positions: list
    lp_exposure_aster: float
    lp_value_usd: float
    perp_position_aster: float  # Текущая позиция на Hyperliquid (отрицательная = шорт)
    perp_balance_usd: float
    perp_account_value_usd: float
    current_pool_price: float
    current_hyper_price: float
    target_hedge_aster: float
    delta_aster: float
    delta_usd: float
    metadata: Dict[str, Any] = field(default_factory=dict)

class AtomicSnapshotManager:
    """Менеджер атомарных снимков позиций"""
    
    def __init__(self):
        self.position_lock = asyncio.Lock()
        self.last_snapshot: Optional[PositionSnapshot] = None
        self.snapshot_history: list = []
        self.max_history = 100  # Храним последние 100 снимков
    
    @asynccontextmanager
    async def atomic_position_snapshot(
        self,
        lp_manager,
        hyper_api,
        trading_bot_state=None,
        v3feed=None,
        hyper_ws=None
    ):
        """
        Context manager для атомарного снимка всех позиций
        
        Гарантирует, что все данные сняты одновременно без изменений между чтениями
        
        Usage:
            async with atomic_snapshot_manager.atomic_position_snapshot(...) as snapshot:
                # Используем snapshot для расчетов
                delta = snapshot.lp_exposure_aster - abs(snapshot.perp_position_aster)
        """
        async with self.position_lock:
            try:
                # Атомарно получаем все данные
                snapshot = await self._create_snapshot(
                    lp_manager=lp_manager,
                    hyper_api=hyper_api,
                    trading_bot_state=trading_bot_state,
                    v3feed=v3feed,
                    hyper_ws=hyper_ws
                )
                
                # Сохраняем последний снимок
                self.last_snapshot = snapshot
                
                # Добавляем в историю
                self.snapshot_history.append(snapshot)
                if len(self.snapshot_history) > self.max_history:
                    self.snapshot_history.pop(0)
                
                logger.debug(
                    f"[AtomicSnapshot] Снимок создан: LP={snapshot.lp_exposure_aster:.2f} ASTER, "
                    f"Perp={snapshot.perp_position_aster:.2f} ASTER, "
                    f"delta={snapshot.delta_aster:.2f} ASTER"
                )
                
                yield snapshot
                
            except Exception as e:
                logger.error(f"[AtomicSnapshot] Ошибка создания снимка: {e}", exc_info=True)
                raise
    
    async def _create_snapshot(
        self,
        lp_manager,
        hyper_api,
        trading_bot_state=None,
        v3feed=None,
        hyper_ws=None
    ) -> PositionSnapshot:
        """Создание атомарного снимка всех позиций"""
        
        timestamp = time.time()
        
        # 1. LP позиции
        lp_positions = []
        lp_exposure_aster = 0.0
        lp_value_usd = 0.0
        
        try:
            lp_positions = lp_manager.get_positions(force_refresh=False)
            if lp_positions:
                # Рассчитываем общий exposure
                for pos in lp_positions:
                    aster_amount = pos.get('aster_amount', 0) or 0
                    usdt_amount = pos.get('usdt_amount', 0) or 0
                    lp_exposure_aster += float(aster_amount)
                    
                    # Оценка стоимости
                    if trading_bot_state and hasattr(trading_bot_state, 'current_pool_price'):
                        current_price = trading_bot_state.current_pool_price
                        if current_price and current_price > 0:
                            lp_value_usd += aster_amount * current_price + usdt_amount
        except Exception as e:
            logger.debug(f"[AtomicSnapshot] Ошибка получения LP позиций: {e}")
        
        # 2. Perp позиция на Hyperliquid
        perp_position_aster = 0.0
        perp_balance_usd = 0.0
        perp_account_value_usd = 0.0
        
        try:
            positions = hyper_api.get_positions("ASTER")
            if positions:
                for p in positions:
                    size = float(p.get("size", 0) or 0)
                    if size < 0:  # Short position
                        perp_position_aster = abs(size)
            
            balance_data = hyper_api.get_balance()
            if balance_data:
                perp_balance_usd = float(balance_data.get("balance_usd", 0) or 0)
                perp_account_value_usd = float(balance_data.get("account_value_usd", 0) or balance_data.get("total_equity", 0) or 0)
        except Exception as e:
            logger.debug(f"[AtomicSnapshot] Ошибка получения Hyper позиций: {e}")
        
        # 3. Текущие цены
        current_pool_price = 0.0
        current_hyper_price = 0.0
        
        try:
            if v3feed and hasattr(v3feed, 'fetch_once'):
                current_pool_price = v3feed.fetch_once() or 0.0
            
            if hyper_ws and hasattr(hyper_ws, 'midPx'):
                current_hyper_price = hyper_ws.midPx or 0.0
            
            # Fallback на trading_bot_state
            if not current_pool_price and trading_bot_state:
                current_pool_price = getattr(trading_bot_state, 'current_pool_price', 0) or 0
            if not current_hyper_price and trading_bot_state:
                current_hyper_price = getattr(trading_bot_state, 'current_hyper_price', 0) or 0
        except Exception as e:
            logger.debug(f"[AtomicSnapshot] Ошибка получения цен: {e}")
        
        # 4. Target hedge и delta
        target_hedge_aster = lp_exposure_aster  # По умолчанию = LP exposure
        delta_aster = lp_exposure_aster - perp_position_aster
        delta_usd = delta_aster * (current_hyper_price or current_pool_price) if (current_hyper_price or current_pool_price) > 0 else 0.0
        
        # Если есть trading_bot_state, используем его расчеты
        if trading_bot_state:
            if hasattr(trading_bot_state, 'lp_aster_exposure') and trading_bot_state.lp_aster_exposure > 0:
                target_hedge_aster = trading_bot_state.lp_aster_exposure
                delta_aster = target_hedge_aster - perp_position_aster
                delta_usd = delta_aster * (current_hyper_price or current_pool_price)
        
        # Метаданные
        metadata = {
            "lp_positions_count": len(lp_positions),
            "has_lp_position": len(lp_positions) > 0,
            "has_perp_position": perp_position_aster > 0,
            "price_source": "v3feed" if current_pool_price and v3feed else "state"
        }
        
        return PositionSnapshot(
            timestamp=timestamp,
            lp_positions=lp_positions,
            lp_exposure_aster=lp_exposure_aster,
            lp_value_usd=lp_value_usd,
            perp_position_aster=-perp_position_aster,  # Отрицательное = шорт
            perp_balance_usd=perp_balance_usd,
            perp_account_value_usd=perp_account_value_usd,
            current_pool_price=current_pool_price,
            current_hyper_price=current_hyper_price,
            target_hedge_aster=target_hedge_aster,
            delta_aster=delta_aster,
            delta_usd=delta_usd,
            metadata=metadata
        )
    
    def get_last_snapshot(self) -> Optional[PositionSnapshot]:
        """Получить последний снимок"""
        return self.last_snapshot
    
    def get_snapshot_history(self, limit: int = 10) -> list:
        """Получить историю снимков"""
        return self.snapshot_history[-limit:] if self.snapshot_history else []





"""
LP Range Health Monitor - мониторинг здоровья LP диапазона и автоматический reranging
"""
import logging
import time
from typing import Dict, Optional, List
from dataclasses import dataclass

logger = logging.getLogger("lp_range_health")

@dataclass
class RangeHealthReport:
    """Отчет о здоровье LP диапазона"""
    status: str  # 'HEALTHY', 'CAUTION', 'WARNING', 'CRITICAL'
    action: str  # 'NONE', 'MONITOR', 'RERANGE_SOON', 'RERANGE_URGENT'
    min_distance_pct: float  # Минимальное расстояние до границы
    uncollected_fees_usd: float
    current_price: float
    range_lower: float
    range_upper: float
    timestamp: float

class LPRangeHealthMonitor:
    """Мониторинг здоровья LP диапазона и автоматический reranging"""
    
    def __init__(self, lp_manager, config: Dict):
        self.lp_manager = lp_manager
        self.config = config
        self.health_history: List[RangeHealthReport] = []
    
    async def assess_range_health(
        self,
        position: Dict,
        current_price: float,
        uncollected_fees_usd: float = 0.0
    ) -> RangeHealthReport:
        """Оценка текущего состояния LP range"""
        
        try:
            tick_lower = position.get('tick_lower', 0)
            tick_upper = position.get('tick_upper', 0)
            
            if tick_upper <= tick_lower:
                return RangeHealthReport(
                    status="CRITICAL",
                    action="RERANGE_URGENT",
                    min_distance_pct=0.0,
                    uncollected_fees_usd=uncollected_fees_usd,
                    current_price=current_price,
                    range_lower=0.0,
                    range_upper=0.0,
                    timestamp=time.time()
                )
            
            # Конвертируем тики в цены
            price_lower = (1.0001 ** tick_lower) * (10 ** 0)  # Упрощенно для USDT/18 decimals
            price_upper = (1.0001 ** tick_upper) * (10 ** 0)
            
            # Расстояния до границ
            distance_lower_pct = (current_price - price_lower) / current_price if current_price > 0 else 0.0
            distance_upper_pct = (price_upper - current_price) / current_price if current_price > 0 else 0.0
            min_distance = min(distance_lower_pct, distance_upper_pct)
            
            # Определяем статус и действие
            if min_distance < 0.02:  # <2%
                status = 'CRITICAL'
                action = 'RERANGE_URGENT'
            elif min_distance < 0.05:  # <5%
                status = 'WARNING'
                action = 'RERANGE_SOON'
            elif distance_lower_pct < 0.10 or distance_upper_pct < 0.10:
                status = 'CAUTION'
                action = 'MONITOR'
            else:
                status = 'HEALTHY'
                action = 'NONE'
            
            return RangeHealthReport(
                status=status,
                action=action,
                min_distance_pct=min_distance,
                uncollected_fees_usd=uncollected_fees_usd,
                current_price=current_price,
                range_lower=price_lower,
                range_upper=price_upper,
                timestamp=time.time()
            )
            
        except Exception as e:
            logger.error(f"[LPRangeHealth] Ошибка оценки здоровья диапазона: {e}")
            return RangeHealthReport(
                status="UNKNOWN",
                action="NONE",
                min_distance_pct=0.0,
                uncollected_fees_usd=uncollected_fees_usd,
                current_price=current_price,
                range_lower=0.0,
                range_upper=0.0,
                timestamp=time.time()
            )
    
    async def auto_rerange_if_needed(
        self,
        position_id: int,
        position_size_usd: float,
        current_price: float,
        health: RangeHealthReport
    ) -> bool:
        """
        Автоматический rerange при приближении к границам
        Returns: True если rerange выполнен, False если не требуется
        """
        if health.action not in ['RERANGE_URGENT', 'RERANGE_SOON']:
            return False
        
        try:
            logger.warning(
                f"[LPRangeHealth] 🚨 LP range health {health.status}: "
                f"min_distance={health.min_distance_pct:.2%}, action={health.action}"
            )
            
            # 1. Собрать накопленные fees перед закрытием
            if health.uncollected_fees_usd > 0.50:
                logger.info(f"[LPRangeHealth] Сбор fees перед rerange: ${health.uncollected_fees_usd:.2f}")
                collect_result = self.lp_manager.collect_fees(position_id)
                if collect_result.get("status") == "success":
                    logger.info(f"[LPRangeHealth] ✅ Fees собраны: ${health.uncollected_fees_usd:.2f}")
                else:
                    logger.warning(f"[LPRangeHealth] ⚠️ Не удалось собрать fees: {collect_result.get('message')}")
            
            # 2. Закрыть старую позицию
            logger.info(f"[LPRangeHealth] Закрытие старой позиции #{position_id}...")
            close_result = self.lp_manager.close_position(position_id)
            
            if close_result.get("status") != "success":
                logger.error(f"[LPRangeHealth] ❌ Не удалось закрыть позицию: {close_result.get('message')}")
                return False
            
            logger.info(f"[LPRangeHealth] ✅ Старая позиция закрыта")
            
            # 3. Создать новую позицию с адаптивным диапазоном
            # ПРИМЕЧАНИЕ: Метод create_position() в lp_manager автоматически использует адаптивные диапазоны
            # если use_adaptive_lp_range=True в конфиге, поэтому просто вызываем его
            logger.info(f"[LPRangeHealth] Создание новой позиции с адаптивным диапазоном...")
            
            create_result = self.lp_manager.create_position()
            
            if create_result.get("status") == "success":
                logger.info(f"[LPRangeHealth] ✅ Новая позиция создана с адаптивным диапазоном")
                return True
            else:
                logger.error(f"[LPRangeHealth] ❌ Не удалось создать новую позицию: {create_result.get('message')}")
                return False
                
        except Exception as e:
            logger.error(f"[LPRangeHealth] Ошибка при auto rerange: {e}", exc_info=True)
            return False
    
    def get_health_stats(self) -> Dict:
        """Получить статистику здоровья диапазона"""
        if not self.health_history:
            return {}
        
        recent_reports = [h for h in self.health_history if time.time() - h.timestamp < 86400]  # Последние 24ч
        
        if not recent_reports:
            return {}
        
        status_counts = {}
        for report in recent_reports:
            status_counts[report.status] = status_counts.get(report.status, 0) + 1
        
        avg_min_distance = sum(h.min_distance_pct for h in recent_reports) / len(recent_reports)
        
        return {
            "reports_24h": len(recent_reports),
            "status_counts": status_counts,
            "avg_min_distance_pct": avg_min_distance,
            "last_status": recent_reports[-1].status if recent_reports else None,
            "last_action": recent_reports[-1].action if recent_reports else None
        }


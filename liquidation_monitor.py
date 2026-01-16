"""
Мониторинг зон массовых ликвидаций для защиты от каскадных ликвидаций
"""
import logging
import time
from typing import List, Dict, Optional, Tuple
from dataclasses import dataclass

logger = logging.getLogger("liquidation_monitor")

@dataclass
class LiquidationZone:
    """Зона массовых ликвидаций"""
    price: float
    cumulative_usd: float
    volume_usd: float
    distance_pct: float  # Расстояние от текущей цены в %

@dataclass
class LiquidationAlert:
    """Алерт о приближении к зоне ликвидаций"""
    zone_price: float
    cumulative_usd: float
    distance_pct: float
    current_price: float
    recommendation: str  # Действие для предотвращения
    timestamp: float

class LiquidationZoneMonitor:
    """Мониторинг зон массовых ликвидаций"""
    
    def __init__(
        self,
        critical_zone_threshold_usd: float = 3_000_000,  # 3M USDC
        warning_distance_pct: float = 0.05,  # 5% до зоны
        critical_distance_pct: float = 0.03,  # 3% до зоны
        max_deviation_pct: float = 0.02  # 2% максимальное отклонение
    ):
        self.critical_zone_threshold = critical_zone_threshold_usd
        self.warning_distance_pct = warning_distance_pct
        self.critical_distance_pct = critical_distance_pct
        self.max_deviation_pct = max_deviation_pct
        self.known_zones: List[Dict] = []  # Известные зоны из анализа
        
        # Из анализа: $0.70 (3.33M), $0.68 (6.09M total)
        self.known_zones = [
            {"price": 0.70, "cumulative_usd": 3_330_000, "level": "warning"},
            {"price": 0.68, "cumulative_usd": 6_090_000, "level": "critical"}
        ]
    
    async def get_liquidation_heatmap(self, hyper_api, coin: str = "ASTER") -> List[LiquidationZone]:
        """
        Получение карты ликвидаций из Hyperliquid API
        
        ВАЖНО: Hyperliquid API может не иметь прямого метода для liquidation heatmap,
        поэтому используем известные зоны из анализа как fallback
        """
        try:
            # Попытка получить через API (если доступен метод)
            if hasattr(hyper_api, 'get_liquidation_heatmap'):
                heatmap = await hyper_api.get_liquidation_heatmap(coin)
                if heatmap:
                    zones = []
                    for zone_data in heatmap:
                        zones.append(LiquidationZone(
                            price=zone_data.get('price', 0),
                            cumulative_usd=zone_data.get('cumulative_usd', 0),
                            volume_usd=zone_data.get('volume_usd', 0),
                            distance_pct=0.0  # Будет рассчитано позже
                        ))
                    return zones
        except Exception as e:
            logger.debug(f"[LiquidationMonitor] API метод недоступен: {e}")
        
        # Fallback: используем известные зоны
        zones = []
        for zone_data in self.known_zones:
            zones.append(LiquidationZone(
                price=zone_data["price"],
                cumulative_usd=zone_data["cumulative_usd"],
                volume_usd=0.0,
                distance_pct=0.0  # Будет рассчитано позже
            ))
        
        return zones
    
    def calculate_distance_to_zones(
        self,
        current_price: float,
        zones: List[LiquidationZone]
    ) -> List[LiquidationZone]:
        """Рассчитать расстояние до каждой зоны"""
        if current_price <= 0:
            return zones
        
        for zone in zones:
            distance_pct = abs(zone.price - current_price) / current_price
            zone.distance_pct = distance_pct
        
        # Сортировка по расстоянию (ближайшие первыми)
        zones_sorted = sorted(zones, key=lambda z: z.distance_pct)
        
        return zones_sorted
    
    def check_critical_zones(
        self,
        current_price: float,
        zones: List[LiquidationZone]
    ) -> Tuple[Optional[LiquidationAlert], List[LiquidationZone]]:
        """
        Проверка приближения к критическим зонам ликвидаций
        
        Returns:
            (alert, critical_zones) - алерт если критично, список критических зон
        """
        if not zones or current_price <= 0:
            return None, []
        
        # Фильтруем только крупные зоны (>3M USDC)
        critical_zones = [
            z for z in zones 
            if z.cumulative_usd >= self.critical_zone_threshold
        ]
        
        if not critical_zones:
            return None, []
        
        # Рассчитываем расстояния
        critical_zones = self.calculate_distance_to_zones(current_price, critical_zones)
        
        # Находим ближайшую критическую зону
        closest_zone = critical_zones[0] if critical_zones else None
        
        if not closest_zone:
            return None, []
        
        # Проверяем критичность
        if closest_zone.distance_pct < self.critical_distance_pct:
            # КРИТИЧНО: менее 3% до зоны массовых ликвидаций
            alert = LiquidationAlert(
                zone_price=closest_zone.price,
                cumulative_usd=closest_zone.cumulative_usd,
                distance_pct=closest_zone.distance_pct,
                current_price=current_price,
                recommendation=(
                    f"🔴 КРИТИЧНО: Менее {self.critical_distance_pct*100:.0f}% до зоны ликвидаций "
                    f"(${closest_zone.price:.4f}, {closest_zone.cumulative_usd/1e6:.1f}M USDC). "
                    f"Рекомендуется уменьшить hedge на 30-50% и установить tight stop loss."
                ),
                timestamp=time.time()
            )
            return alert, critical_zones
        
        elif closest_zone.distance_pct < self.warning_distance_pct:
            # ПРЕДУПРЕЖДЕНИЕ: 3-5% до зоны
            alert = LiquidationAlert(
                zone_price=closest_zone.price,
                cumulative_usd=closest_zone.cumulative_usd,
                distance_pct=closest_zone.distance_pct,
                current_price=current_price,
                recommendation=(
                    f"⚠️ Приближение к зоне ликвидаций "
                    f"(${closest_zone.price:.4f}, {closest_zone.cumulative_usd/1e6:.1f}M USDC). "
                    f"Рекомендуется мониторинг и подготовка к уменьшению hedge."
                ),
                timestamp=time.time()
            )
            return alert, critical_zones
        
        return None, critical_zones
    
    async def monitor_liquidation_zones(
        self,
        hyper_api,
        current_price: float,
        coin: str = "ASTER"
    ) -> Optional[LiquidationAlert]:
        """
        Мониторинг близости к зонам массовых ликвидаций
        
        Returns:
            LiquidationAlert если обнаружено приближение, None иначе
        """
        try:
            # Получаем карту ликвидаций
            zones = await self.get_liquidation_heatmap(hyper_api, coin)
            
            if not zones:
                return None
            
            # Проверяем критические зоны
            alert, critical_zones = self.check_critical_zones(current_price, zones)
            
            if alert:
                logger.warning(
                    f"[LiquidationMonitor] {alert.recommendation} "
                    f"(цена: ${current_price:.4f}, зона: ${alert.zone_price:.4f}, "
                    f"расстояние: {alert.distance_pct:.2%})"
                )
                return alert
            else:
                # Логируем информацию о ближайших зонах (debug)
                if critical_zones:
                    closest = critical_zones[0]
                    logger.debug(
                        f"[LiquidationMonitor] Ближайшая зона: ${closest.price:.4f} "
                        f"({closest.distance_pct:.2%} away, {closest.cumulative_usd/1e6:.1f}M USDC)"
                    )
            
            return None
            
        except Exception as e:
            logger.error(f"[LiquidationMonitor] Ошибка мониторинга зон ликвидаций: {e}", exc_info=True)
            return None





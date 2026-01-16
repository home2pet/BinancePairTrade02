"""
Multi-source Oracle с консенсусом для критичных цен
Защита от ошибок одного источника данных
"""
import logging
import time
import statistics
from typing import List, Optional, Tuple, Dict
from dataclasses import dataclass

logger = logging.getLogger("multi_source_oracle")

@dataclass
class PriceSource:
    """Источник цены"""
    name: str
    price: float
    timestamp: float
    weight: float = 1.0  # Вес источника (1.0 = стандартный)

@dataclass
class ConsensusResult:
    """Результат консенсуса"""
    consensus_price: float
    median_price: float
    sources_count: int
    valid_sources: List[str]
    max_deviation_pct: float
    confidence: float  # 0-1, уверенность в результате

class OracleFailure(Exception):
    """Ошибка Oracle - недостаточно источников"""
    pass

class MultiSourceOracle:
    """Консенсус из нескольких источников для критичных цен"""
    
    def __init__(
        self,
        max_deviation_pct: float = 0.005,  # 0.5% max divergence
        min_sources: int = 2,  # Минимум источников для консенсуса
        price_timeout_sec: float = 5.0  # Таймаут для каждого источника
    ):
        self.max_deviation_pct = max_deviation_pct
        self.min_sources = min_sources
        self.price_timeout_sec = price_timeout_sec
        self.source_history: Dict[str, List[float]] = {}  # История для валидации
    
    async def _fetch_from_pool_source(
        self,
        lp_manager,
        pool_address: str
    ) -> Optional[float]:
        """Получение цены из пула (PancakeSwap V3)"""
        try:
            price = lp_manager._get_current_price()
            if price and price > 0:
                # Сохраняем в историю для валидации
                source_name = "pool_v3"
                if source_name not in self.source_history:
                    self.source_history[source_name] = []
                self.source_history[source_name].append(price)
                if len(self.source_history[source_name]) > 10:
                    self.source_history[source_name].pop(0)
                return price
        except Exception as e:
            logger.debug(f"[MultiSourceOracle] Pool source error: {e}")
        return None
    
    async def _fetch_from_rpc_source(
        self,
        lp_manager,
        pool_address: str,
        rpc_index: int = 0
    ) -> Optional[float]:
        """Получение цены через альтернативный RPC"""
        try:
            # Используем ротатор RPC для получения цены из другого источника
            if hasattr(lp_manager, 'rotator'):
                lp_manager.rotator.rotate()  # Переключаемся на следующий RPC
                w3 = lp_manager.rotator.current_w3()
                # Получаем цену через альтернативный RPC
                price = lp_manager._get_current_price()
                if price and price > 0:
                    source_name = f"rpc_{rpc_index}"
                    if source_name not in self.source_history:
                        self.source_history[source_name] = []
                    self.source_history[source_name].append(price)
                    if len(self.source_history[source_name]) > 10:
                        self.source_history[source_name].pop(0)
                    return price
        except Exception as e:
            logger.debug(f"[MultiSourceOracle] RPC source error: {e}")
        return None
    
    async def _fetch_from_v3feed_source(
        self,
        v3feed
    ) -> Optional[float]:
        """Получение цены из V3Feed (внутренний источник)"""
        try:
            if hasattr(v3feed, 'fetch_once'):
                price = v3feed.fetch_once()
                if price and price > 0:
                    source_name = "v3feed"
                    if source_name not in self.source_history:
                        self.source_history[source_name] = []
                    self.source_history[source_name].append(price)
                    if len(self.source_history[source_name]) > 10:
                        self.source_history[source_name].pop(0)
                    return price
        except Exception as e:
            logger.debug(f"[MultiSourceOracle] V3Feed source error: {e}")
        return None
    
    async def get_consensus_price(
        self,
        lp_manager=None,
        v3feed=None,
        pool_address: str = None
    ) -> ConsensusResult:
        """
        Получение консенсусной цены из нескольких источников
        
        Args:
            lp_manager: PancakeV3LPManager для получения цены из пула
            v3feed: V3Feed для получения внутренней цены
            pool_address: Адрес пула (опционально)
        
        Returns:
            ConsensusResult с консенсусной ценой и метриками
        
        Raises:
            OracleFailure: Если недостаточно валидных источников
        """
        sources: List[PriceSource] = []
        source_names: List[str] = []
        
        # 1. Источник: Pool V3 (основной)
        if lp_manager:
            try:
                price = await self._fetch_from_pool_source(lp_manager, pool_address or "")
                if price and price > 0:
                    sources.append(PriceSource(
                        name="pool_v3",
                        price=price,
                        timestamp=time.time(),
                        weight=1.0
                    ))
                    source_names.append("pool_v3")
            except Exception as e:
                logger.debug(f"[MultiSourceOracle] Pool V3 failed: {e}")
        
        # 2. Источник: V3Feed (внутренний)
        if v3feed:
            try:
                price = await self._fetch_from_v3feed_source(v3feed)
                if price and price > 0:
                    sources.append(PriceSource(
                        name="v3feed",
                        price=price,
                        timestamp=time.time(),
                        weight=0.9  # Немного меньший вес
                    ))
                    source_names.append("v3feed")
            except Exception as e:
                logger.debug(f"[MultiSourceOracle] V3Feed failed: {e}")
        
        # 3. Источник: Альтернативный RPC (если доступен)
        if lp_manager and hasattr(lp_manager, 'rotator'):
            try:
                # Сохраняем текущий RPC
                original_w3 = lp_manager.web3
                
                # Получаем цену через другой RPC
                lp_manager.rotator.rotate()
                price = await self._fetch_from_rpc_source(lp_manager, pool_address or "", rpc_index=1)
                
                # Восстанавливаем оригинальный RPC
                lp_manager.web3 = original_w3
                
                if price and price > 0:
                    sources.append(PriceSource(
                        name="rpc_alt",
                        price=price,
                        timestamp=time.time(),
                        weight=0.8
                    ))
                    source_names.append("rpc_alt")
            except Exception as e:
                logger.debug(f"[MultiSourceOracle] Alt RPC failed: {e}")
        
        # Проверяем достаточность источников
        if len(sources) < self.min_sources:
            raise OracleFailure(
                f"Insufficient valid price sources: {len(sources)}/{self.min_sources}. "
                f"Available: {source_names}"
            )
        
        # Рассчитываем медианную цену (устойчива к выбросам)
        prices = [s.price for s in sources]
        median_price = statistics.median(prices)
        
        # Взвешенное среднее для консенсуса
        total_weight = sum(s.weight for s in sources)
        weighted_sum = sum(s.price * s.weight for s in sources)
        consensus_price = weighted_sum / total_weight if total_weight > 0 else median_price
        
        # Проверка отклонений
        max_deviation = 0.0
        valid_sources = []
        for source in sources:
            deviation_pct = abs(source.price - median_price) / median_price if median_price > 0 else 0.0
            max_deviation = max(max_deviation, deviation_pct)
            
            if deviation_pct <= self.max_deviation_pct:
                valid_sources.append(source.name)
            else:
                logger.warning(
                    f"[MultiSourceOracle] ⚠️ Отклонение источника {source.name}: "
                    f"${source.price:.6f} vs median ${median_price:.6f} ({deviation_pct:.2%})"
                )
        
        # Рассчитываем уверенность (confidence)
        # Чем больше источников и меньше отклонений, тем выше уверенность
        sources_ratio = len(valid_sources) / len(sources) if sources else 0
        deviation_penalty = max(0, 1.0 - (max_deviation / self.max_deviation_pct))
        confidence = sources_ratio * deviation_penalty
        
        result = ConsensusResult(
            consensus_price=consensus_price,
            median_price=median_price,
            sources_count=len(sources),
            valid_sources=valid_sources,
            max_deviation_pct=max_deviation,
            confidence=confidence
        )
        
        logger.debug(
            f"[MultiSourceOracle] Консенсус: ${consensus_price:.6f} "
            f"(median: ${median_price:.6f}, sources: {len(sources)}, "
            f"confidence: {confidence:.2%}, max_dev: {max_deviation:.2%})"
        )
        
        return result





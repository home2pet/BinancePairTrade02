"""
Batching ребалансов для снижения затрат
Группирует мелкие ребалансы в один большой ордер
"""
import logging
import time
from typing import List, Dict, Optional
from dataclasses import dataclass

logger = logging.getLogger("batched_rebalancer")

@dataclass
class PendingDelta:
    """Отложенная дельта для батчинга"""
    delta_usd: float
    urgency: str  # 'low', 'normal', 'high', 'critical'
    timestamp: float

class BatchedRebalancer:
    """Группировка мелких ребалансов для снижения затрат"""
    
    def __init__(
        self, 
        min_batch_size_usd: float = 100.0,
        max_batch_size_usd: float = 10000.0  # Максимальный размер батча (10k USDC)
    ):
        self.pending_deltas: List[PendingDelta] = []
        self.min_batch_size = min_batch_size_usd
        self.max_batch_size = max_batch_size_usd  # НОВОЕ: Ограничение максимального размера
        self.last_batch_time = time.time()
    
    def add_delta(self, delta_usd: float, urgency: str = 'normal'):
        """
        Добавить дельту в очередь для батчинга
        urgency: 'low', 'normal', 'high', 'critical'
        """
        if abs(delta_usd) < 1.0:  # Игнорируем очень мелкие дельты
            return
        
        self.pending_deltas.append(PendingDelta(
            delta=delta_usd,
            urgency=urgency,
            timestamp=time.time()
        ))
        
        logger.debug(
            f"[BatchedRebalancer] Добавлена дельта: ${delta_usd:.2f}, urgency={urgency}, "
            f"всего в очереди: {len(self.pending_deltas)}"
        )
    
    def should_execute_batch(
        self, 
        max_wait_seconds: int = 900,  # 15 минут максимум ожидания
        min_wait_seconds: int = 60    # 1 минута минимум между батчами
    ) -> bool:
        """Проверка: пора ли исполнить batch?"""
        
        if not self.pending_deltas:
            return False
        
        # Критичные дельты исполняются немедленно
        if any(d.urgency == 'critical' for d in self.pending_deltas):
            logger.info("[BatchedRebalancer] 🔴 Критичная дельта в очереди - немедленное исполнение")
            return True
        
        # Accumulated size
        total_delta = sum(abs(d.delta) for d in self.pending_deltas)
        
        # НОВОЕ: Проверка максимального размера батча
        if total_delta >= self.max_batch_size:
            logger.warning(
                f"[BatchedRebalancer] ⚠️ Накопленный размер ${total_delta:.2f} >= max ${self.max_batch_size:.2f}, "
                f"исполняем немедленно (разобьем на части если нужно)"
            )
            return True
        
        if total_delta >= self.min_batch_size:
            logger.info(
                f"[BatchedRebalancer] ✅ Накоплен размер для батча: ${total_delta:.2f} >= ${self.min_batch_size:.2f}"
            )
            return True
        
        # Timeout: прошло достаточно времени с последнего батча
        time_since_last = time.time() - self.last_batch_time
        if time_since_last >= max_wait_seconds:
            logger.info(
                f"[BatchedRebalancer] ⏰ Timeout: прошло {time_since_last:.0f}s >= {max_wait_seconds}s"
            )
            return True
        
        # Минимальный интервал между батчами
        if time_since_last < min_wait_seconds:
            return False
        
        return False
    
    def get_net_delta(self) -> float:
        """Получить чистую дельту (net) после взаимной компенсации"""
        if not self.pending_deltas:
            return 0.0
        
        net_delta = sum(d.delta for d in self.pending_deltas)
        return net_delta
    
    def execute_batch(self) -> Optional[Dict]:
        """
        Подготовка данных для исполнения батча
        Returns: Dict с данными для исполнения или None если батч пустой
        """
        if not self.pending_deltas:
            return None
        
        # Net delta (взаимная компенсация)
        net_delta = self.get_net_delta()
        total_deltas_count = len(self.pending_deltas)
        
        logger.info(
            f"[BatchedRebalancer] 📦 Подготовка батча: {total_deltas_count} дельт, "
            f"net delta=${net_delta:.2f} (было ${sum(abs(d.delta) for d in self.pending_deltas):.2f})"
        )
        
        # Если после netting дельта слишком мала, пропускаем
        if abs(net_delta) < 5.0:  # Ниже 5 USDC после netting
            logger.info(
                f"[BatchedRebalancer] ⏭️ Net delta слишком мала после компенсации: ${net_delta:.2f}, пропускаем"
            )
            self.pending_deltas = []
            return None
        
        # Создаем данные для исполнения
        batch_data = {
            "net_delta": net_delta,
            "total_deltas": total_deltas_count,
            "total_gross": sum(abs(d.delta) for d in self.pending_deltas),
            "netting_saved": sum(abs(d.delta) for d in self.pending_deltas) - abs(net_delta),
            "timestamp": time.time(),
            "urgency": max(d.urgency for d in self.pending_deltas)  # Максимальная срочность
        }
        
        # Очищаем очередь
        self.pending_deltas = []
        self.last_batch_time = time.time()
        
        logger.info(
            f"[BatchedRebalancer] ✅ Батч готов к исполнению: net=${net_delta:.2f}, "
            f"экономия от netting=${batch_data['netting_saved']:.2f}"
        )
        
        return batch_data
    
    def clear_pending(self):
        """Очистить очередь ожидающих дельт"""
        cleared_count = len(self.pending_deltas)
        self.pending_deltas = []
        logger.info(f"[BatchedRebalancer] Очищена очередь: {cleared_count} дельт")
    
    def get_stats(self) -> Dict:
        """Получить статистику батчинга"""
        total_pending = sum(abs(d.delta) for d in self.pending_deltas)
        net_pending = self.get_net_delta()
        
        return {
            "pending_deltas_count": len(self.pending_deltas),
            "total_pending_usd": total_pending,
            "net_pending_usd": net_pending,
            "netting_saved_usd": total_pending - abs(net_pending),
            "last_batch_time": self.last_batch_time,
            "time_since_last_batch": time.time() - self.last_batch_time
        }


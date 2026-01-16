"""
Emergency Downscaler для автоматического deleveraging при критических условиях
"""
import logging
import time
from typing import Dict, Any, Optional

logger = logging.getLogger("emergency_downscaler")


class EmergencyDownscaler:
    """
    Автоматическое снижение leverage при критических условиях:
    - Высокая вероятность ликвидации (>15%)
    - Превышение VaR/CVaR limits
    - Критические предупреждения от мониторов
    """
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.min_reduction_pct = config.get("emergency_min_reduction_pct", 0.20)  # Минимум 20% сокращения
        self.max_reduction_pct = config.get("emergency_max_reduction_pct", 0.50)  # Максимум 50% за раз
        self.last_deleveraging_time = 0.0
        self.min_deleveraging_interval = config.get("min_deleveraging_interval_sec", 300)  # 5 минут между deleveraging
        self.total_reductions = 0
        
        logger.info(
            f"[EmergencyDownscaler] Инициализирован: "
            f"min_reduction={self.min_reduction_pct:.0%}, "
            f"max_reduction={self.max_reduction_pct:.0%}, "
            f"interval={self.min_deleveraging_interval}s"
        )
    
    async def trigger_deleveraging(
        self,
        current_position_size: float,
        target_reduction_pct: float,
        reason: str,
        hyper_api,
        pool_price: float,
        realistic_execution=None  # НОВОЕ: передать из trading_bot для лучшего исполнения
    ) -> Dict[str, Any]:
        """
        Запустить автоматическое снижение leverage
        
        Args:
            current_position_size: Текущий размер позиции (ASTER)
            target_reduction_pct: Процент сокращения (0.20 = 20%)
            reason: Причина deleveraging
            hyper_api: HyperliquidAPI instance
            pool_price: Текущая цена для расчета размера ордера
        
        Returns:
            Dict с результатами deleveraging
        """
        try:
            # Проверяем cooldown между deleveraging
            current_time = time.time()
            time_since_last = current_time - self.last_deleveraging_time
            
            if time_since_last < self.min_deleveraging_interval:
                remaining = self.min_deleveraging_interval - time_since_last
                logger.warning(
                    f"[EmergencyDownscaler] ⚠️ Deleveraging пропущен: "
                    f"прошло только {time_since_last:.0f}s с последнего "
                    f"(требуется {self.min_deleveraging_interval}s). "
                    f"Повторить через {remaining:.0f}s"
                )
                return {
                    'status': 'skipped',
                    'reason': f'Cooldown: {remaining:.0f}s remaining',
                    'reduction_pct': 0.0,
                    'reduction_size': 0.0
                }
            
            # Ограничиваем процент сокращения
            reduction_pct = max(
                self.min_reduction_pct,
                min(target_reduction_pct, self.max_reduction_pct)
            )
            
            # Рассчитываем размер сокращения
            reduction_size = current_position_size * reduction_pct
            
            # Минимальный размер ордера на Hyperliquid = 10 USDC
            min_order_value_usd = 10.0
            min_order_size_aster = min_order_value_usd / pool_price if pool_price > 0 else 0.0
            
            if reduction_size < min_order_size_aster:
                logger.warning(
                    f"[EmergencyDownscaler] ⚠️ Deleveraging пропущен: "
                    f"reduction_size {reduction_size:.4f} ASTER < min {min_order_size_aster:.4f} ASTER "
                    f"(${min_order_value_usd} USDC)"
                )
                return {
                    'status': 'skipped',
                    'reason': f'Size too small: {reduction_size:.4f} < {min_order_size_aster:.4f}',
                    'reduction_pct': 0.0,
                    'reduction_size': 0.0
                }
            
            logger.critical(
                f"[EmergencyDownscaler] 🔴 EMERGENCY DELEVERAGING: "
                f"Reducing position by {reduction_pct:.0%} ({reduction_size:.4f} ASTER). "
                f"Reason: {reason}"
            )
            
            # Закрываем часть short позиции (для short = buy)
            # reduction_size - это размер, который нужно закрыть (положительное число)
            try:
                # НОВОЕ: Используем realistic_execution если доступен, иначе прямой вызов API
                execution_result = None
                
                if realistic_execution:
                    # Используем realistic_execution для лучшего исполнения (maker orders, splitting, etc.)
                    logger.info("[EmergencyDownscaler] Используем realistic_execution для deleveraging")
                    execution_result = await realistic_execution.execute_order(
                        coin="ASTER",
                        is_buy=True,  # Закрываем short = buy
                        sz=reduction_size,
                        limit_px=pool_price * 1.002,  # 0.2% выше текущей цены для быстрого исполнения
                        is_critical=True,  # Критический случай - используем IOC если нужно
                        use_maker_price=True  # Пытаемся использовать maker price
                    )
                
                # Если нет executor или он не выполнился, используем прямой вызов API
                if not execution_result or execution_result.get('status') != 'ok':
                    # Прямой вызов через hyper_api для закрытия части позиции
                    # Для short: закрытие = buy (уменьшаем size)
                    close_result = hyper_api.place_order(
                        coin="ASTER",
                        is_buy=True,  # Закрываем short = buy
                        sz=reduction_size,
                        limit_px=pool_price * 1.002,  # 0.2% выше текущей цены для быстрого исполнения
                        order_type="Limit"  # Limit order для контроля цены
                    )
                    
                    if close_result and close_result.status == "ok":
                        execution_result = {
                            'status': 'ok',
                            'executed_size': reduction_size,
                            'average_price': pool_price
                        }
                    else:
                        execution_result = {
                            'status': 'error',
                            'message': close_result.message if close_result else 'Unknown error'
                        }
                
                if execution_result.get('status') == 'ok':
                    executed_size = execution_result.get('executed_size', reduction_size)
                    
                    self.last_deleveraging_time = current_time
                    self.total_reductions += 1
                    
                    logger.info(
                        f"[EmergencyDownscaler] ✅ Deleveraging успешно: "
                        f"Closed {executed_size:.4f} ASTER ({reduction_pct:.0%} of position)"
                    )
                    
                    return {
                        'status': 'success',
                        'reduction_pct': reduction_pct,
                        'reduction_size': executed_size,
                        'reason': reason,
                        'timestamp': current_time
                    }
                else:
                    logger.error(
                        f"[EmergencyDownscaler] ❌ Ошибка deleveraging: "
                        f"{execution_result.get('message', 'Unknown error')}"
                    )
                    return {
                        'status': 'error',
                        'reason': execution_result.get('message', 'Execution failed'),
                        'reduction_pct': 0.0,
                        'reduction_size': 0.0
                    }
                    
            except Exception as e:
                logger.error(
                    f"[EmergencyDownscaler] ❌ Ошибка при выполнении deleveraging: {e}",
                    exc_info=True
                )
                return {
                    'status': 'error',
                    'reason': str(e),
                    'reduction_pct': 0.0,
                    'reduction_size': 0.0
                }
                
        except Exception as e:
            logger.error(
                f"[EmergencyDownscaler] ❌ Критическая ошибка в trigger_deleveraging: {e}",
                exc_info=True
            )
            return {
                'status': 'error',
                'reason': str(e),
                'reduction_pct': 0.0,
                'reduction_size': 0.0
            }
    
    def get_stats(self) -> Dict[str, Any]:
        """Получить статистику deleveraging"""
        return {
            'total_reductions': self.total_reductions,
            'last_deleveraging_time': self.last_deleveraging_time,
            'time_since_last': time.time() - self.last_deleveraging_time if self.last_deleveraging_time > 0 else 0.0,
            'min_reduction_pct': self.min_reduction_pct,
            'max_reduction_pct': self.max_reduction_pct
        }


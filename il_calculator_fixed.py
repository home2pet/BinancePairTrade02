"""
IL Calculator Fixed - исправленный расчёт Impermanent Loss
КРИТИЧЕСКОЕ: Baseline = dynamic HODL, а не initial values
"""
import logging
import time
import math
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

logger = logging.getLogger("il_calculator_fixed")


@dataclass
class ILBaseline:
    """Baseline для расчёта IL (dynamic HODL)"""
    timestamp: float
    capital_usd: float  # Капитал в USD на момент baseline
    price: float  # Цена на момент baseline
    aster_amount: float  # Количество ASTER (если бы просто держали)
    usdt_amount: float  # Количество USDT (если бы просто держали)


class ILCalculatorFixed:
    """
    Исправленный калькулятор IL
    
    КРИТИЧЕСКОЕ:
    - Baseline = dynamic HODL (что было бы, если бы просто держали активы)
    - Baseline сбрасывается при add/remove liquidity
    - Baseline пересчитывается при ребалансе
    - IL считается по каждой LP позиции отдельно
    """
    
    def __init__(self):
        # Baselines для каждой позиции
        self.baselines: Dict[str, ILBaseline] = {}  # {position_id: ILBaseline}
        
        logger.info("[ILCalculatorFixed] Инициализирован исправленный IL калькулятор")
    
    def set_baseline(
        self,
        position_id: str,
        capital_usd: float,
        price: float,
        aster_amount: float = 0.0,
        usdt_amount: float = 0.0
    ):
        """
        Установить baseline для позиции
        
        КРИТИЧЕСКОЕ: Вызывается при:
        - Создании новой LP позиции
        - Добавлении ликвидности (add liquidity)
        - Удалении ликвидности (remove liquidity)
        - Ребалансе позиции
        
        Args:
            position_id: ID позиции
            capital_usd: Капитал в USD на момент baseline
            price: Цена на момент baseline
            aster_amount: Количество ASTER (если известна структура)
            usdt_amount: Количество USDT (если известна структура)
        """
        # Если aster_amount и usdt_amount не указаны, рассчитываем из capital_usd и price
        if aster_amount == 0.0 and usdt_amount == 0.0:
            # Предполагаем 50/50 распределение (можно настроить)
            aster_amount = (capital_usd / 2.0) / price if price > 0 else 0.0
            usdt_amount = capital_usd / 2.0
        
        baseline = ILBaseline(
            timestamp=time.time(),
            capital_usd=capital_usd,
            price=price,
            aster_amount=aster_amount,
            usdt_amount=usdt_amount
        )
        
        self.baselines[position_id] = baseline
        
        logger.info(
            f"[ILCalculatorFixed] Baseline установлен для позиции {position_id}: "
            f"capital=${capital_usd:.2f}, price={price:.6f}, "
            f"ASTER={aster_amount:.4f}, USDT={usdt_amount:.4f}"
        )
    
    def calculate_il(
        self,
        position_id: str,
        current_price: float,
        current_aster: float,
        current_usdt: float
    ) -> Tuple[float, float]:
        """
        Рассчитать IL для позиции
        
        КРИТИЧЕСКОЕ: Использует dynamic HODL baseline, а не initial values
        
        Args:
            position_id: ID позиции
            current_price: Текущая цена
            current_aster: Текущее количество ASTER в LP
            current_usdt: Текущее количество USDT в LP
            
        Returns:
            (il_usd, il_pct)
        """
        if position_id not in self.baselines:
            logger.warning(
                f"[ILCalculatorFixed] Baseline не найден для позиции {position_id}, "
                f"используем текущие значения как baseline"
            )
            self.set_baseline(position_id, current_aster * current_price + current_usdt, current_price, current_aster, current_usdt)
            return 0.0, 0.0
        
        baseline = self.baselines[position_id]
        
        # Текущая стоимость LP позиции
        lp_value_usd = current_aster * current_price + current_usdt
        
        # HODL value (что было бы, если бы просто держали активы)
        # Baseline содержит aster_amount и usdt_amount на момент установки baseline
        hodl_value_usd = (
            baseline.aster_amount * current_price +  # ASTER переоценён по текущей цене
            baseline.usdt_amount  # USDT остаётся без изменений
        )
        
        # IL = LP value - HODL value
        il_usd = lp_value_usd - hodl_value_usd
        
        # IL в процентах
        if hodl_value_usd > 0:
            il_pct = (il_usd / hodl_value_usd) * 100.0
        else:
            il_pct = 0.0
        
        logger.debug(
            f"[ILCalculatorFixed] IL для позиции {position_id}: "
            f"LP=${lp_value_usd:.2f}, HODL=${hodl_value_usd:.2f}, "
            f"IL=${il_usd:.2f} ({il_pct:.2f}%)"
        )
        
        return il_usd, il_pct
    
    def reset_baseline_on_add_liquidity(
        self,
        position_id: str,
        added_capital_usd: float,
        current_price: float
    ):
        """
        Сбросить baseline при добавлении ликвидности
        
        КРИТИЧЕСКОЕ: При добавлении ликвидности baseline должен быть пересчитан
        """
        if position_id not in self.baselines:
            # Новая позиция
            self.set_baseline(position_id, added_capital_usd, current_price)
        else:
            # Существующая позиция - пересчитываем baseline
            old_baseline = self.baselines[position_id]
            new_capital = old_baseline.capital_usd + added_capital_usd
            
            # Пересчитываем пропорции
            new_aster = (new_capital / 2.0) / current_price if current_price > 0 else 0.0
            new_usdt = new_capital / 2.0
            
            self.set_baseline(position_id, new_capital, current_price, new_aster, new_usdt)
            
            logger.info(
                f"[ILCalculatorFixed] Baseline пересчитан при добавлении ликвидности: "
                f"{position_id}, added=${added_capital_usd:.2f}, new_capital=${new_capital:.2f}"
            )
    
    def reset_baseline_on_remove_liquidity(
        self,
        position_id: str,
        removed_capital_usd: float,
        current_price: float
    ):
        """
        Сбросить baseline при удалении ликвидности
        
        КРИТИЧЕСКОЕ: При удалении ликвидности baseline должен быть пересчитан
        """
        if position_id not in self.baselines:
            logger.warning(f"[ILCalculatorFixed] Baseline не найден для позиции {position_id}")
            return
        
        old_baseline = self.baselines[position_id]
        new_capital = max(0.0, old_baseline.capital_usd - removed_capital_usd)
        
        if new_capital <= 0:
            # Вся ликвидность удалена
            del self.baselines[position_id]
            logger.info(f"[ILCalculatorFixed] Baseline удалён (вся ликвидность удалена): {position_id}")
        else:
            # Пересчитываем пропорции
            new_aster = (new_capital / 2.0) / current_price if current_price > 0 else 0.0
            new_usdt = new_capital / 2.0
            
            self.set_baseline(position_id, new_capital, current_price, new_aster, new_usdt)
            
            logger.info(
                f"[ILCalculatorFixed] Baseline пересчитан при удалении ликвидности: "
                f"{position_id}, removed=${removed_capital_usd:.2f}, new_capital=${new_capital:.2f}"
            )
    
    def reset_baseline_on_rebalance(
        self,
        position_id: str,
        new_capital_usd: float,
        new_price: float
    ):
        """
        Сбросить baseline при ребалансе
        
        КРИТИЧЕСКОЕ: При ребалансе baseline должен быть пересчитан
        """
        self.set_baseline(position_id, new_capital_usd, new_price)
        logger.info(
            f"[ILCalculatorFixed] Baseline пересчитан при ребалансе: "
            f"{position_id}, new_capital=${new_capital_usd:.2f}, new_price={new_price:.6f}"
        )
    
    def get_baseline(self, position_id: str) -> Optional[ILBaseline]:
        """Получить baseline для позиции"""
        return self.baselines.get(position_id)




"""
Gamma Loss Calculator - расчёт денежного убытка от gamma (не exposure!)
КРИТИЧЕСКОЕ: Gamma loss = -(LP_PnL - HODL_PnL - Fees)
"""
import logging
import time
from dataclasses import dataclass
from typing import Optional, Tuple

logger = logging.getLogger("gamma_loss_calculator")


@dataclass
class GammaLossSnapshot:
    """Снимок для расчёта gamma loss"""
    timestamp: float
    lp_value_usd: float  # Текущая стоимость LP позиции
    hodl_value_usd: float  # Стоимость HODL позиции
    fees_earned_usd: float  # Комиссии, заработанные за период
    gamma_loss_usd: float  # Gamma loss = -(LP_PnL - HODL_PnL - Fees)


class GammaLossCalculator:
    """
    Калькулятор Gamma Loss
    
    КРИТИЧЕСКОЕ:
    - Gamma loss = денежный убыток, а не exposure
    - Формула: gamma_loss = -(LP_PnL - HODL_PnL - Fees)
    - Gamma loss агрегируется и вычитается из equity
    """
    
    def __init__(self, financial_ledger):
        self.financial_ledger = financial_ledger
        self.snapshots: list = []  # История снимков для расчёта
        self.last_snapshot: Optional[GammaLossSnapshot] = None
        
        logger.info("[GammaLossCalculator] Инициализирован калькулятор gamma loss")
    
    def calculate_gamma_loss(
        self,
        lp_value_usd: float,
        hodl_value_usd: float,
        fees_earned_usd: float,
        previous_lp_value_usd: Optional[float] = None,
        previous_hodl_value_usd: Optional[float] = None,
        previous_fees_earned_usd: Optional[float] = None
    ) -> Tuple[float, GammaLossSnapshot]:
        """
        Рассчитать gamma loss
        
        КРИТИЧЕСКОЕ: Формула gamma_loss = -(LP_PnL - HODL_PnL - Fees)
        
        Args:
            lp_value_usd: Текущая стоимость LP позиции
            hodl_value_usd: Текущая стоимость HODL позиции
            fees_earned_usd: Комиссии, заработанные за период
            previous_lp_value_usd: Предыдущая стоимость LP (для расчёта изменения)
            previous_hodl_value_usd: Предыдущая стоимость HODL (для расчёта изменения)
            previous_fees_earned_usd: Предыдущие комиссии (для расчёта изменения)
            
        Returns:
            (gamma_loss_usd, snapshot)
        """
        # Если нет предыдущих значений, используем текущие как baseline
        if previous_lp_value_usd is None:
            previous_lp_value_usd = lp_value_usd
        if previous_hodl_value_usd is None:
            previous_hodl_value_usd = hodl_value_usd
        if previous_fees_earned_usd is None:
            previous_fees_earned_usd = fees_earned_usd
        
        # Рассчитываем изменения
        lp_pnl = lp_value_usd - previous_lp_value_usd
        hodl_pnl = hodl_value_usd - previous_hodl_value_usd
        fees_delta = fees_earned_usd - previous_fees_earned_usd
        
        # КРИТИЧЕСКОЕ: Gamma loss = -(LP_PnL - HODL_PnL - Fees)
        # Если LP_PnL < HODL_PnL + Fees, то gamma_loss > 0 (убыток)
        gamma_loss_usd = -(lp_pnl - hodl_pnl - fees_delta)
        
        snapshot = GammaLossSnapshot(
            timestamp=time.time(),
            lp_value_usd=lp_value_usd,
            hodl_value_usd=hodl_value_usd,
            fees_earned_usd=fees_earned_usd,
            gamma_loss_usd=gamma_loss_usd
        )
        
        self.snapshots.append(snapshot)
        self.last_snapshot = snapshot
        
        # ФИНАНСОВЫЙ УЧЁТ: Записываем gamma loss в Ledger (если значимый)
        if abs(gamma_loss_usd) > 0.01:
            from financial_ledger import TransactionType
            self.financial_ledger.record_transaction(
                TransactionType.GAMMA_LOSS,
                -abs(gamma_loss_usd),  # Всегда отрицательное (убыток)
                f"Gamma loss: LP_PnL={lp_pnl:.2f}, HODL_PnL={hodl_pnl:.2f}, Fees={fees_delta:.2f}",
                gamma_loss_usd=gamma_loss_usd,
                lp_pnl=lp_pnl,
                hodl_pnl=hodl_pnl,
                fees=fees_delta
            )
        
        logger.debug(
            f"[GammaLoss] Calculated: LP_PnL={lp_pnl:.2f}, HODL_PnL={hodl_pnl:.2f}, "
            f"Fees={fees_delta:.2f}, Gamma Loss={gamma_loss_usd:.2f} USD"
        )
        
        return gamma_loss_usd, snapshot




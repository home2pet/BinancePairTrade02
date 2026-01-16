"""
Daily Audit Report - генерация ежедневного аудита с полной разбивкой
КРИТИЧЕСКОЕ: Любое изменение баланса должно быть полностью объяснено
"""
import logging
from datetime import datetime, timedelta
from typing import Optional
from financial_ledger import FinancialLedger, DailyAudit

logger = logging.getLogger("daily_audit_report")


class DailyAuditReporter:
    """
    Генератор ежедневных аудиторских отчётов
    
    КРИТИЧЕСКОЕ: Проверяет, что все изменения баланса объяснены
    """
    
    def __init__(self, financial_ledger: FinancialLedger):
        self.financial_ledger = financial_ledger
        logger.info("[DailyAuditReporter] Инициализирован генератор аудиторских отчётов")
    
    def generate_today_audit(self) -> DailyAudit:
        """Сгенерировать аудит за сегодня"""
        today = datetime.now().strftime("%Y-%m-%d")
        return self.financial_ledger.generate_daily_audit(today)
    
    def generate_audit_for_date(self, date: str) -> DailyAudit:
        """Сгенерировать аудит за указанную дату"""
        return self.financial_ledger.generate_daily_audit(date)
    
    def print_audit_report(self, audit: DailyAudit):
        """Вывести аудиторский отчёт в консоль"""
        report = self.financial_ledger.format_daily_audit(audit)
        print("\n" + "=" * 80)
        print(f"DAILY AUDIT REPORT - {audit.date}")
        print("=" * 80)
        print(report)
        print("=" * 80 + "\n")
        
        # Логируем также
        logger.info(f"[DailyAudit] {audit.date}: Equity {audit.equity_start:.2f} → {audit.equity_end:.2f}, "
                   f"Δ={audit.delta_equity:+.2f}, Explained={audit.total_explained:+.2f}, "
                   f"Unexplained={audit.unexplained_drift:+.2f}, Balanced={audit.is_balanced}")
    
    def check_balance_consistency(self, audit: DailyAudit) -> bool:
        """
        Проверить консистентность баланса
        
        Returns:
            True если баланс сходится, False если есть unexplained drift
        """
        if not audit.is_balanced:
            logger.error(
                f"[DailyAudit] ⚠️ UNEXPLAINED DRIFT: {audit.unexplained_drift:+.2f} USD "
                f"({audit.unexplained_drift/audit.delta_equity*100:.1f}% от изменения баланса)"
            )
            return False
        
        logger.info(f"[DailyAudit] ✅ Balance verified: все изменения объяснены")
        return True
    
    def generate_weekly_summary(self) -> str:
        """Сгенерировать недельную сводку"""
        today = datetime.now()
        week_start = today - timedelta(days=7)
        
        total_il = 0.0
        total_gamma_loss = 0.0
        total_slippage_hyper = 0.0
        total_slippage_pancake = 0.0
        total_fees = 0.0
        total_equity_change = 0.0
        
        for i in range(7):
            date = (week_start + timedelta(days=i)).strftime("%Y-%m-%d")
            audit = self.financial_ledger.generate_daily_audit(date)
            
            total_il += audit.il_total
            total_gamma_loss += audit.gamma_loss_total
            total_slippage_hyper += audit.slippage_hyper_total
            total_slippage_pancake += audit.slippage_pancake_total
            total_fees += audit.fees_earned_total
            total_equity_change += audit.delta_equity
        
        summary = f"""
WEEKLY SUMMARY ({week_start.strftime('%Y-%m-%d')} to {today.strftime('%Y-%m-%d')})
================================================================================
Total Equity Change:     {total_equity_change:+.2f} USD
Total IL:                {total_il:+.2f} USD
Total Gamma Loss:        {total_gamma_loss:+.2f} USD
Total Slippage (Hyper):  {total_slippage_hyper:+.2f} USD
Total Slippage (Pancake): {total_slippage_pancake:+.2f} USD
Total Fees Earned:       {total_fees:+.2f} USD
================================================================================
"""
        return summary




"""
AttributionReporter - форматирование отчетов атрибуции и JSONL вывод
"""
import logging
import json
import os
from pathlib import Path
from typing import Optional
from datetime import datetime

from attribution.attribution_engine import AttributionReport

logger = logging.getLogger("attribution_reporter")


class AttributionReporter:
    """
    Репортер для форматирования и сохранения отчетов атрибуции
    """
    
    def __init__(self, reports_dir: str = "reports/attribution"):
        """
        Args:
            reports_dir: Директория для сохранения JSONL файлов
        """
        self.reports_dir = Path(reports_dir)
        self.reports_dir.mkdir(parents=True, exist_ok=True)
    
    def format_report(self, report: AttributionReport) -> str:
        """
        Форматировать отчет в человекочитаемый вид
        
        Returns:
            Отформатированная строка
        """
        lines = []
        
        # Заголовок
        status = "OK" if report.ok else "⚠️ RESIDUAL"
        lines.append(
            f"ΔEquity: {report.delta_equity:+.2f} USD "
            f"({report.equity_from:.2f} -> {report.equity_to:.2f}) [{status}]"
        )
        
        # Realized компоненты
        if report.realized:
            lines.append("Realized:")
            for comp in report.realized:
                sign = "+" if comp.usd >= 0 else "-"
                lines.append(f"  {sign} {comp.name}: {comp.usd:+.2f}")
        else:
            lines.append("Realized: (none)")
        
        # Unrealized компоненты
        if report.unrealized:
            lines.append("Unrealized:")
            for comp in report.unrealized:
                sign = "+" if comp.usd >= 0 else "-"
                lines.append(f"  {sign} {comp.name}: {comp.usd:+.2f}")
        else:
            lines.append("Unrealized: (none)")
        
        # Residual
        residual_status = "✅" if report.ok else "⚠️"
        lines.append(f"Residual: {report.residual:+.4f} {residual_status}")
        
        # Метаданные (если есть)
        if report.action_id or report.reason:
            lines.append("")
            if report.action_id:
                lines.append(f"Action: {report.action_id}")
            if report.reason:
                lines.append(f"Reason: {report.reason}")
        
        return "\n".join(lines)
    
    def write_jsonl(self, report: AttributionReport) -> Optional[str]:
        """
        Записать отчет в JSONL файл
        
        Args:
            report: AttributionReport
        
        Returns:
            Путь к файлу или None при ошибке
        """
        try:
            # Имя файла: attribution_YYYY-MM-DD.jsonl
            date_str = datetime.utcfromtimestamp(report.ts_to).strftime("%Y-%m-%d")
            filename = f"attribution_{date_str}.jsonl"
            filepath = self.reports_dir / filename
            
            # Подготавливаем данные для JSON
            data = {
                "ts_from": report.ts_from,
                "ts_to": report.ts_to,
                "equity_from": report.equity_from,
                "equity_to": report.equity_to,
                "delta_equity": report.delta_equity,
                "realized": {
                    comp.name: comp.usd for comp in report.realized
                },
                "unrealized": {
                    comp.name: comp.usd for comp in report.unrealized
                },
                "components_sum": report.components_sum,
                "residual": report.residual,
                "ok": report.ok
            }
            
            # Метаданные (если есть)
            if report.action_id:
                data["action_id"] = report.action_id
            if report.reason:
                data["reason"] = report.reason
            
            # Атомарная запись (append mode)
            with open(filepath, "a", encoding="utf-8") as f:
                json_line = json.dumps(data, ensure_ascii=False)
                f.write(json_line + "\n")
            
            logger.debug(f"[AttributionReporter] Записан отчет в {filepath}")
            return str(filepath)
            
        except Exception as e:
            logger.error(f"[AttributionReporter] Ошибка записи JSONL: {e}", exc_info=True)
            return None
    
    def format_and_log(
        self,
        report: AttributionReport,
        min_delta_usd: float = 1.0,
        log_level: int = logging.INFO
    ) -> str:
        """
        Форматировать отчет и логировать если delta >= min_delta_usd
        
        Args:
            report: AttributionReport
            min_delta_usd: Минимальная дельта для логирования
            log_level: Уровень логирования
        
        Returns:
            Отформатированная строка
        """
        formatted = self.format_report(report)
        
        # Логируем если delta >= min_delta_usd или есть residual
        if abs(report.delta_equity) >= min_delta_usd or not report.ok:
            logger.log(log_level, f"[Attribution]\n{formatted}")
        else:
            logger.debug(f"[Attribution]\n{formatted}")
        
        return formatted


"""
Модуль для сохранения и загрузки истории ключевых метрик торгового бота.
История сохраняется в JSON файл и не удаляется при перезапуске бота.
"""
import json
import os
import time
import logging
from datetime import datetime
from typing import Dict, Any, List, Optional
from pathlib import Path

logger = logging.getLogger("metrics_history")

class MetricsHistory:
    """Класс для управления историей метрик"""
    
    def __init__(self, history_file: str = "metrics_history.json"):
        """
        Инициализация менеджера истории метрик
        
        Args:
            history_file: Путь к файлу истории (по умолчанию metrics_history.json в корне проекта)
        """
        # Определяем путь к файлу истории
        project_root = Path(__file__).parent
        self.history_file = project_root / history_file
        self.history: List[Dict[str, Any]] = []
        self.max_history_size = 10000  # Максимум 10000 записей (можно настроить)
        
        # Загружаем существующую историю при инициализации
        self.load_history()
    
    def load_history(self) -> None:
        """Загрузка истории из файла"""
        try:
            if self.history_file.exists():
                with open(self.history_file, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                    if isinstance(data, list):
                        self.history = data
                        logger.info(f"[MetricsHistory] Загружено {len(self.history)} записей из истории")
                    else:
                        # Старый формат (dict) - конвертируем в список
                        self.history = []
                        logger.warning("[MetricsHistory] Старый формат истории обнаружен, начинаем новую историю")
            else:
                logger.info("[MetricsHistory] Файл истории не найден, создаем новую историю")
                self.history = []
        except Exception as e:
            logger.error(f"[MetricsHistory] Ошибка загрузки истории: {e}")
            self.history = []
    
    def save_metric(self, metric_data: Dict[str, Any]) -> None:
        """
        Сохранение метрики в историю
        
        Args:
            metric_data: Словарь с метриками для сохранения
        """
        try:
            # Добавляем timestamp если его нет
            if "timestamp" not in metric_data:
                metric_data["timestamp"] = time.time()
            
            # Добавляем дату/время в читаемом формате
            if "datetime" not in metric_data:
                metric_data["datetime"] = datetime.fromtimestamp(metric_data["timestamp"]).strftime("%Y-%m-%d %H:%M:%S")
            
            # Добавляем запись в историю
            self.history.append(metric_data)
            
            # Ограничиваем размер истории (удаляем самые старые записи)
            if len(self.history) > self.max_history_size:
                removed = len(self.history) - self.max_history_size
                self.history = self.history[removed:]
                logger.debug(f"[MetricsHistory] История превысила лимит, удалено {removed} старых записей")
            
            # Сохраняем в файл
            self._save_to_file()
            
        except Exception as e:
            logger.error(f"[MetricsHistory] Ошибка сохранения метрики: {e}", exc_info=True)
    
    def _save_to_file(self) -> None:
        """Сохранение истории в файл"""
        try:
            # Создаем резервную копию перед сохранением
            if self.history_file.exists():
                backup_file = self.history_file.with_suffix('.json.backup')
                try:
                    import shutil
                    shutil.copy2(self.history_file, backup_file)
                except Exception as backup_error:
                    logger.warning(f"[MetricsHistory] Не удалось создать резервную копию: {backup_error}")
            
            # Сохраняем в файл
            with open(self.history_file, 'w', encoding='utf-8') as f:
                json.dump(self.history, f, indent=2, ensure_ascii=False)
            
        except Exception as e:
            logger.error(f"[MetricsHistory] Ошибка сохранения в файл: {e}", exc_info=True)
    
    def get_history(self, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        Получение истории метрик
        
        Args:
            limit: Максимальное количество записей (None = все)
        
        Returns:
            Список записей истории
        """
        if limit is None:
            return self.history.copy()
        return self.history[-limit:] if limit > 0 else []
    
    def get_latest_metric(self) -> Optional[Dict[str, Any]]:
        """Получение последней метрики"""
        if self.history:
            return self.history[-1]
        return None
    
    def get_metrics_summary(self) -> Dict[str, Any]:
        """
        Получение сводки по истории метрик
        
        Returns:
            Словарь со сводкой: начальный капитал, текущий капитал, общий PnL, ROI, количество записей и т.д.
        """
        if not self.history:
            return {
                "total_records": 0,
                "message": "История пуста"
            }
        
        # Находим первую и последнюю запись
        first_record = self.history[0]
        last_record = self.history[-1]
        
        initial_equity = first_record.get("initial_equity", 0)
        current_equity = last_record.get("current_equity", 0)
        total_pnl = current_equity - initial_equity
        roi_pct = (total_pnl / initial_equity * 100) if initial_equity > 0 else 0.0
        
        # Находим максимальный и минимальный капитал
        equities = [r.get("current_equity", 0) for r in self.history if "current_equity" in r]
        max_equity = max(equities) if equities else 0
        min_equity = min(equities) if equities else 0
        
        # Находим максимальный PnL
        pnls = [r.get("total_pnl", 0) for r in self.history if "total_pnl" in r]
        max_pnl = max(pnls) if pnls else 0
        min_pnl = min(pnls) if pnls else 0
        
        # Время работы
        if len(self.history) > 1:
            time_span = last_record.get("timestamp", 0) - first_record.get("timestamp", 0)
            hours = time_span / 3600
        else:
            hours = 0
        
        return {
            "total_records": len(self.history),
            "first_record_time": first_record.get("datetime", "N/A"),
            "last_record_time": last_record.get("datetime", "N/A"),
            "initial_equity": initial_equity,
            "current_equity": current_equity,
            "total_pnl": total_pnl,
            "roi_pct": roi_pct,
            "max_equity": max_equity,
            "min_equity": min_equity,
            "max_pnl": max_pnl,
            "min_pnl": min_pnl,
            "hours_worked": hours,
            "is_profitable": total_pnl >= 0
        }
    
    def get_profitability_trend(self, days: int = 7) -> Dict[str, Any]:
        """
        Получение тренда рентабельности за последние N дней
        
        Args:
            days: Количество дней для анализа
        
        Returns:
            Словарь с трендом: прибыльность, средний PnL, тренд (растет/падает)
        """
        if not self.history:
            return {"message": "История пуста"}
        
        cutoff_time = time.time() - (days * 24 * 3600)
        recent_records = [r for r in self.history if r.get("timestamp", 0) >= cutoff_time]
        
        if not recent_records:
            return {"message": f"Нет записей за последние {days} дней"}
        
        # Анализируем тренд
        pnls = [r.get("total_pnl", 0) for r in recent_records if "total_pnl" in r]
        if not pnls:
            return {"message": "Нет данных о PnL"}
        
        avg_pnl = sum(pnls) / len(pnls)
        first_pnl = pnls[0]
        last_pnl = pnls[-1]
        trend = "растет" if last_pnl > first_pnl else "падает" if last_pnl < first_pnl else "стабилен"
        
        profitable_count = sum(1 for pnl in pnls if pnl >= 0)
        profitability_pct = (profitable_count / len(pnls) * 100) if pnls else 0
        
        return {
            "period_days": days,
            "records_count": len(recent_records),
            "avg_pnl": avg_pnl,
            "first_pnl": first_pnl,
            "last_pnl": last_pnl,
            "trend": trend,
            "profitability_pct": profitability_pct,
            "is_profitable": last_pnl >= 0
        }
















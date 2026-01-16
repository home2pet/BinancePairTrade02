"""
Веб-мониторинг для торгового бота
Предоставляет веб-интерфейс для мониторинга работы бота в реальном времени
"""
import logging
from flask import Flask, render_template, jsonify, request
from flask_cors import CORS
import threading
import time
from typing import Optional, Dict, Any
from datetime import datetime, timedelta

logger = logging.getLogger("web_monitor")

# Отключаем логи werkzeug (Flask сервера) - они засоряют консоль
logging.getLogger("werkzeug").setLevel(logging.WARNING)

class WebMonitor:
    """Веб-сервер для мониторинга торгового бота"""
    
    def __init__(self, bot_instance=None, port: int = 5000, host: str = "0.0.0.0"):
        """
        Инициализация веб-монитора
        
        Args:
            bot_instance: Экземпляр RealTradingBot для получения данных
            port: Порт для веб-сервера
            host: Хост для веб-сервера (0.0.0.0 для доступа извне)
        """
        self.bot = bot_instance
        self.port = port
        self.host = host
        self.app = Flask(__name__, 
                        template_folder='templates',
                        static_folder='static')
        CORS(self.app)  # Разрешаем CORS для API
        
        # Кэш данных для быстрого доступа
        self.data_cache = {
            "last_update": 0,
            "equity_history": [],
            "price_history": [],
            "metrics": {},
            "alerts": []
        }
        
        # Настройка роутов
        self._setup_routes()
        
        # Флаг работы сервера
        self.is_running = False
        self.server_thread = None
        
    def _setup_routes(self):
        """Настройка маршрутов Flask"""
        
        @self.app.route('/')
        def index():
            """Главная страница"""
            return render_template('index.html')
        
        @self.app.route('/api/status')
        def api_status():
            """API: Общий статус бота"""
            try:
                status = self._get_status()
                return jsonify(status)
            except Exception as e:
                logger.error(f"Error getting status: {e}")
                return jsonify({"error": str(e)}), 500
        
        @self.app.route('/api/metrics')
        def api_metrics():
            """API: Метрики производительности"""
            try:
                metrics = self._get_metrics()
                return jsonify(metrics)
            except Exception as e:
                logger.error(f"Error getting metrics: {e}")
                return jsonify({"error": str(e)}), 500
        
        @self.app.route('/api/equity')
        def api_equity():
            """API: История equity"""
            try:
                equity_data = self._get_equity_history()
                return jsonify(equity_data)
            except Exception as e:
                logger.error(f"Error getting equity: {e}")
                return jsonify({"error": str(e)}), 500
        
        @self.app.route('/api/prices')
        def api_prices():
            """API: История цен и текущие цены"""
            try:
                price_data = self._get_price_history()
                # Добавляем текущие цены из state
                if hasattr(self.bot, 'state') and self.bot:
                    price_data.update({
                        "current_pool_price": self.bot.state.current_pool_price,
                        "current_hyper_price": self.bot.state.current_hyper_price,
                        "current_spread_pct": self.bot.state.current_spread_pct,
                        "pool_price": self.bot.state.current_pool_price,  # Для совместимости
                        "hyper_price": self.bot.state.current_hyper_price,  # Для совместимости
                        "spread_pct": self.bot.state.current_spread_pct  # Для совместимости
                    })
                return jsonify(price_data)
            except Exception as e:
                logger.error(f"Error getting prices: {e}")
                return jsonify({"error": str(e)}), 500
        
        @self.app.route('/api/positions')
        def api_positions():
            """API: Информация о позициях"""
            try:
                positions = self._get_positions()
                return jsonify(positions)
            except Exception as e:
                logger.error(f"Error getting positions: {e}")
                return jsonify({"error": str(e)}), 500
        
        @self.app.route('/api/risk')
        def api_risk():
            """API: Информация о рисках"""
            try:
                risk_data = self._get_risk_info()
                return jsonify(risk_data)
            except Exception as e:
                logger.error(f"Error getting risk: {e}")
                return jsonify({"error": str(e)}), 500
        
        @self.app.route('/api/alerts')
        def api_alerts():
            """API: Последние алерты"""
            try:
                alerts = self._get_alerts()
                return jsonify(alerts)
            except Exception as e:
                logger.error(f"Error getting alerts: {e}")
                return jsonify({"error": str(e)}), 500
        
        @self.app.route('/api/logs')
        def api_logs():
            """API: Последние логи"""
            try:
                lines = request.args.get('lines', 100, type=int)
                logs = self._get_logs(lines)
                return jsonify({"logs": logs})
            except Exception as e:
                logger.error(f"Error getting logs: {e}")
                return jsonify({"error": str(e)}), 500
    
    def _get_status(self) -> Dict[str, Any]:
        """Получение общего статуса бота"""
        if not self.bot:
            return {"status": "no_bot", "message": "Bot instance not available"}
        
        try:
            # Базовый статус
            status = {
                "status": "running",
                "timestamp": time.time(),
                "uptime_seconds": time.time() - (self.bot.start_time if hasattr(self.bot, 'start_time') else time.time()),
                "bot_initialized": True
            }
            
            # Статус из state
            if hasattr(self.bot, 'state'):
                state_stats = self.bot.state.get_stats()
                
                # Получаем актуальный equity если есть цены
                current_equity = state_stats.get("current_equity", 0)
                if current_equity == 0 and self.bot.state.current_pool_price and self.bot.state.current_hyper_price:
                    try:
                        if hasattr(self.bot, 'calculate_total_equity'):
                            equity_data = self.bot.calculate_total_equity(
                                self.bot.state.current_pool_price,
                                self.bot.state.current_hyper_price
                            )
                            current_equity = equity_data.get("total_equity", 0)
                            self.bot.state.total_equity = current_equity
                    except Exception as e:
                        logger.debug(f"Error calculating equity in status: {e}")
                
                status.update({
                    "total_trades": state_stats.get("total_trades", 0),
                    "win_rate": state_stats.get("win_rate", 0),
                    "current_equity": current_equity,
                    "total_pnl": state_stats.get("total_pnl", 0),
                    "short_position": state_stats.get("short_position", 0),
                    "lp_value_usd": state_stats.get("lp_value_usd", 0),
                    "lp_aster_exposure": state_stats.get("lp_aster_exposure", 0),
                })
            
            # Производительность
            if hasattr(self.bot, 'perf_monitor'):
                perf_stats = self.bot.perf_monitor.get_performance_stats()
                status.update({
                    "health_status": perf_stats.get("health_status", "UNKNOWN"),
                    "health_score": perf_stats.get("health_score", 0),
                    "error_rate": perf_stats.get("error_rate", 0),
                    "cycles_per_hour": perf_stats.get("cycles_per_hour", 0),
                })
            
            return status
            
        except Exception as e:
            logger.error(f"Error in _get_status: {e}")
            return {"status": "error", "error": str(e)}
    
    def _get_metrics(self) -> Dict[str, Any]:
        """Получение метрик производительности"""
        if not self.bot:
            return {"error": "Bot instance not available"}
        
        try:
            metrics = {}
            
            # Получаем актуальные цены из state
            pool_price = None
            hyper_price = None
            
            if hasattr(self.bot, 'state'):
                pool_price = self.bot.state.current_pool_price
                hyper_price = self.bot.state.current_hyper_price
                metrics.update({
                    "current_spread_pct": self.bot.state.current_spread_pct or 0.0,
                    "pool_price": pool_price or 0.0,
                    "hyper_price": hyper_price or 0.0,
                })
            
            # Если цены есть, обновляем equity
            if pool_price and hyper_price and hasattr(self.bot, 'calculate_total_equity'):
                try:
                    equity_data = self.bot.calculate_total_equity(pool_price, hyper_price)
                    metrics.update({
                        "current_equity": equity_data.get("total_equity", 0),
                        "total_equity": equity_data.get("total_equity", 0),
                    })
                    # Обновляем state.total_equity для других методов
                    if hasattr(self.bot, 'state'):
                        self.bot.state.total_equity = equity_data.get("total_equity", 0)
                except Exception as e:
                    logger.debug(f"Error calculating equity: {e}")
            
            # Метрики производительности
            if hasattr(self.bot, 'calculate_performance_metrics'):
                try:
                    perf_metrics = self.bot.calculate_performance_metrics()
                    metrics.update(perf_metrics)
                except Exception as e:
                    logger.debug(f"Error calculating performance metrics: {e}")
            
            # Метрики из performance monitor
            if hasattr(self.bot, 'perf_monitor'):
                try:
                    perf_stats = self.bot.perf_monitor.get_performance_stats()
                    metrics.update({
                        "performance": perf_stats
                    })
                except Exception as e:
                    logger.debug(f"Error getting performance stats: {e}")
            
            return metrics
            
        except Exception as e:
            logger.error(f"Error in _get_metrics: {e}")
            return {"error": str(e)}
    
    def _get_equity_history(self) -> Dict[str, Any]:
        """Получение истории equity"""
        if not self.bot:
            return {"history": []}
        
        try:
            # Получаем из кэша или из бота
            if hasattr(self.bot, 'perf_monitor') and self.bot.perf_monitor.cycle_metrics:
                history = []
                for metric in list(self.bot.perf_monitor.cycle_metrics)[-100:]:  # Последние 100 точек
                    history.append({
                        "timestamp": metric.timestamp,
                        "equity": metric.equity,
                        "time": datetime.fromtimestamp(metric.timestamp).strftime('%H:%M:%S')
                    })
                return {"history": history}
            
            return {"history": []}
            
        except Exception as e:
            logger.error(f"Error in _get_equity_history: {e}")
            return {"history": []}
    
    def _get_price_history(self) -> Dict[str, Any]:
        """Получение истории цен"""
        if not self.bot:
            return {"history": []}
        
        try:
            history = []
            
            # Получаем из performance monitor если есть
            if hasattr(self.bot, 'perf_monitor') and self.bot.perf_monitor.cycle_metrics:
                for metric in list(self.bot.perf_monitor.cycle_metrics)[-100:]:
                    history.append({
                        "timestamp": metric.timestamp,
                        "pool_price": metric.pool_price,
                        "hyper_price": metric.hyper_price,
                        "spread_pct": metric.spread_pct,
                        "time": datetime.fromtimestamp(metric.timestamp).strftime('%H:%M:%S')
                    })
            
            # Если нет истории, добавляем текущие значения
            if not history and hasattr(self.bot, 'state'):
                pool_price = self.bot.state.current_pool_price or 0.0
                hyper_price = self.bot.state.current_hyper_price or 0.0
                spread_pct = self.bot.state.current_spread_pct or 0.0
                if pool_price > 0 or hyper_price > 0:
                    history.append({
                        "timestamp": time.time(),
                        "pool_price": pool_price,
                        "hyper_price": hyper_price,
                        "spread_pct": spread_pct,
                        "time": datetime.now().strftime('%H:%M:%S')
                    })
            
            return {"history": history, "current_pool_price": self.bot.state.current_pool_price if hasattr(self.bot, 'state') else None, "current_hyper_price": self.bot.state.current_hyper_price if hasattr(self.bot, 'state') else None, "current_spread_pct": self.bot.state.current_spread_pct if hasattr(self.bot, 'state') else None}
            
        except Exception as e:
            logger.error(f"Error in _get_price_history: {e}")
            return {"history": []}
    
    def _get_positions(self) -> Dict[str, Any]:
        """Получение информации о позициях"""
        if not self.bot:
            return {"error": "Bot instance not available"}
        
        try:
            positions = {}
            
            if hasattr(self.bot, 'state'):
                # Short позиция
                short_pos = abs(self.bot.state.short_position)
                entry_price = self.bot.state.entry_price
                current_price = self.bot.state.current_hyper_price or 0
                
                if short_pos > 0 and entry_price > 0 and current_price > 0:
                    pnl_pct = ((entry_price - current_price) / entry_price) * 100
                    pnl_usd = short_pos * (entry_price - current_price)
                else:
                    pnl_pct = 0
                    pnl_usd = 0
                
                positions["short"] = {
                    "size": short_pos,
                    "entry_price": entry_price,
                    "current_price": current_price,
                    "pnl_pct": pnl_pct,
                    "pnl_usd": pnl_usd,
                    "value_usd": short_pos * current_price if current_price > 0 else 0
                }
                
                # LP позиция
                positions["lp"] = {
                    "position_id": self.bot.state.lp_position_id,
                    "aster_exposure": self.bot.state.lp_aster_exposure,
                    "value_usd": self.bot.state.lp_value_usd,
                }
            
            return positions
            
        except Exception as e:
            logger.error(f"Error in _get_positions: {e}")
            return {"error": str(e)}
    
    def _get_risk_info(self) -> Dict[str, Any]:
        """Получение информации о рисках"""
        if not self.bot:
            return {"error": "Bot instance not available"}
        
        try:
            risk_info = {}
            
            # Информация о ликвидации
            if hasattr(self.bot, 'state') and hasattr(self.bot, 'hyper_api'):
                try:
                    balance = self.bot.hyper_api.get_balance()
                    leverage = 5.0  # Из конфига
                    entry_price = self.bot.state.entry_price
                    current_price = self.bot.state.current_hyper_price
                    
                    if abs(self.bot.state.short_position) > 0 and entry_price > 0 and current_price:
                        is_risk, liq_price, risk_level = self.bot.check_liquidation_risk(
                            balance=balance,
                            position_size=self.bot.state.short_position,
                            entry_price=entry_price,
                            current_price=current_price,
                            leverage=leverage
                        )
                        
                        risk_info["liquidation"] = {
                            "is_risk": is_risk,
                            "liquidation_price": liq_price,
                            "risk_level_pct": risk_level,
                            "current_price": current_price,
                            "distance_pct": ((liq_price - current_price) / current_price * 100) if liq_price > 0 else 0
                        }
                except Exception as e:
                    logger.debug(f"Error calculating liquidation risk: {e}")
            
            # Информация из risk manager
            if hasattr(self.bot, 'risk_manager'):
                try:
                    risk_stats = self.bot.risk_manager.get_risk_report()
                    risk_info["risk_manager"] = risk_stats
                except Exception as e:
                    logger.debug(f"Error getting risk manager stats: {e}")
            
            return risk_info
            
        except Exception as e:
            logger.error(f"Error in _get_risk_info: {e}")
            return {"error": str(e)}
    
    def _get_alerts(self) -> Dict[str, Any]:
        """Получение последних алертов"""
        # В будущем можно добавить систему алертов
        return {"alerts": []}
    
    def _get_logs(self, lines: int = 100) -> list:
        """Получение последних строк логов"""
        try:
            log_file = "/Users/andriy/Desktop/ASTER0/trading_bot.log"
            logs = []
            
            try:
                with open(log_file, 'r', encoding='utf-8') as f:
                    all_lines = f.readlines()
                    # Берем последние N строк
                    recent_lines = all_lines[-lines:] if len(all_lines) > lines else all_lines
                    logs = [line.strip() for line in recent_lines if line.strip()]
            except FileNotFoundError:
                logs = ["Log file not found"]
            except Exception as e:
                logs = [f"Error reading log file: {e}"]
            
            return logs
            
        except Exception as e:
            logger.error(f"Error in _get_logs: {e}")
            return [f"Error: {e}"]
    
    def start(self, create_public_url: bool = False):
        """
        Запуск веб-сервера в отдельном потоке
        
        Args:
            create_public_url: Попытаться создать публичную ссылку через ngrok/localtunnel
        """
        if self.is_running:
            logger.warning("Web monitor is already running")
            return
        
        def run_server():
            self.app.run(host=self.host, port=self.port, debug=False, use_reloader=False)
        
        self.server_thread = threading.Thread(target=run_server, daemon=True)
        self.server_thread.start()
        self.is_running = True
        
        logger.info(f"🌐 Web monitor started at http://{self.host}:{self.port}")
        logger.info(f"   Local access: http://localhost:{self.port}")
        
        # Попытка создать публичную ссылку
        if create_public_url:
            try:
                from setup_public_url import get_public_url
                public_url = get_public_url(self.port)
                if public_url:
                    logger.info(f"   🌍 Public URL: {public_url}")
                    logger.info(f"   Share this link with your client!")
                else:
                    logger.info(f"   💡 To create public URL, install ngrok or localtunnel")
                    logger.info(f"      ngrok: https://ngrok.com/download")
                    logger.info(f"      localtunnel: npm install -g localtunnel")
            except ImportError:
                logger.debug("setup_public_url not available")
            except Exception as e:
                logger.debug(f"Error creating public URL: {e}")
    
    def stop(self):
        """Остановка веб-сервера"""
        # Flask не имеет простого способа остановки, поэтому просто отмечаем флаг
        self.is_running = False
        logger.info("Web monitor stopped")


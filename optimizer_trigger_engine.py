"""
Optimizer Trigger Engine: Триггеры для запуска оптимизации из Trader

Trader НЕ должен запускать оптимизацию напрямую.
Вместо этого он эмитит job файлы через этот модуль.
"""

import logging
import time
from dataclasses import dataclass
from typing import Dict, Any, Optional
from datetime import datetime, timezone, timedelta
from pathlib import Path

from optimizer_job_utils import (
    ensure_directories, atomic_write_json, atomic_read_json, generate_job_id,
    create_job_filename, list_jobs
)
from config import CONFIG, get_research_dir

logger = logging.getLogger("optimizer_trigger_engine")


@dataclass
class TriggerDecision:
    """Решение триггера о необходимости запуска оптимизатора"""
    should_run: bool
    reason: str
    cooldown_remaining_sec: float = 0.0
    details: Dict[str, Any] = None
    
    def __post_init__(self):
        if self.details is None:
            self.details = {}


class OptimizerTriggerEngine:
    """
    Движок триггеров для запуска оптимизации.
    
    Правила:
    - Periodic: каждые N часов (по умолчанию 12h)
    - Regime shift: при изменении режима рынка (persist >= 2h)
    - Strategy broke: при деградации стратегии (stability < 0.55, robust < 0, safe_mode >= 3)
    - Universe empty: если нет deployed профилей и кандидатов
    - New universe: при появлении новых пулов/инструментов (persist >= 6h)
    
    Anti-spam меры:
    - Cooldown: не чаще чем раз в 2 часа
    - Backoff: увеличиваем интервал при отсутствии улучшений
    """
    
    def __init__(
        self,
        state: 'TradingState',  # Из state.py
        base_research_dir: Optional[Path] = None
    ):
        """
        Инициализация trigger engine.
        
        Args:
            state: TradingState для отслеживания метрик
            base_research_dir: Базовая директория для research (default: из config)
        """
        self.state = state
        
        if base_research_dir is None:
            base_research_dir = get_research_dir()
        
        self.base_research_dir = Path(base_research_dir)
        self.job_dirs = ensure_directories(self.base_research_dir)
        
        # Конфигурация триггеров
        self.periodic_interval_sec = CONFIG.get("optimizer", {}).get("periodic_interval_sec", 12 * 3600)
        self.run_cooldown_sec = CONFIG.get("optimizer", {}).get("run_cooldown_sec", 2 * 3600)
        self.regime_shift_persist_sec = CONFIG.get("optimizer", {}).get("regime_shift_persist_sec", 2 * 3600)
        self.edge_below_exit_persist_sec = CONFIG.get("optimizer", {}).get("edge_below_exit_persist_sec", 6 * 3600)
        self.strategy_broke_stability_th = CONFIG.get("optimizer", {}).get("strategy_broke_stability_th", 0.55)
        self.strategy_broke_safe_mode_count = CONFIG.get("optimizer", {}).get("strategy_broke_safe_mode_count_24h", 3)
        self.new_universe_persist_sec = CONFIG.get("optimizer", {}).get("new_universe_persist_sec", 6 * 3600)
        self.log_interval_sec = CONFIG.get("optimizer", {}).get("log_interval_sec", 3600)
        self.min_liquidity_threshold = CONFIG.get("optimizer", {}).get("min_liquidity_threshold", 100_000)  # USD
        
        # Observability tracking
        self._last_log_timestamp = 0.0
        
        logger.info(
            f"[TriggerEngine] Инициализирован: "
            f"periodic={self.periodic_interval_sec/3600:.1f}h, "
            f"cooldown={self.run_cooldown_sec/3600:.1f}h, "
            f"new_universe_persist={self.new_universe_persist_sec/3600:.1f}h"
        )
    
    def should_trigger_optimization(
        self,
        metrics_snapshot: Optional[Dict[str, Any]] = None,
        profile_manager: Optional[Any] = None,  # ProfileManager instance
        universe_builder: Optional[Any] = None,  # TradeableUniverseBuilder instance
        fsm_state: Optional[str] = None,  # FSM state (NORMAL, WARN, DEGRADED, SAFE_MODE, PAUSED)
        force_universe_empty: bool = False  # НОВОЕ: Принудительно сработать UNIVERSE_EMPTY (для bootstrap)
    ) -> TriggerDecision:
        """
        Проверить, нужно ли запускать оптимизацию.
        
        Args:
            metrics_snapshot: Снимок метрик для контекста (опционально)
            profile_manager: ProfileManager для проверки deployed/candidate профилей
            universe_builder: TradeableUniverseBuilder для проверки новых пулов
            fsm_state: Текущее состояние FSM (для universe_empty проверки)
        
        Returns:
            TriggerDecision с решением и причинами
        """
        current_time = time.time()
        
        # Инициализация seen_universe_ids если нужно
        if self.state.seen_universe_ids is None:
            self.state.seen_universe_ids = []
        if self.state.new_universe_elements is None:
            self.state.new_universe_elements = {}
        
        # 0. НОВОЕ: BOOTSTRAP MODE - Принудительно срабатываем UNIVERSE_EMPTY (игнорируя cooldown)
        if force_universe_empty:
            logger.info("[TriggerEngine] 🔒 BOOTSTRAP MODE: Принудительно срабатывает UNIVERSE_EMPTY триггер (игнорируя cooldown)")
            return TriggerDecision(
                should_run=True,
                reason="UNIVERSE_EMPTY: Bootstrap mode - требуется deployed профиль [BOOTSTRAP]",
                cooldown_remaining_sec=0.0,
                details={
                    "trigger_type": "UNIVERSE_EMPTY",
                    "bootstrap_mode": True,
                    "promote_if_passes_gate": True,
                    "ignores_cooldown": True
                }
            )
        
        # ===== A) UNIVERSE EMPTY TRIGGER (CRITICAL EDGE-CASE) =====
        # Проверяем ПЕРЕД cooldown (emergency trigger)
        if profile_manager and fsm_state != "PAUSED":
            deployed_profiles = profile_manager.get_deployed_profiles()
            candidate_profiles = [
                p for p in profile_manager.profiles.values()
                if p.status.value == "candidate"
            ]
            
            has_no_profiles = len(deployed_profiles) == 0 and len(candidate_profiles) == 0
            
            # Проверяем, не срабатывал ли уже этот триггер
            universe_empty_already_triggered = (
                self.state.universe_empty_triggered_timestamp is not None and
                current_time - self.state.universe_empty_triggered_timestamp < 24 * 3600  # 24 часа
            )
            
            if has_no_profiles and not universe_empty_already_triggered:
                # Emergency trigger - игнорируем cooldown
                return TriggerDecision(
                    should_run=True,
                    reason="UNIVERSE_EMPTY: нет deployed и candidate профилей (emergency)" + (" [BOOTSTRAP]" if force_universe_empty else ""),
                    cooldown_remaining_sec=0.0,
                    details={
                        'trigger_type': 'universe_empty',
                        'emergency': True,
                        'ignores_cooldown': True,
                        'deployed_count': len(deployed_profiles),
                        'candidate_count': len(candidate_profiles)
                    }
                )
            elif not has_no_profiles and self.state.universe_empty_triggered_timestamp:
                # Сбрасываем флаг если профили появились
                self.state.universe_empty_triggered_timestamp = None
                logger.info("[TriggerEngine] Universe empty флаг сброшен: профили появились")
        
        # Инициализация переменных для observability
        elapsed_since_last = None
        periodic_interval = None
        cooldown_remaining = 0.0
        
        # Anti-spam: проверяем cooldown (для всех триггеров кроме universe_empty)
        if self.state.last_optimizer_run_timestamp:
            elapsed = current_time - self.state.last_optimizer_run_timestamp
            cooldown_remaining = max(0.0, self.run_cooldown_sec - elapsed)
            
            if cooldown_remaining > 0:
                # Логируем observability (если прошло достаточно времени)
                self._log_observability_if_needed(
                    current_time=current_time,
                    cooldown_remaining=cooldown_remaining,
                    metrics_snapshot=metrics_snapshot,
                    profile_manager=profile_manager,
                    universe_builder=universe_builder,
                    elapsed_since_last=None,
                    periodic_interval=None
                )
                
                return TriggerDecision(
                    should_run=False,
                    reason=f"Cooldown период: осталось {cooldown_remaining/60:.1f} минут",
                    cooldown_remaining_sec=cooldown_remaining,
                    details={'cooldown_remaining_sec': cooldown_remaining}
                )
        
        # Backoff: увеличиваем интервал при отсутствии улучшений
        periodic_interval = self.periodic_interval_sec
        if self.state.consecutive_no_improve_runs >= 3:
            periodic_interval *= 2  # Увеличиваем интервал в 2 раза
            logger.debug(
                f"[TriggerEngine] Backoff активен: consecutive_no_improve={self.state.consecutive_no_improve_runs}, "
                f"interval={periodic_interval/3600:.1f}h"
            )
        
        # 1. Periodic trigger
        if self.state.last_optimizer_run_timestamp is None:
            # Первый запуск
            return TriggerDecision(
                should_run=True,
                reason="Первоначальный запуск оптимизатора",
                details={'trigger_type': 'periodic', 'is_first_run': True}
            )
        
        elapsed_since_last = current_time - self.state.last_optimizer_run_timestamp
        if elapsed_since_last >= periodic_interval:
            return TriggerDecision(
                should_run=True,
                reason=f"Периодический запуск: прошло {elapsed_since_last/3600:.1f} часов (интервал: {periodic_interval/3600:.1f}h)",
                details={
                    'trigger_type': 'periodic',
                    'elapsed_hours': elapsed_since_last / 3600,
                    'interval_hours': periodic_interval / 3600
                }
            )
        
        # 2. Regime shift trigger
        if metrics_snapshot:
            current_regime = metrics_snapshot.get('regime')
            regime_duration_sec = metrics_snapshot.get('regime_duration_sec', 0)
            
            if current_regime and self.state.last_regime:
                if current_regime != self.state.last_regime:
                    # Режим изменился
                    if regime_duration_sec >= self.regime_shift_persist_sec:
                        return TriggerDecision(
                            should_run=True,
                            reason=f"Изменение режима: {self.state.last_regime} -> {current_regime} (persist: {regime_duration_sec/3600:.1f}h)",
                            details={
                                'trigger_type': 'regime_shift',
                                'old_regime': self.state.last_regime,
                                'new_regime': current_regime,
                                'regime_duration_hours': regime_duration_sec / 3600
                            }
                        )
        
        # 3. Strategy broke trigger
        if metrics_snapshot:
            stability_score_7d = metrics_snapshot.get('stability_score_7d')
            robust_score_30d = metrics_snapshot.get('robust_score_30d')
            safe_mode_entries_24h = metrics_snapshot.get('safe_mode_entries_24h', 0)
            edge_score_norm = metrics_snapshot.get('edge_score_norm')
            exit_threshold = metrics_snapshot.get('exit_threshold', -0.5)
            
            trigger_reasons = []
            
            if stability_score_7d is not None and stability_score_7d < self.strategy_broke_stability_th:
                trigger_reasons.append(f"stability_7d={stability_score_7d:.3f} < {self.strategy_broke_stability_th}")
            
            if robust_score_30d is not None and robust_score_30d < 0:
                trigger_reasons.append(f"robust_score_30d={robust_score_30d:.3f} < 0")
            
            if safe_mode_entries_24h >= self.strategy_broke_safe_mode_count:
                trigger_reasons.append(f"safe_mode_entries_24h={safe_mode_entries_24h} >= {self.strategy_broke_safe_mode_count}")
            
            if edge_score_norm is not None and edge_score_norm < exit_threshold:
                # Проверяем persist время
                if self.state.edge_below_exit_hours * 3600 >= self.edge_below_exit_persist_sec:
                    trigger_reasons.append(
                        f"edge_score={edge_score_norm:.3f} < {exit_threshold} (persist: {self.state.edge_below_exit_hours:.1f}h)"
                    )
            
            if trigger_reasons:
                return TriggerDecision(
                    should_run=True,
                    reason=f"Деградация стратегии: {', '.join(trigger_reasons)}",
                    details={
                        'trigger_type': 'strategy_broke',
                        'reasons': trigger_reasons,
                        'stability_score_7d': stability_score_7d,
                        'robust_score_30d': robust_score_30d,
                        'safe_mode_entries_24h': safe_mode_entries_24h,
                        'edge_below_exit_hours': self.state.edge_below_exit_hours
                    }
                )
        
        # ===== B) NEW UNIVERSE TRIGGER (SAFE VERSION) =====
        if universe_builder:
            try:
                # Получаем текущий universe
                current_universe = universe_builder.build_universe()
                
                # Формируем ID для каждого кандидата (pool_address + hedge_instrument)
                current_universe_ids = [
                    f"{c.pool_address}_{c.hedge_instrument}" for c in current_universe
                    if c.is_eligible and c.lp_tvl_usd >= self.min_liquidity_threshold
                ]
                
                # Находим новые элементы
                new_elements = []
                for element_id in current_universe_ids:
                    if element_id not in self.state.seen_universe_ids:
                        # Новый элемент - записываем время первого обнаружения
                        if element_id not in self.state.new_universe_elements:
                            self.state.new_universe_elements[element_id] = current_time
                            logger.debug(f"[TriggerEngine] Обнаружен новый элемент universe: {element_id}")
                        
                        # Проверяем persist время
                        first_seen = self.state.new_universe_elements[element_id]
                        if current_time - first_seen >= self.new_universe_persist_sec:
                            new_elements.append(element_id)
                
                if new_elements:
                    # Найдены новые элементы, прошедшие persist проверку
                    # Получаем детали новых пулов/инструментов
                    new_pools = []
                    new_hedge_instruments = []
                    for element_id in new_elements:
                        pool_addr, hedge_instr = element_id.split('_', 1)
                        for candidate in current_universe:
                            if candidate.pool_address == pool_addr and candidate.hedge_instrument == hedge_instr:
                                new_pools.append({
                                    'pool_address': pool_addr,
                                    'chain': candidate.chain.value,
                                    'token0': candidate.token0_symbol,
                                    'token1': candidate.token1_symbol,
                                    'tvl_usd': candidate.lp_tvl_usd
                                })
                                if hedge_instr not in new_hedge_instruments:
                                    new_hedge_instruments.append(hedge_instr)
                                break
                    
                    # Добавляем в seen_universe_ids
                    for element_id in new_elements:
                        if element_id not in self.state.seen_universe_ids:
                            self.state.seen_universe_ids.append(element_id)
                        # Удаляем из new_universe_elements (уже обработали)
                        if element_id in self.state.new_universe_elements:
                            del self.state.new_universe_elements[element_id]
                    
                    return TriggerDecision(
                        should_run=True,
                        reason=f"NEW_UNIVERSE: обнаружены новые пулы/инструменты (persist >= {self.new_universe_persist_sec/3600:.1f}h)",
                        details={
                            'trigger_type': 'new_universe',
                            'new_elements_count': len(new_elements),
                            'new_pools': new_pools,
                            'new_hedge_instruments': new_hedge_instruments
                        }
                    )
            except Exception as e:
                logger.warning(f"[TriggerEngine] Ошибка проверки new universe: {e}", exc_info=True)
        
        # Нет причин для запуска
        # Логируем observability перед возвратом
        self._log_observability_if_needed(
            current_time=current_time,
            cooldown_remaining=0.0,
            metrics_snapshot=metrics_snapshot,
            profile_manager=profile_manager,
            universe_builder=universe_builder,
            elapsed_since_last=elapsed_since_last,
            periodic_interval=periodic_interval
        )
        
        return TriggerDecision(
            should_run=False,
            reason="Нет условий для запуска оптимизации",
            details={
                'elapsed_since_last_hours': elapsed_since_last / 3600,
                'periodic_interval_hours': periodic_interval / 3600
            }
        )
    
    def _check_job_deduplication(self, reason: str) -> bool:
        """
        Проверить, есть ли уже job с таким же reason в pending/.
        
        Args:
            reason: Причина создания job
        
        Returns:
            True если дубликат найден (не нужно создавать новый job)
        """
        pending_jobs = list_jobs(self.job_dirs['pending'], sort_by_time=True)
        
        for job_path in pending_jobs:
            job_data = atomic_read_json(job_path)
            if job_data and job_data.get('reason') == reason:
                logger.info(f"[TriggerEngine] Job пропущен (duplicate reason={reason}): уже существует {job_path.name}")
                return True
        
        return False
    
    def _log_observability_if_needed(
        self,
        current_time: float,
        cooldown_remaining: float,
        metrics_snapshot: Optional[Dict[str, Any]] = None,
        profile_manager: Optional[Any] = None,
        universe_builder: Optional[Any] = None,
        elapsed_since_last: Optional[float] = None,
        periodic_interval: Optional[float] = None
    ) -> None:
        """
        Логировать observability информацию (не чаще чем раз в LOG_INTERVAL_SEC).
        
        Args:
            current_time: Текущее время
            cooldown_remaining: Оставшееся время cooldown
            metrics_snapshot: Снимок метрик
            profile_manager: ProfileManager
            universe_builder: TradeableUniverseBuilder
            elapsed_since_last: Время с последнего запуска
            periodic_interval: Периодический интервал
        """
        if current_time - self._last_log_timestamp < self.log_interval_sec:
            return
        
        self._last_log_timestamp = current_time
        
        # Собираем информацию о состоянии
        status_info = {
            'status': 'SKIPPED',
            'cooldown_remaining_sec': cooldown_remaining,
            'cooldown_remaining_min': cooldown_remaining / 60 if cooldown_remaining > 0 else 0,
        }
        
        # Periodic
        if elapsed_since_last is not None and periodic_interval is not None:
            periodic_due_in = max(0.0, periodic_interval - elapsed_since_last)
            status_info['periodic_due_in_hours'] = periodic_due_in / 3600
            status_info['periodic_due_in_min'] = periodic_due_in / 60
        
        # Regime
        if metrics_snapshot:
            regime = metrics_snapshot.get('regime', 'NORMAL')
            status_info['regime'] = regime
            if self.state.last_regime and regime != self.state.last_regime:
                status_info['regime_changed'] = True
            else:
                status_info['regime_changed'] = False
        
        # Strategy health
        if metrics_snapshot:
            stability = metrics_snapshot.get('stability_score_7d')
            robust = metrics_snapshot.get('robust_score_30d')
            if stability is not None and robust is not None:
                if stability >= self.strategy_broke_stability_th and robust >= 0:
                    status_info['strategy_health'] = 'OK'
                else:
                    status_info['strategy_health'] = 'DEGRADED'
            else:
                status_info['strategy_health'] = 'UNKNOWN'
        
        # Universe empty
        if profile_manager:
            deployed = profile_manager.get_deployed_profiles()
            candidates = [p for p in profile_manager.profiles.values() if p.status.value == "candidate"]
            status_info['universe_empty'] = len(deployed) == 0 and len(candidates) == 0
            status_info['deployed_profiles_count'] = len(deployed)
            status_info['candidate_profiles_count'] = len(candidates)
        
        # New universe
        if universe_builder:
            try:
                current_universe = universe_builder.build_universe()
                current_ids = [f"{c.pool_address}_{c.hedge_instrument}" for c in current_universe if c.is_eligible]
                new_elements_count = sum(
                    1 for eid in self.state.new_universe_elements.keys()
                    if current_time - self.state.new_universe_elements[eid] < self.new_universe_persist_sec
                )
                status_info['new_universe'] = new_elements_count > 0
                status_info['new_universe_elements_count'] = new_elements_count
            except:
                status_info['new_universe'] = False
        
        # Pending jobs
        pending_jobs = list_jobs(self.job_dirs['pending'], sort_by_time=False)
        status_info['pending_jobs'] = len(pending_jobs)
        
        # Формируем лог
        log_parts = [f"[OptimizerTrigger] status={status_info['status']}"]
        if status_info.get('periodic_due_in_hours'):
            log_parts.append(f"periodic_due_in={status_info['periodic_due_in_hours']:.1f}h")
        if status_info.get('cooldown_remaining_min'):
            log_parts.append(f"cooldown_remaining={status_info['cooldown_remaining_min']:.0f}m")
        if status_info.get('regime'):
            regime_changed = status_info.get('regime_changed', False)
            log_parts.append(f"regime={status_info['regime']} ({'changed' if regime_changed else 'no change'})")
        if status_info.get('strategy_health'):
            log_parts.append(f"strategy_health={status_info['strategy_health']}")
        if status_info.get('universe_empty') is not None:
            log_parts.append(f"universe_empty={status_info['universe_empty']}")
        if status_info.get('new_universe') is not None:
            log_parts.append(f"new_universe={status_info['new_universe']}")
        if status_info.get('pending_jobs') is not None:
            log_parts.append(f"pending_jobs={status_info['pending_jobs']}")
        
        logger.info(" ".join(log_parts))
    
    def emit_optimizer_job(
        self,
        decision: TriggerDecision,
        metrics_snapshot: Optional[Dict[str, Any]] = None,
        active_profile_id: Optional[str] = None,
        active_chain: Optional[str] = None,
        active_pool: Optional[str] = None,
        active_hedge: Optional[str] = None
    ) -> Optional[str]:
        """
        Эмитировать job файл для оптимизатора.
        
        Args:
            decision: TriggerDecision с решением
            metrics_snapshot: Снимок метрик для контекста
            active_profile_id: ID активного профиля
            active_chain: Активная цепь
            active_pool: Активный пул
            active_hedge: Активный hedge инструмент
        
        Returns:
            job_id если job создан успешно, None при ошибке
        """
        if not decision.should_run:
            logger.debug(f"[TriggerEngine] Job не создан: {decision.reason}")
            return None
        
        # ===== C) JOB DEDUPLICATION =====
        trigger_type = decision.details.get('trigger_type', 'unknown')
        # Используем trigger_type как reason для deduplication
        reason = trigger_type
        
        # Проверяем дубликаты
        if self._check_job_deduplication(reason):
            return None  # Job уже существует, не создаем новый
        
        job_id = generate_job_id()
        job_filename = create_job_filename(job_id)
        job_path = self.job_dirs['pending'] / job_filename
        
        # Формируем job
        robustness_config = CONFIG.get("robustness", {})
        optimizer_config = CONFIG.get("optimizer", {})
        
        # Для universe_empty триггера всегда promote_if_passes_gate = true
        promote_if_passes_gate = True
        if trigger_type == 'universe_empty':
            promote_if_passes_gate = True  # Emergency - всегда promote
        elif trigger_type == 'new_universe':
            promote_if_passes_gate = True  # Новые возможности - promote
        else:
            promote_if_passes_gate = decision.details.get('promote_if_passes_gate', True)
        
        job = {
            'job_id': job_id,
            'created_at_utc': datetime.now(timezone.utc).isoformat(),
            'requested_by': 'trader',
            'reason': reason,
            'payload': {
                'lookback_days': robustness_config.get('opt_lookback_days', 30),
                'wf_train_days': robustness_config.get('wf_train_days', 21),
                'wf_oos_days': robustness_config.get('wf_oos_days', 7),
                'wf_step_days': robustness_config.get('wf_step_days', 7),
                'enabled_chains': CONFIG.get('enabled_chains', ['BSC']),
                'enabled_hedge_venues': CONFIG.get('enabled_hedge_venues', ['Hyperliquid']),
                'top_n_candidates': 20,
                'promote_if_passes_gate': promote_if_passes_gate,
                'max_runtime_sec': optimizer_config.get('max_runtime_sec', 3600)
            },
            'context': {
                'active_profile_id': active_profile_id,
                'active_chain': active_chain,
                'active_pool': active_pool,
                'active_hedge': active_hedge,
                'metrics_snapshot': metrics_snapshot or {},
                'trigger_details': decision.details
            }
        }
        
        # Добавляем new_pools и new_hedge_instruments для new_universe триггера
        if trigger_type == 'new_universe':
            job['context']['new_pools'] = decision.details.get('new_pools', [])
            job['context']['new_hedge_instruments'] = decision.details.get('new_hedge_instruments', [])
        
        try:
            # Атомарная запись job файла
            atomic_write_json(job_path, job)
            
            logger.info(
                f"[TriggerEngine] ✅ Job создан: {job_id}, reason={decision.reason}, "
                f"path={job_path}"
            )
            
            return job_id
            
        except Exception as e:
            logger.error(f"[TriggerEngine] Ошибка создания job {job_id}: {e}", exc_info=True)
            return None
    
    def update_state_after_job_emission(self, job_id: str, trigger_type: Optional[str] = None) -> None:
        """
        Обновить state после эмиссии job (но НЕ после завершения).
        
        Args:
            job_id: ID созданного job
            trigger_type: Тип триггера (для universe_empty нужно обновить флаг)
        """
        # Обновляем timestamp (но НЕ результат, т.к. job еще не выполнен)
        # Результат будет обновлен daemon'ом после завершения
        self.state.last_optimizer_run_timestamp = time.time()
        self.state.last_optimizer_run_id = job_id
        
        # Для universe_empty триггера обновляем флаг
        if trigger_type == 'universe_empty':
            self.state.universe_empty_triggered_timestamp = time.time()
            logger.info("[TriggerEngine] Universe empty триггер сработал, флаг установлен")
        
        # result и consecutive_no_improve_runs остаются без изменений до завершения job


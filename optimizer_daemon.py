#!/usr/bin/env python3
"""
Optimizer Daemon: Отдельный процесс для обработки job файлов оптимизации

Запуск:
  python optimizer_daemon.py --poll-sec 10
"""

import argparse
import sys
import logging
import time
import signal
import traceback
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, Any, Optional

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("optimizer_daemon")

# Импорты модулей
try:
    from config import CONFIG, get_research_dir, get_profiles_dir
    from optimizer_job_utils import (
        ensure_directories, atomic_write_json, atomic_read_json,
        file_lock, move_job_file, list_jobs
    )
    from profile_manager import ProfileManager, ProfileStatus
    from deployment_gate import DeploymentGate, GateDecision, OOSReport as GateOOSReport
    from research_loop import (
        verify_ledger_data, optimize_parameters, create_candidate_profile,
        convert_wf_report_to_gate_report
    )
    from universe_builder import TradeableUniverseBuilder, Chain
    from walk_forward_evaluator import WalkForwardEvaluator, OOSReport as WFOOSReport
    from metrics_ledger import MetricsLedger
    from edge_model import EdgeModel
    from pool_metrics_config import get_pool_metrics_config
    IMPORTS_OK = True
except ImportError as e:
    logger.error(f"[OptimizerDaemon] Ошибка импорта модулей: {e}", exc_info=True)
    IMPORTS_OK = False


class OptimizerDaemon:
    """Daemon процесс для обработки job файлов оптимизации"""
    
    def __init__(
        self,
        poll_sec: int = 10,
        base_research_dir: Optional[Path] = None
    ):
        """
        Инициализация daemon.
        
        Args:
            poll_sec: Интервал опроса pending директории (секунды)
            base_research_dir: Базовая директория для research
        """
        if not IMPORTS_OK:
            raise RuntimeError("Ошибка импорта модулей")
        
        self.poll_sec = poll_sec
        self.running = True
        
        if base_research_dir is None:
            base_research_dir = get_research_dir()
        
        self.base_research_dir = Path(base_research_dir)
        self.job_dirs = ensure_directories(self.base_research_dir)
        self.lock_path = self.job_dirs['locks'] / "optimizer.lock"
        
        # Инициализация компонентов
        self.profile_manager = ProfileManager(profiles_dir=str(get_profiles_dir()))
        self.gate = DeploymentGate(
            profile_manager=self.profile_manager,
            min_oos_sharpe=CONFIG.get("robustness", {}).get("wf_min_sharpe", 0.5),
            max_oos_drawdown=CONFIG.get("robustness", {}).get("wf_max_drawdown_cap", 0.12),
            min_oos_final_score=CONFIG.get("robustness", {}).get("wf_min_median_edge", 0.0),
            min_validation_window_days=30,
            deployment_cooldown_hours=24
        )
        
        self.ledger = MetricsLedger()
        self.universe_builder = TradeableUniverseBuilder()
        
        logger.info(
            f"[OptimizerDaemon] Инициализирован: poll_sec={poll_sec}, "
            f"base_dir={self.base_research_dir}"
        )
    
    def process_job(self, job_path: Path) -> bool:
        """
        Обработать один job файл.
        
        Args:
            job_path: Путь к job файлу
        
        Returns:
            True если job обработан успешно, False при ошибке
        """
        job_filename = job_path.name
        
        try:
            # Загружаем job
            job_data = atomic_read_json(job_path)
            if not job_data:
                logger.error(f"[OptimizerDaemon] Не удалось загрузить job: {job_path}")
                return False
            
            job_id = job_data.get('job_id', job_filename)
            logger.info(f"[OptimizerDaemon] Обработка job: {job_id}")
            
            # Перемещаем job в running/
            if not move_job_file(self.job_dirs['pending'], self.job_dirs['running'], job_filename):
                logger.error(f"[OptimizerDaemon] Не удалось переместить job в running/: {job_filename}")
                return False
            
            running_job_path = self.job_dirs['running'] / job_filename
            
            # Получаем параметры из job
            payload = job_data.get('payload', {})
            context = job_data.get('context', {})
            
            # КРИТИЧЕСКОЕ: lookback_days может быть в payload, в корне job_data, или в details
            lookback_days = (
                payload.get('lookback_days') or 
                job_data.get('lookback_days') or 
                payload.get('details', {}).get('lookback_days') or
                30  # default
            )
            enabled_chains = payload.get('enabled_chains', ['BSC'])
            promote_if_passes_gate = payload.get('promote_if_passes_gate', True)
            max_runtime_sec = payload.get('max_runtime_sec', 3600)
            
            # Получаем активный кандидат из контекста
            active_pool = context.get('active_pool')
            active_chain = context.get('active_chain', 'BSC')
            active_hedge = context.get('active_hedge')
            
            if not active_pool:
                # Получаем из config
                try:
                    metrics_config = get_pool_metrics_config()
                    active_pool = metrics_config.pool.dex.pool_address
                    active_chain = "BSC"
                    active_hedge = CONFIG.get("hyper_coin", "ASTER")
                except Exception as e:
                    logger.warning(f"[OptimizerDaemon] Ошибка получения активного пула из config: {e}")
                    raise ValueError("Не указан active_pool в job контексте и не удалось получить из config")
            
            # КРИТИЧЕСКОЕ: Проверка ledger перенесена ПОСЛЕ discovery
            # Discovery не требует данных в ledger, поэтому запускаем его сначала
            # Проверка ledger нужна только для оптимизации параметров (walk-forward)
            
            # Пока НЕ проверяем ledger - discovery может работать без данных
            # Проверка будет выполнена позже, перед оптимизацией (если нужна)
            
            # НОВОЕ: Stage 0-1: Discover Universe + Build Tradeable Universe
            from optimizer.progress import ProgressReporter
            from optimizer.candidate import OptimizerCandidate
            from optimizer.prefilters import apply_prefilters
            from optimizer.coarse_scoring import compute_coarse_score, rank_candidates, select_top_n
            import json
            
            progress = ProgressReporter(
                print_every_n=CONFIG.get("optimizer", {}).get("PROGRESS_PRINT_EVERY_N", 50),
                print_every_sec=CONFIG.get("optimizer", {}).get("PROGRESS_PRINT_EVERY_SEC", 2.0)
            )
            
            progress.stage_start("[Stage 0/6] Universe Discovery")
            
            # Инициализация переменных для discovery
            discovered_pools = []
            discovery_meta = {}
            source = "none"
            
            # НОВОЕ: Если universe builder пуст, запускаем discovery
            chain_enum = Chain[active_chain]
            if not self.universe_builder.registries or chain_enum not in self.universe_builder.registries:
                logger.info("[OptimizerDaemon] Universe builder пуст, запускаем discovery...")
                
                universe_config = CONFIG.get("universe", {})
                if not universe_config.get("enable_discovery", True):
                    error_msg = "Universe builder пуст и discovery отключен. Включите discovery или зарегистрируйте пулы вручную."
                    logger.error(f"[OptimizerDaemon] ❌ {error_msg}")
                    self._move_job_to_failed(running_job_path, job_id, error_msg)
                    return False
                
                # Запускаем discovery с полной orchestration (cache/subgraph/rpc/seed)
                try:
                    from universe.discovery.pancakeswap_v3_discovery import PancakeV3PoolDiscovery, DiscoverySourceUnavailable
                    from universe.discovery.cache import DiscoveryCache
                    from universe.discovery.seed_loader import load_seed_pools
                    from config import get_research_dir
                    
                    # Инициализация кэша
                    cache = None
                    if universe_config.get("cache_enabled", True):
                        cache_dir = get_research_dir() / "universe_cache"
                        cache = DiscoveryCache(
                            cache_dir=cache_dir,
                            source="pancakeswap_v3",
                            chain="BSC",
                            ttl_sec=universe_config.get("cache_ttl_sec", 21600),
                            max_stale_sec=universe_config.get("cache_max_stale_sec", 172800)
                        )
                    
                    # Создаем discovery instance
                    discovery = PancakeV3PoolDiscovery(
                        config=universe_config,
                        cache=cache
                    )
                    
                    # Вызываем discover_pools (возвращает pools, meta, source)
                    discovered_pools, discovery_meta, source = discovery.discover_pools()
                    
                    logger.info(f"[OptimizerDaemon] Discovery завершен: {len(discovered_pools)} пулов, source={source}")
                    
                    # Если пусто - пробуем seed как последний шанс
                    if not discovered_pools:
                        logger.warning("[OptimizerDaemon] Discovery вернул 0 пулов, пробуем seed loader напрямую...")
                        seed_paths = universe_config.get("seed_paths", [])
                        if seed_paths:
                            from pathlib import Path
                            paths = [Path(p) for p in seed_paths]
                            seed_pools, seed_meta = load_seed_pools(paths)
                            if seed_pools:
                                discovered_pools = seed_pools
                                discovery_meta.update(seed_meta)
                                source = "seed"
                                logger.info(f"[OptimizerDaemon] Seed loader вернул {len(discovered_pools)} пулов")
                    
                    if not discovered_pools:
                        # Собираем полный summary для отчета
                        summary = {
                            "subgraph_errors": discovery_meta.get("subgraph_errors", []),
                            "rpc_meta": discovery_meta.get("rpc_meta", {}),
                            "seed_errors": discovery_meta.get("seed_errors", []),
                            "cache_state": discovery_meta.get("cache_state", "NONE")
                        }
                        error_msg = f"Discovery не вернул пулов. Summary: {summary}"
                        logger.error(f"[OptimizerDaemon] ❌ {error_msg}")
                        
                        # Сохраняем discovery report с ошибками
                        discovery_report = {
                            "run_id": job_id,
                            "source_used": "none",
                            "counts": {"fetched": 0, "filtered": 0, "registered": 0},
                            "errors": summary,
                            "timestamp": time.time()
                        }
                        discovery_report_file = self.job_dirs['reports'] / f"discovery_report_{job_id}.json"
                        discovery_report_file.parent.mkdir(parents=True, exist_ok=True)
                        with open(discovery_report_file, "w", encoding="utf-8") as f:
                            json.dump(discovery_report, f, indent=2, ensure_ascii=False, default=str)
                        
                        self._move_job_to_failed(running_job_path, job_id, error_msg)
                        return False
                    
                    # Получаем hedge инструменты
                    hedge_instruments = set()
                    try:
                        if hasattr(self, 'hyper_api') and self.hyper_api:
                            meta = self.hyper_api.info.meta()
                            if meta and 'universe' in meta:
                                hedge_instruments = {coin['name'].upper() for coin in meta['universe'] if coin.get('name')}
                    except Exception as e:
                        logger.warning(f"[OptimizerDaemon] Не удалось получить hedge instruments: {e}")
                        hedge_instruments = {self.hyperliquid_coin.upper()} if hasattr(self, 'hyperliquid_coin') else set()
                    
                    # Строим universe из discovery результатов
                    self.universe_builder.build_from_discovery(discovered_pools, hedge_instruments)
                    
                    logger.info(f"[UniverseDiscovery] Обнаружено {len(discovered_pools)} пулов на BSC (Pancake V3), source={source}")
                    
                except DiscoverySourceUnavailable as e:
                    # Сохраняем подробный отчет
                    summary = e.summary if hasattr(e, 'summary') else {}
                    error_msg = f"Все источники discovery недоступны: {e}"
                    logger.error(f"[OptimizerDaemon] ❌ {error_msg}")
                    
                    discovery_report = {
                        "run_id": job_id,
                        "source_used": "none",
                        "counts": {"fetched": 0, "filtered": 0, "registered": 0},
                        "errors": summary,
                        "timestamp": time.time()
                    }
                    discovery_report_file = self.job_dirs['reports'] / f"discovery_report_{job_id}.json"
                    discovery_report_file.parent.mkdir(parents=True, exist_ok=True)
                    with open(discovery_report_file, "w", encoding="utf-8") as f:
                        json.dump(discovery_report, f, indent=2, ensure_ascii=False, default=str)
                    
                    self._move_job_to_failed(running_job_path, job_id, error_msg)
                    return False
                    
                except ImportError as e:
                    error_msg = f"Не удалось импортировать discovery модуль: {e}"
                    logger.error(f"[OptimizerDaemon] ❌ {error_msg}")
                    self._move_job_to_failed(running_job_path, job_id, error_msg)
                    return False
                except Exception as e:
                    error_msg = f"Ошибка discovery: {e}"
                    logger.error(f"[OptimizerDaemon] ❌ {error_msg}", exc_info=True)
                    self._move_job_to_failed(running_job_path, job_id, error_msg)
                    return False
            
            progress.stage_done(f"Discovery завершен: source={source}, pools={len(discovered_pools)}")
            
            # Сохраняем discovery report с полной диагностикой
            discovery_report = {
                "run_id": job_id,
                "source_used": source,
                "counts": {
                    "fetched": len(discovered_pools),
                    "filtered": len(discovered_pools),
                    "registered": len(discovered_pools)
                },
                "meta": discovery_meta,
                "cache_state": discovery_meta.get("cache_state"),
                "metrics_availability": {
                    "has_24h_metrics": any(p.volume_24h_usd is not None for p in discovered_pools),
                    "partial_metrics_count": sum(1 for p in discovered_pools if p.coarse_metrics_partial)
                },
                "config_used": {
                    "min_tvl_usd": universe_config.get("min_pool_tvl_usd"),
                    "min_volume_24h_usd": universe_config.get("min_pool_volume_24h_usd"),
                    "max_pools": universe_config.get("max_pools_per_chain")
                },
                "timestamp": time.time()
            }
            
            discovery_report_file = self.job_dirs['reports'] / f"discovery_report_{job_id}.json"
            discovery_report_file.parent.mkdir(parents=True, exist_ok=True)
            with open(discovery_report_file, "w", encoding="utf-8") as f:
                json.dump(discovery_report, f, indent=2, ensure_ascii=False, default=str)
            logger.info(f"[OptimizerDaemon] Discovery report сохранен: {discovery_report_file}")
            
            progress.stage_start("[Stage 1/6] Build Tradeable Universe")
            
            # Строим universe
            universe_candidates = self.universe_builder.build_universe(chain=chain_enum)
            
            # Конвертируем в OptimizerCandidate
            optimizer_candidates = []
            for uc in universe_candidates:
                # Получаем hedge instrument из candidate
                hedge_instrument = getattr(uc, 'hedge_instrument', None) or uc.base_token_symbol
                opt_candidate = OptimizerCandidate.from_universe_candidate(uc, hedge_instrument)
                optimizer_candidates.append(opt_candidate)
            
            progress.stage_done(f"{len(optimizer_candidates)} кандидатов из universe")
            
            # НОВОЕ: Stage 0.5: Hedge Enrichment
            progress.stage_start("[Stage 0.5/6] Hedge Enrichment", total=len(optimizer_candidates))
            
            # Получаем optimizer config
            optimizer_config = CONFIG.get("optimizer", {})
            
            try:
                from optimizer.candidate_enrichment import enrich_candidates_with_hedge_metrics
                
                # Получаем Hyperliquid API клиент
                hyper_client = None
                try:
                    from hyperliquid_api import HyperliquidAPI
                    hyper_client = HyperliquidAPI(
                        api_key=CONFIG.get("hyperliquid_api_key"),
                        secret=CONFIG.get("hyperliquid_secret"),
                        wallet_address=CONFIG.get("hyperliquid_wallet_address")
                    )
                except Exception as e:
                    logger.warning(f"[OptimizerDaemon] Не удалось инициализировать Hyperliquid API: {e}")
                
                if hyper_client:
                    enriched_candidates, rejected_enrichment, enrichment_stats = enrich_candidates_with_hedge_metrics(
                        optimizer_candidates,
                        hyper_client,
                        optimizer_config
                    )
                    
                    # Сохраняем hedge enrichment report
                    enrichment_report = {
                        "run_id": job_id,
                        "counts": enrichment_stats,
                        "reason_counts": enrichment_stats.get("reason_counts", {}),
                        "sample_rejections": [
                            {
                                "candidate_id": c.candidate_id,
                                "symbol_pair": c.symbol_pair,
                                "rejection_reasons": c.rejection_reasons
                            }
                            for c in rejected_enrichment[:50]  # Top 50 для анализа
                        ]
                    }
                    
                    enrichment_report_file = self.job_dirs['reports'] / f"hedge_enrichment_{job_id}.json"
                    with open(enrichment_report_file, "w", encoding="utf-8") as f:
                        json.dump(enrichment_report, f, indent=2, ensure_ascii=False)
                    logger.info(f"[OptimizerDaemon] Hedge enrichment report сохранен: {enrichment_report_file}")
                    
                    optimizer_candidates = enriched_candidates
                    
                    progress.stage_done(
                        f"input={len(optimizer_candidates) + len(rejected_enrichment)} "
                        f"tradeable={len(enriched_candidates)} "
                        f"rejected={len(rejected_enrichment)}"
                    )
                else:
                    logger.warning("[OptimizerDaemon] Hyperliquid API недоступен, пропускаем hedge enrichment")
                    progress.stage_done("Пропущено (Hyperliquid API недоступен)")
                    
            except ImportError as e:
                logger.warning(f"[OptimizerDaemon] Hedge enrichment недоступен: {e}")
                progress.stage_done("Пропущено (модуль недоступен)")
            except Exception as e:
                logger.error(f"[OptimizerDaemon] Ошибка hedge enrichment: {e}", exc_info=True)
                progress.stage_done("Ошибка")
            
            # НОВОЕ: Stage 2: HARD PREFILTERS
            progress.stage_start("[Stage 2/6] Pre-Filters", total=len(optimizer_candidates))
            
            optimizer_config = CONFIG.get("optimizer", {})
            kept_candidates, rejected_candidates, prefilter_stats = apply_prefilters(
                optimizer_candidates,
                optimizer_config
            )
            
            # Группируем примеры по причинам (top 10 per reason)
            examples_by_reason: Dict[str, List[Dict[str, Any]]] = {}
            for c in rejected_candidates:
                for reason in c.rejection_reasons:
                    if reason not in examples_by_reason:
                        examples_by_reason[reason] = []
                    if len(examples_by_reason[reason]) < 10:
                        examples_by_reason[reason].append({
                            "candidate_id": c.candidate_id,
                            "symbol_pair": c.symbol_pair,
                            "tvl_usd": c.tvl_usd,
                            "vol24_usd": c.vol24_usd,
                            "hedge_vol24_usd": c.hedge_volume_24h_usd if c.hedge_volume_24h_usd is not None else c.hedge_vol24_usd,
                            "rejection_reasons": c.rejection_reasons
                        })
            
            progress.stage_done(
                f"input={len(optimizer_candidates)} "
                f"kept={len(kept_candidates)} "
                f"rejected={len(rejected_candidates)} "
                f"top_reasons={', '.join(f'{k}({v})' for k, v in list(prefilter_stats['reason_counts'].items())[:3])}"
            )
            
            # Сохраняем prefilter report (всегда, даже если нет rejections)
            prefilter_report = {
                "run_id": job_id,
                "input_count": len(optimizer_candidates),
                "kept_count": len(kept_candidates),
                "rejected_count": len(rejected_candidates),
                "reason_counts": prefilter_stats.get("reason_counts", {}),
                "top_examples_per_reason": examples_by_reason,
                "config_thresholds": {
                    "MIN_POOL_TVL_USD": optimizer_config.get("MIN_POOL_TVL_USD"),
                    "MIN_POOL_VOL24_USD": optimizer_config.get("MIN_POOL_VOL24_USD"),
                    "MIN_HEDGE_VOL24_USD": optimizer_config.get("MIN_HEDGE_VOL24_USD"),
                    "MAX_BASIS_BPS": optimizer_config.get("MAX_BASIS_BPS")
                },
                "timestamp": time.time()
            }
            
            prefilter_report_file = self.job_dirs['reports'] / f"prefilter_report_{job_id}.json"
            prefilter_report_file.parent.mkdir(parents=True, exist_ok=True)
            with open(prefilter_report_file, "w", encoding="utf-8") as f:
                json.dump(prefilter_report, f, indent=2, ensure_ascii=False, default=str)
            logger.info(f"[OptimizerDaemon] Prefilter report сохранен: {prefilter_report_file}")
            
            # Если нет кандидатов после prefilters -> fail job
            if not kept_candidates:
                error_msg = f"Нет кандидатов, прошедших prefilters. Отклонено: {prefilter_stats['reason_counts']}"
                logger.error(f"[OptimizerDaemon] ❌ {error_msg}")
                
                # НОВОЕ: Optimizer Summary Reporter
                try:
                    from optimizer.optimizer_summary_reporter import OptimizerSummaryReporter
                    reporter = OptimizerSummaryReporter()
                    
                    trigger_type = payload.get('trigger_type') or context.get('trigger_type') or 'UNKNOWN'
                    job_context = {
                        "job_id": job_id,
                        "reason": trigger_type,
                        "run_ts": time.time(),
                        "lookback_days": lookback_days
                    }
                    
                    reporter.report(
                        job_context=job_context,
                        candidate_profile=None,
                        oos_report=None,
                        gate_result=None
                    )
                except Exception as reporter_error:
                    logger.warning(f"[OptimizerDaemon] Ошибка генерации сводки: {reporter_error}", exc_info=True)
                
                self._move_job_to_failed(running_job_path, job_id, error_msg)
                return False
            
            # НОВОЕ: Stage 3: COARSE SCORING
            progress.stage_start("[Stage 3/6] Coarse Scoring", total=len(kept_candidates))
            
            for i, candidate in enumerate(kept_candidates):
                score, metrics = compute_coarse_score(candidate, optimizer_config)
                progress.stage_progress(i + 1, len(kept_candidates), 
                                      f"score={score:.3f} ({candidate.symbol_pair})")
            
            # Ранжируем по score
            ranked_candidates = rank_candidates(kept_candidates)
            
            progress.stage_done(f"{len(ranked_candidates)} кандидатов ранжированы")
            
            # НОВОЕ: Stage 4: SELECT TOP-N
            progress.stage_start("[Stage 4/6] Select Top-N")
            
            top_n = optimizer_config.get("COARSE_TOP_N", 20)
            min_score = optimizer_config.get("COARSE_MIN_SCORE")
            selected_candidates = select_top_n(ranked_candidates, top_n, min_score)
            
            if not selected_candidates:
                error_msg = f"Нет кандидатов с score >= {min_score} после coarse scoring"
                logger.error(f"[OptimizerDaemon] ❌ {error_msg}")
                
                # Сохраняем coarse ranking report
                ranking_report = {
                    "run_id": job_id,
                    "kept_count": len(kept_candidates),
                    "top_n": top_n,
                    "min_score": min_score,
                    "selected_count": 0,
                    "top_candidates": [
                        {
                            "candidate_id": c.candidate_id,
                            "symbol_pair": c.symbol_pair,
                            "score": c.coarse_metrics.get("score", 0.0),
                            "coarse_metrics": c.coarse_metrics
                        }
                        for c in ranked_candidates[:200]  # Top 200 для анализа
                    ]
                }
                
                ranking_file = self.job_dirs['reports'] / f"coarse_ranking_{job_id}.json"
                with open(ranking_file, "w", encoding="utf-8") as f:
                    json.dump(ranking_report, f, indent=2, ensure_ascii=False)
                
                self._move_job_to_failed(running_job_path, job_id, error_msg)
                return False
            
            # Сохраняем scoring report
            scores = [c.coarse_metrics.get("score", 0.0) for c in ranked_candidates if c.coarse_metrics.get("score") is not None]
            scores_sorted = sorted(scores, reverse=True) if scores else []
            
            scoring_report = {
                "run_id": job_id,
                "input_count": len(kept_candidates),
                "ranked_count": len(ranked_candidates),
                "selected_count": len(selected_candidates),
                "top_n": top_n,
                "min_score": min_score,
                "scoring_weights": optimizer_config.get("COARSE_WEIGHTS", {}),
                "top_candidates": [
                    {
                        "candidate_id": c.candidate_id,
                        "symbol_pair": c.symbol_pair,
                        "score": c.coarse_metrics.get("score", 0.0),
                        "coarse_metrics": c.coarse_metrics
                    }
                    for c in selected_candidates[:50]  # Top 50 selected
                ],
                "score_distribution": {
                    "min": scores_sorted[-1] if scores_sorted else 0.0,
                    "p50": scores_sorted[len(scores_sorted) // 2] if scores_sorted else 0.0,
                    "p90": scores_sorted[int(len(scores_sorted) * 0.1)] if scores_sorted else 0.0,
                    "max": scores_sorted[0] if scores_sorted else 0.0
                } if scores_sorted else {},
                "timestamp": time.time()
            }
            
            scoring_report_file = self.job_dirs['reports'] / f"scoring_report_{job_id}.json"
            scoring_report_file.parent.mkdir(parents=True, exist_ok=True)
            with open(scoring_report_file, "w", encoding="utf-8") as f:
                json.dump(scoring_report, f, indent=2, ensure_ascii=False, default=str)
            logger.info(f"[OptimizerDaemon] Scoring report сохранен: {scoring_report_file}")
            
            # Старая логика для backward compatibility (можно удалить позже)
            score_distribution = scoring_report.get("score_distribution", {})
            
            progress.stage_done(f"{len(selected_candidates)} кандидатов выбраны для WF stage")
            
            # НОВОЕ: Stage 5: FULL WALK-FORWARD BACKTEST + OPTIMIZATION
            # Используем только selected_candidates вместо всех candidates
            # Выбираем target_candidate из selected (приоритет активному пулу)
            target_candidate = None
            for sc in selected_candidates:
                if sc.pool_address == active_pool:
                    # Находим соответствующий universe candidate
                    for uc in universe_candidates:
                        if uc.pool_address == active_pool:
                            target_candidate = uc
                            break
                    break
            
            if target_candidate is None:
                # Берем первый из selected и находим соответствующий universe candidate
                if selected_candidates:
                    selected = selected_candidates[0]
                    for uc in universe_candidates:
                        if uc.pool_address == selected.pool_address:
                            target_candidate = uc
                            break
            
            if target_candidate is None:
                error_msg = "Не удалось найти target candidate из selected"
                logger.error(f"[OptimizerDaemon] ❌ {error_msg}")
                self._move_job_to_failed(running_job_path, job_id, error_msg)
                return False
            
            logger.info(f"[OptimizerDaemon] Выбран кандидат для WF: {target_candidate.pool_address[:8]}... "
                       f"(из {len(selected_candidates)} selected)")
            
            # КРИТИЧЕСКОЕ: Проверяем ledger ПЕРЕД созданием evaluator (только если нужна оптимизация)
            # Если нет данных в ledger, пропускаем оптимизацию, но discovery уже выполнен
            logger.info(f"[OptimizerDaemon] Проверка данных в ledger для оптимизации (lookback_days={lookback_days})...")
            is_ok, msg = verify_ledger_data(self.ledger, active_pool, lookback_days)
            
            if not is_ok:
                logger.warning(f"[OptimizerDaemon] ⚠️ {msg}")
                logger.warning(f"[OptimizerDaemon] ⚠️ Оптимизация пропущена из-за недостатка данных, но discovery выполнен успешно")
                logger.warning(f"[OptimizerDaemon] 💡 Результаты discovery сохранены в отчетах")
                # НЕ завершаем job - discovery уже выполнен, отчеты созданы
                # Просто пропускаем оптимизацию
                progress.stage_done("Пропущено (недостаточно данных в ledger)")
                # Job считается частично успешным - discovery выполнен
                self._move_job_to_completed(running_job_path, job_id, "Discovery completed, optimization skipped (insufficient ledger data)")
                return True
            
            logger.info(f"[OptimizerDaemon] ✅ {msg}")
            
            # Создаем evaluator только если есть данные в ledger
            robustness_config = CONFIG.get("robustness", {})
            evaluator = WalkForwardEvaluator(
                lookback_days=lookback_days,
                train_days=payload.get('wf_train_days', 21),
                oos_days=payload.get('wf_oos_days', 7),
                step_days=payload.get('wf_step_days', 7),
                metrics_ledger=self.ledger,
                objective_weights=robustness_config.get('wf_objective_weights', {})
            )
            
            # Построение windows
            windows = evaluator.build_windows()
            if len(windows) < 3:
                error_msg = f"Недостаточно windows для walk-forward: {len(windows)} < 3"
                logger.error(f"[OptimizerDaemon] ❌ {error_msg}")
                
                # НОВОЕ: Optimizer Summary Reporter для failed windows
                try:
                    from optimizer.optimizer_summary_reporter import OptimizerSummaryReporter
                    reporter = OptimizerSummaryReporter()
                    
                    trigger_type = payload.get('trigger_type') or context.get('trigger_type') or 'UNKNOWN'
                    job_context = {
                        "job_id": job_id,
                        "reason": trigger_type,
                        "run_ts": time.time(),
                        "lookback_days": lookback_days
                    }
                    
                    reporter.report(
                        job_context=job_context,
                        candidate_profile=None,
                        oos_report=None,
                        gate_result=None
                    )
                except Exception as reporter_error:
                    logger.warning(f"[OptimizerDaemon] Ошибка генерации сводки: {reporter_error}", exc_info=True)
                
                self._move_job_to_failed(running_job_path, job_id, error_msg)
                return False
            
            logger.info(f"[OptimizerDaemon] Построено {len(windows)} windows")
            progress.stage_progress(1, 1, f"{len(windows)} windows построено")
            
            # Базовые параметры для оптимизации
            base_params = {
                "lp_range_atr": [3.2, 4.8],
                "il_soft_pct": [0.4, 0.6],
                "il_hard_pct": [0.9, 1.2],
                "gamma_target": [0.62, 0.68],
                "cooldown_minutes": [15, 30],
            }
            
            param_ranges = {
                "lp_range_atr": (2.0, 6.0),
                "il_soft_pct": (0.2, 1.0),
                "il_hard_pct": (0.5, 2.0),
                "gamma_target": (0.5, 0.8),
                "cooldown_minutes": (10, 60),
            }
            
            # Оптимизация параметров
            logger.info("[OptimizerDaemon] Запуск оптимизации параметров...")
            opt_samples = payload.get('opt_samples', 50)
            progress.stage_progress(2, 5, f"Оптимизация ({opt_samples} samples)...")
            
            optimization_results = optimize_parameters(
                base_params=base_params,
                param_ranges=param_ranges,
                evaluator=evaluator,
                candidate=target_candidate,
                opt_samples=opt_samples
            )
            
            if not optimization_results:
                error_msg = "Оптимизация не дала результатов (все образцы провалились)"
                logger.error(f"[OptimizerDaemon] ❌ {error_msg}")
                
                # НОВОЕ: Optimizer Summary Reporter для failed optimization
                try:
                    from optimizer.optimizer_summary_reporter import OptimizerSummaryReporter
                    reporter = OptimizerSummaryReporter()
                    
                    job_context = {
                        "job_id": job_id,
                        "reason": context.get('trigger_type', 'UNKNOWN'),
                        "run_ts": time.time(),
                        "lookback_days": lookback_days
                    }
                    
                    reporter.report(
                        job_context=job_context,
                        candidate_profile=None,
                        oos_report=None,
                        gate_result=None
                    )
                except Exception as reporter_error:
                    logger.warning(f"[OptimizerDaemon] Ошибка генерации сводки: {reporter_error}", exc_info=True)
                
                self._move_job_to_failed(running_job_path, job_id, error_msg)
                return False
            
            # Выбираем лучший результат
            best_params, best_robust_score = optimization_results[0]
            logger.info(f"[OptimizerDaemon] ✅ Лучший результат: robust_score={best_robust_score:.4f}")
            
            # Финальная оценка лучшего результата
            final_oos_report = evaluator.evaluate_candidate_walk_forward(
                candidate=target_candidate,
                candidate_id=target_candidate.pool_address,
                historical_metrics=None
            )
            
            if final_oos_report is None or final_oos_report.robust_score is None:
                error_msg = "Не удалось получить финальный OOS отчет или robust_score is None"
                logger.error(f"[OptimizerDaemon] ❌ {error_msg}")
                
                # НОВОЕ: Optimizer Summary Reporter для failed OOS report
                try:
                    from optimizer.optimizer_summary_reporter import OptimizerSummaryReporter
                    reporter = OptimizerSummaryReporter()
                    
                    trigger_type = payload.get('trigger_type') or context.get('trigger_type') or 'UNKNOWN'
                    job_context = {
                        "job_id": job_id,
                        "reason": trigger_type,
                        "run_ts": time.time(),
                        "lookback_days": lookback_days
                    }
                    
                    reporter.report(
                        job_context=job_context,
                        candidate_profile=None,
                        oos_report=None,
                        gate_result=None
                    )
                except Exception as reporter_error:
                    logger.warning(f"[OptimizerDaemon] Ошибка генерации сводки: {reporter_error}", exc_info=True)
                
                self._move_job_to_failed(running_job_path, job_id, error_msg)
                return False
            
            logger.info(
                f"[OptimizerDaemon] ✅ Финальный OOS отчет: "
                f"robust_score={final_oos_report.robust_score:.4f}, "
                f"windows={final_oos_report.windows_count}"
            )
            
            # Создаем профиль
            profile = create_candidate_profile(
                params=best_params,
                candidate=target_candidate,
                oos_report=final_oos_report,
                version=1
            )
            
            # Сохраняем кандидатский профиль
            profiles_dir = get_profiles_dir()
            candidate_filename = f"candidate_profile_{profile.profile_id}_v{profile.version}.json"
            candidate_path = profiles_dir / "candidates" / candidate_filename
            candidate_path.parent.mkdir(parents=True, exist_ok=True)
            
            profile_dict = profile.to_dict()
            atomic_write_json(candidate_path, profile_dict)
            
            logger.info(f"[OptimizerDaemon] ✅ Кандидатский профиль сохранен: {candidate_path}")
            
            # Сохраняем OOS отчет
            oos_filename = f"oos_report_{profile.profile_id}_{final_oos_report.created_at[:10]}.json"
            oos_path = self.job_dirs['reports'] / oos_filename
            
            oos_dict = {
                'profile_id': final_oos_report.profile_id,
                'candidate_id': final_oos_report.candidate_id,
                'windows_count': final_oos_report.windows_count,
                'robust_score': final_oos_report.robust_score,
                'median_oos_score': final_oos_report.median_oos_score,
                'std_oos_score': final_oos_report.std_oos_score,
                'median_oos_net_pnl': final_oos_report.median_oos_net_pnl,
                'max_oos_drawdown': final_oos_report.max_oos_drawdown,
                'stability_score': final_oos_report.stability_score,
                'data_source': final_oos_report.data_source,
                'windows_count_real': final_oos_report.windows_count_real,
                'windows_count_proxy': final_oos_report.windows_count_proxy,
                'windows': [
                    {
                        'oos_start': w.window.oos_start.isoformat(),
                        'oos_end': w.window.oos_end.isoformat(),
                        'oos_net_pnl': w.oos_net_pnl,
                        'oos_max_drawdown': w.oos_max_drawdown,
                        'oos_score': w.oos_score,
                    }
                    for w in final_oos_report.windows
                ],
                'created_at': final_oos_report.created_at,
                'lookback_days': final_oos_report.lookback_days
            }
            
            atomic_write_json(oos_path, oos_dict)
            logger.info(f"[OptimizerDaemon] ✅ OOS отчет сохранен: {oos_path}")
            
            # НОВОЕ: Stage 6: REPORT + GATE + PROMOTE
            progress.stage_start("[Stage 6/6] Report + Gate + Promote")
            
            # DeploymentGate проверка (если нужно)
            promoted = False
            check = None  # Инициализируем для использования в reporter
            if promote_if_passes_gate:
                logger.info("[OptimizerDaemon] Проверка через DeploymentGate...")
                progress.stage_progress(1, 2, "DeploymentGate check...")
                
                gate_oos_report = convert_wf_report_to_gate_report(final_oos_report)
                check = self.gate.validate_profile(profile, [gate_oos_report])
                
                logger.info(f"[OptimizerDaemon] DeploymentGate: decision={check.decision.value}, reason={check.reason}")
                
                if check.decision == GateDecision.APPROVE:
                    if self.gate.deploy_profile(profile, [gate_oos_report]):
                        promoted = True
                        logger.info(f"[OptimizerDaemon] ✅ Профиль {profile.profile_id} развернут (status=deployed)")
                        progress.stage_progress(2, 2, "Profile promoted")
                    else:
                        logger.warning("[OptimizerDaemon] ⚠️ Не удалось развернуть профиль через DeploymentGate")
                        progress.stage_progress(2, 2, "Promotion failed")
                else:
                    logger.info(f"[OptimizerDaemon] Профиль не одобрен: {check.reason}")
                    progress.stage_progress(2, 2, f"Rejected: {check.reason}")
            
            progress.stage_done("Pipeline завершен")
            
            # НОВОЕ: Optimizer Summary Reporter
            try:
                from optimizer.optimizer_summary_reporter import OptimizerSummaryReporter
                reporter = OptimizerSummaryReporter()
                
                # Формируем job_context
                # Получаем trigger_type из job_data или context
                trigger_type = payload.get('trigger_type') or context.get('trigger_type') or 'UNKNOWN'
                job_context = {
                    "job_id": job_id,
                    "reason": trigger_type,
                    "run_ts": time.time(),
                    "lookback_days": lookback_days
                }
                
                # Генерируем сводку
                # check определен только если promote_if_passes_gate == True
                gate_check = check if (promote_if_passes_gate and 'check' in locals()) else None
                reporter.report(
                    job_context=job_context,
                    candidate_profile=profile,
                    oos_report=final_oos_report,
                    gate_result=gate_check
                )
            except Exception as reporter_error:
                logger.warning(f"[OptimizerDaemon] Ошибка генерации сводки: {reporter_error}", exc_info=True)
            
            # Перемещаем job в done/
            self._move_job_to_done(
                running_job_path, job_id,
                {
                    'profile_id': profile.profile_id,
                    'candidate_path': str(candidate_path),
                    'oos_report_path': str(oos_path),
                    'robust_score': final_oos_report.robust_score,
                    'promoted': promoted
                }
            )
            
            return True
            
        except Exception as e:
            error_msg = f"Критическая ошибка обработки job: {str(e)}"
            error_traceback = traceback.format_exc()
            logger.error(f"[OptimizerDaemon] ❌ {error_msg}", exc_info=True)
            
            # НОВОЕ: Optimizer Summary Reporter для failed jobs
            try:
                from optimizer.optimizer_summary_reporter import OptimizerSummaryReporter
                reporter = OptimizerSummaryReporter()
                
                # Формируем job_context
                job_context = {
                    "job_id": job_id if 'job_id' in locals() else (job_path.stem.replace('job_', '') if hasattr(job_path, 'stem') else 'unknown'),
                    "reason": context.get('trigger_type', 'UNKNOWN') if 'context' in locals() else 'UNKNOWN',
                    "run_ts": time.time(),
                    "lookback_days": lookback_days if 'lookback_days' in locals() else 30
                }
                
                # Генерируем сводку для failed job
                reporter.report(
                    job_context=job_context,
                    candidate_profile=None,  # Failed - нет профиля
                    oos_report=None,
                    gate_result=None
                )
            except Exception as reporter_error:
                logger.warning(f"[OptimizerDaemon] Ошибка генерации сводки для failed job: {reporter_error}", exc_info=True)
            
            # Перемещаем job в failed/
            job_id = job_path.stem.replace('job_', '') if hasattr(job_path, 'stem') else 'unknown'
            self._move_job_to_failed(running_job_path if 'running_job_path' in locals() else job_path, job_id, error_msg, error_traceback)
            return False
    
    def _move_job_to_done(self, job_path: Path, job_id: str, result: Dict[str, Any]) -> None:
        """Переместить job в done/ с результатами"""
        job_filename = job_path.name
        
        # Добавляем метаданные результата
        job_data = atomic_read_json(job_path)
        if job_data:
            job_data['completed_at_utc'] = datetime.now(timezone.utc).isoformat()
            job_data['result'] = result
            
            # Записываем обновленный job
            atomic_write_json(job_path, job_data)
        
        # Перемещаем в done/
        if move_job_file(self.job_dirs['running'], self.job_dirs['done'], job_filename):
            logger.info(f"[OptimizerDaemon] ✅ Job {job_id} завершен, перемещен в done/")
        else:
            logger.error(f"[OptimizerDaemon] ❌ Не удалось переместить job {job_id} в done/")
    
    def _move_job_to_failed(self, job_path: Path, job_id: str, error_msg: str, error_traceback: Optional[str] = None) -> None:
        """Переместить job в failed/ с ошибкой"""
        job_filename = job_path.name
        
        # Добавляем метаданные ошибки
        job_data = atomic_read_json(job_path)
        if job_data:
            job_data['failed_at_utc'] = datetime.now(timezone.utc).isoformat()
            job_data['error'] = error_msg
            if error_traceback:
                job_data['error_traceback'] = error_traceback
            
            # Записываем обновленный job
            atomic_write_json(job_path, job_data)
        
        # Перемещаем в failed/
        if move_job_file(self.job_dirs['running'], self.job_dirs['failed'], job_filename):
            logger.info(f"[OptimizerDaemon] ❌ Job {job_id} провален, перемещен в failed/: {error_msg}")
        else:
            logger.error(f"[OptimizerDaemon] ❌ Не удалось переместить job {job_id} в failed/")
    
    def run(self):
        """Главный цикл daemon"""
        logger.info("=" * 80)
        logger.info("OPTIMIZER DAEMON: Запущен")
        logger.info("=" * 80)
        logger.info(f"Pending jobs dir: {self.job_dirs['pending']}")
        logger.info(f"Poll interval: {self.poll_sec} сек")
        logger.info("=" * 80)
        
        # ПРИМЕЧАНИЕ: _kill_all_optimizer_processes() вызывается в main() ДО создания daemon
        # Здесь НЕ вызываем, чтобы не убить сам себя при запуске главного цикла
        
        # Обработка сигналов для graceful shutdown
        def signal_handler(signum, frame):
            logger.info(f"[OptimizerDaemon] Получен сигнал {signum}, завершение работы...")
            self.running = False
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
        while self.running:
            try:
                # Проверяем блокировку
                try:
                    with file_lock(self.lock_path, timeout_sec=1):
                        # Получаем список pending jobs
                        pending_jobs = list_jobs(self.job_dirs['pending'], sort_by_time=True)
                        
                        if pending_jobs:
                            # Берем самый старый job
                            job_path = pending_jobs[0]
                            logger.info(f"[OptimizerDaemon] Найден job: {job_path.name}")
                            
                            # Обрабатываем job
                            success = self.process_job(job_path)
                            
                            if success:
                                logger.info(f"[OptimizerDaemon] ✅ Job {job_path.name} обработан успешно")
                            else:
                                logger.error(f"[OptimizerDaemon] ❌ Job {job_path.name} провален")
                        else:
                            # Нет pending jobs, ждем
                            pass
                
                except TimeoutError:
                    # Блокировка занята, ждем
                    logger.debug(f"[OptimizerDaemon] Блокировка занята, ожидание...")
                
            except Exception as e:
                logger.error(f"[OptimizerDaemon] Ошибка в главном цикле: {e}", exc_info=True)
            
            # Ждем перед следующей итерацией
            if self.running:
                time.sleep(self.poll_sec)
        
        logger.info("[OptimizerDaemon] Daemon завершен")


def _kill_all_optimizer_processes() -> int:
    """
    УБИВАЕТ ВСЕ процессы optimizer daemon перед установкой блокировки.
    Возвращает количество остановленных процессов.
    """
    killed_count = 0
    try:
        import subprocess
        import os
        current_pid = os.getpid()
        
        # Ищем все процессы Python, которые запускают optimizer_daemon.py
        result = subprocess.run(
            ["ps", "aux"],
            capture_output=True,
            text=True,
            timeout=5
        )
        
        if result.returncode == 0:
            for line in result.stdout.split('\n'):
                if 'optimizer_daemon.py' in line and 'python' in line.lower():
                    # Извлекаем PID из строки ps aux
                    parts = line.split()
                    if len(parts) >= 2:
                        try:
                            pid = int(parts[1])
                            # КРИТИЧЕСКОЕ: Пропускаем текущий процесс и родительский процесс
                            # Также проверяем, что процесс действительно запущен (не zombie)
                            if pid != current_pid and pid != os.getppid():
                                # Проверяем, что процесс действительно существует
                                try:
                                    os.kill(pid, 0)  # Сигнал 0 - проверка существования
                                    # Процесс существует - отправляем SIGTERM
                                    os.kill(pid, signal.SIGTERM)
                                    killed_count += 1
                                    logger.info(f"[OptimizerDaemon] Остановлен старый процесс (PID: {pid})")
                                except ProcessLookupError:
                                    # Процесс уже не существует, пропускаем
                                    pass
                                except ProcessLookupError:
                                    # Процесс уже завершен
                                    pass
                                except PermissionError:
                                    logger.warning(f"[OptimizerDaemon] Нет прав для остановки PID {pid}")
                        except (ValueError, IndexError):
                            pass
        
        if killed_count > 0:
            # Даем время процессам корректно завершиться
            time.sleep(2)
            # Принудительно завершаем процессы, которые не остановились
            result = subprocess.run(
                ["ps", "aux"],
                capture_output=True,
                text=True,
                timeout=5
            )
            if result.returncode == 0:
                for line in result.stdout.split('\n'):
                    if 'optimizer_daemon.py' in line and 'python' in line.lower():
                        parts = line.split()
                        if len(parts) >= 2:
                            try:
                                pid = int(parts[1])
                                if pid != current_pid:
                                    try:
                                        os.kill(pid, signal.SIGKILL)
                                        logger.warning(f"[OptimizerDaemon] Принудительно остановлен процесс (PID: {pid})")
                                    except (ProcessLookupError, PermissionError):
                                        pass
                            except (ValueError, IndexError):
                                pass
    
    except Exception as e:
        logger.warning(f"[OptimizerDaemon] Ошибка при поиске процессов: {e}")
    
    return killed_count


def main():
    parser = argparse.ArgumentParser(description="Optimizer Daemon: обработка job файлов оптимизации")
    parser.add_argument(
        "--poll-sec",
        type=int,
        default=10,
        help="Интервал опроса pending директории (секунды, default: 10)"
    )
    parser.add_argument(
        "--research-dir",
        type=str,
        default=None,
        help="Базовая директория для research (default: из config)"
    )
    
    args = parser.parse_args()
    
    if not IMPORTS_OK:
        logger.error("[OptimizerDaemon] Ошибка импорта модулей, выход")
        sys.exit(1)
    
    try:
        # КРИТИЧЕСКОЕ: Сначала убиваем ВСЕ старые процессы optimizer daemon
        # ВАЖНО: Делаем это ДО создания daemon объекта, чтобы текущий PID еще не был в списке процессов
        killed = _kill_all_optimizer_processes()
        if killed > 0:
            logger.warning(f"[OptimizerDaemon] ⚠️ Остановлено {killed} старых процессов optimizer daemon")
            # Даем время процессам корректно завершиться
            time.sleep(2)
        
        base_research_dir = Path(args.research_dir) if args.research_dir else None
        daemon = OptimizerDaemon(poll_sec=args.poll_sec, base_research_dir=base_research_dir)
        daemon.run()
    except KeyboardInterrupt:
        logger.info("[OptimizerDaemon] Прервано пользователем")
        sys.exit(130)
    except Exception as e:
        logger.error(f"[OptimizerDaemon] Критическая ошибка: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()



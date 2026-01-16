#!/usr/bin/env python3
"""
Research Loop: CLI entrypoint для оптимизации и валидации профилей

Запуск:
  python research_loop.py --pair ASTER/USDT --chain BSC --days 30
  python research_loop.py --pair ASTER/USDT --chain BSC --days 30 --promote
"""

import argparse
import sys
import logging
import json
import hashlib
from pathlib import Path
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, List, Optional, Tuple
import random
import statistics

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("research_loop")

# Импорты модулей
try:
    from config import CONFIG, get_profiles_dir, get_research_dir
    from profile_manager import ProfileManager, StrategyProfile, ProfileStatus
    from deployment_gate import DeploymentGate, GateDecision, OOSReport as GateOOSReport
    from universe_builder import TradeableUniverseBuilder, Candidate, Chain
    from walk_forward_evaluator import WalkForwardEvaluator, OOSReport as WFOOSReport, WindowResult
    from metrics_ledger import MetricsLedger, MetricsLedgerRecord
    from edge_model import EdgeModel
    try:
        from pool_metrics_config import get_pool_metrics_config
        POOL_METRICS_CONFIG_AVAILABLE = True
    except ImportError:
        POOL_METRICS_CONFIG_AVAILABLE = False
        logger.warning("[ResearchLoop] pool_metrics_config недоступен, будут использованы defaults")
except ImportError as e:
    logger.error(f"[ResearchLoop] Ошибка импорта модулей: {e}", exc_info=True)
    sys.exit(1)


def verify_ledger_data(
    ledger: MetricsLedger,
    candidate_id: str,
    lookback_days: int,
    min_coverage_pct: float = 0.7
) -> Tuple[bool, str]:
    """
    Проверить наличие и покрытие данных в ledger.
    
    Args:
        ledger: MetricsLedger instance
        candidate_id: ID кандидата для проверки
        lookback_days: Количество дней для проверки
        min_coverage_pct: Минимальный процент покрытия (0.7 = 70%)
    
    Returns:
        (is_ok, error_message)
    """
    end_time = datetime.now(timezone.utc)
    start_time = end_time - timedelta(days=lookback_days)
    
    records = ledger.load_records(
        candidate_id=candidate_id,
        start_time=start_time,
        end_time=end_time
    )
    
    if not records:
        return False, (
            f"❌ Нет данных в ledger для кандидата {candidate_id[:8]}... за последние {lookback_days} дней.\n"
            f"   Решение:\n"
            f"   1. Дождитесь накопления данных (бот должен работать хотя бы {lookback_days} дней)\n"
            f"   2. Проверьте, что бот записывает метрики в {ledger.ledger_path}\n"
            f"   3. Уменьшите --days до количества дней, за которые есть данные"
        )
    
    # Проверяем покрытие по времени
    expected_hours = lookback_days * 24
    actual_hours = len(records)
    coverage_pct = actual_hours / expected_hours
    
    if coverage_pct < min_coverage_pct:
        return False, (
            f"❌ Недостаточное покрытие данных: {coverage_pct:.1%} < {min_coverage_pct:.1%}\n"
            f"   Найдено записей: {actual_hours}, ожидается: ~{expected_hours}\n"
            f"   Решение:\n"
            f"   1. Дождитесь накопления данных\n"
            f"   2. Уменьшите --days до {int(lookback_days * coverage_pct)}"
        )
    
    # Проверяем наличие критических полей
    missing_fields = []
    for record in records[:10]:  # Проверяем первые 10 записей
        if record.net_pnl_usd == 0.0 and record.fees_usd == 0.0 and record.il_usd == 0.0:
            missing_fields.append("net_pnl/fees/il")
            break
    
    if missing_fields:
        return False, (
            f"❌ Данные в ledger неполные: отсутствуют поля {missing_fields}\n"
            f"   Решение: убедитесь, что бот записывает полные метрики"
        )
    
    return True, f"✅ Данные доступны: {len(records)} записей, покрытие {coverage_pct:.1%}"


def optimize_parameters(
    base_params: Dict[str, Any],
    param_ranges: Dict[str, Tuple[float, float]],
    evaluator: WalkForwardEvaluator,
    candidate: Candidate,
    opt_samples: int = 50
) -> List[Tuple[Dict[str, Any], float]]:
    """
    Оптимизация параметров через random search с walk-forward evaluation.
    
    Args:
        base_params: Базовые параметры
        param_ranges: Диапазоны параметров {param_name: (min, max)}
        evaluator: WalkForwardEvaluator
        candidate: Кандидат для оценки
        opt_samples: Количество образцов для поиска
    
    Returns:
        Список (params, robust_score) отсортированный по robust_score
    """
    logger.info(f"[Optimizer] Запуск оптимизации: {opt_samples} образцов")
    
    results = []
    
    for i in range(opt_samples):
        # Генерируем случайные параметры из диапазонов
        params = base_params.copy()
        for param_name, (min_val, max_val) in param_ranges.items():
            if isinstance(params.get(param_name), list):
                # ИСПРАВЛЕНО: Для параметров типа [min, max] генерируем ОДНО значение (среднее или случайное)
                # Это будет финальное значение, а не диапазон
                sampled_value = random.uniform(min_val, max_val)
                params[param_name] = sampled_value
            else:
                params[param_name] = random.uniform(min_val, max_val)
        
        # Оцениваем параметры через walk-forward
        try:
            oos_report = evaluator.evaluate_candidate_walk_forward(
                candidate=candidate,
                candidate_id=candidate.pool_address,
                historical_metrics=None  # Используется ledger из evaluator
            )
            
            if oos_report is None or oos_report.robust_score is None:
                logger.debug(f"[Optimizer] Образец {i+1}: robust_score = None, пропускаем")
                continue
            
            # Проверяем max_drawdown cap
            max_dd_cap = CONFIG.get("robustness", {}).get("wf_max_drawdown_cap", 0.12)
            if oos_report.max_oos_drawdown > max_dd_cap:
                logger.debug(f"[Optimizer] Образец {i+1}: max_dd {oos_report.max_oos_drawdown:.3f} > {max_dd_cap}, пропускаем")
                continue
            
            results.append((params.copy(), oos_report.robust_score))
            
            if (i + 1) % 10 == 0:
                best_score = max(r[1] for r in results) if results else 0.0
                logger.info(f"[Optimizer] Прогресс: {i+1}/{opt_samples}, best robust_score: {best_score:.4f}")
        
        except Exception as e:
            logger.warning(f"[Optimizer] Ошибка оценки образца {i+1}: {e}")
            continue
    
    # Сортируем по robust_score
    results.sort(key=lambda x: x[1], reverse=True)
    
    logger.info(f"[Optimizer] Оптимизация завершена: {len(results)} валидных образцов")
    return results


def create_candidate_profile(
    params: Dict[str, Any],
    candidate: Candidate,
    oos_report: WFOOSReport,
    version: int = 1
) -> StrategyProfile:
    """
    Создать StrategyProfile из оптимизированных параметров и OOS отчета.
    
    Args:
        params: Оптимизированные параметры
        candidate: Кандидат
        oos_report: OOS отчет от walk-forward evaluator
        version: Версия профиля
    
    Returns:
        StrategyProfile со всеми полями
    """
    # Генерируем profile_id
    core_data = {
        'chain': candidate.chain.value,
        'pool_address': candidate.pool_address,
        'hedge_instrument': candidate.hedge_instrument,
        'version': version,
        'params': params
    }
    json_str = json.dumps(core_data, sort_keys=True)
    profile_id = f"{candidate.chain.value}_{candidate.pool_address[:8]}_{candidate.hedge_instrument.lower()}_v{version}"
    
    # Извлекаем edge thresholds из params или используем defaults
    edge_thresholds = {
        'enter_edge_norm': params.get('edge_enter_threshold', 0.5),
        'warn_edge_norm': params.get('edge_warn_threshold', 0.0),
        'exit_edge_norm': params.get('edge_exit_threshold', -0.5),
    }
    
    # Формируем risk dict
    risk = {
        'max_drawdown_pct': params.get('max_drawdown_pct', 10.0),
        'switching_safety_multiplier': params.get('switch_safety_multiplier', 1.5),
        'rebalance_caps_per_day': params.get('rebalance_caps_per_day', 3),
    }
    
    # Формируем capital_allocation
    capital_allocation = {
        'base_size_pct': params.get('base_size_pct', 50.0),
        'scaling_mode': params.get('scaling_mode', 'phase'),
        'max_cap_per_pool': params.get('max_cap_per_pool', 100.0),
    }
    
    # Создаем профиль
    profile = StrategyProfile(
        profile_id=profile_id,
        version=version,
        chain=candidate.chain.value.upper(),
        lp_venue="PancakeSwapV3",  # Из candidate или config
        pool_address=candidate.pool_address,
        token0=candidate.token0_symbol,
        token1=candidate.token1_symbol,
        fee_tier=500,  # Из candidate или config
        hedge_venue="Hyperliquid",
        hedge_instrument=candidate.hedge_instrument,
        created_at_utc=datetime.now(timezone.utc).isoformat(),
        updated_at_utc=datetime.now(timezone.utc).isoformat(),
        status=ProfileStatus.CANDIDATE,
        params=params,
        edge_thresholds=edge_thresholds,
        horizon_hours=24,
        risk=risk,
        capital_allocation=capital_allocation,
        created_by="research_optimizer",
        # OOS метрики (НЕ None)
        oos_sharpe=oos_report.sharpe if oos_report.sharpe is not None else 0.0,
        oos_max_drawdown=oos_report.max_drawdown if oos_report.max_drawdown is not None else 0.0,
        oos_net_pnl=oos_report.median_oos_net_pnl if oos_report.median_oos_net_pnl is not None else oos_report.net_pnl if oos_report.net_pnl is not None else 0.0,
        oos_rebalance_count=int(oos_report.median_oos_churn) if hasattr(oos_report, 'median_oos_churn') and oos_report.median_oos_churn is not None else int(oos_report.rebalance_count) if oos_report.rebalance_count is not None else 0,
        oos_total_costs=oos_report.total_costs if oos_report.total_costs is not None else 0.0,
        oos_tail_loss_p5=oos_report.tail_loss_p5 if oos_report.tail_loss_p5 is not None else 0.0,
        oos_final_score=oos_report.robust_score if oos_report.robust_score is not None else oos_report.final_score if oos_report.final_score is not None else 0.0,
        confidence_score=oos_report.stability_score if oos_report.stability_score is not None else 0.0,
        notes=f"Оптимизирован через walk-forward evaluation, windows={oos_report.windows_count}, robust_score={oos_report.robust_score:.4f}"
    )
    
    return profile


def convert_wf_report_to_gate_report(wf_report: WFOOSReport) -> GateOOSReport:
    """Конвертировать WFOOSReport в GateOOSReport для DeploymentGate"""
    return GateOOSReport(
        profile_id=wf_report.profile_id,
        sharpe=wf_report.sharpe if wf_report.sharpe is not None else 0.0,
        max_drawdown=wf_report.max_drawdown if wf_report.max_drawdown is not None else 0.0,
        net_pnl=wf_report.median_oos_net_pnl if wf_report.median_oos_net_pnl is not None else wf_report.net_pnl if wf_report.net_pnl is not None else 0.0,
        rebalance_count=int(wf_report.median_oos_churn) if hasattr(wf_report, 'median_oos_churn') and wf_report.median_oos_churn is not None else int(wf_report.rebalance_count) if wf_report.rebalance_count is not None else 0,
        total_costs=wf_report.total_costs if wf_report.total_costs is not None else 0.0,
        tail_loss_p5=wf_report.tail_loss_p5 if wf_report.tail_loss_p5 is not None else 0.0,
        final_score=wf_report.robust_score if wf_report.robust_score is not None else wf_report.final_score if wf_report.final_score is not None else 0.0,
        validation_window_days=wf_report.lookback_days,
        created_at=wf_report.created_at,
        windows_count=wf_report.windows_count,
        robust_score=wf_report.robust_score,
        stability_score=wf_report.stability_score,
        median_oos_net_pnl=wf_report.median_oos_net_pnl,
        lookback_days=wf_report.lookback_days
    )


def main():
    parser = argparse.ArgumentParser(
        description="Research Loop: оптимизация и валидация профилей через walk-forward evaluation"
    )
    parser.add_argument(
        "--pair",
        type=str,
        default="ASTER/USDT",
        help="Торговая пара (например, ASTER/USDT)"
    )
    parser.add_argument(
        "--chain",
        type=str,
        default="BSC",
        choices=["BSC", "ARBITRUM", "OPTIMISM", "ETHEREUM"],
        help="Блокчейн для торговли"
    )
    parser.add_argument(
        "--days",
        type=int,
        default=30,
        help="Количество дней для lookback (default: 30)"
    )
    parser.add_argument(
        "--opt-samples",
        type=int,
        default=50,
        help="Количество образцов для оптимизации (default: 50)"
    )
    parser.add_argument(
        "--promote",
        action="store_true",
        help="Автоматически продвинуть профиль в deployed если проходит gate"
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=None,
        help="Директория для сохранения артефактов (default: research/reports)"
    )
    
    args = parser.parse_args()
    
    logger.info("=" * 80)
    logger.info("RESEARCH LOOP: Оптимизация и валидация профилей")
    logger.info("=" * 80)
    logger.info(f"Пара: {args.pair}, Цепь: {args.chain}, Lookback: {args.days} дней")
    logger.info("=" * 80)
    
    # Инициализация компонентов
    try:
        # 1. MetricsLedger
        ledger = MetricsLedger()
        logger.info(f"[ResearchLoop] MetricsLedger: {ledger.ledger_path}")
        
        # 2. ProfileManager
        profile_manager = ProfileManager(profiles_dir=str(get_profiles_dir()))
        
        # 3. DeploymentGate
        gate = DeploymentGate(
            profile_manager=profile_manager,
            min_oos_sharpe=CONFIG.get("robustness", {}).get("wf_min_sharpe", 0.5),
            max_oos_drawdown=CONFIG.get("robustness", {}).get("wf_max_drawdown_cap", 0.12),
            min_oos_final_score=CONFIG.get("robustness", {}).get("wf_min_median_edge", 0.0),
            min_validation_window_days=args.days,
            deployment_cooldown_hours=24
        )
        
        # 4. Universe Builder
        universe_builder = TradeableUniverseBuilder(
            min_lp_tvl_usd=100_000,
            min_lp_volume_24h_usd=50_000,
            min_hedge_volume_24h_usd=100_000
        )
        
        # 5. Walk-Forward Evaluator
        robustness_config = CONFIG.get("robustness", {})
        evaluator = WalkForwardEvaluator(
            lookback_days=args.days,
            train_days=robustness_config.get("wf_train_days", 21),
            oos_days=robustness_config.get("wf_oos_days", 7),
            step_days=robustness_config.get("wf_step_days", 7),
            metrics_ledger=ledger,
            objective_weights=robustness_config.get("wf_objective_weights", {})
        )
        
        # 6. Edge Model
        edge_model = EdgeModel(
            horizon_hours=robustness_config.get("horizon_hours", 24),
            risk_penalty_lambda=0.5
        )
        
    except Exception as e:
        logger.error(f"[ResearchLoop] Ошибка инициализации компонентов: {e}", exc_info=True)
        sys.exit(1)
    
    # Получаем контекст из config
    try:
        if POOL_METRICS_CONFIG_AVAILABLE:
            metrics_config = get_pool_metrics_config()
            pool_info = metrics_config.pool
            current_pool_address = pool_info.dex.pool_address
            token0_symbol = pool_info.token0.symbol
            token1_symbol = pool_info.token1.symbol
            token0_is_base = pool_info.token0_is_base
            hedge_instrument = CONFIG.get("hyper_coin", "ASTER")
        else:
            # Fallback на defaults из CONFIG
            current_pool_address = CONFIG.get("pancakeswap_v3", {}).get("pool_address", "0x7E58f160B5B77b8B24Cd9900C09A3E730215aC47")
            token0_symbol = CONFIG.get("aster_token", {}).get("symbol", "ASTER")
            token1_symbol = CONFIG.get("usdt_token", {}).get("symbol", "USDT")
            token0_is_base = True
            hedge_instrument = CONFIG.get("hyper_coin", "ASTER")
    except Exception as e:
        logger.error(f"[ResearchLoop] Ошибка получения контекста из config: {e}", exc_info=True)
        sys.exit(1)
    
    # Построение universe
    logger.info("[ResearchLoop] Построение universe кандидатов...")
    chain_enum = Chain[args.chain]
    candidates = universe_builder.build_universe(chain=chain_enum)
    
    # Добавляем текущий пул если его нет
    if not any(c.pool_address == current_pool_address for c in candidates):
        fee_tier = pool_info.dex.fee_tier if POOL_METRICS_CONFIG_AVAILABLE else CONFIG.get("pancakeswap_v3", {}).get("fee_tier", 500)
        current_candidate = Candidate(
            chain=chain_enum,
            pool_address=current_pool_address,
            token0_symbol=token0_symbol,
            token1_symbol=token1_symbol,
            hedge_instrument=hedge_instrument,
            base_token_symbol=token0_symbol if token0_is_base else token1_symbol,
            lp_tvl_usd=1_000_000,  # Упрощенно
            lp_volume_24h_usd=100_000,
            lp_fee_rate=fee_tier / 1_000_000,
            hedge_volume_24h_usd=200_000,
            hedge_funding_rate=0.0,
            estimated_gas_cost_usd=5.0
        )
        current_candidate.is_eligible = True
        candidates.append(current_candidate)
    
    if not candidates:
        logger.error("[ResearchLoop] ❌ Нет eligible кандидатов")
        sys.exit(1)
    
    logger.info(f"[ResearchLoop] Найдено {len(candidates)} eligible кандидатов")
    
    # Проверяем наличие данных в ledger для каждого кандидата
    logger.info("[ResearchLoop] Проверка наличия данных в ledger...")
    valid_candidates = []
    for candidate in candidates:
        is_ok, msg = verify_ledger_data(ledger, candidate.pool_address, args.days)
        if is_ok:
            logger.info(f"[ResearchLoop] ✅ {candidate.pool_address[:8]}...: {msg}")
            valid_candidates.append(candidate)
        else:
            logger.warning(f"[ResearchLoop] ⚠️ {candidate.pool_address[:8]}...: {msg}")
    
    if not valid_candidates:
        logger.error(
            "[ResearchLoop] ❌ Нет кандидатов с достаточными данными в ledger.\n"
            "   Решение:\n"
            f"   1. Уменьшите --days до количества дней, за которые есть данные\n"
            f"   2. Дождитесь накопления данных (бот должен работать минимум {args.days} дней)\n"
            f"   3. Проверьте, что бот записывает метрики в {ledger.ledger_path}"
        )
        sys.exit(1)
    
    # Выбираем кандидата для оптимизации (первый valid или текущий пул)
    target_candidate = None
    for candidate in valid_candidates:
        if candidate.pool_address == current_pool_address:
            target_candidate = candidate
            break
    
    if target_candidate is None:
        target_candidate = valid_candidates[0]
    
    logger.info(f"[ResearchLoop] Выбран кандидат для оптимизации: {target_candidate.pool_address[:8]}...")
    
    # Построение windows
    logger.info("[ResearchLoop] Построение walk-forward windows...")
    windows = evaluator.build_windows()
    
    if len(windows) < 3:
        logger.error(
            f"[ResearchLoop] ❌ Недостаточно windows для walk-forward: {len(windows)} < 3\n"
            f"   Решение: увеличьте --days или уменьшите train_days/oos_days"
        )
        sys.exit(1)
    
    logger.info(f"[ResearchLoop] Построено {len(windows)} windows")
    
    # Базовые параметры для оптимизации (из текущего профиля или defaults)
    base_params = {
        "lp_range_atr": [3.2, 4.8],
        "il_soft_pct": [0.4, 0.6],
        "il_hard_pct": [0.9, 1.2],
        "gamma_target": [0.62, 0.68],
        "cooldown_minutes": [15, 30],
    }
    
    # Диапазоны параметров для оптимизации
    param_ranges = {
        "lp_range_atr": (2.0, 6.0),  # ATR multipliers
        "il_soft_pct": (0.2, 1.0),   # IL soft threshold
        "il_hard_pct": (0.5, 2.0),   # IL hard threshold
        "gamma_target": (0.5, 0.8),  # Gamma target
        "cooldown_minutes": (10, 60), # Cooldown
    }
    
    # Оптимизация параметров
    logger.info(f"[ResearchLoop] Запуск оптимизации параметров ({args.opt_samples} образцов)...")
    optimization_results = optimize_parameters(
        base_params=base_params,
        param_ranges=param_ranges,
        evaluator=evaluator,
        candidate=target_candidate,
        opt_samples=args.opt_samples
    )
    
    if not optimization_results:
        logger.error("[ResearchLoop] ❌ Оптимизация не дала результатов (все образцы провалились)")
        sys.exit(1)
    
    # Выбираем лучший результат
    best_params, best_robust_score = optimization_results[0]
    logger.info(f"[ResearchLoop] ✅ Лучший результат: robust_score={best_robust_score:.4f}")
    logger.info(f"[ResearchLoop] Параметры: {json.dumps(best_params, indent=2)}")
    
    # Финальная оценка лучшего результата
    logger.info("[ResearchLoop] Финальная оценка лучшего результата...")
    final_oos_report = evaluator.evaluate_candidate_walk_forward(
        candidate=target_candidate,
        candidate_id=target_candidate.pool_address,
        historical_metrics=None
    )
    
    if final_oos_report is None:
        logger.error("[ResearchLoop] ❌ Не удалось получить финальный OOS отчет")
        sys.exit(1)
    
    # Проверяем что метрики не None
    if final_oos_report.robust_score is None:
        logger.error(
            "[ResearchLoop] ❌ Финальный OOS отчет содержит None метрики.\n"
            "   Это указывает на проблему с данными или evaluator.\n"
            f"   Проверьте логи выше и убедитесь, что ledger содержит полные данные."
        )
        sys.exit(1)
    
    logger.info(f"[ResearchLoop] ✅ Финальный OOS отчет получен:")
    logger.info(f"   robust_score: {final_oos_report.robust_score:.4f}")
    logger.info(f"   median_oos_net_pnl: {final_oos_report.median_oos_net_pnl:.2f} USD")
    logger.info(f"   max_oos_drawdown: {final_oos_report.max_oos_drawdown:.2%}")
    logger.info(f"   stability_score: {final_oos_report.stability_score:.2%}")
    logger.info(f"   windows_count: {final_oos_report.windows_count}")
    
    # Создаем профиль
    profile = create_candidate_profile(
        params=best_params,
        candidate=target_candidate,
        oos_report=final_oos_report,
        version=1
    )
    
    # Сохраняем кандидатский профиль
    profiles_dir = get_profiles_dir()
    candidate_filename = f"candidate_profile_{profile.profile_id}_{profile.version}.json"
    candidate_path = profiles_dir / candidate_filename
    
    profile_dict = profile.to_dict()
    with open(candidate_path, 'w') as f:
        json.dump(profile_dict, f, indent=2, default=str)
    
    logger.info(f"[ResearchLoop] ✅ Кандидатский профиль сохранен: {candidate_path}")
    
    # Сохраняем OOS отчет
    reports_dir = get_research_dir() / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    oos_filename = f"oos_report_{profile.profile_id}_{final_oos_report.created_at[:10]}.json"
    oos_path = reports_dir / oos_filename
    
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
        'median_confidence': final_oos_report.median_confidence,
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
                'oos_costs_total': w.oos_costs_total,
                'oos_churn': w.oos_churn
            }
            for w in final_oos_report.windows
        ],
        'created_at': final_oos_report.created_at,
        'lookback_days': final_oos_report.lookback_days
    }
    
    with open(oos_path, 'w') as f:
        json.dump(oos_dict, f, indent=2, default=str)
    
    logger.info(f"[ResearchLoop] ✅ OOS отчет сохранен: {oos_path}")
    
    # Leaderboard (top 5)
    logger.info("[ResearchLoop] Leaderboard (top 5):")
    for i, (params, score) in enumerate(optimization_results[:5], 1):
        logger.info(f"   {i}. robust_score={score:.4f}, params={json.dumps(params, indent=6)}")
    
    # Сохраняем run manifest
    try:
        import subprocess
        git_hash = subprocess.check_output(['git', 'rev-parse', '--short', 'HEAD'], stderr=subprocess.DEVNULL).decode().strip()
    except:
        git_hash = "unknown"
    
    manifest = {
        'run_id': hashlib.sha256(f"{datetime.now(timezone.utc).isoformat()}{profile.profile_id}".encode()).hexdigest()[:16],
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'git_hash': git_hash,
        'data_source': final_oos_report.data_source,
        'candidate_id': target_candidate.pool_address,
        'lookback_days': args.days,
        'windows_count': len(windows),
        'opt_samples': args.opt_samples,
        'best_robust_score': best_robust_score,
        'candidate_profile_path': str(candidate_path),
        'oos_report_path': str(oos_path)
    }
    
    manifest_path = reports_dir / f"run_manifest_{manifest['run_id']}.json"
    with open(manifest_path, 'w') as f:
        json.dump(manifest, f, indent=2, default=str)
    
    logger.info(f"[ResearchLoop] ✅ Run manifest сохранен: {manifest_path}")
    
    # DeploymentGate проверка (если --promote)
    if args.promote:
        logger.info("[ResearchLoop] Проверка через DeploymentGate...")
        
        # Конвертируем WFOOSReport в GateOOSReport
        gate_oos_report = convert_wf_report_to_gate_report(final_oos_report)
        
        check = gate.validate_profile(profile, [gate_oos_report])
        
        logger.info(f"[DeploymentGate] Решение: {check.decision.value}")
        logger.info(f"[DeploymentGate] Причина: {check.reason}")
        logger.info(f"[DeploymentGate] Пройдено проверок: {len(check.checks_passed)}")
        if check.checks_failed:
            logger.warning(f"[DeploymentGate] Провалено проверок: {len(check.checks_failed)}")
            for failed in check.checks_failed:
                logger.warning(f"   - {failed}")
        
        if check.decision == GateDecision.APPROVE:
            # Развертываем профиль
            if gate.deploy_profile(profile, [gate_oos_report]):
                logger.info(f"[ResearchLoop] ✅ Профиль {profile.profile_id} развернут в LIVE (status=deployed)")
                
                # Сохраняем указатель на активный профиль
                profile_manager.save_active_profile_pointer(profile.profile_id)
            else:
                logger.error("[ResearchLoop] ❌ Не удалось развернуть профиль")
        else:
            logger.warning(f"[ResearchLoop] ⚠️ Профиль не одобрен для развертывания: {check.reason}")
            logger.warning("[ResearchLoop] Профиль сохранен как candidate, можно развернуть вручную позже")
    else:
        logger.info("[ResearchLoop] Профиль сохранен как candidate (используйте --promote для автоматического развертывания)")
    
    logger.info("=" * 80)
    logger.info("✅ RESEARCH LOOP ЗАВЕРШЕН")
    logger.info("=" * 80)
    
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        logger.info("[ResearchLoop] Прервано пользователем")
        sys.exit(130)
    except Exception as e:
        logger.error(f"[ResearchLoop] Критическая ошибка: {e}", exc_info=True)
        sys.exit(1)


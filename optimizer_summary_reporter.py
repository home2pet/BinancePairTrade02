"""
Optimizer Summary Reporter: Генерация человекочитаемых сводок и JSONL отчетов
"""
import logging
import json
import time
from pathlib import Path
from typing import Dict, Any, Optional
from datetime import datetime

logger = logging.getLogger("optimizer_summary_reporter")


class OptimizerSummaryReporter:
    """
    Репортер для генерации сводок оптимизации
    
    Генерирует:
    1. Человекочитаемый INFO лог
    2. JSONL отчет для последующего анализа
    """
    
    def __init__(self, reports_dir: str = "reports/optimizer"):
        """
        Args:
            reports_dir: Директория для сохранения JSONL отчетов
        """
        self.reports_dir = Path(reports_dir)
        self.reports_dir.mkdir(parents=True, exist_ok=True)
    
    def report(
        self,
        job_context: Dict[str, Any],
        candidate_profile: Optional[Any] = None,  # StrategyProfile
        oos_report: Optional[Any] = None,  # OOSReport from walk_forward_evaluator
        gate_result: Optional[Any] = None  # GateCheck from deployment_gate
    ) -> None:
        """
        Сгенерировать сводку оптимизации
        
        Args:
            job_context: Контекст job:
                - job_id: str
                - reason: str (PERIODIC / UNIVERSE_EMPTY / REGIME_SHIFT / STRATEGY_BROKE / NEW_UNIVERSE)
                - run_ts: float (Unix timestamp)
                - lookback_days: int
            candidate_profile: StrategyProfile (может быть None если optimizer failed)
            oos_report: OOSReport (может быть None)
            gate_result: GateCheck (может быть None)
        """
        try:
            # Извлекаем данные из контекста
            job_id = job_context.get("job_id", "unknown")
            trigger_reason = job_context.get("reason", "UNKNOWN")
            run_ts = job_context.get("run_ts", time.time())
            lookback_days = job_context.get("lookback_days", 30)
            
            # Определяем decision
            decision = "FAILED"
            reject_reason = None
            profile_id = None
            
            if candidate_profile is None:
                # Optimizer failed early
                decision = "FAILED"
                reject_reason = "Optimizer failed to produce candidate profile"
            elif gate_result is None:
                # Gate check не выполнялся
                decision = "CANDIDATE"  # Создан кандидат, но gate не проверялся
                profile_id = candidate_profile.profile_id if hasattr(candidate_profile, 'profile_id') else None
            else:
                # Gate check выполнен
                from deployment_gate import GateDecision
                if gate_result.decision == GateDecision.APPROVE:
                    decision = "PROMOTED"
                    profile_id = candidate_profile.profile_id if hasattr(candidate_profile, 'profile_id') else None
                else:
                    decision = "REJECTED"
                    reject_reason = gate_result.reason
                    profile_id = candidate_profile.profile_id if hasattr(candidate_profile, 'profile_id') else None
            
            # Извлекаем информацию о пуле и hedge
            chain = "UNKNOWN"
            pool = "UNKNOWN"
            pool_address = "UNKNOWN"
            hedge_instrument = "UNKNOWN"
            
            if candidate_profile:
                chain = getattr(candidate_profile, 'chain', 'UNKNOWN')
                pool_address = getattr(candidate_profile, 'pool_address', 'UNKNOWN')
                hedge_instrument = getattr(candidate_profile, 'hedge_instrument', 'UNKNOWN')
                
                # Формируем читаемое имя пула
                token0 = getattr(candidate_profile, 'token0', '')
                token1 = getattr(candidate_profile, 'token1', '')
                if token0 and token1:
                    pool = f"{token0}/{token1}"
                else:
                    pool = pool_address[:8] + "..." if len(pool_address) > 8 else pool_address
            
            # Извлекаем OOS метрики
            oos_metrics = {}
            if oos_report:
                # Используем legacy поля для совместимости
                oos_metrics = {
                    "net_pnl": getattr(oos_report, 'net_pnl', getattr(oos_report, 'median_oos_net_pnl', 0.0)),
                    "sharpe": getattr(oos_report, 'sharpe', 0.0),
                    "max_drawdown": getattr(oos_report, 'max_drawdown', 0.0),
                    "rebalance_count": getattr(oos_report, 'rebalance_count', 0),
                    "final_score": getattr(oos_report, 'final_score', getattr(oos_report, 'robust_score', 0.0))
                }
            elif candidate_profile:
                # Используем метрики из профиля
                oos_metrics = {
                    "net_pnl": getattr(candidate_profile, 'oos_net_pnl', 0.0),
                    "sharpe": getattr(candidate_profile, 'oos_sharpe', 0.0),
                    "max_drawdown": getattr(candidate_profile, 'oos_max_drawdown', 0.0),
                    "rebalance_count": getattr(candidate_profile, 'oos_rebalance_count', 0),
                    "final_score": getattr(candidate_profile, 'oos_final_score', 0.0)
                }
            
            # Генерируем человекочитаемый лог
            self._log_summary(
                pool=pool,
                chain=chain,
                hedge_instrument=hedge_instrument,
                trigger=trigger_reason,
                lookback_days=lookback_days,
                oos_metrics=oos_metrics,
                decision=decision,
                reject_reason=reject_reason,
                profile_id=profile_id
            )
            
            # Записываем JSONL
            self._write_jsonl(
                ts=run_ts,
                job_id=job_id,
                trigger=trigger_reason,
                chain=chain,
                pool=pool,
                pool_address=pool_address,
                hedge_instrument=hedge_instrument,
                lookback_days=lookback_days,
                oos_metrics=oos_metrics,
                decision=decision,
                reject_reason=reject_reason,
                profile_id=profile_id
            )
            
        except Exception as e:
            logger.error(f"[OptimizerSummary] Ошибка генерации сводки: {e}", exc_info=True)
    
    def _log_summary(
        self,
        pool: str,
        chain: str,
        hedge_instrument: str,
        trigger: str,
        lookback_days: int,
        oos_metrics: Dict[str, Any],
        decision: str,
        reject_reason: Optional[str],
        profile_id: Optional[str]
    ) -> None:
        """Генерация человекочитаемого лога"""
        lines = []
        lines.append("--------------------------------------------------")
        lines.append("[OPTIMIZER SUMMARY]")
        lines.append(f"Pool: {pool} ({chain}, Pancake V3)")
        lines.append(f"Hedge: {hedge_instrument} @ Hyperliquid")
        lines.append(f"Trigger: {trigger}")
        lines.append(f"Lookback: {lookback_days}d (walk-forward)")
        
        if oos_metrics and any(v != 0.0 for v in oos_metrics.values()):
            lines.append("OOS Performance:")
            if oos_metrics.get("net_pnl") is not None:
                lines.append(f"  Net PnL: {oos_metrics['net_pnl']:+.2f} USD")
            if oos_metrics.get("sharpe") is not None:
                lines.append(f"  Sharpe: {oos_metrics['sharpe']:.2f}")
            if oos_metrics.get("max_drawdown") is not None:
                lines.append(f"  Max Drawdown: {oos_metrics['max_drawdown']:.1f} %")
            if oos_metrics.get("rebalance_count") is not None:
                lines.append(f"  Rebalances: {oos_metrics['rebalance_count']}")
            if oos_metrics.get("final_score") is not None:
                lines.append(f"Final Score: {oos_metrics['final_score']:.2f}")
        else:
            lines.append("OOS Performance: (недоступно)")
        
        lines.append(f"Decision: {decision}")
        if decision == "PROMOTED":
            lines.append(f"Profile ID: {profile_id}")
        elif decision == "REJECTED" and reject_reason:
            lines.append(f"Reason: {reject_reason}")
        elif decision == "FAILED":
            lines.append(f"Reason: {reject_reason or 'Optimizer failed'}")
        
        lines.append("--------------------------------------------------")
        
        summary_text = "\n".join(lines)
        logger.info(f"\n{summary_text}")
    
    def _write_jsonl(
        self,
        ts: float,
        job_id: str,
        trigger: str,
        chain: str,
        pool: str,
        pool_address: str,
        hedge_instrument: str,
        lookback_days: int,
        oos_metrics: Dict[str, Any],
        decision: str,
        reject_reason: Optional[str],
        profile_id: Optional[str]
    ) -> None:
        """Запись JSONL отчета"""
        try:
            jsonl_file = self.reports_dir / "optimizer_summary.jsonl"
            
            # Формируем данные для JSON
            data = {
                "ts": ts,
                "job_id": job_id,
                "trigger": trigger,
                "chain": chain,
                "pool": pool,
                "pool_address": pool_address,
                "hedge_instrument": hedge_instrument,
                "lookback_days": lookback_days,
                "oos_metrics": oos_metrics,
                "decision": decision,
                "reject_reason": reject_reason,
                "profile_id": profile_id
            }
            
            # Атомарная запись (append mode)
            with open(jsonl_file, "a", encoding="utf-8") as f:
                json_line = json.dumps(data, ensure_ascii=False)
                f.write(json_line + "\n")
            
            logger.debug(f"[OptimizerSummary] Записан JSONL отчет в {jsonl_file}")
            
        except Exception as e:
            logger.error(f"[OptimizerSummary] Ошибка записи JSONL: {e}", exc_info=True)


"""
Deployment Gate: Валидация и развертывание профилей

LIVE система принимает новые профили ТОЛЬКО через DeploymentGate после:
- OOS валидации
- Cooldown периода
- Проверки стабильности
- Поддержки rollback
"""

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
from enum import Enum

from profile_manager import StrategyProfile, ProfileStatus, ProfileManager

logger = logging.getLogger("deployment_gate")


class GateDecision(Enum):
    """Решение gate"""
    APPROVE = "approve"  # Одобрено для развертывания
    REJECT = "reject"  # Отклонено
    WAIT = "wait"  # Ждать cooldown/стабильности
    ROLLBACK = "rollback"  # Требуется откат


@dataclass
class OOSReport:
    """Out-of-Sample отчет для валидации профиля"""
    profile_id: str
    sharpe: float
    max_drawdown: float
    net_pnl: float
    rebalance_count: int
    total_costs: float
    tail_loss_p5: float
    final_score: float  # Robust selection score
    validation_window_days: int
    created_at: str
    
    # Walk-forward robustness метрики (опционально, для нового формата)
    windows_count: Optional[int] = None
    robust_score: Optional[float] = None
    stability_score: Optional[float] = None
    median_oos_net_pnl: Optional[float] = None
    lookback_days: Optional[int] = None


@dataclass
class GateCheck:
    """Результат проверки gate"""
    decision: GateDecision
    reason: str
    checks_passed: List[str]
    checks_failed: List[str]
    cooldown_remaining_hours: Optional[float] = None


class DeploymentGate:
    """
    Gate для валидации и развертывания профилей.
    
    Правила:
    1. OOS валидация обязательна
    2. Минимальный cooldown между развертываниями
    3. Стабильность OOS метрик
    4. Rollback готовность
    """
    
    def __init__(
        self,
        profile_manager: ProfileManager,
        min_oos_sharpe: float = 0.5,
        max_oos_drawdown: float = 0.15,
        min_oos_final_score: float = 0.0,
        min_validation_window_days: int = 30,
        deployment_cooldown_hours: int = 24,
        min_oos_reports: int = 3,  # Минимум отчетов для стабильности
        max_oos_score_std: float = 0.2  # Максимальное std для стабильности
    ):
        self.profile_manager = profile_manager
        self.min_oos_sharpe = min_oos_sharpe
        self.max_oos_drawdown = max_oos_drawdown
        self.min_oos_final_score = min_oos_final_score
        self.min_validation_window_days = min_validation_window_days
        self.deployment_cooldown_hours = deployment_cooldown_hours
        self.min_oos_reports = min_oos_reports
        self.max_oos_score_std = max_oos_score_std
        
        # История развертываний для cooldown
        self.deployment_history: List[datetime] = []
    
    def validate_profile(self, profile: StrategyProfile, oos_reports: List[OOSReport]) -> GateCheck:
        """
        Валидировать профиль для развертывания.
        
        Returns:
            GateCheck с решением и причинами
        """
        checks_passed = []
        checks_failed = []
        
        # 1. Проверка валидности профиля
        if not profile.is_valid():
            checks_failed.append("Профиль невалиден (параметры вне диапазона)")
            return GateCheck(
                decision=GateDecision.REJECT,
                reason="Профиль невалиден",
                checks_passed=checks_passed,
                checks_failed=checks_failed
            )
        checks_passed.append("Профиль валиден")
        
        # 2. Проверка наличия OOS отчетов
        if len(oos_reports) < self.min_oos_reports:
            checks_failed.append(f"Недостаточно OOS отчетов: {len(oos_reports)} < {self.min_oos_reports}")
            return GateCheck(
                decision=GateDecision.WAIT,
                reason=f"Требуется минимум {self.min_oos_reports} OOS отчетов",
                checks_passed=checks_passed,
                checks_failed=checks_failed
            )
        checks_passed.append(f"Достаточно OOS отчетов: {len(oos_reports)}")
        
        # 3. Проверка OOS метрик
        oos_scores = [r.final_score for r in oos_reports]
        oos_sharpes = [r.sharpe for r in oos_reports]
        oos_drawdowns = [r.max_drawdown for r in oos_reports]
        
        avg_sharpe = sum(oos_sharpes) / len(oos_sharpes)
        max_drawdown = max(oos_drawdowns)
        avg_score = sum(oos_scores) / len(oos_scores)
        score_std = self._calculate_std(oos_scores)
        
        if avg_sharpe < self.min_oos_sharpe:
            checks_failed.append(f"Sharpe слишком низкий: {avg_sharpe:.3f} < {self.min_oos_sharpe}")
        else:
            checks_passed.append(f"Sharpe достаточен: {avg_sharpe:.3f}")
        
        if max_drawdown > self.max_oos_drawdown:
            checks_failed.append(f"Max drawdown слишком высокий: {max_drawdown:.3f} > {self.max_oos_drawdown}")
        else:
            checks_passed.append(f"Max drawdown приемлем: {max_drawdown:.3f}")
        
        if avg_score < self.min_oos_final_score:
            checks_failed.append(f"Final score слишком низкий: {avg_score:.3f} < {self.min_oos_final_score}")
        else:
            checks_passed.append(f"Final score достаточен: {avg_score:.3f}")
        
        # 4. Проверка стабильности (низкий std)
        if score_std > self.max_oos_score_std:
            checks_failed.append(f"Нестабильность OOS scores: std={score_std:.3f} > {self.max_oos_score_std}")
            return GateCheck(
                decision=GateDecision.WAIT,
                reason=f"Нестабильные OOS метрики (std={score_std:.3f})",
                checks_passed=checks_passed,
                checks_failed=checks_failed
            )
        checks_passed.append(f"Стабильность OOS scores: std={score_std:.3f}")
        
        # 4.5. Проверка walk-forward robustness метрик (если доступны)
        try:
            from config import CONFIG
            robustness_config = CONFIG.get("robustness", {})
        except ImportError:
            robustness_config = {}
        if robustness_config and any(r.robust_score is not None for r in oos_reports):
            wf_min_windows = robustness_config.get("wf_min_windows", 3)
            wf_max_drawdown_cap = robustness_config.get("wf_max_drawdown_cap", 0.12)
            wf_stability_threshold = robustness_config.get("wf_stability_threshold", 0.6)
            
            # Проверяем robustness для каждого отчета с walk-forward метриками
            for i, report in enumerate(oos_reports):
                if report.windows_count is not None:
                    if report.windows_count < wf_min_windows:
                        checks_failed.append(f"Отчет {i+1}: недостаточно windows: {report.windows_count} < {wf_min_windows}")
                    
                    if report.stability_score is not None and report.stability_score < wf_stability_threshold:
                        checks_failed.append(f"Отчет {i+1}: stability слишком низкая: {report.stability_score:.2%} < {wf_stability_threshold:.2%}")
                    
                    if report.robust_score is not None and report.robust_score <= 0:
                        checks_failed.append(f"Отчет {i+1}: robust_score не положительный: {report.robust_score:.4f}")
                else:
                    # Legacy отчет без walk-forward метрик - пропускаем
                    pass
        
        # 5. Проверка cooldown
        cooldown_remaining = self._check_cooldown()
        if cooldown_remaining > 0:
            return GateCheck(
                decision=GateDecision.WAIT,
                reason=f"Cooldown период: осталось {cooldown_remaining:.1f} часов",
                checks_passed=checks_passed,
                checks_failed=checks_failed,
                cooldown_remaining_hours=cooldown_remaining
            )
        checks_passed.append("Cooldown период прошел")
        
        # 6. Проверка validation window
        min_window = min(r.validation_window_days for r in oos_reports)
        if min_window < self.min_validation_window_days:
            checks_failed.append(f"Validation window слишком короткий: {min_window} < {self.min_validation_window_days}")
        else:
            checks_passed.append(f"Validation window достаточен: {min_window} дней")
        
        # Финальное решение
        if len(checks_failed) == 0:
            # Обновляем профиль с OOS метриками
            profile.oos_sharpe = avg_sharpe
            profile.oos_max_drawdown = max_drawdown
            profile.oos_net_pnl = sum(r.net_pnl for r in oos_reports) / len(oos_reports)
            profile.oos_rebalance_count = int(sum(r.rebalance_count for r in oos_reports) / len(oos_reports))
            profile.oos_total_costs = sum(r.total_costs for r in oos_reports) / len(oos_reports)
            profile.oos_tail_loss_p5 = sum(r.tail_loss_p5 for r in oos_reports) / len(oos_reports)
            profile.oos_final_score = avg_score
            profile.confidence_score = max(0.0, 1.0 - score_std)  # Выше confidence при низком std
            
            return GateCheck(
                decision=GateDecision.APPROVE,
                reason="Все проверки пройдены",
                checks_passed=checks_passed,
                checks_failed=checks_failed
            )
        else:
            return GateCheck(
                decision=GateDecision.REJECT,
                reason=f"Провалено проверок: {len(checks_failed)}",
                checks_passed=checks_passed,
                checks_failed=checks_failed
            )
    
    def deploy_profile(self, profile: StrategyProfile, oos_reports: List[OOSReport]) -> bool:
        """
        Развернуть профиль в LIVE систему.
        
        Returns:
            True если развертывание успешно
        """
        # Валидация
        check = self.validate_profile(profile, oos_reports)
        
        if check.decision != GateDecision.APPROVE:
            logger.warning(f"[DeploymentGate] Профиль {profile.profile_id} не одобрен: {check.reason}")
            return False
        
        # Деактивируем старый профиль для того же chain/pool
        old_profiles = [
            p for p in self.profile_manager.get_deployed_profiles(chain=profile.chain)
            if p.pool_address == profile.pool_address
        ]
        for old_profile in old_profiles:
            self.profile_manager.deprecate_profile(old_profile.profile_id, f"Заменен на {profile.profile_id}")
        
        # Устанавливаем статус DEPLOYED
        profile.status = ProfileStatus.DEPLOYED
        self.profile_manager.save_profile(profile)
        
        # Записываем в историю развертываний
        self.deployment_history.append(datetime.utcnow())
        
        logger.info(f"[DeploymentGate] ✅ Профиль {profile.profile_id} v{profile.version} развернут в LIVE")
        return True
    
    def _check_cooldown(self) -> float:
        """Проверить, сколько часов осталось до следующего развертывания"""
        if not self.deployment_history:
            return 0.0
        
        last_deployment = max(self.deployment_history)
        elapsed = (datetime.utcnow() - last_deployment).total_seconds() / 3600
        remaining = max(0.0, self.deployment_cooldown_hours - elapsed)
        return remaining
    
    @staticmethod
    def _calculate_std(values: List[float]) -> float:
        """Вычислить стандартное отклонение"""
        if len(values) < 2:
            return 0.0
        mean = sum(values) / len(values)
        variance = sum((x - mean) ** 2 for x in values) / len(values)
        return variance ** 0.5
    
    def check_rollback_conditions(self, profile: StrategyProfile) -> GateCheck:
        """
        Проверить условия для rollback профиля.
        
        Rollback требуется если:
        - Drawdown breach
        - Edge decay detected
        - Негативный PnL после развертывания
        """
        # TODO: Интегрировать с FastEdgeDecayDetector и StrategyHealthMonitor
        # Пока возвращаем WAIT
        return GateCheck(
            decision=GateDecision.WAIT,
            reason="Rollback проверка не реализована (требуется интеграция)",
            checks_passed=[],
            checks_failed=[]
        )


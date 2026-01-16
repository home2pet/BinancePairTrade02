"""
Risk Cost Engine - расчет стоимости риска на основе IL, gamma, delta
"""
import logging
import math
from dataclasses import dataclass
from typing import Tuple, Optional
import time

logger = logging.getLogger("risk_cost_engine")


@dataclass
class ILState:
    """Состояние IL для расчета стоимости риска"""
    current_il_usd: float
    current_il_pct: float
    il_slope: float  # dIL/dt (USD/час)
    max_il_per_cycle: float
    il_history: list  # История IL для расчета тренда


@dataclass
class GammaState:
    """Состояние Gamma для расчета стоимости риска"""
    gamma_exposure: float  # Gamma exposure в ASTER
    gamma_pressure: float  # gamma × price_velocity / atr
    price_velocity: float  # Скорость изменения цены (%/час)
    atr: float  # Average True Range
    volatility: float  # Текущая волатильность


@dataclass
class DeltaState:
    """Состояние Delta для расчета стоимости риска"""
    lp_delta_aster: float
    hedge_delta_aster: float
    delta_drift_aster: float
    delta_drift_usd: float
    safe_delta_band: Tuple[float, float]  # (min, max) безопасный диапазон


@dataclass
class RiskCost:
    """Стоимость риска"""
    total_risk_cost_usd: float  # Общая стоимость риска в USD
    il_cost_usd: float  # Стоимость IL риска
    gamma_cost_usd: float  # Стоимость gamma риска
    delta_cost_usd: float  # Стоимость delta риска
    breakdown: dict  # Детализация по компонентам


class RiskCostEngine:
    """
    Расчет стоимости риска на основе IL, gamma, delta
    
    Формула: risk_cost = f(IL, gamma_pressure, delta_excess)
    
    Использует:
    - IL slope (dIL/dt)
    - gamma × atr_slope
    - safe_delta band
    """
    
    def __init__(
        self,
        il_cost_multiplier: float = 1.0,  # Множитель для IL стоимости
        gamma_cost_multiplier: float = 0.5,  # Множитель для gamma стоимости
        delta_cost_multiplier: float = 0.1,  # Множитель для delta стоимости
        il_slope_weight: float = 2.0,  # Вес IL slope (быстрый рост IL = выше стоимость)
        gamma_pressure_weight: float = 1.5,  # Вес gamma pressure
        delta_excess_weight: float = 1.0,  # Вес превышения safe delta band
        # HARDENING: Пороги для нормализации
        il_hard_threshold_pct: float = 2.0,  # Жесткий порог IL для нормализации
        gamma_pressure_threshold: float = 0.5,  # Порог gamma pressure для нормализации
        delta_threshold_usd: float = 140.0,  # Порог дельты для нормализации
        # HARDENING: Веса для нормализованных компонентов
        risk_cost_weights: Optional[dict] = None  # {"il": 0.4, "gamma": 0.35, "delta": 0.25}
    ):
        self.il_cost_multiplier = il_cost_multiplier
        self.gamma_cost_multiplier = gamma_cost_multiplier
        self.delta_cost_multiplier = delta_cost_multiplier
        self.il_slope_weight = il_slope_weight
        self.gamma_pressure_weight = gamma_pressure_weight
        self.delta_excess_weight = delta_excess_weight
        
        # HARDENING: Пороги для нормализации
        self.il_hard_threshold_pct = il_hard_threshold_pct
        self.gamma_pressure_threshold = gamma_pressure_threshold
        self.delta_threshold_usd = delta_threshold_usd
        
        # HARDENING: Веса для нормализованных компонентов
        self.risk_cost_weights = risk_cost_weights or {"il": 0.4, "gamma": 0.35, "delta": 0.25}
    
    def calculate_il_cost(
        self,
        il_state: ILState,
        position_value_usd: float,
        time_horizon_hours: float = 24.0
    ) -> Tuple[float, dict]:
        """
        Расчет стоимости IL риска
        
        Args:
            il_state: Состояние IL
            position_value_usd: Стоимость позиции в USD
            time_horizon_hours: Временной горизонт для прогноза
            
        Returns:
            (il_cost_usd, breakdown)
        """
        try:
            # Базовая стоимость = текущий IL
            base_il_cost = il_state.current_il_usd
            
            # Прогнозируемый IL на основе slope
            # Если IL растет быстро, стоимость выше
            projected_il = il_state.current_il_usd + (il_state.il_slope * time_horizon_hours)
            
            # Стоимость от прогнозируемого IL
            projected_cost = max(0, projected_il - il_state.current_il_usd) * self.il_slope_weight
            
            # Стоимость от превышения max_il_per_cycle
            excess_cost = 0.0
            if il_state.current_il_usd > il_state.max_il_per_cycle:
                excess = il_state.current_il_usd - il_state.max_il_per_cycle
                excess_cost = excess * 2.0  # Штраф за превышение лимита
            
            # Общая стоимость IL
            il_cost = (base_il_cost + projected_cost + excess_cost) * self.il_cost_multiplier
            
            breakdown = {
                "base_il": il_state.current_il_usd,
                "current_il_pct": il_state.current_il_pct,
                "il_slope": il_state.il_slope,
                "projected_il_24h": projected_il,
                "projected_cost": projected_cost,
                "excess_cost": excess_cost,
                "total_il_cost": il_cost
            }
            
            return il_cost, breakdown
            
        except Exception as e:
            logger.error(f"[RiskCost] Error calculating IL cost: {e}", exc_info=True)
            return 0.0, {"error": str(e)}
    
    def calculate_gamma_cost(
        self,
        gamma_state: GammaState,
        position_value_usd: float,
        current_price: float
    ) -> Tuple[float, dict]:
        """
        Расчет стоимости gamma риска
        
        Args:
            gamma_state: Состояние Gamma
            position_value_usd: Стоимость позиции в USD
            current_price: Текущая цена
            
        Returns:
            (gamma_cost_usd, breakdown)
        """
        try:
            # Gamma pressure показывает риск от нелинейности позиции
            # Высокий gamma pressure = высокая стоимость риска
            
            # Базовая стоимость от gamma pressure
            # gamma_pressure = gamma × price_velocity / atr
            base_gamma_cost = abs(gamma_state.gamma_pressure) * position_value_usd * 0.01  # 1% от позиции на единицу pressure
            
            # Дополнительная стоимость от высокой волатильности
            # При высокой волатильности gamma risk выше
            vol_cost = gamma_state.volatility * position_value_usd * 0.05  # 5% от позиции на единицу волатильности
            
            # Стоимость от быстрого движения цены (price_velocity)
            # Быстрое движение + высокий gamma = высокий риск
            velocity_cost = abs(gamma_state.price_velocity) * abs(gamma_state.gamma_exposure) * current_price * 0.1
            
            # Общая стоимость gamma
            gamma_cost = (base_gamma_cost + vol_cost + velocity_cost) * self.gamma_cost_multiplier
            
            breakdown = {
                "gamma_exposure": gamma_state.gamma_exposure,
                "gamma_pressure": gamma_state.gamma_pressure,
                "price_velocity": gamma_state.price_velocity,
                "volatility": gamma_state.volatility,
                "atr": gamma_state.atr,
                "base_gamma_cost": base_gamma_cost,
                "vol_cost": vol_cost,
                "velocity_cost": velocity_cost,
                "total_gamma_cost": gamma_cost
            }
            
            return gamma_cost, breakdown
            
        except Exception as e:
            logger.error(f"[RiskCost] Error calculating gamma cost: {e}", exc_info=True)
            return 0.0, {"error": str(e)}
    
    def calculate_delta_cost(
        self,
        delta_state: DeltaState,
        current_price: float,
        threshold_usd: float
    ) -> Tuple[float, dict]:
        """
        Расчет стоимости delta риска
        
        Args:
            delta_state: Состояние Delta
            current_price: Текущая цена
            threshold_usd: Порог дельты в USD
            
        Returns:
            (delta_cost_usd, breakdown)
        """
        try:
            # Стоимость от превышения safe delta band
            safe_min, safe_max = delta_state.safe_delta_band
            
            excess_cost = 0.0
            if delta_state.delta_drift_aster < safe_min:
                excess = safe_min - delta_state.delta_drift_aster
                excess_cost = excess * current_price * 0.5  # Штраф за недостаточный хедж
            elif delta_state.delta_drift_aster > safe_max:
                excess = delta_state.delta_drift_aster - safe_max
                excess_cost = excess * current_price * 0.5  # Штраф за избыточный хедж
            
            # Стоимость от превышения threshold
            threshold_excess_cost = 0.0
            if abs(delta_state.delta_drift_usd) > threshold_usd:
                excess_usd = abs(delta_state.delta_drift_usd) - threshold_usd
                threshold_excess_cost = excess_usd * 0.1  # 10% от превышения
            
            # Общая стоимость delta
            delta_cost = (excess_cost + threshold_excess_cost) * self.delta_cost_multiplier
            
            breakdown = {
                "delta_drift_aster": delta_state.delta_drift_aster,
                "delta_drift_usd": delta_state.delta_drift_usd,
                "safe_delta_band": delta_state.safe_delta_band,
                "excess_cost": excess_cost,
                "threshold_excess_cost": threshold_excess_cost,
                "total_delta_cost": delta_cost
            }
            
            return delta_cost, breakdown
            
        except Exception as e:
            logger.error(f"[RiskCost] Error calculating delta cost: {e}", exc_info=True)
            return 0.0, {"error": str(e)}
    
    def calculate_total_risk_cost(
        self,
        il_state: ILState,
        gamma_state: GammaState,
        delta_state: DeltaState,
        position_value_usd: float,
        current_price: float,
        threshold_usd: float,
        time_horizon_hours: float = 24.0
    ) -> RiskCost:
        """
        HARDENING: Расчет общей стоимости риска с нормализацией всех компонентов к [0..1]
        
        Формула:
        IL_norm = clip(IL_pct / IL_hard_threshold, 0, 1)
        gamma_norm = clip(gamma_pressure / gamma_pressure_threshold, 0, 1)
        delta_norm = clip(max(0, abs(delta) - safe_delta) / delta_threshold, 0, 1)
        
        risk_cost = w_il * IL_norm + w_gamma * gamma_norm + w_delta * delta_norm
        
        Args:
            il_state: Состояние IL
            gamma_state: Состояние Gamma
            delta_state: Состояние Delta
            position_value_usd: Стоимость позиции в USD
            current_price: Текущая цена
            threshold_usd: Порог дельты в USD
            time_horizon_hours: Временной горизонт для прогноза
            
        Returns:
            RiskCost с нормализованной стоимостью риска
        """
        try:
            # HARDENING: Нормализация IL к [0..1]
            il_norm = max(0.0, min(1.0, il_state.current_il_pct / self.il_hard_threshold_pct))
            
            # HARDENING: Нормализация gamma pressure к [0..1]
            gamma_norm = max(0.0, min(1.0, gamma_state.gamma_pressure / self.gamma_pressure_threshold))
            
            # HARDENING: Нормализация delta к [0..1]
            safe_min, safe_max = delta_state.safe_delta_band
            delta_excess = 0.0
            if delta_state.delta_drift_aster < safe_min:
                delta_excess = safe_min - delta_state.delta_drift_aster
            elif delta_state.delta_drift_aster > safe_max:
                delta_excess = delta_state.delta_drift_aster - safe_max
            
            # Конвертируем excess в USD
            delta_excess_usd = abs(delta_excess * current_price) if current_price > 0 else 0.0
            delta_norm = max(0.0, min(1.0, delta_excess_usd / self.delta_threshold_usd)) if self.delta_threshold_usd > 0 else 0.0
            
            # HARDENING: Взвешенная сумма нормализованных компонентов
            w_il = self.risk_cost_weights.get("il", 0.4)
            w_gamma = self.risk_cost_weights.get("gamma", 0.35)
            w_delta = self.risk_cost_weights.get("delta", 0.25)
            
            normalized_risk_cost = (
                w_il * il_norm +
                w_gamma * gamma_norm +
                w_delta * delta_norm
            )
            
            # Конвертируем нормализованную стоимость в USD для обратной совместимости
            # Используем position_value как базовую единицу
            total_cost_usd = normalized_risk_cost * position_value_usd * 0.1  # 10% от позиции на единицу риска
            
            # Детализация для логирования
            il_cost_usd = il_norm * position_value_usd * 0.1 * w_il
            gamma_cost_usd = gamma_norm * position_value_usd * 0.1 * w_gamma
            delta_cost_usd = delta_norm * position_value_usd * 0.1 * w_delta
            
            breakdown = {
                "il": {
                    "il_pct": il_state.current_il_pct,
                    "il_norm": il_norm,
                    "il_cost_usd": il_cost_usd
                },
                "gamma": {
                    "gamma_pressure": gamma_state.gamma_pressure,
                    "gamma_norm": gamma_norm,
                    "gamma_cost_usd": gamma_cost_usd
                },
                "delta": {
                    "delta_drift_usd": delta_state.delta_drift_usd,
                    "delta_excess_usd": delta_excess_usd,
                    "delta_norm": delta_norm,
                    "delta_cost_usd": delta_cost_usd
                },
                "normalized_risk_cost": normalized_risk_cost,
                "weights": {"il": w_il, "gamma": w_gamma, "delta": w_delta}
            }
            
            return RiskCost(
                total_risk_cost_usd=total_cost_usd,
                il_cost_usd=il_cost_usd,
                gamma_cost_usd=gamma_cost_usd,
                delta_cost_usd=delta_cost_usd,
                breakdown=breakdown
            )
            
        except Exception as e:
            logger.error(f"[RiskCost] Error calculating total risk cost: {e}", exc_info=True)
            return RiskCost(
                total_risk_cost_usd=0.0,
                il_cost_usd=0.0,
                gamma_cost_usd=0.0,
                delta_cost_usd=0.0,
                breakdown={"error": str(e)}
            )


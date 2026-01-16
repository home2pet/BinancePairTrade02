"""
Optimizer для поиска оптимальных параметров через grid/random search
"""
import logging
import random
import itertools
from typing import List, Dict, Tuple, Optional, Callable
from dataclasses import dataclass

logger = logging.getLogger("backtest.optimizer")


@dataclass
class ParameterRange:
    """Диапазон параметра"""
    min_value: float
    max_value: float
    step: Optional[float] = None  # Для grid search
    name: str = ""


@dataclass
class OptimizedParameters:
    """Оптимизированные параметры"""
    W_range: Tuple[float, float]  # Диапазон ширины диапазона
    IL_soft: Tuple[float, float]  # Мягкий порог IL
    IL_hard: Tuple[float, float]  # Жесткий порог IL
    gamma_target: Tuple[float, float]  # Целевой gamma
    cooldown: Tuple[float, float]  # Cooldown между ребалансировками
    score: float  # Score оптимизации
    stability_score: float  # Score устойчивости
    is_stable: bool  # Устойчивы ли параметры


class ParameterOptimizer:
    """
    Оптимизатор параметров через grid/random search
    
    Цель: не PnL, а score = 0.35*TIR + 0.35*gamma_income - 0.20*IL - 0.10*rebalance_cost
    """
    
    def __init__(
        self,
        stability_threshold: float = 0.8,  # Порог устойчивости (score не должен падать >20% при ±10-20% параметров)
        sensitivity_test_range: float = 0.15  # Диапазон для теста чувствительности (±15%)
    ):
        self.stability_threshold = stability_threshold
        self.sensitivity_test_range = sensitivity_test_range
    
    def grid_search(
        self,
        parameter_ranges: Dict[str, ParameterRange],
        score_function: Callable[[Dict[str, float]], float],
        max_iterations: int = 1000
    ) -> List[Tuple[Dict[str, float], float]]:
        """
        Grid search по параметрам
        
        Args:
            parameter_ranges: Словарь параметров и их диапазонов
            score_function: Функция для расчета score (принимает dict параметров, возвращает score)
            max_iterations: Максимальное количество итераций
            
        Returns:
            Список (parameters, score) отсортированный по score
        """
        results = []
        
        # Генерируем все комбинации параметров
        param_names = list(parameter_ranges.keys())
        param_values = []
        
        for name in param_names:
            param_range = parameter_ranges[name]
            if param_range.step:
                # Grid search с шагом
                values = []
                current = param_range.min_value
                while current <= param_range.max_value:
                    values.append(current)
                    current += param_range.step
                param_values.append(values)
            else:
                # Без шага - используем случайные значения
                values = [param_range.min_value, param_range.max_value]
                param_values.append(values)
        
        # Генерируем комбинации
        combinations = list(itertools.product(*param_values))
        
        # Ограничиваем количество итераций
        if len(combinations) > max_iterations:
            # Случайная выборка
            combinations = random.sample(combinations, max_iterations)
        
        logger.info(f"[Optimizer] Grid search: {len(combinations)} combinations")
        
        # Тестируем каждую комбинацию
        for i, combo in enumerate(combinations):
            params = dict(zip(param_names, combo))
            try:
                score = score_function(params)
                results.append((params, score))
                
                if (i + 1) % 100 == 0:
                    logger.info(f"[Optimizer] Progress: {i+1}/{len(combinations)}, best score: {max(s[1] for s in results):.4f}")
            except Exception as e:
                logger.warning(f"[Optimizer] Error testing parameters {params}: {e}")
                continue
        
        # Сортируем по score (убывание)
        results.sort(key=lambda x: x[1], reverse=True)
        
        return results
    
    def random_search(
        self,
        parameter_ranges: Dict[str, ParameterRange],
        score_function: Callable[[Dict[str, float]], float],
        iterations: int = 500
    ) -> List[Tuple[Dict[str, float], float]]:
        """
        Random search по параметрам
        
        Args:
            parameter_ranges: Словарь параметров и их диапазонов
            score_function: Функция для расчета score
            iterations: Количество итераций
            
        Returns:
            Список (parameters, score) отсортированный по score
        """
        results = []
        
        logger.info(f"[Optimizer] Random search: {iterations} iterations")
        
        for i in range(iterations):
            # Генерируем случайные параметры
            params = {}
            for name, param_range in parameter_ranges.items():
                value = random.uniform(param_range.min_value, param_range.max_value)
                params[name] = value
            
            try:
                score = score_function(params)
                results.append((params, score))
                
                if (i + 1) % 100 == 0:
                    logger.info(f"[Optimizer] Progress: {i+1}/{iterations}, best score: {max(s[1] for s in results):.4f}")
            except Exception as e:
                logger.warning(f"[Optimizer] Error testing parameters {params}: {e}")
                continue
        
        # Сортируем по score (убывание)
        results.sort(key=lambda x: x[1], reverse=True)
        
        return results
    
    def test_stability(
        self,
        params: Dict[str, float],
        score_function: Callable[[Dict[str, float]], float],
        base_score: float
    ) -> Tuple[bool, float]:
        """
        Тест устойчивости параметров
        
        Проверяет, что score не падает >20% при ±10-20% изменениях параметров
        
        Args:
            params: Базовые параметры
            score_function: Функция для расчета score
            base_score: Базовый score
            
        Returns:
            (is_stable, stability_score)
        """
        try:
            # Генерируем вариации параметров (±sensitivity_test_range)
            variations = []
            for name, value in params.items():
                # Вариации: -15%, -10%, -5%, +5%, +10%, +15%
                for pct_change in [-0.15, -0.10, -0.05, 0.05, 0.10, 0.15]:
                    new_value = value * (1 + pct_change)
                    variations.append((name, new_value))
            
            # Тестируем каждую вариацию
            scores = []
            for name, new_value in variations:
                test_params = params.copy()
                test_params[name] = new_value
                
                try:
                    score = score_function(test_params)
                    scores.append(score)
                except Exception as e:
                    logger.debug(f"[Optimizer] Error testing variation {name}={new_value}: {e}")
                    continue
            
            if not scores:
                return False, 0.0
            
            # Проверяем, что все scores не падают >20% от базового
            min_score = min(scores)
            max_drop = (base_score - min_score) / base_score if base_score > 0 else 1.0
            
            is_stable = max_drop <= 0.20  # Не более 20% падения
            
            # Stability score = средний score вариаций / базовый score
            avg_score = sum(scores) / len(scores)
            stability_score = avg_score / base_score if base_score > 0 else 0.0
            
            return is_stable, stability_score
            
        except Exception as e:
            logger.error(f"[Optimizer] Error testing stability: {e}", exc_info=True)
            return False, 0.0
    
    def optimize(
        self,
        parameter_ranges: Dict[str, ParameterRange],
        score_function: Callable[[Dict[str, float]], float],
        method: str = "random",  # "random" или "grid"
        iterations: int = 500,
        top_n: int = 10  # Топ N результатов для stability test
    ) -> List[OptimizedParameters]:
        """
        Оптимизация параметров с проверкой устойчивости
        
        Args:
            parameter_ranges: Словарь параметров и их диапазонов
            score_function: Функция для расчета score
            method: Метод поиска ("random" или "grid")
            iterations: Количество итераций
            top_n: Количество топ результатов для stability test
            
        Returns:
            Список OptimizedParameters отсортированный по score
        """
        # Поиск параметров
        if method == "grid":
            results = self.grid_search(parameter_ranges, score_function, iterations)
        else:
            results = self.random_search(parameter_ranges, score_function, iterations)
        
        if not results:
            logger.warning("[Optimizer] No results from search")
            return []
        
        # Тестируем устойчивость топ N результатов
        optimized_params = []
        for params, score in results[:top_n]:
            is_stable, stability_score = self.test_stability(params, score_function, score)
            
            # Конвертируем параметры в OptimizedParameters
            # Предполагаем структуру параметров
            optimized = OptimizedParameters(
                W_range=(params.get("W_min", 0.06), params.get("W_max", 0.20)),
                IL_soft=(params.get("IL_soft_min", 0.5), params.get("IL_soft_max", 1.0)),
                IL_hard=(params.get("IL_hard_min", 2.0), params.get("IL_hard_max", 5.0)),
                gamma_target=(params.get("gamma_min", 0.1), params.get("gamma_max", 0.5)),
                cooldown=(params.get("cooldown_min", 300), params.get("cooldown_max", 1800)),
                score=score,
                stability_score=stability_score,
                is_stable=is_stable
            )
            
            optimized_params.append(optimized)
        
        # Фильтруем только устойчивые параметры
        stable_params = [p for p in optimized_params if p.is_stable]
        
        if stable_params:
            logger.info(f"[Optimizer] Found {len(stable_params)} stable parameter sets")
            return stable_params
        else:
            logger.warning("[Optimizer] No stable parameters found, returning top results")
            return optimized_params[:5]  # Возвращаем топ 5 даже если не устойчивы




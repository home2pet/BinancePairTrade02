"""
Expansion Recommender: Рекомендации по расширению инфраструктуры

Анализирует discovery log и рекомендует, какие цепи/venues добавить для максимизации прибыли.
"""

import json
import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Dict, Any, Optional

logger = logging.getLogger("expansion_recommender")


@dataclass
class ExpansionRecommendation:
    """Рекомендация по расширению инфраструктуры"""
    chain: str
    expansion_score: float
    main_reason_blocker: str
    action_suggestion: str
    top_candidate_pools: List[Dict[str, Any]]  # Top 3 pools with expected_edge & confidence
    metrics: Dict[str, Any]  # top1_count, top5_count, median_edge_topk, etc.


def compute_expansion_scores(
    records: List[Dict[str, Any]],
    lookback_days: int = 30,
    enabled_chains: List[str] = None,
    min_top1_days_14: int = 3,
    min_top5_runs_30: int = 10,
    min_median_confidence: float = 0.6
) -> List[ExpansionRecommendation]:
    """
    Вычислить expansion scores для цепей, которые не включены.
    
    Args:
        records: Записи из discovery log
        lookback_days: Количество дней для анализа
        enabled_chains: Список включенных цепей
        min_top1_days_14: Минимум дней в top-1 за 14 дней
        min_top5_runs_30: Минимум появлений в top-5 за 30 дней
        min_median_confidence: Минимальная медианная уверенность
    
    Returns:
        Список рекомендаций, отсортированный по expansion_score
    """
    if enabled_chains is None:
        enabled_chains = ["BSC"]  # По умолчанию только BSC
    
    # Фильтруем неторгуемые записи для невключенных цепей
    cutoff_14d = datetime.now(timezone.utc) - timedelta(days=14)
    cutoff_30d = datetime.now(timezone.utc) - timedelta(days=30)
    
    untradeable_records = [
        r for r in records
        if not r.get('tradeable', True) and r.get('chain', '') not in enabled_chains
    ]
    
    # Группируем по цепям
    chain_records = defaultdict(list)
    for record in untradeable_records:
        chain = record.get('chain', '')
        if chain:
            chain_records[chain].append(record)
    
    recommendations = []
    
    for chain, chain_untradeable in chain_records.items():
        # Вычисляем метрики
        top1_count = 0
        top5_count = 0
        topk_edges = []  # Top-5 edges
        topk_confidences = []  # Confidences для top-5
        reasons_count = defaultdict(int)
        
        # Анализируем записи за разные периоды
        for record in chain_untradeable:
            rank = record.get('rank_global', 0)
            timestamp_str = record.get('timestamp_utc', '')
            
            try:
                record_time = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            except:
                continue
            
            # Top-1 за 14 дней
            if rank == 1 and record_time >= cutoff_14d:
                top1_count += 1
            
            # Top-5 за 30 дней
            if 1 <= rank <= 5 and record_time >= cutoff_30d:
                top5_count += 1
                edge = record.get('expected_edge', 0.0)
                confidence = record.get('confidence', 0.0)
                if edge != 0.0:
                    topk_edges.append(edge)
                    topk_confidences.append(confidence)
            
            # Собираем причины
            reason = record.get('untradeable_reason', '')
            if reason:
                reasons_count[reason] += 1
        
        # Проверяем gating условия
        if top1_count < min_top1_days_14 and top5_count < min_top5_runs_30:
            continue  # Недостаточно данных
        
        # Медианная уверенность
        median_confidence = sorted(topk_confidences)[len(topk_confidences) // 2] if topk_confidences else 0.0
        if median_confidence < min_median_confidence:
            continue  # Слишком низкая уверенность
        
        # Вычисляем метрики для score
        median_edge_topk = sorted(topk_edges)[len(topk_edges) // 2] if topk_edges else 0.0
        confidence_weighted_edge = sum(
            edge * conf for edge, conf in zip(topk_edges, topk_confidences)
        ) / sum(topk_confidences) if topk_confidences else 0.0
        
        # Получаем robust_score метрики (если доступны)
        robust_scores = [r.get('robust_score', 0.0) for r in chain_untradeable if 1 <= r.get('rank_global', 0) <= 5 and r.get('robust_score') is not None]
        median_robust_score = sorted(robust_scores)[len(robust_scores) // 2] if robust_scores else 0.0
        stability_scores = [r.get('stability_score', 0.0) for r in chain_untradeable if 1 <= r.get('rank_global', 0) <= 5 and r.get('stability_score') is not None]
        median_stability = sorted(stability_scores)[len(stability_scores) // 2] if stability_scores else 0.0
        
        # Stability: доля дней, когда цепь в top-5 (за 30 дней)
        days_in_top5 = len(set(
            datetime.fromisoformat(r.get('timestamp_utc', '').replace('Z', '+00:00')).date()
            for r in chain_untradeable
            if 1 <= r.get('rank_global', 0) <= 5 and 
            datetime.fromisoformat(r.get('timestamp_utc', '').replace('Z', '+00:00')) >= cutoff_30d
        ))
        stability = days_in_top5 / 30.0 if days_in_top5 > 0 else 0.0
        
        # Нормализация (0-1)
        def normalize(value, min_val, max_val):
            if max_val == min_val:
                return 0.0
            return max(0.0, min(1.0, (value - min_val) / (max_val - min_val)))
        
        # Expansion Score (обновленный с учетом robust_score)
        # Для нормализации используем эмпирические максимумы
        max_top1_14 = 14  # Максимум - каждый день
        max_top5_30 = 30  # Максимум - каждый день
        max_confidence_weighted_edge = max(topk_edges) if topk_edges else 1.0
        max_median_edge = max(topk_edges) if topk_edges else 1.0
        max_robust_score = max(robust_scores) if robust_scores else 1.0
        
        norm_top1 = normalize(top1_count, 0, max_top1_14)
        norm_stability = stability  # Уже 0-1
        norm_confidence_weighted = normalize(confidence_weighted_edge, 0, max_confidence_weighted_edge)
        norm_median_edge = normalize(median_edge_topk, 0, max_median_edge)
        norm_robust_score = normalize(median_robust_score, -1.0, max_robust_score) if robust_scores else 0.0
        
        # Если есть robust_score, используем его с большим весом
        if robust_scores:
            expansion_score = (
                0.30 * norm_top1 +
                0.20 * norm_stability +
                0.30 * norm_robust_score +  # Увеличиваем вес robust_score
                0.10 * norm_confidence_weighted +
                0.10 * norm_median_edge
            )
        else:
            # Fallback на старую формулу
            expansion_score = (
                0.40 * norm_top1 +
                0.25 * norm_stability +
                0.25 * norm_confidence_weighted +
                0.10 * norm_median_edge
            )
        
        # Определяем основную причину блокировки
        main_reason = max(reasons_count.items(), key=lambda x: x[1])[0] if reasons_count else "UNKNOWN"
        
        # Генерируем action suggestion
        action_suggestion = _get_action_suggestion(main_reason, chain)
        
        # Top 3 candidate pools
        top_pools = sorted(
            chain_untradeable,
            key=lambda x: x.get('expected_edge', 0.0),
            reverse=True
        )[:3]
        top_candidate_pools = [
            {
                'pair': r.get('pair', ''),
                'pool_id': r.get('pool_id', ''),
                'expected_edge': r.get('expected_edge', 0.0),
                'expected_net_pnl': r.get('expected_net_pnl', 0.0),
                'confidence': r.get('confidence', 0.0),
                'rank_global': r.get('rank_global', 0)
            }
            for r in top_pools
        ]
        
        recommendation = ExpansionRecommendation(
            chain=chain,
            expansion_score=expansion_score,
            main_reason_blocker=main_reason,
            action_suggestion=action_suggestion,
            top_candidate_pools=top_candidate_pools,
            metrics={
                'top1_count': top1_count,
                'top5_count': top5_count,
                'median_edge_topk': median_edge_topk,
                'confidence_weighted_edge': confidence_weighted_edge,
                'stability': stability,
                'median_confidence': median_confidence,
                'reason_breakdown': dict(reasons_count)
            }
        )
        recommendations.append(recommendation)
    
    # Сортируем по expansion_score
    recommendations.sort(key=lambda x: x.expansion_score, reverse=True)
    
    return recommendations


def _get_action_suggestion(reason: str, chain: str) -> str:
    """Генерировать предложение по действию на основе причины блокировки"""
    suggestions = {
        "NOT_ENABLED_CHAIN": f"Enable {chain} in config and add RPC + gas model",
        "NO_CAPITAL_ON_CHAIN": f"Move/bridge capital to {chain}",
        "NO_HEDGE_INSTRUMENT": f"Add/verify hedge venue instruments mapping for {chain}",
        "NO_LP_POOL_ACCESS": f"Verify LP pool access for {chain}",
        "BRIDGE_NOT_SUPPORTED": f"Implement bridge support for {chain}",
        "VENUE_DISABLED": f"Enable venue for {chain} in config"
    }
    return suggestions.get(reason, f"Investigate {reason} for {chain}")


def write_expansion_recommendations(
    recommendations: List[ExpansionRecommendation],
    summary_summary: Dict[str, Any],
    output_dir: str = "research/reports"
):
    """
    Записать рекомендации по расширению в Markdown и JSON.
    
    Args:
        recommendations: Список рекомендаций
        summary_summary: Summary для добавления секции в untradeable_summary.md
        output_dir: Директория для сохранения
    """
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    
    # Отдельный файл для рекомендаций
    md_path = output_path / "expansion_recommendations.md"
    with open(md_path, 'w', encoding='utf-8') as f:
        f.write("# Expansion Recommendations\n\n")
        f.write(f"**Generated:** {datetime.now(timezone.utc).isoformat()}\n\n")
        f.write("Рекомендации по расширению инфраструктуры для максимизации прибыли.\n\n")
        
        if not recommendations:
            f.write("**Нет рекомендаций:** Недостаточно данных или все цепи уже включены.\n")
        else:
            f.write("## Top Expansion Candidates\n\n")
            for i, rec in enumerate(recommendations[:10], 1):
                f.write(f"### {i}. {rec.chain} (Score: {rec.expansion_score:.4f})\n\n")
                f.write(f"- **Main blocker:** {rec.main_reason_blocker}\n")
                f.write(f"- **Action:** {rec.action_suggestion}\n")
                f.write(f"- **Top-1 days (14d):** {rec.metrics['top1_count']}\n")
                f.write(f"- **Top-5 runs (30d):** {rec.metrics['top5_count']}\n")
                f.write(f"- **Stability:** {rec.metrics['stability']:.2%}\n")
                f.write(f"- **Median edge (top-5):** {rec.metrics['median_edge_topk']:.4f}\n")
                f.write(f"- **Confidence-weighted edge:** {rec.metrics['confidence_weighted_edge']:.4f}\n")
                f.write(f"- **Median confidence:** {rec.metrics['median_confidence']:.2f}\n\n")
                f.write("**Top 3 candidate pools:**\n\n")
                f.write("| Pair | Pool ID | Expected Edge | Expected Net PnL | Confidence |\n")
                f.write("|------|---------|---------------|------------------|------------|\n")
                for pool in rec.top_candidate_pools:
                    f.write(
                        f"| {pool['pair']} | {pool['pool_id'][:16]}... | "
                        f"{pool['expected_edge']:.4f} | ${pool['expected_net_pnl']:.2f} | "
                        f"{pool['confidence']:.2f} |\n"
                    )
                f.write("\n")
    
    # JSON файл
    json_path = output_path / "expansion_recommendations.json"
    recommendations_data = [
        {
            'chain': rec.chain,
            'expansion_score': rec.expansion_score,
            'main_reason_blocker': rec.main_reason_blocker,
            'action_suggestion': rec.action_suggestion,
            'top_candidate_pools': rec.top_candidate_pools,
            'metrics': rec.metrics
        }
        for rec in recommendations
    ]
    with open(json_path, 'w', encoding='utf-8') as f:
        json.dump(recommendations_data, f, indent=2, ensure_ascii=False)
    
    logger.info(f"[ExpansionRecommender] Рекомендации сохранены: {md_path}, {json_path}")
    
    # Добавляем секцию в untradeable_summary.md
    summary_md_path = output_path / "untradeable_summary.md"
    if summary_md_path.exists():
        with open(summary_md_path, 'a', encoding='utf-8') as f:
            f.write("\n## Recommended Expansions (Top 3)\n\n")
            if recommendations:
                for i, rec in enumerate(recommendations[:3], 1):
                    f.write(f"{i}. **{rec.chain}** (Score: {rec.expansion_score:.4f})\n")
                    f.write(f"   - Blocker: {rec.main_reason_blocker}\n")
                    f.write(f"   - Action: {rec.action_suggestion}\n")
                    f.write(f"   - Top-1 days: {rec.metrics['top1_count']}, Top-5 runs: {rec.metrics['top5_count']}\n\n")
            else:
                f.write("Нет рекомендаций (недостаточно данных).\n\n")


if __name__ == "__main__":
    from discovery_summary import load_discovery_records
    import argparse
    
    parser = argparse.ArgumentParser(description="Generate expansion recommendations")
    parser.add_argument("--days", type=int, default=30, help="Number of days to analyze")
    parser.add_argument("--log-path", type=str, default="research/discovery_log.jsonl", help="Path to discovery log")
    parser.add_argument("--output-dir", type=str, default="research/reports", help="Output directory")
    parser.add_argument("--enabled-chains", type=str, nargs='+', default=["BSC"], help="List of enabled chains")
    
    args = parser.parse_args()
    
    # Настройка логирования
    logging.basicConfig(level=logging.INFO)
    
    # Загружаем записи
    records = load_discovery_records(args.log_path, last_days=args.days)
    
    # Вычисляем рекомендации
    recommendations = compute_expansion_scores(records, lookback_days=args.days, enabled_chains=args.enabled_chains)
    
    # Записываем рекомендации
    write_expansion_recommendations(recommendations, {}, output_dir=args.output_dir)
    
    print(f"✅ Expansion recommendations generated for {args.days} days")
    print(f"   Found {len(recommendations)} expansion candidates")


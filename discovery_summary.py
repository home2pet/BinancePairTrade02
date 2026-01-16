"""
Discovery Summary: Генератор отчетов по неторгуемым возможностям

Анализирует discovery log и генерирует summary отчеты с метриками и трендами.
"""

import json
import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Dict, Any, Optional

logger = logging.getLogger("discovery_summary")


def load_discovery_records(jsonl_path: str, last_days: int = 7) -> List[Dict[str, Any]]:
    """
    Загрузить записи из JSONL лога за последние N дней.
    
    Args:
        jsonl_path: Путь к JSONL файлу
        last_days: Количество дней для выборки
    
    Returns:
        Список записей (dict)
    """
    records = []
    jsonl_file = Path(jsonl_path)
    
    if not jsonl_file.exists():
        logger.warning(f"[DiscoverySummary] Файл {jsonl_path} не найден")
        return records
    
    cutoff_time = datetime.now(timezone.utc) - timedelta(days=last_days)
    
    try:
        with open(jsonl_file, 'r', encoding='utf-8') as f:
            for line_num, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                
                try:
                    record = json.loads(line)
                    # Парсим timestamp
                    timestamp_str = record.get('timestamp_utc', '')
                    if timestamp_str:
                        record_time = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
                        if record_time >= cutoff_time:
                            records.append(record)
                except json.JSONDecodeError as e:
                    logger.warning(f"[DiscoverySummary] Ошибка парсинга строки {line_num}: {e}")
                    continue
                except Exception as e:
                    logger.warning(f"[DiscoverySummary] Ошибка обработки записи {line_num}: {e}")
                    continue
    except Exception as e:
        logger.error(f"[DiscoverySummary] Ошибка чтения файла {jsonl_path}: {e}")
    
    logger.info(f"[DiscoverySummary] Загружено {len(records)} записей за последние {last_days} дней")
    return records


def generate_summary(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Генерировать summary отчет из записей.
    
    Args:
        records: Список записей из discovery log
    
    Returns:
        Словарь с метриками:
        - top_10_untradeable: Топ-10 неторгуемых возможностей
        - chains_ranked_by_top5: Цепи, ранжированные по частоте появления в global top-5
        - pairs_ranked_by_edge: Пары, ранжированные по median expected_edge (неторгуемые)
        - untradeable_reasons_breakdown: Распределение причин неторгуемости
        - trend_top1_per_day: Тренд: количество неторгуемых top-1 в день за 14 дней
    """
    if not records:
        return {
            'top_10_untradeable': [],
            'chains_ranked_by_top5': [],
            'pairs_ranked_by_edge': [],
            'untradeable_reasons_breakdown': {},
            'trend_top1_per_day': []
        }
    
    # Фильтруем неторгуемые записи
    untradeable_records = [r for r in records if not r.get('tradeable', True)]
    
    # 1. Top 10 неторгуемых возможностей по robust_score (если доступен) или expected_edge
    def sort_key(record):
        robust_score = record.get('robust_score')
        if robust_score is not None:
            return robust_score
        return record.get('expected_edge', 0.0)
    
    untradeable_sorted = sorted(
        untradeable_records,
        key=sort_key,
        reverse=True
    )[:10]
    
    top_10_untradeable = [
        {
            'chain': r.get('chain', ''),
            'pair': r.get('pair', ''),
            'pool_id': r.get('pool_id', ''),
            'expected_edge': r.get('expected_edge', 0.0),
            'expected_net_pnl': r.get('expected_net_pnl', 0.0),
            'edge_score_norm': r.get('edge_score_norm', 0.0),
            'confidence': r.get('confidence', 0.0),
            'untradeable_reason': r.get('untradeable_reason', ''),
            'rank_global': r.get('rank_global', 0),
            'timestamp_utc': r.get('timestamp_utc', ''),
            'robust_score': r.get('robust_score'),  # Добавляем robust_score если доступен
            'stability_score': r.get('stability_score'),
            'windows_count': r.get('windows_count')
        }
        for r in untradeable_sorted
    ]
    
    # 2. Цепи, ранжированные по частоте появления в global top-5
    top5_by_chain = defaultdict(int)
    for record in records:
        rank = record.get('rank_global', 0)
        if 1 <= rank <= 5:
            chain = record.get('chain', '')
            top5_by_chain[chain] += 1
    
    chains_ranked_by_top5 = sorted(
        top5_by_chain.items(),
        key=lambda x: x[1],
        reverse=True
    )
    
    # 3. Пары, ранжированные по median expected_edge (только неторгуемые)
    pair_edges = defaultdict(list)
    for record in untradeable_records:
        pair = record.get('pair', '')
        edge = record.get('expected_edge', 0.0)
        if pair and edge != 0.0:
            pair_edges[pair].append(edge)
    
    pair_medians = [
        {
            'pair': pair,
            'median_edge': sorted(edges)[len(edges) // 2] if edges else 0.0,
            'count': len(edges),
            'mean_edge': sum(edges) / len(edges) if edges else 0.0
        }
        for pair, edges in pair_edges.items()
    ]
    pairs_ranked_by_edge = sorted(
        pair_medians,
        key=lambda x: x['median_edge'],
        reverse=True
    )
    
    # 4. Распределение причин неторгуемости
    reasons_count = defaultdict(int)
    for record in untradeable_records:
        reason = record.get('untradeable_reason', 'UNKNOWN')
        reasons_count[reason] += 1
    
    untradeable_reasons_breakdown = dict(reasons_count)
    
    # 5. Тренд: количество неторгуемых top-1 в день за последние 14 дней
    top1_by_day = defaultdict(int)
    for record in untradeable_records:
        if record.get('rank_global', 0) == 1:
            timestamp_str = record.get('timestamp_utc', '')
            if timestamp_str:
                try:
                    record_time = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
                    day_key = record_time.date().isoformat()
                    top1_by_day[day_key] += 1
                except:
                    continue
    
    # Заполняем все дни за последние 14 дней
    trend_top1_per_day = []
    for i in range(14):
        day = (datetime.now(timezone.utc) - timedelta(days=13-i)).date()
        day_key = day.isoformat()
        trend_top1_per_day.append({
            'date': day_key,
            'count': top1_by_day.get(day_key, 0)
        })
    
    return {
        'top_10_untradeable': top_10_untradeable,
        'chains_ranked_by_top5': [{'chain': c[0], 'count': c[1]} for c in chains_ranked_by_top5],
        'pairs_ranked_by_edge': pairs_ranked_by_edge,
        'untradeable_reasons_breakdown': untradeable_reasons_breakdown,
        'trend_top1_per_day': trend_top1_per_day,
        'total_records': len(records),
        'untradeable_count': len(untradeable_records),
        'tradeable_count': len(records) - len(untradeable_records)
    }


def write_summary_reports(summary: Dict[str, Any], output_dir: str = "research/reports"):
    """
    Записать summary отчеты в Markdown и JSON.
    
    Args:
        summary: Результат generate_summary()
        output_dir: Директория для сохранения отчетов
    """
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    
    # Markdown отчет
    md_path = output_path / "untradeable_summary.md"
    with open(md_path, 'w', encoding='utf-8') as f:
        f.write("# Untradeable Opportunities Summary\n\n")
        f.write(f"**Generated:** {datetime.now(timezone.utc).isoformat()}\n\n")
        f.write(f"**Total records:** {summary['total_records']}\n")
        f.write(f"**Untradeable:** {summary['untradeable_count']}\n")
        f.write(f"**Tradeable:** {summary['tradeable_count']}\n\n")
        
        # Top 10 untradeable
        f.write("## Top 10 Untradeable Opportunities\n\n")
        f.write("| Rank | Chain | Pair | Pool ID | Expected Edge | Robust Score | Stability | Windows | Expected Net PnL | Reason |\n")
        f.write("|------|-------|------|---------|---------------|--------------|-----------|---------|------------------|--------|\n")
        for i, opp in enumerate(summary['top_10_untradeable'], 1):
            robust_score = opp.get('robust_score', 'N/A')
            robust_str = f"{robust_score:.4f}" if isinstance(robust_score, (int, float)) else str(robust_score)
            stability = opp.get('stability_score', 'N/A')
            stability_str = f"{stability:.2%}" if isinstance(stability, (int, float)) else str(stability)
            windows = opp.get('windows_count', 'N/A')
            f.write(
                f"| {i} | {opp['chain']} | {opp['pair']} | {opp['pool_id'][:16]}... | "
                f"{opp['expected_edge']:.4f} | {robust_str} | {stability_str} | {windows} | "
                f"${opp['expected_net_pnl']:.2f} | {opp['untradeable_reason']} |\n"
            )
        f.write("\n")
        
        # Chains ranked
        f.write("## Chains Ranked by Frequency in Global Top-5\n\n")
        f.write("| Chain | Top-5 Appearances |\n")
        f.write("|-------|-------------------|\n")
        for chain_data in summary['chains_ranked_by_top5']:
            f.write(f"| {chain_data['chain']} | {chain_data['count']} |\n")
        f.write("\n")
        
        # Pairs ranked
        f.write("## Pairs Ranked by Median Expected Edge (Untradeable Only)\n\n")
        f.write("| Pair | Median Edge | Mean Edge | Count |\n")
        f.write("|------|-------------|-----------|-------|\n")
        for pair_data in summary['pairs_ranked_by_edge'][:20]:
            f.write(
                f"| {pair_data['pair']} | {pair_data['median_edge']:.4f} | "
                f"{pair_data['mean_edge']:.4f} | {pair_data['count']} |\n"
            )
        f.write("\n")
        
        # Reasons breakdown
        f.write("## Untradeable Reasons Breakdown\n\n")
        f.write("| Reason | Count |\n")
        f.write("|--------|-------|\n")
        for reason, count in sorted(summary['untradeable_reasons_breakdown'].items(), key=lambda x: x[1], reverse=True):
            f.write(f"| {reason} | {count} |\n")
        f.write("\n")
        
        # Trend
        f.write("## Trend: Untradeable Top-1 Count per Day (Last 14 Days)\n\n")
        f.write("| Date | Count |\n")
        f.write("|------|-------|\n")
        for day_data in summary['trend_top1_per_day']:
            f.write(f"| {day_data['date']} | {day_data['count']} |\n")
        f.write("\n")
    
    # JSON отчет
    json_path = output_path / "untradeable_summary.json"
    with open(json_path, 'w', encoding='utf-8') as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)
    
    logger.info(f"[DiscoverySummary] Отчеты сохранены: {md_path}, {json_path}")


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Generate discovery summary report")
    parser.add_argument("--days", type=int, default=7, help="Number of days to analyze")
    parser.add_argument("--log-path", type=str, default="research/discovery_log.jsonl", help="Path to discovery log")
    parser.add_argument("--output-dir", type=str, default="research/reports", help="Output directory")
    
    args = parser.parse_args()
    
    # Настройка логирования
    logging.basicConfig(level=logging.INFO)
    
    # Загружаем записи
    records = load_discovery_records(args.log_path, last_days=args.days)
    
    # Генерируем summary
    summary = generate_summary(records)
    
    # Записываем отчеты
    write_summary_reports(summary, output_dir=args.output_dir)
    
    print(f"✅ Summary report generated for {args.days} days")
    print(f"   Total records: {summary['total_records']}")
    print(f"   Untradeable: {summary['untradeable_count']}")
    print(f"   Tradeable: {summary['tradeable_count']}")


#!/usr/bin/env python3
"""
Debug Discovery Script: Тестирование discovery orchestration
"""
import sys
import json
import logging
from pathlib import Path
from datetime import datetime, timezone

# Добавляем корень проекта в path
sys.path.insert(0, str(Path(__file__).parent.parent))

from config import CONFIG, get_research_dir
from universe.discovery.pancakeswap_v3_discovery import PancakeV3PoolDiscovery
from universe.discovery.cache import DiscoveryCache

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("debug_discovery")


def main():
    """Запуск discovery и вывод результатов"""
    print("=" * 80)
    print("DEBUG DISCOVERY: Тестирование discovery orchestration")
    print("=" * 80)
    print()
    
    universe_config = CONFIG.get("universe", {})
    
    # Инициализация cache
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
    
    # Запускаем discovery
    try:
        pools, meta, source = discovery.discover_pools()
        
        print(f"✅ Discovery завершен:")
        print(f"   Source: {source}")
        print(f"   Pools found: {len(pools)}")
        print()
        
        if pools:
            print("Top 10 pools:")
            print("-" * 80)
            for i, pool in enumerate(pools[:10], 1):
                print(
                    f"{i:2d}. {pool.token0_symbol}/{pool.token1_symbol} "
                    f"(fee={pool.fee_tier}, TVL=${pool.tvl_usd:,.0f}, "
                    f"vol24h=${pool.volume_24h_usd or 0:,.0f if pool.volume_24h_usd else 'N/A'})"
                )
                print(f"     Address: {pool.pool_address}")
            print()
        
        # Сохраняем discovery report
        report = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": source,
            "pools_count": len(pools),
            "meta": meta,
            "top_pools": [
                {
                    "pool_address": p.pool_address,
                    "symbol_pair": f"{p.token0_symbol}/{p.token1_symbol}",
                    "fee_tier": p.fee_tier,
                    "tvl_usd": p.tvl_usd,
                    "volume_24h_usd": p.volume_24h_usd,
                    "fees_24h_usd": p.fees_24h_usd
                }
                for p in pools[:20]
            ]
        }
        
        report_file = get_research_dir() / "reports" / f"debug_discovery_{int(datetime.now(timezone.utc).timestamp())}.json"
        report_file.parent.mkdir(parents=True, exist_ok=True)
        with open(report_file, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False, default=str)
        
        print(f"✅ Discovery report сохранен: {report_file}")
        print()
        
        if source == "none" or len(pools) == 0:
            print("⚠️  WARNING: Discovery не вернул пулов!")
            print(f"   Meta: {json.dumps(meta, indent=2, default=str)}")
            return 1
        else:
            print("✅ Discovery успешен!")
            return 0
            
    except Exception as e:
        print(f"❌ Ошибка discovery: {e}")
        import traceback
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(main())


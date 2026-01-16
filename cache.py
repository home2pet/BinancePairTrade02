"""
Discovery Cache: Stale-while-revalidate кэширование для pool discovery
"""
import json
import logging
import time
import os
from pathlib import Path
from typing import Optional, Tuple, Dict, Any, List
from datetime import datetime, timezone

logger = logging.getLogger("universe_discovery_cache")


class DiscoveryCache:
    """Кэш для результатов discovery с поддержкой stale-while-revalidate"""
    
    def __init__(
        self,
        cache_dir: Path,
        source: str,
        chain: str,
        ttl_sec: int = 21600,  # 6h: fresh
        max_stale_sec: int = 172800  # 48h: usable if endpoint down
    ):
        """
        Args:
            cache_dir: Директория для кэша
            source: Источник discovery (pancakeswap_v3)
            chain: Цепь (BSC)
            ttl_sec: Время жизни кэша (fresh)
            max_stale_sec: Максимальное время использования stale кэша
        """
        self.cache_dir = Path(cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.cache_path = self.cache_dir / f"{source}_{chain}.json"
        self.ttl_sec = ttl_sec
        self.max_stale_sec = max_stale_sec
    
    def put(self, pools: List[Dict[str, Any]], source: str, meta: Dict[str, Any]) -> bool:
        """
        Сохранить pools в кэш с метаданными
        
        Args:
            pools: Список пулов (PoolInfo как dict)
            source: Источник (subgraph/rpc/seed/cache)
            meta: Метаданные (errors, counts, etc)
        
        Returns:
            True если успешно
        """
        try:
            cache_data = {
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "timestamp": time.time(),
                "source": source,
                "meta": meta,
                "pools": pools
            }
            
            # Атомарная запись через tmp файл
            tmp_path = self.cache_path.with_suffix('.tmp')
            with open(tmp_path, 'w', encoding='utf-8') as f:
                json.dump(cache_data, f, indent=2, ensure_ascii=False, default=str)
            
            # Атомарный rename
            tmp_path.replace(self.cache_path)
            
            logger.info(f"[DiscoveryCache] Кэш записан: {self.cache_path} (source={source}, pools={len(pools)})")
            return True
            
        except Exception as e:
            logger.error(f"[DiscoveryCache] Ошибка записи кэша: {e}", exc_info=True)
            # Удаляем tmp файл если остался
            tmp_path = self.cache_path.with_suffix('.tmp')
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except:
                    pass
            return False
    
    def get_fresh(self, ttl_sec: Optional[int] = None) -> Optional[Tuple[List[Dict[str, Any]], Dict[str, Any]]]:
        """
        Получить свежий кэш (в пределах TTL)
        
        Args:
            ttl_sec: TTL для проверки (если None, используется self.ttl_sec)
        
        Returns:
            (pools, meta) или None если кэш отсутствует/устарел
        """
        result = self._read_cache()
        if result is None:
            return None
        
        cache_data, age_sec = result
        ttl = ttl_sec if ttl_sec is not None else self.ttl_sec
        
        if age_sec <= ttl:
            pools = cache_data.get("pools", [])
            meta = cache_data.get("meta", {})
            logger.info(f"[DiscoveryCache] Fresh cache: {len(pools)} pools, age={age_sec:.0f}s")
            return pools, meta
        
        return None
    
    def get_stale(self, max_stale_sec: Optional[int] = None) -> Optional[Tuple[List[Dict[str, Any]], Dict[str, Any]]]:
        """
        Получить stale кэш (в пределах max_stale)
        
        Args:
            max_stale_sec: Максимальный возраст stale (если None, используется self.max_stale_sec)
        
        Returns:
            (pools, meta) или None если кэш отсутствует/слишком старый
        """
        result = self._read_cache()
        if result is None:
            return None
        
        cache_data, age_sec = result
        max_stale = max_stale_sec if max_stale_sec is not None else self.max_stale_sec
        
        if age_sec <= max_stale:
            pools = cache_data.get("pools", [])
            meta = cache_data.get("meta", {})
            meta["stale_used"] = True
            meta["cache_age_sec"] = age_sec
            logger.info(f"[DiscoveryCache] Stale cache: {len(pools)} pools, age={age_sec:.0f}s")
            return pools, meta
        
        return None
    
    def _read_cache(self) -> Optional[Tuple[Dict[str, Any], float]]:
        """
        Внутренний метод чтения кэша
        
        Returns:
            (cache_data, age_sec) или None
        """
        if not self.cache_path.exists():
            logger.debug(f"[DiscoveryCache] Кэш отсутствует: {self.cache_path}")
            return None
        
        try:
            with open(self.cache_path, 'r', encoding='utf-8') as f:
                cache_data = json.load(f)
            
            timestamp = cache_data.get("timestamp", 0)
            age_sec = time.time() - timestamp
            
            logger.debug(f"[DiscoveryCache] Кэш прочитан: age={age_sec:.0f}s")
            return cache_data, age_sec
            
        except Exception as e:
            logger.warning(f"[DiscoveryCache] Ошибка чтения кэша: {e}")
            return None
    
    def has_any_cache(self) -> bool:
        """Проверить наличие любого кэша (даже expired)"""
        return self.cache_path.exists()
    
    def get_cache_status(self) -> Optional[str]:
        """
        Получить статус кэша
        
        Returns:
            "FRESH", "STALE", "EXPIRED" или None если нет кэша
        """
        result = self._read_cache()
        if result is None:
            return None
        
        cache_data, age_sec = result
        
        if age_sec <= self.ttl_sec:
            return "FRESH"
        elif age_sec <= self.max_stale_sec:
            return "STALE"
        else:
            return "EXPIRED"


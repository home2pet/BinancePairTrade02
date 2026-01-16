"""
Tradeable Universe Builder: Построение списка доступных для торговли пулов

Пул доступен ТОЛЬКО если:
- Токен существует на LP платформе И на hedge платформе
- LP и hedge на одной цепи (или есть cross-chain логика)
- Удовлетворяются требования по ликвидности, объему, fees/funding
"""

import logging
from dataclasses import dataclass
from typing import List, Dict, Any, Optional, Set
from enum import Enum

logger = logging.getLogger("universe_builder")


class Chain(Enum):
    """Поддерживаемые блокчейны"""
    BSC = "bsc"
    ARBITRUM = "arbitrum"
    OPTIMISM = "optimism"
    ETHEREUM = "ethereum"


@dataclass
class InstrumentRegistry:
    """Реестр инструментов для торговли"""
    chain: Chain
    lp_pools: Dict[str, Dict[str, Any]]  # pool_address -> pool_info
    hedge_instruments: Set[str]  # Символы на hedge платформе (Hyperliquid)
    
    def has_hedge_instrument(self, token_symbol: str) -> bool:
        """Проверить наличие инструмента на hedge платформе"""
        return token_symbol.upper() in {s.upper() for s in self.hedge_instruments}
    
    def get_lp_pool(self, pool_address: str) -> Optional[Dict[str, Any]]:
        """Получить информацию о LP пуле"""
        return self.lp_pools.get(pool_address)


@dataclass
class Candidate:
    """Кандидат для торговли (LP + Hedge комбинация)"""
    chain: Chain
    pool_address: str
    token0_symbol: str
    token1_symbol: str
    hedge_instrument: str  # Символ на hedge платформе
    base_token_symbol: str  # Токен, который хеджируем (обычно token0)
    
    # Метрики ликвидности
    lp_tvl_usd: float
    lp_volume_24h_usd: float
    lp_fee_rate: float  # Fee rate LP пула (0.0005 = 0.05%)
    
    # Метрики hedge
    hedge_volume_24h_usd: float
    hedge_funding_rate: float  # Текущий funding rate
    
    # Gas метрики
    estimated_gas_cost_usd: float
    
    # Eligibility flags
    is_eligible: bool = False
    eligibility_reasons: List[str] = None
    
    def __post_init__(self):
        if self.eligibility_reasons is None:
            self.eligibility_reasons = []


class TradeableUniverseBuilder:
    """
    Построитель списка доступных для торговли пулов.
    
    Фильтрует пулы по:
    - Наличию hedge инструмента
    - Минимальной ликвидности
    - Минимальному объему
    - Доступности на одной цепи
    """
    
    def __init__(
        self,
        min_lp_tvl_usd: float = 100_000,  # Минимальный TVL
        min_lp_volume_24h_usd: float = 50_000,  # Минимальный объем
        min_hedge_volume_24h_usd: float = 100_000,  # Минимальный объем на hedge
        max_funding_rate: float = 0.01,  # Максимальный funding rate (1% в день)
        min_lp_fee_rate: float = 0.0001,  # Минимальный fee rate (0.01%)
        max_gas_cost_usd: float = 10.0  # Максимальная стоимость gas
    ):
        self.min_lp_tvl_usd = min_lp_tvl_usd
        self.min_lp_volume_24h_usd = min_lp_volume_24h_usd
        self.min_hedge_volume_24h_usd = min_hedge_volume_24h_usd
        self.max_funding_rate = max_funding_rate
        self.min_lp_fee_rate = min_lp_fee_rate
        self.max_gas_cost_usd = max_gas_cost_usd
        
        # Реестры по цепям
        self.registries: Dict[Chain, InstrumentRegistry] = {}
    
    def register_chain(
        self,
        chain: Chain,
        lp_pools: Dict[str, Dict[str, Any]],
        hedge_instruments: Set[str]
    ):
        """Зарегистрировать цепь с пулами и hedge инструментами"""
        registry = InstrumentRegistry(
            chain=chain,
            lp_pools=lp_pools,
            hedge_instruments=hedge_instruments
        )
        self.registries[chain] = registry
        logger.info(f"[UniverseBuilder] Зарегистрирована цепь {chain.value}: {len(lp_pools)} LP пулов, {len(hedge_instruments)} hedge инструментов")
    
    def build_from_discovery(self, discovery_results: List[Any], hedge_instruments: Optional[Set[str]] = None):
        """
        Построить universe из результатов discovery
        
        Args:
            discovery_results: Список PoolInfo из discovery модуля
            hedge_instruments: Множество hedge инструментов (символы на Hyperliquid)
        """
        if not discovery_results:
            logger.warning("[UniverseBuilder] Discovery results пуст, universe не будет построен")
            return
        
        # Группируем по цепям
        pools_by_chain: Dict[str, Dict[str, Dict[str, Any]]] = {}
        
        for pool_info in discovery_results:
            chain_value = pool_info.chain.upper()
            
            if chain_value not in pools_by_chain:
                pools_by_chain[chain_value] = {}
            
            # Формируем pool_info для registry
            pool_data = {
                'token0_symbol': pool_info.token0_symbol,
                'token1_symbol': pool_info.token1_symbol,
                'token0_address': pool_info.token0_address,
                'token1_address': pool_info.token1_address,
                'token0_decimals': pool_info.token0_decimals,
                'token1_decimals': pool_info.token1_decimals,
                'fee_tier': pool_info.fee_tier,
                'fee_rate': pool_info.fee_tier / 1_000_000,  # Конвертируем fee_tier в rate (500 = 0.05%)
                'tvl_usd': pool_info.tvl_usd,
                'volume_24h_usd': pool_info.volume_24h_usd,
                'fees_24h_usd': pool_info.fees_24h_usd,
                'base_token_symbol': pool_info.token0_symbol,  # По умолчанию token0
                'hedge_volume_24h_usd': 0.0,  # Будет заполнено позже если доступно (0 = пропустить проверку)
                'hedge_funding_rate': 0.0,
                'estimated_gas_cost_usd': 5.0
            }
            
            pools_by_chain[chain_value][pool_info.pool_address] = pool_data
        
        # Регистрируем каждую цепь
        if hedge_instruments is None:
            hedge_instruments = set()  # Будет заполнено позже
        
        for chain_value, pools_dict in pools_by_chain.items():
            try:
                chain_enum = Chain[chain_value]
                self.register_chain(
                    chain=chain_enum,
                    lp_pools=pools_dict,
                    hedge_instruments=hedge_instruments
                )
            except KeyError:
                logger.warning(f"[UniverseBuilder] Неизвестная цепь {chain_value}, пропускаем")
                continue
        
        logger.info(
            f"[UniverseBuilder] Universe построен из discovery: "
            f"{sum(len(pools) for pools in pools_by_chain.values())} пулов "
            f"на {len(pools_by_chain)} цепях"
        )
    
    def build_universe(self, chain: Optional[Chain] = None) -> List[Candidate]:
        """
        Построить список кандидатов для торговли.
        
        Args:
            chain: Если указана, фильтровать по цепи. Иначе все цепи.
        
        Returns:
            Список валидных кандидатов
        """
        candidates = []
        chains_to_check = [chain] if chain else list(self.registries.keys())
        
        for chain in chains_to_check:
            if chain not in self.registries:
                continue
            
            registry = self.registries[chain]
            candidates.extend(self._build_candidates_for_chain(chain, registry))
        
        # Фильтруем по eligibility
        eligible = [c for c in candidates if c.is_eligible]
        
        logger.info(f"[UniverseBuilder] Построен universe: {len(eligible)}/{len(candidates)} eligible кандидатов")
        return eligible
    
    def _build_candidates_for_chain(self, chain: Chain, registry: InstrumentRegistry) -> List[Candidate]:
        """Построить кандидатов для конкретной цепи"""
        candidates = []
        
        for pool_address, pool_info in registry.lp_pools.items():
            # Извлекаем информацию о пуле
            token0_symbol = pool_info.get('token0_symbol', '').upper()
            token1_symbol = pool_info.get('token1_symbol', '').upper()
            base_token_symbol = pool_info.get('base_token_symbol', token0_symbol).upper()
            
            # Проверяем наличие hedge инструмента для base token
            if not registry.has_hedge_instrument(base_token_symbol):
                continue  # Пропускаем если нет hedge инструмента
            
            # Создаем кандидата
            candidate = Candidate(
                chain=chain,
                pool_address=pool_address,
                token0_symbol=token0_symbol,
                token1_symbol=token1_symbol,
                hedge_instrument=base_token_symbol,
                base_token_symbol=base_token_symbol,
                lp_tvl_usd=pool_info.get('tvl_usd', 0.0),
                lp_volume_24h_usd=pool_info.get('volume_24h_usd', 0.0),
                lp_fee_rate=pool_info.get('fee_rate', 0.0),
                hedge_volume_24h_usd=pool_info.get('hedge_volume_24h_usd', 0.0),
                hedge_funding_rate=pool_info.get('hedge_funding_rate', 0.0),
                estimated_gas_cost_usd=pool_info.get('estimated_gas_cost_usd', 0.0)
            )
            
            # Проверяем eligibility
            self._check_eligibility(candidate)
            candidates.append(candidate)
        
        return candidates
    
    def _check_eligibility(self, candidate: Candidate):
        """Проверить eligibility кандидата"""
        reasons = []
        
        # 1. Проверка TVL
        if candidate.lp_tvl_usd < self.min_lp_tvl_usd:
            reasons.append(f"TVL слишком низкий: ${candidate.lp_tvl_usd:.0f} < ${self.min_lp_tvl_usd:.0f}")
        
        # 2. Проверка объема LP
        if candidate.lp_volume_24h_usd < self.min_lp_volume_24h_usd:
            reasons.append(f"LP объем слишком низкий: ${candidate.lp_volume_24h_usd:.0f} < ${self.min_lp_volume_24h_usd:.0f}")
        
        # 3. Проверка объема hedge (пропускаем если hedge_volume_24h_usd = 0, т.к. это может быть заполнено позже)
        if candidate.hedge_volume_24h_usd > 0 and candidate.hedge_volume_24h_usd < self.min_hedge_volume_24h_usd:
            reasons.append(f"Hedge объем слишком низкий: ${candidate.hedge_volume_24h_usd:.0f} < ${self.min_hedge_volume_24h_usd:.0f}")
        
        # 4. Проверка funding rate
        if abs(candidate.hedge_funding_rate) > self.max_funding_rate:
            reasons.append(f"Funding rate слишком высокий: {candidate.hedge_funding_rate:.4f} > {self.max_funding_rate:.4f}")
        
        # 5. Проверка fee rate
        if candidate.lp_fee_rate < self.min_lp_fee_rate:
            reasons.append(f"LP fee rate слишком низкий: {candidate.lp_fee_rate:.6f} < {self.min_lp_fee_rate:.6f}")
        
        # 6. Проверка gas cost
        if candidate.estimated_gas_cost_usd > self.max_gas_cost_usd:
            reasons.append(f"Gas cost слишком высокий: ${candidate.estimated_gas_cost_usd:.2f} > ${self.max_gas_cost_usd:.2f}")
        
        candidate.eligibility_reasons = reasons
        candidate.is_eligible = len(reasons) == 0
    
    def get_candidate(self, chain: Chain, pool_address: str) -> Optional[Candidate]:
        """Получить кандидата по цепи и адресу пула"""
        universe = self.build_universe(chain=chain)
        for candidate in universe:
            if candidate.pool_address == pool_address:
                return candidate
        return None



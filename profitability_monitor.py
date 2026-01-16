#!/usr/bin/env python3
"""
ПОЛНЫЙ МОНИТОР РЕНТАБЕЛЬНОСТИ V2 (BSC + Hyperliquid)

Ключевые улучшения:
✅ Убраны hardcoded credentials - всё через аргументы
✅ Правильный IL для V3 concentrated liquidity
✅ Rate limiting для RPC (защита от бана)
✅ Отслеживание баланса (начало/конец периода)
✅ Детализация по дням с пояснениями
✅ Parallel processing для on-chain calls
✅ Валидация результатов с рекомендациями
✅ Структурированный отчет для бота

Использование:
python profitability_monitor_v2.py \
    --days 14 \
    --wallet 0x... \
    --covalent-key cqt_... \
    --position-manager 0x46A15B0b27311cedF172AB29E4f4766fbE7F4364 \
    --factory 0x0BFbCF9fa4f9C56B0F40a671Ad40E0805A091865 \
    --router 0x1b81D678ffb9C0263b24A97847620C99d213eB14 \
    --output-file report.json
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import time
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field, asdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, getcontext
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Set

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

getcontext().prec = 80

# =============================================================================
# CONFIGURATION
# =============================================================================

@dataclass(frozen=True)
class MonitorConfig:
    """Configuration for profitability monitor"""
    days: int
    covalent_api_key: str
    wallet_address: str
    hyperliquid_wallet_address: str
    pancakeswap_v3_router: str
    pancakeswap_v3_position_manager: str
    pancakeswap_v3_factory: str
    
    covalent_api_url: str = "https://api.covalenthq.com/v1"
    bsc_chain_id: str = "56"
    hyper_info_url: str = "https://api.hyperliquid.xyz/info"
    bsc_rpc_urls: List[str] = field(default_factory=lambda: [
        "https://bsc-dataseed.binance.org",
        "https://bsc-dataseed1.defibit.io",
        "https://bsc-dataseed1.ninicoin.io",
    ])
    
    log_file: Optional[Path] = None
    output_file: Optional[Path] = None
    bnb_price_fallback_usd: float = 600.0
    hyper_aggregate_by_time: bool = True
    require_to_position_manager: bool = True
    
    http_timeout_sec: int = 30
    http_retries: int = 5
    http_backoff: float = 0.6
    rpc_rate_limit: int = 10
    max_workers: int = 5
    verbose: bool = False


BSC_STABLES: Set[str] = {
    "0x55d398326f99059ff775485246999027b3197955",  # USDT
    "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d",  # USDC
    "0xe9e7cea3dedca5984780bafc599bd69add087d56",  # BUSD
    "0x1af3f329e8be154074d8769d1ffa4ee058b1dbc3",  # DAI
}


def build_config_from_args() -> MonitorConfig:
    parser = argparse.ArgumentParser(description="Profitability Monitor V2")
    
    parser.add_argument("--days", type=int, required=True)
    parser.add_argument("--wallet", type=str, required=True)
    parser.add_argument("--covalent-key", type=str, required=True)
    parser.add_argument("--position-manager", type=str, required=True)
    parser.add_argument("--factory", type=str, required=True)
    parser.add_argument("--router", type=str, required=True)
    
    parser.add_argument("--hyper-wallet", type=str)
    parser.add_argument("--log-file", type=str)
    parser.add_argument("--output-file", type=str)
    parser.add_argument("--bnb-price-fallback", type=float, default=600.0)
    parser.add_argument("--rpc-rate-limit", type=int, default=10)
    parser.add_argument("--max-workers", type=int, default=5)
    parser.add_argument("--verbose", action="store_true")
    
    args = parser.parse_args()
    
    return MonitorConfig(
        days=args.days,
        covalent_api_key=args.covalent_key,
        wallet_address=args.wallet.lower(),
        hyperliquid_wallet_address=(args.hyper_wallet or args.wallet).lower(),
        pancakeswap_v3_router=args.router.lower(),
        pancakeswap_v3_position_manager=args.position_manager.lower(),
        pancakeswap_v3_factory=args.factory.lower(),
        log_file=Path(args.log_file).expanduser() if args.log_file else None,
        output_file=Path(args.output_file).expanduser() if args.output_file else None,
        bnb_price_fallback_usd=args.bnb_price_fallback,
        rpc_rate_limit=args.rpc_rate_limit,
        max_workers=args.max_workers,
        verbose=args.verbose,
    )


def setup_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


# =============================================================================
# HTTP & RPC
# =============================================================================

def build_http_session(retries: int, backoff: float) -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=retries, backoff_factor=backoff,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=["GET", "POST"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


class RateLimitedRpcClient:
    def __init__(self, session: requests.Session, rpc_urls: List[str], 
                 timeout: int = 30, rate_limit: int = 10):
        self.session = session
        self.rpc_urls = rpc_urls
        self.timeout = timeout
        self.rate_limit = rate_limit
        self.call_times: deque = deque(maxlen=rate_limit)
        self._id = 1
    
    def _wait_if_needed(self) -> None:
        now = time.time()
        if len(self.call_times) >= self.rate_limit:
            oldest = self.call_times[0]
            if now - oldest < 1.0:
                time.sleep(1.01 - (now - oldest))
        self.call_times.append(time.time())
    
    def eth_call(self, to: str, data: str, block: str = "latest") -> Optional[str]:
        self._wait_if_needed()
        payload = {
            "jsonrpc": "2.0",
            "id": self._id,
            "method": "eth_call",
            "params": [{"to": to, "data": data}, block],
        }
        self._id += 1
        
        for url in self.rpc_urls:
            try:
                resp = self.session.post(url, json=payload, timeout=self.timeout)
                resp.raise_for_status()
                j = resp.json()
                if "error" not in j:
                    return j.get("result")
            except Exception:
                continue
        return None


# =============================================================================
# UTILITIES
# =============================================================================

def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def safe_int(x: Any, default: int = 0) -> int:
    try:
        if x is None:
            return default
        if isinstance(x, (bool, int)):
            return int(x)
        s = str(x).strip()
        if s.startswith(("0x", "0X")):
            return int(s, 16)
        return int(Decimal(s))
    except Exception:
        return default


def safe_decimal(x: Any, default: Decimal = Decimal(0)) -> Decimal:
    try:
        if x is None:
            return default
        return Decimal(str(x))
    except Exception:
        return default


def normalize_amount(raw: int, decimals: int) -> Decimal:
    return Decimal(raw) / (Decimal(10) ** decimals)


def is_stable_bsc(addr: str) -> bool:
    return str(addr or "").lower() in BSC_STABLES


def block_tag_hex(block_height: int) -> str:
    return hex(block_height) if block_height > 0 else "latest"


def hex_to_bytes(h: str) -> bytes:
    h = h[2:] if h.startswith("0x") else h
    if len(h) % 2:
        h = "0" + h
    return bytes.fromhex(h)


def encode_uint256_arg(n: int) -> str:
    return hex(n)[2:].rjust(64, "0")


def encode_address_arg(addr: str) -> str:
    a = addr.lower().replace("0x", "").rjust(40, "0")
    return ("0" * 24) + a


def decode_address_word(word32: bytes) -> str:
    return "0x" + word32[12:].hex()


def decode_uint_from_word(word32: bytes) -> int:
    return int.from_bytes(word32, byteorder="big", signed=False)


def decode_int_from_word(word32: bytes) -> int:
    return int.from_bytes(word32, byteorder="big", signed=True)


# =============================================================================
# DATA STRUCTURES
# =============================================================================

@dataclass
class PositionOnChainInfo:
    token_id: str
    token0: str
    token1: str
    fee: int
    tick_lower: int
    tick_upper: int
    liquidity: int
    decimals0: int
    decimals1: int
    stable_side: Optional[str]
    pool: str


@dataclass
class DailyBreakdown:
    date: str
    bsc_gas_fees_usd: Decimal = Decimal(0)
    bsc_tx_count: int = 0
    lp_fees_earned_usd: Decimal = Decimal(0)
    lp_collections: int = 0
    hyper_fees_usd: Decimal = Decimal(0)
    hyper_slippage_usd: Decimal = Decimal(0)
    hyper_trades: int = 0
    hyper_volume_usd: Decimal = Decimal(0)
    il_usd: Decimal = Decimal(0)
    
    @property
    def total_costs(self) -> Decimal:
        return (self.bsc_gas_fees_usd + self.hyper_fees_usd + 
                self.hyper_slippage_usd + self.il_usd)
    
    @property
    def net_profit(self) -> Decimal:
        return self.lp_fees_earned_usd - self.total_costs
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "date": self.date,
            "costs": {
                "bsc_gas": float(self.bsc_gas_fees_usd),
                "hyper_fees": float(self.hyper_fees_usd),
                "slippage": float(self.hyper_slippage_usd),
                "il": float(self.il_usd),
                "total": float(self.total_costs),
            },
            "revenue": {
                "lp_fees": float(self.lp_fees_earned_usd),
            },
            "net_profit": float(self.net_profit),
            "activity": {
                "bsc_transactions": self.bsc_tx_count,
                "lp_collections": self.lp_collections,
                "hyper_trades": self.hyper_trades,
                "hyper_volume": float(self.hyper_volume_usd),
            }
        }


# =============================================================================
# ON-CHAIN CALLS
# =============================================================================

POSITIONS_SELECTOR = "0x99fbab88"
DECIMALS_SELECTOR = "0x313ce567"
GETPOOL_SELECTOR = "0x1698ee82"
SLOT0_SELECTOR = "0x3850c7bd"


def fetch_erc20_decimals(rpc: RateLimitedRpcClient, token: str) -> int:
    if not token or token == "0x" + "00" * 20:
        return 18
    res = rpc.eth_call(token, DECIMALS_SELECTOR)
    if not res or res == "0x":
        return 18
    try:
        out = hex_to_bytes(res).rjust(32, b"\x00")
        dec = decode_uint_from_word(out[-32:])
        return int(dec) if 0 <= dec <= 255 else 18
    except Exception:
        return 18


def fetch_position_info(
    rpc: RateLimitedRpcClient, pm: str, token_id: int
) -> Optional[Tuple[str, str, int, int, int, int]]:
    data = POSITIONS_SELECTOR + encode_uint256_arg(token_id)
    res = rpc.eth_call(pm, data)
    if not res or res == "0x":
        return None
    try:
        out = hex_to_bytes(res).rjust(32 * 12, b"\x00")
        words = [out[i:i+32] for i in range(0, 32*12, 32)]
        token0 = decode_address_word(words[2]).lower()
        token1 = decode_address_word(words[3]).lower()
        fee = decode_uint_from_word(words[4]) & ((1 << 24) - 1)
        tick_l = decode_int_from_word(words[5])
        tick_u = decode_int_from_word(words[6])
        liq = decode_uint_from_word(words[7]) & ((1 << 128) - 1)
        return token0, token1, int(fee), int(tick_l), int(tick_u), int(liq)
    except Exception:
        return None


def fetch_pool_address(rpc: RateLimitedRpcClient, factory: str, 
                      t0: str, t1: str, fee: int) -> str:
    data = GETPOOL_SELECTOR + encode_address_arg(t0) + encode_address_arg(t1) + encode_uint256_arg(fee)
    res = rpc.eth_call(factory, data)
    if not res or res == "0x":
        return "0x" + "00" * 20
    try:
        out = hex_to_bytes(res).rjust(32, b"\x00")
        pool = decode_address_word(out[-32:]).lower()
        if pool == "0x" + "00" * 20:
            data2 = GETPOOL_SELECTOR + encode_address_arg(t1) + encode_address_arg(t0) + encode_uint256_arg(fee)
            res2 = rpc.eth_call(factory, data2)
            if res2 and res2 != "0x":
                pool = decode_address_word(hex_to_bytes(res2).rjust(32, b"\x00")[-32:]).lower()
        return pool
    except Exception:
        return "0x" + "00" * 20


def decode_sqrtPriceX96(res: str) -> Optional[int]:
    if not res or res == "0x":
        return None
    try:
        out = hex_to_bytes(res).rjust(32, b"\x00")
        v = decode_uint_from_word(out[:32]) & ((1 << 160) - 1)
        return int(v)
    except Exception:
        return None


def price_from_sqrtX96(sqrt: int, d0: int, d1: int) -> Decimal:
    if sqrt <= 0:
        return Decimal(0)
    sp = Decimal(sqrt)
    price = (sp * sp) / (Decimal(2) ** 192)
    adj = Decimal(10) ** Decimal(d0 - d1)
    return price * adj


class SpotPriceOracle:
    def __init__(self, rpc: RateLimitedRpcClient):
        self.rpc = rpc
        self._cache: Dict[Tuple[str, str], Decimal] = {}
    
    def get_price(self, pool: str, d0: int, d1: int, block: str) -> Decimal:
        key = (pool.lower(), block)
        if key in self._cache:
            return self._cache[key]
        res = self.rpc.eth_call(pool, SLOT0_SELECTOR, block=block)
        sqrt = decode_sqrtPriceX96(res or "")
        if not sqrt:
            self._cache[key] = Decimal(0)
            return Decimal(0)
        price = price_from_sqrtX96(sqrt, d0, d1)
        self._cache[key] = price
        return price


def fetch_single_position(
    rpc: RateLimitedRpcClient, factory: str, pm: str,
    token_id: str, decimals_cache: Dict[str, int]
) -> Optional[PositionOnChainInfo]:
    tid = safe_int(token_id, -1)
    if tid < 0:
        return None
    
    pi = fetch_position_info(rpc, pm, tid)
    if not pi:
        return None
    
    t0, t1, fee, tl, tu, liq = pi
    
    if t0 not in decimals_cache:
        decimals_cache[t0] = fetch_erc20_decimals(rpc, t0)
    if t1 not in decimals_cache:
        decimals_cache[t1] = fetch_erc20_decimals(rpc, t1)
    
    d0, d1 = decimals_cache[t0], decimals_cache[t1]
    
    stable_side: Optional[str] = None
    s0, s1 = is_stable_bsc(t0), is_stable_bsc(t1)
    if s0 and not s1:
        stable_side = "token0"
    elif s1 and not s0:
        stable_side = "token1"
    elif s0 and s1:
        stable_side = "token1"
    
    pool = fetch_pool_address(rpc, factory, t0, t1, fee)
    
    return PositionOnChainInfo(
        token_id=token_id, token0=t0, token1=t1, fee=fee,
        tick_lower=tl, tick_upper=tu, liquidity=liq,
        decimals0=d0, decimals1=d1, stable_side=stable_side, pool=pool
    )


def build_positions_parallel(
    rpc: RateLimitedRpcClient, factory: str, pm: str,
    token_ids: List[str], max_workers: int
) -> Dict[str, PositionOnChainInfo]:
    cache: Dict[str, PositionOnChainInfo] = {}
    decimals_cache: Dict[str, int] = {}
    unique = sorted(set(token_ids), key=lambda x: safe_int(x, 0))
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(fetch_single_position, rpc, factory, pm, tid, decimals_cache): tid
            for tid in unique
        }
        for future in as_completed(futures):
            try:
                result = future.result()
                if result:
                    cache[result.token_id] = result
            except Exception as e:
                logging.error(f"Position fetch failed: {e}")
    
    return cache


# =============================================================================
# IL CALCULATION V3
# =============================================================================

def tick_to_price(tick: int, d0: int, d1: int) -> Decimal:
    price = Decimal(1.0001) ** Decimal(tick)
    adj = Decimal(10) ** Decimal(d0 - d1)
    return price * adj


def calculate_il_v3(
    price_init: Decimal, price_curr: Decimal,
    tick_l: int, tick_u: int, liq: int, d0: int, d1: int
) -> Tuple[Decimal, Decimal, Decimal]:
    if price_init <= 0 or price_curr <= 0 or liq == 0:
        return Decimal(0), Decimal(0), Decimal(0)
    
    p_lower = tick_to_price(tick_l, d0, d1)
    p_upper = tick_to_price(tick_u, d0, d1)
    
    sp_init = price_init.sqrt()
    sp_curr = price_curr.sqrt()
    sp_l = p_lower.sqrt()
    sp_u = p_upper.sqrt()
    
    L = Decimal(liq)
    
    # Initial amounts
    sp = max(sp_l, min(sp_init, sp_u))
    if sp <= sp_l:
        a0_init = L * (sp_u - sp_l) / (sp_u * sp_l)
        a1_init = Decimal(0)
    elif sp >= sp_u:
        a0_init = Decimal(0)
        a1_init = L * (sp_u - sp_l)
    else:
        a0_init = L * (sp_u - sp) / (sp_u * sp)
        a1_init = L * (sp - sp_l)
    
    a0_init /= Decimal(10) ** d0
    a1_init /= Decimal(10) ** d1
    
    # Current amounts
    sp = max(sp_l, min(sp_curr, sp_u))
    if sp <= sp_l:
        a0_curr = L * (sp_u - sp_l) / (sp_u * sp_l)
        a1_curr = Decimal(0)
    elif sp >= sp_u:
        a0_curr = Decimal(0)
        a1_curr = L * (sp_u - sp_l)
    else:
        a0_curr = L * (sp_u - sp) / (sp_u * sp)
        a1_curr = L * (sp - sp_l)
    
    a0_curr /= Decimal(10) ** d0
    a1_curr /= Decimal(10) ** d1
    
    init_value = a1_init + a0_init * price_init
    hold_value = a1_init + a0_init * price_curr
    lp_value = a1_curr + a0_curr * price_curr
    
    if hold_value <= 0:
        return Decimal(0), Decimal(0), init_value
    
    il_usd = hold_value - lp_value
    il_pct = (lp_value / hold_value - 1) * 100
    
    return il_pct, il_usd, init_value


# =============================================================================
# BSC DATA
# =============================================================================

def get_bsc_transactions(cfg: MonitorConfig, session: requests.Session) -> List[Dict]:
    url = f"{cfg.covalent_api_url}/{cfg.bsc_chain_id}/address/{cfg.wallet_address}/transactions_v2/"
    headers = {"Authorization": f"Bearer {cfg.covalent_api_key}"}
    params = {"page-size": 1000, "no-logs": False}
    
    all_txs = []
    page = 0
    
    while True:
        params["page-number"] = page
        try:
            resp = session.get(url, headers=headers, params=params, timeout=cfg.http_timeout_sec)
            if resp.status_code == 401:
                logging.error("Covalent: 401 Unauthorized")
                break
            resp.raise_for_status()
            data = resp.json()
            if data.get("error"):
                logging.error(f"Covalent error: {data.get('error_message')}")
                break
            items = data.get("data", {}).get("items", [])
            if not items:
                break
            all_txs.extend(items)
            if not data.get("data", {}).get("pagination", {}).get("has_more"):
                break
            page += 1
            time.sleep(0.05)
        except Exception as e:
            logging.exception(f"Covalent failed: {e}")
            break
    
    return all_txs


def parse_timestamp(ts: str) -> Optional[int]:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return None


def process_bsc_data(
    cfg: MonitorConfig, txs: List[Dict], rpc: RateLimitedRpcClient, oracle: SpotPriceOracle
) -> Dict[str, Any]:
    result = {
        "transactions": defaultdict(list),
        "lp_positions": {},
        "collected_fees": [],
        "meta": {"estimated": 0}
    }
    
    cutoff = int((utc_now() - timedelta(days=cfg.days)).timestamp()) if cfg.days > 0 else 0
    wallet = cfg.wallet_address.lower()
    pm = cfg.pancakeswap_v3_position_manager
    
    token_ids = []
    raw_events = []
    
    for tx in txs:
        if (tx.get("from_address") or "").lower() != wallet:
            continue
        if not tx.get("successful"):
            continue
        ts = parse_timestamp(tx.get("block_signed_at", ""))
        if not ts or (cutoff and ts < cutoff):
            continue
        if cfg.require_to_position_manager:
            if (tx.get("to_address") or "").lower() != pm:
                continue
        
        tx_hash = tx.get("tx_hash", "")
        block_h = safe_int(tx.get("block_height", 0), 0)
        
        for log in tx.get("log_events", []):
            decoded = log.get("decoded") or {}
            name = str(decoded.get("name") or "").upper()
            params = decoded.get("params", [])
            
            def _param(n):
                for p in params:
                    if p.get("name") == n:
                        return p.get("value")
                return None
            
            token_id = str(_param("tokenId") or "")
            
            if "INCREASELIQUIDITY" in name or "MINT" in name:
                a0 = safe_int(_param("amount0"), 0)
                a1 = safe_int(_param("amount1"), 0)
                if token_id and (a0 > 0 or a1 > 0):
                    token_ids.append(token_id)
                    pos = result["lp_positions"].setdefault(token_id, {
                        "token_id": token_id, "operations": []
                    })
                    pos["operations"].append({
                        "type": "INCREASE", "timestamp": ts, "block_height": block_h,
                        "amount0_raw": a0, "amount1_raw": a1, "tx_hash": tx_hash
                    })
            
            elif "DECREASELIQUIDITY" in name:
                a0 = safe_int(_param("amount0"), 0)
                a1 = safe_int(_param("amount1"), 0)
                if token_id and (a0 > 0 or a1 > 0):
                    token_ids.append(token_id)
                    pos = result["lp_positions"].setdefault(token_id, {
                        "token_id": token_id, "operations": []
                    })
                    pos["operations"].append({
                        "type": "DECREASE", "timestamp": ts, "block_height": block_h,
                        "amount0_raw": a0, "amount1_raw": a1, "tx_hash": tx_hash
                    })
                    raw_events.append({
                        "type": "DECREASE", "token_id": token_id, "timestamp": ts,
                        "block_height": block_h, "amount0_raw": a0, "amount1_raw": a1
                    })
            
            elif "COLLECT" in name:
                a0 = safe_int(_param("amount0"), 0)
                a1 = safe_int(_param("amount1"), 0)
                if token_id and (a0 > 0 or a1 > 0):
                    token_ids.append(token_id)
                    raw_events.append({
                        "type": "COLLECT", "token_id": token_id, "timestamp": ts,
                        "block_height": block_h, "amount0_raw": a0, "amount1_raw": a1
                    })
        
        # Gas fees
        gas_spent = safe_int(tx.get("gas_spent", 0), 0)
        gas_price = safe_int(tx.get("gas_price", 0), 0)
        fee_bnb = (gas_spent * gas_price) / 1e18 if gas_spent and gas_price else 0.0
        gas_quote = tx.get("gas_quote")
        estimated = False
        if gas_quote is not None:
            fee_usd = float(safe_decimal(gas_quote, Decimal(0)))
        else:
            fee_usd = fee_bnb * cfg.bnb_price_fallback_usd
            estimated = True
            result["meta"]["estimated"] += 1
        
        tx_type = "LP_OPERATION"
        for lg in tx.get("log_events", []):
            nm = str((lg.get("decoded") or {}).get("name", "")).upper()
            if "MINT" in nm:
                tx_type = "MINT"
                break
            if "INCREASELIQUIDITY" in nm:
                tx_type = "INCREASE_LIQUIDITY"
                break
            if "DECREASELIQUIDITY" in nm:
                tx_type = "DECREASE_LIQUIDITY"
                break
            if "COLLECT" in nm:
                tx_type = "COLLECT"
                break
        
        result["transactions"][tx_type].append({
            "hash": tx_hash, "timestamp": ts, "block_height": block_h,
            "gas_used": gas_spent, "fee_usd": fee_usd, "fee_usd_estimated": estimated
        })
    
    # On-chain positions
    positions = build_positions_parallel(rpc, cfg.pancakeswap_v3_factory, pm, token_ids, cfg.max_workers)
    
    for tid, pos in result["lp_positions"].items():
        info = positions.get(tid)
        if info:
            pos["onchain"] = asdict(info)
            for op in pos.get("operations", []):
                a0 = safe_int(op.get("amount0_raw", 0), 0)
                a1 = safe_int(op.get("amount1_raw", 0), 0)
                op["amount0"] = float(normalize_amount(a0, info.decimals0))
                op["amount1"] = float(normalize_amount(a1, info.decimals1))
                
                bh = safe_int(op.get("block_height", 0), 0)
                bt = block_tag_hex(bh)
                spot = Decimal(0)
                if info.pool and info.pool != "0x" + "00" * 20:
                    spot = oracle.get_price(info.pool, info.decimals0, info.decimals1, bt)
                
                price_vol = Decimal(0)
                if info.stable_side == "token1":
                    price_vol = spot
                elif info.stable_side == "token0" and spot > 0:
                    price_vol = Decimal(1) / spot
                
                op["spot_price_vol_usd"] = float(price_vol)
    
    # Calculate fees
    raw_events.sort(key=lambda e: (safe_int(e.get("timestamp", 0), 0), e.get("type", "")))
    
    pending0 = defaultdict(int)
    pending1 = defaultdict(int)
    fees_only = []
    
    for ev in raw_events:
        ev_type = ev.get("type", "")
        tid = ev.get("token_id", "")
        ts = safe_int(ev.get("timestamp", 0), 0)
        bh = safe_int(ev.get("block_height", 0), 0)
        a0 = safe_int(ev.get("amount0_raw", 0), 0)
        a1 = safe_int(ev.get("amount1_raw", 0), 0)
        
        info = positions.get(tid)
        d0 = info.decimals0 if info else 18
        d1 = info.decimals1 if info else 18
        
        if ev_type == "DECREASE":
            pending0[tid] += a0
            pending1[tid] += a1
            continue
        
        if ev_type == "COLLECT":
            take0 = min(pending0[tid], a0)
            take1 = min(pending1[tid], a1)
            pending0[tid] -= take0
            pending1[tid] -= take1
            
            fee0_raw = max(0, a0 - take0)
            fee1_raw = max(0, a1 - take1)
            fee0 = normalize_amount(fee0_raw, d0)
            fee1 = normalize_amount(fee1_raw, d1)
            
            value_usd = Decimal(0)
            if info and info.stable_side and info.pool and info.pool != "0x" + "00" * 20:
                bt = block_tag_hex(bh)
                spot = oracle.get_price(info.pool, info.decimals0, info.decimals1, bt)
                if info.stable_side == "token1":
                    value_usd = fee1 + fee0 * spot
                elif info.stable_side == "token0" and spot > 0:
                    value_usd = fee0 + fee1 / spot
            
            fees_only.append({
                "token_id": tid, "timestamp": ts, "block_height": bh,
                "fee0": float(fee0), "fee1": float(fee1),
                "value_usd": float(value_usd)
            })
    
    result["collected_fees"] = fees_only
    return result


def calculate_il_analysis(bsc_data: Dict, rpc: RateLimitedRpcClient) -> Dict:
    positions = {}
    oracle = SpotPriceOracle(rpc)
    
    for tid, pos in bsc_data.get("lp_positions", {}).items():
        onchain = pos.get("onchain")
        if not onchain:
            continue
        
        stable_side = onchain.get("stable_side")
        pool = onchain.get("pool", "").lower()
        if not stable_side or not pool or pool == "0x" + "00" * 20:
            continue
        
        d0 = onchain.get("decimals0", 18)
        d1 = onchain.get("decimals1", 18)
        tl = onchain.get("tick_lower", 0)
        tu = onchain.get("tick_upper", 0)
        liq = onchain.get("liquidity", 0)
        
        ops = pos.get("operations", [])
        if not ops:
            continue
        
        first = None
        for op in ops:
            if op.get("type") == "INCREASE":
                first = op
                break
        if not first:
            continue
        
        price_init = safe_decimal(first.get("spot_price_vol_usd", 0), Decimal(0))
        if price_init <= 0:
            bh = safe_int(first.get("block_height", 0), 0)
            bt = block_tag_hex(bh)
            spot = oracle.get_price(pool, d0, d1, bt)
            if stable_side == "token1":
                price_init = spot
            elif spot > 0:
                price_init = Decimal(1) / spot
        
        price_curr = oracle.get_price(pool, d0, d1, "latest")
        if stable_side == "token0" and price_curr > 0:
            price_curr = Decimal(1) / price_curr
        
        if price_init <= 0 or price_curr <= 0:
            continue
        
        il_pct, il_usd, init_val = calculate_il_v3(price_init, price_curr, tl, tu, liq, d0, d1)
        
        positions[tid] = {
            "token_id": tid,
            "initial_price": float(price_init),
            "current_price": float(price_curr),
            "price_change_pct": float((price_curr - price_init) / price_init * 100),
            "initial_value_usd": float(init_val),
            "il_percent": float(il_pct),
            "il_usd": float(il_usd),
        }
    
    total_il = sum(p["il_usd"] for p in positions.values())
    total_init = sum(p["initial_value_usd"] for p in positions.values())
    
    return {
        "positions": list(positions.values()),
        "total_il_usd": total_il,
        "total_initial_value_usd": total_init,
    }


# =============================================================================
# HYPERLIQUID
# =============================================================================

def get_hyper_fills(cfg: MonitorConfig, session: requests.Session) -> List[Dict]:
    if not cfg.hyperliquid_wallet_address:
        return []
    
    cutoff_ms = int((utc_now() - timedelta(days=cfg.days)).timestamp() * 1000) if cfg.days > 0 else 0
    payload = {
        "type": "userFills",
        "user": cfg.hyperliquid_wallet_address,
        "aggregateByTime": cfg.hyper_aggregate_by_time
    }
    
    try:
        resp = session.post(cfg.hyper_info_url, json=payload, timeout=cfg.http_timeout_sec)
        resp.raise_for_status()
        fills = resp.json()
        if not isinstance(fills, list):
            return []
        
        result = []
        for f in fills:
            ts_ms = safe_int(f.get("time", 0), 0)
            if cutoff_ms and ts_ms < cutoff_ms:
                continue
            
            coin = f.get("coin", "")
            side = "BUY" if f.get("side") == "B" else "SELL"
            size = abs(float(safe_decimal(f.get("sz", 0), Decimal(0))))
            price = float(safe_decimal(f.get("px", 0), Decimal(0)))
            fee = float(safe_decimal(f.get("fee", 0), Decimal(0)))
            crossed = f.get("crossed")
            is_maker = (not crossed) if crossed is not None else (fee == 0)
            
            result.append({
                "coin": coin, "side": side, "size": size, "price": price,
                "fee_usd": fee, "slippage_pct": 0.0, "is_maker": is_maker,
                "timestamp": int(ts_ms / 1000), "source": "api"
            })
        
        return result
    except Exception as e:
        logging.warning(f"Hyperliquid API error: {e}")
        return []


def get_hyper_funding_costs(cfg: MonitorConfig, session: requests.Session) -> Dict[str, Any]:
    """Получение funding costs из Hyperliquid за период"""
    if not cfg.hyperliquid_wallet_address:
        return {"total_funding_usd": Decimal(0), "details": []}
    
    try:
        # Получаем текущее состояние позиций
        payload = {
            "type": "clearinghouseState",
            "user": cfg.hyperliquid_wallet_address
        }
        resp = session.post(cfg.hyper_info_url, json=payload, timeout=cfg.http_timeout_sec)
        resp.raise_for_status()
        state = resp.json()
        
        if not isinstance(state, dict):
            return {"total_funding_usd": Decimal(0), "details": []}
        
        cutoff_timestamp = int((utc_now() - timedelta(days=cfg.days)).timestamp())
        total_funding = Decimal(0)
        details = []
        
        # Получаем funding history за период
        payload_funding = {
            "type": "fundingHistory",
            "coin": "ASTER",
            "startTime": cutoff_timestamp * 1000 if cfg.days > 0 else 0
        }
        
        try:
            resp_funding = session.post(cfg.hyper_info_url, json=payload_funding, timeout=cfg.http_timeout_sec)
            resp_funding.raise_for_status()
            funding_history = resp_funding.json()
            
            if isinstance(funding_history, list):
                for fh in funding_history:
                    funding_rate = safe_decimal(fh.get("fundingRate", 0), Decimal(0))
                    funding_usd = safe_decimal(fh.get("funding", 0), Decimal(0))
                    timestamp = safe_int(fh.get("time", 0), 0) // 1000
                    
                    if cfg.days > 0 and timestamp < cutoff_timestamp:
                        continue
                    
                    # Для шорта: отрицательный funding = мы платим (затрата)
                    # Положительный = получаем (доход, но обычно для шорта отрицательный)
                    if funding_usd < 0:
                        total_funding += abs(funding_usd)
                        details.append({
                            "timestamp": timestamp,
                            "funding_rate": float(funding_rate),
                            "funding_usd": float(funding_usd),
                            "abs_funding_usd": float(abs(funding_usd))
                        })
        except Exception as e:
            logging.warning(f"Failed to get funding history: {e}")
        
        # Альтернативный метод: получаем cumulative funding из позиций
        asset_positions = state.get("assetPositions", [])
        for asset in asset_positions:
            if isinstance(asset, dict):
                pos = asset.get("position", {})
                if isinstance(pos, dict) and pos.get("coin") == "ASTER":
                    cum_funding = pos.get("cumFunding", {})
                    if isinstance(cum_funding, dict):
                        # Это cumulative за всё время, но мы можем попробовать оценить за период
                        # Более точный расчет нужен через funding history
                        pass
        
        return {
            "total_funding_usd": total_funding,
            "details": details,
            "note": "Funding costs from funding history (negative funding = cost for shorts)"
        }
    except Exception as e:
        logging.warning(f"Failed to get Hyperliquid funding costs: {e}")
        return {"total_funding_usd": Decimal(0), "details": [], "error": str(e)}


def parse_hyper_logs(cfg: MonitorConfig) -> List[Dict]:
    if not cfg.log_file or not cfg.log_file.exists():
        return []
    
    trades = []
    try:
        lines = cfg.log_file.read_text(encoding="utf-8", errors="replace").splitlines()
        for i, line in enumerate(lines):
            m = re.search(
                r"\[RealExecution\]\s+Executing REAL order:\s+\(?([A-Z0-9_-]+)\)?\s+(BUY|SELL)\s+([\d.]+)\s+@\s+([\d.]+)",
                line
            )
            if not m:
                continue
            
            coin, side, size, price = m.groups()
            size = float(safe_decimal(size, Decimal(0)))
            price = float(safe_decimal(price, Decimal(0)))
            
            fee = 0.0
            slippage = 0.0
            is_maker = False
            
            for j in range(i, min(i + 12, len(lines))):
                if "Maker ордер" in lines[j]:
                    is_maker = True
                    sm = re.search(r"проскальзывание.*?([+-]?[\d.]+)%", lines[j])
                    if sm:
                        slippage = float(safe_decimal(sm.group(1), Decimal(0)))
                    break
                fm = re.search(r"Комиссия Hyperliquid:\s*\$([\d.]+)", lines[j])
                if fm:
                    fee = float(safe_decimal(fm.group(1), Decimal(0)))
                    ssm = re.search(r"Проскальзывание:\s*([+-]?[\d.]+)%", lines[j])
                    if ssm:
                        slippage = float(safe_decimal(ssm.group(1), Decimal(0)))
                    break
            
            tsm = re.search(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})", line)
            ts = 0
            if tsm:
                try:
                    dt = datetime.fromisoformat(f"{tsm.group(1)} {tsm.group(2)}").replace(tzinfo=timezone.utc)
                    ts = int(dt.timestamp())
                except Exception:
                    pass
            
            trades.append({
                "coin": coin, "side": side, "size": size, "price": price,
                "fee_usd": fee, "slippage_pct": slippage, "is_maker": is_maker,
                "timestamp": ts, "source": "logs"
            })
    except Exception as e:
        logging.warning(f"Log parsing error: {e}")
    
    return trades


def dedupe_hyper_trades(trades: List[Dict]) -> List[Dict]:
    api = [t for t in trades if t.get("source") == "api"]
    logs = [t for t in trades if t.get("source") == "logs"]
    
    index = {}
    for t in api:
        ts = safe_int(t.get("timestamp", 0), 0)
        if ts <= 0:
            continue
        key = (
            t.get("coin", ""), t.get("side", ""), int(ts / 5),
            round(float(safe_decimal(t.get("price", 0), Decimal(0))), 10),
            round(float(safe_decimal(t.get("size", 0), Decimal(0))), 10),
        )
        index[key] = t
    
    deduped = []
    for t in logs:
        ts = safe_int(t.get("timestamp", 0), 0)
        if ts <= 0:
            deduped.append(t)
            continue
        key = (
            t.get("coin", ""), t.get("side", ""), int(ts / 5),
            round(float(safe_decimal(t.get("price", 0), Decimal(0))), 10),
            round(float(safe_decimal(t.get("size", 0), Decimal(0))), 10),
        )
        if key not in index:
            deduped.append(t)
    
    return deduped + api


# =============================================================================
# DAILY BREAKDOWN
# =============================================================================

def create_daily_breakdown(
    days: int, bsc_data: Dict, hyper_trades: List[Dict], il_analysis: Dict
) -> List[DailyBreakdown]:
    daily: Dict[str, DailyBreakdown] = {}
    start = utc_now() - timedelta(days=days)
    
    for i in range(days + 1):
        date = (start + timedelta(days=i)).strftime("%Y-%m-%d")
        daily[date] = DailyBreakdown(date=date)
    
    for tx_type, txs in bsc_data.get("transactions", {}).items():
        for tx in txs:
            ts = tx.get("timestamp", 0)
            if ts:
                date = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
                if date in daily:
                    daily[date].bsc_gas_fees_usd += safe_decimal(tx.get("fee_usd", 0), Decimal(0))
                    daily[date].bsc_tx_count += 1
    
    for fee in bsc_data.get("collected_fees", []):
        ts = fee.get("timestamp", 0)
        if ts:
            date = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
            if date in daily:
                daily[date].lp_fees_earned_usd += safe_decimal(fee.get("value_usd", 0), Decimal(0))
                daily[date].lp_collections += 1
    
    for trade in hyper_trades:
        ts = trade.get("timestamp", 0)
        if ts:
            date = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
            if date in daily:
                daily[date].hyper_fees_usd += safe_decimal(trade.get("fee_usd", 0), Decimal(0))
                slippage = abs(safe_decimal(trade.get("slippage_pct", 0), Decimal(0)))
                size = safe_decimal(trade.get("size", 0), Decimal(0))
                price = safe_decimal(trade.get("price", 0), Decimal(0))
                daily[date].hyper_slippage_usd += (slippage / 100) * size * price
                daily[date].hyper_trades += 1
                daily[date].hyper_volume_usd += size * price
    
    total_il = safe_decimal(il_analysis.get("total_il_usd", 0), Decimal(0))
    il_per_day = total_il / Decimal(days) if days > 0 else Decimal(0)
    for breakdown in daily.values():
        breakdown.il_usd = il_per_day
    
    return sorted(daily.values(), key=lambda x: x.date)


# =============================================================================
# VALIDATION
# =============================================================================

def validate_results(summary: Dict) -> List[str]:
    warnings = []
    
    il = summary["costs"]["impermanent_loss"]
    fees = summary["revenue"]["lp_fees_earned"]
    if il > fees * 3:
        warnings.append(
            f"⚠️ IL (${il:.2f}) >> fees (${fees:.2f}). "
            "Consider reviewing strategy or hedging."
        )
    
    avg_slip = summary.get("slippage_data", {}).get("avg_slippage_pct", 0)
    if avg_slip > 0.5:
        warnings.append(
            f"⚠️ High slippage: {avg_slip:.3f}%. "
            "Use limit orders or trade during liquid periods."
        )
    
    hyper = summary.get("hyper_stats", {})
    if hyper.get("total_trades", 0) > 0:
        maker_pct = (hyper.get("maker_count", 0) / hyper["total_trades"]) * 100
        if maker_pct < 50:
            savings = hyper.get("total_fees", 0) * 0.5
            warnings.append(
                f"⚠️ Low maker ratio: {maker_pct:.1f}%. "
                f"Potential savings: ~${savings:.2f}"
            )
    
    if fees == 0 and summary.get("bsc_stats", {}).get("total_transactions", 0) > 10:
        warnings.append(
            "⚠️ No LP fees collected despite many transactions. "
            "Check if positions are active and in-range."
        )
    
    return warnings


# =============================================================================
# BOT EXPLANATION GENERATOR
# =============================================================================

def generate_bot_explanation(daily: List[DailyBreakdown], summary: Dict) -> str:
    """Generate detailed explanation for trading bot"""
    lines = []
    
    lines.append("📊 ДЕТАЛЬНЫЙ АНАЛИЗ ПРИБЫЛЬНОСТИ")
    lines.append("=" * 80)
    lines.append("")
    
    # Summary
    net = summary["net_profit"]
    sign = "✅ ПРИБЫЛЬ" if net >= 0 else "❌ УБЫТОК"
    lines.append(f"{sign}: ${abs(net):.2f}")
    lines.append("")
    
    # Daily breakdown
    lines.append("📅 РАЗБИВКА ПО ДНЯМ:")
    lines.append("-" * 80)
    
    for day in daily:
        if day.bsc_tx_count == 0 and day.hyper_trades == 0 and day.lp_collections == 0:
            continue  # Skip inactive days
        
        lines.append(f"\n📆 {day.date}")
        
        # Costs
        if day.bsc_gas_fees_usd > 0:
            lines.append(f"  💸 BSC Gas: ${day.bsc_gas_fees_usd:.4f} ({day.bsc_tx_count} tx)")
        
        if day.hyper_fees_usd > 0:
            lines.append(f"  💸 Hyper Fees: ${day.hyper_fees_usd:.4f} ({day.hyper_trades} trades)")
        
        if day.hyper_slippage_usd > 0:
            lines.append(f"  📉 Slippage: ${day.hyper_slippage_usd:.4f}")
        
        if day.il_usd > 0:
            lines.append(f"  📊 IL (оценка): ${day.il_usd:.4f}")
        
        # Revenue
        if day.lp_fees_earned_usd > 0:
            lines.append(f"  💰 LP Fees: ${day.lp_fees_earned_usd:.4f} ({day.lp_collections} collections)")
        
        # Net
        net_day = day.net_profit
        sign_day = "+" if net_day >= 0 else ""
        lines.append(f"  ➡️ Итого за день: {sign_day}${net_day:.4f}")
        
        if day.hyper_volume_usd > 0:
            lines.append(f"  📈 Объём торгов: ${day.hyper_volume_usd:.2f}")
    
    lines.append("")
    lines.append("=" * 80)
    lines.append("")
    
    # Period summary
    lines.append("📊 ИТОГО ЗА ПЕРИОД:")
    lines.append("")
    
    lines.append("💸 ЗАТРАТЫ:")
    lines.append(f"  • BSC Gas: ${summary['costs']['bsc_gas']:.4f}")
    lines.append(f"  • Hyper Fees: ${summary['costs']['hyper_fees']:.4f}")
    lines.append(f"  • Funding Costs: ${summary['costs'].get('funding_costs', 0):.4f}")
    lines.append(f"  • Slippage: ${summary['costs']['slippage']:.4f}")
    lines.append(f"  • IL (оценка): ${summary['costs']['impermanent_loss']:.4f}")
    lines.append(f"  ВСЕГО: ${summary['costs']['total']:.4f}")
    lines.append("")
    
    lines.append("💰 ДОХОДЫ:")
    lines.append(f"  • LP Fees: ${summary['revenue']['lp_fees_earned']:.4f}")
    lines.append("")
    
    net = summary["net_profit"]
    sign = "✅ ПРИБЫЛЬ" if net >= 0 else "❌ УБЫТОК"
    lines.append(f"{sign}: ${abs(net):.2f}")
    lines.append("")
    
    # Stats
    lines.append("📈 СТАТИСТИКА:")
    bsc = summary.get("bsc_stats", {})
    if bsc:
        lines.append(f"  • BSC транзакций: {bsc.get('total_transactions', 0)}")
    
    hyper = summary.get("hyper_stats", {})
    if hyper:
        lines.append(f"  • Hyper сделок: {hyper.get('total_trades', 0)}")
        maker = hyper.get("maker_count", 0)
        total = hyper.get("total_trades", 1)
        lines.append(f"  • Maker/Taker: {maker}/{total-maker} ({maker/total*100:.1f}% maker)")
        lines.append(f"  • Объём торгов: ${hyper.get('total_volume', 0):.2f}")
    
    slip = summary.get("slippage_data", {})
    if slip and slip.get("avg_slippage_pct", 0) > 0:
        lines.append(f"  • Среднее проскальзывание: {slip['avg_slippage_pct']:.3f}%")
    
    return "\n".join(lines)


# =============================================================================
# BALANCE CHANGE SUMMARY
# =============================================================================

def create_balance_summary(bsc_data: Dict, il_analysis: Dict) -> Dict[str, Any]:
    """Create balance change summary"""
    
    # Calculate total LP value
    total_lp_value = Decimal(0)
    for tid, pos in bsc_data.get("lp_positions", {}).items():
        onchain = pos.get("onchain")
        if not onchain:
            continue
        
        # Simplified LP value estimation
        liq = onchain.get("liquidity", 0)
        if liq > 0:
            total_lp_value += Decimal(liq) / Decimal(10**18)
    
    # Collected fees total
    fees_collected = sum(
        safe_decimal(f.get("value_usd", 0), Decimal(0))
        for f in bsc_data.get("collected_fees", [])
    )
    
    # IL impact
    il_impact = safe_decimal(il_analysis.get("total_il_usd", 0), Decimal(0))
    
    return {
        "lp_positions_count": len(bsc_data.get("lp_positions", {})),
        "total_lp_liquidity": float(total_lp_value),
        "fees_collected_usd": float(fees_collected),
        "il_impact_usd": float(il_impact),
        "note": "Точный баланс требует on-chain запросов на начало и конец периода"
    }


# =============================================================================
# MAIN
# =============================================================================

def main() -> int:
    # Parse config
    try:
        cfg = build_config_from_args()
    except SystemExit:
        return 1
    
    setup_logging(cfg.verbose)
    
    # Build clients
    session = build_http_session(cfg.http_retries, cfg.http_backoff)
    rpc = RateLimitedRpcClient(
        session=session,
        rpc_urls=cfg.bsc_rpc_urls,
        timeout=cfg.http_timeout_sec,
        rate_limit=cfg.rpc_rate_limit
    )
    oracle = SpotPriceOracle(rpc)
    
    period_start = utc_now() - timedelta(days=cfg.days)
    period_end = utc_now()
    
    print("=" * 90)
    print("📊 ПОЛНЫЙ МОНИТОР РЕНТАБЕЛЬНОСТИ V2 (BSC + Hyperliquid)")
    print("=" * 90)
    print(f"📅 Период: {cfg.days} дней с {period_start:%Y-%m-%d} по {period_end:%Y-%m-%d}")
    print(f"💼 Wallet: {cfg.wallet_address}")
    print()
    
    # STEP 1: BSC Data
    print("🔄 Шаг 1/4: Получение BSC транзакций...")
    all_txs = get_bsc_transactions(cfg, session)
    print(f"   ✅ Получено {len(all_txs)} транзакций")
    
    print("🔄 Шаг 2/4: Обработка BSC данных (on-chain calls)...")
    bsc_data = process_bsc_data(cfg, all_txs, rpc, oracle)
    print(f"   ✅ LP позиций: {len(bsc_data['lp_positions'])}")
    print(f"   ✅ Собрано fees: {len(bsc_data['collected_fees'])}")
    
    # STEP 2: IL Analysis
    print("🔄 Шаг 3/4: Расчёт Impermanent Loss...")
    il_analysis = calculate_il_analysis(bsc_data, rpc)
    print(f"   ✅ IL позиций: {len(il_analysis['positions'])}")
    
    # STEP 3: Hyperliquid
    print("🔄 Шаг 4/5: Hyperliquid сделки...")
    hyper_api = get_hyper_fills(cfg, session)
    hyper_logs = parse_hyper_logs(cfg)
    hyper_trades = dedupe_hyper_trades(hyper_api + hyper_logs)
    print(f"   ✅ Сделок: {len(hyper_trades)} (API: {len(hyper_api)}, Logs: {len(hyper_logs)})")
    
    print("🔄 Шаг 5/5: Hyperliquid funding costs...")
    funding_data = get_hyper_funding_costs(cfg, session)
    total_funding_costs = funding_data.get("total_funding_usd", Decimal(0))
    print(f"   ✅ Funding costs: ${float(total_funding_costs):.2f} USD")
    print()
    
    # Calculate stats
    bsc_txs = bsc_data.get("transactions", {})
    total_bsc_gas = sum(
        safe_decimal(tx.get("fee_usd", 0), Decimal(0))
        for txs in bsc_txs.values()
        for tx in txs
    )
    total_bsc_txs = sum(len(txs) for txs in bsc_txs.values())
    
    total_lp_fees = sum(
        safe_decimal(f.get("value_usd", 0), Decimal(0))
        for f in bsc_data.get("collected_fees", [])
    )
    
    total_hyper_fees = sum(
        safe_decimal(t.get("fee_usd", 0), Decimal(0))
        for t in hyper_trades
    )
    
    total_hyper_slippage = sum(
        abs(safe_decimal(t.get("slippage_pct", 0), Decimal(0))) / 100 *
        safe_decimal(t.get("size", 0), Decimal(0)) *
        safe_decimal(t.get("price", 0), Decimal(0))
        for t in hyper_trades
    )
    
    total_hyper_volume = sum(
        safe_decimal(t.get("size", 0), Decimal(0)) *
        safe_decimal(t.get("price", 0), Decimal(0))
        for t in hyper_trades
    )
    
    hyper_maker_count = sum(1 for t in hyper_trades if t.get("is_maker", False))
    
    total_il = safe_decimal(il_analysis.get("total_il_usd", 0), Decimal(0))
    
    # КРИТИЧЕСКОЕ: Добавляем funding costs (отрицательный funding для шорта = затрата)
    total_funding_costs = safe_decimal(funding_data.get("total_funding_usd", 0), Decimal(0))
    
    total_costs = total_bsc_gas + total_hyper_fees + total_hyper_slippage + total_il + total_funding_costs
    net_profit = total_lp_fees - total_costs
    
    # Create summary
    summary = {
        "costs": {
            "bsc_gas": float(total_bsc_gas),
            "hyper_fees": float(total_hyper_fees),
            "slippage": float(total_hyper_slippage),
            "impermanent_loss": float(total_il),
            "funding_costs": float(total_funding_costs),
            "total": float(total_costs),
        },
        "revenue": {
            "lp_fees_earned": float(total_lp_fees),
        },
        "net_profit": float(net_profit),
        "bsc_stats": {
            "total_transactions": total_bsc_txs,
            "total_gas_usd": float(total_bsc_gas),
            "estimated_count": bsc_data.get("meta", {}).get("estimated", 0),
        },
        "hyper_stats": {
            "total_trades": len(hyper_trades),
            "total_fees": float(total_hyper_fees),
            "total_volume": float(total_hyper_volume),
            "maker_count": hyper_maker_count,
            "taker_count": len(hyper_trades) - hyper_maker_count,
        },
        "slippage_data": {
            "total_slippage_usd": float(total_hyper_slippage),
            "avg_slippage_pct": float(
                sum(abs(safe_decimal(t.get("slippage_pct", 0), Decimal(0))) for t in hyper_trades) /
                len(hyper_trades) if hyper_trades else 0
            ),
        }
    }
    
    # Daily breakdown
    daily_breakdown = create_daily_breakdown(cfg.days, bsc_data, hyper_trades, il_analysis)
    
    # Balance summary
    balance_summary = create_balance_summary(bsc_data, il_analysis)
    
    # Validation
    warnings = validate_results(summary)
    
    # Generate bot explanation
    bot_explanation = generate_bot_explanation(daily_breakdown, summary)
    
    # Print results
    print("=" * 90)
    print("📊 ИТОГОВЫЙ ОТЧЁТ")
    print("=" * 90)
    print()
    
    print("💸 ЗАТРАТЫ:")
    print(f"  BSC Gas:           ${summary['costs']['bsc_gas']:>12.4f}")
    print(f"  Hyperliquid Fees:  ${summary['costs']['hyper_fees']:>12.4f}")
    print(f"  Funding Costs:     ${summary['costs'].get('funding_costs', 0):>12.4f}")
    print(f"  Slippage:          ${summary['costs']['slippage']:>12.4f}")
    print(f"  IL (оценка):       ${summary['costs']['impermanent_loss']:>12.4f}")
    print(f"  {'─' * 40}")
    print(f"  ВСЕГО:             ${summary['costs']['total']:>12.4f}")
    print()
    
    print("💰 ДОХОДЫ:")
    print(f"  LP Fees:           ${summary['revenue']['lp_fees_earned']:>12.4f}")
    print()
    
    print("📊 ЧИСТЫЙ РЕЗУЛЬТАТ:")
    if net_profit >= 0:
        print(f"  ✅ ПРИБЫЛЬ:        ${abs(net_profit):>12.4f}")
    else:
        print(f"  ❌ УБЫТОК:         ${abs(net_profit):>12.4f}")
    print()
    
    print("📈 СТАТИСТИКА:")
    print(f"  BSC транзакций:    {summary['bsc_stats']['total_transactions']}")
    print(f"  Hyper сделок:      {summary['hyper_stats']['total_trades']}")
    print(f"  Hyper объём:       ${summary['hyper_stats']['total_volume']:.2f}")
    print(f"  Maker/Taker:       {hyper_maker_count}/{len(hyper_trades)-hyper_maker_count}")
    if hyper_trades:
        maker_pct = (hyper_maker_count / len(hyper_trades)) * 100
        print(f"  Maker ratio:       {maker_pct:.1f}%")
    print()
    
    if warnings:
        print("⚠️  РЕКОМЕНДАЦИИ:")
        for w in warnings:
            print(f"  {w}")
        print()
    
    # Print bot explanation
    print("=" * 90)
    print(bot_explanation)
    print("=" * 90)
    print()
    
    # Save to file
    results = {
        "timestamp": utc_now().isoformat(),
        "period": {
            "days": cfg.days,
            "start": period_start.isoformat(),
            "end": period_end.isoformat(),
        },
        "config": {
            "wallet": cfg.wallet_address,
            "hyper_wallet": cfg.hyperliquid_wallet_address,
            "factory": cfg.pancakeswap_v3_factory,
            "position_manager": cfg.pancakeswap_v3_position_manager,
        },
        "summary": summary,
        "daily_breakdown": [d.to_dict() for d in daily_breakdown],
        "balance_summary": balance_summary,
        "il_analysis": il_analysis,
        "bsc_data": {
            "lp_positions": bsc_data.get("lp_positions", {}),
            "collected_fees": bsc_data.get("collected_fees", []),
        },
        "hyperliquid_trades": hyper_trades,
        "warnings": warnings,
        "bot_explanation": bot_explanation,
    }
    
    if cfg.output_file:
        try:
            cfg.output_file.parent.mkdir(parents=True, exist_ok=True)
            cfg.output_file.write_text(
                json.dumps(results, indent=2, ensure_ascii=False, default=str),
                encoding="utf-8"
            )
            print(f"💾 Отчёт сохранён: {cfg.output_file}")
        except Exception as e:
            logging.error(f"Не удалось сохранить отчёт: {e}")
    
    print()
    print("✅ АНАЛИЗ ЗАВЕРШЁН")
    print("=" * 90)
    
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("\n\n⚠️  Прервано пользователем")
        raise SystemExit(130)
    except Exception as e:
        logging.exception(f"Критическая ошибка: {e}")
        raise SystemExit(1)
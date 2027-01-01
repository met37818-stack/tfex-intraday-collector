#!/usr/bin/env python3
"""
TFEX Market Data Collector & Persistent Session Worker
Fetches SET50 Spot Index, S50 Futures, and SET50 Options from Settrade Open API (v2)
and writes batch snapshots into Turso Cloud SQLite via HTTP Pipeline API (/v2/pipeline).

Supports:
- Persistent Session Worker Loop (--session): Runs continuous 1-minute collection
  during morning (09:45-12:30) and afternoon (13:45-16:55) sessions.
- Single Snapshot (--once): Captures 1 minute snapshot and exits.
- Telegram Checkpoint Inspection (--notify): Sends manual status report to Telegram.
"""

import os
import sys
import re
import html
import math
import time as pytime
import argparse
import logging
import threading
from datetime import datetime, time, timedelta
from typing import Dict, List, Optional, Tuple, Any, Set
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError as FuturesTimeoutError

import pytz
import requests
import settrade_v2.context as st_context
import settrade_v2.logger as st_logger
from settrade_v2 import Investor, config
from settrade_v2.context import RateLimit
from settrade_v2.errors import SettradeError
from options_archive import (
    build_daily_archive,
    build_google_drive_uploader,
    load_verified_dates,
    spool_options_rows,
    upload_and_verify_archive,
)

# ==============================================================================
# Logging Configuration
# ==============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("tfex_collector")

# Silence high-frequency per-symbol debug/error noise from Settrade SDK log wrapper
# (e.g. unlisted strikes legitimately throwing Symbol not found)
st_logger.logger.setLevel(logging.CRITICAL + 1)
logging.getLogger("settrade_v2").setLevel(logging.CRITICAL + 1)

# Timezone constant
BANGKOK_TZ = pytz.timezone("Asia/Bangkok")

# Strike grid used to address the SET50 option board. Deliberately wide: the
# worker subscribes to everything and lets unlisted strikes answer "not found",
# so a stale grid only costs a few wasted subscriptions.
STRIKE_STEP = 10
STRIKE_MIN = 750
STRIKE_MAX = 1350
STRIKE_ATM_RANGE = 250
DEFAULT_ATM_BASE = 920.0

# Options REST quote refresh defaults (used by --session background thread)
DEFAULT_OPTIONS_QUOTE_REFRESH_INTERVAL_SEC = 90.0
OPTIONS_QUOTE_REFRESH_WORKERS = 5
OPTIONS_QUOTE_REFRESH_MAX_RPS = 30.0

# Shared calendar helpers (tfex_common, pinned to a tag in requirements.txt).
from tfex_common.calendar import (  # noqa: E402
    SET_HOLIDAYS,
    get_contract_last_trading_day,  # noqa: F401 - re-exported for tests
    get_penultimate_business_day,  # noqa: F401 - re-exported for tests
    resolve_active_series_candidates,
)
# Telegram dispatch is shared too. BANGKOK_TZ stays local: it is a pytz zone used
# with .localize() in 20+ places, which the package's fixed-offset tzinfo lacks.
from tfex_common import lifecycle  # noqa: E402
from tfex_common.report import Report  # noqa: E402
from tfex_common.telegram import send_alert  # noqa: E402
from tfex_common.turso import execute_pipeline  # noqa: E402
from tfex_common.turso import normalize_url as normalize_turso_pipeline_url  # noqa: E402
from tfex_common.turso import parse_result as parse_turso_result  # noqa: E402
from tfex_common.turso import to_arg as to_turso_arg  # noqa: E402


def _redact_secrets(text: Any, *secrets: Optional[str]) -> str:
    """Scrub tokens, secrets, URLs, and explicit secret values from log/alert text."""
    cleaned = lifecycle.safe_error_text(str(text))
    for secret in secrets:
        val = (secret or "").strip()
        if len(val) >= 6:
            cleaned = cleaned.replace(val, "***")
    return cleaned


# The SET holiday table now comes from tfex_common.calendar, so this repo can no
# longer disagree with the EOD collector about whether a day is a trading session.

# Session schedule definitions (Asia/Bangkok)
SESSION_CONFIG = {
    "MORNING": {
        "name": "MORNING",
        "wakeup_start": time(9, 0),
        "pre_warm_time": time(9, 44, 30),
        "market_open": time(9, 45),
        "verify_holiday": time(9, 55),
        "market_close": time(12, 30),
        "cutoff_time": time(12, 30, 5),
        "session_end": time(12, 30, 10),
    },
    "AFTERNOON": {
        "name": "AFTERNOON",
        "wakeup_start": time(13, 0),
        "pre_warm_time": time(13, 44, 30),
        "market_open": time(13, 45),
        "verify_holiday": time(13, 55),
        "market_close": time(16, 55),
        "cutoff_time": time(16, 55, 5),
        "session_end": time(16, 55, 10),
    }
}

# ==============================================================================
# Performance & High-Throughput Connection Optimization (60 req/sec Market Data)
# ==============================================================================
# 1. Update settrade_v2 default RateLimit to Settrade Market Data specs (60 req/sec)
_orig_ratelimit_init = RateLimit.__init__
def _market_data_ratelimit_init(self, *args, **kwargs):
    _orig_ratelimit_init(self, *args, **kwargs)
    self.rate_per_second = 60
    self.remaining_per_second = 60
    self.rate_per_minute = 3600
    self.remaining_per_minute = 3600
try:
    RateLimit.__init__ = _market_data_ratelimit_init
except Exception as patch_err:  # pragma: no cover - depends on SDK internals
    logger.warning(f"[SETTRADE] Could not patch RateLimit defaults: {patch_err}")

# 2. Patch settrade_v2 with a persistent requests.Session and HTTPAdapter per thread
#    for HTTP Keep-Alive connection reuse without cross-thread pool races.
_thread_local = threading.local()


def _http_session() -> requests.Session:
    """One requests.Session and HTTPAdapter per thread."""
    session = getattr(_thread_local, "http", None)
    if session is None:
        session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=25,
            pool_maxsize=25,
            max_retries=1,
        )
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        _thread_local.http = session
    return session


def _patched_request(method: str, url: str, **kwargs):
    kwargs.setdefault("timeout", (5.0, 15.0))
    return _http_session().request(method=method, url=url, **kwargs)


st_context.request = _patched_request


class PacedRateLimiter:
    """
    Precision Token-Bucket style pacer to ensure concurrent threads
    smoothly stay below Settrade's 60 req/s gateway burst limit.
    """
    def __init__(self, max_rps: float = 45.0):
        self.interval = 1.0 / max_rps
        self.lock = threading.Lock()
        self.last_req_time = pytime.perf_counter()

    def acquire(self) -> None:
        with self.lock:
            now = pytime.perf_counter()
            elapsed = now - self.last_req_time
            if elapsed < self.interval:
                pytime.sleep(self.interval - elapsed)
            self.last_req_time = pytime.perf_counter()


# ==============================================================================
# 1. Trading Hours & Session Detection
# ==============================================================================
def detect_session_window(now_bkk: datetime) -> Optional[Dict[str, Any]]:
    """
    Identifies if current Asia/Bangkok time falls into MORNING or AFTERNOON worker window.
    - MORNING: 09:00 - 12:30:10 (Wakeup ~09:15, Pre-warm <=09:44:30, Open 09:45, Cutoff 12:30:05)
    - AFTERNOON: 13:00 - 16:55:10 (Wakeup ~13:15, Pre-warm <=13:44:30, Open 13:45, Cutoff 16:55:05)
    """
    curr_t = now_bkk.time()
    if time(9, 0) <= curr_t <= time(12, 30, 10):
        return SESSION_CONFIG["MORNING"]
    if time(13, 0) <= curr_t <= time(16, 55, 10):
        return SESSION_CONFIG["AFTERNOON"]
    return None


def is_tick_within_session(now_t: time) -> bool:
    """True only inside a continuous session: 09:45:00-12:30:05 or 13:45:00-16:55:05.

    The previous guard only rejected the lunch break and everything after
    16:55:05, so ticks arriving during the 09:00-09:44 pre-open window were
    recorded as snapshots.
    """
    return (time(9, 45) <= now_t <= time(12, 30, 5)) or (time(13, 45) <= now_t <= time(16, 55, 5))


def is_within_trading_hours(dt: datetime) -> Tuple[bool, str]:
    """
    Checks if current Asia/Bangkok time is within official TFEX trading sessions:
    - Monday to Friday only
    - Morning Session:   09:45 - 12:30:05
    - Afternoon Session: 13:45 - 16:55:05
    """
    weekday = dt.weekday()
    if weekday > 4:
        day_name = dt.strftime("%A")
        return False, f"Weekend ({day_name})"

    current_time = dt.time()
    morning_open = time(9, 45)
    morning_close = time(12, 30, 5)
    afternoon_open = time(13, 45)
    afternoon_close = time(16, 55, 5)

    if morning_open <= current_time <= morning_close:
        return True, "Morning Session (09:45 - 12:30)"
    if afternoon_open <= current_time <= afternoon_close:
        return True, "Afternoon Session (13:45 - 16:55)"

    return False, f"Outside sessions (Current time: {dt.strftime('%H:%M:%S')})"


# ==============================================================================
# 2. Dynamic TFEX Contract Resolution (Rollover Proof)
# ==============================================================================


def generate_all_active_strikes(atm_base: Optional[float] = None) -> List[int]:
    """
    Generates all active strike prices covering the entire TFEX trading board.
    Uses 10-point increments, covering 750 to 1350 and ATM ± 250 points.
    """
    min_strike = STRIKE_MIN
    max_strike = STRIKE_MAX
    if atm_base and atm_base > 0:
        atm_strike = round(atm_base / float(STRIKE_STEP)) * STRIKE_STEP
        min_strike = min(min_strike, int(atm_strike - STRIKE_ATM_RANGE))
        max_strike = max(max_strike, int(atm_strike + STRIKE_ATM_RANGE))

    min_strike = max(STRIKE_STEP, int(min_strike // STRIKE_STEP * STRIKE_STEP))
    max_strike = max(min_strike, int(max_strike // STRIKE_STEP * STRIKE_STEP))
    return list(range(min_strike, max_strike + STRIKE_STEP, STRIKE_STEP))


def generate_all_stream_symbols(
    front_series: str,
    next_series: str,
    futures_candidates: List[str],
    all_strikes: List[int]
) -> List[str]:
    """
    Generates all symbols across the entire active TFEX options and futures board.
    No strike is skipped: covers all candidate futures, plus all strikes for both
    Front and Next options series (Call and Put).
    """
    symbols: List[str] = []
    # 1. Futures
    for series_tag in futures_candidates:
        symbols.append(f"S50{series_tag}")

    # 2. Options (All strikes for Front and Next series)
    for opt_series in [front_series, next_series]:
        for k in all_strikes:
            symbols.append(f"S50{opt_series}C{k}")
            symbols.append(f"S50{opt_series}P{k}")

    return symbols


# ==============================================================================
# 3. Data Extraction Helpers
# ==============================================================================
def safe_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        f = float(val)
    except (ValueError, TypeError):
        return None
    if not math.isfinite(f):
        return None
    return f


def _sanitize_bid_ask(
    bid: Optional[float],
    ask: Optional[float],
    symbol: str = ""
) -> Tuple[Optional[float], Optional[float]]:
    """Normalize bid/ask <= 0 to None and clear crossed (bid > ask) quotes."""
    b = bid if (bid is not None and bid > 0) else None
    a = ask if (ask is not None and ask > 0) else None
    if b is not None and a is not None and b > a:
        logger.debug(f"[QUOTE GUARD] Cleared crossed quote for {symbol or 'unknown'}: bid={b} > ask={a}")
        return None, None
    return b, a


def extract_spot_data(raw: Dict[str, Any]) -> Dict[str, Optional[float]]:
    last = _first_non_none(raw, "last", "last_price", "lastPrice")
    vol = _first_non_none(raw, "total_volume", "totalVolume", "volume")
    val = _first_non_none(raw, "total_value", "totalValue", "value")
    return {
        "last": safe_float(last),
        "volume": safe_float(vol),
        "value": safe_float(val),
    }


def _first_non_none(d: Dict[str, Any], *keys: str) -> Any:
    for k in keys:
        if k in d and d[k] is not None:
            return d[k]
    return None


def extract_derivatives_data(raw: Dict[str, Any]) -> Dict[str, Optional[float]]:
    bid = _first_non_none(raw, "bid", "bid_price1", "bidPrice1", "best_bid")
    ask = _first_non_none(raw, "ask", "ask_price1", "askPrice1", "offer", "best_ask")
    bid_vol = _first_non_none(raw, "bid_vol", "bid_volume1", "bidVolume1", "bid_volume")
    ask_vol = _first_non_none(raw, "ask_vol", "ask_volume1", "askVolume1", "ask_volume")
    last = _first_non_none(raw, "last", "last_price", "lastPrice")
    vol = _first_non_none(raw, "total_volume", "totalVolume", "volume")
    oi = _first_non_none(raw, "open_interest", "openInterest", "oi", "prior_oi")

    if "bids" in raw and isinstance(raw["bids"], list) and raw["bids"]:
        if bid is None:
            bid = raw["bids"][0].get("price")
        if bid_vol is None:
            bid_vol = raw["bids"][0].get("volume")
    if "asks" in raw and isinstance(raw["asks"], list) and raw["asks"]:
        if ask is None:
            ask = raw["asks"][0].get("price")
        if ask_vol is None:
            ask_vol = raw["asks"][0].get("volume")

    bid_f, ask_f = _sanitize_bid_ask(safe_float(bid), safe_float(ask), str(raw.get("symbol") or ""))
    bid_vol_f = safe_float(bid_vol)
    ask_vol_f = safe_float(ask_vol)

    return {
        "bid": bid_f,
        "ask": ask_f,
        "bid_vol": bid_vol_f if bid_vol_f is not None else 0.0,
        "ask_vol": ask_vol_f if ask_vol_f is not None else 0.0,
        "last": safe_float(last),
        "volume": safe_float(vol),
        "open_interest": safe_float(oi) if oi is not None else None
    }


# ==============================================================================
# 4. Turso Cloud SQLite HTTP Pipeline API (/v2/pipeline)
# ==============================================================================


# ==============================================================================
# Turso schema (created idempotently on every batch write)
# ==============================================================================
ddl_spot = """
CREATE TABLE IF NOT EXISTS spot_snapshots (
    id INTEGER PRIMARY KEY,
    captured_at_bkk TEXT NOT NULL,
    symbol TEXT NOT NULL,
    last REAL,
    volume REAL,
    value REAL,
    UNIQUE(symbol, captured_at_bkk)
);
"""
ddl_futures = """
CREATE TABLE IF NOT EXISTS futures_snapshots (
    id INTEGER PRIMARY KEY,
    captured_at_bkk TEXT NOT NULL,
    symbol TEXT NOT NULL,
    bid REAL,
    ask REAL,
    bid_vol REAL,
    ask_vol REAL,
    last REAL,
    volume REAL,
    open_interest REAL,
    UNIQUE(symbol, captured_at_bkk)
);
"""
ddl_options = """
CREATE TABLE IF NOT EXISTS options_snapshots (
    id INTEGER PRIMARY KEY,
    captured_at_bkk TEXT NOT NULL,
    symbol TEXT NOT NULL,
    series TEXT NOT NULL,
    strike REAL NOT NULL,
    option_type TEXT NOT NULL,
    bid REAL,
    ask REAL,
    bid_vol REAL,
    ask_vol REAL,
    last REAL,
    volume REAL,
    open_interest REAL,
    UNIQUE(symbol, captured_at_bkk)
);
"""
ddl_telegram_log = """
CREATE TABLE IF NOT EXISTS intraday_telegram_log (
    trade_date TEXT NOT NULL,
    checkpoint TEXT NOT NULL,
    notified_at_bkk TEXT NOT NULL,
    PRIMARY KEY (trade_date, checkpoint)
);
"""

ddl_tick_errors = """
CREATE TABLE IF NOT EXISTS intraday_tick_errors (
    id INTEGER PRIMARY KEY,
    trade_date TEXT NOT NULL,
    captured_at_bkk TEXT NOT NULL,
    session_name TEXT,
    error_type TEXT,
    error_message TEXT
);
"""

DDL_INDEXES: List[str] = [
    "CREATE INDEX IF NOT EXISTS idx_spot_snapshots_captured ON spot_snapshots(captured_at_bkk);",
    "CREATE INDEX IF NOT EXISTS idx_futures_snapshots_captured ON futures_snapshots(captured_at_bkk);",
    "CREATE INDEX IF NOT EXISTS idx_options_snapshots_captured ON options_snapshots(captured_at_bkk);",
    "CREATE INDEX IF NOT EXISTS idx_options_snapshots_series_captured ON options_snapshots(series, captured_at_bkk);",
    "CREATE INDEX IF NOT EXISTS idx_intraday_tick_errors_trade_date ON intraday_tick_errors(trade_date);",
]

DDL_STATEMENTS: List[str] = [ddl_spot, ddl_futures, ddl_options, ddl_telegram_log, ddl_tick_errors, *DDL_INDEXES]

_ensured_ddl_urls: Set[str] = set()
_ensured_ddl_lock = threading.Lock()


def ensure_ddl_statements(pipeline_url: str, auth_token: str) -> None:
    """Ensures all intraday tables and indexes exist once per pipeline_url per process."""
    with _ensured_ddl_lock:
        if pipeline_url in _ensured_ddl_urls:
            return
        reqs = [{"type": "execute", "stmt": {"sql": ddl.strip()}} for ddl in DDL_STATEMENTS]
        reqs.append({"type": "close"})
        query_turso_pipeline(pipeline_url, auth_token, reqs)
        _ensured_ddl_urls.add(pipeline_url)


_ensured_unique_urls: Set[str] = set()
_ensured_unique_skip_counts: Dict[str, int] = {}
_ensured_unique_lock = threading.Lock()

SNAPSHOT_TABLES: Tuple[str, ...] = ("spot_snapshots", "futures_snapshots", "options_snapshots")
UNIQUE_INDEX_DEDUP_CHUNK_SIZE: int = 5000
UNIQUE_INDEX_DEDUP_MAX_CHUNKS_PER_TABLE: int = 20
UNIQUE_INDEX_DEDUP_MAX_SECONDS: float = 45.0


def _affected_row_count(result_item: Dict[str, Any]) -> int:
    """Extract affected_row_count from a Turso Hrana execute result."""
    if not result_item or result_item.get("type") != "ok":
        return 0
    res_obj = result_item.get("response", {}).get("result", {})
    if "affected_row_count" in res_obj and res_obj["affected_row_count"] is not None:
        return int(res_obj["affected_row_count"])
    rows = _rows_from_result(result_item)
    if rows and "cnt" in rows[0]:
        return int(rows[0]["cnt"] or 0)
    return 0


def ensure_unique_snapshot_indexes(
    pipeline_url: str,
    auth_token: str,
    *,
    chunk_size: int = UNIQUE_INDEX_DEDUP_CHUNK_SIZE,
    max_chunks_per_table: int = UNIQUE_INDEX_DEDUP_MAX_CHUNKS_PER_TABLE,
    max_seconds: Optional[float] = UNIQUE_INDEX_DEDUP_MAX_SECONDS,
) -> Dict[str, Any]:
    """
    Verifies a unique index on (symbol, captured_at_bkk) exists for each snapshot
    table (including inline sqlite_autoindex_*), drops redundant legacy
    idx_*_sym_captured / duplicate uidx_*_sym_captured indexes, and for legacy
    tables missing uniqueness runs bounded chunked deduplication followed by
    per-table index creation.

    If a table hits max_chunks_per_table or max_seconds before deduplication
    converges (deleted == chunk_size), CREATE UNIQUE INDEX is deferred for that
    table and pipeline_url is not cached as complete so the next run resumes
    idempotently without stalling startup.
    """
    safe_chunk_size = max(1, int(chunk_size))
    safe_max_chunks = max(1, int(max_chunks_per_table))
    safe_max_seconds = None if max_seconds is None else max(0.0, float(max_seconds))

    report: Dict[str, Any] = {
        "skipped_cached": False,
        "cached_skip_runs": 0,
        "rows_affected": 0,
        "rows_affected_by_table": {},
        "indexes_dropped": [],
        "indexes_created": [],
        "tables_skipped": [],
        "tables_deferred": [],
        "idempotent_skip_count": 0,
        "chunks_executed": 0,
        "budget_exhausted": False,
    }

    with _ensured_unique_lock:
        if pipeline_url in _ensured_unique_urls:
            skip_runs = _ensured_unique_skip_counts.get(pipeline_url, 0) + 1
            _ensured_unique_skip_counts[pipeline_url] = skip_runs
            report["skipped_cached"] = True
            report["cached_skip_runs"] = skip_runs
            report["tables_skipped"] = list(SNAPSHOT_TABLES)
            report["idempotent_skip_count"] = len(SNAPSHOT_TABLES)
            logger.info(
                f"[SCHEMA] ensure_unique_snapshot_indexes skipped (cached): "
                f"rows_affected=0, dropped=0, created=0, "
                f"idempotent_skips={report['idempotent_skip_count']}, cached_skip_runs={skip_runs}"
            )
            return report

        ensure_ddl_statements(pipeline_url, auth_token)

        list_reqs = [
            {"type": "execute", "stmt": {"sql": f"PRAGMA index_list({tbl});"}}
            for tbl in SNAPSHOT_TABLES
        ]
        list_reqs.append({"type": "close"})
        list_res = query_turso_pipeline(pipeline_url, auth_token, list_reqs)

        table_indexes: Dict[str, List[Dict[str, Any]]] = {}
        unique_candidates: List[Tuple[str, str]] = []
        for idx_pos, tbl in enumerate(SNAPSHOT_TABLES):
            rows: List[Dict[str, Any]] = []
            if list_res and idx_pos < len(list_res) and list_res[idx_pos].get("type") == "ok":
                rows = _rows_from_result(list_res[idx_pos])
            table_indexes[tbl] = rows
            for r in rows:
                name = str(r.get("name") or "")
                if name and int(r.get("unique") or 0) == 1:
                    unique_candidates.append((tbl, name))

        unique_cols_map: Dict[Tuple[str, str], List[str]] = {}
        if unique_candidates:
            info_reqs = [
                {
                    "type": "execute",
                    "stmt": {"sql": 'PRAGMA index_info("' + idx_name.replace('"', '""') + '");'},
                }
                for _, idx_name in unique_candidates
            ]
            info_reqs.append({"type": "close"})
            info_res = query_turso_pipeline(pipeline_url, auth_token, info_reqs)
            for pos, (tbl, idx_name) in enumerate(unique_candidates):
                if info_res and pos < len(info_res) and info_res[pos].get("type") == "ok":
                    info_rows = _rows_from_result(info_res[pos])
                    info_rows.sort(key=lambda x: int(x.get("seqno") or 0))
                    unique_cols_map[(tbl, idx_name)] = [str(r.get("name") or "") for r in info_rows]

        drop_stmts: List[str] = []
        dropped_names: List[str] = []
        deferred_legacy_drops: Dict[str, str] = {}
        missing_tables: List[str] = []
        skipped_tables: List[str] = []

        for tbl in SNAPSHOT_TABLES:
            all_names = {str(r.get("name") or "") for r in table_indexes.get(tbl, [])}
            legacy_non_unique = f"idx_{tbl}_sym_captured"

            matching_unique = [
                idx_name
                for (t, idx_name), cols in unique_cols_map.items()
                if t == tbl and cols == ["symbol", "captured_at_bkk"]
            ]
            # Fallback if PRAGMA index_info returned empty in a minimal mock and wasn't inspected
            if not matching_unique:
                for r in table_indexes.get(tbl, []):
                    name = str(r.get("name") or "")
                    if (
                        name
                        and (tbl, name) not in unique_cols_map
                        and int(r.get("unique") or 0) == 1
                        and (
                            str(r.get("origin") or "") == "u"
                            or name == f"uidx_{tbl}_sym_captured"
                        )
                    ):
                        matching_unique.append(name)

            if not matching_unique:
                missing_tables.append(tbl)
                if legacy_non_unique in all_names:
                    deferred_legacy_drops[tbl] = legacy_non_unique
            else:
                skipped_tables.append(tbl)
                if legacy_non_unique in all_names:
                    drop_stmts.append(f"DROP INDEX IF EXISTS {legacy_non_unique};")
                    dropped_names.append(legacy_non_unique)
                legacy_uidx = f"uidx_{tbl}_sym_captured"
                has_other_unique = any(name != legacy_uidx for name in matching_unique)
                if legacy_uidx in all_names and has_other_unique:
                    drop_stmts.append(f"DROP INDEX IF EXISTS {legacy_uidx};")
                    dropped_names.append(legacy_uidx)

        report["tables_skipped"] = skipped_tables
        report["idempotent_skip_count"] = len(skipped_tables)

        if drop_stmts:
            drop_reqs = [{"type": "execute", "stmt": {"sql": sql}} for sql in drop_stmts]
            drop_reqs.append({"type": "close"})
            execute_pipeline(pipeline_url, auth_token, requests_list=drop_reqs, timeout=60, retry_on_read_timeout=False)
            report["indexes_dropped"] = list(dropped_names)
            logger.info(f"[SCHEMA] Dropped {len(dropped_names)} redundant snapshot index(es): {dropped_names}")

        started_at = pytime.monotonic()
        for tbl in missing_tables:
            dedup_sql = (
                f"DELETE FROM {tbl} WHERE id IN ("
                f"SELECT a.id FROM {tbl} a WHERE EXISTS ("
                f"SELECT 1 FROM {tbl} b WHERE b.symbol = a.symbol "
                f"AND b.captured_at_bkk = a.captured_at_bkk AND b.id > a.id"
                f") LIMIT {safe_chunk_size});"
            )
            tbl_deleted = 0
            tbl_chunks = 0
            tbl_complete = False

            for _ in range(safe_max_chunks):
                if safe_max_seconds is not None and (pytime.monotonic() - started_at) >= safe_max_seconds:
                    report["budget_exhausted"] = True
                    break
                res = execute_pipeline(
                    pipeline_url,
                    auth_token,
                    requests_list=[{"type": "execute", "stmt": {"sql": dedup_sql}}, {"type": "close"}],
                    timeout=60,
                    retry_on_read_timeout=False,
                )
                deleted = _affected_row_count(res[0]) if res else 0
                tbl_deleted += deleted
                tbl_chunks += 1
                report["chunks_executed"] += 1
                if deleted < safe_chunk_size:
                    tbl_complete = True
                    break

            report["rows_affected_by_table"][tbl] = tbl_deleted
            report["rows_affected"] += tbl_deleted

            if not tbl_complete:
                report["budget_exhausted"] = True
                report["tables_deferred"].append(tbl)
                logger.warning(
                    f"[SCHEMA] Deduplication budget reached for {tbl} "
                    f"(rows_affected={tbl_deleted}, chunks={tbl_chunks}, "
                    f"max_chunks={safe_max_chunks}, max_seconds={safe_max_seconds}); "
                    f"deferring CREATE UNIQUE INDEX to next run."
                )
                continue

            uidx_name = f"uidx_{tbl}_sym_captured"
            uidx_sql = f"CREATE UNIQUE INDEX IF NOT EXISTS {uidx_name} ON {tbl}(symbol, captured_at_bkk);"
            post_reqs = [{"type": "execute", "stmt": {"sql": uidx_sql}}]
            legacy_drop = deferred_legacy_drops.get(tbl)
            if legacy_drop:
                post_reqs.append({"type": "execute", "stmt": {"sql": f"DROP INDEX IF EXISTS {legacy_drop};"}})
            post_reqs.append({"type": "close"})
            execute_pipeline(
                pipeline_url,
                auth_token,
                requests_list=post_reqs,
                timeout=120,
                retry_on_read_timeout=False,
            )
            report["indexes_created"].append(uidx_name)
            if legacy_drop:
                report["indexes_dropped"].append(legacy_drop)
            logger.info(
                f"[SCHEMA] Deduplicated {tbl} (rows_affected={tbl_deleted}, chunks={tbl_chunks}) "
                f"and created unique index: {uidx_name}"
            )

        if not report["tables_deferred"]:
            _ensured_unique_urls.add(pipeline_url)
            _ensured_unique_skip_counts[pipeline_url] = 0

        logger.info(
            f"[SCHEMA] ensure_unique_snapshot_indexes summary: "
            f"rows_affected={report['rows_affected']}, "
            f"dropped={len(report['indexes_dropped'])} ({report['indexes_dropped']}), "
            f"created={len(report['indexes_created'])} ({report['indexes_created']}), "
            f"idempotent_skips={report['idempotent_skip_count']} ({report['tables_skipped']}), "
            f"deferred={len(report['tables_deferred'])} ({report['tables_deferred']}), "
            f"chunks={report['chunks_executed']}, budget_exhausted={report['budget_exhausted']}"
        )
        return report



DEFAULT_RETENTION_DAYS: Dict[str, int] = {
    "options_snapshots": 14,
    "futures_snapshots": 90,
    "spot_snapshots": 90,
}


def prune_old_intraday_snapshots(
    pipeline_url: str,
    auth_token: str,
    now_bkk: Optional[datetime] = None,
    retention_days: Optional[int] = None,
    batch_size: int = 5000,
    max_batches_per_table: int = 5,
    retention_by_table: Optional[Dict[str, int]] = None,
    require_verified_manifest: bool = True,
    manifest_dir: Optional[str] = None,
) -> int:
    """
    Chunked rolling retention pruning aligned with tfex-eod-collector:
    14 days for options_snapshots; 90 days for futures_snapshots and spot_snapshots
    (preserving 20-45d lookbacks needed by tfex-quant-analytics).

    Fail-closed gate: when ``require_verified_manifest=True`` (default),
    ``options_snapshots`` rows are NEVER deleted unless a verified Drive archive
    manifest exists for that exact ``trade_date`` strictly older than cutoff.
    """
    ref_dt = now_bkk or datetime.now(BANGKOK_TZ)
    policy = retention_by_table or DEFAULT_RETENTION_DAYS
    total_deleted = 0
    for tbl in ("options_snapshots", "futures_snapshots", "spot_snapshots"):
        days = int(retention_days) if retention_days is not None else int(policy.get(tbl, 90))
        cutoff_dt = ref_dt - timedelta(days=max(1, days))
        cutoff_date_str = cutoff_dt.strftime("%Y-%m-%d")
        cutoff_str = f"{cutoff_date_str} 00:00:00"

        if tbl == "options_snapshots" and require_verified_manifest:
            eff_manifest_dir = manifest_dir if manifest_dir is not None else os.environ.get("OPTIONS_ARCHIVE_DIR")
            eligible_dates = sorted(d for d in load_verified_dates(eff_manifest_dir) if d < cutoff_date_str)
            if not eligible_dates:
                logger.info(
                    f"[RETENTION] SKIPPED options_snapshots prune: fail-closed "
                    f"(no verified archive manifest older than {cutoff_date_str})."
                )
                continue
            for v_date in eligible_dates:
                next_day = (datetime.strptime(v_date, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d 00:00:00")
                day_start = f"{v_date} 00:00:00"
                for _ in range(max_batches_per_table):
                    del_sql = (
                        "DELETE FROM options_snapshots WHERE id IN ("
                        "SELECT id FROM options_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk < ? LIMIT ?);"
                    )
                    args = [to_turso_arg(day_start), to_turso_arg(next_day), to_turso_arg(int(batch_size))]
                    reqs = [
                        {"type": "execute", "stmt": {"sql": del_sql, "args": args}},
                        {"type": "close"},
                    ]
                    try:
                        res = execute_pipeline(pipeline_url, auth_token, requests_list=reqs, timeout=20, retry_on_read_timeout=False)
                        batch_cnt = _affected_row_count(res[0]) if res else 0
                        total_deleted += batch_cnt
                        if batch_cnt < batch_size:
                            break
                    except Exception as exc:
                        logger.warning(f"[RETENTION] Chunked prune failed on options_snapshots ({v_date}): {exc}")
                        break
            continue

        for _ in range(max_batches_per_table):
            del_sql = f"DELETE FROM {tbl} WHERE id IN (SELECT id FROM {tbl} WHERE captured_at_bkk < ? LIMIT ?);"
            args = [to_turso_arg(cutoff_str), to_turso_arg(int(batch_size))]
            reqs = [
                {"type": "execute", "stmt": {"sql": del_sql, "args": args}},
                {"type": "close"},
            ]
            try:
                res = execute_pipeline(pipeline_url, auth_token, requests_list=reqs, timeout=20, retry_on_read_timeout=False)
                batch_cnt = _affected_row_count(res[0]) if res else 0
                total_deleted += batch_cnt
                if batch_cnt < batch_size:
                    break
            except Exception as exc:
                logger.warning(f"[RETENTION] Chunked prune failed on {tbl}: {exc}")
                break
    if total_deleted > 0:
        logger.info(f"[RETENTION] Pruned {total_deleted:,} expired snapshot rows.")
    return total_deleted


def build_turso_pipeline_payload(
    spot_rows: List[Dict[str, Any]],
    futures_rows: List[Dict[str, Any]],
    options_rows: List[Dict[str, Any]]
) -> Dict[str, Any]:
    requests_list: List[Dict[str, Any]] = []
    has_writes = bool(spot_rows or futures_rows or options_rows)
    if has_writes:
        requests_list.append({"type": "execute", "stmt": {"sql": "BEGIN;"}})

    insert_spot_sql = """
    INSERT INTO spot_snapshots (captured_at_bkk, symbol, last, volume, value)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(symbol, captured_at_bkk) DO UPDATE SET
        last = COALESCE(excluded.last, spot_snapshots.last),
        volume = COALESCE(excluded.volume, spot_snapshots.volume),
        value = COALESCE(excluded.value, spot_snapshots.value)
    WHERE COALESCE(excluded.last, spot_snapshots.last) IS NOT spot_snapshots.last
       OR COALESCE(excluded.volume, spot_snapshots.volume) IS NOT spot_snapshots.volume
       OR COALESCE(excluded.value, spot_snapshots.value) IS NOT spot_snapshots.value;
    """
    for r in spot_rows:
        args = [
            to_turso_arg(r["captured_at_bkk"]),
            to_turso_arg(r["symbol"]),
            to_turso_arg(r["last"]),
            to_turso_arg(r["volume"]),
            to_turso_arg(r["value"]),
        ]
        requests_list.append({
            "type": "execute",
            "stmt": {"sql": insert_spot_sql.strip(), "args": args}
        })

    insert_futures_sql = """
    INSERT INTO futures_snapshots (captured_at_bkk, symbol, bid, ask, bid_vol, ask_vol, last, volume, open_interest)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(symbol, captured_at_bkk) DO UPDATE SET
        bid = COALESCE(excluded.bid, futures_snapshots.bid),
        ask = COALESCE(excluded.ask, futures_snapshots.ask),
        bid_vol = COALESCE(excluded.bid_vol, futures_snapshots.bid_vol),
        ask_vol = COALESCE(excluded.ask_vol, futures_snapshots.ask_vol),
        last = COALESCE(excluded.last, futures_snapshots.last),
        volume = COALESCE(excluded.volume, futures_snapshots.volume),
        open_interest = COALESCE(excluded.open_interest, futures_snapshots.open_interest)
    WHERE COALESCE(excluded.bid, futures_snapshots.bid) IS NOT futures_snapshots.bid
       OR COALESCE(excluded.ask, futures_snapshots.ask) IS NOT futures_snapshots.ask
       OR COALESCE(excluded.bid_vol, futures_snapshots.bid_vol) IS NOT futures_snapshots.bid_vol
       OR COALESCE(excluded.ask_vol, futures_snapshots.ask_vol) IS NOT futures_snapshots.ask_vol
       OR COALESCE(excluded.last, futures_snapshots.last) IS NOT futures_snapshots.last
       OR COALESCE(excluded.volume, futures_snapshots.volume) IS NOT futures_snapshots.volume
       OR COALESCE(excluded.open_interest, futures_snapshots.open_interest) IS NOT futures_snapshots.open_interest;
    """
    for r in futures_rows:
        args = [
            to_turso_arg(r["captured_at_bkk"]),
            to_turso_arg(r["symbol"]),
            to_turso_arg(r.get("bid")),
            to_turso_arg(r.get("ask")),
            to_turso_arg(r.get("bid_vol")),
            to_turso_arg(r.get("ask_vol")),
            to_turso_arg(r.get("last")),
            to_turso_arg(r.get("volume")),
            to_turso_arg(r.get("open_interest")),
        ]
        requests_list.append({
            "type": "execute",
            "stmt": {"sql": insert_futures_sql.strip(), "args": args}
        })

    insert_options_sql = """
    INSERT INTO options_snapshots (
        captured_at_bkk, symbol, series, strike, option_type, bid, ask, bid_vol, ask_vol, last, volume, open_interest
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(symbol, captured_at_bkk) DO UPDATE SET
        bid = COALESCE(excluded.bid, options_snapshots.bid),
        ask = COALESCE(excluded.ask, options_snapshots.ask),
        bid_vol = COALESCE(excluded.bid_vol, options_snapshots.bid_vol),
        ask_vol = COALESCE(excluded.ask_vol, options_snapshots.ask_vol),
        last = COALESCE(excluded.last, options_snapshots.last),
        volume = COALESCE(excluded.volume, options_snapshots.volume),
        open_interest = COALESCE(excluded.open_interest, options_snapshots.open_interest)
    WHERE COALESCE(excluded.bid, options_snapshots.bid) IS NOT options_snapshots.bid
       OR COALESCE(excluded.ask, options_snapshots.ask) IS NOT options_snapshots.ask
       OR COALESCE(excluded.bid_vol, options_snapshots.bid_vol) IS NOT options_snapshots.bid_vol
       OR COALESCE(excluded.ask_vol, options_snapshots.ask_vol) IS NOT options_snapshots.ask_vol
       OR COALESCE(excluded.last, options_snapshots.last) IS NOT options_snapshots.last
       OR COALESCE(excluded.volume, options_snapshots.volume) IS NOT options_snapshots.volume
       OR COALESCE(excluded.open_interest, options_snapshots.open_interest) IS NOT options_snapshots.open_interest;
    """
    for r in options_rows:
        args = [
            to_turso_arg(r["captured_at_bkk"]),
            to_turso_arg(r["symbol"]),
            to_turso_arg(r["series"]),
            to_turso_arg(r["strike"]),
            to_turso_arg(r["option_type"]),
            to_turso_arg(r.get("bid")),
            to_turso_arg(r.get("ask")),
            to_turso_arg(r.get("bid_vol")),
            to_turso_arg(r.get("ask_vol")),
            to_turso_arg(r.get("last")),
            to_turso_arg(r.get("volume")),
            to_turso_arg(r.get("open_interest")),
        ]
        requests_list.append({
            "type": "execute",
            "stmt": {"sql": insert_options_sql.strip(), "args": args}
        })

    if has_writes:
        requests_list.append({"type": "execute", "stmt": {"sql": "COMMIT;"}})
    requests_list.append({"type": "close"})
    return {"requests": requests_list}


TURSO_PIPELINE_BATCH_SIZE = 100
BASELINE_SESSION_CHECKPOINTS: Set[str] = {
    "09:45_MORNING_OPEN",
    "12:30_MIDDAY_CLOSE",
    "13:45_AFTERNOON_OPEN",
    "16:55_EVENING_CLOSE",
}


def chunk_turso_pipeline_payloads(
    spot_rows: List[Dict[str, Any]],
    futures_rows: List[Dict[str, Any]],
    options_rows: List[Dict[str, Any]],
    batch_size: int = TURSO_PIPELINE_BATCH_SIZE,
) -> List[Dict[str, Any]]:
    """Splits snapshot rows into bounded Turso pipeline payloads of at most batch_size rows each."""
    limit = max(1, int(batch_size))
    tagged: List[Tuple[str, Dict[str, Any]]] = (
        [("spot", r) for r in spot_rows]
        + [("futures", r) for r in futures_rows]
        + [("options", r) for r in options_rows]
    )
    if not tagged:
        return []
    payloads: List[Dict[str, Any]] = []
    for i in range(0, len(tagged), limit):
        chunk = tagged[i:i + limit]
        s_chunk = [r for kind, r in chunk if kind == "spot"]
        f_chunk = [r for kind, r in chunk if kind == "futures"]
        o_chunk = [r for kind, r in chunk if kind == "options"]
        payloads.append(build_turso_pipeline_payload(s_chunk, f_chunk, o_chunk))
    return payloads


def execute_turso_pipeline(pipeline_url: str, auth_token: str, payload: Dict[str, Any]) -> None:
    """
    Batch write adapter over tfex_common.turso.execute_pipeline().

    Uses retry_on_read_timeout=False so an ambiguous ReadTimeout after
    server-side commit does not retry and amplify rows_written.
    """
    try:
        execute_pipeline(
            pipeline_url,
            auth_token,
            payload=payload,
            timeout=30,
            retry_on_read_timeout=False,
        )
    except requests.RequestException as exc:
        logger.error(f"Turso network connection failed: {type(exc).__name__}")
        raise
    except RuntimeError as exc:
        logger.error(f"Turso pipeline failed: {exc}")
        raise
    logger.info("Turso HTTP pipeline batch write committed successfully.")


def ensure_database_schema(pipeline_url: str, auth_token: str) -> None:
    """Ensures bid_vol and ask_vol columns exist on futures_snapshots and options_snapshots."""
    alter_stmts = [
        "ALTER TABLE futures_snapshots ADD COLUMN bid_vol REAL;",
        "ALTER TABLE futures_snapshots ADD COLUMN ask_vol REAL;",
        "ALTER TABLE options_snapshots ADD COLUMN bid_vol REAL;",
        "ALTER TABLE options_snapshots ADD COLUMN ask_vol REAL;"
    ]
    for sql in alter_stmts:
        req = {"requests": [{"type": "execute", "stmt": {"sql": sql}}, {"type": "close"}]}
        try:
            query_turso_pipeline(pipeline_url, auth_token, req["requests"])
        except Exception as e:
            err_msg = str(e).lower()
            if "duplicate column" in err_msg or "already exists" in err_msg:
                continue
            logger.warning(f"[SCHEMA] Schema migration check failed for '{sql}': {e}")


def is_tick_changed(
    prev: Optional[Dict[str, Any]],
    curr: Dict[str, Any],
    include_depth: bool = True,
) -> bool:
    """
    Evaluates whether a market tick represents a meaningful change across 7 dimensions:
    - Best Bid price
    - Best Ask price
    - Best Bid volume (depth, when include_depth=True)
    - Best Ask volume (depth, when include_depth=True)
    - Last traded price
    - Cumulative traded volume
    - Open interest
    """
    if prev is None:
        return True
    if (
        prev.get("bid") != curr.get("bid")
        or prev.get("ask") != curr.get("ask")
        or prev.get("last") != curr.get("last")
        or prev.get("volume") != curr.get("volume")
        or prev.get("open_interest") != curr.get("open_interest")
    ):
        return True
    if include_depth:
        return (
            prev.get("bid_vol") != curr.get("bid_vol")
            or prev.get("ask_vol") != curr.get("ask_vol")
        )
    return False


def save_cdc_batch_to_turso(
    pipeline_url: str,
    auth_token: str,
    futures_rows: List[Dict[str, Any]],
    options_rows: List[Dict[str, Any]],
    spot_rows: Optional[List[Dict[str, Any]]] = None,
    batch_size: int = TURSO_PIPELINE_BATCH_SIZE,
) -> None:
    if not futures_rows and not options_rows and not spot_rows:
        return
    ensure_ddl_statements(pipeline_url, auth_token)
    for payload in chunk_turso_pipeline_payloads(
        spot_rows or [],
        futures_rows,
        options_rows,
        batch_size=batch_size,
    ):
        execute_turso_pipeline(pipeline_url, auth_token, payload)


# ==============================================================================
# 5. Turso Query Engine & Telegram Status Checkpoint Alerts
# ==============================================================================
def _rows_from_result(result_item: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Parse a single `results[]` entry into a list of column-keyed dicts via tfex_common.turso.parse_result."""
    cols, rows = parse_turso_result(result_item)
    return [dict(zip(cols, row)) for row in rows]


def query_turso_pipeline(pipeline_url: str, auth_token: str, requests_list: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Read adapter over tfex_common.turso.execute_pipeline() (returns raw results)."""
    return execute_pipeline(pipeline_url, auth_token, requests_list=requests_list, timeout=20)


_ensured_telegram_log_urls: Set[str] = set()


def ensure_telegram_log_table(pipeline_url: str, auth_token: str) -> None:
    try:
        ensure_ddl_statements(pipeline_url, auth_token)
        _ensured_telegram_log_urls.add(pipeline_url)
    except Exception as e:
        logger.warning(f"Could not verify intraday tables: {e}")


def record_intraday_tick_error(
    pipeline_url: str,
    auth_token: str,
    trade_date: str,
    captured_at: str,
    session_name: str,
    error_type: str,
    error_msg: str
) -> None:
    sql = """
    INSERT INTO intraday_tick_errors (trade_date, captured_at_bkk, session_name, error_type, error_message)
    VALUES (?, ?, ?, ?, ?);
    """
    args = [
        to_turso_arg(trade_date),
        to_turso_arg(captured_at),
        to_turso_arg(session_name),
        to_turso_arg(error_type),
        to_turso_arg(_redact_secrets(error_msg)[:300])
    ]
    reqs = [
        {"type": "execute", "stmt": {"sql": sql.strip(), "args": args}},
        {"type": "close"}
    ]
    try:
        execute_pipeline(pipeline_url, auth_token, requests_list=reqs, timeout=20, retry_on_read_timeout=False)
    except Exception as e:
        logger.warning(f"Failed to record tick error into intraday_tick_errors: {_redact_secrets(e)}")


def is_checkpoint_already_notified(pipeline_url: str, auth_token: str, trade_date: str, checkpoint: str) -> bool:
    sql = "SELECT COUNT(*) as cnt FROM intraday_telegram_log WHERE trade_date = ? AND checkpoint = ?;"
    args = [to_turso_arg(trade_date), to_turso_arg(checkpoint)]
    reqs = [
        {"type": "execute", "stmt": {"sql": sql, "args": args}},
        {"type": "close"}
    ]
    try:
        results = query_turso_pipeline(pipeline_url, auth_token, reqs)
        if results and results[0].get("type") == "ok":
            rows = _rows_from_result(results[0])
            if rows and (rows[0].get("cnt") or 0) > 0:
                return True
    except Exception as e:
        logger.warning(f"Error checking intraday_telegram_log for {checkpoint}: {e}")
    return False


def record_telegram_notification(
    pipeline_url: str,
    auth_token: str,
    trade_date: str,
    checkpoint: str,
    notified_at: str
) -> None:
    sql = """
    INSERT OR REPLACE INTO intraday_telegram_log (trade_date, checkpoint, notified_at_bkk)
    VALUES (?, ?, ?);
    """
    args = [
        to_turso_arg(trade_date),
        to_turso_arg(checkpoint),
        to_turso_arg(notified_at),
    ]
    reqs = [
        {"type": "execute", "stmt": {"sql": sql.strip(), "args": args}},
        {"type": "close"}
    ]
    try:
        execute_pipeline(pipeline_url, auth_token, requests_list=reqs, timeout=20, retry_on_read_timeout=False)
    except Exception as e:
        logger.error(f"Failed to record checkpoint {checkpoint} into intraday_telegram_log: {e}")


def _day_range_bounds(trade_date: str) -> Tuple[str, str]:
    """Return half-open [start, end) ISO bounds for a YYYY-MM-DD trade_date."""
    dt = datetime.strptime(trade_date, "%Y-%m-%d")
    return trade_date, (dt + timedelta(days=1)).strftime("%Y-%m-%d")


def has_intraday_data_for_date(pipeline_url: str, auth_token: str, trade_date: str) -> bool:
    try:
        day_start, day_end = _day_range_bounds(trade_date)
    except ValueError:
        logger.warning(f"Invalid trade_date passed to has_intraday_data_for_date: {trade_date!r}")
        return False
    sql = "SELECT 1 FROM spot_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk < ? LIMIT 1;"
    reqs = [
        {"type": "execute", "stmt": {"sql": sql, "args": [to_turso_arg(day_start), to_turso_arg(day_end)]}},
        {"type": "close"}
    ]
    try:
        results = query_turso_pipeline(pipeline_url, auth_token, reqs)
        if results and results[0].get("type") == "ok":
            rows = _rows_from_result(results[0])
            if rows:
                return True
    except Exception as e:
        logger.warning(f"Error checking intraday data existence for {trade_date}: {e}")
    return False


def is_worker_already_active(pipeline_url: str, auth_token: str, now_bkk: datetime, max_age_seconds: int = 180) -> bool:
    """
    Checks if another session worker has captured ticks in futures_snapshots today within the last max_age_seconds (default 3 min).
    Requires at least 2 distinct recent timestamps so a single --once snapshot does not block --session,
    and allows up to 30s of negative clock skew between runners.
    """
    today_str = now_bkk.strftime("%Y-%m-%d")
    tomorrow_str = (now_bkk + timedelta(days=1)).strftime("%Y-%m-%d")
    sql = """
    SELECT DISTINCT captured_at_bkk
    FROM futures_snapshots
    WHERE captured_at_bkk >= ? AND captured_at_bkk < ?
    ORDER BY captured_at_bkk DESC
    LIMIT 2;
    """
    reqs = [
        {"type": "execute", "stmt": {"sql": sql, "args": [to_turso_arg(today_str), to_turso_arg(tomorrow_str)]}},
        {"type": "close"}
    ]
    try:
        results = query_turso_pipeline(pipeline_url, auth_token, reqs)
        if results and results[0].get("type") == "ok":
            rows = _rows_from_result(results[0])
            recent_count = 0
            latest_ts_str = None
            latest_diff = None
            for row in rows:
                ts_val = row.get("captured_at_bkk")
                if not ts_val:
                    continue
                ts_str = str(ts_val)
                dt = BANGKOK_TZ.localize(datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S"))
                diff_sec = (now_bkk - dt).total_seconds()
                if -30 <= diff_sec < max_age_seconds:
                    recent_count += 1
                    if latest_ts_str is None:
                        latest_ts_str = ts_str
                        latest_diff = diff_sec
            if recent_count >= 2:
                logger.info(
                    f"[CONCURRENCY GUARD] Found active session snapshots (latest at {latest_ts_str}, "
                    f"{latest_diff:.0f}s ago < {max_age_seconds}s limit)."
                )
                return True
    except Exception as e:
        logger.warning(f"[CONCURRENCY GUARD] Warning checking active worker in Turso: {e}")
    return False


def get_latest_turso_trade_date(pipeline_url: str, auth_token: str) -> Optional[str]:
    sql = "SELECT SUBSTR(MAX(captured_at_bkk), 1, 10) as latest_dt FROM spot_snapshots;"
    reqs = [
        {"type": "execute", "stmt": {"sql": sql}},
        {"type": "close"}
    ]
    try:
        results = query_turso_pipeline(pipeline_url, auth_token, reqs)
        if results and results[0].get("type") == "ok":
            rows = _rows_from_result(results[0])
            if rows and rows[0].get("latest_dt"):
                return str(rows[0]["latest_dt"])
    except Exception as e:
        logger.warning(f"Error retrieving latest trade date: {e}")
    return None


def query_turso_intraday_stats(pipeline_url: str, auth_token: str, trade_date: str) -> Dict[str, Any]:
    try:
        dt = BANGKOK_TZ.localize(datetime.strptime(trade_date, "%Y-%m-%d"))
        safe_trade_date = trade_date
    except Exception:
        dt = datetime.now(BANGKOK_TZ)
        safe_trade_date = dt.strftime("%Y-%m-%d")
    cand_fut, front_opt, _ = resolve_active_series_candidates(dt)
    front_fut_symbol = f"S50{front_opt}"

    day_start_str, day_end_str = _day_range_bounds(safe_trade_date)
    day_start = to_turso_arg(day_start_str)
    day_end = to_turso_arg(day_end_str)
    morning_from = to_turso_arg(f"{safe_trade_date} 09:45:00")
    morning_to = to_turso_arg(f"{safe_trade_date} 12:30:05")
    afternoon_from = to_turso_arg(f"{safe_trade_date} 13:45:00")
    afternoon_to = to_turso_arg(f"{safe_trade_date} 16:55:05")
    date_arg = to_turso_arg(safe_trade_date)
    front_fut_arg = to_turso_arg(front_fut_symbol)

    # Every value is bound (?) rather than interpolated: these dates come from the
    # clock or from a value read back out of the database, and a single quote in
    # either would have rewritten the query.
    sql_queries: List[Tuple[str, List[Dict[str, Any]]]] = [
        # 0. spot stats
        ("SELECT COUNT(*) as spot_count, MIN(captured_at_bkk) as min_ts, MAX(captured_at_bkk) as max_ts "
         "FROM spot_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk < ?;", [day_start, day_end]),
        # 1. latest spot
        ("SELECT last, volume, value, captured_at_bkk FROM spot_snapshots "
         "WHERE captured_at_bkk >= ? AND captured_at_bkk < ? ORDER BY captured_at_bkk DESC LIMIT 1;", [day_start, day_end]),
        # 2. futures stats (indexed min/max id range estimate instead of full-day COUNT(*))
        ("SELECT CASE WHEN min_id IS NULL OR max_id IS NULL THEN 0 ELSE MAX(1, max_id - min_id + 1) END as fut_count "
         "FROM ("
         "SELECT "
         "(SELECT id FROM futures_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk < ? ORDER BY captured_at_bkk ASC, id ASC LIMIT 1) as min_id, "
         "(SELECT id FROM futures_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk < ? ORDER BY captured_at_bkk DESC, id DESC LIMIT 1) as max_id"
         ");", [day_start, day_end, day_start, day_end]),
        # 3. latest front futures (tier 3: front symbol with valid last price)
        ("SELECT symbol, last, bid, ask, volume, open_interest, captured_at_bkk "
         "FROM futures_snapshots "
         "WHERE symbol = ? AND captured_at_bkk >= ? AND captured_at_bkk < ? "
         "AND last IS NOT NULL AND last > 0 "
         "ORDER BY captured_at_bkk DESC LIMIT 1;", [front_fut_arg, day_start, day_end]),
        # 4. options stats (indexed min/max id range estimate instead of full-day COUNT(*))
        ("SELECT CASE WHEN min_id IS NULL OR max_id IS NULL THEN 0 ELSE MAX(1, max_id - min_id + 1) END as opt_count "
         "FROM ("
         "SELECT "
         "(SELECT id FROM options_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk < ? ORDER BY captured_at_bkk ASC, id ASC LIMIT 1) as min_id, "
         "(SELECT id FROM options_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk < ? ORDER BY captured_at_bkk DESC, id DESC LIMIT 1) as max_id"
         ");", [day_start, day_end, day_start, day_end]),
        # 5. morning bars
        ("SELECT COUNT(*) as morning_bars, MIN(captured_at_bkk) as min_morning, MAX(captured_at_bkk) as max_morning "
         "FROM spot_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk <= ?;",
         [morning_from, morning_to]),
        # 6. afternoon bars
        ("SELECT COUNT(*) as afternoon_bars, MIN(captured_at_bkk) as min_afternoon, MAX(captured_at_bkk) as max_afternoon "
         "FROM spot_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk <= ?;",
         [afternoon_from, afternoon_to]),
        # 7. pragma page_count
        ("PRAGMA page_count;", []),
        # 8. pragma page_size
        ("PRAGMA page_size;", []),
        # 9. tick errors count
        ("SELECT COUNT(*) as err_count FROM intraday_tick_errors WHERE trade_date = ?;", [date_arg]),
        # 10. latest non-null positive OI for front futures today
        ("SELECT open_interest FROM futures_snapshots "
         "WHERE symbol = ? AND captured_at_bkk >= ? AND captured_at_bkk < ? AND open_interest IS NOT NULL AND open_interest > 0 "
         "ORDER BY captured_at_bkk DESC LIMIT 1;", [front_fut_arg, day_start, day_end]),
        # 11. latest front futures fallback (tier 2: front symbol, any last)
        ("SELECT symbol, last, bid, ask, volume, open_interest, captured_at_bkk "
         "FROM futures_snapshots "
         "WHERE symbol = ? AND captured_at_bkk >= ? AND captured_at_bkk < ? "
         "ORDER BY captured_at_bkk DESC LIMIT 1;", [front_fut_arg, day_start, day_end]),
        # 12. latest futures fallback (tier 1: any symbol with valid last price)
        ("SELECT symbol, last, bid, ask, volume, open_interest, captured_at_bkk "
         "FROM futures_snapshots "
         "WHERE captured_at_bkk >= ? AND captured_at_bkk < ? "
         "AND last IS NOT NULL AND last > 0 "
         "ORDER BY captured_at_bkk DESC LIMIT 1;", [day_start, day_end]),
        # 13. latest futures fallback (tier 0: any symbol, any last)
        ("SELECT symbol, last, bid, ask, volume, open_interest, captured_at_bkk "
         "FROM futures_snapshots "
         "WHERE captured_at_bkk >= ? AND captured_at_bkk < ? "
         "ORDER BY captured_at_bkk DESC LIMIT 1;", [day_start, day_end]),
    ]

    reqs = [
        {"type": "execute", "stmt": ({"sql": sql, "args": args} if args else {"sql": sql})}
        for sql, args in sql_queries
    ]
    reqs.append({"type": "close"})

    results = query_turso_pipeline(pipeline_url, auth_token, reqs)
    stats: Dict[str, Any] = {}

    def get_first_row(idx: int) -> Dict[str, Any]:
        if idx < len(results) and results[idx].get("type") == "ok":
            rows = _rows_from_result(results[idx])
            if rows:
                return rows[0]
        return {}

    # 0. Spot count and bounds
    r0 = get_first_row(0)
    stats["spot_count"] = r0.get("spot_count") or 0
    stats["min_ts"] = r0.get("min_ts") or "-"
    stats["max_ts"] = r0.get("max_ts") or "-"

    # 1. Latest spot
    r1 = get_first_row(1)
    stats["spot_last"] = r1.get("last")
    stats["spot_vol"] = r1.get("volume") or 0.0
    stats["spot_val"] = r1.get("value") or 0.0

    # 2. Futures stats
    r2 = get_first_row(2)
    stats["fut_count"] = r2.get("fut_count") or 0

    # 3. Latest front futures (with indexed fallback tiers 3 -> 2 -> 1 -> 0)
    r3 = get_first_row(3) or get_first_row(11) or get_first_row(12) or get_first_row(13)
    stats["fut_symbol"] = r3.get("symbol") or front_fut_symbol
    stats["fut_last"] = r3.get("last")
    stats["fut_bid"] = r3.get("bid")
    stats["fut_ask"] = r3.get("ask")
    r10 = get_first_row(10)
    stats["fut_oi"] = r10.get("open_interest") or r3.get("open_interest") or 0.0

    # If last traded price is None in r3, fall back to mid-price only for valid non-crossed quotes
    fb = safe_float(stats.get("fut_bid"))
    fa = safe_float(stats.get("fut_ask"))
    if stats["fut_last"] is None and fb is not None and fa is not None and fb > 0 and fa > 0 and fb <= fa:
        stats["fut_last"] = round((fb + fa) / 2.0, 2)

    # 4. Options stats
    r4 = get_first_row(4)
    stats["opt_count"] = r4.get("opt_count") or 0

    # 5. Morning bars
    r5 = get_first_row(5)
    stats["morning_bars"] = r5.get("morning_bars") or 0
    stats["min_morning"] = r5.get("min_morning") or "-"
    stats["max_morning"] = r5.get("max_morning") or "-"

    # 6. Afternoon bars
    r6 = get_first_row(6)
    stats["afternoon_bars"] = r6.get("afternoon_bars") or 0
    stats["min_afternoon"] = r6.get("min_afternoon") or "-"
    stats["max_afternoon"] = r6.get("max_afternoon") or "-"

    # 7 & 8. Database size & Turso 5 GB Quota
    r7 = get_first_row(7)
    r8 = get_first_row(8)
    page_count = r7.get("page_count") or 0
    page_size = r8.get("page_size") or 4096
    db_bytes = page_count * page_size
    db_mb = db_bytes / (1024.0 * 1024.0)
    quota_mb = 5120.0  # 5 GB free tier quota
    quota_pct = (db_mb / quota_mb) * 100.0

    stats["db_pages"] = page_count
    stats["db_bytes"] = db_bytes
    stats["db_mb"] = db_mb
    stats["quota_pct"] = quota_pct

    if db_bytes >= 1024 * 1024:
        db_raw_str = f"{db_mb:.2f} MB"
    else:
        db_raw_str = f"{db_bytes / 1024.0:.1f} KB"

    quota_warn = " 🚨 <b>ใกล้เต็มโควต้า 5 GB กรุณาเคลียร์ข้อมูลเก่า</b>" if quota_pct >= 80.0 else ""
    stats["db_size_str"] = f"{db_raw_str} ({quota_pct:.2f}% ของโควต้า 5 GB){quota_warn}"

    # 9. Error count
    r9 = get_first_row(9)
    stats["error_count"] = r9.get("err_count") or 0

    return stats


def get_current_checkpoint(t: time) -> Optional[str]:
    """
    4-Checkpoint alert schedules:
    1. MORNING_OPEN: 10:00 (10:00 - 12:29:59) - Active across morning session once market opens
    2. MIDDAY_CLOSE: 12:30 (12:30 - 13:44:59) - Midday break report
    3. AFTERNOON_OPEN: 14:00 (14:00 - 16:54:59) - Active across afternoon session once market opens (15 min after 13:45 open)
    4. EVENING_CLOSE: 16:55 (16:55 - 18:30) - Full-day close summary
    """
    if time(10, 0) <= t < time(12, 30):
        return "MORNING_OPEN"
    if time(12, 30) <= t < time(13, 45):
        return "MIDDAY_CLOSE"
    if time(14, 0) <= t < time(16, 55):
        return "AFTERNOON_OPEN"
    if time(16, 55) <= t <= time(18, 30):
        return "EVENING_CLOSE"
    return None


def _bar_age_minutes(max_ts, now_bkk: datetime) -> Optional[float]:
    """
    Age of the newest bar in minutes, or None when there is no timestamp.

    The old message printed "Status: 🟢 Morning Session Active" from the clock alone,
    so a collector that had stopped receiving ticks still reported a healthy session.
    """
    if not max_ts or str(max_ts).strip() in ("-", ""):
        return None
    text = str(max_ts).strip()
    try:
        if len(text) >= 10 and text[4] == "-":
            dt = datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
            if dt.tzinfo is None:
                dt = BANGKOK_TZ.localize(dt)
        else:
            t = datetime.strptime(text, "%H:%M:%S" if text.count(":") == 2 else "%H:%M")
            dt = now_bkk.replace(hour=t.hour, minute=t.minute,
                                 second=getattr(t, "second", 0), microsecond=0)
    except ValueError:
        return None
    return max(0.0, (now_bkk - dt).total_seconds() / 60.0)


def _hhmm(value) -> str:
    """`2026-11-23 09:45` or `09:45:00` -> `09:45`; unchanged when no clock is found."""
    match = re.search(r"\d{1,2}:\d{2}", str(value or ""))
    return match.group(0) if match else str(value or "").strip()


def _short_thai_date(iso_date) -> str:
    """`2026-11-20` -> `20 พ.ย.` — falls back to the raw text when unparseable."""
    thai_months = ("ม.ค.", "ก.พ.", "มี.ค.", "เม.ย.", "พ.ค.", "มิ.ย.",
                   "ก.ค.", "ส.ค.", "ก.ย.", "ต.ค.", "พ.ย.", "ธ.ค.")
    text = str(iso_date or "").strip()
    try:
        dt = datetime.strptime(text[:10], "%Y-%m-%d")
    except ValueError:
        return text
    return f"{dt.day} {thai_months[dt.month - 1]}"


MORNING_EXPECTED_BARS = 166   # 09:45-12:30 inclusive
AFTERNOON_EXPECTED_BARS = 191 # 13:45-16:55 inclusive
FULL_DAY_EXPECTED_BARS = MORNING_EXPECTED_BARS + AFTERNOON_EXPECTED_BARS  # 357


def build_checkpoint_message(
    checkpoint: str,
    trade_date: str,
    now_bkk: datetime,
    stats: Dict[str, Any],
    is_manual: bool = False,
    cdc_stats: Optional[Dict[str, int]] = None
) -> str:
    """
    Scheduled Intraday status report in plain, readable Thai.
    Keeps honesty guards (stale bars, missing prices, zero futures, errors)
    without developer/CDC jargon.
    """
    topic_map = {
        "MORNING_OPEN": "เปิดเช้า",
        "MIDDAY_CLOSE": "พักเที่ยง",
        "AFTERNOON_OPEN": "เปิดบ่าย",
        "EVENING_CLOSE": "ปิดตลาด",
        "MANUAL_REPORT": "ตรวจ manual",
    }
    topic_desc = topic_map.get(checkpoint, checkpoint)
    is_close_report = checkpoint in ("MIDDAY_CLOSE", "EVENING_CLOSE")

    spot_count = stats.get("spot_count", 0)
    spot_last = stats.get("spot_last")
    fut_count = stats.get("fut_count", 0)
    fut_sym = stats.get("fut_symbol", "S50")
    fut_last = stats.get("fut_last")
    fut_oi = stats.get("fut_oi", 0.0)
    opt_count = stats.get("opt_count", 0)
    morning_bars = stats.get("morning_bars", 0)
    afternoon_bars = stats.get("afternoon_bars", 0)
    min_ts = stats.get("min_ts", "-")
    max_ts = stats.get("max_ts", "-")
    db_size = stats.get("db_size_str", "-")
    error_count = stats.get("error_count", 0)

    manual_tag = " · manual" if is_manual else ""
    lines = [
        f"📡 <b>[Intraday] {topic_desc} · {_short_thai_date(trade_date)} ({now_bkk.strftime('%H:%M')} น.{manual_tag})</b>"
    ]

    # ---- สถานะหลัก (อ่านปุ๊บรู้เลยว่าปกติหรือมีปัญหา)
    age = _bar_age_minutes(max_ts, now_bkk)
    issues = []
    if spot_count > 0 and fut_count == 0:
        issues.append("Futures ยังไม่เข้า (0 แถว)")
    if error_count:
        issues.append(f"พบ error {error_count} ครั้ง")

    if checkpoint == "MIDDAY_CLOSE":
        m_pct = min(100.0, (morning_bars / float(MORNING_EXPECTED_BARS)) * 100.0) if morning_bars else 0.0
        if issues:
            status_line = f"🔴 ผิดปกติ: {' · '.join(issues)}"
        elif m_pct >= 99.0:
            status_line = "🟢 เก็บข้อมูลรอบเช้าครบถ้วน"
        else:
            status_line = f"🟡 เก็บข้อมูลรอบเช้าได้บางส่วน ({morning_bars}/{MORNING_EXPECTED_BARS} นาที)"
    elif checkpoint == "EVENING_CLOSE":
        pct = min(100.0, (spot_count / float(FULL_DAY_EXPECTED_BARS)) * 100.0) if spot_count else 0.0
        if issues:
            status_line = f"🔴 ผิดปกติ: {' · '.join(issues)}"
        elif pct >= 99.0:
            status_line = "🟢 เก็บข้อมูลครบทั้งวัน"
        elif pct >= 90.0:
            status_line = f"🟡 เก็บข้อมูลได้บางส่วน ({spot_count}/{FULL_DAY_EXPECTED_BARS} นาที)"
        else:
            status_line = f"🚨 เก็บข้อมูลไม่ครบ ({spot_count}/{FULL_DAY_EXPECTED_BARS} นาที)"
    else:
        if issues:
            status_line = f"🔴 ผิดปกติ: {' · '.join(issues)}"
        elif age is None:
            status_line = "⚪ ยังไม่มีข้อมูลบาร์"
        elif age <= 5.0:
            status_line = "🟢 เก็บข้อมูลปกติ"
        else:
            status_line = f"🟡 บาร์ล่าสุดค้างมา {age:.0f} นาที (อาจไม่มี tick เข้า)"

    lines.append(f"สถานะ: <b>{status_line}</b>")
    lines.append("")

    # ---- ราคาตลาดล่าสุด
    spot_txt = f"<code>{float(spot_last):.2f}</code>" if spot_last is not None else "<i>ยังไม่พร้อม</i>"
    if fut_last is not None:
        oi_txt = f" (OI {float(fut_oi):,.0f})" if fut_oi else ""
        fut_txt = f"<code>{float(fut_last):.2f}</code>{oi_txt}"
    else:
        fut_txt = "<i>ยังไม่พร้อม</i>"
    lines.append(f"• <b>SET50:</b> {spot_txt} | <b>{fut_sym}:</b> {fut_txt}")

    # ---- ความครบถ้วนของเวลา
    span = f"{_hhmm(min_ts)}–{_hhmm(max_ts)}"
    if is_close_report:
        close_pct = min(100.0, (spot_count / float(FULL_DAY_EXPECTED_BARS)) * 100.0) if spot_count else 0.0
        bars_txt = f"<b>{spot_count}</b>/{FULL_DAY_EXPECTED_BARS} นาที ({close_pct:.1f}%) · {span}"
        if checkpoint == "MIDDAY_CLOSE":
            m_pct = min(100.0, (morning_bars / float(MORNING_EXPECTED_BARS)) * 100.0) if morning_bars else 0.0
            bars_txt += f" (เช้า {morning_bars}/{MORNING_EXPECTED_BARS} · {m_pct:.0f}%)"
        else:
            bars_txt += f" (เช้า {morning_bars} · บ่าย {afternoon_bars})"
    else:
        bars_txt = f"<b>{spot_count}</b> นาที · {span}"
    lines.append(f"• <b>ความครบถ้วน:</b> เก็บได้ {bars_txt}")

    # ---- จำนวนข้อมูล & พื้นที่ DB
    lines.append(f"• <b>ข้อมูลที่บันทึก:</b> Spot {spot_count:,} · Futures {fut_count:,} · Options {opt_count:,} แถว")
    db_txt = db_size if (db_size and str(db_size).strip() != "-") else "<i>ยังไม่ทราบ</i>"
    lines.append(f"• <b>ฐานข้อมูล:</b> {db_txt}")

    return "\n".join(lines)


def send_telegram_message(bot_token: str, chat_id: str, message: str) -> bool:
    """
    Escapes the HTML then dispatches through tfex_common.telegram.send_alert().

    The escaping and the token-safe error handling live in the package (shared with
    the other three repos); this adapter keeps the local call sites and the
    escape=True semantics this collector has always used.
    """
    return send_alert(bot_token, chat_id, message, escape=True, timeout=15)


_last_critical_alert_time: float = 0.0
_critical_alert_lock = threading.Lock()

def send_critical_error_alert(
    telegram_bot_token: str,
    telegram_chat_id: str,
    error_title: str,
    error_detail: str,
    cooldown_seconds: int = 900
) -> bool:
    global _last_critical_alert_time
    if not telegram_bot_token or not telegram_chat_id:
        return False
    with _critical_alert_lock:
        now_time = pytime.time()
        if now_time - _last_critical_alert_time < cooldown_seconds:
            logger.info(f"[CRITICAL ALERT] Suppressed by rate limit cooldown ({now_time - _last_critical_alert_time:.0f}s < {cooldown_seconds}s).")
            return False
        _last_critical_alert_time = now_time

    now_bkk_str = datetime.now(BANGKOK_TZ).strftime("%Y-%m-%d %H:%M:%S")
    rep = Report(
        title="🚨 Intraday: CRITICAL FAILURE",
        subtitle=now_bkk_str,
        icon="",
        measured_heading=None,
        plan_heading=None,
        show_divider=False,
    )
    safe_title = html.escape(_redact_secrets(error_title, telegram_bot_token), quote=False)
    safe_detail = html.escape(_redact_secrets(error_detail, telegram_bot_token), quote=False)
    rep.add_measured(f"📏 <b>{safe_title}</b>")
    rep.add_measured(f"📏 <code>{safe_detail}</code>")
    rep.add_watch("ตรวจ Turso / Settrade Open API · alert ถัดไปถูกจำกัดด้วย cooldown 15 นาที")
    return send_telegram_message(telegram_bot_token, telegram_chat_id, rep.build_telegram())


def check_and_send_checkpoints(
    now_bkk: datetime,
    pipeline_url: str,
    turso_token: str,
    bot_token: str,
    chat_id: str,
    force_notify: bool = False,
    session_errors: int = 0,
    cdc_stats: Optional[Dict[str, int]] = None,
    notified_cache: Optional[Set[Tuple[str, str]]] = None,
) -> bool:
    if not bot_token or not chat_id:
        logger.warning("[TELEGRAM] Missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID. Checkpoint alerts skipped.")
        return False

    ensure_telegram_log_table(pipeline_url, turso_token)

    today_str = now_bkk.strftime("%Y-%m-%d")
    current_time = now_bkk.time()

    if force_notify:
        checkpoint = get_current_checkpoint(current_time) or "MANUAL_REPORT"
        target_date = today_str
        has_today = has_intraday_data_for_date(pipeline_url, turso_token, today_str)
        if not has_today:
            latest_dt = get_latest_turso_trade_date(pipeline_url, turso_token)
            if latest_dt:
                target_date = latest_dt
                logger.info(f"[NOTIFY] No intraday data for today ({today_str}). Falling back to latest trade date in Turso: {target_date}")
            else:
                logger.warning("[NOTIFY] Turso database contains no intraday data at all.")
                return False

        stats = query_turso_intraday_stats(pipeline_url, turso_token, target_date)
        if session_errors > 0:
            stats["error_count"] = max(stats.get("error_count", 0), session_errors)
        msg = build_checkpoint_message(checkpoint, target_date, now_bkk, stats, is_manual=True, cdc_stats=cdc_stats)
        logger.info(f"[NOTIFY] Sending Telegram report for {target_date} (Checkpoint: {checkpoint})...")
        return send_telegram_message(bot_token, chat_id, msg)

    # Automated schedule rules:
    # 1. Mon - Fri only
    if now_bkk.weekday() > 4:
        return False

    # 2. Determine checkpoint
    checkpoint = get_current_checkpoint(current_time)
    if not checkpoint:
        return False

    cp_key = (today_str, checkpoint)
    if notified_cache is not None and cp_key in notified_cache:
        return False

    # 3. Check de-duplication log
    if is_checkpoint_already_notified(pipeline_url, turso_token, today_str, checkpoint):
        logger.debug(f"[TELEGRAM] Checkpoint {checkpoint} for {today_str} already sent today. Skipping.")
        if notified_cache is not None:
            notified_cache.add(cp_key)
        return False

    # 4. Market-Open Data Guard
    if not has_intraday_data_for_date(pipeline_url, turso_token, today_str):
        logger.info(f"[TELEGRAM] Market-Open Data Guard: No intraday data collected for {today_str}. Skipping {checkpoint} alert.")
        return False

    # 5. Query stats & send
    stats = query_turso_intraday_stats(pipeline_url, turso_token, today_str)
    if session_errors > 0:
        stats["error_count"] = max(stats.get("error_count", 0), session_errors)
    msg = build_checkpoint_message(checkpoint, today_str, now_bkk, stats, is_manual=False, cdc_stats=cdc_stats)

    logger.info(f"[TELEGRAM] Triggering {checkpoint} alert for {today_str}...")
    success = send_telegram_message(bot_token, chat_id, msg)
    if success:
        now_ts_str = now_bkk.strftime("%Y-%m-%d %H:%M:%S")
        record_telegram_notification(pipeline_url, turso_token, today_str, checkpoint, now_ts_str)
        if notified_cache is not None:
            notified_cache.add(cp_key)
        logger.info(f"[TELEGRAM] Recorded checkpoint {checkpoint} for {today_str} into intraday_telegram_log.")
    return success


# ==============================================================================
# 6. Settrade Client Manager & Re-authentication
# ==============================================================================
class SettradeClientManager:
    """
    Manages Settrade Open API connection state, proactive re-authentication,
    and automatic recovery upon token expiration during long-running sessions.
    Also manages a RealtimeDataConnection Connection Pool (MQTT over WebSocket)
    to stream live Bid/Offer depth for 100% of all TFEX strikes without hitting topic limits.
    """
    def __init__(self, app_id: str, app_secret: str, broker_id: str, app_code: str, is_sandbox: bool):
        self.app_id = app_id
        self.app_secret = app_secret
        self.broker_id = broker_id
        self.app_code = app_code
        self.is_sandbox = is_sandbox
        self.investor: Optional[Investor] = None
        self.market_data: Any = None
        self.realtime_connections: List[Any] = []
        self.bid_offer_cache: Dict[str, Dict[str, Any]] = {}
        self.subscribed_topics: Set[str] = set()
        self.desired_topics: Set[str] = set()
        self._cache_lock = threading.Lock()
        self._conn_lock = threading.RLock()
        self.last_auth_time: float = 0.0
        # Symbol whose ticks are echoed to the log (the front future). Set by the
        # session worker once the active series is resolved, instead of hardcoding
        # a season code that goes stale at every rollover.
        self.debug_log_symbol: Optional[str] = None
        self.force_session: bool = False

        # Change Data Capture (CDC) State & Coalescing Buffer
        self.latest_market_state: Dict[str, Dict[str, Any]] = {}
        self.last_persisted_state: Dict[str, Dict[str, Any]] = {}
        self.coalesced_buffer: Dict[str, Dict[str, Any]] = {}
        self.last_depth_flush_at: Dict[str, float] = {}
        self.depth_debounce_seconds: float = 15.0
        self.last_tick_time: float = pytime.time()
        self.cdc_stats: Dict[str, int] = {
            "received": 0,
            "changed": 0,
            "deduped": 0,
            "flushes": 0,
            "rows_written": 0
        }

    def call_with_retry(self, fn, *args, max_attempts: int = 3, **kwargs):
        """
        Bounded exponential-backoff wrapper for Settrade REST calls.
        Retries transient network/429/5xx errors, invokes handle_auth_failure()
        once on 401/auth errors (re-binding fn to the refreshed market_data),
        and never retries SettradeError (unlisted symbol).
        """
        auth_retried = False
        last_exc: Optional[Exception] = None
        current_fn = fn
        fn_name = getattr(fn, "__name__", None)
        attempt = 0
        while attempt < max_attempts:
            attempt += 1
            try:
                return current_fn(*args, **kwargs)
            except SettradeError:
                raise
            except Exception as exc:
                last_exc = exc
                msg = str(exc).lower()
                is_auth_err = (
                    "401" in msg
                    or "unauthorized" in msg
                    or "token expired" in msg
                    or "invalid token" in msg
                )
                if is_auth_err and not auth_retried and self.app_id and self.app_secret:
                    auth_retried = True
                    try:
                        self.handle_auth_failure()
                        if fn_name and self.market_data is not None:
                            refreshed = getattr(self.market_data, fn_name, None)
                            if callable(refreshed):
                                current_fn = refreshed
                        # Allow one extra retry even if 401 occurred on the final attempt
                        if attempt >= max_attempts:
                            attempt = max_attempts - 1
                        continue
                    except Exception:
                        pass
                is_transient = isinstance(
                    exc, (requests.RequestException, TimeoutError, FuturesTimeoutError)
                ) or any(tok in msg for tok in ("429", "500", "502", "503", "504", "timeout"))
                if not is_transient or attempt >= max_attempts:
                    raise
                pytime.sleep(min(0.5 * (2 ** (attempt - 1)), 4.0))
        if last_exc is not None:
            raise last_exc

    def clear_session_cache(self) -> None:
        """
        Clears all in-memory CDC caches between sessions to prevent stale ticks
        from carrying over into new session baseline snapshots.
        """
        with self._cache_lock:
            self.latest_market_state.clear()
            self.last_persisted_state.clear()
            self.coalesced_buffer.clear()
            self.last_depth_flush_at.clear()
            self.bid_offer_cache.clear()
            logger.info("[CDC] Session caches cleared (latest_market_state, last_persisted_state, coalesced_buffer).")

    def stop_all_realtime(self) -> None:
        """Safely stops and disconnects all MQTT WebSocket connections in the pool."""
        with self._conn_lock:
            with self._cache_lock:
                for conn in self.realtime_connections:
                    try:
                        # The SDK only exposes the private _stop(); prefer a public
                        # name if a future version adds one.
                        stopper = getattr(conn, "stop", None) or getattr(conn, "_stop", None)
                        if callable(stopper):
                            stopper()
                    except Exception:
                        pass
                self.realtime_connections.clear()
                self.subscribed_topics.clear()

    def connect(self) -> None:
        with self._conn_lock:
            broker = self.broker_id
            if self.is_sandbox:
                config["environment"] = "uat"
                if not broker or broker.upper() == "SANDBOX":
                    broker = Investor.SANDBOX

            logger.info(f"[SETTRADE] Authenticating Open API (broker: {broker}, sandbox: {self.is_sandbox})...")
            try:
                self.investor = Investor(
                    app_id=self.app_id,
                    app_secret=self.app_secret,
                    broker_id=broker,
                    app_code=self.app_code,
                    is_auto_queue=False
                )
                self.market_data = self.investor.MarketData()
                self.last_auth_time = pytime.time()
                logger.info("[SETTRADE] Open API authentication successful.")

                with self._cache_lock:
                    prev_subs = list(self.desired_topics | self.subscribed_topics)
                self.stop_all_realtime()

                if prev_subs:
                    self.subscribe_symbols(prev_subs)

            except Exception as e:
                safe_err = _redact_secrets(e, self.app_secret, self.app_id)
                logger.error(f"[SETTRADE] Authentication failed: {safe_err}")
                raise RuntimeError(f"Settrade authentication failure: {safe_err}") from None

    def on_bid_offer(self, msg: Any) -> None:
        if not isinstance(msg, dict) or not msg.get("is_success"):
            return
        data = msg.get("data")
        if not isinstance(data, dict):
            return
        sym = data.get("symbol")
        if not sym:
            return

        bid1 = safe_float(data.get("bid_price1"))
        ask1 = safe_float(data.get("ask_price1"))
        bid1, ask1 = _sanitize_bid_ask(bid1, ask1, sym)
        bid_vol1 = safe_float(data.get("bid_volume1")) or 0.0
        ask_vol1 = safe_float(data.get("ask_volume1")) or 0.0
        last_p = safe_float(data.get("last"))
        vol = safe_float(data.get("total_volume"))
        if vol is None:
            vol = safe_float(data.get("volume"))

        now_bkk = datetime.now(BANGKOK_TZ)
        now_t = now_bkk.time()

        # Session guard: record ticks only inside the two continuous sessions (unless --force)
        if not self.force_session and not is_tick_within_session(now_t):
            return

        with self._cache_lock:
            prev_state = self.coalesced_buffer.get(sym) or self.last_persisted_state.get(sym) or self.latest_market_state.get(sym)
            if last_p is None and prev_state and prev_state.get("last") is not None:
                last_p = prev_state["last"]
            if (vol is None or vol == 0.0) and prev_state and prev_state.get("volume") is not None:
                vol = prev_state["volume"]
            prev_oi = (
                self.latest_market_state.get(sym, {}).get("open_interest")
                if sym in self.latest_market_state
                else None
            )
            if prev_oi is None and prev_state:
                prev_oi = prev_state.get("open_interest")

            ts_str = now_bkk.strftime("%Y-%m-%d %H:%M:%S")
            existing_ts = (prev_state or {}).get("captured_at_bkk") or ""
            if existing_ts > ts_str:
                ts_str = existing_ts

            now_epoch = pytime.time()
            current_tick = {
                "symbol": sym,
                "bid": bid1,
                "ask": ask1,
                "bid_vol": bid_vol1,
                "ask_vol": ask_vol1,
                "last": last_p,
                "volume": vol,
                "open_interest": prev_oi,
                "captured_at_bkk": ts_str,
                "updated_at": now_epoch,
            }

            self.last_tick_time = now_epoch
            self.cdc_stats["received"] += 1
            self.bid_offer_cache[sym] = current_tick
            self.latest_market_state[sym] = current_tick

            if is_tick_changed(prev_state, current_tick, include_depth=False):
                self.cdc_stats["changed"] += 1
                # Coalescing: keep only latest state per symbol in this 3s window
                self.coalesced_buffer[sym] = current_tick
            elif is_tick_changed(prev_state, current_tick, include_depth=True):
                last_depth_ts = self.last_depth_flush_at.get(sym, 0.0)
                if sym in self.coalesced_buffer or (now_epoch - last_depth_ts) >= self.depth_debounce_seconds:
                    self.cdc_stats["changed"] += 1
                    self.last_depth_flush_at[sym] = now_epoch
                    self.coalesced_buffer[sym] = current_tick
                else:
                    self.cdc_stats["deduped"] += 1
            else:
                self.cdc_stats["deduped"] += 1

        if self.debug_log_symbol and sym == self.debug_log_symbol:
            logger.info(f"[REALTIME STREAM] {sym}: Bid={bid1} (Vol={bid_vol1}), Ask={ask1} (Vol={ask_vol1})")

    def subscribe_symbols(self, symbols: List[str], max_per_conn: int = 35) -> None:
        """
        Subscribes to all symbols across a pool of RealtimeDataConnection instances.
        Each connection handles <= max_per_conn (default 35) topics, ensuring
        Settrade's per-connection limit (40) is NEVER exceeded while covering 100% of all strikes.
        Uses staggered handshake (250ms delay) to prevent connection storms.
        """
        with self._conn_lock:
            with self._cache_lock:
                self.desired_topics.update(symbols)
                if not self.investor:
                    return
                new_symbols = [s for s in symbols if s not in self.subscribed_topics]

            if not new_symbols:
                return

            chunks = [new_symbols[i:i + max_per_conn] for i in range(0, len(new_symbols), max_per_conn)]
            logger.info(
                f"[REALTIME POOL] Subscribing {len(new_symbols)} symbols across {len(chunks)} connection(s) "
                f"(Total tracked: {len(self.subscribed_topics) + len(new_symbols)})..."
            )

            for chunk_idx, chunk in enumerate(chunks):
                if chunk_idx > 0:
                    pytime.sleep(0.25)  # Staggered connect to avoid broker connection storms
                try:
                    rt_conn = self.investor.RealtimeDataConnection()
                    with self._cache_lock:
                        self.realtime_connections.append(rt_conn)
                    for sym in chunk:
                        try:
                            sub = rt_conn.subscribe_bid_offer(sym, self.on_bid_offer)
                            sub.start()
                            with self._cache_lock:
                                self.subscribed_topics.add(sym)
                        except Exception as sym_err:
                            logger.debug(f"[REALTIME] Subscription error for {sym}: {sym_err}")
                    logger.info(f"[REALTIME POOL] Connection #{len(self.realtime_connections)} streaming {len(chunk)} symbols.")
                except Exception as conn_err:
                    logger.warning(f"[REALTIME POOL] Failed to create connection for chunk #{chunk_idx}: {conn_err}")

    @staticmethod
    def _append_snapshot_row(
        it: Dict[str, Any],
        captured_at_bkk: str,
        futures_rows: List[Dict[str, Any]],
        options_rows: List[Dict[str, Any]],
    ) -> None:
        sym = it["symbol"]
        if sym.startswith("S50") and ("C" in sym[6:] or "P" in sym[6:]):
            m = re.match(r"^S50([A-Z]\d{2})([CP])(\d+)$", sym)
            if not m:
                logger.warning(f"[CDC] Skipping unparseable option symbol: {sym}")
                return
            ser, o_type, k_str = m.groups()
            options_rows.append({
                "captured_at_bkk": captured_at_bkk,
                "symbol": sym,
                "series": ser,
                "strike": float(k_str),
                "option_type": o_type,
                "bid": it.get("bid"),
                "ask": it.get("ask"),
                "bid_vol": it.get("bid_vol", 0.0),
                "ask_vol": it.get("ask_vol", 0.0),
                "last": it.get("last"),
                "volume": it.get("volume", 0.0),
                "open_interest": it.get("open_interest")
            })
        else:
            futures_rows.append({
                "captured_at_bkk": captured_at_bkk,
                "symbol": sym,
                "bid": it.get("bid"),
                "ask": it.get("ask"),
                "bid_vol": it.get("bid_vol", 0.0),
                "ask_vol": it.get("ask_vol", 0.0),
                "last": it.get("last"),
                "volume": it.get("volume", 0.0),
                "open_interest": it.get("open_interest")
            })

    def flush_coalesced_buffer(self, turso_pipeline_url: str, turso_token: str) -> int:
        """
        Flushes coalesced changes to Turso in a single batch.
        Caps writes at maximum 1 row per symbol per 3-second cycle.
        """
        with self._cache_lock:
            if not self.coalesced_buffer:
                return 0
            flushed_entries = [
                (sym, raw_it, dict(raw_it))
                for sym, raw_it in self.coalesced_buffer.items()
            ]

        futures_rows: List[Dict[str, Any]] = []
        options_rows: List[Dict[str, Any]] = []
        for _, _, it in flushed_entries:
            self._append_snapshot_row(it, it["captured_at_bkk"], futures_rows, options_rows)

        save_cdc_batch_to_turso(turso_pipeline_url, turso_token, futures_rows, options_rows)
        with self._cache_lock:
            for sym, raw_it, frozen_it in flushed_entries:
                self.last_persisted_state[sym] = frozen_it
                self.last_depth_flush_at[sym] = float(frozen_it.get("updated_at") or pytime.time())
                cur = self.coalesced_buffer.get(sym)
                if cur is raw_it and cur == frozen_it:
                    self.coalesced_buffer.pop(sym, None)
            self.cdc_stats["flushes"] += 1
            self.cdc_stats["rows_written"] += len(flushed_entries)
        return len(flushed_entries)

    def capture_baseline_snapshot(
        self,
        turso_pipeline_url: str,
        turso_token: str,
        checkpoint_name: str,
        max_stale_seconds: float = 1800.0,
        force_all: Optional[bool] = None,
        persist_stale_seconds: float = 1800.0,
    ) -> Tuple[int, int]:
        """
        Generates 100% of the baseline snapshot directly from in-memory state.
        Zero individual REST calls for options, staying 100% within Settrade rate limits!

        At session boundary checkpoints (or when force_all=True), all fresh symbols
        are persisted. At periodic heartbeats (force_all=False), only symbols that
        are unpersisted, changed since last_persisted_state, or whose last persisted
        state is older than persist_stale_seconds are written to Turso.
        """
        now_bkk = datetime.now(BANGKOK_TZ)
        ts_str = now_bkk.strftime("%Y-%m-%d %H:%M:%S")
        now_epoch = pytime.time()
        write_all = (checkpoint_name in BASELINE_SESSION_CHECKPOINTS) if force_all is None else bool(force_all)

        with self._cache_lock:
            cached_symbols: List[Dict[str, Any]] = []
            for sym, v in self.latest_market_state.items():
                if v.get("updated_at") is not None and (now_epoch - float(v["updated_at"])) > max_stale_seconds:
                    continue
                if not write_all:
                    prev = self.last_persisted_state.get(sym)
                    if prev is not None and not is_tick_changed(prev, v, include_depth=True):
                        last_persisted_ts = prev.get("updated_at")
                        if last_persisted_ts is None:
                            last_persisted_ts = self.last_depth_flush_at.get(sym)
                        if last_persisted_ts is not None and (now_epoch - float(last_persisted_ts)) < persist_stale_seconds:
                            continue
                cached_symbols.append(dict(v))

        if not cached_symbols:
            logger.warning(f"[BASELINE SNAPSHOT] No symbols eligible for checkpoint {checkpoint_name}.")
            return 0, 0

        futures_rows: List[Dict[str, Any]] = []
        options_rows: List[Dict[str, Any]] = []
        written_rows: List[Dict[str, Any]] = []
        for it in cached_symbols:
            before_count = len(futures_rows) + len(options_rows)
            self._append_snapshot_row(it, ts_str, futures_rows, options_rows)
            if (len(futures_rows) + len(options_rows)) > before_count:
                written_rows.append(it)

        if not futures_rows and not options_rows:
            return 0, 0

        save_cdc_batch_to_turso(turso_pipeline_url, turso_token, futures_rows, options_rows)
        with self._cache_lock:
            for row in written_rows:
                sym = row["symbol"]
                existing_persisted = self.last_persisted_state.get(sym)
                row_updated = float(row.get("updated_at") or now_epoch)
                prev_updated = (
                    float(existing_persisted.get("updated_at"))
                    if existing_persisted and existing_persisted.get("updated_at") is not None
                    else -1.0
                )
                if prev_updated > row_updated:
                    continue
                persisted = dict(row)
                persisted["captured_at_bkk"] = max(ts_str, (existing_persisted or {}).get("captured_at_bkk") or "")
                persisted["updated_at"] = max(now_epoch, row_updated)
                self.last_persisted_state[sym] = persisted
                self.last_depth_flush_at[sym] = max(self.last_depth_flush_at.get(sym, 0.0), now_epoch)
            self.cdc_stats["rows_written"] += (len(futures_rows) + len(options_rows))

        logger.info(
            f"[BASELINE SNAPSHOT] ✅ Checkpoint {checkpoint_name} captured at {ts_str}: "
            f"{len(futures_rows)} futures, {len(options_rows)} options written to Turso."
        )
        return len(futures_rows), len(options_rows)

    def reset_watchdog_timer(self) -> None:
        """Resets last_tick_time to now (e.g. at market open or after reconnect)."""
        with self._cache_lock:
            self.last_tick_time = pytime.time()

    def check_watchdog_health(self) -> Tuple[bool, float]:
        """Checks if WebSocket ticks are flowing. Returns (is_healthy, elapsed_seconds)."""
        with self._cache_lock:
            elapsed = pytime.time() - self.last_tick_time
        return (elapsed <= 15.0), elapsed

    def get_bid_offer(self, symbol: str) -> Tuple[Optional[float], Optional[float]]:
        with self._cache_lock:
            entry = self.bid_offer_cache.get(symbol)
            if entry:
                return entry.get("bid"), entry.get("ask")
            return None, None

    @staticmethod
    def _is_option_symbol(symbol: str) -> bool:
        return symbol.startswith("S50") and ("C" in symbol[6:] or "P" in symbol[6:])

    def refresh_options_quotes(
        self,
        max_workers: int = OPTIONS_QUOTE_REFRESH_WORKERS,
        max_rps: float = OPTIONS_QUOTE_REFRESH_MAX_RPS,
        limiter: Optional[PacedRateLimiter] = None,
    ) -> Dict[str, int]:
        """
        Periodically refreshes last, volume, and open_interest for active option
        symbols in latest_market_state via Settrade REST get_quote_symbol().
        Preserves live streaming Bid/Offer fields and only queues into
        coalesced_buffer when is_tick_changed() detects a real change.
        """
        stats = {"queried": 0, "updated": 0, "buffered": 0, "errors": 0}
        if self.market_data is None:
            return stats

        with self._cache_lock:
            option_symbols = [
                sym for sym in self.latest_market_state.keys()
                if self._is_option_symbol(sym)
            ]

        if not option_symbols:
            return stats

        pacer = limiter or PacedRateLimiter(max_rps=max_rps)
        worker_count = max(1, min(int(max_workers), len(option_symbols)))

        def _fetch_one(sym: str) -> Tuple[str, Optional[Dict[str, Optional[float]]], bool]:
            pacer.acquire()
            try:
                md = self.market_data
                if md is None:
                    return sym, None, True
                quote = self.call_with_retry(md.get_quote_symbol, sym)
                if not quote or not isinstance(quote, dict):
                    return sym, None, False
                return sym, extract_derivatives_data(quote), False
            except SettradeError:
                return sym, None, False
            except Exception as exc:
                logger.debug(f"[OPTIONS QUOTE] Refresh error for {sym}: {type(exc).__name__}: {exc}")
                return sym, None, True

        fetched: List[Tuple[str, Dict[str, Optional[float]]]] = []
        pool_timeout = max(30.0, len(option_symbols) / max(1.0, max_rps) + 25.0)
        executor = ThreadPoolExecutor(max_workers=worker_count)
        timed_out = False
        try:
            futures = [executor.submit(_fetch_one, sym) for sym in option_symbols]
            try:
                for fut in as_completed(futures, timeout=pool_timeout):
                    sym, fields, had_error = fut.result()
                    stats["queried"] += 1
                    if had_error:
                        stats["errors"] += 1
                    elif fields is not None:
                        fetched.append((sym, fields))
            except FuturesTimeoutError:
                timed_out = True
                unfinished = sum(1 for f in futures if not f.done())
                stats["errors"] += unfinished
                logger.warning(f"[OPTIONS QUOTE] Batch timed out after {pool_timeout:.1f}s ({unfinished} unfinished).")
        finally:
            executor.shutdown(wait=not timed_out, cancel_futures=timed_out)

        if not fetched:
            return stats

        with self._cache_lock:
            now_bkk = datetime.now(BANGKOK_TZ)
            ts_str = now_bkk.strftime("%Y-%m-%d %H:%M:%S")
            now_ts = pytime.time()

            for sym, fields in fetched:
                existing = self.latest_market_state.get(sym)
                if existing is None:
                    continue

                prev_state = (
                    self.coalesced_buffer.get(sym)
                    or self.last_persisted_state.get(sym)
                    or existing
                )
                updated = dict(existing)
                if fields.get("last") is not None:
                    updated["last"] = fields["last"]
                rest_vol = fields.get("volume")
                if rest_vol is not None and (rest_vol > 0.0 or updated.get("volume") is None):
                    updated["volume"] = rest_vol
                if fields.get("open_interest") is not None:
                    updated["open_interest"] = fields["open_interest"]

                if (
                    updated.get("last") != existing.get("last")
                    or updated.get("volume") != existing.get("volume")
                    or updated.get("open_interest") != existing.get("open_interest")
                ):
                    stats["updated"] += 1

                if is_tick_changed(prev_state, updated, include_depth=False):
                    existing_ts = existing.get("captured_at_bkk") or ""
                    updated["captured_at_bkk"] = max(ts_str, existing_ts)
                    updated["updated_at"] = now_ts
                    self.latest_market_state[sym] = updated
                    self.coalesced_buffer[sym] = updated
                    self.cdc_stats["changed"] += 1
                    stats["buffered"] += 1
                else:
                    self.latest_market_state[sym] = updated

        return stats

    def ensure_authenticated(self, max_age_seconds: float = 7200.0) -> None:
        """Proactively re-authenticates if token age exceeds max_age_seconds (default 2 hours)."""
        with self._conn_lock:
            if self.investor is None or (pytime.time() - self.last_auth_time) > max_age_seconds:
                logger.info("[SETTRADE] Token age threshold reached or uninitialized. Re-authenticating...")
                self.connect()

    def handle_auth_failure(self) -> None:
        """Forced re-authentication on auth-related exceptions."""
        with self._conn_lock:
            logger.warning("[SETTRADE] Authentication error encountered. Re-authenticating immediately...")
            self.connect()


# ==============================================================================
# 7. Worker Task for Option Quote Fetching
# ==============================================================================
def fetch_option_quote_task(
    market_data: Any,
    symbol: str,
    series: str,
    strike: float,
    opt_type: str,
    timestamp_bkk_str: str,
    limiter: Optional[PacedRateLimiter] = None,
    settrade_mgr: Optional[SettradeClientManager] = None,
    raise_on_error: bool = False,
) -> Optional[Dict[str, Any]]:
    if limiter:
        limiter.acquire()

    try:
        if settrade_mgr is not None and hasattr(settrade_mgr, "call_with_retry"):
            md = settrade_mgr.market_data or market_data
            quote = settrade_mgr.call_with_retry(md.get_quote_symbol, symbol)
        else:
            quote = market_data.get_quote_symbol(symbol)
        if quote:
            fields = extract_derivatives_data(quote)
            # Enrich with live streaming Bid/Ask if available, then re-sanitize crossed quotes
            if settrade_mgr:
                rt_bid, rt_ask = settrade_mgr.get_bid_offer(symbol)
                if rt_bid is not None:
                    fields["bid"] = rt_bid
                if rt_ask is not None:
                    fields["ask"] = rt_ask
                fields["bid"], fields["ask"] = _sanitize_bid_ask(fields["bid"], fields["ask"], symbol)

            return {
                "captured_at_bkk": timestamp_bkk_str,
                "symbol": symbol,
                "series": series,
                "strike": strike,
                "option_type": opt_type,
                "bid": fields["bid"],
                "ask": fields["ask"],
                "bid_vol": fields.get("bid_vol", 0.0),
                "ask_vol": fields.get("ask_vol", 0.0),
                "last": fields["last"],
                "volume": fields["volume"],
                "open_interest": fields["open_interest"]
            }
    except SettradeError:
        # Unlisted strike / instrument not traded today: expected, not a failure.
        return None
    except Exception as e:
        logger.warning(f"Option fetch error for {symbol}: {type(e).__name__}: {e}")
        if raise_on_error:
            raise
        return None
    return None


def collect_and_save_snapshot(
    market_data: Any,
    turso_pipeline_url: str,
    turso_token: str,
    workers: int,
    max_rps: float,
    timestamp_bkk_str: str,
    now_bkk: datetime,
    front_opt_series: str,
    next_opt_series: str,
    futures_candidates: List[str],
    settrade_mgr: Optional[SettradeClientManager] = None
) -> Tuple[int, int, int]:
    """
    Performs atomic 1-minute market snapshot collection (Spot, Futures, Options)
    and commits to Turso Cloud SQLite.
    Returns: (spot_count, futures_count, options_count)
    """
    spot_snapshots: List[Dict[str, Any]] = []
    futures_snapshots: List[Dict[str, Any]] = []
    options_snapshots: List[Dict[str, Any]] = []

    def _call(fn_name: str, *args, **kwargs):
        if settrade_mgr is not None and hasattr(settrade_mgr, "call_with_retry"):
            md = settrade_mgr.market_data or market_data
            return settrade_mgr.call_with_retry(getattr(md, fn_name), *args, **kwargs)
        return getattr(market_data, fn_name)(*args, **kwargs)

    # 1. Fetch SET50 Spot Index
    spot_price_ref: Optional[float] = None
    try:
        spot_fields: Optional[Dict[str, Optional[float]]] = None
        try:
            spot_res = _call("get_quote_symbol", "SET50")
            if spot_res and isinstance(spot_res, dict):
                extracted = extract_spot_data(spot_res)
                if extracted.get("last") is not None:
                    spot_fields = extracted
        except Exception:
            pass

        if spot_fields is None:
            candles = _call("get_candlestick", "SET50", interval="1m", limit=1)
            spot_fields = {
                "last": safe_float(candles["close"][-1]) if candles and candles.get("close") else None,
                "volume": safe_float(candles["volume"][-1]) if candles and candles.get("volume") else None,
                "value": safe_float(candles["value"][-1]) if candles and candles.get("value") else None,
            }

        spot_price_ref = spot_fields["last"]
        spot_snapshots.append({
            "captured_at_bkk": timestamp_bkk_str,
            "symbol": "SET50",
            "last": spot_fields["last"],
            "volume": spot_fields["volume"],
            "value": spot_fields["value"]
        })
        logger.info(f"SET50 Spot captured: Last={spot_fields['last']}, Volume={spot_fields['volume']}, Value={spot_fields['value']}")
    except Exception as e:
        logger.warning(f"Failed to fetch SET50 Spot: {e}")

    # 2. Discover and Fetch Active S50 Futures
    front_futures_price: Optional[float] = None
    for series_tag in futures_candidates:
        symbol = f"S50{series_tag}"
        try:
            quote = _call("get_quote_symbol", symbol)
            if quote:
                fields = extract_derivatives_data(quote)
                if settrade_mgr:
                    rt_bid, rt_ask = settrade_mgr.get_bid_offer(symbol)
                    if rt_bid is not None:
                        fields["bid"] = rt_bid
                    if rt_ask is not None:
                        fields["ask"] = rt_ask
                    fields["bid"], fields["ask"] = _sanitize_bid_ask(fields["bid"], fields["ask"], symbol)

                futures_snapshots.append({
                    "captured_at_bkk": timestamp_bkk_str,
                    "symbol": symbol,
                    "bid": fields["bid"],
                    "ask": fields["ask"],
                    "bid_vol": fields.get("bid_vol", 0.0),
                    "ask_vol": fields.get("ask_vol", 0.0),
                    "last": fields["last"],
                    "volume": fields["volume"],
                    "open_interest": fields["open_interest"]
                })
                logger.info(
                    f"Futures [{symbol}] captured: Last={fields['last']}, "
                    f"Bid={fields['bid']}, Ask={fields['ask']}, Vol={fields['volume']}, OI={fields['open_interest']}"
                )
                if front_futures_price is None and fields["last"] is not None:
                    front_futures_price = fields["last"]
        except SettradeError:
            logger.debug(f"Candidate futures symbol {symbol} is not active in market.")
        except Exception as e:
            logger.warning(f"Error querying futures symbol {symbol}: {e}")

    # 3. Fetch SET50 Options for All Active Strikes (Front & Next Series)
    atm_base = spot_price_ref or front_futures_price or DEFAULT_ATM_BASE
    all_strikes = generate_all_active_strikes(atm_base)

    # Subscribe ALL candidate symbols across the entire board to Realtime Streaming Pool
    if settrade_mgr:
        all_stream_symbols = generate_all_stream_symbols(
            front_series=front_opt_series,
            next_series=next_opt_series,
            futures_candidates=futures_candidates,
            all_strikes=all_strikes
        )
        settrade_mgr.subscribe_symbols(all_stream_symbols)

    option_targets: List[Tuple[str, str, float, str]] = []
    for opt_series in [front_opt_series, next_opt_series]:
        for strike in all_strikes:
            for opt_type in ["C", "P"]:
                symbol = f"S50{opt_series}{opt_type}{strike}"
                option_targets.append((symbol, opt_series, float(strike), opt_type))

    pacer = PacedRateLimiter(max_rps=max_rps)
    option_errors = 0
    pool_timeout = max(30.0, len(option_targets) / max(1.0, max_rps) + 25.0)
    executor = ThreadPoolExecutor(max_workers=workers)
    timed_out = False
    try:
        futures_tasks = [
            executor.submit(
                fetch_option_quote_task,
                market_data,
                sym,
                ser,
                stk,
                otp,
                timestamp_bkk_str,
                pacer,
                settrade_mgr,
                True,
            )
            for (sym, ser, stk, otp) in option_targets
        ]

        try:
            for future in as_completed(futures_tasks, timeout=pool_timeout):
                try:
                    result = future.result()
                    if result is not None:
                        options_snapshots.append(result)
                except Exception:
                    option_errors += 1
        except FuturesTimeoutError:
            timed_out = True
            unfinished = sum(1 for f in futures_tasks if not f.done())
            option_errors += unfinished
            logger.error(f"Option chain fetch timed out after {pool_timeout:.1f}s ({unfinished} unfinished).")
    finally:
        executor.shutdown(wait=not timed_out, cancel_futures=timed_out)

    if option_errors > 0:
        logger.error(
            f"Option chain partial failure at {timestamp_bkk_str}: "
            f"{option_errors}/{len(option_targets)} tasks failed (collected {len(options_snapshots)})."
        )
        record_intraday_tick_error(
            turso_pipeline_url,
            turso_token,
            now_bkk.strftime("%Y-%m-%d"),
            timestamp_bkk_str,
            "SNAPSHOT",
            "OPTION_CHAIN_PARTIAL_ERROR",
            f"{option_errors}/{len(option_targets)} option fetches failed",
        )
        if len(options_snapshots) == 0 and option_errors >= max(10, len(option_targets) // 2):
            raise RuntimeError(
                f"Option chain fetch failed ({option_errors}/{len(option_targets)} errors, 0 options collected)"
            )

    total_records = len(spot_snapshots) + len(futures_snapshots) + len(options_snapshots)
    logger.info(
        f"Snapshot summary at {timestamp_bkk_str}: Spot={len(spot_snapshots)}, "
        f"Futures={len(futures_snapshots)}, Options={len(options_snapshots)} (Total={total_records})"
    )

    if total_records == 0:
        logger.warning(f"No records collected during tick at {timestamp_bkk_str}. Skipping Turso write.")
        raise RuntimeError(f"Zero records collected from Settrade Open API at {timestamp_bkk_str} (Possible API Outage/Timeout)")

    # 4. Write to Turso via HTTP Pipeline (chunked to bound per-request size)
    ensure_unique_snapshot_indexes(turso_pipeline_url, turso_token)
    for payload in chunk_turso_pipeline_payloads(spot_snapshots, futures_snapshots, options_snapshots):
        execute_turso_pipeline(turso_pipeline_url, turso_token, payload)
    if options_snapshots and os.environ.get("OPTIONS_ARCHIVE_DIR"):
        try:
            spool_options_rows(
                options_snapshots,
                spool_dir=os.environ.get("OPTIONS_ARCHIVE_DIR"),
                session_part=os.environ.get("OPTIONS_ARCHIVE_SESSION_PART") or None,
            )
        except Exception as exc:
            logger.warning(f"[ARCHIVE] Local spool append failed (tick flush): {exc}")

    return len(spot_snapshots), len(futures_snapshots), len(options_snapshots)


# ==============================================================================
# 8. Pre-Market Standby & Holiday Early Exit Guards
# ==============================================================================
def wait_for_market_open(target_open_time: time, session_name: str) -> None:
    """
    If script is awakened before session market open (e.g. 09:15 or 13:45),
    logs standby status and sleeps precisely until target_open_time (:00 seconds).
    """
    now_bkk = datetime.now(BANGKOK_TZ)
    target_dt = now_bkk.replace(
        hour=target_open_time.hour,
        minute=target_open_time.minute,
        second=0,
        microsecond=0
    )
    if target_dt <= now_bkk:
        return

    total_wait_sec = (target_dt - now_bkk).total_seconds()
    logger.info(
        f"[SESSION] {session_name} worker awakened in pre-market standby window at {now_bkk.strftime('%H:%M:%S')}. "
        f"Waiting until market open at {target_open_time.strftime('%H:%M:%S')} ({total_wait_sec:.0f}s)..."
    )

    while True:
        current_bkk = datetime.now(BANGKOK_TZ)
        rem = (target_dt - current_bkk).total_seconds()
        if rem <= 0.05:
            break
        if rem > 60:
            mins_left = int(rem // 60)
            secs_left = int(rem % 60)
            logger.info(f"[PRE-MARKET] Standby for {session_name} open ({target_open_time.strftime('%H:%M:%S')})... {mins_left}m {secs_left}s remaining")
            pytime.sleep(min(rem - 1.0, 60.0))
        else:
            pytime.sleep(rem)
            break

    logger.info(f"[SESSION] Market open time reached ({datetime.now(BANGKOK_TZ).strftime('%H:%M:%S')}). Commencing 1-minute collection loop.")


def check_holiday_early_exit(
    market_data: Any,
    front_opt_series: str,
    now_bkk: datetime,
    settrade_mgr: Optional[SettradeClientManager] = None,
) -> bool:
    """
    10 minutes past market open (09:55 or 13:55), checks whether today's trading
    activity has started on Front Futures or SET50. If no active session candles exist,
    exits with code 3 (sys.exit(3)).
    Returns True if live market activity was verified, False if verification failed due to an API outage or missing data.
    """
    front_fut_symbol = f"S50{front_opt_series}"
    logger.info(f"[GUARD] Verifying live market activity on {front_fut_symbol} (10 min past market open)...")

    def _get_candle(sym: str):
        if settrade_mgr is not None and hasattr(settrade_mgr, "call_with_retry"):
            md = settrade_mgr.market_data or market_data
            return settrade_mgr.call_with_retry(md.get_candlestick, sym, interval="1m", limit=1)
        return market_data.get_candlestick(sym, interval="1m", limit=1)

    try:
        candles = _get_candle(front_fut_symbol)
        today_date = now_bkk.date()
        is_afternoon = now_bkk.time() >= time(13, 45)

        def _is_session_active(dt: datetime) -> bool:
            if dt.date() < today_date:
                return False
            if is_afternoon and dt.date() == today_date and dt.time() < time(13, 45):
                return False
            return True

        if candles and "time" in candles and candles["time"]:
            latest_ts = candles["time"][-1]
            candle_dt = datetime.fromtimestamp(latest_ts, BANGKOK_TZ)
            if not _is_session_active(candle_dt):
                # Cross-check SET50 spot index; transient error must NOT trigger exit 3
                spot_has_session = False
                spot_check_failed = False
                try:
                    spot_candles = _get_candle("SET50")
                    if spot_candles and "time" in spot_candles and spot_candles["time"]:
                        s_dt = datetime.fromtimestamp(spot_candles["time"][-1], BANGKOK_TZ)
                        if _is_session_active(s_dt):
                            spot_has_session = True
                except Exception as spot_err:
                    spot_check_failed = True
                    logger.warning(f"[GUARD] Transient error cross-checking SET50 candlestick: {spot_err}")

                if spot_check_failed:
                    return False

                if not spot_has_session:
                    # Exit 3, not 0: the calendar already ruled out a scheduled
                    # holiday, so "no trades today" is either an unscheduled
                    # closure or a data outage. Both need a human to look, and a
                    # zero exit reported the run as successful either way.
                    logger.error(
                        f"[GUARD] Market inactive 10 minutes after open ({now_bkk.strftime('%H:%M:%S')}): "
                        f"latest candle for {front_fut_symbol} is {candle_dt.strftime('%Y-%m-%d %H:%M')} and "
                        f"SET50 has no active session candle. Exiting with code 3 (unscheduled closure or data outage)."
                    )
                    sys.exit(3)

            logger.info(
                f"[GUARD] Live market verified: Latest 1m candle for {front_fut_symbol} is "
                f"{candle_dt.strftime('%Y-%m-%d %H:%M')}. Market is ACTIVE."
            )
            return True
        logger.warning(f"[GUARD] Empty candlestick response for {front_fut_symbol}; market activity not yet verified.")
        return False
    except Exception as e:
        logger.warning(f"[GUARD] Could not verify market activity via {front_fut_symbol}: {e}")
        return False


# ==============================================================================
# 9. Execution Modes: Session Worker Loop, Single Snapshot, Manual Notify
# ==============================================================================
def fetch_spot_snapshot(
    market_data: Any,
    timestamp_bkk_str: str,
    settrade_mgr: Optional[SettradeClientManager] = None,
) -> Optional[Dict[str, Any]]:
    def _call(fn, *args, **kwargs):
        if settrade_mgr is not None and hasattr(settrade_mgr, "call_with_retry"):
            return settrade_mgr.call_with_retry(fn, *args, **kwargs)
        return fn(*args, **kwargs)

    try:
        spot_fields = None
        try:
            spot_res = _call(market_data.get_quote_symbol, "SET50")
            if spot_res and isinstance(spot_res, dict):
                extracted = extract_spot_data(spot_res)
                if extracted.get("last") is not None:
                    spot_fields = extracted
        except Exception:
            pass

        if spot_fields is None:
            candles = _call(market_data.get_candlestick, "SET50", interval="1m", limit=1)
            spot_fields = {
                "last": safe_float(candles["close"][-1]) if candles and candles.get("close") else None,
                "volume": safe_float(candles["volume"][-1]) if candles and candles.get("volume") else None,
                "value": safe_float(candles["value"][-1]) if candles and candles.get("value") else None,
            }
        return {
            "captured_at_bkk": timestamp_bkk_str,
            "symbol": "SET50",
            "last": spot_fields["last"],
            "volume": spot_fields["volume"],
            "value": spot_fields["value"]
        }
    except Exception as e:
        logger.warning(f"[SPOT] Failed to fetch SET50 Spot: {e}")
        return None


def run_session_worker(
    settrade_mgr: SettradeClientManager,
    turso_pipeline_url: str,
    turso_token: str,
    telegram_bot_token: str,
    telegram_chat_id: str,
    workers: int,
    max_rps: float,
    force: bool = False
) -> None:
    now_bkk = datetime.now(BANGKOK_TZ)
    today_str = now_bkk.strftime("%Y-%m-%d")

    # 1. Calendar Holiday & Weekend Checks
    if not force:
        if now_bkk.weekday() > 4:
            logger.info(f"[GUARD] Weekend ({now_bkk.strftime('%A')}). Exiting gracefully (sys.exit(0)).")
            sys.exit(0)
        if today_str in SET_HOLIDAYS:
            logger.info(f"[GUARD] Today ({today_str}) is an official SET/TFEX exchange holiday. Exiting gracefully (sys.exit(0)).")
            sys.exit(0)

    # Concurrency Guard: Check if another worker is already actively capturing ticks
    if not force and is_worker_already_active(turso_pipeline_url, turso_token, now_bkk):
        print("Another worker is already active. Exiting cleanly.")
        logger.info("[GUARD] Another worker is already active. Exiting cleanly (sys.exit(0)).")
        sys.exit(0)

    # 2. Detect Session Window
    session_cfg = detect_session_window(now_bkk)
    if not session_cfg and not force:
        logger.info(
            f"[GUARD] Current time {now_bkk.strftime('%H:%M:%S')} is outside active session windows "
            f"(Morning: 09:00 - 12:30, Afternoon: 13:00 - 16:55). Exiting gracefully (sys.exit(0))."
        )
        sys.exit(0)

    forced_session_deadline: Optional[datetime] = None
    is_non_trading_day = now_bkk.weekday() > 4 or today_str in SET_HOLIDAYS
    if session_cfg and not (force and is_non_trading_day):
        session_name = session_cfg["name"]
        market_open_time = session_cfg["market_open"]
        verify_holiday_time = session_cfg["verify_holiday"]
        session_end_time = session_cfg["session_end"]
    else:
        # Force mode outside scheduled session windows or on weekends/holidays
        session_name = f"FORCED_{session_cfg['name']}" if session_cfg else "FORCED_AD_HOC"
        market_open_time = now_bkk.time()
        verify_holiday_time = time(23, 59, 59)
        session_end_time = (now_bkk + timedelta(minutes=10)).time()
        # A .time() comparison wraps at midnight; compare datetimes instead.
        forced_session_deadline = now_bkk + timedelta(minutes=10)
        logger.info(
            f"[SESSION] Running forced session ({session_name}) until "
            f"{forced_session_deadline.strftime('%Y-%m-%d %H:%M:%S')}"
        )

    logger.info(f"=== Starting TFEX Persistent Session Worker: {session_name} ===")
    logger.info(f"Market Open: {market_open_time.strftime('%H:%M:%S')} | Session End: {session_end_time.strftime('%H:%M:%S')}")

    # Clear in-memory caches from previous runs at initial startup
    settrade_mgr.clear_session_cache()
    settrade_mgr.force_session = bool(force)

    # 3. Connect to Settrade Open API
    try:
        settrade_mgr.connect()
    except Exception as e:
        logger.error(f"Cannot initialize Settrade Open API connection: {_redact_secrets(e, settrade_mgr.app_secret)}")
        sys.exit(1)

    # 4. Pre-warm: Ensure schema/unique indexes, prune old history, resolve contracts, and subscribe Realtime Pool
    now_bkk = datetime.now(BANGKOK_TZ)
    ensure_unique_snapshot_indexes(turso_pipeline_url, turso_token)
    prune_old_intraday_snapshots(turso_pipeline_url, turso_token, now_bkk=now_bkk)

    futures_candidates, front_opt_series, next_opt_series = resolve_active_series_candidates(now_bkk)
    front_fut_symbol = f"S50{front_opt_series}"
    settrade_mgr.debug_log_symbol = front_fut_symbol
    logger.info(f"[SESSION] Active Series: Front={front_opt_series} ({front_fut_symbol}), Next={next_opt_series}, Futures={futures_candidates}")

    current_atm_base = DEFAULT_ATM_BASE
    try:
        init_spot = settrade_mgr.call_with_retry(settrade_mgr.market_data.get_quote_symbol, "SET50")
        if init_spot and isinstance(init_spot, dict):
            init_last = extract_spot_data(init_spot).get("last")
            if init_last and init_last > 0:
                current_atm_base = init_last
    except Exception:
        pass

    all_strikes = generate_all_active_strikes(current_atm_base)
    all_symbols = generate_all_stream_symbols(
        front_series=front_opt_series,
        next_series=next_opt_series,
        futures_candidates=futures_candidates,
        all_strikes=all_strikes
    )
    state_lock = threading.Lock()
    logger.info(f"[PRE-WARM] Subscribing {len(all_symbols)} symbols (ATM={current_atm_base:.1f}) across WebSocket pool before market open...")
    settrade_mgr.subscribe_symbols(all_symbols)

    stop_event = threading.Event()

    # 3-Second Micro-Batch Coalescing Flush Thread
    def cdc_flush_loop():
        logger.info("[CDC FLUSH] Background micro-batch flush thread started (3.0s cycle).")
        consecutive_errors = 0
        while not stop_event.is_set():
            try:
                flushed = settrade_mgr.flush_coalesced_buffer(turso_pipeline_url, turso_token)
                consecutive_errors = 0
                if flushed > 0:
                    logger.debug(f"[CDC FLUSH] Flushed {flushed} coalesced changes to Turso.")
            except Exception as fe:
                consecutive_errors += 1
                safe_fe = _redact_secrets(fe, turso_token, telegram_bot_token)
                logger.warning(f"[CDC FLUSH] Error flushing buffer to Turso (attempt {consecutive_errors}): {safe_fe}")
                if consecutive_errors >= 3:
                    send_critical_error_alert(
                        telegram_bot_token,
                        telegram_chat_id,
                        error_title="Turso CDC Batch Flush Failed 3+ Consecutive Times",
                        error_detail=safe_fe
                    )
            stop_event.wait(3.0)
        logger.info("[CDC FLUSH] Background micro-batch flush thread exiting.")

    # 15-Second Active Watchdog Thread
    def cdc_watchdog_loop():
        logger.info("[CDC WATCHDOG] Active watchdog thread started (15.0s cycle).")
        consecutive_stalls = 0
        while not stop_event.is_set():
            stop_event.wait(15.0)
            if stop_event.is_set():
                break
            now_t = datetime.now(BANGKOK_TZ).time()
            in_market = (time(9, 45) <= now_t <= time(12, 30)) or (time(13, 45) <= now_t <= time(16, 55))
            if in_market:
                is_healthy, elapsed = settrade_mgr.check_watchdog_health()
                if is_healthy:
                    consecutive_stalls = 0
                else:
                    logger.warning(f"[WATCHDOG] ⚠️ WebSocket silence detected! No tick received for {elapsed:.1f}s during market hours.")
                    if elapsed > 30.0:
                        consecutive_stalls += 1
                        logger.error(
                            f"[WATCHDOG] Stream stalled for {elapsed:.1f}s (>30s, stall #{consecutive_stalls}). "
                            "Triggering auto-reconnect of Realtime Pool..."
                        )
                        try:
                            with state_lock:
                                current_subs = list(all_symbols)
                            with settrade_mgr._conn_lock:
                                if consecutive_stalls >= 2:
                                    settrade_mgr.handle_auth_failure()
                                else:
                                    settrade_mgr.stop_all_realtime()
                                    settrade_mgr.ensure_authenticated()
                                settrade_mgr.subscribe_symbols(current_subs)
                                settrade_mgr.reset_watchdog_timer()
                            logger.info("[WATCHDOG] Realtime Pool auto-reconnect complete.")
                        except Exception as recon_err:
                            safe_err = _redact_secrets(recon_err, settrade_mgr.app_secret, telegram_bot_token)
                            logger.error(f"[WATCHDOG] Reconnect error: {safe_err}")
                            send_critical_error_alert(
                                telegram_bot_token,
                                telegram_chat_id,
                                error_title="Settrade WebSocket Watchdog Auto-Reconnect Failed",
                                error_detail=safe_err
                            )
        logger.info("[CDC WATCHDOG] Active watchdog thread exiting.")

    options_refresh_interval = DEFAULT_OPTIONS_QUOTE_REFRESH_INTERVAL_SEC
    raw_interval = os.environ.get("OPTIONS_QUOTE_REFRESH_INTERVAL_SEC", "").strip()
    if raw_interval:
        try:
            options_refresh_interval = max(15.0, float(raw_interval))
        except ValueError:
            logger.warning(
                f"[OPTIONS QUOTE] Invalid OPTIONS_QUOTE_REFRESH_INTERVAL_SEC={raw_interval!r}; "
                f"using default {DEFAULT_OPTIONS_QUOTE_REFRESH_INTERVAL_SEC:.0f}s."
            )
    options_refresh_workers = max(1, min(workers, OPTIONS_QUOTE_REFRESH_WORKERS))
    options_refresh_rps = min(max_rps, OPTIONS_QUOTE_REFRESH_MAX_RPS)

    def options_quote_refresh_loop():
        logger.info(
            f"[OPTIONS QUOTE] Background REST quote refresh thread started "
            f"(interval={options_refresh_interval:.0f}s, workers={options_refresh_workers}, max_rps={options_refresh_rps:.0f})."
        )
        while not stop_event.wait(options_refresh_interval):
            now_t = datetime.now(BANGKOK_TZ).time()
            if not force and not is_tick_within_session(now_t):
                continue
            try:
                res = settrade_mgr.refresh_options_quotes(
                    max_workers=options_refresh_workers,
                    max_rps=options_refresh_rps,
                )
                if res["queried"] > 0:
                    logger.info(
                        f"[OPTIONS QUOTE] Refreshed {res['queried']} active options: "
                        f"updated={res['updated']}, buffered={res['buffered']}, errors={res['errors']}."
                    )
            except Exception as oe:
                logger.warning(f"[OPTIONS QUOTE] Unexpected refresh loop error: {oe}")
        logger.info("[OPTIONS QUOTE] Background REST quote refresh thread exiting.")

    if telegram_bot_token and telegram_chat_id:
        ensure_telegram_log_table(turso_pipeline_url, turso_token)

    flush_thread = threading.Thread(target=cdc_flush_loop, daemon=True, name="CDCFlushThread")
    watchdog_thread = threading.Thread(target=cdc_watchdog_loop, daemon=True, name="CDCWatchdogThread")
    options_refresh_thread = threading.Thread(
        target=options_quote_refresh_loop,
        daemon=True,
        name="OptionsQuoteRefreshThread",
    )
    minute_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="MinutePoll")
    flush_thread.start()
    watchdog_thread.start()
    options_refresh_thread.start()

    skip_final_flush = False
    session_error_count = 0
    notified_checkpoints: Set[Tuple[str, str]] = set()
    normal_exit = False

    def _poll_minute_bar(poll_ts: str, poll_fut_sym: str) -> None:
        nonlocal session_error_count, current_atm_base, all_strikes, all_symbols
        try:
            spot_row = fetch_spot_snapshot(settrade_mgr.market_data, poll_ts, settrade_mgr=settrade_mgr)
            if spot_row:
                save_cdc_batch_to_turso(turso_pipeline_url, turso_token, futures_rows=[], options_rows=[], spot_rows=[spot_row])
                spot_last = spot_row.get("last")
                new_syms: Optional[List[str]] = None
                if spot_last:
                    with state_lock:
                        if abs(float(spot_last) - current_atm_base) >= 100.0:
                            current_atm_base = float(spot_last)
                            all_strikes = generate_all_active_strikes(current_atm_base)
                            all_symbols = generate_all_stream_symbols(
                                front_series=front_opt_series,
                                next_series=next_opt_series,
                                futures_candidates=futures_candidates,
                                all_strikes=all_strikes,
                            )
                            new_syms = list(all_symbols)
                if new_syms:
                    settrade_mgr.subscribe_symbols(new_syms)
        except Exception as spot_err:
            with state_lock:
                session_error_count += 1
            logger.warning(f"[SPOT ERROR] Could not save SET50 Spot at {poll_ts}: {_redact_secrets(spot_err, turso_token)}")

        try:
            md = settrade_mgr.market_data
            if md is None:
                return
            fut_quote = settrade_mgr.call_with_retry(md.get_quote_symbol, poll_fut_sym)
            if fut_quote:
                fut_fields = extract_derivatives_data(fut_quote)
                if fut_fields.get("last") is not None:
                    with settrade_mgr._cache_lock:
                        now_ts = pytime.time()
                        fut_ts_str = datetime.now(BANGKOK_TZ).strftime("%Y-%m-%d %H:%M:%S")
                        existing = settrade_mgr.latest_market_state.get(poll_fut_sym)
                        existing_ts = (existing or {}).get("captured_at_bkk") or ""
                        safe_ts = max(fut_ts_str, existing_ts)
                        if existing is None:
                            st = {
                                "symbol": poll_fut_sym,
                                "captured_at_bkk": safe_ts,
                                "bid": fut_fields.get("bid"),
                                "ask": fut_fields.get("ask"),
                                "bid_vol": fut_fields.get("bid_vol", 0.0),
                                "ask_vol": fut_fields.get("ask_vol", 0.0),
                                "last": fut_fields.get("last"),
                                "volume": fut_fields.get("volume"),
                                "open_interest": fut_fields.get("open_interest"),
                                "updated_at": now_ts,
                            }
                        else:
                            st = dict(existing)
                            st["captured_at_bkk"] = safe_ts
                            st["updated_at"] = now_ts
                            st["last"] = fut_fields["last"]
                            if fut_fields.get("volume") is not None:
                                st["volume"] = fut_fields["volume"]
                            if fut_fields.get("open_interest") is not None:
                                st["open_interest"] = fut_fields["open_interest"]
                        settrade_mgr.latest_market_state[poll_fut_sym] = st

                        if poll_fut_sym in settrade_mgr.coalesced_buffer:
                            buf_entry = dict(settrade_mgr.coalesced_buffer[poll_fut_sym])
                            buf_entry["captured_at_bkk"] = max(safe_ts, buf_entry.get("captured_at_bkk") or "")
                            buf_entry["updated_at"] = now_ts
                            buf_entry["last"] = fut_fields["last"]
                            if fut_fields.get("volume") is not None:
                                buf_entry["volume"] = fut_fields["volume"]
                            if fut_fields.get("open_interest") is not None:
                                buf_entry["open_interest"] = fut_fields["open_interest"]
                            settrade_mgr.coalesced_buffer[poll_fut_sym] = buf_entry
                        else:
                            settrade_mgr.coalesced_buffer[poll_fut_sym] = dict(st)
                            settrade_mgr.cdc_stats["changed"] += 1
        except Exception as fut_err:
            logger.debug(f"[FUTURES QUOTE] Could not refresh {poll_fut_sym} quote: {fut_err}")

    try:
        # 5. Pre-Market Standby: Wait precisely until market open time (:00 seconds)
        now_bkk = datetime.now(BANGKOK_TZ)
        if not force and now_bkk.time() < market_open_time:
            logger.info(
                f"[PRE-WARM] Pre-warm complete before {market_open_time.strftime('%H:%M:%S')}. "
                f"WebSocket pool active ({len(settrade_mgr.realtime_connections)} conns, {len(settrade_mgr.subscribed_topics)} topics). "
                f"Standing by for market open..."
            )
            wait_for_market_open(market_open_time, session_name)
            # Note: Do NOT clear_session_cache() here so pre-warmed state is preserved for baseline!

        # Reset watchdog timer at market open so pre-market silence does not trigger false reconnect
        settrade_mgr.reset_watchdog_timer()

        # Re-check Concurrency Guard after market open standby
        now_bkk = datetime.now(BANGKOK_TZ)
        if not force and is_worker_already_active(turso_pipeline_url, turso_token, now_bkk):
            skip_final_flush = True
            print("Another worker is already active. Exiting cleanly.")
            logger.info("[GUARD] Another worker is already active. Exiting cleanly (sys.exit(0)).")
            sys.exit(0)

        market_verified = False
        triggered_baselines: Set[str] = set()
        last_spot_minute = -1
        last_checkpoint_eval_minute = -1
        last_holiday_check_minute = -1

        # 6. Session Worker Loop (1-second precision loop)
        logger.info(f"--- [CDC LOOP] Realtime Event Capture Loop Engaged (Session: {session_name}) ---")
        while True:
            loop_now = datetime.now(BANGKOK_TZ)
            loop_time = loop_now.time()

            # Check forced deadline even when force=True (--session --force)
            if forced_session_deadline is not None and loop_now >= forced_session_deadline:
                logger.info(
                    f"[SESSION] Reached forced session deadline "
                    f"({forced_session_deadline.strftime('%Y-%m-%d %H:%M:%S')}). Exiting gracefully."
                )
                break

            # Always enforce session cutoff even with --force on trading days so worker terminates cleanly
            if session_cfg is not None and forced_session_deadline is None:
                if session_name == "MORNING" and loop_time >= time(12, 30, 5):
                    logger.info("[SESSION] Reached morning cutoff time (12:30:05). Stopping capture.")
                    break
                elif session_name == "AFTERNOON" and loop_time >= time(16, 55, 5):
                    logger.info("[SESSION] Reached afternoon cutoff time (16:55:05). Stopping capture.")
                    break
                elif loop_time >= session_end_time:
                    logger.info(f"[SESSION] Reached session end time ({session_end_time.strftime('%H:%M:%S')}). Exiting gracefully.")
                    break

            # Proactive token re-auth check
            try:
                settrade_mgr.ensure_authenticated()
            except Exception as e:
                logger.warning(f"[SETTRADE] Proactive auth refresh warning: {_redact_secrets(e, settrade_mgr.app_secret)}")

            # 1-minute Spot & Front Futures Last Price capture (:00 second of every minute)
            if loop_now.minute != last_spot_minute and loop_now.second >= 0:
                last_spot_minute = loop_now.minute
                ts_str = loop_now.strftime("%Y-%m-%d %H:%M:%S")

                # Re-check expiry-day rollover past 16:30 ICT
                if loop_time >= time(16, 30):
                    new_cands, new_front, new_next = resolve_active_series_candidates(loop_now)
                    rollover_syms: Optional[List[str]] = None
                    with state_lock:
                        if new_front != front_opt_series or new_next != next_opt_series:
                            front_opt_series = new_front
                            next_opt_series = new_next
                            futures_candidates = new_cands
                            front_fut_symbol = f"S50{front_opt_series}"
                            settrade_mgr.debug_log_symbol = front_fut_symbol
                            all_symbols = generate_all_stream_symbols(
                                front_series=front_opt_series,
                                next_series=next_opt_series,
                                futures_candidates=futures_candidates,
                                all_strikes=all_strikes,
                            )
                            rollover_syms = list(all_symbols)
                    if rollover_syms is not None:
                        logger.info(f"[ROLLOVER] Active series rolled over to Front={new_front}, Next={new_next}")
                        minute_executor.submit(settrade_mgr.subscribe_symbols, rollover_syms)

                with state_lock:
                    poll_fut = front_fut_symbol
                minute_executor.submit(_poll_minute_bar, ts_str, poll_fut)

            # Baseline Snapshot Trigger (09:45, 12:30, 13:45, 16:55 + 30-min heartbeats)
            h, m = loop_time.hour, loop_time.minute
            ts_minute_key = f"{loop_now.strftime('%Y%m%d')}_{h:02d}{m:02d}"
            if ts_minute_key not in triggered_baselines:
                checkpoint_name = None
                is_session_checkpoint = False
                if h == 9 and m == 45:
                    checkpoint_name = "09:45_MORNING_OPEN"
                    is_session_checkpoint = True
                elif h == 12 and m == 30:
                    checkpoint_name = "12:30_MIDDAY_CLOSE"
                    is_session_checkpoint = True
                elif h == 13 and m == 45:
                    checkpoint_name = "13:45_AFTERNOON_OPEN"
                    is_session_checkpoint = True
                elif h == 16 and m == 55:
                    checkpoint_name = "16:55_EVENING_CLOSE"
                    is_session_checkpoint = True
                elif m in (15, 45):
                    in_market = (time(9, 45) <= loop_time <= time(12, 30)) or (time(13, 45) <= loop_time <= time(16, 55))
                    if in_market:
                        checkpoint_name = f"{h:02d}:{m:02d}_HEARTBEAT_30M"

                if checkpoint_name:
                    triggered_baselines.add(ts_minute_key)
                    try:
                        f_c, o_c = settrade_mgr.capture_baseline_snapshot(
                            turso_pipeline_url,
                            turso_token,
                            checkpoint_name,
                            force_all=is_session_checkpoint,
                        )
                        logger.info(f"[BASELINE] Saved baseline {checkpoint_name}: {f_c} fut, {o_c} opt.")
                    except Exception as b_err:
                        with state_lock:
                            session_error_count += 1
                        logger.error(f"[BASELINE ERROR] Failed to save baseline snapshot {checkpoint_name}: {_redact_secrets(b_err, turso_token)}")

            # 10-minute Holiday / Inactive market check
            if not market_verified and not force and loop_time >= verify_holiday_time and loop_now.minute != last_holiday_check_minute:
                last_holiday_check_minute = loop_now.minute
                with state_lock:
                    cur_front_series = front_opt_series
                if check_holiday_early_exit(settrade_mgr.market_data, cur_front_series, loop_now, settrade_mgr=settrade_mgr):
                    market_verified = True

            # Telegram in-session checkpoint alerts (MIDDAY_CLOSE/EVENING_CLOSE wait until post-teardown flush)
            if telegram_bot_token and telegram_chat_id:
                cp = get_current_checkpoint(loop_time)
                if cp in ("MIDDAY_CLOSE", "EVENING_CLOSE"):
                    cp = None
                cp_key = (loop_now.strftime("%Y-%m-%d"), cp) if cp else None
                if cp_key and cp_key not in notified_checkpoints and loop_now.minute != last_checkpoint_eval_minute:
                    last_checkpoint_eval_minute = loop_now.minute
                    with state_lock:
                        err_snapshot = session_error_count
                    try:
                        check_and_send_checkpoints(
                            loop_now, turso_pipeline_url, turso_token,
                            telegram_bot_token, telegram_chat_id, force_notify=False,
                            session_errors=err_snapshot,
                            cdc_stats=settrade_mgr.cdc_stats,
                            notified_cache=notified_checkpoints,
                        )
                    except Exception as e:
                        logger.warning(f"[TELEGRAM] Checkpoint alert error: {_redact_secrets(e, telegram_bot_token)}")

            # Sleep until next aligned 1-second boundary
            pytime.sleep(max(0.05, 1.0 - (pytime.time() % 1.0)))

        normal_exit = True
    finally:
        # Teardown: wait for in-flight minute polls BEFORE final flush
        stop_event.set()
        minute_executor.shutdown(wait=True, cancel_futures=False)
        flush_thread.join(timeout=5.0)
        watchdog_thread.join(timeout=5.0)
        options_refresh_thread.join(timeout=5.0)
        if not skip_final_flush:
            if not flush_thread.is_alive():
                try:
                    settrade_mgr.flush_coalesced_buffer(turso_pipeline_url, turso_token)
                except Exception as fe:
                    logger.warning(f"[TEARDOWN] Final flush error: {_redact_secrets(fe, turso_token)}")
            else:
                logger.warning("[TEARDOWN] CDCFlushThread still alive after 5.0s; skipping final flush to avoid concurrent write.")
        settrade_mgr.stop_all_realtime()

    # Trigger final session checkpoint alert (MIDDAY_CLOSE or EVENING_CLOSE) if configured
    if normal_exit and telegram_bot_token and telegram_chat_id:
        with state_lock:
            err_snapshot = session_error_count
        try:
            check_and_send_checkpoints(
                datetime.now(BANGKOK_TZ), turso_pipeline_url, turso_token,
                telegram_bot_token, telegram_chat_id, force_notify=False,
                session_errors=err_snapshot,
                cdc_stats=settrade_mgr.cdc_stats,
                notified_cache=notified_checkpoints,
            )
        except Exception as e:
            logger.warning(f"[TELEGRAM] Teardown checkpoint alert error: {_redact_secrets(e, telegram_bot_token)}")

    logger.info(
        f"=== Session Worker Completed Successfully: {session_name} ===\n"
        f"CDC Stats: {settrade_mgr.cdc_stats}\n"
        f"Exit time: {datetime.now(BANGKOK_TZ).strftime('%Y-%m-%d %H:%M:%S')}"
    )
    sys.exit(0)


def run_single_snapshot(
    settrade_mgr: SettradeClientManager,
    turso_pipeline_url: str,
    turso_token: str,
    telegram_bot_token: str,
    telegram_chat_id: str,
    workers: int,
    max_rps: float,
    force: bool = False
) -> None:
    now_bkk = datetime.now(BANGKOK_TZ)
    today_str = now_bkk.strftime("%Y-%m-%d")
    ts_str = now_bkk.strftime("%Y-%m-%d %H:%M:%S")

    if not force:
        if today_str in SET_HOLIDAYS:
            logger.info(f"[GUARD] Today ({today_str}) is an official SET/TFEX exchange holiday. Exiting (sys.exit(0)).")
            sys.exit(0)
        within_hours, session_desc = is_within_trading_hours(now_bkk)
        if not within_hours:
            logger.info(f"[GUARD] Current time is outside TFEX trading sessions ({session_desc}). Exiting (sys.exit(0)).")
            sys.exit(0)

    settrade_mgr.force_session = bool(force)
    try:
        settrade_mgr.connect()
    except Exception as e:
        logger.error(f"Cannot initialize Settrade Open API connection: {e}")
        sys.exit(1)
    futures_candidates, front_opt_series, next_opt_series = resolve_active_series_candidates(now_bkk)

    # Pre-subscribe ALL symbols across the entire board to Realtime Streaming Pool
    all_strikes = generate_all_active_strikes(DEFAULT_ATM_BASE)
    all_symbols = generate_all_stream_symbols(
        front_series=front_opt_series,
        next_series=next_opt_series,
        futures_candidates=futures_candidates,
        all_strikes=all_strikes
    )
    try:
        settrade_mgr.subscribe_symbols(all_symbols)
        logger.info("[REALTIME] Waiting 2.0s for initial streaming quotes to arrive...")
        pytime.sleep(2.0)

        spot_c, fut_c, opt_c = collect_and_save_snapshot(
            market_data=settrade_mgr.market_data,
            turso_pipeline_url=turso_pipeline_url,
            turso_token=turso_token,
            workers=workers,
            max_rps=max_rps,
            timestamp_bkk_str=ts_str,
            now_bkk=now_bkk,
            front_opt_series=front_opt_series,
            next_opt_series=next_opt_series,
            futures_candidates=futures_candidates,
            settrade_mgr=settrade_mgr
        )

        if telegram_bot_token and telegram_chat_id:
            try:
                check_and_send_checkpoints(
                    now_bkk, turso_pipeline_url, turso_token,
                    telegram_bot_token, telegram_chat_id, force_notify=False
                )
            except Exception as e:
                logger.warning(f"[TELEGRAM] Checkpoint evaluation error: {e}")

        logger.info(f"Single snapshot completed: Spot={spot_c}, Futures={fut_c}, Options={opt_c}")
    finally:
        settrade_mgr.stop_all_realtime()
    sys.exit(0)


def run_notify(
    turso_pipeline_url: str,
    turso_token: str,
    telegram_bot_token: str,
    telegram_chat_id: str
) -> None:
    now_bkk = datetime.now(BANGKOK_TZ)
    logger.info("[NOTIFY] Executing manual Telegram status report...")
    success = check_and_send_checkpoints(
        now_bkk, turso_pipeline_url, turso_token,
        telegram_bot_token, telegram_chat_id, force_notify=True
    )
    sys.exit(0 if success else 1)


def load_dotenv_simple(env_path: str = ".env") -> None:
    """Loads environment variables from .env file if present."""
    if os.path.exists(env_path):
        try:
            with open(env_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    if "=" in line:
                        key, val = line.split("=", 1)
                        key = key.strip()
                        val = val.strip().strip("\"'")
                        if key and key not in os.environ:
                            os.environ[key] = val
            logger.info("Loaded environment variables from local .env file.")
        except Exception as e:
            logger.warning(f"Could not read .env file: {e}")


def clean_mode_guard(clean: bool, confirm_clean: bool) -> Optional[str]:
    """Reason `--clean` must be refused, or None when it is explicitly confirmed.

    --clean runs `DELETE FROM ...` with no WHERE clause against three tables;
    it used to be reachable from the workflow dispatch dropdown (one click away
    from `session`) with no confirmation step at all.
    """
    if not clean:
        return None
    if confirm_clean:
        return None
    return (
        "--clean deletes EVERY row in options_snapshots, futures_snapshots and spot_snapshots "
        "with no backup and no date filter. Re-run with --confirm-clean if that is intended."
    )


def run_clean_db(pipeline_url: str, auth_token: str) -> None:
    """
    Cleans incomplete/stale intraday snapshot data and logs from Turso Cloud SQLite.
    Preserves thor_rates and other non-intraday reference tables.
    """
    logger.info("[CLEAN] Purging stale/incomplete intraday data from Turso Cloud SQLite...")
    pre_counts = execute_pipeline(pipeline_url, auth_token, requests_list=[
        {"type": "execute", "stmt": {"sql": "SELECT COUNT(*) as cnt FROM options_snapshots;"}},
        {"type": "execute", "stmt": {"sql": "SELECT COUNT(*) as cnt FROM futures_snapshots;"}},
        {"type": "execute", "stmt": {"sql": "SELECT COUNT(*) as cnt FROM spot_snapshots;"}},
        {"type": "close"},
    ], timeout=20)
    try:
        pre = [
            int(_rows_from_result(pre_counts[i])[0]["cnt"] or 0)
            for i in range(3)
        ]
        logger.warning(
            f"[CLEAN] About to delete ALL rows: options_snapshots={pre[0]:,}, "
            f"futures_snapshots={pre[1]:,}, spot_snapshots={pre[2]:,}"
        )
    except Exception as pre_err:
        logger.warning(f"[CLEAN] Could not pre-count rows before delete: {pre_err}")

    clean_stmts = [
        {"type": "execute", "stmt": {"sql": "DELETE FROM options_snapshots;"}},
        {"type": "execute", "stmt": {"sql": "DELETE FROM futures_snapshots;"}},
        {"type": "execute", "stmt": {"sql": "DELETE FROM spot_snapshots;"}},
        {"type": "execute", "stmt": {"sql": "DELETE FROM intraday_tick_errors;"}},
        {"type": "execute", "stmt": {"sql": "DELETE FROM intraday_telegram_log;"}},
        {"type": "execute", "stmt": {"sql": "SELECT COUNT(*) FROM options_snapshots;"}},
        {"type": "execute", "stmt": {"sql": "SELECT COUNT(*) FROM futures_snapshots;"}},
        {"type": "execute", "stmt": {"sql": "SELECT COUNT(*) FROM spot_snapshots;"}},
        {"type": "close"},
    ]
    results = execute_pipeline(
        pipeline_url,
        auth_token,
        requests_list=clean_stmts,
        timeout=20,
        retry_on_read_timeout=False,
    )

    def _post_count(idx: int) -> Any:
        """Row count after the delete, or "unknown" when the response is short."""
        if idx >= len(results):
            return "unknown"
        try:
            _, rows = parse_turso_result(results[idx])
            return int(rows[0][0])
        except (KeyError, IndexError, TypeError, ValueError):
            return "unknown"

    opt_cnt, fut_cnt, spot_cnt = _post_count(5), _post_count(6), _post_count(7)
    logger.info(f"[CLEAN] Database tables cleared. Post-clean row counts: Options={opt_cnt}, Futures={fut_cnt}, Spot={spot_cnt}")
    print(f"✅ Clean complete: options_snapshots ({opt_cnt}), futures_snapshots ({fut_cnt}), spot_snapshots ({spot_cnt}). Ready for fresh start.")
    sys.exit(0)


# ==============================================================================
# 10. CLI Parser & Main Entrypoint
# ==============================================================================
def main() -> None:
    parser = argparse.ArgumentParser(
        description="TFEX Persistent Session Worker & Market Data Collector"
    )
    parser.add_argument(
        "--session",
        action="store_true",
        help="Run persistent 1-minute session worker loop until session closes (Morning: 09:45-12:30, Afternoon: 13:45-16:55)."
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single collection snapshot and exit."
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Purge all old incomplete intraday snapshot data and logs from Turso Cloud SQLite."
    )
    parser.add_argument(
        "--notify",
        action="store_true",
        help="Manually trigger and send the latest intraday status report to Telegram."
    )
    parser.add_argument(
        "--confirm-clean",
        action="store_true",
        help="Required together with --clean: acknowledges that --clean deletes every intraday row."
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Bypass trading hours and holiday guards."
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Concurrency workers for Market Data queries (default: 8)."
    )
    parser.add_argument(
        "--max-rps",
        type=float,
        default=45.0,
        help="Maximum requests per second to avoid 429 gateway burst (default: 45.0)."
    )
    parser.add_argument(
        "--archive-only",
        action="store_true",
        help="Build daily options_snapshots Parquet + manifest strictly from local spool (turso_rows_read=0)."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="With --archive-only, report planned output paths, row count, and estimated size without writing/uploading."
    )
    parser.add_argument(
        "--archive-date",
        type=str,
        default="",
        help="Target trade_date (YYYY-MM-DD) for --archive-only (defaults to today in Asia/Bangkok)."
    )
    parser.add_argument(
        "--spool-dir",
        type=str,
        default="",
        help="Local spool directory containing options_snapshots_YYYY-MM-DD[_AM|_PM].jsonl (defaults to OPTIONS_ARCHIVE_DIR or archive_spool)."
    )
    parser.add_argument(
        "--session-part",
        type=str,
        default="",
        choices=["", "AM", "PM", "am", "pm"],
        help="Optional session-part suffix (_AM or _PM) for ephemeral runners."
    )
    parser.add_argument(
        "--upload",
        action="store_true",
        help="With --archive-only, upload Parquet + manifest to Google Drive and verify remote checksum (requires DRIVE_SERVICE_ACCOUNT_JSON & OPTIONS_ARCHIVE_DRIVE_FOLDER_ID)."
    )
    args = parser.parse_args()

    if args.workers < 1:
        logger.error(f"Invalid --workers={args.workers}; must be >= 1.")
        sys.exit(2)
    if not math.isfinite(args.max_rps) or args.max_rps <= 0:
        logger.error(f"Invalid --max-rps={args.max_rps}; must be finite and > 0.")
        sys.exit(2)

    refusal = clean_mode_guard(args.clean, args.confirm_clean)
    if refusal:
        logger.error(f"[CLEAN GUARD] {refusal}")
        sys.exit(2)

    load_dotenv_simple(".env")

    # Mode: --archive-only (strict zero Turso rows_read; requires no Turso or Settrade credentials)
    if args.archive_only:
        import json as _json
        target_date = args.archive_date.strip() or datetime.now(BANGKOK_TZ).strftime("%Y-%m-%d")
        eff_spool = args.spool_dir.strip() or None
        eff_part = args.session_part.strip().upper() or os.environ.get("OPTIONS_ARCHIVE_SESSION_PART", "").strip().upper() or None
        report = build_daily_archive(
            target_date,
            spool_dir=eff_spool,
            session_part=eff_part,
            dry_run=args.dry_run,
            now_bkk=datetime.now(BANGKOK_TZ),
        )
        should_upload = (
            not args.dry_run
            and report.get("status") == "built"
            and (args.upload or bool(os.environ.get("OPTIONS_ARCHIVE_DRIVE_FOLDER_ID", "").strip()))
        )
        if should_upload:
            uploader = build_google_drive_uploader()
            manifest = upload_and_verify_archive(report["parquet_path"], report["manifest_path"], uploader)
            report["manifest"] = manifest
            report["verified"] = bool(manifest.get("verified"))
        print(_json.dumps(report, indent=2, ensure_ascii=False))
        sys.exit(0)

    # Read environment variables
    app_id = os.environ.get("SETTRADE_APP_ID", "").strip()
    app_secret = os.environ.get("SETTRADE_APP_SECRET", "").strip()
    broker_id = os.environ.get("SETTRADE_BROKER_ID", "").strip()
    app_code = os.environ.get("SETTRADE_APP_CODE", "ALGO").strip() or "ALGO"
    is_sandbox_raw = os.environ.get("SETTRADE_IS_SANDBOX", "false").strip().lower()
    is_sandbox = is_sandbox_raw in ("true", "1", "yes")

    turso_url = os.environ.get("TURSO_DATABASE_URL", "").strip()
    turso_token = os.environ.get("TURSO_AUTH_TOKEN", "").strip()
    telegram_bot_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    telegram_chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

    # Mode: --clean
    if args.clean:
        if not turso_url or not turso_token:
            logger.error("Missing TURSO_DATABASE_URL or TURSO_AUTH_TOKEN for --clean mode.")
            sys.exit(1)
        turso_pipeline_url = normalize_turso_pipeline_url(turso_url)
        run_clean_db(turso_pipeline_url, turso_token)

    # Mode: --notify
    if args.notify:
        if not turso_url or not turso_token:
            logger.error("Missing TURSO_DATABASE_URL or TURSO_AUTH_TOKEN for --notify mode.")
            sys.exit(1)
        turso_pipeline_url = normalize_turso_pipeline_url(turso_url)
        run_notify(turso_pipeline_url, turso_token, telegram_bot_token, telegram_chat_id)

    # Validate Settrade & Turso credentials for collection modes
    missing_env: List[str] = []
    if not app_id: missing_env.append("SETTRADE_APP_ID")
    if not app_secret: missing_env.append("SETTRADE_APP_SECRET")
    if not broker_id: missing_env.append("SETTRADE_BROKER_ID")
    if not turso_url: missing_env.append("TURSO_DATABASE_URL")
    if not turso_token: missing_env.append("TURSO_AUTH_TOKEN")

    if missing_env:
        logger.error(f"Missing required environment variables: {', '.join(missing_env)}")
        sys.exit(1)

    turso_pipeline_url = normalize_turso_pipeline_url(turso_url)
    settrade_mgr = SettradeClientManager(
        app_id=app_id,
        app_secret=app_secret,
        broker_id=broker_id,
        app_code=app_code,
        is_sandbox=is_sandbox
    )

    # Lifecycle notices: one message when the run starts, one when it finishes, one
    # when it fails. Before this, a session that died at 10:12 (or never started)
    # left nothing in Telegram - the only trace was a red Actions run.
    life_mode = "once" if args.once else "session"
    tg_enabled = bool(telegram_bot_token and telegram_chat_id)
    started_at = pytime.time()
    try:
        if args.once:
            run_single_snapshot(
                settrade_mgr=settrade_mgr,
                turso_pipeline_url=turso_pipeline_url,
                turso_token=turso_token,
                telegram_bot_token=telegram_bot_token,
                telegram_chat_id=telegram_chat_id,
                workers=args.workers,
                max_rps=args.max_rps,
                force=args.force
            )
        else:
            run_session_worker(
                settrade_mgr=settrade_mgr,
                turso_pipeline_url=turso_pipeline_url,
                turso_token=turso_token,
                telegram_bot_token=telegram_bot_token,
                telegram_chat_id=telegram_chat_id,
                workers=args.workers,
                max_rps=args.max_rps,
                force=args.force
            )
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else (1 if exc.code else 0)
        if code and tg_enabled:
            lifecycle.run_failed(
                "tfex-intraday-collector",
                _redact_secrets(exc.code, app_secret, turso_token, telegram_bot_token)
                if isinstance(exc.code, str)
                else f"จบด้วย exit code {code}",
                stage="controlled abort",
                duration_s=pytime.time() - started_at,
                exit_code=code,
                mode=life_mode,
                bot_token=telegram_bot_token,
                chat_id=telegram_chat_id,
            )
        raise
    except Exception as exc:
        if tg_enabled:
            lifecycle.run_failed(
                "tfex-intraday-collector",
                f"{type(exc).__name__}: {_redact_secrets(exc, app_secret, turso_token, telegram_bot_token)}",
                stage="unhandled exception",
                duration_s=pytime.time() - started_at,
                mode=life_mode,
                bot_token=telegram_bot_token,
                chat_id=telegram_chat_id,
            )
        raise


if __name__ == "__main__":
    main()

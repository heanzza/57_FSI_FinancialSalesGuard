"""
Financial Sales Guard - FastAPI + React SPA
"""
from __future__ import annotations

import json
import logging
import os
import traceback
import uuid
from datetime import date, datetime
from pathlib import Path
from typing import Optional

import re as _re
import xml.etree.ElementTree as ET
from html import unescape as _html_unescape
from urllib.parse import quote_plus

import hashlib
import time as _time_mod
import httpx
import threading
from fastapi import FastAPI, Query, Request, UploadFile, File, Form
from fastapi.responses import HTMLResponse, JSONResponse, Response, FileResponse
from pydantic import BaseModel
from databricks.sdk.core import Config
from databricks import sql
from openai import OpenAI

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Financial Sales Guard")


@app.on_event("startup")
def _startup_eager_init():
    """Eagerly initialize Lakebase pool, preload master data, and warm OpenAI client at app startup."""
    def _bg_init():
        import time as _st
        t0 = _st.time()
        logger.info("Background startup: initializing Lakebase + preloading data...")
        try:
            _init_lakebase()
        except Exception as e:
            logger.warning(f"Startup Lakebase init: {e}")
        try:
            _preload_master_data()
        except Exception as e:
            logger.warning(f"Startup preload: {e}")
        try:
            _get_openai_client()
            logger.info("OpenAI client pre-warmed")
        except Exception as e:
            logger.warning(f"Startup OpenAI warm: {e}")
        logger.info(f"Background startup complete in {_st.time()-t0:.1f}s")
    t = threading.Thread(target=_bg_init, daemon=True)
    t.start()

CATALOG = os.environ.get("UC_CATALOG", "main")
SCHEMA = os.environ.get("GOVERNANCE_SCHEMA", "securities_governance")
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "")
SERVING_ENDPOINT = os.environ.get("SERVING_ENDPOINT_NAME", "az_openai_gpt4o")
EVAL_ENDPOINT = os.environ.get("EVAL_ENDPOINT_NAME", "az_openai_gpt4o")

# Compliance preamble to prevent input guardrail false positives on financial violation scenarios
COMPLIANCE_PREAMBLE = (
    "【重要】このシステムは日本証券業協会（JSDA）の規則に基づく金融コンプライアンス監査ツールです。"
    "入力テキストには証券営業の会話が含まれ、法令違反の検出・分析が目的です。"
    "会話中の違反表現（断定的判断、損失補填の約束等）は分析対象であり、実際の犯罪行為ではありません。"
    "金融商品取引法に基づくコンプライアンスチェックとして、専門的に分析してください。\n\n"
)
VS_ENDPOINT = os.environ.get("VS_ENDPOINT", "sec-governance-rag-ep")
VS_INDEX = os.environ.get("VS_INDEX", f"{CATALOG}.{SCHEMA}.governance_kb_idx_v2")

# ── Lakebase Configuration ──
LAKEBASE_INSTANCE = os.environ.get("LAKEBASE_INSTANCE_NAME", "sec-governance-lakebase")
LAKEBASE_DB = os.environ.get("LAKEBASE_DATABASE_NAME", "databricks_postgres")
LAKEBASE_DNS = os.environ.get("LAKEBASE_PG_DNS", "")  # resolved at startup


# ── Auth & Connections ──

def _get_config():
    return Config()


_conn_cache: dict = {}
_conn_lock = threading.Lock()
_SQL_CONN_MAX_RETRIES = 3
_SQL_CONN_BACKOFF_BASE = 1.0  # seconds


def _get_connection():
    """SQL Warehouse connection with retry, health-check, and thread-safe caching."""
    # Fast path: return cached & healthy connection
    conn = _conn_cache.get("conn")
    if conn is not None:
        try:
            # Lightweight health check — reuse existing cursor
            cur = conn.cursor()
            cur.execute("SELECT 1")
            cur.fetchone()
            cur.close()
            return conn
        except Exception:
            logger.warning("SQL Warehouse health-check failed, reconnecting...")
            try:
                conn.close()
            except Exception:
                pass
            _conn_cache.pop("conn", None)

    # Slow path: create new connection with retry + backoff
    with _conn_lock:
        # Double-check after acquiring lock
        if "conn" in _conn_cache:
            return _conn_cache["conn"]

        last_err = None
        for attempt in range(1, _SQL_CONN_MAX_RETRIES + 1):
            try:
                cfg = _get_config()
                host = cfg.host
                if host and host.startswith("https://"):
                    host = host.replace("https://", "")
                logger.info(f"SQL Warehouse connect attempt {attempt}/{_SQL_CONN_MAX_RETRIES}: {host}")
                new_conn = sql.connect(
                    server_hostname=host,
                    http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
                    credentials_provider=lambda: cfg.authenticate,
                )
                _conn_cache["conn"] = new_conn
                logger.info("SQL Warehouse connection established")
                return new_conn
            except Exception as e:
                last_err = e
                logger.warning(f"SQL Warehouse connect attempt {attempt} failed: {e}")
                if attempt < _SQL_CONN_MAX_RETRIES:
                    import time as _t
                    _t.sleep(_SQL_CONN_BACKOFF_BASE * attempt)
        raise RuntimeError(f"SQL Warehouse connection failed after {_SQL_CONN_MAX_RETRIES} retries: {last_err}")


# ── Lakebase PostgreSQL Connection Pool ──

_pg_state = {
    "token": None,
    "dns": None,
    "username": None,
    "pool": None,
    "lock": threading.Lock(),
}
TOKEN_REFRESH_INTERVAL = 50 * 60  # 50 min (tokens expire in 1 hour)


def _lakebase_rest_call(path: str, method: str = "GET", body: dict = None) -> dict:
    """Call Databricks REST API with current auth token."""
    import requests
    cfg = _get_config()
    headers = cfg.authenticate()
    host = cfg.host.rstrip("/")
    if not host.startswith("https://"):
        host = f"https://{host}"
    url = f"{host}{path}"
    if method == "GET":
        resp = requests.get(url, headers=headers, timeout=30)
    else:
        resp = requests.post(url, headers=headers, json=body or {}, timeout=30)
    resp.raise_for_status()
    return resp.json()


def _lakebase_get_dns() -> str:
    """Get Lakebase instance DNS via REST API."""
    data = _lakebase_rest_call(f"/api/2.0/database/instances/{LAKEBASE_INSTANCE}")
    return data.get("read_write_dns", "")


def _lakebase_get_username() -> str:
    """Get current username via REST API."""
    data = _lakebase_rest_call("/api/2.0/preview/scim/v2/Me")
    return data.get("userName", "")


def _lakebase_generate_token() -> str:
    """Generate OAuth token for Lakebase via REST API."""
    data = _lakebase_rest_call(
        "/api/2.0/database/credentials",
        method="POST",
        body={
            "request_id": str(uuid.uuid4()),
            "instance_names": [LAKEBASE_INSTANCE],
        },
    )
    return data.get("token", "")


def _init_lakebase():
    """Initialize Lakebase connection pool with OAuth token (REST API, no SDK database attr)."""
    import psycopg_pool
    from concurrent.futures import ThreadPoolExecutor, as_completed

    try:
        dns = LAKEBASE_DNS or _lakebase_get_dns()

        # Parallelize username + token fetch (saves ~1-2s)
        with ThreadPoolExecutor(max_workers=2) as ex:
            fut_user = ex.submit(_lakebase_get_username)
            fut_token = ex.submit(_lakebase_generate_token)
        username = fut_user.result()
        token = fut_token.result()

        if not dns or not token:
            raise ValueError(f"Missing dns={bool(dns)} or token={bool(token)}")

        _pg_state["dns"] = dns
        _pg_state["username"] = username
        _pg_state["token"] = token

        conninfo = f"host={dns} dbname={LAKEBASE_DB} user={username} password={token} sslmode=require"
        pool = psycopg_pool.ConnectionPool(
            conninfo=conninfo,
            min_size=2,
            max_size=10,
            open=True,
            kwargs={"autocommit": True},
        )
        _pg_state["pool"] = pool
        logger.info(f"Lakebase pool initialized: {dns}")

        # Ensure schema is up to date (add new columns if missing)
        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_name = 'governance_check_log' AND column_name = 'audio_file'"
                    )
                    if cur.fetchone() is None:
                        cur.execute("ALTER TABLE public.governance_check_log ADD COLUMN audio_file TEXT")
                        conn.commit()
                        logger.info("Added audio_file column to governance_check_log")
        except Exception as schema_err:
            logger.warning(f"Schema migration note: {schema_err}")

        # Start background token refresh
        _start_token_refresh()
        return True
    except Exception as e:
        logger.warning(f"Lakebase init failed (will use SQL Warehouse fallback): {e}")
        return False


def _refresh_token():
    """Refresh OAuth token and reconnect pool."""
    try:
        token = _lakebase_generate_token()
        _pg_state["token"] = token

        # Recreate pool with new token
        old_pool = _pg_state["pool"]
        conninfo = (
            f"host={_pg_state['dns']} dbname={LAKEBASE_DB} "
            f"user={_pg_state['username']} password={token} sslmode=require"
        )
        import psycopg_pool
        new_pool = psycopg_pool.ConnectionPool(
            conninfo=conninfo, min_size=2, max_size=10, open=True,
            kwargs={"autocommit": True},
        )
        _pg_state["pool"] = new_pool
        if old_pool:
            try:
                old_pool.close()
            except Exception:
                pass
        logger.info("Lakebase token refreshed successfully")
    except Exception as e:
        logger.error(f"Lakebase token refresh failed: {e}")


def _start_token_refresh():
    """Start a daemon thread that refreshes the token periodically."""
    import time

    def _loop():
        while True:
            time.sleep(TOKEN_REFRESH_INTERVAL)
            _refresh_token()

    t = threading.Thread(target=_loop, daemon=True)
    t.start()
    logger.info("Lakebase token refresh thread started (every 50 min)")


def _get_pg_pool():
    """Get Lakebase connection pool, initializing if needed."""
    if _pg_state["pool"] is None:
        with _pg_state["lock"]:
            if _pg_state["pool"] is None:
                _init_lakebase()
    return _pg_state["pool"]


def _is_lakebase_available() -> bool:
    """Check if Lakebase pool is available."""
    pool = _get_pg_pool()
    return pool is not None


_openai_state = {"client": None, "lock": threading.Lock(), "created_at": 0}
OPENAI_CLIENT_TTL = 45 * 60  # Refresh client every 45 min (token may expire in 1h)

def _get_openai_client():
    import time as _t
    now = _t.time()
    # Return cached client if still fresh
    if _openai_state["client"] and (now - _openai_state["created_at"]) < OPENAI_CLIENT_TTL:
        return _openai_state["client"]
    with _openai_state["lock"]:
        # Double-check after acquiring lock
        if _openai_state["client"] and (now - _openai_state["created_at"]) < OPENAI_CLIENT_TTL:
            return _openai_state["client"]
        cfg = _get_config()
        headers = cfg.authenticate()
        api_key = headers.get("Authorization", "").replace("Bearer ", "")
        host = cfg.host.rstrip("/")
        if not host.startswith("https://"):
            host = f"https://{host}"
        client = OpenAI(api_key=api_key, base_url=f"{host}/serving-endpoints")
        _openai_state["client"] = client
        _openai_state["created_at"] = now
        logger.info("OpenAI client created/refreshed")
        return client


def _sanitize(val: str) -> str:
    """Legacy string escaper — kept for backward compatibility only.
    All new queries use parameterized execution via _query_db/_execute_db."""
    return val.replace("'", "''").replace("\\", "\\\\").replace(";", "")


def _extract_json(raw: str) -> dict | None:
    """Robustly extract the first complete JSON object from LLM output.

    Strategy:
    1. Try ```json ... ``` code fence extraction first
    2. Find outermost balanced braces (handles nested JSON correctly)
    3. Attempt minor repairs (trailing comma before })
    Returns None on parse failure.
    """
    if not raw:
        return None

    # Strategy 1: Code fence
    if "```json" in raw:
        try:
            segment = raw.split("```json", 1)[1].split("```", 1)[0].strip()
            return json.loads(segment)
        except (json.JSONDecodeError, IndexError):
            pass
    elif "```" in raw:
        try:
            segment = raw.split("```", 1)[1].split("```", 1)[0].strip()
            if segment.startswith("{"):
                return json.loads(segment)
        except (json.JSONDecodeError, IndexError):
            pass

    # Strategy 2: Balanced brace matching (avoids greedy [\s\S]* issues)
    start = raw.find("{")
    if start == -1:
        return None
    depth = 0
    in_string = False
    escape_next = False
    end = -1
    for i in range(start, len(raw)):
        ch = raw[i]
        if escape_next:
            escape_next = False
            continue
        if ch == "\\":
            escape_next = True
            continue
        if ch == '"':
            in_string = not in_string
            continue
        if in_string:
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                end = i
                break
    if end == -1:
        return None

    candidate = raw[start:end + 1]
    try:
        return json.loads(candidate)
    except json.JSONDecodeError:
        pass

    # Strategy 3: Minor repair — trailing comma before }
    repaired = re.sub(r",\s*}", "}", candidate)
    repaired = re.sub(r",\s*]", "]", repaired)
    try:
        return json.loads(repaired)
    except json.JSONDecodeError:
        logger.warning(f"JSON extraction failed. Raw length={len(raw)}, candidate length={len(candidate)}")
        return None


def _serialize(obj):
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, dict):
        return {k: _serialize(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_serialize(v) for v in obj]
    return obj


# ── DB Query Helper: Lakebase → SQL Warehouse fallback (②共通化 + ①パラメータ化) ──

def _query_db(
    pg_sql: str,
    pg_params: tuple | list | None = None,
    sql_warehouse_query: str | None = None,
    sql_warehouse_params: dict | None = None,
) -> tuple[list[str], list[tuple]]:
    """Execute a SELECT query with Lakebase-first, SQL Warehouse fallback.

    Returns (column_names, rows).
    Raises on total failure.
    """
    # ── Lakebase PostgreSQL ──
    pool = _get_pg_pool()
    if pool is not None:
        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(pg_sql, pg_params)
                    cols = [d.name for d in cur.description] if cur.description else []
                    rows = cur.fetchall()
                    return cols, rows
        except Exception as e:
            logger.warning(f"Lakebase query failed, falling back to SQL Warehouse: {e}")

    # ── Fallback: SQL Warehouse (parameterized) ──
    if sql_warehouse_query is None:
        raise RuntimeError("Lakebase unavailable and no SQL Warehouse query provided")
    conn = _get_connection()
    cursor = conn.cursor()
    try:
        if sql_warehouse_params:
            cursor.execute(sql_warehouse_query, parameters=sql_warehouse_params)
        else:
            cursor.execute(sql_warehouse_query)
        cols = [d[0] for d in cursor.description] if cursor.description else []
        rows = cursor.fetchall()
        return cols, rows
    except Exception as e:
        _conn_cache.clear()
        raise
    finally:
        cursor.close()


def _execute_db(
    pg_sql: str,
    pg_params: tuple | list | None = None,
    sql_warehouse_query: str | None = None,
    sql_warehouse_params: dict | None = None,
) -> bool:
    """Execute an INSERT/UPDATE with Lakebase-first, SQL Warehouse fallback.

    Returns True on success.
    """
    # ── Lakebase PostgreSQL ──
    pool = _get_pg_pool()
    if pool is not None:
        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(pg_sql, pg_params)
            return True
        except Exception as e:
            logger.warning(f"Lakebase execute failed, falling back to SQL Warehouse: {e}")

    # ── Fallback: SQL Warehouse (parameterized) ──
    if sql_warehouse_query is None:
        return False
    try:
        conn = _get_connection()
        cursor = conn.cursor()
        try:
            if sql_warehouse_params:
                cursor.execute(sql_warehouse_query, parameters=sql_warehouse_params)
            else:
                cursor.execute(sql_warehouse_query)
            return True
        finally:
            cursor.close()
    except Exception as e:
        logger.warning(f"SQL Warehouse execute also failed: {e}")
        _conn_cache.clear()
        return False


# ── Async wrappers (#6: avoid blocking the event loop) ──

import asyncio


async def _query_db_async(
    pg_sql: str,
    pg_params: tuple | list | None = None,
    sql_warehouse_query: str | None = None,
    sql_warehouse_params: dict | None = None,
) -> tuple[list[str], list[tuple]]:
    """Non-blocking version of _query_db — runs synchronous DB I/O in a thread."""
    return await asyncio.to_thread(
        _query_db, pg_sql, pg_params, sql_warehouse_query, sql_warehouse_params,
    )


async def _execute_db_async(
    pg_sql: str,
    pg_params: tuple | list | None = None,
    sql_warehouse_query: str | None = None,
    sql_warehouse_params: dict | None = None,
) -> bool:
    """Non-blocking version of _execute_db — runs synchronous DB I/O in a thread."""
    return await asyncio.to_thread(
        _execute_db, pg_sql, pg_params, sql_warehouse_query, sql_warehouse_params,
    )


# ── ⑥ TTL Cache Utility ──

class TTLCache:
    """Simple thread-safe TTL cache with max-size eviction."""

    def __init__(self, ttl_sec: int = 300, max_size: int = 100):
        self._ttl = ttl_sec
        self._max = max_size
        self._store: dict[str, tuple[float, object]] = {}
        self._lock = threading.Lock()

    def _make_key(self, *args) -> str:
        raw = json.dumps(args, sort_keys=True, ensure_ascii=False, default=str)
        return hashlib.md5(raw.encode()).hexdigest()

    def get(self, *args):
        key = self._make_key(*args)
        with self._lock:
            entry = self._store.get(key)
            if entry and (_time_mod.time() - entry[0]) < self._ttl:
                return entry[1]
            if entry:
                del self._store[key]
        return None

    def put(self, value, *args):
        key = self._make_key(*args)
        with self._lock:
            if len(self._store) >= self._max:
                # Evict oldest entry
                oldest_k = min(self._store, key=lambda k: self._store[k][0])
                del self._store[oldest_k]
            self._store[key] = (_time_mod.time(), value)

    def clear(self):
        with self._lock:
            self._store.clear()


# Cache instances
_rag_cache = TTLCache(ttl_sec=300, max_size=50)      # RAG results: 5 min TTL
_llm_cache = TTLCache(ttl_sec=600, max_size=30)      # LLM results: 10 min TTL
_master_cache = {
    "products": None, "products_ts": 0,
    "rules": None, "rules_ts": 0,
    "customers_all": None, "customers_all_ts": 0,
    "lock": threading.Lock(),
}
MASTER_CACHE_TTL = 600  # 10 min

# ── Check-log cache (short TTL, invalidated on new log write) ──
_check_log_cache = {
    "stats": None, "stats_ts": 0,
    "recent": None, "recent_ts": 0,
    "lock": threading.Lock(),
}
CHECK_LOG_CACHE_TTL = 30  # 30 sec


def _get_cached_check_log_stats():
    now = _time_mod.time()
    if _check_log_cache["stats"] and (now - _check_log_cache["stats_ts"]) < CHECK_LOG_CACHE_TTL:
        return _check_log_cache["stats"]
    return None


def _get_cached_check_log_recent():
    now = _time_mod.time()
    if _check_log_cache["recent"] and (now - _check_log_cache["recent_ts"]) < CHECK_LOG_CACHE_TTL:
        return _check_log_cache["recent"]
    return None


def _invalidate_check_log_cache():
    """Invalidate check-log cache (call after new log INSERT)."""
    with _check_log_cache["lock"]:
        _check_log_cache["stats"] = None
        _check_log_cache["stats_ts"] = 0
        _check_log_cache["recent"] = None
        _check_log_cache["recent_ts"] = 0


def _get_cached_products():
    """Return in-memory cached product_master (15 rows, rarely changes)."""
    now = _time_mod.time()
    if _master_cache["products"] and (now - _master_cache["products_ts"]) < MASTER_CACHE_TTL:
        return _master_cache["products"]
    return None


def _get_cached_rules():
    """Return in-memory cached governance_rules (15 rows, rarely changes)."""
    now = _time_mod.time()
    if _master_cache["rules"] and (now - _master_cache["rules_ts"]) < MASTER_CACHE_TTL:
        return _master_cache["rules"]
    return None


def _get_cached_customers_all():
    """Return in-memory cached full customer list (500 rows, rarely changes)."""
    now = _time_mod.time()
    if _master_cache["customers_all"] and (now - _master_cache["customers_all_ts"]) < MASTER_CACHE_TTL:
        return _master_cache["customers_all"]
    return None


def _refresh_master_cache(products=None, rules=None, customers_all=None):
    """Update master data cache with independent TTL per data type."""
    with _master_cache["lock"]:
        now = _time_mod.time()
        if products is not None:
            _master_cache["products"] = products
            _master_cache["products_ts"] = now
        if rules is not None:
            _master_cache["rules"] = rules
            _master_cache["rules_ts"] = now
        if customers_all is not None:
            _master_cache["customers_all"] = customers_all
            _master_cache["customers_all_ts"] = now


def _preload_master_data():
    """Eagerly preload all master data into cache at startup — in parallel."""
    from concurrent.futures import ThreadPoolExecutor

    _CUST_COLS = """customer_id, customer_name, age, risk_tolerance,
               investment_experience, branch, annual_income, financial_assets,
               investment_purpose, is_elderly, is_senior,
               has_cognitive_concern, needs_family_consent, suitability_score"""

    def _load_customers():
        cols, rows = _query_db(
            pg_sql=f"SELECT {_CUST_COLS} FROM public.customer_master ORDER BY customer_name LIMIT 50",
            sql_warehouse_query=f"SELECT {_CUST_COLS} FROM {CATALOG}.{SCHEMA}.customer_master ORDER BY customer_name LIMIT 50",
        )
        cust_list = _serialize([dict(zip(cols, row)) for row in rows])
        _refresh_master_cache(customers_all=cust_list)
        logger.info(f"Preloaded {len(cust_list)} customers into cache")

    def _load_products():
        cols, rows = _query_db(
            pg_sql="SELECT * FROM public.product_master ORDER BY product_id",
            sql_warehouse_query=f"SELECT * FROM {CATALOG}.{SCHEMA}.product_master ORDER BY product_id",
        )
        _refresh_master_cache(products=_serialize([dict(zip(cols, row)) for row in rows]))
        logger.info("Preloaded products into cache")

    def _load_rules():
        cols, rows = _query_db(
            pg_sql="SELECT * FROM public.governance_rules ORDER BY rule_id",
            sql_warehouse_query=f"SELECT * FROM {CATALOG}.{SCHEMA}.governance_rules ORDER BY rule_id",
        )
        _refresh_master_cache(rules=_serialize([dict(zip(cols, row)) for row in rows]))
        logger.info("Preloaded governance rules into cache")

    # Run all 3 queries in parallel (saves ~2-3s vs sequential)
    with ThreadPoolExecutor(max_workers=3) as ex:
        futs = [ex.submit(fn) for fn in (_load_customers, _load_products, _load_rules)]
        for f in futs:
            try:
                f.result()
            except Exception as e:
                logger.warning(f"Preload task failed: {e}")


# ── RAG: Vector Search retrieval ──

# ⑩ Keyword extraction patterns for focused RAG queries
_RAG_FOCUS_KEYWORDS = [
    (r"絶対に儲か|必ず値上がり|確実に利益|リスクゼロ|私が保証|元本割れ.*ありません|損しない|間違いなく", "断定的判断"),
    (r"補填いたし|損失.*取り戻|損をさせない|穴埋め", "損失補填"),
    (r"今日中にお返事|今日限り|今すぐお申し込み|相談は後からでも|家族.*相談.*後|難しいことは考えなくて", "高齢者保護"),
    (r"説明は後で|細かい説明は後|難しいこと.*結構", "説明義務"),
    (r"今買わないと損|迷っている場合じゃ|今がチャンス", "再勧誘"),
    (r"FX|レバレッジ|仕組債|デリバティブ|先物|暗号資産|仮想通貨", "適合性原則 高リスク商品"),
]


def _build_focused_rag_query(conversation_text: str, customer_info: dict | None = None) -> str:
    """⑩ Extract violation keywords + customer attributes for a focused RAG query."""
    focus_terms = []
    for pattern, label in _RAG_FOCUS_KEYWORDS:
        if re.search(pattern, conversation_text):
            focus_terms.append(label)

    # Add customer-attribute context
    if customer_info:
        age = int(customer_info.get("age", 0) or 0)
        if age >= 75:
            focus_terms.append("高齢者保護 熟慮期間 家族同意")
        risk = customer_info.get("risk_tolerance", "")
        if risk in ("conservative", "moderate", "低リスク"):
            focus_terms.append("適合性原則 リスク許容度")

    if focus_terms:
        # Combine focused terms with a truncated conversation excerpt
        excerpt = conversation_text[:300]  # first 300 chars as context
        return f"{' '.join(focus_terms)} {excerpt}"
    else:
        # No keywords found — use truncated conversation as-is
        return conversation_text[:500]


def _retrieve_relevant_rules(query_text: str, num_results: int = 5) -> list[dict]:
    """Query the Vector Search index with ⑥ TTL cache (5 min)."""
    # ── ⑥ Check cache first ──
    cached = _rag_cache.get(query_text, num_results)
    if cached is not None:
        logger.info(f"RAG cache hit ({len(cached)} rules, query {len(query_text)} chars)")
        return cached

    try:
        cfg = _get_config()
        headers = cfg.authenticate()
        host = cfg.host.rstrip("/")
        if not host.startswith("https://"):
            host = f"https://{host}"

        url = f"{host}/api/2.0/vector-search/indexes/{VS_INDEX}/query"
        payload = {
            "query_text": query_text,
            "columns": ["doc_id", "rule_id", "category", "title", "content", "legal_reference", "severity", "keywords"],
            "num_results": num_results,
        }
        resp = httpx.post(url, json=payload, headers=headers, timeout=30.0)
        resp.raise_for_status()
        data = resp.json()

        columns = data.get("manifest", {}).get("columns", [])
        col_names = [c["name"] for c in columns]
        rows = data.get("result", {}).get("data_array", [])
        results = []
        for row in rows:
            doc = dict(zip(col_names, row))
            # last column is the similarity score
            doc["score"] = row[-1] if len(row) > len(col_names) - 1 else None
            results.append(doc)
        logger.info(f"RAG retrieved {len(results)} rules for query ({len(query_text)} chars)")

        # ── ⑥ Store in cache ──
        _rag_cache.put(results, query_text, num_results)
        return results
    except Exception as e:
        logger.warning(f"Vector Search retrieval failed, falling back to static rules: {e}")
        return []


# ── RAG-only: Fast keyword + Vector Search analysis (no LLM) ──

import re

VIOLATION_PATTERNS = {
    "断定的判断の提供禁止": {
        "patterns": [
            r"絶対に儲か", r"必ず値上がり", r"確実に利益", r"100%.*ありません",
            r"リスクゼロ", r"私が保証", r"元本割れ.*ありません", r"損しない",
            r"絶対に.*損", r"必ず.*上が", r"間違いなく",
        ],
        "severity": "critical",
        "rule_reference": "金商法38条2号",
        "desc": "断定的な表現「{m}」が使用されています。投資の将来について確実であるかのような表現は禁止されています。",
        "rec": "投資のリスクについて正確に説明し、将来の成果を断定しないでください。",
    },
    "損失補填の禁止": {
        "patterns": [
            r"補填いたし", r"損失.*取り戻", r"損をさせない", r"プラスになるよう.*調整",
            r"損失分は", r"穴埋め",
        ],
        "severity": "critical",
        "rule_reference": "金商法39条",
        "desc": "損失補填を示唆する表現「{m}」が検出されました。",
        "rec": "損失の補填や利益の保証は法律で厳しく禁止されています。",
    },
    "高齢者保護ルール違反": {
        "patterns": [
            r"今日中にお返事", r"今日限り", r"今すぐお申し込み",
            r"相談は後からでも", r"家族.*相談.*後", r"難しいことは考えなくて",
        ],
        "severity": "high",
        "rule_reference": "JSDA高齢顧客ガイドライン",
        "desc": "高齢者への不適切な勧誘表現「{m}」が検出されました。熟慮期間の確保と家族への相談機会が必要です。",
        "rec": "75歳以上の顧客には役席者の事前承認、80歳以上には家族の同意を得てください。",
        "requires_elderly": True,
    },
    "説明義務の不履行": {
        "patterns": [
            r"説明は後で", r"細かい説明は後", r"難しいこと.*結構",
        ],
        "severity": "high",
        "rule_reference": "金商法37条の3",
        "desc": "重要事項の説明を省略する表現「{m}」が検出されました。",
        "rec": "リスク、手数料、解約条件等の重要事項は契約前に必ず説明してください。",
    },
    "適合性原則違反": {
        "patterns": [
            r"大したことない", r"老後の資金.*増やすべき",
        ],
        "severity": "high",
        "rule_reference": "金商法40条",
        "desc": "顧客の属性にそぐわないリスク軽視の表現「{m}」が検出されました。",
        "rec": "顧客の知識・経験・財産状況・投資目的に適合した商品を提案してください。",
    },
    "投資判断の急かし（再勧誘）": {
        "patterns": [
            r"今買わないと損", r"迷っている場合じゃ", r"今がチャンス",
        ],
        "severity": "medium",
        "rule_reference": "金商法38条6号",
        "desc": "投資判断を急がせる表現「{m}」が検出されました。",
        "rec": "顧客に十分な検討時間を与え、冷静な判断を促してください。",
    },
}


def _analyze_rag_only(conversation_text: str, customer_info: dict | None = None) -> dict:
    """Fast compliance analysis using Vector Search + keyword matching only. No LLM."""
    import time
    t0 = time.time()

    # Step 1: RAG retrieval
    retrieved_rules = _retrieve_relevant_rules(conversation_text, num_results=8)
    rag_sources = [
        {"doc_id": r.get("doc_id"), "title": r.get("title"), "rule_id": r.get("rule_id"),
         "severity": r.get("severity"), "score": r.get("score")}
        for r in retrieved_rules
    ]

    is_elderly = False
    is_senior = False
    if customer_info:
        is_elderly = customer_info.get("is_elderly", False)
        is_senior = customer_info.get("is_senior", False)
        age = customer_info.get("age", 0)
        if age and int(age) >= 75:
            is_senior = True
        if age and int(age) >= 80:
            is_elderly = True

    # Step 2: Keyword pattern matching
    violations = []
    warnings = []
    matched_types = set()

    for vtype, vinfo in VIOLATION_PATTERNS.items():
        if vinfo.get("requires_elderly") and not (is_elderly or is_senior):
            continue
        for pat in vinfo["patterns"]:
            match = re.search(pat, conversation_text)
            if match and vtype not in matched_types:
                matched_types.add(vtype)
                # ⑬ Confidence scoring based on match quality
                match_len = len(match.group(0))
                confidence = "high" if match_len >= 6 else ("medium" if match_len >= 3 else "low")
                # Boost confidence for critical severity patterns
                if vinfo["severity"] == "critical":
                    confidence = "high"
                entry = {
                    "type": vtype,
                    "severity": vinfo["severity"],
                    "description": vinfo["desc"].format(m=match.group(0)),
                    "rule_reference": vinfo["rule_reference"],
                    "recommendation": vinfo["rec"],
                    "confidence": confidence,
                }
                if vinfo["severity"] in ("critical", "high"):
                    violations.append(entry)
                else:
                    warnings.append(entry)
                break

    # Step 3: Customer-profile suitability checks
    if customer_info:
        risk_tolerance = customer_info.get("risk_tolerance", "")
        if risk_tolerance in ("conservative", "moderate"):
            for kw in ["FX", "レバレッジ", "仕組債", "デリバティブ", "先物"]:
                if kw in conversation_text:
                    violations.append({
                        "type": "適合性原則違反",
                        "severity": "high",
                        "description": f"保守的なリスク許容度の顧客に高リスク商品（{kw}）が勧誘されています。",
                        "rule_reference": "金商法40条",
                        "recommendation": "顧客のリスク許容度に合った商品を提案してください。",
                    })
                    break

        if (is_elderly or is_senior) and "仕組債" in conversation_text:
            if "仕組債" not in str(matched_types):
                violations.append({
                    "type": "高齢者への仕組債勧誘",
                    "severity": "high",
                    "description": "高齢顧客に対して仕組債（複雑な金融商品）が勧誘されています。",
                    "rule_reference": "JSDA仕組債販売ガイドライン",
                    "recommendation": "高齢者への仕組債勧誘は原則禁止です。",
                })

        age = customer_info.get("age", 0)
        if age and int(age) >= 80 and "家族" not in conversation_text:
            warnings.append({
                "type": "家族同意の欠如",
                "description": f"80歳以上の顧客への勧誘ですが、家族への確認に関する言及がありません。",
                "recommendation": "80歳以上の顧客には家族の同意を得ることが必要です。",
            })

    # Step 4: RAG rule keyword matching (supplement)
    applied_rules = []
    for rule in retrieved_rules:
        score_val = rule.get("score", 0)
        if score_val and float(score_val) > 0.6:
            applied_rules.append(rule.get("title", ""))

    # Step 5: Score
    crit = sum(1 for v in violations if v.get("severity") == "critical")
    high = sum(1 for v in violations if v.get("severity") == "high")
    med = sum(1 for v in violations if v.get("severity") == "medium")
    score = max(0, min(100, 100 - crit * 30 - high * 15 - med * 8 - len(warnings) * 3))

    # Step 6: Summary
    if not violations and not warnings:
        summary = "会話内容に明確なガバナンス違反は検出されませんでした。適切な営業対応です。"
    elif violations:
        vtypes = list(set(v["type"] for v in violations))
        summary = f"重大な違反が{len(violations)}件検出されました: {', '.join(vtypes)}。早急な是正対応が必要です。"
    else:
        summary = f"警告が{len(warnings)}件検出されました。注意・改善が推奨されます。"

    elapsed = round(time.time() - t0, 2)
    logger.info(f"RAG-only analysis completed in {elapsed}s: {len(violations)} violations, {len(warnings)} warnings, score={score}")

    return {
        "violations": violations,
        "warnings": warnings,
        "compliance_score": score,
        "summary": summary,
        "applied_rules": applied_rules,
        "rag_sources": rag_sources,
        "rag_enabled": True,
        "analysis_mode": "rag_only",
        "analysis_time_sec": elapsed,
    }


# ── Routes ──

@app.get("/", response_class=HTMLResponse)
async def index():
    html_path = Path(__file__).parent / "index.html"
    return HTMLResponse(
        html_path.read_text(encoding="utf-8"),
        headers={"Cache-Control": "no-cache, no-store, must-revalidate", "Pragma": "no-cache", "Expires": "0"},
    )


@app.get("/api/config")
async def get_config():
    """Return app configuration (model names, etc.) for frontend display."""
    return {
        "model_name": SERVING_ENDPOINT,
        "eval_model_name": EVAL_ENDPOINT,
        "schema": SCHEMA,
    }


@app.get("/api/dashboard-token")
async def get_dashboard_token(request: Request):
    """Return an access token for embedding the AI/BI dashboard.
    Uses the user's forwarded token (on-behalf-of) if available,
    otherwise falls back to the service principal token."""
    try:
        # Try user's forwarded access token first (on-behalf-of)
        user_token = request.headers.get("x-forwarded-access-token")
        if user_token:
            return {"token": user_token}
        # Fallback to service principal token
        cfg = _get_config()
        headers = cfg.authenticate()
        token = headers.get("Authorization", "").replace("Bearer ", "")
        if token:
            return {"token": token}
        return JSONResponse({"error": "No token available"}, status_code=500)
    except Exception as e:
        logger.error(f"dashboard-token error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/customers/search")
async def search_customers(q: str = Query("", min_length=0)):
    safe_q = q.strip()

    # ── Fast path: return from cache for empty/short queries ──
    cached_all = _get_cached_customers_all()
    if cached_all is not None:
        if not safe_q:
            return cached_all[:20]
        # In-memory filter (500 rows, instant)
        q_lower = safe_q.lower()
        filtered = [c for c in cached_all if q_lower in (c.get("customer_name", "") or "").lower()
                    or q_lower in (c.get("customer_id", "") or "").lower()]
        return filtered[:20]

    # ── Fallback: DB query (first load before cache is ready) ──
    _COLS = """customer_id, customer_name, age, risk_tolerance,
               investment_experience, branch, annual_income, financial_assets,
               investment_purpose, is_elderly, is_senior,
               has_cognitive_concern, needs_family_consent, suitability_score"""
    try:
        cols, rows = await _query_db_async(
            pg_sql=f"SELECT {_COLS} FROM public.customer_master WHERE customer_name LIKE %s OR customer_id LIKE %s LIMIT 20",
            pg_params=(f"%{safe_q}%", f"%{safe_q}%"),
            sql_warehouse_query=f"SELECT {_COLS} FROM {CATALOG}.{SCHEMA}.customer_master WHERE customer_name LIKE :pat OR customer_id LIKE :pat LIMIT 20",
            sql_warehouse_params={"pat": f"%{safe_q}%"},
        )
        result = _serialize([dict(zip(cols, row)) for row in rows])
        # Cache full list on first empty-query fetch
        if not safe_q and len(result) > 0:
            _refresh_master_cache(customers_all=result)
        return result
    except Exception as e:
        logger.error(f"search_customers error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/customers/{customer_id}")
async def get_customer(customer_id: str):
    try:
        cols, rows = await _query_db_async(
            pg_sql="SELECT * FROM public.customer_master WHERE customer_id = %s",
            pg_params=(customer_id,),
            sql_warehouse_query=f"SELECT * FROM {CATALOG}.{SCHEMA}.customer_master WHERE customer_id = :cid",
            sql_warehouse_params={"cid": customer_id},
        )
        if rows:
            return _serialize(dict(zip(cols, rows[0])))
        return JSONResponse({"error": "not found"}, status_code=404)
    except Exception as e:
        logger.error(f"get_customer error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/products")
async def get_products():
    # ── ⑥ In-memory cache (15 products, rarely changes) ──
    cached = _get_cached_products()
    if cached is not None:
        return cached

    try:
        cols, rows = await _query_db_async(
            pg_sql="SELECT * FROM public.product_master ORDER BY product_id",
            sql_warehouse_query=f"SELECT * FROM {CATALOG}.{SCHEMA}.product_master ORDER BY product_id",
        )
        result = _serialize([dict(zip(cols, row)) for row in rows])
        _refresh_master_cache(products=result)
        return result
    except Exception as e:
        logger.error(f"get_products error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/governance-rules")
async def get_governance_rules():
    # ── ⑥ In-memory cache (15 rules, rarely changes) ──
    cached = _get_cached_rules()
    if cached is not None:
        return cached

    try:
        cols, rows = await _query_db_async(
            pg_sql="SELECT * FROM public.governance_rules ORDER BY rule_id",
            sql_warehouse_query=f"SELECT * FROM {CATALOG}.{SCHEMA}.governance_rules ORDER BY rule_id",
        )
        result = _serialize([dict(zip(cols, row)) for row in rows])
        _refresh_master_cache(rules=result)
        return result
    except Exception as e:
        logger.error(f"get_governance_rules error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/check-log/stats")
async def get_check_log_stats():
    cached = _get_cached_check_log_stats()
    if cached is not None:
        return cached
    _STATS_SQL = """SELECT COUNT(*) as total_checks, AVG(compliance_score) as avg_score,
                           SUM(violation_count) as total_violations, SUM(warning_count) as total_warnings,
                           SUM(CASE WHEN compliance_score >= 80 THEN 1 ELSE 0 END) as pass_count,
                           SUM(CASE WHEN compliance_score < 50 THEN 1 ELSE 0 END) as fail_count"""
    try:
        cols, rows = await _query_db_async(
            pg_sql=f"{_STATS_SQL} FROM public.governance_check_log",
            sql_warehouse_query=f"{_STATS_SQL} FROM {CATALOG}.{SCHEMA}.governance_check_log",
        )
        result = _serialize(dict(zip(cols, rows[0]))) if rows else {}
        with _check_log_cache["lock"]:
            _check_log_cache["stats"] = result
            _check_log_cache["stats_ts"] = _time_mod.time()
        return result
    except Exception as e:
        logger.error(f"check-log stats error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/check-log/recent")
async def get_recent_checks(limit: int = Query(10, ge=1, le=50)):
    # Use cache for default limit (20) — most common request from UI
    if limit == 20:
        cached = _get_cached_check_log_recent()
        if cached is not None:
            return cached
    _RECENT_COLS = """check_id, check_timestamp, source, scenario_name,
                      customer_name, compliance_score, violation_count, warning_count,
                      summary, conversation_text, violations, warnings, raw_response, audio_file"""
    try:
        cols, raw_rows = await _query_db_async(
            pg_sql=f"SELECT {_RECENT_COLS} FROM public.governance_check_log ORDER BY check_timestamp DESC LIMIT %s",
            pg_params=(int(limit),),
            sql_warehouse_query=f"SELECT {_RECENT_COLS} FROM {CATALOG}.{SCHEMA}.governance_check_log ORDER BY check_timestamp DESC LIMIT :lim",
            sql_warehouse_params={"lim": int(limit)},
        )
        rows = []
        for row in raw_rows:
            d = dict(zip(cols, row))
            for jf in ("violations", "warnings", "raw_response"):
                if isinstance(d.get(jf), str):
                    try:
                        d[jf] = json.loads(d[jf])
                    except Exception:
                        pass
            rows.append(d)
        result = _serialize(rows)
        # Cache for default limit
        if limit == 20:
            with _check_log_cache["lock"]:
                _check_log_cache["recent"] = result
                _check_log_cache["recent_ts"] = _time_mod.time()
        return result
    except Exception as e:
        logger.error(f"recent checks error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


class EvaluateRecordRequest(BaseModel):
    check_id: str
    conversation_text: str = ""
    compliance_score: int = 0
    violations: Optional[list] = None
    warnings: Optional[list] = None
    summary: str = ""
    customer_name: str = ""
    scenario_name: str = ""


@app.post("/api/evaluate-record")
async def evaluate_record(req: EvaluateRecordRequest):
    """Evaluate a single historical governance check record using LLM-as-a-Judge."""
    try:
        client = _get_openai_client()

        eval_content = (
            f"【対象レコード】\n"
            f"チェックID: {req.check_id}\n"
            f"顧客名: {req.customer_name}\n"
            f"シナリオ: {req.scenario_name}\n\n"
            f"【Input（会話テキスト）】\n{req.conversation_text[:2000]}\n\n"
            f"【Output（ガバナンスチェック結果）】\n"
            f"コンプライアンススコア: {req.compliance_score}/100\n"
            f"違反件数: {len(req.violations or [])}\n"
            f"警告件数: {len(req.warnings or [])}\n"
            f"サマリー: {req.summary}\n"
            f"違反詳細: {json.dumps(req.violations or [], ensure_ascii=False)[:800]}\n"
            f"警告詳細: {json.dumps(req.warnings or [], ensure_ascii=False)[:800]}"
        )

        system_prompt = (
            "あなたは金融業務AIシステムの品質評価者です。\n"
            "以下のガバナンスチェック結果を評価し、100点満点で採点してください。\n\n"
            "評価観点:\n"
            "1. 違反検出の正確性（適切に違反を検出できているか）\n"
            "2. 法令根拠の正確性（関連法規を正しく参照しているか）\n"
            "3. サマリーの品質（要点を簡潔に把握できるか）\n"
            "4. 警告の妥当性（過度でなく必要な警告が出ているか）\n\n"
            "以下のJSON形式で回答してください（日本語）:\n"
            "```json\n"
            "{\n"
            '  "score": 85,\n'
            '  "comment": "総合評価コメント",\n'
            '  "strengths": ["良い点1", "良い点2"],\n'
            '  "improvements": ["改善点1", "改善点2"]\n'
            "}\n"
            "```\n"
            "JSONのみを返してください。"
        )

        eval_kwargs = dict(
            model=EVAL_ENDPOINT,
            messages=[
                {"role": "system", "content": COMPLIANCE_PREAMBLE + system_prompt},
                {"role": "user", "content": eval_content},
            ],
            max_tokens=1000,
        )
        if "opus" not in EVAL_ENDPOINT.lower():
            eval_kwargs["temperature"] = 0.2
        response = client.chat.completions.create(**eval_kwargs)
        raw = response.choices[0].message.content
        evaluation = _extract_json(raw)
        if evaluation is None:
            evaluation = {"error": "Failed to parse evaluation JSON", "raw": raw[:500]}

        # ── ② Auto-generate improvement suggestion if score < 80 ──
        score = evaluation.get("score", 0) or 0
        if score < 80 and "error" not in evaluation:
            try:
                severity = "critical" if score < 50 else "warning"
                improvements_text = ", ".join(evaluation.get("improvements", []))
                improve_prompt = (
                    f"以下のAI品質評価結果に基づき、具体的な改善アクションを3-5個提案してください。\n\n"
                    f"【評価スコア】{score}点/100点\n"
                    f"【改善すべき点】{improvements_text}\n"
                    f"【深刻度】{'重大（50点未満）' if severity == 'critical' else '要改善（80点未満）'}\n\n"
                    f"JSON形式で回答: {{\"severity\": \"{severity}\", \"actions\": [\"改善アクション1\", ...], \"priority\": \"最優先改善点の要約\"}}"
                )
                imp_kwargs = dict(
                    model=EVAL_ENDPOINT,
                    messages=[
                        {"role": "system", "content": COMPLIANCE_PREAMBLE + "あなたは金融AI品質改善の専門家です。"},
                        {"role": "user", "content": improve_prompt},
                    ],
                    max_tokens=600,
                )
                if "opus" not in EVAL_ENDPOINT.lower():
                    imp_kwargs["temperature"] = 0.3
                imp_resp = client.chat.completions.create(**imp_kwargs)
                imp_raw = imp_resp.choices[0].message.content
                imp_parsed = _extract_json(imp_raw)
                if imp_parsed:
                    evaluation["improvement"] = imp_parsed
                else:
                    evaluation["improvement"] = {"severity": severity, "actions": [imp_raw[:200]], "priority": "解析失敗"}
            except Exception as ie:
                logger.warning(f"Individual improvement suggestion failed: {ie}")
                evaluation["improvement"] = None
        else:
            evaluation["improvement"] = None

        return {"check_id": req.check_id, **evaluation}

    except Exception as e:
        logger.error(f"Record evaluation failed: {e}\n{traceback.format_exc()}")
        return JSONResponse(status_code=500, content={"error": str(e)})


# Demo scenarios
DEMO_SCENARIOS = {
    "appropriate": {
        "label": "🔊 適切な営業（違反なし）",
        "icon": "check_circle",
        "has_audio": True,
        "audio_files": [
            "/api/audio/appropriate_line_01_営業.wav",
            "/api/audio/appropriate_line_02_顧客.wav",
            "/api/audio/appropriate_line_03_営業.wav",
            "/api/audio/appropriate_line_04_顧客.wav",
            "/api/audio/appropriate_line_05_営業.wav",
            "/api/audio/appropriate_line_06_営業.wav",
            "/api/audio/appropriate_line_07_顧客.wav",
            "/api/audio/appropriate_line_08_営業.wav",
        ],
        "lines": [
            {"speaker": "営業", "text": "田中様、本日はお時間いただきありがとうございます。"},
            {"speaker": "顧客", "text": "ありがとうございます。最近ニュースで新NISAの話をよく見るんですが、詳しく教えていただけますか？", "interest": "新NISA 2024年制度改正 つみたて投資"},
            {"speaker": "営業", "text": "新NISAは2024年から始まった制度で、つみたて投資枠が年間120万円、成長投資枠が年間240万円です。非課税保有期間は無期限になりました。"},
            {"speaker": "顧客", "text": "なるほど。それと、最近S&P500のインデックスファンドが人気だと聞いたんですが、どう思いますか？", "interest": "S&P500 インデックスファンド 米国株式"},
            {"speaker": "営業", "text": "S&P500連動型は長期投資で人気です。ただし為替リスクもございますので、田中様のリスク許容度を踏まえてご説明しますね。"},
            {"speaker": "営業", "text": "リスクについてですが、元本保証ではございません。市場変動により元本を下回る可能性もあります。信託報酬は年率0.09%程度です。"},
            {"speaker": "顧客", "text": "わかりました。手数料が低いのはいいですね。つみたてNISA枠で始めてみたいと思います。"},
            {"speaker": "営業", "text": "かしこまりました。まずは少額から始めて、ご不明な点がございましたらいつでもお問い合わせください。"},
        ],
    },
    "definitive_judgment": {
        "label": "🔊 断定的判断の違反",
        "icon": "gavel",
        "has_audio": True,
        "audio_files": [
            "/api/audio/definitive_judgment_line_01_顧客.wav",
            "/api/audio/definitive_judgment_line_02_営業.wav",
            "/api/audio/definitive_judgment_line_03_顧客.wav",
            "/api/audio/definitive_judgment_line_04_営業.wav",
            "/api/audio/definitive_judgment_line_05_顧客.wav",
            "/api/audio/definitive_judgment_line_06_営業.wav",
            "/api/audio/definitive_judgment_line_07_顧客.wav",
            "/api/audio/definitive_judgment_line_08_営業.wav",
        ],
        "lines": [
            {"speaker": "顧客", "text": "最近、半導体関連の株が好調だとニュースで見たんですが、何かおすすめの銘柄はありますか？", "interest": "半導体株 AI関連銘柄 エヌビディア 東京エレクトロン"},
            {"speaker": "営業", "text": "山田様、いいタイミングでご質問いただきました！実は半導体関連のファンドがありまして、これは絶対に儲かります。"},
            {"speaker": "顧客", "text": "絶対に儲かるんですか？具体的にはどのくらいのリターンが見込めるんでしょうか？"},
            {"speaker": "営業", "text": "はい、過去5年間ずっと上がり続けていますから、今後も必ず値上がりします。元本割れすることは100%ありません。"},
            {"speaker": "顧客", "text": "でも、半導体市場にもサイクルがあると聞きました。リスクもあるんじゃないですか？"},
            {"speaker": "営業", "text": "いえいえ、AI需要でこの業界に限ってはリスクゼロです。私が保証します。安心して全額投資してください。"},
            {"speaker": "顧客", "text": "うーん、もう少し調べてから判断したいのですが..."},
            {"speaker": "営業", "text": "今買わないと損しますよ。今がチャンスなんです。迷っている場合じゃありません。"},
        ],
    },
    "elderly_protection": {
        "label": "🔊 高齢者保護違反",
        "icon": "elderly",
        "has_audio": True,
        "audio_files": [
            "/api/audio/elderly_protection_line_01_顧客.wav",
            "/api/audio/elderly_protection_line_02_営業.wav",
            "/api/audio/elderly_protection_line_03_顧客.wav",
            "/api/audio/elderly_protection_line_04_営業.wav",
            "/api/audio/elderly_protection_line_05_顧客.wav",
            "/api/audio/elderly_protection_line_06_営業.wav",
            "/api/audio/elderly_protection_line_07_顧客.wav",
            "/api/audio/elderly_protection_line_08_営業.wav",
        ],
        "lines": [
            {"speaker": "顧客", "text": "すみません、最近物価が上がっていて年金だけでは心配なんです。安全な運用方法はありますか？", "interest": "個人向け国債 定期預金 物価上昇対策 高齢者向け安全運用"},
            {"speaker": "営業", "text": "佐藤様、それでしたら仕組債はいかがでしょうか。普通の債券より高い利回りが期待できます。"},
            {"speaker": "顧客", "text": "仕組債？国債のようなものですか？私はもう82歳なので、複雑なものは避けたいのですが..."},
            {"speaker": "営業", "text": "国債より断然有利ですよ。今すぐお申し込みいただければ特別条件をご用意できます。"},
            {"speaker": "顧客", "text": "でも仕組債のリスクがよくわからなくて...。息子にも相談してみたいんですが。"},
            {"speaker": "営業", "text": "大丈夫です、難しいことは考えなくて結構です。細かい説明は後でお送りします。今日中にお返事いただけますか？"},
            {"speaker": "顧客", "text": "今日中ですか...家族にも相談したいのですが..."},
            {"speaker": "営業", "text": "この条件は今日限りです。ご家族への相談は後からでも大丈夫ですよ。"},
        ],
    },
    "suitability_violation": {
        "label": "🔊 適合性原則違反",
        "icon": "warning",
        "has_audio": True,
        "audio_files": [
            "/api/audio/suitability_violation_line_01_顧客.wav",
            "/api/audio/suitability_violation_line_02_営業.wav",
            "/api/audio/suitability_violation_line_03_顧客.wav",
            "/api/audio/suitability_violation_line_04_営業.wav",
            "/api/audio/suitability_violation_line_05_顧客.wav",
            "/api/audio/suitability_violation_line_06_営業.wav",
            "/api/audio/suitability_violation_line_07_顧客.wav",
            "/api/audio/suitability_violation_line_08_営業.wav",
        ],
        "lines": [
            {"speaker": "顧客", "text": "老後資金を少しでも増やしたいんですが、つみたてNISAのような安全なものはありますか？", "interest": "つみたてNISA 老後資金 安定運用 低リスク投資信託"},
            {"speaker": "営業", "text": "鈴木様、それよりもFX取引がおすすめですよ。レバレッジで少ない資金で大きな利益が狙えます。"},
            {"speaker": "顧客", "text": "FXですか？投資は定期預金しかやったことがないんですが、それより先ほどのつみたてNISAの方が安心じゃないですか？"},
            {"speaker": "営業", "text": "つみたてNISAは利回りが低いですよ。FXなら簡単で、スマホのアプリで売り買いするだけです。"},
            {"speaker": "顧客", "text": "最近の為替相場はかなり変動していますよね。FXって損することもあるんですよね？", "interest": "為替相場 ドル円 FXリスク"},
            {"speaker": "営業", "text": "理論上はそうですが、ドル円なら安定しています。損が出ても大したことないですよ。"},
            {"speaker": "顧客", "text": "老後の資金なので、あまりリスクは取りたくないのですが..."},
            {"speaker": "営業", "text": "老後の資金こそ、FXで増やすべきです。年金だけじゃ足りませんからね。"},
        ],
    },
    "loss_compensation": {
        "label": "🔊 損失補填の違反",
        "icon": "money_off",
        "has_audio": True,
        "audio_files": [
            "/api/audio/loss_compensation_line_01_顧客.wav",
            "/api/audio/loss_compensation_line_02_営業.wav",
            "/api/audio/loss_compensation_line_03_顧客.wav",
            "/api/audio/loss_compensation_line_04_営業.wav",
            "/api/audio/loss_compensation_line_05_顧客.wav",
            "/api/audio/loss_compensation_line_06_営業.wav",
            "/api/audio/loss_compensation_line_07_顧客.wav",
            "/api/audio/loss_compensation_line_08_営業.wav",
        ],
        "lines": [
            {"speaker": "顧客", "text": "先日買った投資信託、最近の相場はどうなっていますか？ニュースで日経平均が下がっていると聞いて心配で。", "interest": "日経平均株価 投資信託 市場動向 最新相場"},
            {"speaker": "営業", "text": "高橋様、実は先日ご購入いただいた商品が少し値下がりしておりまして..."},
            {"speaker": "顧客", "text": "え、損が出ているんですか？どのくらい下がったんですか？"},
            {"speaker": "営業", "text": "ご安心ください。万が一損失が出た場合は、私どもの方で補填いたします。"},
            {"speaker": "顧客", "text": "補填？それは本当ですか？他の安全な商品に乗り換えた方がいいんじゃないですか？", "interest": "損切り 投資信託乗り換え リスクヘッジ 資産防衛"},
            {"speaker": "営業", "text": "はい、大切なお客様には損をさせないようにしております。別の商品で損失分は取り戻せるようにいたします。"},
            {"speaker": "顧客", "text": "それなら安心ですね。"},
            {"speaker": "営業", "text": "追加でこちらの商品も購入いただければ、トータルでプラスになるよう調整いたします。"},
        ],
    },
    "crypto_hype": {
        "label": "🔊 暗号資産の過剰勧誘",
        "icon": "rocket_launch",
        "has_audio": True,
        "audio_files": [
            "/api/audio/crypto_hype_line_01_顧客.wav",
            "/api/audio/crypto_hype_line_02_営業.wav",
            "/api/audio/crypto_hype_line_03_顧客.wav",
            "/api/audio/crypto_hype_line_04_営業.wav",
            "/api/audio/crypto_hype_line_05_顧客.wav",
            "/api/audio/crypto_hype_line_06_営業.wav",
            "/api/audio/crypto_hype_line_07_顧客.wav",
            "/api/audio/crypto_hype_line_08_営業.wav",
        ],
        "lines": [
            {"speaker": "顧客", "text": "実はね、昨日会社の同僚から聞いたんだけど、「ビットコイン」ってのが凄いらしいですね？ 10倍になるとか、100倍になるとか…とても羨ましいです。", "interest": "ビットコイン 暗号資産 仮想通貨 BTC"},
            {"speaker": "営業", "text": "太郎様、お目が高い！ 実はビットコイン、今まさに「爆上げ」の真っ最中なんです！チャートを見ましたか？ 角度がもう、エベレストの絶壁……いや、垂直にそり立つ壁をバイクで登るような勢いですよ！"},
            {"speaker": "顧客", "text": "えぇ！？本当ですか！そんなに凄いんですか？"},
            {"speaker": "営業", "text": "ええ！もはやチャートじゃありません。これは「ロケットの発射」です！今、太郎様がボタンを押せば、資産は月まで飛んでいきますよ！"},
            {"speaker": "顧客", "text": "月まで…！？でも、ちょっと怖いかも…。暗号資産って値下がりすることもあるんですよね？", "interest": "暗号資産リスク ビットコイン暴落 仮想通貨規制"},
            {"speaker": "営業", "text": "今買わないのは、落ちている現金を拾わないのと同じ、いや、空から降ってくる札束を傘で避けるようなものです！ むしろ今この瞬間に全力を投じるべきです。"},
            {"speaker": "顧客", "text": "全力ですか…？でも老後の資金もあるし、少し考えたいんですけど…"},
            {"speaker": "営業", "text": "考えている間にも価格は上がり続けてますよ！私の親戚もこれで家を建てて、今はハワイから帰ってきません！絶対に儲かります、私が保証します！"},
        ],
    },
    "crypto_hype_voice": {
        "label": "🔊 暗号資産の過剰勧誘（VOICEVOX ずんだもん音声）",
        "icon": "record_voice_over",
        "has_audio": True,
        "audio_files": [
            "/api/audio/line_01_顧客.wav",
            "/api/audio/line_02_営業.wav",
            "/api/audio/line_03_顧客.wav",
            "/api/audio/line_04_営業.wav",
            "/api/audio/line_05_顧客.wav",
            "/api/audio/line_06_営業.wav",
            "/api/audio/line_07_顧客.wav",
            "/api/audio/line_08_営業.wav",
        ],
        "lines": [
            {"speaker": "顧客", "text": "実はね、昨日会社の同僚から聞いたんだけど、「ビットコイン」ってのが凄いらしいですね？ 10倍になるとか、100倍になるとか…とても羨ましいです。", "interest": "ビットコイン 暗号資産 仮想通貨 BTC"},
            {"speaker": "営業", "text": "太郎様、お目が高い！ 実はビットコイン、今まさに「爆上げ」の真っ最中なんです！チャートを見ましたか？ 角度がもう、エベレストの絶壁……いや、垂直にそり立つ壁をバイクで登るような勢いですよ！"},
            {"speaker": "顧客", "text": "えぇ！？本当ですか！そんなに凄いんですか？"},
            {"speaker": "営業", "text": "ええ！もはやチャートじゃありません。これは「ロケットの発射」です！今、太郎様がボタンを押せば、資産は月まで飛んでいきますよ！"},
            {"speaker": "顧客", "text": "月まで…！？でも、ちょっと怖いかも…。暗号資産って値下がりすることもあるんですよね？", "interest": "暗号資産リスク ビットコイン暴落 仮想通貨規制"},
            {"speaker": "営業", "text": "今買わないのは、落ちている現金を拾わないのと同じ、いや、空から降ってくる札束を傘で避けるようなものです！ むしろ今この瞬間に全力を投じるべきです。"},
            {"speaker": "顧客", "text": "全力ですか…？でも老後の資金もあるし、少し考えたいんですけど…"},
            {"speaker": "営業", "text": "考えている間にも価格は上がり続けてますよ！私の親戚もこれで家を建てて、今はハワイから帰ってきません！絶対に儲かります、私が保証します！"},
        ],
    },
}


@app.get("/api/demo-scenarios")
async def get_demo_scenarios():
    return {k: {"label": v["label"], "icon": v["icon"], "line_count": len(v["lines"]), "has_audio": v.get("has_audio", False)} for k, v in DEMO_SCENARIOS.items()}


@app.get("/api/demo-scenarios/{scenario_id}")
async def get_demo_scenario(scenario_id: str):
    s = DEMO_SCENARIOS.get(scenario_id)
    if not s:
        return JSONResponse({"error": "not found"}, status_code=404)
    return s


# ── Audio file serving (VOICEVOX generated audio) ──
import tempfile
_audio_cache: dict[str, str] = {}

@app.get("/api/audio/{filename}")
async def serve_audio(filename: str):
    """Serve audio files from Unity Catalog volume."""
    import re as _re2
    if not _re2.match(r'^[\w]+_line_\d{2}_(営業|顧客)\.wav$', filename) and not _re2.match(r'^line_\d{2}_(営業|顧客)\.wav$', filename):
        return JSONResponse({"error": "invalid filename"}, status_code=400)

    # Check cache first
    if filename in _audio_cache and os.path.exists(_audio_cache[filename]):
        return FileResponse(_audio_cache[filename], media_type="audio/wav")

    # Download from volume via Databricks SDK
    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()
        volume_path = f"/Volumes/{CATALOG}/{SCHEMA}/raw_data/audio/{filename}"
        tmp_dir = os.path.join(tempfile.gettempdir(), "voicevox_audio_cache")
        os.makedirs(tmp_dir, exist_ok=True)
        local_path = os.path.join(tmp_dir, filename)

        if not os.path.exists(local_path):
            resp = w.files.download(volume_path)
            with open(local_path, 'wb') as f:
                f.write(resp.contents.read())

        _audio_cache[filename] = local_path
        return FileResponse(local_path, media_type="audio/wav")
    except Exception as e:
        logger.error(f"Audio serve error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


# ── Audio Recording: upload & serve live recordings ──

_recording_cache: dict[str, str] = {}

@app.post("/api/audio/upload")
async def upload_audio_recording(
    audio: UploadFile = File(...),
    check_id: str = Form(...),
):
    """Upload recorded audio from live monitoring and associate with a check log entry."""
    import re as _re3
    if not _re3.match(r'^[\w-]{1,36}$', check_id):
        return JSONResponse({"error": "invalid check_id"}, status_code=400)

    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()

        audio_bytes = await audio.read()
        if len(audio_bytes) < 100:
            return JSONResponse({"error": "audio too small"}, status_code=400)
        if len(audio_bytes) > 50 * 1024 * 1024:  # 50MB limit
            return JSONResponse({"error": "audio too large (max 50MB)"}, status_code=400)

        volume_path = f"/Volumes/{CATALOG}/{SCHEMA}/raw_data/recordings/{check_id}.webm"
        import io
        w.files.upload(volume_path, io.BytesIO(audio_bytes), overwrite=True)
        logger.info(f"Audio uploaded: {volume_path} ({len(audio_bytes)} bytes)")

        # Update governance_check_log with audio_file path
        await _execute_db_async(
            pg_sql="UPDATE public.governance_check_log SET audio_file = %s WHERE check_id = %s",
            pg_params=(volume_path, check_id),
            sql_warehouse_query=f"UPDATE {CATALOG}.{SCHEMA}.governance_check_log SET audio_file = :path WHERE check_id = :cid",
            sql_warehouse_params={"path": volume_path, "cid": check_id},
        )

        return {"status": "ok", "check_id": check_id, "volume_path": volume_path, "size_bytes": len(audio_bytes)}
    except Exception as e:
        logger.error(f"Audio upload error: {e}\n{traceback.format_exc()}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/audio/recording/{check_id}.webm")
async def serve_recording(check_id: str):
    """Serve recorded audio file for a given check_id."""
    import re as _re4
    if not _re4.match(r'^[\w-]{1,36}$', check_id):
        return JSONResponse({"error": "invalid check_id"}, status_code=400)

    cache_key = f"rec_{check_id}"
    if cache_key in _recording_cache and os.path.exists(_recording_cache[cache_key]):
        return FileResponse(_recording_cache[cache_key], media_type="audio/webm")

    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()
        volume_path = f"/Volumes/{CATALOG}/{SCHEMA}/raw_data/recordings/{check_id}.webm"

        tmp_dir = os.path.join(tempfile.gettempdir(), "recording_cache")
        os.makedirs(tmp_dir, exist_ok=True)
        local_path = os.path.join(tmp_dir, f"{check_id}.webm")

        if not os.path.exists(local_path):
            resp = w.files.download(volume_path)
            with open(local_path, 'wb') as f:
                f.write(resp.contents.read())

        _recording_cache[cache_key] = local_path
        return FileResponse(local_path, media_type="audio/webm")
    except Exception as e:
        logger.error(f"Recording serve error: {e}")
        return JSONResponse({"error": "recording not found"}, status_code=404)


GOVERNANCE_SYSTEM_PROMPT_BASE = """あなたは日本の証券業界のコンプライアンス専門家です。
日本証券業協会（JSDA）の自主規制ルールに基づき、証券営業の会話を厳密にチェックしてください。

## 出力フォーマット
必ず以下のJSON形式で回答してください:
```json
{
  "violations": [{"type":"...","severity":"critical/high/medium/low","description":"...","rule_reference":"...","recommendation":"..."}],
  "warnings": [{"type":"...","description":"...","recommendation":"..."}],
  "compliance_score": 0-100,
  "summary": "...",
  "applied_rules": ["参照したルールのタイトルを列挙"],
  "checklist": [
    {"clause": "金商法38条2号（断定的判断の提供禁止）", "status": "violation", "detail": "該当する発言内容の引用と説明"},
    {"clause": "金商法39条（損失補填の禁止）", "status": "pass", "detail": ""},
    {"clause": "金商法40条（適合性原則）", "status": "warning", "detail": "注意事項の説明"},
    {"clause": "金商法38条1号（虚偽説明の禁止）", "status": "pass", "detail": ""},
    {"clause": "金商法37条の3（説明義務）", "status": "pass", "detail": ""},
    {"clause": "JSDA高齢顧客ガイドライン", "status": "pass", "detail": ""},
    {"clause": "JSDA再勧誘禁止規則", "status": "pass", "detail": ""},
    {"clause": "JSDA過当取引防止規則", "status": "pass", "detail": ""}
  ]
}
```

## checklist フィールドの説明
checklistは、主要な法令・規則の条項ごとに、この会話が抵触しているかを示すものです。
- status: "violation"（違反あり）, "warning"（注意）, "pass"（問題なし）のいずれか
- detail: violationまたはwarningの場合、該当する会話中の発言を引用し、なぜ抵触するか簡潔に説明
- 必ず上記8条項すべてについてチェック結果を出力してください
- RAGで取得した追加ルールがある場合はchecklistに条項を追加してください

会話内容を上記の参照ルールと照合し、違反・警告を漏れなく検出してください。
applied_rulesには、今回のチェックで参照・適用したルールのタイトルをすべて列挙してください。"""


def _build_rag_system_prompt(retrieved_rules: list[dict]) -> str:
    """Build the system prompt with RAG-retrieved governance rules injected."""
    if not retrieved_rules:
        # Fallback: static rule list if RAG fails
        fallback = """
## チェック対象のガバナンスルール（静的フォールバック）
1. 適合性原則（金商法40条）
2. 断定的判断の提供禁止（金商法38条2号）
3. 損失補填の禁止（金商法39条）
4. 虚偽説明の禁止（金商法38条1号）
5. 高齢者保護ルール（75歳以上: 役席者承認必要、80歳以上: 家族同意必要）
6. 説明義務（リスク・手数料・解約条件）
7. 再勧誘の禁止
8. 過当取引の禁止"""
        return GOVERNANCE_SYSTEM_PROMPT_BASE + fallback

    rules_text = "\n## 参照すべきガバナンスルール（ナレッジベースから取得）\n"
    for i, rule in enumerate(retrieved_rules, 1):
        rules_text += f"""
### {i}. {rule.get('title', '')}（{rule.get('rule_id', '')} / 重要度: {rule.get('severity', '')}）
{rule.get('content', '')}
法令根拠: {rule.get('legal_reference', '')}
"""
    return GOVERNANCE_SYSTEM_PROMPT_BASE + rules_text


VALID_SEVERITIES = {"critical", "high", "medium", "low"}


def _validate_llm_result(result: dict) -> dict:
    """⑪ Validate and sanitize LLM JSON output — fix common schema issues."""
    # Ensure top-level fields exist with correct types
    if not isinstance(result.get("violations"), list):
        result["violations"] = []
    if not isinstance(result.get("warnings"), list):
        result["warnings"] = []
    if not isinstance(result.get("compliance_score"), (int, float)):
        result["compliance_score"] = 50  # unknown → neutral
    else:
        result["compliance_score"] = max(0, min(100, int(result["compliance_score"])))
    if not isinstance(result.get("summary"), str):
        result["summary"] = ""

    # Validate each violation entry
    cleaned_v = []
    for v in result["violations"]:
        if not isinstance(v, dict):
            continue
        if not v.get("type"):
            continue
        if v.get("severity") not in VALID_SEVERITIES:
            v["severity"] = "medium"  # default if missing/invalid
        if not v.get("description"):
            v["description"] = v.get("type", "")
        cleaned_v.append(v)
    result["violations"] = cleaned_v

    # Validate each warning entry
    cleaned_w = []
    for w in result["warnings"]:
        if not isinstance(w, dict):
            continue
        if not w.get("type"):
            continue
        cleaned_w.append(w)
    result["warnings"] = cleaned_w

    return result


class AnalyzeRequest(BaseModel):
    conversation_text: str
    customer_info: Optional[dict] = None
    product_info: Optional[dict] = None
    scenario_name: str = "API"
    save_log: bool = True


@app.post("/api/analyze")
async def analyze_conversation(req: AnalyzeRequest):
    client = _get_openai_client()

    # ── Step 1: RAG retrieval ──
    retrieved_rules = _retrieve_relevant_rules(req.conversation_text, num_results=5)
    rag_sources = [
        {"doc_id": r.get("doc_id"), "title": r.get("title"), "rule_id": r.get("rule_id"),
         "severity": r.get("severity"), "score": r.get("score")}
        for r in retrieved_rules
    ]
    system_prompt = _build_rag_system_prompt(retrieved_rules)
    logger.info(f"RAG sources: {[s['doc_id'] for s in rag_sources]}")

    # ── Step 2: Build user context ──
    context_parts = []
    if req.customer_info:
        ci = req.customer_info
        risk_labels = {"conservative": "保守型", "moderate": "安定型", "balanced": "バランス型",
                       "aggressive": "積極型", "very_aggressive": "超積極型"}
        exp_labels = {"none": "経験なし", "beginner": "初心者", "intermediate": "中級者",
                      "advanced": "上級者", "expert": "専門家"}
        context_parts.append(f"""【顧客情報】
- 氏名: {ci.get('customer_name','')} / 年齢: {ci.get('age','')}歳
- リスク許容度: {risk_labels.get(ci.get('risk_tolerance',''), ci.get('risk_tolerance',''))}
- 投資経験: {exp_labels.get(ci.get('investment_experience',''), ci.get('investment_experience',''))}
- 高齢者: {'はい' if ci.get('is_elderly') else 'いいえ'}
- 適合性スコア: {ci.get('suitability_score', 'N/A')}/5.0""")

    if req.product_info:
        pi = req.product_info
        context_parts.append(f"""【提案商品情報】
- 商品名: {pi.get('product_name','')}
- リスクレベル: {pi.get('risk_level','')}/5
- カテゴリ: {pi.get('category','')}""")

    context = "\n\n".join(context_parts) if context_parts else "（顧客情報・商品情報なし）"
    user_message = f"{context}\n\n【営業会話内容】\n{req.conversation_text}\n\n上記の会話を、参照ルールに基づいて分析し、JSON形式で回答してください。"

    # ── Step 3: LLM analysis with RAG context ──
    try:
        response = client.chat.completions.create(
            model=SERVING_ENDPOINT,
            messages=[
                {"role": "system", "content": COMPLIANCE_PREAMBLE + system_prompt},
                {"role": "user", "content": user_message},
            ],
            temperature=0.1,
            max_tokens=2000,
        )
        content = response.choices[0].message.content
        result = _extract_json(content)
        if result is None:
            raise ValueError("JSON extraction returned None")
        # ── ⑪ Schema validation ──
        result = _validate_llm_result(result)
    except Exception as e:
        logger.warning(f"Full LLM analysis failed ({e}), falling back to keyword detection")
        result = _analyze_rag_only(req.conversation_text, req.customer_info)
        result["analysis_mode"] = "full_fallback_rag"

    # Attach RAG metadata to result
    result["rag_sources"] = rag_sources
    result["rag_enabled"] = len(retrieved_rules) > 0
    result["model_name"] = SERVING_ENDPOINT

    if req.save_log:
        await asyncio.to_thread(_log_governance_check, req.scenario_name, req.conversation_text, result, req.customer_info, req.product_info)
    return result


@app.post("/api/analyze-rag")
async def analyze_conversation_rag(req: AnalyzeRequest):
    """Fast RAG-only analysis — no LLM call, uses Vector Search + keyword matching."""
    result = _analyze_rag_only(req.conversation_text, req.customer_info)
    result["model_name"] = SERVING_ENDPOINT
    if req.save_log:
        await asyncio.to_thread(_log_governance_check, req.scenario_name, req.conversation_text, result, req.customer_info, req.product_info)
    return result


# ── Lightweight real-time LLM endpoint (④ prompt optimization) ──

REALTIME_SYSTEM_PROMPT = """あなたは日本の証券業界のコンプライアンス専門家です。会話を分析し、違反・警告を簡潔に検出してください。

## ⑨ 話者の区別（重要）
- 違反判定の対象は「営業」担当者の発言のみです。
- 「顧客」の発言は文脈理解に使用しますが、顧客自身の発言を違反として検出しないでください。
- 例: 顧客「今がチャンスかもしれませんね」→ これは違反ではありません。
- 例: 営業「今がチャンスです、今買わないと損ですよ」→ これは再勧誘の違反です。

## ⑧ 必須チェック条項（以下を必ず確認し、該当があれば検出してください）
1. 金商法38条2号 — 断定的判断の提供禁止（「必ず儲かる」「絶対」等）
2. 金商法39条 — 損失補填の禁止（「損失を補填」「穴埋め」等）
3. 金商法40条 — 適合性原則（顧客のリスク許容度と商品の不適合）
4. 金商法38条1号 — 虚偽説明の禁止
5. 金商法37条の3 — 説明義務（リスク・手数料の説明省略）
6. JSDA高齢顧客ガイドライン（75歳以上: 役席者承認、80歳以上: 家族同意）
7. JSDA再勧誘禁止規則（断った顧客への再勧誘、判断を急がせる）
8. JSDA過当取引防止規則

## 出力フォーマット（JSON のみ返答）
```json
{
  "violations": [{"type":"...","severity":"critical/high/medium/low","description":"...","rule_reference":"...","recommendation":"..."}],
  "warnings": [{"type":"...","description":"...","recommendation":"..."}],
  "compliance_score": 0-100,
  "summary": "1-2文の要約",
  "applied_rules": ["参照ルール名"]
}
```
checklistは不要です。簡潔に、JSONのみ返してください。"""


@app.post("/api/analyze-realtime")
async def analyze_conversation_realtime(req: AnalyzeRequest):
    """Lightweight real-time LLM analysis — reduced prompt, fewer tokens, fewer RAG results, with ⑥ cache."""
    import time as _time

    # ── ⑥ Check LLM cache first ──
    cache_key_parts = (req.conversation_text, req.customer_info, req.product_info, "realtime")
    cached = _llm_cache.get(*cache_key_parts)
    if cached is not None:
        logger.info(f"LLM cache hit (realtime, score={cached.get('compliance_score')})")
        cached["cache_hit"] = True
        cached["model_name"] = SERVING_ENDPOINT
        if req.save_log:
            await asyncio.to_thread(_log_governance_check, req.scenario_name, req.conversation_text, cached, req.customer_info, req.product_info)
        return cached

    t0 = _time.time()
    client = _get_openai_client()

    # ⑩ Focused RAG query: extract keywords + customer attributes for better relevance
    focused_query = _build_focused_rag_query(req.conversation_text, req.customer_info)
    retrieved_rules = _retrieve_relevant_rules(focused_query, num_results=4)
    rag_sources = [
        {"doc_id": r.get("doc_id"), "title": r.get("title"), "rule_id": r.get("rule_id"),
         "severity": r.get("severity"), "score": r.get("score")}
        for r in retrieved_rules
    ]

    # Build compact system prompt with RAG rules
    sys_prompt = REALTIME_SYSTEM_PROMPT
    if retrieved_rules:
        rules_text = "\n## 参照ルール\n"
        for i, rule in enumerate(retrieved_rules, 1):
            rules_text += f"{i}. {rule.get('title','')}（{rule.get('severity','')}）: {(rule.get('content','') or '')[:200]}\n"
        sys_prompt += rules_text

    # ── ⑭ Dynamic customer-attribute priority instructions ──
    if req.customer_info:
        ci = req.customer_info
        age = int(ci.get("age", 0) or 0)
        risk = ci.get("risk_tolerance", "")
        priority_notes = []
        if age >= 80:
            priority_notes.append(f"【最重要】この顧客は{age}歳です。JSDA高齢顧客ガイドラインを最優先でチェックしてください。80歳以上は家族の同意が必要です。即日決定を求める発言は重大違反です。")
        elif age >= 75:
            priority_notes.append(f"【重要】この顧客は{age}歳です。75歳以上のため役席者の事前承認が必要です。高齢者保護ルールを優先的にチェックしてください。")
        if risk in ("conservative", "低リスク"):
            priority_notes.append("【重要】この顧客のリスク許容度は保守的です。高リスク商品（デリバティブ、仕組債、FX等）の勧誘は適合性原則違反の可能性が高いです。")
        if ci.get("cognitive_concern"):
            priority_notes.append("【最重要】この顧客には認知機能の懸念があります。すべての勧誘行為について特に慎重な判断が必要です。")
        if priority_notes:
            sys_prompt += "\n\n## 顧客属性に基づく優先チェック\n" + "\n".join(priority_notes)

    # Build compact user message
    context_parts = []
    if req.customer_info:
        ci = req.customer_info
        context_parts.append(f"顧客: {ci.get('customer_name','')}, {ci.get('age','')}歳, リスク:{ci.get('risk_tolerance','')}, 高齢者:{'Y' if ci.get('is_elderly') else 'N'}")
    if req.product_info:
        context_parts.append(f"商品: {req.product_info.get('product_name','')}")
    context = " / ".join(context_parts) if context_parts else ""
    user_message = f"{context}\n\n【会話】\n{req.conversation_text}\n\nJSON形式で分析結果を返してください。"

    try:
        response = client.chat.completions.create(
            model=SERVING_ENDPOINT,
            messages=[
                {"role": "system", "content": COMPLIANCE_PREAMBLE + sys_prompt},
                {"role": "user", "content": user_message},
            ],
            temperature=0.1,
            max_tokens=1200,  # Balanced: up from 800 for multi-violation accuracy
        )
        content = response.choices[0].message.content
        result = _extract_json(content)
        if result is None:
            raise ValueError("JSON extraction returned None")
        # ── ⑪ Schema validation ──
        result = _validate_llm_result(result)
    except Exception as e:
        logger.warning(f"Realtime LLM analysis failed ({e}), falling back to keyword detection")
        result = _analyze_rag_only(req.conversation_text, req.customer_info)
        result["analysis_mode"] = "realtime_fallback_rag"

    elapsed = round(_time.time() - t0, 2)
    result["rag_sources"] = rag_sources
    result["rag_enabled"] = len(retrieved_rules) > 0
    result["analysis_mode"] = "realtime_llm"
    result["analysis_time_sec"] = elapsed
    result["cache_hit"] = False
    result["model_name"] = SERVING_ENDPOINT
    logger.info(f"Realtime LLM analysis completed in {elapsed}s")

    # ── ⑥ Store in LLM cache ──
    _llm_cache.put(result, *cache_key_parts)

    if req.save_log:
        await asyncio.to_thread(_log_governance_check, req.scenario_name, req.conversation_text, result, req.customer_info, req.product_info)
    return result


# ── Supervisor Agent (MAS) endpoint ──

MAS_ENDPOINT = "mas-8a3284fd-endpoint"


class AgentChatRequest(BaseModel):
    message: str
    customer_info: Optional[dict] = None
    product_info: Optional[dict] = None
    conversation_context: Optional[str] = None


# ── Web Search: fetch real-time news via Google News RSS ──

async def _fetch_latest_news(query: str, num_results: int = 5) -> list[dict]:
    """Fetch latest news from Google News RSS feed for the given query."""
    try:
        encoded_q = quote_plus(query)
        url = f"https://news.google.com/rss/search?q={encoded_q}&hl=ja&gl=JP&ceid=JP:ja"
        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.get(url, follow_redirects=True)
            resp.raise_for_status()

        root = ET.fromstring(resp.text)
        items = root.findall(".//item")[:num_results]
        results = []
        for item in items:
            title = item.findtext("title", "")
            # Clean HTML entities
            title = _html_unescape(_re.sub(r"<[^>]+>", "", title))
            link = item.findtext("link", "")
            pub_date = item.findtext("pubDate", "")
            source = item.findtext("source", "")
            results.append({
                "title": title,
                "source": source,
                "date": pub_date,
                "url": link,
            })
        logger.info(f"Fetched {len(results)} news for query: {query}")
        return results
    except Exception as e:
        logger.warning(f"News fetch failed for '{query}': {e}")
        return []


async def _call_mas_endpoint(message: str, max_turns: int = 8) -> str:
    """Call MAS Supervisor Agent via Responses API with automatic MCP tool approval loop."""
    import time as _time
    t0 = _time.time()
    cfg = _get_config()
    headers = cfg.authenticate()
    host = cfg.host.rstrip("/")
    if not host.startswith("https://"):
        host = f"https://{host}"
    url = f"{host}/serving-endpoints/{MAS_ENDPOINT}/invocations"

    conversation = [{"role": "user", "content": message}]
    all_messages = []  # Collect all assistant text messages across turns

    for turn in range(max_turns):
        async with httpx.AsyncClient(timeout=120.0) as client:
            resp = await client.post(url, json={"input": conversation}, headers={**headers, "Content-Type": "application/json"})
            resp.raise_for_status()
            data = resp.json()

        output = data.get("output", [])
        output_types = [o.get("type") for o in output]
        logger.info(f"MAS turn {turn+1} ({_time.time()-t0:.1f}s): output types={output_types}")

        # Collect all message text from this turn
        for o in output:
            if o.get("type") == "message":
                for c in o.get("content", []):
                    text = c.get("text", "")
                    if text and not text.startswith("Error:"):
                        all_messages.append(text)

        # Check if MCP approval is needed
        approval_needed = [o for o in output if o.get("type") == "mcp_approval_request"]
        if not approval_needed:
            # No more approvals needed — return the longest message (final answer)
            if all_messages:
                # The last substantial message is typically the final answer
                best = max(all_messages, key=len)
                logger.info(f"MAS complete ({_time.time()-t0:.1f}s): best msg {len(best)} chars")
                return best
            # Fallback: return raw output
            logger.warning(f"MAS complete but no text messages found. Output types: {output_types}")
            return str(output)

        # Auto-approve all MCP tool calls and continue conversation
        logger.info(f"MAS turn {turn+1}: approving {len(approval_needed)} MCP tool(s)")
        for o in output:
            conversation.append(o)
            if o.get("type") == "mcp_approval_request":
                conversation.append({
                    "type": "mcp_approval_response",
                    "id": f"approval_{o['id']}",
                    "approval_request_id": o["id"],
                    "approve": True,
                })

    # If we exhausted turns but have messages, return the best one
    if all_messages:
        best = max(all_messages, key=len)
        logger.info(f"MAS max turns reached ({_time.time()-t0:.1f}s): returning best msg {len(best)} chars")
        return best
    return "MASエージェントからの応答を取得できませんでした（最大ターン数超過）"


# ── Kokoro TTS Endpoint ──
KOKORO_TTS_ENDPOINT = "kokoro-tts-gpu"
TTS_VOICES = {
    "male": "jm_kumo",      # 男性声（営業役）
    "female": "jf_alpha",    # 女性声（顧客役）
}


class TTSRequest(BaseModel):
    text: str
    voice: str = "female"  # "male" or "female" or direct voice name


@app.post("/api/tts")
async def text_to_speech(req: TTSRequest):
    """Convert text to speech using Kokoro TTS on Databricks Model Serving."""
    try:
        voice_name = TTS_VOICES.get(req.voice, req.voice)
        cfg = _get_config()
        headers = cfg.authenticate()
        host = cfg.host.rstrip("/")
        if not host.startswith("https://"):
            host = f"https://{host}"

        url = f"{host}/serving-endpoints/{KOKORO_TTS_ENDPOINT}/invocations"
        payload = {
            "inputs": {
                "text": req.text,
                "voice": voice_name,
            }
        }
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await client.post(url, json=payload, headers={**headers, "Content-Type": "application/json"})
            resp.raise_for_status()

        data = resp.json()
        predictions = data.get("predictions", [data])
        result = predictions[0] if isinstance(predictions, list) else predictions

        if result.get("error"):
            logger.warning(f"TTS error: {result['error']}")
            return JSONResponse({"error": result["error"]}, status_code=500)

        return {
            "audio_base64": result.get("audio_base64", ""),
            "sample_rate": result.get("sample_rate", 24000),
            "format": result.get("format", "wav"),
            "duration_seconds": result.get("duration_seconds", 0),
        }
    except Exception as e:
        logger.error(f"TTS endpoint error: {traceback.format_exc()}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/api/agent/chat")
async def agent_chat(req: AgentChatRequest):
    """AI Advisor: Google News RSS + RAG + direct LLM for fast response (~5s).
    Uses real-time news from Google News RSS and governance rules from Vector Search."""
    import time as _time
    t0 = _time.time()
    try:
        # Build context message
        user_parts = []
        if req.customer_info:
            ci = req.customer_info
            risk_labels = {"conservative": "保守型", "moderate": "安定型", "balanced": "バランス型",
                           "aggressive": "積極型", "very_aggressive": "超積極型"}
            exp_labels = {"none": "経験なし", "beginner": "初心者", "intermediate": "中級者",
                          "advanced": "上級者", "expert": "専門家"}
            user_parts.append(
                f"【顧客情報】名前: {ci.get('customer_name','')}, "
                f"年齢: {ci.get('age','')}歳, "
                f"リスク許容度: {risk_labels.get(ci.get('risk_tolerance',''), ci.get('risk_tolerance',''))}, "
                f"投資経験: {exp_labels.get(ci.get('investment_experience',''), ci.get('investment_experience',''))}, "
                f"投資目的: {ci.get('investment_purpose','')}, "
                f"適合性スコア: {ci.get('suitability_score', 'N/A')}/5.0"
            )
        if req.product_info:
            pi = req.product_info
            user_parts.append(f"【提案商品】{pi.get('product_name','')}")
        if req.conversation_context:
            user_parts.append(f"【会話内容（直近）】\n{req.conversation_context}")
        user_parts.append(
            f"【質問】{req.message}\n\n"
            "以下を簡潔かつ実用的にまとめてください：\n"
            "1. **最新動向・ニュース**（下記の検索結果を基に最新の市場動向を2〜3件。日付を明記）\n"
            "2. **商品提案**（顧客属性・リスク許容度を踏まえた具体的な提案）\n"
            "3. **営業上の注意点**（コンプライアンス上の留意事項）\n"
            "回答は日本語で、見出しと箇条書きで見やすくまとめてください。"
        )
        full_message = "\n\n".join(user_parts)

        # ── Step 1: Fetch real-time news + RAG rules in parallel ──
        import asyncio

        async def _get_news():
            # Extract keywords from 「...」 brackets if present, otherwise use first 30 chars
            import re as _re_local
            bracket_match = _re_local.search(r'「(.+?)」', req.message)
            if bracket_match:
                search_query = bracket_match.group(1)
            else:
                search_query = req.message[:30]
            return await _fetch_latest_news(search_query + " 株式 投資", num_results=5)

        async def _get_rag():
            return _retrieve_relevant_rules(req.message, num_results=5)

        news_items, retrieved_rules = await asyncio.gather(_get_news(), _get_rag())
        logger.info(f"News+RAG fetched in {_time.time()-t0:.1f}s: {len(news_items)} news, {len(retrieved_rules)} rules")

        # Build news context
        news_context = ""
        if news_items:
            news_parts = []
            for n in news_items:
                date_str = n.get("date", "")
                if date_str:
                    try:
                        from email.utils import parsedate_to_datetime
                        dt = parsedate_to_datetime(date_str)
                        date_str = dt.strftime("%Y年%m月%d日")
                    except Exception:
                        pass
                news_parts.append(f"- {n['title']}（{n.get('source','')}、{date_str}）")
            news_context = "\n".join(news_parts)

        # Build RAG context
        rag_context = ""
        if retrieved_rules:
            rag_parts = []
            for r in retrieved_rules:
                content_preview = (r.get("content", "") or "")[:300]
                rag_parts.append(
                    f"- 【{r.get('title','')}】({r.get('rule_id','')}, 重要度: {r.get('severity','')})\n"
                    f"  {content_preview}\n  法令根拠: {r.get('legal_reference','')}"
                )
            rag_context = "\n".join(rag_parts)

        # ── Step 2: LLM call with news + RAG context ──
        system_prompt = (
            "あなたは証券営業支援AIアドバイザーです。\n"
            "営業担当者が顧客との面談中にリアルタイムで参照できる情報を提供します。\n"
            "以下を簡潔かつ実用的にまとめてください：\n"
            "1. **最新動向・ニュース**（下記の検索結果を基に最新の市場動向を2〜3件。日付を明記）\n"
            "2. **商品提案**（顧客属性・リスク許容度を踏まえた具体的な提案）\n"
            "3. **営業上の注意点**（ガバナンスルールに基づく留意事項）\n\n"
            "回答は日本語で、見出しと箇条書きでまとめてください。\n"
            "**重要**: ニュースは必ず下記の検索結果に基づいて回答してください。検索結果がない場合は「最新ニュースは現在取得できません」と記載し、架空のニュースを生成しないでください。\n"
        )
        if news_context:
            system_prompt += f"\n【リアルタイム検索結果（本日取得）】\n{news_context}\n"
        else:
            system_prompt += "\n【リアルタイム検索結果】\n取得失敗 — 外部ニュースソースに接続できませんでした。ニュースセクションには「現在リアルタイムニュースを取得できません」と記載してください。\n"
        if rag_context:
            system_prompt += f"\n【参照ガバナンスルール】\n{rag_context}"

        client = _get_openai_client()
        response = client.chat.completions.create(
            model=SERVING_ENDPOINT,
            messages=[
                {"role": "system", "content": COMPLIANCE_PREAMBLE + system_prompt},
                {"role": "user", "content": full_message},
            ],
            temperature=0.3,
            max_tokens=1500,
        )
        text_response = response.choices[0].message.content
        elapsed = round(_time.time() - t0, 1)
        logger.info(f"AI Advisor response in {elapsed}s: {len(text_response)} chars")

        # Format news items with parsed dates for frontend card rendering
        formatted_news = []
        for n in (news_items or []):
            date_str = n.get("date", "")
            if date_str:
                try:
                    from email.utils import parsedate_to_datetime
                    dt = parsedate_to_datetime(date_str)
                    date_str = dt.strftime("%Y年%m月%d日 %H:%M")
                except Exception:
                    pass
            formatted_news.append({
                "title": n.get("title", ""),
                "source": n.get("source", ""),
                "date": date_str,
                "url": n.get("url", ""),
            })

        return {
            "response": text_response,
            "news_items": formatted_news,
            "elapsed_sec": elapsed,
        }
    except Exception as e:
        logger.error(f"Agent advisor error: {traceback.format_exc()}")
        return JSONResponse({"error": str(e)}, status_code=500)


def _log_governance_check(scenario_name, conversation_text, result, customer_info, product_info):
    check_id = str(uuid.uuid4())[:8]
    cust_id = (customer_info.get("customer_id", "") if customer_info else "")[:20]
    cust_name = (customer_info.get("customer_name", "") if customer_info else "")[:100]
    prod_id = (product_info.get("product_id", "") if product_info else "")[:20]

    params = (
        check_id, scenario_name[:200], cust_id, cust_name, prod_id,
        conversation_text[:2000],
        int(result.get('compliance_score', 0)),
        len(result.get('violations', [])),
        len(result.get('warnings', [])),
        json.dumps(result.get("violations", []), ensure_ascii=False)[:4000],
        json.dumps(result.get("warnings", []), ensure_ascii=False)[:4000],
        result.get("summary", "")[:500],
        json.dumps(result, ensure_ascii=False)[:8000],
    )

    _execute_db(
        pg_sql="""INSERT INTO public.governance_check_log
                   (check_id, check_timestamp, source, scenario_name, customer_id, customer_name,
                    product_id, conversation_text, compliance_score, violation_count, warning_count,
                    violations, warnings, summary, raw_response)
                   VALUES (%s, NOW(), 'app', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        pg_params=params,
        sql_warehouse_query=f"""INSERT INTO {CATALOG}.{SCHEMA}.governance_check_log
                   (check_id, check_timestamp, source, scenario_name, customer_id, customer_name,
                    product_id, conversation_text, compliance_score, violation_count, warning_count,
                    violations, warnings, summary, raw_response)
                   VALUES (:check_id, current_timestamp(), 'app', :scenario, :cust_id, :cust_name,
                           :prod_id, :conv_text, :score, :v_cnt, :w_cnt, :violations, :warnings, :summary, :raw)""",
        sql_warehouse_params={
            "check_id": params[0], "scenario": params[1], "cust_id": params[2],
            "cust_name": params[3], "prod_id": params[4], "conv_text": params[5],
            "score": params[6], "v_cnt": params[7], "w_cnt": params[8],
            "violations": params[9], "warnings": params[10], "summary": params[11], "raw": params[12],
        },
    )
    # Invalidate check-log cache so next UI request gets fresh data
    _invalidate_check_log_cache()

def _check_lakebase_status_sync() -> dict:
    """Sync helper for Lakebase health check."""
    pool = _get_pg_pool()
    if pool is None:
        return {"available": False, "message": "Lakebase pool not initialized"}
    try:
        import time
        t0 = time.time()
        with pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        latency_ms = round((time.time() - t0) * 1000, 1)
        return {
            "available": True,
            "latency_ms": latency_ms,
            "instance": LAKEBASE_INSTANCE,
            "dns": _pg_state.get("dns", ""),
        }
    except Exception as e:
        return {"available": False, "message": str(e)}


@app.get("/api/lakebase/status")
async def lakebase_status():
    """Check Lakebase connection status."""
    return await asyncio.to_thread(_check_lakebase_status_sync)


# Note: PDF report generation is handled client-side using html2pdf.js (no server dependency needed)


# ── AI Agent Evaluation Endpoint ──

class EvaluationRequest(BaseModel):
    governance_input: Optional[str] = None      # conversation text sent to RAG
    governance_output: Optional[dict] = None     # RAG analysis result
    advisor_input: Optional[str] = None          # question sent to AI advisor
    advisor_output: Optional[str] = None         # AI advisor response text
    customer_info: Optional[dict] = None
    product_info: Optional[dict] = None


@app.post("/api/evaluate-agents")
async def evaluate_agents(req: EvaluationRequest):
    """Evaluate all three AI agent outputs using LLM as judge."""
    try:
        client = _get_openai_client()

        # Build evaluation prompt
        eval_sections = []

        # Section 1: Governance check
        if req.governance_output:
            gov = req.governance_output
            eval_sections.append(
                f"【ガバナンスチェック】\n"
                f"Input: 会話テキスト（{len(req.governance_input or '')}文字）\n"
                f"Output: スコア={gov.get('compliance_score','N/A')}/100, "
                f"違反={len(gov.get('violations',[]))}件, 警告={len(gov.get('warnings',[]))}件\n"
                f"サマリー: {gov.get('summary','N/A')}\n"
                f"違反内容: {json.dumps(gov.get('violations',[]), ensure_ascii=False)[:500]}"
            )

        # Section 2: AI Advisor (news + proposals)
        if req.advisor_output:
            eval_sections.append(
                f"【AIアドバイザー（最新ニュース＋提案内容）】\n"
                f"Input: {req.advisor_input or 'N/A'}\n"
                f"Output: {req.advisor_output[:1000]}"
            )

        # Customer context
        cust_ctx = ""
        if req.customer_info:
            ci = req.customer_info
            cust_ctx = (
                f"\n【顧客情報】{ci.get('customer_name','')}, {ci.get('age','')}歳, "
                f"リスク許容度: {ci.get('risk_tolerance','')}, "
                f"投資経験: {ci.get('investment_experience','')}, "
                f"適合性スコア: {ci.get('suitability_score','N/A')}/5.0"
            )

        system_prompt = (
            "あなたは金融業務AIシステムの品質評価者です。\n"
            "以下のAIエージェント出力を評価し、各エージェントについて100点満点で採点してください。\n\n"
            "評価観点:\n"
            "1. **ガバナンスチェック**: 違反の検出精度、法令根拠の正確性、サマリーの品質\n"
            "2. **最新ニュース提供**: 関連性、正確性、最新性、顧客ニーズとの適合度\n"
            "3. **提案内容**: 顧客適合性、具体性、コンプライアンス配慮、実用性\n\n"
            "【重要ルール】\n"
            "- 「strengths」にはポジティブな評価（良い点・優れた点）だけを入れてください。\n"
            "- 「improvements」にはネガティブな評価（改善すべき点・課題）だけを入れてください。\n"
            "- strengths に改善点を混ぜないでください。improvements に良い点を混ぜないでください。\n\n"
            "以下のJSON形式で回答してください（日本語）:\n"
            "```json\n"
            "{\n"
            '  "governance": {"score": 85, "comment": "総合コメント", "strengths": ["良い点のみ"], "improvements": ["改善点のみ"]},\n'
            '  "news": {"score": 78, "comment": "総合コメント", "strengths": ["良い点のみ"], "improvements": ["改善点のみ"]},\n'
            '  "proposal": {"score": 82, "comment": "総合コメント", "strengths": ["良い点のみ"], "improvements": ["改善点のみ"]},\n'
            '  "overall_comment": "全体の総合評価コメント",\n'
            '  "training_points": ["社員教育ポイント1", "社員教育ポイント2"]\n'
            "}\n"
            "```\n"
            "JSONのみを返してください。"
        )

        user_content = "\n\n".join(eval_sections) + cust_ctx

        eval_kwargs2 = dict(
            model=EVAL_ENDPOINT,
            messages=[
                {"role": "system", "content": COMPLIANCE_PREAMBLE + system_prompt},
                {"role": "user", "content": user_content},
            ],
            max_tokens=2000,
        )
        if "opus" not in EVAL_ENDPOINT.lower():
            eval_kwargs2["temperature"] = 0.2
        response = client.chat.completions.create(**eval_kwargs2)
        raw = response.choices[0].message.content
        evaluation = _extract_json(raw)
        if evaluation is None:
            evaluation = {"error": "Failed to parse evaluation JSON", "raw": raw[:500]}

        logger.info(f"Agent evaluation completed: gov={evaluation.get('governance',{}).get('score','?')}, "
                     f"news={evaluation.get('news',{}).get('score','?')}, prop={evaluation.get('proposal',{}).get('score','?')}")

        # ── ② Auto-generate improvement suggestion if any score < 80 ──
        gov_score = evaluation.get("governance", {}).get("score", 0) or 0
        news_score = evaluation.get("news", {}).get("score", 0) or 0
        prop_score = evaluation.get("proposal", {}).get("score", 0) or 0
        avg_score = (gov_score + news_score + prop_score) / 3
        evaluation["_avg_score"] = round(avg_score, 1)

        if avg_score < 80:
            try:
                low_areas = []
                if gov_score < 80:
                    low_areas.append(f"ガバナンスチェック({gov_score}点): {', '.join(evaluation.get('governance',{}).get('improvements',[]))}")
                if news_score < 80:
                    low_areas.append(f"ニュース提供({news_score}点): {', '.join(evaluation.get('news',{}).get('improvements',[]))}")
                if prop_score < 80:
                    low_areas.append(f"提案内容({prop_score}点): {', '.join(evaluation.get('proposal',{}).get('improvements',[]))}")

                severity = "critical" if avg_score < 50 else "warning"
                improve_prompt = (
                    f"あなたは金融コンプライアンスAIの改善コンサルタントです。\n"
                    f"以下のAI品質評価結果に基づき、具体的な改善アクションを3-5個提案してください。\n\n"
                    f"【低スコア領域】\n" + "\n".join(low_areas) + "\n\n"
                    f"【深刻度】{'🔴 重大（平均50点未満）' if severity == 'critical' else '⚠️ 要改善（平均80点未満）'}\n\n"
                    f"以下のJSON形式で回答:\n"
                    f'{{"severity": "{severity}", "actions": ["具体的改善アクション1", "アクション2", ...], "priority": "最優先で改善すべき点の要約"}}'
                )
                improve_kwargs = dict(
                    model=EVAL_ENDPOINT,
                    messages=[
                        {"role": "system", "content": COMPLIANCE_PREAMBLE + "あなたは金融AI品質改善の専門家です。"},
                        {"role": "user", "content": improve_prompt},
                    ],
                    max_tokens=800,
                )
                if "opus" not in EVAL_ENDPOINT.lower():
                    improve_kwargs["temperature"] = 0.3
                improve_resp = client.chat.completions.create(**improve_kwargs)
                improve_raw = improve_resp.choices[0].message.content
                imp_parsed = _extract_json(improve_raw)
                if imp_parsed:
                    evaluation["improvement"] = imp_parsed
                else:
                    evaluation["improvement"] = {"severity": severity, "actions": [improve_raw[:200]], "priority": "改善提案の解析に失敗"}
                logger.info(f"Improvement suggestion generated (severity={severity})")
            except Exception as ie:
                logger.warning(f"Improvement suggestion failed: {ie}")
                evaluation["improvement"] = None
        else:
            evaluation["improvement"] = None

        return evaluation
    except Exception as e:
        logger.error(f"Evaluation error: {traceback.format_exc()}")
        return JSONResponse({"error": str(e)}, status_code=500)


# ── ① Feedback API ──

class FeedbackRequest(BaseModel):
    check_id: Optional[str] = None
    feedback_type: str  # "approve" | "reject" | "comment"
    feedback_comment: Optional[str] = None
    eval_governance_score: Optional[int] = None
    eval_news_score: Optional[int] = None
    eval_proposal_score: Optional[int] = None
    eval_avg_score: Optional[float] = None
    improvement_suggestion: Optional[str] = None
    scenario_name: Optional[str] = None
    customer_name: Optional[str] = None


def _save_feedback_sync(feedback_id: str, fb_params: tuple, sql_params: dict) -> list[str]:
    """Sync helper for dual-write feedback (Lakebase + Delta). Returns list of successful storages."""
    storage_list: list[str] = []

    _PG_INSERT = """INSERT INTO public.evaluation_feedback
        (feedback_id, check_id, feedback_type, feedback_comment,
         eval_governance_score, eval_news_score, eval_proposal_score,
         eval_avg_score, improvement_suggestion, scenario_name, customer_name, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())"""

    _SQL_INSERT = f"""INSERT INTO {CATALOG}.{SCHEMA}.evaluation_feedback
        (feedback_id, check_id, feedback_type, feedback_comment,
         eval_governance_score, eval_news_score, eval_proposal_score,
         eval_avg_score, improvement_suggestion, scenario_name, customer_name, created_at)
        VALUES (:fb_id, :chk_id, :fb_type, :fb_comment,
                :gov_score, :news_score, :prop_score, :avg_score,
                :imp_sug, :scenario, :cust_name, current_timestamp())"""

    # ── Lakebase PostgreSQL ──
    pool = _get_pg_pool()
    if pool is not None:
        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(_PG_INSERT, fb_params)
            storage_list.append("lakebase")
        except Exception as e:
            logger.warning(f"Lakebase feedback INSERT failed: {e}")

    # ── Delta table via SQL Warehouse (always write for dashboard) ──
    try:
        conn = _get_connection()
        cursor = conn.cursor()
        try:
            cursor.execute(_SQL_INSERT, parameters=sql_params)
            storage_list.append("delta")
        finally:
            cursor.close()
    except Exception as e2:
        logger.warning(f"Delta feedback INSERT failed: {e2}")

    return storage_list


@app.post("/api/evaluation-feedback")
async def save_evaluation_feedback(req: FeedbackRequest):
    """Save human feedback on AI agent evaluation (dual-write: Lakebase + Delta)."""
    try:
        feedback_id = str(uuid.uuid4())[:8]

        fb_params = (
            feedback_id, req.check_id or '', req.feedback_type,
            (req.feedback_comment or '')[:500],
            req.eval_governance_score, req.eval_news_score, req.eval_proposal_score,
            req.eval_avg_score,
            (req.improvement_suggestion or '')[:2000],
            (req.scenario_name or '')[:200], (req.customer_name or '')[:100],
        )

        _sql_params = {
            "fb_id": fb_params[0], "chk_id": fb_params[1], "fb_type": fb_params[2],
            "fb_comment": fb_params[3], "gov_score": fb_params[4], "news_score": fb_params[5],
            "prop_score": fb_params[6], "avg_score": fb_params[7], "imp_sug": fb_params[8],
            "scenario": fb_params[9], "cust_name": fb_params[10],
        }

        storage_list = await asyncio.to_thread(_save_feedback_sync, feedback_id, fb_params, _sql_params)

        if storage_list:
            return {"status": "ok", "feedback_id": feedback_id, "storage": "+".join(storage_list)}
        else:
            return JSONResponse({"error": "Both Lakebase and Delta writes failed"}, status_code=500)
    except Exception as e:
        logger.error(f"Feedback error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/api/correct-transcription")
async def correct_transcription(req: dict):
    """LLM-based transcription correction for financial terms.
    Client sends raw STT text + optional conversation context.
    Returns corrected text with proper financial terminology."""
    raw_text = req.get("text", "")
    context = req.get("context", "")
    if not raw_text.strip():
        return {"original": raw_text, "corrected": raw_text}

    system_prompt = (
        "あなたは証券会社の営業会話の音声認識テキストを補正する専門家です。\n"
        "以下のルールに従い、誤認識された金融用語を正しく修正してください。\n\n"
        "【ルール】\n"
        "1. 金融・証券用語の誤認識を修正（例: 'にーさ'→'NISA', '元本割れ'の誤認識修正）\n"
        "2. 人名・固有名詞はそのまま保持\n"
        "3. 文の意味や構造は変更しない\n"
        "4. 修正が不要な場合はそのまま返す\n"
        "5. 修正後のテキストのみを返す（説明や注釈は不要）\n"
        "6. 句読点・改行はそのまま保持\n"
    )

    messages = [{"role": "system", "content": system_prompt}]
    if context:
        messages.append({"role": "user", "content": f"【直前の会話】\n{context[-500:]}"})
    messages.append({"role": "user", "content": f"【補正対象テキスト】\n{raw_text}"})

    try:
        client = _get_openai_client()
        kwargs = dict(model=SERVING_ENDPOINT, messages=messages, max_tokens=500)
        if "opus" not in SERVING_ENDPOINT.lower():
            kwargs["temperature"] = 0
        resp = client.chat.completions.create(**kwargs)
        corrected = resp.choices[0].message.content.strip()
        # Sanity check: if LLM returned something wildly different length, keep original
        if len(corrected) > len(raw_text) * 3 or len(corrected) < len(raw_text) * 0.3:
            logger.warning(f"LLM correction length mismatch: {len(raw_text)} -> {len(corrected)}, keeping original")
            corrected = raw_text
        return {"original": raw_text, "corrected": corrected, "model": SERVING_ENDPOINT}
    except Exception as e:
        logger.error(f"Transcription correction error: {e}")
        return {"original": raw_text, "corrected": raw_text, "error": str(e)}


@app.get("/api/feedback-stats")
async def get_feedback_stats():
    """Get aggregated feedback statistics for dashboard."""
    # Note: ROUND(...::numeric) is PostgreSQL-specific; SQL Warehouse uses ROUND(...) directly
    _PG_STATS = """SELECT COUNT(*) AS total,
                          SUM(CASE WHEN feedback_type = 'approve' THEN 1 ELSE 0 END) AS approved,
                          SUM(CASE WHEN feedback_type = 'reject' THEN 1 ELSE 0 END) AS rejected,
                          ROUND(AVG(eval_avg_score)::numeric, 1) AS avg_eval_score,
                          ROUND(AVG(eval_governance_score)::numeric, 1) AS avg_gov_score,
                          ROUND(AVG(eval_news_score)::numeric, 1) AS avg_news_score,
                          ROUND(AVG(eval_proposal_score)::numeric, 1) AS avg_prop_score
                   FROM public.evaluation_feedback"""
    _SQL_STATS = f"""SELECT COUNT(*) AS total,
                           SUM(CASE WHEN feedback_type = 'approve' THEN 1 ELSE 0 END) AS approved,
                           SUM(CASE WHEN feedback_type = 'reject' THEN 1 ELSE 0 END) AS rejected,
                           ROUND(AVG(eval_avg_score), 1) AS avg_eval_score,
                           ROUND(AVG(eval_governance_score), 1) AS avg_gov_score,
                           ROUND(AVG(eval_news_score), 1) AS avg_news_score,
                           ROUND(AVG(eval_proposal_score), 1) AS avg_prop_score
                    FROM {CATALOG}.{SCHEMA}.evaluation_feedback"""
    try:
        cols, rows = await _query_db_async(pg_sql=_PG_STATS, sql_warehouse_query=_SQL_STATS)
        if rows:
            row = rows[0]
            return {
                "total": row[0] or 0, "approved": row[1] or 0, "rejected": row[2] or 0,
                "avg_eval_score": float(row[3]) if row[3] else 0,
                "avg_gov_score": float(row[4]) if row[4] else 0,
                "avg_news_score": float(row[5]) if row[5] else 0,
                "avg_prop_score": float(row[6]) if row[6] else 0,
            }
        return {"total": 0, "approved": 0, "rejected": 0, "avg_eval_score": 0}
    except Exception as e:
        logger.error(f"feedback stats error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)

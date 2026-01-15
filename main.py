import os
import json
import time
import struct
import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import pytz
import websockets
from websockets import WebSocketClientProtocol

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware

from redis_manager import TradeControl, get_redis
from breakout_engine import BreakoutEngine
from momentum_engine import MomentumEngine


# -----------------------------
# Logging
# -----------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [MAIN] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("main")

IST = pytz.timezone("Asia/Kolkata")


# -----------------------------
# Fast JSON (orjson fallback)
# -----------------------------
try:
    import orjson  # type: ignore

    def _json_dumps(obj: Any) -> str:
        return orjson.dumps(obj).decode("utf-8")

    def _json_loads(s: str) -> Any:
        return orjson.loads(s)
except Exception:
    def _json_dumps(obj: Any) -> str:
        return json.dumps(obj)

    def _json_loads(s: str) -> Any:
        return json.loads(s)


# -----------------------------
# Config
# -----------------------------
APP_DIR = os.path.dirname(os.path.abspath(__file__))
INDEX_HTML = os.getenv("INDEX_HTML_PATH", os.path.join(APP_DIR, "index.html"))

DHAN_WS_BASE = os.getenv("DHAN_WS_BASE", "wss://api-feed.dhan.co")
DHAN_WS_AUTH_TYPE = os.getenv("DHAN_WS_AUTH_TYPE", "2")

DHAN_ORDER_WS = os.getenv("DHAN_ORDER_WS", "wss://api-order-update.dhan.co")

DHAN_SUBSCRIBE_REQUEST_CODE = int(os.getenv("DHAN_SUBSCRIBE_REQUEST_CODE", "17"))
DHAN_SUBSCRIBE_CHUNK = int(os.getenv("DHAN_SUBSCRIBE_CHUNK", "100"))
SUBSCRIBE_BATCH_SLEEP = float(os.getenv("SUBSCRIBE_BATCH_SLEEP", "0.05"))

TICK_QUEUE_MAX = int(os.getenv("TICK_QUEUE_MAX", "20000"))
DISPATCH_BATCH_MAX = int(os.getenv("DISPATCH_BATCH_MAX", "200"))

ENGINE_SIDES = ["bull", "mom_bull", "bear", "mom_bear"]

CANDLE_TF_MINUTES = int(os.getenv("CANDLE_TF_MINUTES", "1"))

WS_PING_INTERVAL = float(os.getenv("WS_PING_INTERVAL", "20"))
WS_PING_TIMEOUT = float(os.getenv("WS_PING_TIMEOUT", "20"))

DHAN_REINIT_INTERVAL_SEC = int(os.getenv("DHAN_REINIT_INTERVAL_SEC", "10"))

# ✅ Scanner requirements
SCANNER_TURNOVER_MIN = 1000000        # ₹10,00,000  (तुमच्या comment मध्ये 1 Crore लिहिलंय, पण value 10L आहे)
SCANNER_VOL_SMA_MULT_REQ = 2.0        # volume >= 2x SMA

# ✅ NEW: breakout-candle setup confirm TTL (optional but recommended)
SCANNER_SETUP_TTL_SEC = 15 * 60       # 15 minutes


# -----------------------------
# ✅ DEFAULT SETTINGS (MUST MATCH index.html)
# -----------------------------
DEFAULT_SETTINGS: Dict[str, Any] = {
    "risk_reward": "1:10",
    "trailing_sl": "1:1.5",
    "total_trades": 5,
    "risk_trade_1": 20,
    "trade_start": "09:15",
    "trade_end": "15:10",
    "volume_criteria": [
        {"tier": "L1",  "min_vol_price_cr": 1.0, "sma_multiplier": 10,  "min_sma_avg": 1000},
        {"tier": "L2",  "min_vol_price_cr": 1.0, "sma_multiplier": 10,   "min_sma_avg": 1000},
        {"tier": "L3",  "min_vol_price_cr": 1.5, "sma_multiplier": 8,   "min_sma_avg": 1000},
        {"tier": "L4",  "min_vol_price_cr": 2.0, "sma_multiplier": 7,   "min_sma_avg": 1000},
        {"tier": "L5",  "min_vol_price_cr": 2.5, "sma_multiplier": 6,   "min_sma_avg": 1000},
        {"tier": "L6",  "min_vol_price_cr": 3.0, "sma_multiplier": 5,   "min_sma_avg": 1000},
        {"tier": "L7",  "min_vol_price_cr": 3.5, "sma_multiplier": 4,   "min_sma_avg": 1000},
        {"tier": "L8",  "min_vol_price_cr": 4.0, "sma_multiplier": 3,   "min_sma_avg": 1000},
        {"tier": "L9",  "min_vol_price_cr": 4.5, "sma_multiplier": 2.5, "min_sma_avg": 1000},
        {"tier": "L10", "min_vol_price_cr": 5.0, "sma_multiplier": 2,   "min_sma_avg": 1000},
    ],
}


def _safe_float(v: Any, d: float) -> float:
    try:
        x = float(v)
        if x != x:  # NaN
            return d
        return x
    except Exception:
        return d


def _safe_int(v: Any, d: int) -> int:
    try:
        return int(float(v))
    except Exception:
        return d


def _to_hhmm(v: Any, fallback: str) -> str:
    s = str(v or "").strip()
    if len(s) == 5 and s[2] == ":" and s[:2].isdigit() and s[3:].isdigit():
        return s
    return fallback


def _normalize_volume_criteria(arr: Any) -> List[Dict[str, Any]]:
    """
    Ensure L1..L10 exist with correct keys.
    Any missing or invalid rows fall back to defaults.
    """
    base = {r["tier"].upper(): dict(r) for r in DEFAULT_SETTINGS["volume_criteria"]}
    out: Dict[str, Dict[str, Any]] = {}

    if isinstance(arr, list):
        for i, row in enumerate(arr):
            if not isinstance(row, dict):
                continue
            tier = str(row.get("tier") or f"L{i+1}").upper()
            if tier not in base:
                continue
            d = base[tier]
            out[tier] = {
                "tier": tier,
                "min_vol_price_cr": _safe_float(row.get("min_vol_price_cr"), float(d["min_vol_price_cr"])),
                "sma_multiplier": _safe_float(row.get("sma_multiplier"), float(d["sma_multiplier"])),
                "min_sma_avg": _safe_int(row.get("min_sma_avg"), int(d["min_sma_avg"])),
            }

    # Fill missing tiers
    final: List[Dict[str, Any]] = []
    for r in DEFAULT_SETTINGS["volume_criteria"]:
        tier = str(r["tier"]).upper()
        final.append(out.get(tier, dict(r)))
    return final


def _merge_settings(cfg: Any) -> Dict[str, Any]:
    """
    Merge cfg onto DEFAULT_SETTINGS, sanitize types.
    This prevents empty Redis config -> wrong qty / huge orders.
    """
    d = dict(DEFAULT_SETTINGS)
    c = cfg if isinstance(cfg, dict) else {}

    d["risk_reward"] = str(c.get("risk_reward") or d["risk_reward"]).strip() or d["risk_reward"]
    d["trailing_sl"] = str(c.get("trailing_sl") or d["trailing_sl"]).strip() or d["trailing_sl"]
    d["total_trades"] = _safe_int(c.get("total_trades"), int(d["total_trades"]))
    d["risk_trade_1"] = _safe_int(c.get("risk_trade_1"), int(d["risk_trade_1"]))
    d["trade_start"] = _to_hhmm(c.get("trade_start"), d["trade_start"])
    d["trade_end"] = _to_hhmm(c.get("trade_end"), d["trade_end"])
    d["volume_criteria"] = _normalize_volume_criteria(c.get("volume_criteria"))
    return d


# -----------------------------
# Binary parsing
# -----------------------------
HDR_STRUCT = struct.Struct("<BHBI")  # 8 bytes
TICKER_STRUCT = struct.Struct("<fI")
PREVCLOSE_STRUCT = struct.Struct("<fI")
QUOTE_STRUCT = struct.Struct("<f h I f I I I f f f f")


def _parse_bool(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    if v is None:
        return False
    if isinstance(v, (int, float)):
        return int(v) != 0
    if isinstance(v, str):
        s = v.strip().lower()
        if s in ("1", "true", "yes", "on"):
            return True
        if s in ("0", "false", "no", "off", ""):
            return False
    return False


def _ist_day_key() -> str:
    return datetime.now(IST).strftime("%Y%m%d")


def _candle_size_pct(o: float, h: float, l: float, c: float) -> float:
    """
    Breakout candle size %:
    ((high - low) / open) * 100
    open invalid असेल तर close वापरतो.
    """
    try:
        rng = float(h) - float(l)
        base = float(o) if float(o) > 0 else float(c)
        if base <= 0:
            return 0.0
        return round((rng / base) * 100.0, 4)
    except Exception:
        return 0.0


@dataclass(frozen=True)
class Tick:
    token: int
    symbol: str
    ltp: float
    ltt_epoch: int
    volume: Optional[int] = None
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    prev_close: Optional[float] = None


# -----------------------------
# Runtime state
# -----------------------------
class RuntimeState:
    def __init__(self) -> None:
        self.redis_ok: bool = False

        self.dhan_connected: bool = False
        self.dhan_last_msg_ts: float = 0.0

        self.order_updates_connected: bool = False
        self.order_last_msg_ts: float = 0.0

        self.universe_tokens: List[int] = []
        self.universe_symbols: List[str] = []
        self.token_to_symbol: Dict[int, str] = {}

        self.engine_status: Dict[str, str] = {s: "0" for s in ENGINE_SIDES}
        self.engine_updated_at: Dict[str, str] = {s: "" for s in ENGINE_SIDES}

        self.pnl: Dict[str, float] = {s: 0.0 for s in ENGINE_SIDES}
        self.pnl["total"] = 0.0
        self.orders: Dict[str, List[Dict[str, Any]]] = {s: [] for s in ENGINE_SIDES}
        self.scanner: Dict[str, List[Dict[str, Any]]] = {s: [] for s in ENGINE_SIDES}

        # ✅ NEW: scanner setups (2-step confirm)
        # side -> symbol -> setup dict
        self.scanner_setups: Dict[str, Dict[str, Dict[str, Any]]] = {"bull": {}, "bear": {}}

        self.market_data: Dict[int, Dict[str, Any]] = {}
        self.settings_version: Dict[str, int] = {s: 0 for s in ENGINE_SIDES}

        self.scanner_day: str = _ist_day_key()

        self.stop_event = asyncio.Event()
        self.tick_queue: asyncio.Queue[Tick] = asyncio.Queue(maxsize=TICK_QUEUE_MAX)

        self.ws_task: Optional[asyncio.Task] = None
        self.order_ws_task: Optional[asyncio.Task] = None
        self.dispatch_task: Optional[asyncio.Task] = None
        self.dhan_maintainer_task: Optional[asyncio.Task] = None
        self.settings_watch_task: Optional[asyncio.Task] = None

        self._ws: Optional[WebSocketClientProtocol] = None
        self._order_ws: Optional[WebSocketClientProtocol] = None

        self._dhan_init_ts: float = 0.0
        self._dhan_last_client_id: str = ""
        self._dhan_last_token: str = ""


STATE = RuntimeState()


# -----------------------------
# Engine state
# -----------------------------
ENGINE_STATE: Dict[str, Any] = {
    "stocks": {},
    "config": {},
    "engine_live": {},
    "trades": {"bull": [], "bear": [], "mom_bull": [], "mom_bear": []},
    "manual_exits": set(),
    "dhan": None,
}

TOKEN_LOCKS: Dict[int, asyncio.Lock] = {}


# -----------------------------
# Redis / creds helpers
# -----------------------------
async def _get_redis_client():
    return await get_redis()


async def _get_dhan_creds() -> Tuple[str, str]:
    client_id = ""
    access_token = ""

    try:
        cid, _ = await TradeControl.get_config()
        tok = await TradeControl.get_access_token()
        client_id = (cid or "").strip()
        access_token = (tok or "").strip()
    except Exception:
        pass

    if not client_id or not access_token:
        r = await _get_redis_client()
        if not client_id:
            try:
                v = await r.get("nexus:config:api_key")
                client_id = (v or "").strip()
            except Exception:
                pass
        if not access_token:
            try:
                v = await r.get("nexus:auth:access_token")
                access_token = (v or "").strip()
            except Exception:
                pass
        if not access_token:
            try:
                v = await r.get("nexus:config:api_secret")
                access_token = (v or "").strip()
            except Exception:
                pass

    return client_id, access_token


async def _init_dhan_client_into_engine_state(force: bool = False) -> None:
    now = time.time()
    if not force and ENGINE_STATE.get("dhan") is not None:
        return
    if not force and (now - (STATE._dhan_init_ts or 0.0)) < DHAN_REINIT_INTERVAL_SEC:
        return

    STATE._dhan_init_ts = now

    client_id, access_token = await _get_dhan_creds()
    if not client_id or not access_token:
        ENGINE_STATE["dhan"] = None
        logger.error("❌ Dhan creds missing (client_id/access_token) -> dhan client NOT initialized.")
        return

    if (STATE._dhan_last_client_id != client_id) or (STATE._dhan_last_token != access_token):
        STATE._dhan_last_client_id = client_id
        STATE._dhan_last_token = access_token
        ENGINE_STATE["dhan"] = None

    try:
        from dhanhq import dhanhq
        ENGINE_STATE["dhan"] = dhanhq(str(client_id), str(access_token))
        logger.info("✅ Dhan client initialized for order placement.")
    except Exception as e:
        ENGINE_STATE["dhan"] = None
        logger.error(f"❌ Dhan SDK init failed: {e}")


async def dhan_client_maintainer() -> None:
    while not STATE.stop_event.is_set():
        try:
            await _init_dhan_client_into_engine_state(force=False)
        except Exception:
            pass
        await asyncio.sleep(max(2.0, float(DHAN_REINIT_INTERVAL_SEC)))


async def _load_universe_from_redis() -> Tuple[List[int], List[str]]:
    try:
        fn_tokens = getattr(TradeControl, "get_subscribe_universe_tokens", None)
        if callable(fn_tokens):
            tokens = await fn_tokens()
            tokens = [int(x) for x in (tokens or [])]
            r = await _get_redis_client()
            syms_raw = await r.get("nexus:universe:symbols")
            symbols: List[str] = []
            if syms_raw:
                try:
                    symbols = [str(x) for x in _json_loads(syms_raw)]
                except Exception:
                    symbols = [x.strip().upper() for x in str(syms_raw).split(",") if x.strip()]
            return tokens, symbols
    except Exception:
        pass

    r = await _get_redis_client()
    tokens_raw = await r.get("nexus:universe:tokens")
    syms_raw = await r.get("nexus:universe:symbols")

    tokens: List[int] = []
    symbols: List[str] = []

    if tokens_raw:
        try:
            tokens = [int(x) for x in _json_loads(tokens_raw)]
        except Exception:
            tokens = [int(x) for x in str(tokens_raw).split(",") if x.strip().isdigit()]

    if syms_raw:
        try:
            symbols = [str(x) for x in _json_loads(syms_raw)]
        except Exception:
            symbols = [x.strip().upper() for x in str(syms_raw).split(",") if x.strip()]

    return tokens, symbols


async def _load_market_data_bulk(tokens: List[int]) -> Dict[int, Dict[str, Any]]:
    out: Dict[int, Dict[str, Any]] = {}
    r = await _get_redis_client()
    get_md = getattr(TradeControl, "get_market_data", None)

    for t in tokens:
        try:
            if callable(get_md):
                md = await get_md(str(t))
                if md:
                    out[int(t)] = md
                    continue

            raw = await r.get(f"nexus:market:{t}")
            if raw:
                out[int(t)] = _json_loads(raw)
        except Exception:
            continue

    return out


async def _load_engine_status() -> None:
    r = await _get_redis_client()
    for side in ENGINE_SIDES:
        v = await r.get(f"nexus:engine:{side}:enabled")
        if v is not None:
            STATE.engine_status[side] = "1" if str(v).strip().lower() in ("1", "true", "yes", "on") else "0"
        try:
            if hasattr(TradeControl, "get_engine_updated_at"):
                STATE.engine_updated_at[side] = await TradeControl.get_engine_updated_at(side)
        except Exception:
            pass


async def _save_engine_status(side: str, enabled: bool) -> None:
    try:
        if hasattr(TradeControl, "set_engine_enabled"):
            await TradeControl.set_engine_enabled(side, enabled)
        else:
            r = await _get_redis_client()
            await r.set(f"nexus:engine:{side}:enabled", "1" if enabled else "0")
    except Exception:
        r = await _get_redis_client()
        await r.set(f"nexus:engine:{side}:enabled", "1" if enabled else "0")

    STATE.engine_status[side] = "1" if enabled else "0"
    ENGINE_STATE["engine_live"][side] = bool(enabled)

    try:
        if hasattr(TradeControl, "get_engine_updated_at"):
            STATE.engine_updated_at[side] = await TradeControl.get_engine_updated_at(side)
    except Exception:
        pass


async def _load_engine_settings_raw(side: str) -> Dict[str, Any]:
    fn = getattr(TradeControl, "get_strategy_settings", None)
    if callable(fn):
        data = await fn(side)
        return data or {}

    r = await _get_redis_client()
    raw = await r.get(f"nexus:settings:{side}")
    return _json_loads(raw) if raw else {}


async def _load_engine_settings(side: str) -> Dict[str, Any]:
    # ✅ Always merged defaults
    raw = await _load_engine_settings_raw(side)
    return _merge_settings(raw)


async def _save_engine_settings(side: str, payload: Dict[str, Any]) -> bool:
    # ✅ Always store merged+sanitized
    merged = _merge_settings(payload)

    fn = getattr(TradeControl, "save_strategy_settings", None)
    if callable(fn):
        ok = await fn(side, merged)
        return bool(ok)

    r = await _get_redis_client()
    await r.set(f"nexus:settings:{side}", _json_dumps(merged))
    return True


async def _bump_settings_version(side: str) -> int:
    if hasattr(TradeControl, "bump_settings_version"):
        return int(await TradeControl.bump_settings_version(side))
    r = await _get_redis_client()
    k = f"nexus:settings:version:{side}"
    try:
        v = await r.incr(k)
        return int(v)
    except Exception:
        return 0


async def _get_settings_version(side: str) -> int:
    if hasattr(TradeControl, "get_settings_version"):
        return int(await TradeControl.get_settings_version(side))
    r = await _get_redis_client()
    try:
        v = await r.get(f"nexus:settings:version:{side}")
        return int(v) if v else 0
    except Exception:
        return 0


async def settings_watcher() -> None:
    while not STATE.stop_event.is_set():
        try:
            for side in ENGINE_SIDES:
                v = await _get_settings_version(side)
                if int(v) != int(STATE.settings_version.get(side, 0)):
                    cfg = await _load_engine_settings(side)
                    ENGINE_STATE["config"][side] = cfg or _merge_settings({})
                    STATE.settings_version[side] = int(v)
        except Exception:
            pass
        await asyncio.sleep(0.6)


# -----------------------------
# Marketfeed WS helpers
# -----------------------------
def _build_dhan_ws_url(access_token: str, client_id: str) -> str:
    return (
        f"{DHAN_WS_BASE}"
        f"?version=2"
        f"&token={access_token}"
        f"&clientId={client_id}"
        f"&authType={DHAN_WS_AUTH_TYPE}"
    )


def _chunk_instruments(tokens: List[int]) -> List[List[int]]:
    return [tokens[i: i + DHAN_SUBSCRIBE_CHUNK] for i in range(0, len(tokens), DHAN_SUBSCRIBE_CHUNK)]


async def _send_subscriptions(ws: WebSocketClientProtocol, tokens: List[int]) -> None:
    batches = _chunk_instruments(tokens)
    for batch in batches:
        payload = {
            "RequestCode": DHAN_SUBSCRIBE_REQUEST_CODE,
            "InstrumentCount": len(batch),
            "InstrumentList": [{"ExchangeSegment": "NSE_EQ", "SecurityId": str(t)} for t in batch],
        }
        await ws.send(_json_dumps(payload))
        if SUBSCRIBE_BATCH_SLEEP > 0:
            await asyncio.sleep(SUBSCRIBE_BATCH_SLEEP)


def _parse_binary_message(data: bytes) -> Optional[Tick]:
    if not data or len(data) < 8:
        return None
    try:
        feed_code, _msg_len, _exch, sec_id = HDR_STRUCT.unpack_from(data, 0)
    except Exception:
        return None

    token = int(sec_id)
    symbol = STATE.token_to_symbol.get(token, str(token))

    if feed_code == 2 and len(data) >= 8 + TICKER_STRUCT.size:
        ltp, ltt = TICKER_STRUCT.unpack_from(data, 8)
        return Tick(token=token, symbol=symbol, ltp=float(ltp), ltt_epoch=int(ltt))

    if feed_code == 4 and len(data) >= 8 + QUOTE_STRUCT.size:
        (ltp, _ltq, ltt, _atp, vol, _tsq, _tbq, day_open, _day_close, day_high, day_low) = QUOTE_STRUCT.unpack_from(data, 8)
        return Tick(
            token=token,
            symbol=symbol,
            ltp=float(ltp),
            ltt_epoch=int(ltt),
            volume=int(vol),
            open=float(day_open),
            high=float(day_high),
            low=float(day_low),
        )

    if feed_code == 6 and len(data) >= 8 + PREVCLOSE_STRUCT.size:
        prev_close, _oi = PREVCLOSE_STRUCT.unpack_from(data, 8)
        md = STATE.market_data.get(token) or {}
        md["prev_close"] = float(prev_close)
        STATE.market_data[token] = md

        st = ENGINE_STATE.get("stocks", {}).get(token)
        if isinstance(st, dict):
            st["prev_close"] = float(prev_close)
        return None

    if feed_code == 50:
        STATE.dhan_connected = False
        return None

    return None


async def dhan_marketfeed_worker() -> None:
    backoff = 1.0
    max_backoff = 20.0

    while not STATE.stop_event.is_set():
        try:
            client_id, access_token = await _get_dhan_creds()
            if not client_id or not access_token:
                STATE.dhan_connected = False
                logger.error("Dhan marketfeed creds missing in Redis.")
                await asyncio.sleep(2.0)
                continue

            url = _build_dhan_ws_url(access_token, client_id)
            logger.info("Marketfeed worker connecting...")

            async with websockets.connect(
                url,
                ping_interval=WS_PING_INTERVAL,
                ping_timeout=WS_PING_TIMEOUT,
                close_timeout=2,
                max_queue=None,
                compression=None,
            ) as ws:
                STATE._ws = ws
                STATE.dhan_connected = True
                STATE.dhan_last_msg_ts = time.time()
                backoff = 1.0

                if STATE.universe_tokens:
                    await _send_subscriptions(ws, STATE.universe_tokens)
                    logger.info(f"Subscribed tokens={len(STATE.universe_tokens)} in batches of {DHAN_SUBSCRIBE_CHUNK}.")
                else:
                    logger.warning("Universe is empty; no subscriptions sent.")

                tq = STATE.tick_queue
                while not STATE.stop_event.is_set():
                    msg = await ws.recv()
                    STATE.dhan_last_msg_ts = time.time()
                    if isinstance(msg, bytes):
                        tick = _parse_binary_message(msg)
                        if tick:
                            try:
                                tq.put_nowait(tick)
                            except asyncio.QueueFull:
                                pass

        except asyncio.CancelledError:
            break
        except Exception as e:
            STATE.dhan_connected = False
            STATE._ws = None
            logger.error(f"Marketfeed error: {e}")
            await asyncio.sleep(backoff)
            backoff = min(max_backoff, backoff * 1.6)

    try:
        if STATE._ws is not None:
            await STATE._ws.send(_json_dumps({"RequestCode": 12}))
            await STATE._ws.close()
    except Exception:
        pass
    finally:
        STATE._ws = None
        STATE.dhan_connected = False
        logger.info("Marketfeed worker exited cleanly.")


# -----------------------------
# Order updates + UI sync
# -----------------------------
def _sync_ui_pnl_from_trades() -> None:
    try:
        trades = ENGINE_STATE.get("trades", {}) or {}
        total = 0.0
        for side in ENGINE_SIDES:
            side_pnl = 0.0
            for t in trades.get(side, []) or []:
                try:
                    side_pnl += float(t.get("pnl") or 0.0)
                except Exception:
                    continue
            STATE.pnl[side] = round(side_pnl, 2)
            total += side_pnl
        STATE.pnl["total"] = round(total, 2)
    except Exception:
        pass


def _sync_ui_orders_from_trades() -> None:
    try:
        trades = ENGINE_STATE.get("trades", {}) or {}
        for side in ENGINE_SIDES:
            if side in trades:
                STATE.orders[side] = list(trades.get(side, []))
    except Exception:
        pass
    _sync_ui_pnl_from_trades()


def _extract_first(payload: Any, keys: Tuple[str, ...]) -> Optional[Any]:
    if not isinstance(payload, dict):
        return None
    for k in keys:
        if k in payload and payload.get(k) is not None:
            return payload.get(k)
    return None


def _extract_order_id_any(payload: Any) -> Optional[str]:
    if payload is None:
        return None
    if isinstance(payload, dict):
        v = _extract_first(payload, ("orderId", "order_id", "OrderId", "orderNo", "OrderNo"))
        if v:
            return str(v)
        for k in ("data", "Data", "order", "Order", "result", "Result"):
            oid = _extract_order_id_any(payload.get(k))
            if oid:
                return oid
    return None


def _extract_status(payload: Any) -> Optional[str]:
    if not isinstance(payload, dict):
        return None
    v = _extract_first(payload, ("orderStatus", "status", "Status", "order_status"))
    if v:
        return str(v).upper()
    for k in ("data", "Data", "order", "Order", "result", "Result"):
        st = _extract_status(payload.get(k))
        if st:
            return st
    return None


def _extract_avg_price(payload: Any) -> Optional[float]:
    if not isinstance(payload, dict):
        return None
    v = _extract_first(payload, (
        "averageTradedPrice", "avgTradedPrice", "AvgTradedPrice",
        "average_price", "avg_price", "tradedPrice", "TradedPrice"
    ))
    if v is not None:
        try:
            return float(v)
        except Exception:
            pass
    for k in ("data", "Data", "order", "Order", "result", "Result"):
        sub = payload.get(k)
        if isinstance(sub, dict):
            ap = _extract_avg_price(sub)
            if ap is not None:
                return ap
    return None


def _is_filled_status(st: Optional[str]) -> bool:
    if not st:
        return False
    s = st.upper()
    return any(x in s for x in ("TRADED", "COMPLETE", "FILLED", "EXECUTED"))


def _is_rejected_status(st: Optional[str]) -> bool:
    if not st:
        return False
    s = st.upper()
    return any(x in s for x in ("REJECT", "CANCEL"))


def _recompute_trade_from_exec(trade: Dict[str, Any], exec_price: float) -> None:
    try:
        ep = float(exec_price)
        if ep <= 0:
            return
        trade["entry_exec_price"] = ep
        trade["entry_price"] = ep

        sl = float(trade.get("sl_price") or 0.0)
        rr_val = float(trade.get("rr_val") or 2.0)
        tsl_ratio = float(trade.get("tsl_ratio") or 1.5)

        init_risk = abs(ep - sl)
        if init_risk <= 0:
            return

        trade["init_risk"] = float(init_risk)
        side_raw = str(trade.get("side") or "").lower()

        is_bull = (side_raw == "bull") or side_raw.endswith("bull")
        is_bear = (side_raw == "bear") or side_raw.endswith("bear")

        if is_bull:
            trade["target_price"] = round(ep + (init_risk * rr_val), 2)
        elif is_bear:
            trade["target_price"] = round(ep - (init_risk * rr_val), 2)

        trade["trail_step"] = float(init_risk * tsl_ratio) if tsl_ratio > 0 else float(init_risk)
    except Exception:
        return


async def dhan_order_updates_worker() -> None:
    backoff = 1.0
    max_backoff = 20.0

    tracked_sides = ("bull", "bear", "mom_bull", "mom_bear")

    while not STATE.stop_event.is_set():
        try:
            client_id, access_token = await _get_dhan_creds()
            if not client_id or not access_token:
                STATE.order_updates_connected = False
                await asyncio.sleep(2.0)
                continue

            logger.info("OrderUpdate worker connecting...")

            async with websockets.connect(
                DHAN_ORDER_WS,
                ping_interval=WS_PING_INTERVAL,
                ping_timeout=WS_PING_TIMEOUT,
                close_timeout=2,
                max_queue=None,
                compression=None,
            ) as ws:
                STATE._order_ws = ws
                STATE.order_updates_connected = True
                STATE.order_last_msg_ts = time.time()
                backoff = 1.0

                login = {
                    "LoginReq": {"MsgCode": 42, "ClientId": str(client_id), "Token": str(access_token)},
                    "UserType": "SELF",
                }
                await ws.send(_json_dumps(login))

                while not STATE.stop_event.is_set():
                    msg = await ws.recv()
                    STATE.order_last_msg_ts = time.time()

                    if not isinstance(msg, str):
                        continue

                    try:
                        payload = _json_loads(msg)
                    except Exception:
                        continue

                    oid = _extract_order_id_any(payload)
                    st = _extract_status(payload)
                    avgp = _extract_avg_price(payload)

                    if oid:
                        for side in tracked_sides:
                            trades = ENGINE_STATE["trades"].get(side, [])
                            for trade in trades:
                                if str(trade.get("order_id")) == str(oid):
                                    if avgp and _is_filled_status(st):
                                        _recompute_trade_from_exec(trade, float(avgp))
                                    if _is_rejected_status(st):
                                        trade["status"] = "REJECTED"
                                        trade["reject_reason"] = str(st or "REJECTED")
                                    break

                                if trade.get("exit_order_id") and str(trade.get("exit_order_id")) == str(oid):
                                    if avgp and _is_filled_status(st):
                                        trade["exit_exec_price"] = float(avgp)
                                        trade["status"] = "CLOSED"
                                        trade["exit_time"] = datetime.now(IST).strftime("%H:%M:%S")
                                    if _is_rejected_status(st):
                                        trade["exit_reject_reason"] = str(st or "REJECTED")
                                    break

                    _sync_ui_orders_from_trades()

        except asyncio.CancelledError:
            break
        except Exception as e:
            STATE.order_updates_connected = False
            STATE._order_ws = None
            logger.error(f"OrderUpdate WS error: {e}")
            await asyncio.sleep(backoff)
            backoff = min(max_backoff, backoff * 1.6)

    STATE.order_updates_connected = False
    STATE._order_ws = None
    logger.info("OrderUpdate worker exited cleanly.")


# -----------------------------
# Scanner (2-step: Setup on candle, Confirm on HIGH/LOW break)
# -----------------------------
def _ensure_scanner_day_rollover() -> None:
    d = _ist_day_key()
    if d != STATE.scanner_day:
        STATE.scanner_day = d
        for s in ENGINE_SIDES:
            STATE.scanner[s] = []
        # ✅ clear setups daily
        STATE.scanner_setups = {"bull": {}, "bear": {}}


async def _scanner_is_sticky(side: str, symbol: str) -> bool:
    try:
        if hasattr(TradeControl, "scanner_get_sticky"):
            sticky = await TradeControl.scanner_get_sticky(side)
            return symbol.upper() in set(sticky or [])
    except Exception:
        pass
    return False


async def _scanner_load_from_redis() -> None:
    _ensure_scanner_day_rollover()
    for side in ("bull", "bear"):
        rows: Dict[str, Dict[str, Any]] = {}
        try:
            if hasattr(TradeControl, "scanner_get_rows"):
                rows = await TradeControl.scanner_get_rows(side)
        except Exception:
            rows = {}

        lst = []
        for sym, row in (rows or {}).items():
            if isinstance(row, dict):
                row.setdefault("symbol", sym)
                lst.append(row)

        lst.sort(
            key=lambda x: (
                float(x.get("last_highlight_epoch") or 0),
                float(x.get("last_update_epoch") or 0),
            ),
            reverse=True,
        )
        STATE.scanner[side] = lst[:400]


async def _scanner_upsert(side: str, symbol: str, row: Dict[str, Any]) -> None:
    symbol = symbol.upper()
    row["symbol"] = symbol
    make_sticky = bool(row.get("make_sticky", False))

    try:
        if make_sticky and hasattr(TradeControl, "scanner_add_sticky"):
            await TradeControl.scanner_add_sticky(side, symbol)
        if hasattr(TradeControl, "scanner_upsert_row"):
            await TradeControl.scanner_upsert_row(side, symbol, row)
    except Exception:
        pass

    lst = STATE.scanner.get(side) or []
    found = False
    for i in range(len(lst)):
        if str(lst[i].get("symbol", "")).upper() == symbol:
            lst[i] = row
            found = True
            break
    if not found:
        lst.insert(0, row)

    lst.sort(
        key=lambda x: (
            float(x.get("last_highlight_epoch") or 0),
            float(x.get("last_update_epoch") or 0),
        ),
        reverse=True,
    )
    STATE.scanner[side] = lst[:400]


def _scanner_setup_store(side: str, symbol: str, setup: Dict[str, Any]) -> None:
    symbol = symbol.upper()
    STATE.scanner_setups.setdefault(side, {})
    STATE.scanner_setups[side][symbol] = setup


def _scanner_confirm_hit(symbol: str, ltp: float) -> Optional[Tuple[str, Dict[str, Any]]]:
    """
    ✅ Strict confirm:
      bull: ltp > setup_high
      bear: ltp < setup_low
    """
    _ensure_scanner_day_rollover()
    symbol = symbol.upper()
    now = time.time()

    b = STATE.scanner_setups.get("bull", {}).get(symbol)
    if isinstance(b, dict):
        if (now - float(b.get("setup_epoch") or 0.0)) <= float(SCANNER_SETUP_TTL_SEC):
            if float(ltp) > float(b.get("confirm_above") or 0.0):
                return ("bull", b)
        else:
            STATE.scanner_setups.get("bull", {}).pop(symbol, None)

    s = STATE.scanner_setups.get("bear", {}).get(symbol)
    if isinstance(s, dict):
        if (now - float(s.get("setup_epoch") or 0.0)) <= float(SCANNER_SETUP_TTL_SEC):
            if float(ltp) < float(s.get("confirm_below") or 0.0):
                return ("bear", s)
        else:
            STATE.scanner_setups.get("bear", {}).pop(symbol, None)

    return None


def _crossover_bull(pdh: float, o: float, h: float, l: float, c: float) -> bool:
    if pdh <= 0:
        return False
    if o < pdh < c:
        return True
    return False


def _crossover_bear(pdl: float, o: float, h: float, l: float, c: float) -> bool:
    if pdl <= 0:
        return False
    if l < pdl < o:
        return True
    return False


async def _process_breakout_scanner_from_candle(token: int, candle: Dict[str, Any]) -> None:
    """
    ✅ NEW behavior:
    - Candle close वर qualifies + crossover झाला तर "setup store" करतो
    - Scanner मध्ये entry फक्त HIGH/LOW break (strict) वर tick_dispatcher मध्ये होते
    """
    _ensure_scanner_day_rollover()

    st = ENGINE_STATE.get("stocks", {}).get(token)
    if not isinstance(st, dict):
        return

    symbol = str(st.get("symbol") or token).upper()

    c_open = float(candle.get("open") or 0.0)
    c_high = float(candle.get("high") or 0.0)
    c_low = float(candle.get("low") or 0.0)
    c_close = float(candle.get("close") or 0.0)
    vol_candle = int(candle.get("volume") or 0)

    if c_close <= 0 or vol_candle < 0:
        return

    if c_open <= 0:
        c_open = c_close
    if c_high <= 0:
        c_high = c_close
    if c_low <= 0:
        c_low = c_close

    pdh = float(st.get("pdh") or 0.0)
    pdl = float(st.get("pdl") or 0.0)
    sma = float(st.get("sma") or 0.0)

    turnover = float(c_close) * float(max(vol_candle, 0))
    vol_mult = (float(vol_candle) / float(sma)) if sma and sma > 0 else 0.0
    qualifies = (turnover >= float(SCANNER_TURNOVER_MIN)) and (vol_mult >= float(SCANNER_VOL_SMA_MULT_REQ))

    crossed_bull = _crossover_bull(pdh, c_open, c_high, c_low, c_close)
    crossed_bear = _crossover_bear(pdl, c_open, c_high, c_low, c_close)

    side: Optional[str] = None
    breakout_level: float = 0.0
    breakout_type: str = ""

    if crossed_bull:
        side = "bull"
        breakout_level = float(pdh)
        breakout_type = "PDH_BREAKOUT"
    elif crossed_bear:
        side = "bear"
        breakout_level = float(pdl)
        breakout_type = "PDL_BREAKDOWN"

    # ✅ setup only when crossover + qualifies
    if side in ("bull", "bear") and qualifies:
        now = datetime.now(IST)
        now_str = now.strftime("%H:%M:%S")
        now_epoch = time.time()

        size_pct = _candle_size_pct(c_open, c_high, c_low, c_close)

        setup = {
            "symbol": symbol,
            "sideId": side,

            "breakout_level": float(breakout_level),
            "breakout_type": breakout_type,

            "setup_open": float(c_open),
            "setup_high": float(c_high),
            "setup_low": float(c_low),
            "setup_close": float(c_close),
            "setup_volume": int(vol_candle),

            "breakout_candle_size_pct": float(size_pct),
            "candle_size_pct": float(size_pct),  # UI convenience

            "volume_sma": float(sma),
            "volume_mult": round(vol_mult, 4),
            "turnover": round(turnover, 2),

            "setup_time": now_str,
            "setup_epoch": now_epoch,

            # ✅ STRICT confirm levels
            "confirm_above": float(c_high),  # bull: HIGH break
            "confirm_below": float(c_low),   # bear: LOW break
        }

        _scanner_setup_store(side, symbol, setup)

    # ❌ do not show in scanner here
    return


# -----------------------------
# Dispatcher + engines
# -----------------------------
def _bucket_epoch(epoch: int, tf_min: int) -> int:
    if epoch <= 0:
        return 0
    tf_sec = int(tf_min) * 60
    return int(epoch // tf_sec) * tf_sec


def _breakout_any_enabled() -> bool:
    return (STATE.engine_status.get("bull") == "1") or (STATE.engine_status.get("bear") == "1")


def _momentum_any_enabled() -> bool:
    return (STATE.engine_status.get("mom_bull") == "1") or (STATE.engine_status.get("mom_bear") == "1")


async def _handle_candle_close(token: int, closed: Dict[str, Any]) -> None:
    lock = TOKEN_LOCKS.get(token)
    if lock is None:
        lock = asyncio.Lock()
        TOKEN_LOCKS[token] = lock

    async with lock:
        if _breakout_any_enabled():
            try:
                await BreakoutEngine.on_candle_close(token, dict(closed), ENGINE_STATE)
            except Exception as e:
                logger.error(f"CandleClose BRK error token={token}: {e}")

        if _momentum_any_enabled():
            try:
                await MomentumEngine.on_candle_close(token, dict(closed), ENGINE_STATE)
            except Exception as e:
                logger.error(f"CandleClose MOM error token={token}: {e}")

        # ✅ setup only (no scanner row here)
        try:
            await _process_breakout_scanner_from_candle(token, dict(closed))
        except Exception as e:
            logger.error(f"Scanner candle processing error token={token}: {e}")


async def tick_dispatcher() -> None:
    logger.info("Tick dispatcher active (candle builder + engines + 2-step scanner confirm).")

    cur_bucket: Dict[int, int] = {}
    cur_candle: Dict[int, Dict[str, Any]] = {}
    last_day_vol: Dict[int, int] = {}

    tq = STATE.tick_queue
    locks = TOKEN_LOCKS

    while not STATE.stop_event.is_set():
        try:
            tick = await tq.get()
        except asyncio.CancelledError:
            break

        ticks: List[Tick] = [tick]
        for _ in range(max(0, DISPATCH_BATCH_MAX - 1)):
            try:
                ticks.append(tq.get_nowait())
            except asyncio.QueueEmpty:
                break

        brk_enabled = _breakout_any_enabled()
        mom_enabled = _momentum_any_enabled()

        for tk in ticks:
            token = int(tk.token)
            ltp = float(tk.ltp)
            vol = int(tk.volume or 0)

            st = ENGINE_STATE.get("stocks", {}).get(token)
            if isinstance(st, dict):
                st["ltp"] = ltp

            # ✅ 2-step scanner CONFIRM on live price
            sym = str(STATE.token_to_symbol.get(token, str(token))).upper()
            hit = _scanner_confirm_hit(sym, ltp)
            if hit:
                side, setup = hit
                now_dt = datetime.now(IST)
                now_str = now_dt.strftime("%H:%M:%S")
                now_epoch = time.time()

                size_pct = float(setup.get("breakout_candle_size_pct") or setup.get("candle_size_pct") or 0.0)

                reason = (
                    f"{str(setup.get('breakout_type') or '').replace('_',' ')} | ✅ HIGH/LOW BREAK CONFIRM"
                    f" | SIZE {size_pct:.2f}%"
                    f" | TURNOVER ₹{float(setup.get('turnover') or 0):,.0f}"
                    f" | VOLx {float(setup.get('volume_mult') or 0):.2f} (SMA {float(setup.get('volume_sma') or 0):,.0f})"
                )

                row = {
                    "symbol": sym,
                    "sideId": side,
                    "trigger_px": float(ltp),

                    "breakout_level": float(setup.get("breakout_level") or 0.0),
                    "breakout_type": str(setup.get("breakout_type") or ""),

                    "candle_open": float(setup.get("setup_open") or 0.0),
                    "candle_high": float(setup.get("setup_high") or 0.0),
                    "candle_low": float(setup.get("setup_low") or 0.0),
                    "candle_volume": int(setup.get("setup_volume") or 0),

                    # ✅ breakout candle size %
                    "breakout_candle_size_pct": float(size_pct),
                    "candle_size_pct": float(size_pct),  # UI convenience

                    "volume_sma": float(setup.get("volume_sma") or 0.0),
                    "volume_mult": float(setup.get("volume_mult") or 0.0),
                    "turnover": float(setup.get("turnover") or 0.0),

                    "setup_time": str(setup.get("setup_time") or ""),
                    "setup_epoch": float(setup.get("setup_epoch") or 0.0),

                    "seen_time": now_str,
                    "first_seen": now_str,
                    "first_seen_epoch": now_epoch,
                    "last_update_epoch": now_epoch,

                    "highlight": True,
                    "highlight_count": 1,
                    "last_highlight_epoch": now_epoch,
                    "last_highlight_time": now_str,
                    "make_sticky": True,
                    "reason": reason,
                }

                await _scanner_upsert(side, sym, row)

                # ✅ one-time trigger -> remove setup
                STATE.scanner_setups.get(side, {}).pop(sym, None)

            bucket = _bucket_epoch(int(tk.ltt_epoch or 0), CANDLE_TF_MINUTES)

            v_delta = 0
            if tk.volume is not None:
                prev = last_day_vol.get(token)
                if prev is not None:
                    v_delta = max(0, int(tk.volume) - int(prev))
                last_day_vol[token] = int(tk.volume)

            if bucket > 0:
                prev_bucket = cur_bucket.get(token)
                if prev_bucket is None:
                    cur_bucket[token] = bucket
                    cur_candle[token] = {"open": ltp, "high": ltp, "low": ltp, "close": ltp, "volume": int(v_delta), "bucket_epoch": bucket}
                elif bucket == prev_bucket:
                    c = cur_candle.get(token)
                    if c:
                        if ltp > float(c["high"]):
                            c["high"] = ltp
                        if ltp < float(c["low"]):
                            c["low"] = ltp
                        c["close"] = ltp
                        c["volume"] = int(c.get("volume", 0)) + int(v_delta)
                else:
                    closed = cur_candle.get(token)
                    if closed:
                        asyncio.create_task(_handle_candle_close(token, dict(closed)))

                    cur_bucket[token] = bucket
                    cur_candle[token] = {"open": ltp, "high": ltp, "low": ltp, "close": ltp, "volume": int(v_delta), "bucket_epoch": bucket}

            if not brk_enabled and not mom_enabled:
                continue

            lock = locks.get(token)
            if lock is None:
                lock = asyncio.Lock()
                locks[token] = lock

            async with lock:
                if brk_enabled:
                    try:
                        await BreakoutEngine.run(token=token, ltp=ltp, vol=vol, state=ENGINE_STATE)
                    except Exception as e:
                        logger.error(f"Breakout run error token={token}: {e}")

                if mom_enabled:
                    try:
                        await MomentumEngine.run(token=token, ltp=ltp, vol=vol, state=ENGINE_STATE)
                    except Exception as e:
                        logger.error(f"Momentum run error token={token}: {e}")

        _sync_ui_orders_from_trades()


# -----------------------------
# Square-off helpers
# -----------------------------
def _mark_exit_requested(symbol: str) -> int:
    symbol = str(symbol or "").strip().upper()
    if not symbol:
        return 0

    cnt = 0
    for side in ENGINE_SIDES:
        for t in (ENGINE_STATE.get("trades", {}).get(side, []) or []):
            try:
                if str(t.get("symbol") or "").upper() == symbol:
                    st = str(t.get("status") or "").upper()
                    if st in ("OPEN", "RUNNING", ""):
                        t["status"] = "EXIT_REQUESTED"
                        t["exit_request_time"] = datetime.now(IST).strftime("%H:%M:%S")
                        cnt += 1
            except Exception:
                continue
    return cnt


def _request_exit_symbol(symbol: str) -> int:
    symbol = str(symbol or "").strip().upper()
    if not symbol:
        return 0
    ENGINE_STATE["manual_exits"].add(symbol)
    return _mark_exit_requested(symbol)


def _request_exit_side(side: str) -> int:
    side = str(side or "").strip()
    if side not in ENGINE_SIDES:
        return 0
    cnt = 0
    for t in (ENGINE_STATE.get("trades", {}).get(side, []) or []):
        sym = str(t.get("symbol") or "").strip().upper()
        st = str(t.get("status") or "").upper()
        if sym and st in ("OPEN", "RUNNING", ""):
            ENGINE_STATE["manual_exits"].add(sym)
            t["status"] = "EXIT_REQUESTED"
            t["exit_request_time"] = datetime.now(IST).strftime("%H:%M:%S")
            cnt += 1
    return cnt


def _request_exit_all() -> int:
    cnt = 0
    for s in ENGINE_SIDES:
        cnt += _request_exit_side(s)
    return cnt


# -----------------------------
# FastAPI
# -----------------------------
app = FastAPI(title="Nexus Core", version="2.3")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root():
    if not os.path.exists(INDEX_HTML):
        return JSONResponse({"error": "index.html not found", "path": INDEX_HTML}, status_code=404)
    return FileResponse(INDEX_HTML)


@app.get("/api/stats")
async def api_stats():
    data_connected = {
        "breakout": _breakout_any_enabled(),
        "momentum": _momentum_any_enabled(),
        "dhan": STATE.dhan_connected,
        "order_updates": STATE.order_updates_connected,
    }
    return {
        "redis_ok": STATE.redis_ok,
        "dhan_connected": STATE.dhan_connected,
        "dhan_last_msg_sec_ago": round(time.time() - (STATE.dhan_last_msg_ts or time.time()), 2),
        "order_updates_connected": STATE.order_updates_connected,
        "order_last_msg_sec_ago": round(time.time() - (STATE.order_last_msg_ts or time.time()), 2),
        "engine_status": STATE.engine_status,
        "engine_updated_at": STATE.engine_updated_at,
        "data_connected": data_connected,
        "pnl": STATE.pnl,
        "dhan_client_ready": bool(ENGINE_STATE.get("dhan") is not None),
        "settings_version": STATE.settings_version,
    }


@app.get("/api/orders")
async def api_orders():
    _sync_ui_orders_from_trades()
    return STATE.orders


@app.get("/api/scanner")
async def api_scanner():
    return STATE.scanner


@app.get("/api/config/auth")
async def api_config_auth():
    client_id, access_token = await _get_dhan_creds()
    return {"client_id": client_id or "", "access_token": access_token or ""}


@app.post("/api/settings/engine/{side}")
async def save_engine_settings(side: str, payload: Dict[str, Any]):
    if side not in ENGINE_SIDES:
        raise HTTPException(status_code=400, detail="Invalid side")

    ok = await _save_engine_settings(side, payload)
    if not ok:
        raise HTTPException(status_code=500, detail="Failed to save settings")

    # ✅ Ensure ENGINE_STATE config always merged defaults
    ENGINE_STATE["config"][side] = _merge_settings(payload)

    v = await _bump_settings_version(side)
    STATE.settings_version[side] = int(v)

    return {"status": "success", "settings_version": int(v)}


@app.get("/api/settings/engine/{side}")
async def get_engine_settings(side: str):
    if side not in ENGINE_SIDES:
        raise HTTPException(status_code=400, detail="Invalid side")
    return await _load_engine_settings(side)


@app.post("/api/control")
async def api_control(payload: Dict[str, Any]):
    action = payload.get("action")

    if action == "toggle_engine":
        side = payload.get("side")
        enabled = _parse_bool(payload.get("enabled", payload.get("enabled_str", payload.get("enabled_int"))))
        if side not in ENGINE_SIDES:
            raise HTTPException(status_code=400, detail="Invalid side")
        await _save_engine_status(side, enabled)
        return {"status": "success", "engine_status": STATE.engine_status}

    if action == "save_api":
        client_id = (payload.get("client_id") or "").strip()
        access_token = (payload.get("access_token") or "").strip()
        if not client_id or not access_token:
            raise HTTPException(status_code=400, detail="client_id and access_token required")

        save_fn = getattr(TradeControl, "save_config", None)
        if callable(save_fn):
            ok = await save_fn(client_id, access_token)
            if not ok:
                raise HTTPException(status_code=500, detail="Failed to save credentials")
        else:
            r = await _get_redis_client()
            await r.set("nexus:config:api_key", client_id)
            await r.set("nexus:config:api_secret", access_token)
            await r.set("nexus:auth:access_token", access_token)

        await _init_dhan_client_into_engine_state(force=True)
        return {"status": "success", "dhan_client_ready": bool(ENGINE_STATE.get("dhan") is not None)}

    if action in ("manual_exit_one", "square_off_one"):
        symbol = (payload.get("symbol") or "").strip().upper()
        affected = 0
        if symbol:
            affected = _request_exit_symbol(symbol)
        return {"status": "success", "symbol": symbol, "affected_trades": affected}

    if action in ("manual_exit_all", "square_off_all"):
        side = payload.get("side")
        if side:
            affected = _request_exit_side(str(side))
        else:
            affected = _request_exit_all()
        return {"status": "success", "affected_trades": int(affected)}

    if action == "square_off_universal":
        affected = _request_exit_all()
        return {"status": "success", "affected_trades": int(affected)}

    raise HTTPException(status_code=400, detail="Unknown action")


# -----------------------------
# Startup helpers (engine init)
# -----------------------------
async def _init_engine_live_flags() -> None:
    for side in ENGINE_SIDES:
        ENGINE_STATE["engine_live"][side] = (STATE.engine_status.get(side) == "1")


async def _init_engine_configs() -> None:
    for side in ENGINE_SIDES:
        ENGINE_STATE["config"][side] = await _load_engine_settings(side)
        try:
            STATE.settings_version[side] = await _get_settings_version(side)
        except Exception:
            pass


async def _init_engine_stocks() -> None:
    stocks: Dict[int, Dict[str, Any]] = {}

    for t in STATE.universe_tokens:
        tok = int(t)
        md = STATE.market_data.get(tok, {}) or {}
        sym = STATE.token_to_symbol.get(tok, str(tok))

        stocks[tok] = {
            "token": tok,
            "security_id": tok,
            "symbol": sym,
            "pdh": float(md.get("pdh") or 0.0),
            "pdl": float(md.get("pdl") or 0.0),
            "sma": float(md.get("sma") or 0.0),
            "prev_close": float(md.get("prev_close") or 0.0),
            "ltp": 0.0,
            "brk_status": "WAITING",
            "mom_status": "WAITING",
            "mom_skip_today": False,
            "mom_first_day": None,
        }

        TOKEN_LOCKS.setdefault(tok, asyncio.Lock())

    ENGINE_STATE["stocks"] = stocks


# -----------------------------
# Startup / shutdown
# -----------------------------
@app.on_event("startup")
async def on_startup():
    logger.info("System startup")

    try:
        r = await _get_redis_client()
        await r.ping()
        STATE.redis_ok = True
        logger.info("Redis OK")
    except Exception as e:
        STATE.redis_ok = False
        logger.error(f"Redis init failed: {e}")

    try:
        await _load_engine_status()
    except Exception:
        pass

    try:
        tokens, symbols = await _load_universe_from_redis()
        STATE.universe_tokens = tokens
        STATE.universe_symbols = symbols
        STATE.token_to_symbol = {int(t): symbols[i] for i, t in enumerate(tokens) if i < len(symbols)}
        logger.info(f"Universe loaded. tokens={len(tokens)}")
    except Exception as e:
        logger.error(f"Universe load failed: {e}")

    try:
        if STATE.universe_tokens:
            STATE.market_data = await _load_market_data_bulk(STATE.universe_tokens)
            logger.info(f"Market data cached. tokens={len(STATE.market_data)}")
    except Exception as e:
        logger.warning(f"Market data cache load failed: {e}")

    await _init_engine_live_flags()
    await _init_engine_configs()
    await _init_engine_stocks()

    await _init_dhan_client_into_engine_state(force=True)

    try:
        await _scanner_load_from_redis()
    except Exception:
        pass

    STATE.stop_event.clear()
    STATE.dispatch_task = asyncio.create_task(tick_dispatcher(), name="tick_dispatcher")
    STATE.ws_task = asyncio.create_task(dhan_marketfeed_worker(), name="dhan_marketfeed_worker")
    STATE.order_ws_task = asyncio.create_task(dhan_order_updates_worker(), name="dhan_order_updates_worker")
    STATE.dhan_maintainer_task = asyncio.create_task(dhan_client_maintainer(), name="dhan_client_maintainer")
    STATE.settings_watch_task = asyncio.create_task(settings_watcher(), name="settings_watcher")

    logger.info("Startup complete")


@app.on_event("shutdown")
async def on_shutdown():
    logger.info("Shutdown requested")
    STATE.stop_event.set()

    for t in (STATE.ws_task, STATE.order_ws_task, STATE.dispatch_task, STATE.dhan_maintainer_task, STATE.settings_watch_task):
        if t and not t.done():
            t.cancel()

    for t in (STATE.ws_task, STATE.order_ws_task, STATE.dispatch_task, STATE.dhan_maintainer_task, STATE.settings_watch_task):
        if t:
            try:
                await t
            except Exception:
                pass

    try:
        if STATE._ws is not None:
            await STATE._ws.send(_json_dumps({"RequestCode": 12}))
            await STATE._ws.close()
    except Exception:
        pass

    try:
        if STATE._order_ws is not None:
            await STATE._order_ws.close()
    except Exception:
        pass

    logger.info("Shutdown complete")

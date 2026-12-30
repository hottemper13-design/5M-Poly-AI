#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
5M Poly AI  (btc5_call_bot.py) - Polymarket US 5-minute BTC Up/Down call & execution bot
=========================================================================================

Runs as the "5M Poly AI" desktop app (see "Build app.py") or straight from a terminal.
Either way it serves a live dashboard at http://localhost:8791 with an Update button:
the bot watches github.com/hottemper13-design/5M-Poly-AI and, when version.txt names a
newer version, downloads and checks it in the background.  Clicking Update installs it
(the old file is kept as btc5_call_bot_previous.py) and restarts in a few seconds.
Your settings live in settings_5m.json, which updates never touch.

Market:     cpc-btc-updown-5m-YYYY-MM-DD-HHMMz  (CFTC-regulated Polymarket US)
Settlement: CF Benchmarks BRTI, simple average of the 60 one-second prints in
            [T-60s, T).  YES ("Up") pays $1 if Final Settlement >= Price to Beat.

What it does every second
-------------------------
  1. Streams Coinbase, Kraken, Bitstamp and Binance.US over WebSockets and builds
     a basis-normalised median composite of the four mids.
  2. Polls Polymarket US's public BRTI feed (/v1/asset-prices/history, 1s bucket)
     and tracks the live basis composite -> BRTI, so the composite is expressed
     in settlement-index terms.  Falls back to the open-of-window basis against
     the official Price to Beat if the BRTI feed is stale.
  3. Pulls the active 5m market's book (best bid/ask, spread, top-3 depth for
     YES and NO) and the official Price to Beat.
  4. Computes P(Up) from the exact distribution of the 60-second settlement
     average given time left and realised volatility, then shifts it in
     log-odds by momentum, Coinbase taker flow, Binance.US lead-lag and
     Polymarket book imbalance, then applies the calibration map.
  5. Runs every no-trade filter.  Emits CALL UP / CALL DOWN only when all pass
     and the edge has persisted.  In LIVE_TRADE it buys near the call price
    or better (or not at all) and holds to the end, the same as paper.
  6. Logs windows, skip reasons, calls and settlements to calls_5m.csv.

Windows startup (PowerShell)
----------------------------
    cd "C:\\Users\\<you>\\Documents\\Trading\\HLP Bot for Polymarket"
    py -m pip install --upgrade polymarket-us websockets
    # one-time, persistent (then open a NEW PowerShell window):
    setx PM_US_KEY "your-api-key-id"
    setx PM_US_SECRET "your-base64-ed25519-secret"
    # run:
    py btc5_call_bot.py                 # mode set by MODE below (default CALL_ONLY)
    py btc5_call_bot.py --mode CALL_ONLY
    py btc5_call_bot.py --mode LIVE_TRADE        # asks you to type LIVE
    py btc5_call_bot.py --report                 # stats from calls_5m.csv
    py btc5_call_bot.py --fit-calibration        # writes calibration_5m.json
    py btc5_call_bot.py --no-browser             # don't open the dashboard tab

Windows startup (CMD)
---------------------
    cd /d "C:\\Users\\<you>\\Documents\\Trading\\HLP Bot for Polymarket"
    py -m pip install --upgrade polymarket-us websockets
    set PM_US_KEY=your-api-key-id
    set PM_US_SECRET=your-base64-ed25519-secret
    py btc5_call_bot.py

Stop with Ctrl+C (in LIVE_TRADE, open orders for the current market are
cancelled on the way out).

Keys come from https://polymarket.us/developer.  CALL_ONLY needs no keys
(market data is public); LIVE_TRADE does.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import logging
import math
import os
import re
import shutil
import subprocess
import urllib.request
import webbrowser
import statistics
import sys
import time
import uuid
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import ROUND_HALF_EVEN, Decimal
from typing import Any, Deque, Dict, List, Optional, Tuple

# =============================================================================
# CONFIGURATION
# =============================================================================

MODE = "CALL_ONLY"                 # "CALL_ONLY" or "LIVE_TRADE"

# --- Files -------------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.path.join(BASE_DIR, "calls_5m.csv")
LOG_PATH = os.path.join(BASE_DIR, "btc5_call_bot.log")
CALIBRATION_PATH = os.path.join(BASE_DIR, "calibration_5m.json")  # or .csv
ENV_KEY = "PM_US_KEY"
ENV_SECRET = "PM_US_SECRET"

# --- Market ------------------------------------------------------------------
WINDOW_SEC = 300
SETTLE_AVG_SEC = 60                # BRTI averaging window at the end of a round
SLUG_PREFIX = "cpc-btc-updown-5m"  # slug = f"{SLUG_PREFIX}-{YYYY-MM-DD}-{HHMM}z"
SLUG_SEARCH_TOKEN = "btc-updown-5m"
PM_POLL_SEC = 1.0                  # order-book poll interval
PTB_REFRESH_SEC = 10.0             # re-read market metadata until official PTB appears
REQUIRE_OFFICIAL_PTB = True        # if False, BRTI print at interval_start is accepted
ORACLE_ASSET = "crypto:btc"
ORACLE_POLL_SEC = 3.0              # each poll returns the last 120 one-second prints, so nothing is lost
ORACLE_STALE_SEC = 10.0            # BRTI considered stale beyond this age
BOOK_RETRY_SEC = 3.0               # a new market's book isn't served for ~90s after open: retry this often
MARKET_SEARCH_SEC = 30.0           # minimum gap between full market-list searches
RATE_LIMIT_BACKOFF_SEC = 15.0      # first pause after Polymarket rate-limits us (doubles, max 120s)
PM_POLL_MAX_SEC = 2.0              # poll interval ceiling when we keep getting rate-limited

# --- Exchange feeds ----------------------------------------------------------
COINBASE_WS = "wss://ws-feed.exchange.coinbase.com"
COINBASE_PRODUCT = "BTC-USD"
KRAKEN_WS = "wss://ws.kraken.com/v2"
KRAKEN_SYMBOL = "BTC/USD"
BITSTAMP_WS = "wss://ws.bitstamp.net"
BITSTAMP_PAIR = "btcusd"
BINANCEUS_WS = "wss://stream.binance.us:9443/stream"
BINANCEUS_SYMBOL = "btcusdt"       # most liquid BTC book on Binance.US; basis-normalised
MIN_HEALTHY_FEEDS = 2
PRICE_FEEDS = ("coinbase", "kraken", "bitstamp")   # Binance.US trades too rarely to price from (lead-lag only)
FEED_STALE_SEC = 5.0               # feed unhealthy if no message for this long
DESYNC_BPS = 20.0                  # max spread between normalised mids
FEED_OFFSET_ALPHA = 0.01           # per-second EMA for per-exchange basis vs median
BASIS_LOOKBACK_SEC = 60            # the correction to the official price: median over this many seconds
BASIS_MAX_AGE_SEC = 30.0           # no calls when it hasn't been measured for this long
RECONNECT_MIN_SEC = 1.0
RECONNECT_MAX_SEC = 30.0
CLOCK_SYNC_WARN_SEC = 1.0          # warn if local clock differs from exchanges by more

# --- Volatility / model ------------------------------------------------------
VOL_LOOKBACK_SEC = 1200            # window for realised volatility
VOL_STEP_SEC = 20                  # measured on moves this long: 1-second moves of an average understate it by half
VOL_MIN_HISTORY_SEC = 150          # less history than this: assume at least VOL_START_USD
VOL_START_USD = 3.0
SIGMA1_FLOOR_USD = 0.75            # floor on per-second sigma ($ / sqrt(s))
SD_FLOOR_USD = 0.50                # floor on stdev of the settlement average
TAIL_MIX = 0.15                    # share of a 2x-wide normal (fat-tail allowance)
ATR_PERIOD = 14                    # 1-minute candles
W_MOMENTUM = 0.18                  # log-odds per unit of momentum z
W_FLOW = 0.35                      # log-odds per unit of Coinbase taker imbalance
W_LEADLAG = 0.30                   # log-odds per unit of lead-lag signal
W_BOOK = 0.20                      # log-odds per unit of PM book imbalance
MAX_FEATURE_LOGIT = 0.60           # cap on total feature shift
FLOW_WINDOW_SEC = 60
FLOW_MIN_BTC = 0.5                 # minimum Coinbase volume before flow counts
LEADLAG_LOOKBACK_SEC = 15
LEADLAG_DECAY_SEC = 6.0
LEADLAG_MIN_BREAK_USD = 2.0

# --- Fees (Polymarket US: fee = theta * C * p * (1 - p)) ------------------------
TAKER_THETA = 0.0695               # API taker coefficient from the fee schedule
REAL_FEE_THETA = 0.11              # fee Polymarket US charges on these markets (sizing and P&L)
MAKER_THETA = 0.0                  # maker tier 1: no fee, no rebate
PRICE_TICK = 0.01

# --- Entry filters -----------------------------------------------------------
TAU_MAX = 150                      # earliest call: 2:30 left
TAU_MIN = 20                       # latest call: 0:20 left
MIN_EDGE = 0.10                    # P_model minus (ask + taker fee), in probability
PERSIST_SECONDS = 4                # consecutive seconds the edge must hold (3-5)
PRICE_MIN = 0.30
PRICE_MAX = 0.82
MAX_STRIKE_CROSSES = 3             # block at this many crosses of the PTB
CROSS_HYSTERESIS_USD = 3.0         # a cross must clear the PTB by this much
ATR_FLOOR_USD = 25.0               # 1-minute ATR must be at least this
DEADZONE_USD = 15.0                # no calls if |spot - PTB| below this...
DEADZONE_SD = 0.35                 # ...or below this many settlement stdevs
MIN_TOP_DEPTH = 50                 # shares at the best ask of the called side
MAX_SPREAD = 0.04
MAX_CONSEC_LOSSES = 3
STREAK_COOLDOWN_WINDOWS = 12       # windows to sit out after the loss streak (1 hour)
MAX_CALLS_PER_WINDOW = 1

# --- Exit plan ---------------------------------------------------------------
TP_EDGE_CAPTURE = 0.60             # take-profit captures this share of the edge
TP_MIN_TICKS = 3
TP_MAX_PRICE = 0.96
STOP_RR = 1.0                      # stop distance = STOP_RR * take-profit distance
STOP_MIN_CENTS = 0.06
STOP_FLOOR_PRICE = 0.05
HOLD_Z = 1.5                       # cushion (in settlement stdevs) to hold to settlement
EXIT_Z = 0.5                       # cushion below which an early exit is recommended

# --- Live trading risk -------------------------------------------------------
MAX_RISK_PER_TRADE = 1.00          # dollars at risk (full premium) per trade
DAILY_LOSS_LIMIT = -10.00          # circuit breaker on realised PnL for the day
LIVE_COPIES_PAPER = True           # live buys at the call price (or not at all) and holds to the end,
                                   # like paper. False = old maker entry, take-profit and stop
RULES = "old"                      # "old" = v4's way of working out price and volatility, "new" = v7's (settings_5m.json)
LIVE_SLIP = 0.03                   # live may pay up to this much above the call price (still the best price there is)
WARM_EVERY_SEC = 20                # keep the connection to Polymarket open while calls are possible
# Live prices, sent by the Poly AI app from Polymarket's order-book stream. The plain web address this bot
# polls otherwise can return a saved copy up to 30 seconds old, so live trading never uses it.
FEED_MAX_SILENCE_SEC = 2.5         # app stopped sending: prices are no longer live
FEED_MAX_AGE_SEC = 5.0             # stream itself went quiet
ENTRY_TTL_SEC = 10                 # cancel an unfilled maker entry after this long
ORDER_POLL_SEC = 1.0
# How the API reads `price` on BUY_SHORT / SELL_SHORT orders.
#   True  -> price is quoted on the YES (long) scale: buying NO at 0.40 sends 0.60
#   False -> price is quoted on the NO instrument itself: buying NO at 0.40 sends 0.40
# Polymarket US docs (Orders API overview): price.value is always the YES price.
# The first short order of every session
# is sent to /v1/order/preview first and the echoed price is logged so you can
# confirm.  Verify before trusting DOWN trades in LIVE_TRADE.
SHORT_PRICE_IS_LONG_EQUIVALENT = True

# --- Display -----------------------------------------------------------------
STATUS_EVERY_SEC = 5
LOG_EVERY_SKIP = False             # True = one CSV row per skipped second (large)

# --- App, dashboard and updates ----------------------------------------------
APP_NAME = "5M Poly AI"
VERSION = "v10"                     # must match version.txt in the GitHub repo
GH_REPO = "hottemper13-design/5M-Poly-AI"
GH_BRANCH = "main"
GH_CHECK_SEC = 30                  # how often to look for a new version
UI_HOST = "127.0.0.1"
UI_PORT = 8791                     # Hole Lotta Profit uses 8777, HLP Orders 8790
PORT_FILE = os.path.join(BASE_DIR, "app_port_5m.txt")
SETTINGS_PATH = os.path.join(BASE_DIR, "settings_5m.json")
BOT_FILE = os.path.abspath(__file__)
PREVIOUS_FILE = os.path.join(BASE_DIR, "btc5_call_bot_previous.py")
DOWNLOAD_FILE = os.path.join(BASE_DIR, "btc5_call_bot_github.py")

# Any setting above can be overridden in settings_5m.json, e.g. {"MODE": "LIVE_TRADE", "MIN_EDGE": 0.12}.
# That file is yours: updates replace btc5_call_bot.py but never touch it.
SETTING_LOCKED = {"VERSION", "GH_REPO", "BASE_DIR", "BOT_FILE", "PREVIOUS_FILE", "DOWNLOAD_FILE", "SETTINGS_PATH"}

# =============================================================================
# Helpers
# =============================================================================

if os.name == "nt":
    os.system("")  # enables ANSI colours in Windows consoles

C_RESET, C_BOLD = "\033[0m", "\033[1m"
C_GREEN, C_RED, C_YELLOW, C_CYAN, C_DIM = "\033[92m", "\033[91m", "\033[93m", "\033[96m", "\033[2m"

log = logging.getLogger("btc5")


def setup_logging() -> None:
    log.setLevel(logging.INFO)
    fh = logging.FileHandler(LOG_PATH, encoding="utf-8")
    fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    log.addHandler(fh)
    if sys.stdout is not None:
        ch = logging.StreamHandler(sys.stdout)
        ch.setLevel(logging.WARNING)
        ch.setFormatter(logging.Formatter(C_YELLOW + "[%(levelname)s] %(message)s" + C_RESET))
        log.addHandler(ch)

    class _Feed(logging.Handler):
        def emit(self, rec: logging.LogRecord) -> None:
            record(rec.getMessage(), "warn")

    fd = _Feed()
    fd.setLevel(logging.WARNING)
    log.addHandler(fd)


def load_settings() -> Dict[str, Any]:
    """Apply settings_5m.json on top of the defaults above. Returns what was applied."""
    applied: Dict[str, Any] = {}
    if not os.path.exists(SETTINGS_PATH):
        return applied
    try:
        with open(SETTINGS_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception as e:
        print(f"settings_5m.json unreadable ({e}) - using defaults")
        return applied
    g = globals()
    for k, v in (data or {}).items():
        if not isinstance(k, str) or not k.isupper() or k in SETTING_LOCKED or k not in g:
            continue
        cur = g[k]
        try:
            if isinstance(cur, bool):
                v = v if isinstance(v, bool) else str(v).lower() in ("1", "true", "yes", "on")
            elif isinstance(cur, int):
                v = int(v)
            elif isinstance(cur, float):
                v = float(v)
            elif isinstance(cur, str):
                v = str(v)
            else:
                continue
        except (TypeError, ValueError):
            continue
        g[k] = v
        applied[k] = v
    return applied


def save_setting(key: str, value: Any) -> None:
    data: Dict[str, Any] = {}
    if os.path.exists(SETTINGS_PATH):
        try:
            with open(SETTINGS_PATH, "r", encoding="utf-8") as f:
                data = json.load(f) or {}
        except Exception:
            data = {}
    data[key] = value
    tmp = SETTINGS_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, SETTINGS_PATH)


EVENTS: Deque[Dict[str, Any]] = deque(maxlen=300)
_ANSI = re.compile(r"\x1b\[[0-9;]*m")


def record(text: str, kind: str = "info") -> None:
    """Add a line to the dashboard's activity feed."""
    clean = _ANSI.sub("", text).replace("\a", "").strip()
    if clean and set(clean) != {"="}:
        EVENTS.append({"t": time.time(), "text": clean, "kind": kind})


def out(*args: Any, sep: str = " ", end: str = "\n", flush: bool = False, kind: str = "") -> None:
    """print() that also feeds the dashboard."""
    text = sep.join(str(a) for a in args)
    try:
        print(text, end=end, flush=flush)
    except Exception:
        pass
    if not kind:
        kind = ("good" if C_GREEN in text else "bad" if C_RED in text else
                "warn" if C_YELLOW in text else "live" if C_CYAN in text else "info")
    for line in text.split("\n"):
        record(line, kind)


def to_float(x: Any) -> Optional[float]:
    """Parse numbers that may arrive as str, number, or {'value': '0.55', 'currency': 'USD'}."""
    if x is None:
        return None
    if isinstance(x, dict):
        for k in ("value", "px", "price", "amount"):
            if k in x:
                return to_float(x[k])
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def deep_find(obj: Any, keys: Tuple[str, ...]) -> Any:
    """Breadth-first search for the first non-empty value under any of `keys`."""
    queue: List[Any] = [obj]
    while queue:
        cur = queue.pop(0)
        if isinstance(cur, dict):
            for k in keys:
                if k in cur and cur[k] not in (None, "", {}):
                    return cur[k]
            queue.extend(cur.values())
        elif isinstance(cur, list):
            queue.extend(cur)
    return None


def is_rate_limit(e: BaseException) -> bool:
    """Polymarket answers too many requests with HTTP 429 or a Cloudflare 1015 'rate limited' page."""
    if type(e).__name__ == "RateLimitError" or getattr(e, "status_code", None) == 429:
        return True
    txt = str(e)[:6000].lower()
    return "error 1015" in txt or "rate limited" in txt or "you are being rate limited" in txt


def short_err(e: BaseException) -> str:
    if is_rate_limit(e):
        return "rate limited by Polymarket (Cloudflare 1015/429)"
    txt = " ".join(str(e).split())
    if txt.lower().startswith("<!doctype") or "<html" in txt[:200].lower():
        code = getattr(e, "status_code", "")
        return f"HTML error page from Polymarket {code}".strip()
    return f"{type(e).__name__}: {txt[:200]}"


def norm_cdf(z: float) -> float:
    return 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


def tail_cdf(z: float) -> float:
    return (1.0 - TAIL_MIX) * norm_cdf(z) + TAIL_MIX * norm_cdf(z / 2.0)


def clamp(x: float, lo: float, hi: float) -> float:
    return lo if x < lo else hi if x > hi else x


def logit(p: float) -> float:
    p = clamp(p, 1e-4, 1 - 1e-4)
    return math.log(p / (1 - p))


def sigmoid(x: float) -> float:
    if x >= 0:
        return 1.0 / (1.0 + math.exp(-x))
    e = math.exp(x)
    return e / (1.0 + e)


def fee_per_contract(p: float, theta: float) -> float:
    return theta * p * (1.0 - p)


def fee_total(p: float, qty: float, theta: float) -> float:
    exact = Decimal(str(theta * qty * p * (1.0 - p)))
    return float(exact.quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN))


def trade_qty(ask: float) -> float:
    """Contracts the trade amount buys at the ask, fee included, in Polymarket's 0.01 steps."""
    return int(MAX_RISK_PER_TRADE / (ask + fee_per_contract(ask, REAL_FEE_THETA)) * 100) / 100


def round_tick(p: float, up: bool = False) -> float:
    n = p / PRICE_TICK
    n = math.ceil(n - 1e-9) if up else math.floor(n + 1e-9)
    return round(clamp(n * PRICE_TICK, 0.01, 0.99), 2)


def fmt_tau(tau: float) -> str:
    tau = max(0, int(tau))
    return f"{tau // 60}:{tau % 60:02d}"


def utc_iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else time.time(), tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ")


def sum_pairwise_min(ds: List[float]) -> float:
    """sum_{i,j} min(d_i, d_j): covariance of Brownian values observed at offsets d."""
    s = sorted(ds)
    n = len(s)
    return sum(d * (2 * (n - k) - 1) for k, d in enumerate(s))


# =============================================================================
# Calibration
# =============================================================================

class Calibration:
    """Piecewise-linear map on the called side's probability (>= 0.5); symmetric below 0.5.

    JSON: {"points": [[0.5, 0.5], [0.6, 0.57], [0.7, 0.66], [0.8, 0.75], [1.0, 0.97]]}
    CSV : two columns raw,calibrated (header optional).
    Missing file -> identity.
    """

    def __init__(self, path: str):
        self.points: List[Tuple[float, float]] = [(0.5, 0.5), (1.0, 1.0)]
        self.source = "identity"
        self.load(path)

    def load(self, path: str) -> None:
        candidates = [path]
        root, ext = os.path.splitext(path)
        candidates.append(root + (".csv" if ext.lower() == ".json" else ".json"))
        for p in candidates:
            if not os.path.exists(p):
                continue
            try:
                pts: List[Tuple[float, float]] = []
                if p.lower().endswith(".json"):
                    with open(p, "r", encoding="utf-8") as f:
                        data = json.load(f)
                    raw = data.get("points", data) if isinstance(data, dict) else data
                    for a, b in raw:
                        pts.append((float(a), float(b)))
                else:
                    with open(p, "r", encoding="utf-8") as f:
                        for row in csv.reader(f):
                            if len(row) < 2:
                                continue
                            try:
                                pts.append((float(row[0]), float(row[1])))
                            except ValueError:
                                continue
                pts = sorted((clamp(a, 0.5, 1.0), clamp(b, 0.0, 1.0)) for a, b in pts if a >= 0.5)
                if len(pts) >= 2:
                    if pts[0][0] > 0.5:
                        pts.insert(0, (0.5, 0.5))
                    if pts[-1][0] < 1.0:
                        pts.append((1.0, pts[-1][1]))
                    self.points = pts
                    self.source = os.path.basename(p)
                    return
            except Exception as e:  # malformed file -> keep identity
                log.warning("Calibration file %s unreadable (%s); using identity", p, e)

    def _map_hi(self, p: float) -> float:
        pts = self.points
        for (x0, y0), (x1, y1) in zip(pts, pts[1:]):
            if x0 <= p <= x1:
                return y0 if x1 == x0 else y0 + (y1 - y0) * (p - x0) / (x1 - x0)
        return pts[-1][1]

    def apply(self, p_up: float) -> float:
        p_up = clamp(p_up, 0.0, 1.0)
        return self._map_hi(p_up) if p_up >= 0.5 else 1.0 - self._map_hi(1.0 - p_up)


# =============================================================================
# Exchange feeds and composite
# =============================================================================

@dataclass
class Feed:
    name: str
    bid: Optional[float] = None
    ask: Optional[float] = None
    last: Optional[float] = None
    last_msg: float = 0.0
    connected: bool = False
    offset: float = 0.0              # EMA of (mid - cross-exchange median)
    offset_ready: bool = False
    sec_px: Deque[Tuple[int, float]] = field(default_factory=lambda: deque(maxlen=120))
    trades: Deque[Tuple[float, float, int]] = field(default_factory=lambda: deque(maxlen=20000))

    @property
    def mid(self) -> Optional[float]:
        if self.bid and self.ask and self.ask >= self.bid:
            return 0.5 * (self.bid + self.ask)
        return self.last

    def healthy(self, now: float) -> bool:
        return self.connected and self.mid is not None and (now - self.last_msg) <= FEED_STALE_SEC


class PriceEngine:
    def __init__(self) -> None:
        self.feeds: Dict[str, Feed] = {n: Feed(n) for n in ("coinbase", "kraken", "bitstamp", "binanceus")}
        self.comp_hist: Deque[Tuple[int, float]] = deque(maxlen=1800)   # (sec, composite)
        self.adj_hist: Deque[Tuple[int, float]] = deque(maxlen=1800)    # (sec, adjusted)
        self.brti: Dict[int, float] = {}
        self.brti_last_sec = 0
        self.brti_last_rx = 0.0
        self.basis_live: Optional[float] = None
        self.basis_at = 0.0
        self.clock_offsets: Deque[float] = deque(maxlen=300)
        self.clock_offset = 0.0
        self.status = "starting"
        self.leadlag = 0.0
        self.leadlag_ts = 0.0

    # -- clock --------------------------------------------------------------
    def now(self) -> float:
        return time.time() + self.clock_offset

    def note_exchange_time(self, exch_ts: float) -> None:
        self.clock_offsets.append(exch_ts - time.time())
        if len(self.clock_offsets) >= 20:
            off = statistics.median(self.clock_offsets)
            self.clock_offset = clamp(off, -5.0, 5.0)

    # -- composite ----------------------------------------------------------
    def composite(self) -> Tuple[Optional[float], str, List[str]]:
        """Return (composite, status, feeds_used)."""
        now = time.time()
        live = {n: f for n, f in self.feeds.items() if n in PRICE_FEEDS and f.healthy(now)}
        if len(live) < MIN_HEALTHY_FEEDS:
            return None, f"only {len(live)} healthy feed(s)", list(live)
        norm = {n: f.mid - (f.offset if f.offset_ready else 0.0) for n, f in live.items()}
        med = statistics.median(norm.values())
        spread_bps = (max(norm.values()) - min(norm.values())) / med * 1e4
        used = list(norm)
        if spread_bps > DESYNC_BPS:
            if len(norm) >= 3:
                worst = max(norm, key=lambda n: abs(norm[n] - med))
                rest = {n: v for n, v in norm.items() if n != worst}
                m2 = statistics.median(rest.values())
                s2 = (max(rest.values()) - min(rest.values())) / m2 * 1e4
                if s2 <= DESYNC_BPS and len(rest) >= MIN_HEALTHY_FEEDS:
                    return m2, f"ok (dropped {worst})", list(rest)
            return None, f"feeds desynced {spread_bps:.1f}bps", used
        return med, "ok", used

    def sample_second(self, sec: int) -> Optional[float]:
        """Called once per second: update offsets, composite and lead-lag history."""
        now = time.time()
        live = {n: f for n, f in self.feeds.items() if f.healthy(now)}
        for f in live.values():
            f.sec_px.append((sec, f.mid))
        priced = [f.mid for n, f in live.items() if n in PRICE_FEEDS]
        if len(priced) >= MIN_HEALTHY_FEEDS:
            raw_med = statistics.median(priced)
            for f in live.values():
                dev = f.mid - raw_med
                if not f.offset_ready:
                    f.offset, f.offset_ready = dev, True
                else:
                    f.offset += FEED_OFFSET_ALPHA * (dev - f.offset)
        comp, status, _ = self.composite()
        self.status = status
        if comp is None:
            return None
        self.comp_hist.append((sec, comp))
        b = self.measure_basis()
        if b is not None:
            self.basis_live, self.basis_at = b, now
        self._update_leadlag(sec)
        return comp

    def measure_basis(self) -> Optional[float]:
        """Official price minus our composite. The official feed is already the average of the last 60 seconds
        (its print at open-1 IS the price to beat), so it is compared with our own 60-second average ending at the
        same moment. Comparing it with the price right now would mistake the last minute's move for a correction."""
        h = list(self.comp_hist)[-(BASIS_LOOKBACK_SEC + 75):]
        if len(h) < 50 or not self.brti:
            return None
        shift = round(self.clock_offset)                       # our seconds are PC time, theirs exchange time
        px = {s + shift: v for s, v in h}
        first, last = h[0][0] + shift, h[-1][0] + shift
        tot, cnt, run, n = {first - 1: 0.0}, {first - 1: 0}, 0.0, 0
        for s in range(first, last + 1):
            if s in px:
                run, n = run + px[s], n + 1
            tot[s], cnt[s] = run, n
        diffs = []
        for s in range(max(first + SETTLE_AVG_SEC - 1, last - BASIS_LOOKBACK_SEC), last + 1):
            k = cnt[s] - cnt[s - SETTLE_AVG_SEC]
            if s in self.brti and k >= 50:
                diffs.append(self.brti[s] - (tot[s] - tot[s - SETTLE_AVG_SEC]) / k)
        return statistics.median(diffs) if len(diffs) >= 5 else None

    def comp_at(self, sec: int) -> Optional[float]:
        for s, v in reversed(self.comp_hist):
            if s == sec:
                return v
            if s < sec:
                return v
        return None

    def oracle_fresh(self) -> bool:
        return (time.time() - self.brti_last_rx) <= ORACLE_STALE_SEC and bool(self.brti)

    def basis(self) -> Tuple[float, str]:
        """The correction from our composite to the official price; "none" (no calls) until it has been measured."""
        if self.basis_live is None:
            return 0.0, "none"
        if time.time() - self.basis_at > BASIS_MAX_AGE_SEC:
            return self.basis_live, "none"
        return self.basis_live, "official"

    # -- volatility ---------------------------------------------------------
    def sigma1(self) -> float:
        """How much Bitcoin really moves, in $ per square root of a second. In 282 past rounds this made the model's
        93% come true 91% of the time; the old 1-second measure said half as much movement and its 93% came true 77%."""
        h = list(self.comp_hist)[-(VOL_LOOKBACK_SEC + 1):]
        px = dict(h)
        sq = [(px[s + VOL_STEP_SEC] - v) ** 2 for s, v in h if s + VOL_STEP_SEC in px]
        est = math.sqrt(sum(sq) / len(sq) / VOL_STEP_SEC) if sq else 0.0
        return max(SIGMA1_FLOOR_USD, est, VOL_START_USD if len(sq) < VOL_MIN_HISTORY_SEC else 0.0)

    def candles(self, period: int, count: int) -> List[Tuple[float, float, float, float]]:
        """OHLC candles of `period` seconds from composite history (completed only)."""
        if not self.comp_hist:
            return []
        last_sec = self.comp_hist[-1][0]
        cur_bucket = last_sec // period
        buckets: Dict[int, List[float]] = {}
        for s, v in self.comp_hist:
            b = s // period
            if b < cur_bucket:
                buckets.setdefault(b, []).append(v)
        keys = sorted(buckets)[-count:]
        return [(buckets[k][0], max(buckets[k]), min(buckets[k]), buckets[k][-1]) for k in keys]

    def atr_1m(self) -> Optional[float]:
        c = self.candles(60, ATR_PERIOD + 1)
        if len(c) < 3:
            return None
        trs = []
        for prev, cur in zip(c, c[1:]):
            trs.append(max(cur[1] - cur[2], abs(cur[1] - prev[3]), abs(cur[2] - prev[3])))
        return sum(trs) / len(trs)

    def momentum_z(self, sigma1: float) -> float:
        h = self.comp_hist
        if len(h) < 70:
            return 0.0
        now_v = h[-1][1]
        past = self.comp_at(h[-1][0] - 60)
        vel = (now_v - past) / (sigma1 * math.sqrt(60)) if past is not None else 0.0
        c15 = self.candles(15, 24)
        slope = 0.0
        if len(c15) >= 16:
            k = 2.0 / (12 + 1)
            ema, emas = c15[0][3], []
            for c in c15:
                ema = ema + k * (c[3] - ema)
                emas.append(ema)
            slope = (emas[-1] - emas[-5]) / (sigma1 * math.sqrt(60))
        return clamp(0.5 * vel + 0.5 * slope, -3.0, 3.0)

    def taker_flow(self) -> float:
        f = self.feeds["coinbase"]
        cutoff = time.time() - FLOW_WINDOW_SEC
        buy = sell = 0.0
        for ts, size, side in reversed(f.trades):
            if ts < cutoff:
                break
            if side > 0:
                buy += size
            else:
                sell += size
        tot = buy + sell
        return 0.0 if tot < FLOW_MIN_BTC else (buy - sell) / tot

    def _update_leadlag(self, sec: int) -> None:
        bn, cb = self.feeds["binanceus"], self.feeds["coinbase"]
        if len(bn.sec_px) < LEADLAG_LOOKBACK_SEC + 2 or len(cb.sec_px) < LEADLAG_LOOKBACK_SEC + 2:
            return
        if bn.sec_px[-1][0] != sec or cb.sec_px[-1][0] != sec:
            return
        b_prev = [v for s, v in bn.sec_px if sec - LEADLAG_LOOKBACK_SEC - 1 <= s < sec]
        c_prev = [v for s, v in cb.sec_px if sec - LEADLAG_LOOKBACK_SEC - 1 <= s < sec]
        if len(b_prev) < 10 or len(c_prev) < 10:
            return
        b_now, c_now = bn.sec_px[-1][1], cb.sec_px[-1][1]
        if b_now > max(b_prev) + LEADLAG_MIN_BREAK_USD and c_now <= max(c_prev):
            self.leadlag, self.leadlag_ts = 1.0, time.time()
        elif b_now < min(b_prev) - LEADLAG_MIN_BREAK_USD and c_now >= min(c_prev):
            self.leadlag, self.leadlag_ts = -1.0, time.time()

    def leadlag_signal(self) -> float:
        age = time.time() - self.leadlag_ts
        return 0.0 if age > LEADLAG_DECAY_SEC else self.leadlag * (1.0 - age / LEADLAG_DECAY_SEC)


# -- WebSocket feed runners -----------------------------------------------------

async def run_ws(name: str, url: str, subscribe: List[dict], handler, engine: PriceEngine,
                 stop: asyncio.Event) -> None:
    import websockets  # imported lazily so --report works without it
    delay = RECONNECT_MIN_SEC
    feed = engine.feeds[name]
    while not stop.is_set():
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, close_timeout=5,
                                          max_size=2 ** 23) as ws:
                for msg in subscribe:
                    await ws.send(json.dumps(msg))
                feed.connected = True
                log.info("%s connected", name)
                delay = RECONNECT_MIN_SEC
                while not stop.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=FEED_STALE_SEC * 3)
                    except asyncio.TimeoutError:
                        raise ConnectionError(f"{name}: no data for {FEED_STALE_SEC * 3:.0f}s")
                    try:
                        handler(json.loads(raw), feed, engine)
                    except Exception as e:  # never let one bad message kill the feed
                        log.debug("%s parse error: %s", name, e)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.info("%s disconnected: %s (retry in %.0fs)", name, e, delay)
        feed.connected = False
        if stop.is_set():
            break
        await asyncio.sleep(delay)
        delay = min(RECONNECT_MAX_SEC, delay * 2)


def _iso_ts(s: str) -> Optional[float]:
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def h_coinbase(m: dict, f: Feed, eng: PriceEngine) -> None:
    t = m.get("type")
    now = time.time()
    if t == "ticker":
        f.bid, f.ask = to_float(m.get("best_bid")) or f.bid, to_float(m.get("best_ask")) or f.ask
        f.last = to_float(m.get("price")) or f.last
        f.last_msg = now
    elif t in ("match", "last_match"):
        px, sz = to_float(m.get("price")), to_float(m.get("size"))
        if px and sz:
            f.last = px
            # Coinbase reports the MAKER side; the taker is the opposite side.
            taker = -1 if m.get("side") == "buy" else 1
            if t == "match":
                f.trades.append((now, sz, taker))
            ts = _iso_ts(m.get("time", ""))
            if ts:
                eng.note_exchange_time(ts)
        f.last_msg = now
    elif t == "heartbeat":
        f.last_msg = now


def h_kraken(m: dict, f: Feed, eng: PriceEngine) -> None:
    ch = m.get("channel")
    now = time.time()
    if ch == "ticker":
        for d in m.get("data", []):
            f.bid, f.ask = to_float(d.get("bid")) or f.bid, to_float(d.get("ask")) or f.ask
            f.last = to_float(d.get("last")) or f.last
        f.last_msg = now
    elif ch == "trade":
        for d in m.get("data", []):
            px = to_float(d.get("price"))
            if px:
                f.last = px
            ts = _iso_ts(d.get("timestamp", ""))
            if ts:
                eng.note_exchange_time(ts)
        f.last_msg = now
    elif ch == "heartbeat":
        f.last_msg = now


def h_bitstamp(m: dict, f: Feed, eng: PriceEngine) -> None:
    ev, data = m.get("event"), m.get("data") or {}
    now = time.time()
    if ev == "data" and "bids" in data:
        bids, asks = data.get("bids") or [], data.get("asks") or []
        if bids and asks:
            f.bid, f.ask = to_float(bids[0][0]), to_float(asks[0][0])
        f.last_msg = now
    elif ev == "trade":
        px = to_float(data.get("price"))
        if px:
            f.last = px
        f.last_msg = now
    elif ev == "bts:request_reconnect":
        raise ConnectionError("bitstamp requested reconnect")


def h_binanceus(m: dict, f: Feed, eng: PriceEngine) -> None:
    d = m.get("data", m)
    now = time.time()
    if "b" in d and "a" in d and "e" not in d:          # bookTicker
        f.bid, f.ask = to_float(d["b"]), to_float(d["a"])
        f.last_msg = now
    elif d.get("e") == "trade":
        px = to_float(d.get("p"))
        if px:
            f.last = px
        f.last_msg = now


def feed_specs() -> List[Tuple[str, str, List[dict], Any]]:
    return [
        ("coinbase", COINBASE_WS,
         [{"type": "subscribe", "product_ids": [COINBASE_PRODUCT], "channels": ["ticker", "matches", "heartbeat"]}],
         h_coinbase),
        ("kraken", KRAKEN_WS,
         [{"method": "subscribe", "params": {"channel": "ticker", "symbol": [KRAKEN_SYMBOL],
                                              "event_trigger": "bbo"}},
          {"method": "subscribe", "params": {"channel": "trade", "symbol": [KRAKEN_SYMBOL]}}],
         h_kraken),
        ("bitstamp", BITSTAMP_WS,
         [{"event": "bts:subscribe", "data": {"channel": f"order_book_{BITSTAMP_PAIR}"}},
          {"event": "bts:subscribe", "data": {"channel": f"live_trades_{BITSTAMP_PAIR}"}}],
         h_bitstamp),
        ("binanceus", f"{BINANCEUS_WS}?streams={BINANCEUS_SYMBOL}@bookTicker/{BINANCEUS_SYMBOL}@trade",
         [], h_binanceus),
    ]


# =============================================================================
# Polymarket market state
# =============================================================================

@dataclass
class Book:
    ok: bool = False
    state: str = ""
    yes_bid: Optional[float] = None
    yes_ask: Optional[float] = None
    no_bid: Optional[float] = None
    no_ask: Optional[float] = None
    yes_bids: List[Tuple[float, float]] = field(default_factory=list)   # top-3 (px, qty)
    yes_asks: List[Tuple[float, float]] = field(default_factory=list)
    ts: float = 0.0

    def side(self, side: str) -> Dict[str, Any]:
        """Ask/bid/depth for 'UP' (YES) or 'DOWN' (NO). NO prices are 1 - YES prices."""
        if side == "UP":
            return {"ask": self.yes_ask, "bid": self.yes_bid,
                    "ask_depth": self.yes_asks[0][1] if self.yes_asks else 0.0,
                    "bid_depth": self.yes_bids[0][1] if self.yes_bids else 0.0,
                    "asks3": self.yes_asks, "bids3": self.yes_bids}
        no_asks = [(round(1 - p, 2), q) for p, q in self.yes_bids]
        no_bids = [(round(1 - p, 2), q) for p, q in self.yes_asks]
        return {"ask": self.no_ask, "bid": self.no_bid,
                "ask_depth": no_asks[0][1] if no_asks else 0.0,
                "bid_depth": no_bids[0][1] if no_bids else 0.0,
                "asks3": no_asks, "bids3": no_bids}

    def imbalance(self) -> float:
        b = sum(q for _, q in self.yes_bids)
        a = sum(q for _, q in self.yes_asks)
        return 0.0 if a + b <= 0 else (b - a) / (a + b)

    def yes_mid(self) -> Optional[float]:
        if self.yes_bid is not None and self.yes_ask is not None:
            return 0.5 * (self.yes_bid + self.yes_ask)
        return None


def parse_book(resp: Any) -> Book:
    md = (resp or {}).get("marketData", resp) if isinstance(resp, dict) else {}
    bk = Book(ts=time.time())
    if not isinstance(md, dict):
        return bk
    bk.state = str(md.get("state") or "")

    def levels(raw: Any) -> List[Tuple[float, float]]:
        out = []
        for lv in raw or []:
            if isinstance(lv, dict):
                p, q = to_float(lv.get("px") or lv.get("price")), to_float(lv.get("qty") or lv.get("quantity"))
            elif isinstance(lv, (list, tuple)) and len(lv) >= 2:
                p, q = to_float(lv[0]), to_float(lv[1])
            else:
                continue
            if p is not None and q is not None and 0 < p < 1 and q > 0:
                out.append((round(p, 4), q))
        return out

    bids = sorted(levels(md.get("bids")), key=lambda x: -x[0])
    asks = sorted(levels(md.get("offers") or md.get("asks")), key=lambda x: x[0])
    bk.yes_bids, bk.yes_asks = bids[:3], asks[:3]
    bk.yes_bid = bids[0][0] if bids else None
    bk.yes_ask = asks[0][0] if asks else None
    bk.no_ask = round(1 - bk.yes_bid, 4) if bk.yes_bid is not None else None
    bk.no_bid = round(1 - bk.yes_ask, 4) if bk.yes_ask is not None else None
    bk.ok = bk.yes_bid is not None or bk.yes_ask is not None
    return bk


# =============================================================================
# CSV logging
# =============================================================================

CSV_FIELDS = ["ts_utc", "event", "call_id", "mode", "slug", "window_start", "tau", "side", "entry_ask",
              "p_model", "p_raw", "implied", "fee", "edge", "qty", "tp", "sl", "hold_plan", "ptb", "spot",
              "settle_price", "outcome", "win", "pnl", "reason", "detail"]


class CsvLog:
    def __init__(self, path: str):
        self.path = path
        if not os.path.exists(path) or os.path.getsize(path) == 0:
            with open(path, "w", newline="", encoding="utf-8") as f:
                csv.DictWriter(f, fieldnames=CSV_FIELDS).writeheader()

    def write(self, **row: Any) -> None:
        row.setdefault("ts_utc", utc_iso())
        out = {k: ("" if row.get(k) is None else row.get(k)) for k in CSV_FIELDS}
        for k, v in out.items():
            if isinstance(v, float):
                out[k] = f"{v:.6g}"
        try:
            with open(self.path, "a", newline="", encoding="utf-8") as f:
                csv.DictWriter(f, fieldnames=CSV_FIELDS).writerow(out)
        except PermissionError:
            log.warning("calls_5m.csv is locked (open in Excel?) - row skipped: %s", row.get("event"))


# =============================================================================
# Window / position state
# =============================================================================

@dataclass
class Position:
    call_id: str
    side: str
    entry: float
    p_model: float
    qty: float
    tp: float
    sl: float
    fee_entry: float = 0.0
    entry_order_id: Optional[str] = None
    tp_order_id: Optional[str] = None
    filled_qty: float = 0.0
    avg_entry: Optional[float] = None
    exit_qty: float = 0.0
    exit_value: float = 0.0
    exit_fees: float = 0.0
    tp_hit: bool = False
    sl_hit: bool = False
    exited: bool = False
    entry_done: bool = False
    placed_at: float = 0.0
    last_advice: str = ""
    live: bool = False
    limit: float = 0.0                 # most a live order may pay


@dataclass
class Window:
    start: int
    end: int
    slug: Optional[str] = None
    ptb: Optional[float] = None
    ptb_source: str = ""
    last_meta: float = 0.0
    book: Book = field(default_factory=Book)
    yes_mid_hist: Deque[Tuple[float, float]] = field(default_factory=lambda: deque(maxlen=30))
    crosses: int = 0
    side_sign: int = 0
    persist: Dict[str, int] = field(default_factory=lambda: {"UP": 0, "DOWN": 0})
    calls: List[Position] = field(default_factory=list)
    skips: Counter = field(default_factory=Counter)
    open_comp: Optional[float] = None      # old rules only
    open_basis: Optional[float] = None
    settle_samples: Dict[int, float] = field(default_factory=dict)
    last_status: float = 0.0
    closed: bool = False
    book_retry_at: float = 0.0
    book_seen: bool = False


# =============================================================================
# Old rules against new rules, side by side on paper
# =============================================================================
# Both rule sets see the same rounds, the same live prices and the same moment. Nothing here places orders.
COMPARE_TEST = "v4 v7"             # a new name starts a new count
COMPARE_PATH = os.path.join(BASE_DIR, "compare_5m.jsonl")
COMPARE_TARGET = 100               # calls each before judging
COMPARE_STAKE = 10.0               # profit is shown at this much per trade
OLD_BASIS_ALPHA = 0.05
OLD_VOL_LOOKBACK_SEC = 600


class OldEngine(PriceEngine):
    """The price, correction and volatility exactly as v4 worked them out, from the same exchange feeds."""

    def __init__(self, src: PriceEngine) -> None:
        super().__init__()
        self.src, self.feeds, self.brti = src, src.feeds, src.brti      # shared, so nothing is fetched twice
        self.off: Dict[str, float] = {}

    def now(self) -> float:
        return self.src.now()

    def oracle_fresh(self) -> bool:
        return self.src.oracle_fresh()

    def leadlag_signal(self) -> float:
        return self.src.leadlag_signal()

    def composite(self) -> Tuple[Optional[float], str, List[str]]:
        now = time.time()
        norm = {n: f.mid - self.off.get(n, 0.0) for n, f in self.feeds.items() if f.healthy(now)}
        if len(norm) < MIN_HEALTHY_FEEDS:
            return None, "feeds", list(norm)
        med = statistics.median(norm.values())
        if (max(norm.values()) - min(norm.values())) / med * 1e4 > DESYNC_BPS:
            if len(norm) >= 3:
                worst = max(norm, key=lambda n: abs(norm[n] - med))
                rest = [v for n, v in norm.items() if n != worst]
                m2 = statistics.median(rest)
                if (max(rest) - min(rest)) / m2 * 1e4 <= DESYNC_BPS and len(rest) >= MIN_HEALTHY_FEEDS:
                    return m2, "ok", [n for n in norm if n != worst]
            return None, "desynced", list(norm)
        return med, "ok", list(norm)

    def sample_second(self, sec: int) -> Optional[float]:
        now = time.time()
        live = {n: f for n, f in self.feeds.items() if f.healthy(now)}
        if len(live) >= MIN_HEALTHY_FEEDS:
            raw = statistics.median(f.mid for f in live.values())
            for n, f in live.items():
                dev = f.mid - raw
                self.off[n] = dev if n not in self.off else self.off[n] + FEED_OFFSET_ALPHA * (dev - self.off[n])
        comp = self.composite()[0]
        if comp is None:
            return None
        self.comp_hist.append((sec, comp))
        if sec - 2 in self.brti:
            past = self.comp_at(sec - 2)
            if past is not None:
                b = self.brti[sec - 2] - past
                self.basis_live = b if self.basis_live is None else self.basis_live + OLD_BASIS_ALPHA * (
                    b - self.basis_live)
        return comp

    def old_basis(self, open_basis: Optional[float]) -> float:
        if self.basis_live is not None and self.oracle_fresh():
            return self.basis_live
        if open_basis is not None:
            return open_basis
        return self.basis_live if self.basis_live is not None else 0.0

    def sigma1(self) -> float:
        h = list(self.comp_hist)[-OLD_VOL_LOOKBACK_SEC:]
        diffs = [b[1] - a[1] for a, b in zip(h, h[1:]) if b[0] - a[0] == 1]
        if len(diffs) < 30:
            return max(SIGMA1_FLOOR_USD, 2.0)
        mad = statistics.median(abs(d) for d in diffs) * 1.4826
        return max(SIGMA1_FLOOR_USD, 0.5 * statistics.pstdev(diffs) + 0.5 * mad)


class Rules:
    """One rule set following the current round: the same checks, in the same order, as the bot itself."""

    def __init__(self, key: str, eng: PriceEngine):
        self.key, self.eng, self.start = key, eng, 0

    def new_round(self, w: "Window") -> None:
        self.start = w.start
        self.persist = {"UP": 0, "DOWN": 0}
        self.crosses = self.side_sign = 0
        self.samples: Dict[int, float] = {}
        self.open_comp: Optional[float] = None
        self.open_basis: Optional[float] = None

    def step(self, bot: "Bot", w: "Window", now: float) -> Optional[Dict[str, Any]]:
        """The call this rule set makes right now, if any."""
        if self.start != w.start:
            self.new_round(w)
        old = isinstance(self.eng, OldEngine)
        tau, comp = w.end - now, self.eng.composite()[0]
        if old:
            if comp is not None and self.open_comp is None and now - w.start < 10:
                self.open_comp = self.eng.comp_at(w.start) or comp
            if self.open_basis is None and w.ptb_source == "official" and self.open_comp is not None:
                self.open_basis = w.ptb - self.open_comp
            basis, ready = self.eng.old_basis(self.open_basis), True
        else:
            basis, src = self.eng.basis()
            ready = src != "none"
        if comp is None:
            return None
        spot = comp + basis
        if tau <= SETTLE_AVG_SEC:
            self.samples.setdefault(int(now), spot)
        if not w.ptb:
            return None
        d = spot - w.ptb
        sign = 1 if d > CROSS_HYSTERESIS_USD else -1 if d < -CROSS_HYSTERESIS_USD else 0
        if sign:
            self.crosses += bool(self.side_sign and sign != self.side_sign)
            self.side_sign = sign
        if not w.book.ok:
            return None
        m = bot.model(w, now, spot, self.eng, self.samples, old)
        best, edge = None, -1.0
        for side in ("UP", "DOWN"):
            ask = w.book.side(side)["ask"]
            p = m["p_up"] if side == "UP" else 1.0 - m["p_up"]
            e = None if ask is None else p - ask - fee_per_contract(ask, TAKER_THETA)
            self.persist[side] = self.persist[side] + 1 if e is not None and e >= MIN_EDGE else 0
            if e is not None and e > edge:
                best, edge = side, e
        if best is None or not ready or not w.slug or w.ptb_source != "official" or bot.pm_paused() \
                or w.book.state not in ("", "MARKET_STATE_OPEN"):
            return None
        s, atr = w.book.side(best), self.eng.atr_1m()
        if not (TAU_MIN <= tau <= TAU_MAX and self.persist[best] >= PERSIST_SECONDS
                and PRICE_MIN <= s["ask"] <= PRICE_MAX and self.crosses < MAX_STRIKE_CROSSES
                and atr is not None and atr >= ATR_FLOOR_USD and abs(d) >= max(DEADZONE_USD, DEADZONE_SD * m["sd"])
                and s["ask_depth"] >= MIN_TOP_DEPTH and s["bid"] is not None
                and s["ask"] - s["bid"] <= MAX_SPREAD + 1e-9):
            return None
        return {"side": best, "entry": s["ask"], "p": round(m["p_up"] if best == "UP" else 1 - m["p_up"], 4)}


class Compare:
    """Runs both rule sets, keeps their calls in compare_5m.jsonl and settles them with Polymarket's official prices."""

    def __init__(self, eng: PriceEngine):
        self.old_eng = OldEngine(eng)
        self.rules = [Rules("old", self.old_eng), Rules("new", eng)]
        self.calls: Dict[str, Dict[str, Any]] = {}
        try:
            with open(COMPARE_PATH, encoding="utf-8") as f:
                for line in f:
                    try:
                        r = json.loads(line)
                        if r.get("test") == COMPARE_TEST:
                            self.calls.setdefault(r["id"], {}).update(r)
                    except (ValueError, KeyError, TypeError):
                        continue
        except OSError:
            pass
        self.calls = {k: c for k, c in self.calls.items() if c.get("entry") and c.get("end")}
        self.checking: List[Dict[str, Any]] = []

    @staticmethod
    def save(row: Dict[str, Any]) -> None:
        try:
            with open(COMPARE_PATH, "a", encoding="utf-8") as f:
                f.write(json.dumps(row) + "\n")
        except OSError as e:
            log.warning("compare_5m.jsonl not written: %s", e)

    def step(self, bot: "Bot", w: "Window") -> None:
        now = self.old_eng.now()
        for c in list(self.checking):            # would a real order, a second later, still have been filled?
            if now - c["t"] >= 1.0 or w.start != c["start"]:
                self.checking.remove(c)
                ask = w.book.side(c["side"])["ask"] if w.book.ok and w.start == c["start"] else None
                c["fill"] = ask if ask is not None and ask <= c["entry"] + 0.03 + 1e-9 else None
                self.save({"test": COMPARE_TEST, "id": c["id"], "fill": c["fill"]})
        if not bot.feed_seen:                    # only on truly live prices
            return
        for r in self.rules:
            got = r.step(bot, w, now)
            cid = f"{r.key}-{w.start}"
            if got and cid not in self.calls:
                c = {"test": COMPARE_TEST, "id": cid, "rule": r.key, "start": w.start, "end": w.end, "t": round(now, 1),
                     "tau": round(w.end - now, 1), "ptb": w.ptb, **got}
                self.calls[cid] = c
                self.checking.append(c)
                self.save(c)

    async def settle(self, bot: "Bot") -> None:
        now = self.old_eng.now()
        for c in self.calls.values():
            if "win" in c or now < c["end"] + 15:
                continue
            px = bot.eng.brti.get(c["end"] - 1)          # the round's last print is its settlement average
            if px is None and not bot.pm_paused():
                resp = await bot.client.get("/v1/asset-prices/history", query={
                    "assets": [ORACLE_ASSET], "from": c["end"] - 5, "to": c["end"] + 5,
                    "bucket": "ASSET_PRICE_BUCKET_1S"})
                for s in (resp or {}).get("series") or []:
                    for k in s.get("candles") or []:
                        if int(to_float(k.get("timestamp")) or 0) == c["end"] - 1:
                            px = to_float(k.get("close"))
                await asyncio.sleep(0.5)
            if px is not None:
                c["win"] = (px >= c["ptb"]) == (c["side"] == "UP")
                self.save({"test": COMPARE_TEST, "id": c["id"], "win": c["win"], "settle": px})

    async def loop(self, bot: "Bot") -> None:
        while not bot.stop.is_set():
            await asyncio.sleep(10)
            try:
                await self.settle(bot)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if is_rate_limit(e):
                    bot.pm_limited("comparison results")
                else:
                    log.info("comparison: %s", short_err(e))

    def summary(self) -> Dict[str, Any]:
        def profit(price: float, win: bool) -> float:
            cost = price + fee_per_contract(price, REAL_FEE_THETA)
            return COMPARE_STAKE / cost - COMPARE_STAKE if win else -COMPARE_STAKE
        out = []
        for key, name in (("old", "Old rules (v4)"), ("new", "New rules (v7)")):
            mine = [c for c in self.calls.values() if c.get("rule") == key]
            done = [c for c in mine if "win" in c]
            filled = [c for c in done if c.get("fill")]
            out.append({"key": key, "name": name, "n": len(done), "open": len(mine) - len(done),
                        "wins": sum(c["win"] for c in done), "losses": sum(not c["win"] for c in done),
                        "expected": round(sum(c["entry"] for c in done), 1),
                        "said": round(sum(c["p"] for c in done), 1),
                        "paper": round(sum(profit(c["entry"], c["win"]) for c in done), 2),
                        "live": round(sum(profit(c["fill"], c["win"]) for c in filled), 2),
                        "missed": len(done) - len(filled)})
        last = sorted(self.calls.values(), key=lambda c: -c["t"])[:12]
        return {"target": COMPARE_TARGET, "stake": COMPARE_STAKE, "rules": out,
                "since": min((c["t"] for c in self.calls.values()), default=None),
                "recent": [{k: c.get(k) for k in ("rule", "t", "side", "entry", "p", "win")} for c in last]}


# =============================================================================
# The bot
# =============================================================================

class Bot:
    def __init__(self, mode: str, auto_yes: bool = False):
        self.mode = mode
        self.auto_yes = auto_yes
        self.eng = PriceEngine()
        self.cal = Calibration(CALIBRATION_PATH)
        self.csv = CsvLog(CSV_PATH)
        self.stop = asyncio.Event()
        self.client = None
        self.win: Optional[Window] = None
        self.slug_mode: Optional[str] = None      # "start" or "end" timestamp in slug
        self.day = datetime.now().date()
        self.day_pnl = 0.0
        self.consec_losses = 0
        self.cooldown_until_window = 0
        self.breaker_tripped = False
        self.short_preview_done = False
        self.pending_settles: List[asyncio.Task] = []
        self.recent: Deque[Dict[str, Any]] = deque(maxlen=60)
        self.ui: Dict[str, Any] = {}
        self.quiet = False                 # True in the desktop app: no status lines in the log
        self.open_browser = True
        self.restart_requested = False
        self.started = time.time()
        self.ui_port: Optional[int] = None
        self.pm_backoff_until = 0.0
        self.pm_backoff = RATE_LIMIT_BACKOFF_SEC
        self.pm_blocks = 0
        self.pm_blocks_day = 0
        self.pm_last_block = 0.0
        self.poll_sec = PM_POLL_SEC
        self.last_search = 0.0
        self.feed: Tuple[Optional[str], Optional[Book], float] = (None, None, 0.0)   # market, book, received
        self.feed_seen = False             # once live prices have come in, never go back to saved copies
        self.live_off = False              # live switched off while a trade is open: no new orders
        self.gh: Dict[str, Any] = {"state": "checking", "remote": None, "ready": None, "err": None,
                                   "checked": 0.0, "sha": None}
        self._restore_day_state()
        self.compare = Compare(self.eng)

    # -- persistence of daily state across restarts ----------------------------
    def _restore_day_state(self) -> None:
        """Rebuild today's realised PnL and loss streak from calls_5m.csv."""
        if not os.path.exists(CSV_PATH):
            return
        today = datetime.now().date()
        try:
            with open(CSV_PATH, "r", encoding="utf-8") as f:
                rows = [r for r in csv.DictReader(f) if r.get("event") == "SETTLE"]
        except Exception:
            return
        for r in rows:
            try:
                ts = datetime.strptime(r["ts_utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            except Exception:
                continue
            win = r.get("win")
            if win in ("1", "0"):
                self.consec_losses = 0 if win == "1" else self.consec_losses + 1
            if ts.astimezone().date() == today and r.get("mode") == self.mode:
                self.day_pnl += to_float(r.get("pnl")) or 0.0
        if self.consec_losses >= MAX_CONSEC_LOSSES:
            self.consec_losses = 0  # cooldown does not survive a restart; streak resets
        if self.mode == "LIVE_TRADE" and self.day_pnl <= DAILY_LOSS_LIMIT:
            self.breaker_tripped = True

    def _roll_day(self) -> None:
        d = datetime.now().date()
        if d != self.day:
            self.day, self.day_pnl, self.breaker_tripped = d, 0.0, False
            self.pm_blocks_day = 0
            out(f"{C_CYAN}New trading day - daily PnL reset.{C_RESET}")

    # -- startup ----------------------------------------------------------------
    async def start(self) -> None:
        from polymarket_us import AsyncPolymarketUS
        key, secret = os.environ.get(ENV_KEY), os.environ.get(ENV_SECRET)
        if self.mode == "LIVE_TRADE":
            if not key or not secret:
                raise SystemExit(f"LIVE_TRADE needs {ENV_KEY} and {ENV_SECRET} environment variables.")
            out(f"{C_RED}{C_BOLD}LIVE_TRADE: real orders, max ${MAX_RISK_PER_TRADE:.2f}/trade, "
                  f"daily stop ${DAILY_LOSS_LIMIT:.2f}.{C_RESET}")
            if not self.auto_yes and sys.stdin is not None and sys.stdin.isatty():
                ans = await asyncio.get_running_loop().run_in_executor(None, input, "Type LIVE to continue: ")
                if ans.strip() != "LIVE":
                    raise SystemExit("Aborted.")
        self.client = AsyncPolymarketUS(key_id=key or None, secret_key=secret or None, timeout=8.0)
        try:                                       # keep connections open: a new one per order costs time
            import httpx
            old, self.client._http = self.client._http, httpx.AsyncClient(
                timeout=8.0, limits=httpx.Limits(max_keepalive_connections=10, keepalive_expiry=60))
            await old.aclose()
        except Exception as e:
            log.info("keep-alive setup skipped: %s", short_err(e))
        out(f"{C_BOLD}{APP_NAME} {VERSION}{C_RESET}  mode={self.mode}  calibration={self.cal.source}  "
              f"log={os.path.basename(CSV_PATH)}  day PnL={self.day_pnl:+.2f}")
        if self.breaker_tripped:
            out(f"{C_RED}Daily loss limit already hit today - calls shown, no orders.{C_RESET}")

    async def warm_loop(self) -> None:
        """While live and calls are possible, use the order connection now and then so it is open when needed."""
        while not self.stop.is_set():
            w = self.win
            left = w.end - self.eng.now() if w else 0
            if self.mode == "LIVE_TRADE" and not self.live_off and not self.pm_paused() \
                    and TAU_MIN < left < TAU_MAX + WARM_EVERY_SEC and w.slug and not w.calls:
                try:
                    await self.client.account.balances()
                except Exception as e:
                    if is_rate_limit(e):
                        self.pm_limited("keep-alive")
                    else:
                        log.info("keep-alive: %s", short_err(e))
                await asyncio.sleep(WARM_EVERY_SEC)
            else:
                await asyncio.sleep(1)

    async def run(self) -> None:
        await self.start()
        tasks = [asyncio.create_task(run_ws(n, u, s, h, self.eng, self.stop), name=n)
                 for n, u, s, h in feed_specs()]
        tasks += [asyncio.create_task(self.sampler(), name="sampler"),
                  asyncio.create_task(self.oracle_loop(), name="oracle"),
                  asyncio.create_task(self.market_loop(), name="market"),
                  asyncio.create_task(self.warm_loop(), name="warm"),
                  asyncio.create_task(self.compare.loop(self), name="compare"),
                  asyncio.create_task(self.gh_loop(), name="updater")]
        server = await self.start_ui()
        stopper = asyncio.create_task(self.stop.wait(), name="stopper")
        try:
            done, _ = await asyncio.wait(tasks + [stopper], return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                if t is not stopper and not t.cancelled() and t.exception():
                    raise t.exception()
        finally:
            stopper.cancel()
            if server is not None:
                server.close()
            try:
                os.remove(PORT_FILE)
            except OSError:
                pass
            self.stop.set()
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.shutdown()

    async def shutdown(self) -> None:
        if self.mode == "LIVE_TRADE" and self.client and self.win and self.win.slug:
            try:
                await self.client.orders.cancel_all({"slugs": [self.win.slug]})
                out("Open orders for the current market cancelled.")
            except Exception as e:
                log.warning("cancel_all on exit failed: %s", e)
        for t in self.pending_settles:
            t.cancel()
        if self.client:
            try:
                await self.client.close()
            except Exception:
                pass

    # -- BRTI oracle --------------------------------------------------------------
    async def oracle_loop(self) -> None:
        backoff = ORACLE_POLL_SEC
        while not self.stop.is_set():
            if self.pm_paused():
                await asyncio.sleep(1.0)
                continue
            try:
                now = int(time.time())
                resp = await self.client.get("/v1/asset-prices/history", query={
                    "assets": [ORACLE_ASSET], "from": now - 120, "to": 0, "bucket": "ASSET_PRICE_BUCKET_1S"})
                series = (resp or {}).get("series") or []
                for s in series:
                    for c in s.get("candles") or []:
                        ts, close = int(to_float(c.get("timestamp")) or 0), to_float(c.get("close"))
                        if ts and close and (to_float(c.get("tickCount")) or 1) > 0:
                            self.eng.brti[ts] = close
                            if ts > self.eng.brti_last_sec:
                                self.eng.brti_last_sec, self.eng.brti_last_rx = ts, time.time()
                cutoff = now - 1800
                for k in [k for k in self.eng.brti if k < cutoff]:
                    del self.eng.brti[k]
                backoff = ORACLE_POLL_SEC
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if is_rate_limit(e):
                    self.pm_limited("BRTI prices")
                    backoff = ORACLE_POLL_SEC
                else:
                    log.info("BRTI poll failed: %s", short_err(e))
                    backoff = min(15.0, backoff * 2)
            await asyncio.sleep(backoff)

    # -- per-second sampler ------------------------------------------------------
    async def sampler(self) -> None:
        last_warn = 0.0
        while not self.stop.is_set():
            await asyncio.sleep(1.0 - (time.time() % 1.0) + 0.005)
            sec = int(time.time())
            self.eng.sample_second(sec)
            try:
                self.compare.old_eng.sample_second(sec)
            except Exception as e:                       # the comparison must never get in the bot's way
                log.debug("comparison sample: %s", e)
            if abs(self.eng.clock_offset) > CLOCK_SYNC_WARN_SEC and time.time() - last_warn > 600:
                last_warn = time.time()
                log.warning("PC clock is %.2fs off exchange time (compensating). Sync Windows time: "
                            "Settings > Time & language > Sync now.", -self.eng.clock_offset)

    # -- Polymarket request budget ----------------------------------------------------
    def pm_paused(self) -> bool:
        return time.time() < self.pm_backoff_until

    def pm_ok(self) -> None:
        """A request went through: ease the backoff and, after 10 quiet minutes, speed polling back up."""
        self.pm_backoff = RATE_LIMIT_BACKOFF_SEC
        if self.poll_sec > PM_POLL_SEC and time.time() - self.pm_last_block > 600:
            self.poll_sec = max(PM_POLL_SEC, round(self.poll_sec - 0.25, 2))
            self.pm_last_block = time.time() - 300   # next step down in 5 more quiet minutes
            log.info("poll interval eased to %.2fs", self.poll_sec)

    def pm_limited(self, where: str) -> None:
        now = time.time()
        if now < self.pm_backoff_until:
            return
        self.pm_blocks += 1
        self.pm_blocks_day += 1
        self.pm_backoff_until = now + self.pm_backoff
        self.poll_sec = min(PM_POLL_MAX_SEC, round(self.poll_sec + 0.25, 2))
        self.pm_last_block = now
        log.info("rate limited (%s): pausing Polymarket requests %.0fs, poll every %.2fs",
                 where, self.pm_backoff, self.poll_sec)
        self.pm_backoff = min(120.0, self.pm_backoff * 2)

    # -- market discovery ----------------------------------------------------------
    def slug_for(self, ts: int) -> str:
        dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        return f"{SLUG_PREFIX}-{dt:%Y-%m-%d-%H%M}z"

    async def find_market(self, w: Window) -> Optional[dict]:
        from polymarket_us.errors import NotFoundError
        order = ["start", "end"] if self.slug_mode != "end" else ["end", "start"]
        for m in order:
            slug = self.slug_for(w.start if m == "start" else w.end)
            try:
                resp = await self.client.markets.retrieve_by_slug(slug)
                if resp:
                    self.slug_mode, w.slug = m, slug
                    return resp
            except NotFoundError:
                continue
            except Exception as e:
                if is_rate_limit(e):
                    self.pm_limited("market lookup")
                    return None
                log.info("retrieve_by_slug(%s): %s", slug, short_err(e))
        # Fallback: search active markets and match on the interval (not more than every 30s).
        if time.time() - self.last_search < MARKET_SEARCH_SEC:
            return None
        self.last_search = time.time()
        try:
            resp = await self.client.markets.list({"active": True, "closed": False, "limit": 200})
            for mk in (resp or {}).get("markets") or []:
                slug = str(mk.get("slug") or "")
                if SLUG_SEARCH_TOKEN not in slug:
                    continue
                ist = to_float(deep_find(mk, ("interval_start", "intervalStart")))
                if ist and int(ist) == w.start:
                    w.slug = slug
                    return {"market": mk}
                if slug in (self.slug_for(w.start), self.slug_for(w.end)):
                    w.slug = slug
                    return {"market": mk}
        except Exception as e:
            if is_rate_limit(e):
                self.pm_limited("market search")
            else:
                log.info("markets.list fallback failed: %s", short_err(e))
        return None

    def apply_meta(self, w: Window, resp: dict) -> None:
        ist = to_float(deep_find(resp, ("interval_start", "intervalStart")))
        iend = to_float(deep_find(resp, ("interval_end", "intervalEnd")))
        if ist and iend and 0 < iend - ist <= 3600:
            w.start, w.end = int(ist), int(iend)
        ptb = to_float(deep_find(resp, ("priceToBeat", "price_to_beat")))
        if ptb:
            if w.ptb_source != "official":
                log.info("%s official PTB %.2f", w.slug, ptb)
            w.ptb, w.ptb_source = ptb, "official"
        elif w.ptb_source != "official":
            pend = to_float(deep_find(resp, ("pendingPriceToBeat", "pending_price_to_beat")))
            if w.start - 1 in self.eng.brti:
                w.ptb, w.ptb_source = self.eng.brti[w.start - 1], "brti@open"
            elif pend:
                w.ptb, w.ptb_source = pend, "pending"
        w.last_meta = time.time()

    # -- main market loop ------------------------------------------------------------
    async def market_loop(self) -> None:
        from polymarket_us.errors import NotFoundError
        while not self.stop.is_set():
            loop_t0 = time.time()
            self._roll_day()
            now = self.eng.now()
            wstart = int(now // WINDOW_SEC * WINDOW_SEC)
            if self.win is None or wstart >= self.win.end:
                if self.win is not None:
                    self.close_window(self.win)
                self.win = Window(start=wstart, end=wstart + WINDOW_SEC)
                out(f"\n{C_CYAN}=== New window {utc_iso(wstart)} -> {utc_iso(wstart + WINDOW_SEC)} ==={C_RESET}")
            w = self.win
            if self.live_off and not self.has_open_trade() and not self.restart_requested:
                self.request_restart("live trading switched off")
            use_feed = self.feed_seen or self.mode == "LIVE_TRADE"
            if self.pm_paused():
                w.book = Book()
            else:
                try:
                    if w.slug is None:
                        resp = await self.find_market(w)
                        if resp:
                            self.apply_meta(w, resp)
                            self.pm_ok()
                            out(f"Market: {w.slug}")
                    elif w.ptb_source != "official" and time.time() - w.last_meta >= PTB_REFRESH_SEC:
                        w.last_meta = time.time()
                        resp = await self.client.markets.retrieve_by_slug(w.slug)
                        self.apply_meta(w, resp)
                        self.pm_ok()
                except NotFoundError:
                    w.last_meta = time.time()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    if is_rate_limit(e):
                        self.pm_limited("market info")
                    else:
                        log.info("market info error: %s", short_err(e))
                if w.slug and not use_feed and not self.pm_paused() and time.time() >= w.book_retry_at:
                    try:
                        w.book = parse_book(await self.client.markets.book(w.slug))
                        self.pm_ok()
                        if not w.book_seen:
                            w.book_seen = True
                            log.info("%s order book open (%.0fs after window start)", w.slug,
                                     self.eng.now() - w.start)
                        ym = w.book.yes_mid()
                        if ym is not None:
                            w.yes_mid_hist.append((time.time(), ym))
                    except NotFoundError:
                        # Polymarket doesn't serve a new market's book for the first ~90s. Keep the market,
                        # just look again in a few seconds instead of searching for it all over again.
                        w.book = Book()
                        w.book_retry_at = time.time() + BOOK_RETRY_SEC
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        w.book = Book()
                        if is_rate_limit(e):
                            self.pm_limited("order book")
                        else:
                            log.info("order book error: %s", short_err(e))
            if use_feed:
                w.book = self.feed_book(w.slug) or Book()
                if w.book.ok:
                    w.book_seen = True
                    ym = w.book.yes_mid()
                    if ym is not None:
                        w.yes_mid_hist.append((time.time(), ym))
            try:
                await self.evaluate(w)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.exception("evaluate() error: %s", e)
            try:
                self.compare.step(self, w)
            except Exception as e:
                log.info("comparison: %s", short_err(e))
            await asyncio.sleep(max(0.05, self.poll_sec - (time.time() - loop_t0)))

    # -- model -----------------------------------------------------------------------
    def settle_distribution(self, w: Window, now: float, spot: float, sigma1: float,
                            samples: Optional[Dict[int, float]] = None, old: bool = False) -> Tuple[float, float]:
        """Mean and stdev of the 60-second BRTI average given what is known now."""
        vals, ds = [], []
        now_sec = int(now)
        for s in range(w.end - SETTLE_AVG_SEC, w.end):
            if s < now_sec:
                v = (w.settle_samples if samples is None else samples).get(s)
                if old:                              # v4 read the official averages here (comparison only)
                    v = self.eng.brti.get(s, v)
                # not the official feed: its prints are averages already
                vals.append(v if v is not None else spot)
            else:
                vals.append(spot)
                ds.append(max(0.25, s - now))
        mean = sum(vals) / SETTLE_AVG_SEC
        sd = sigma1 * math.sqrt(sum_pairwise_min(ds)) / SETTLE_AVG_SEC if ds else 0.0
        return mean, max(SD_FLOOR_USD, sd)

    def model(self, w: Window, now: float, spot: float, eng: Optional[PriceEngine] = None,
              samples: Optional[Dict[int, float]] = None, old: bool = False) -> Dict[str, Any]:
        eng = eng or self.eng
        sigma1 = eng.sigma1()
        mean, sd = self.settle_distribution(w, now, spot, sigma1, samples, old)
        z = (mean - w.ptb) / sd
        p_dist = tail_cdf(z)
        mom = eng.momentum_z(sigma1)
        flow = eng.taker_flow()
        ll = eng.leadlag_signal()
        # lead-lag counts fully only while Polymarket has not repriced in that direction
        if ll and len(w.yes_mid_hist) >= 3:
            moved = w.yes_mid_hist[-1][1] - w.yes_mid_hist[-3][1]
            if (ll > 0 and moved >= PRICE_TICK) or (ll < 0 and moved <= -PRICE_TICK):
                ll *= 0.5
        book_imb = w.book.imbalance() if w.book.ok else 0.0
        shift = clamp(W_MOMENTUM * mom + W_FLOW * flow + W_LEADLAG * ll + W_BOOK * book_imb,
                      -MAX_FEATURE_LOGIT, MAX_FEATURE_LOGIT)
        p_raw = sigmoid(logit(p_dist) + shift)
        p_up = self.cal.apply(p_raw)
        # stdev of the settlement average as it will look at T-60 (for the hold rule)
        sd60 = max(SD_FLOOR_USD, sigma1 * math.sqrt(sum_pairwise_min([i + 1 for i in range(60)])) / 60)
        return {"sigma1": sigma1, "mean": mean, "sd": sd, "z": z, "p_dist": p_dist, "mom": mom,
                "flow": flow, "ll": ll, "book_imb": book_imb, "shift": shift, "p_raw": p_raw,
                "p_up": p_up, "sd60": sd60}

    # -- evaluation ----------------------------------------------------------------------
    async def evaluate(self, w: Window) -> None:
        now = self.eng.now()
        tau = w.end - now
        old = RULES == "old"
        eng = self.compare.old_eng if old else self.eng
        comp, status, used = eng.composite()
        if old:
            if comp is not None and w.open_comp is None and now - w.start < 10:
                w.open_comp = eng.comp_at(w.start) or comp
            if w.open_basis is None and w.ptb_source == "official" and w.open_comp is not None:
                w.open_basis = w.ptb - w.open_comp
            basis, basis_src = eng.old_basis(w.open_basis), "v4"
        else:
            basis, basis_src = eng.basis()
        spot = comp + basis if comp is not None else None
        if spot is not None and tau <= SETTLE_AVG_SEC:
            w.settle_samples.setdefault(int(now), spot)

        # strike crosses with hysteresis
        if spot is not None and w.ptb:
            d = spot - w.ptb
            sign = 1 if d > CROSS_HYSTERESIS_USD else -1 if d < -CROSS_HYSTERESIS_USD else 0
            if sign:
                if w.side_sign and sign != w.side_sign:
                    w.crosses += 1
                w.side_sign = sign

        # monitor open positions every loop
        for pos in w.calls:
            await self.monitor_position(w, pos, tau, spot)

        reasons: List[str] = []
        m: Optional[Dict[str, Any]] = None
        side_info: Dict[str, Any] = {}
        best_side, best_edge = None, -1.0

        if comp is None:
            reasons.append(f"feeds: {status}")
        elif basis_src == "none":
            reasons.append("feeds: lining up with Polymarket's official price")
        if self.pm_paused():
            reasons.append(f"Polymarket rate limit - paused {self.pm_backoff_until - time.time():.0f}s")
        elif not w.slug:
            reasons.append("no market")
        if w.ptb is None:
            reasons.append("no price to beat")
        elif REQUIRE_OFFICIAL_PTB and w.ptb_source != "official":
            reasons.append(f"PTB not official yet ({w.ptb_source})")
        if not w.book.ok and (self.feed_seen or self.mode == "LIVE_TRADE"):
            reasons.append("waiting for live prices")
        elif not w.book.ok:
            reasons.append("order book not open yet" if w.slug and not w.book_seen else "no order book")
        elif w.book.state and w.book.state != "MARKET_STATE_OPEN":
            reasons.append(f"market {w.book.state}")

        if spot is not None and w.ptb is not None:
            m = self.model(w, now, spot, eng, w.settle_samples, old)
            if w.book.ok:
                for side in ("UP", "DOWN"):
                    s = w.book.side(side)
                    p_side = m["p_up"] if side == "UP" else 1.0 - m["p_up"]
                    ask = s["ask"]
                    if ask is None:
                        s.update(p=p_side, implied=None, fee=None, edge=None)
                    else:
                        fee = fee_per_contract(ask, TAKER_THETA)
                        s.update(p=p_side, implied=ask + fee, fee=fee, edge=p_side - (ask + fee))
                    side_info[side] = s
                    if s["edge"] is not None and s["edge"] >= MIN_EDGE:
                        w.persist[side] += 1
                    else:
                        w.persist[side] = 0
                    if s["edge"] is not None and s["edge"] > best_edge:
                        best_side, best_edge = side, s["edge"]

        if not reasons and m is not None and best_side is not None:
            s = side_info[best_side]
            if tau > TAU_MAX:
                reasons.append("too early (tau > 150s)")
            if tau < TAU_MIN:
                reasons.append("too late (tau < 20s)")
            if best_edge < MIN_EDGE:
                reasons.append(f"edge {best_edge * 100:+.1f}pp < {MIN_EDGE * 100:.0f}pp")
            elif w.persist[best_side] < PERSIST_SECONDS:
                reasons.append(f"edge persisting {w.persist[best_side]}/{PERSIST_SECONDS}s")
            if not (PRICE_MIN <= s["ask"] <= PRICE_MAX):
                reasons.append(f"ask {s['ask']:.2f} outside {PRICE_MIN:.2f}-{PRICE_MAX:.2f}")
            if w.crosses >= MAX_STRIKE_CROSSES:
                reasons.append(f"chop: {w.crosses} strike crosses")
            atr = eng.atr_1m()
            if atr is None or atr < ATR_FLOOR_USD:
                reasons.append(f"ATR {atr or 0:.0f} < floor {ATR_FLOOR_USD:.0f}")
            dist = abs(spot - w.ptb)
            if dist < max(DEADZONE_USD, DEADZONE_SD * m["sd"]):
                reasons.append(f"dead-zone ({dist:.0f}$ from strike)")
            if s["ask_depth"] < MIN_TOP_DEPTH:
                reasons.append(f"thin book ({s['ask_depth']:.0f} < {MIN_TOP_DEPTH})")
            if s["bid"] is None or s["ask"] - s["bid"] > MAX_SPREAD + 1e-9:
                reasons.append("spread > 4c" if s["bid"] is not None else "no bid")
            if self.consec_losses >= MAX_CONSEC_LOSSES or w.start < self.cooldown_until_window:
                reasons.append("loss-streak cooldown")
            if len(w.calls) >= MAX_CALLS_PER_WINDOW:
                reasons.append("already called this window")
        elif not reasons:
            reasons.append("no priced side")

        if reasons:
            w.skips[re.sub(r"[-+]?\d+(?:\.\d+)?", "#", reasons[0])] += 1
            if LOG_EVERY_SKIP:
                self.csv.write(event="SKIP", mode=self.mode, slug=w.slug, window_start=utc_iso(w.start),
                               tau=round(tau, 1), reason=reasons[0])
        else:
            await self.fire_call(w, best_side, side_info[best_side], m, tau, spot)

        if old:                                          # the screen always shows the accurate price
            c2, b2 = self.eng.composite()[0], self.eng.basis()
            if c2 is not None and b2[1] != "none":
                comp, spot, basis, basis_src = c2, c2 + b2[0], b2[0], b2[1]
        self.publish(w, tau, comp, spot, basis, basis_src, status, used, m, side_info, reasons)
        if time.time() - w.last_status >= STATUS_EVERY_SEC:
            w.last_status = time.time()
            if not self.quiet:
                self.print_status(w, tau, spot, m, side_info, reasons, used, basis_src)

    def print_status(self, w: Window, tau: float, spot: Optional[float], m: Optional[dict],
                     si: Dict[str, Any], reasons: List[str], used: List[str], basis_src: str) -> None:
        parts = [f"{C_DIM}{datetime.now():%H:%M:%S}{C_RESET}", f"T-{fmt_tau(tau)}"]
        parts.append(f"spot {spot:,.2f}" if spot else "spot --")
        if w.ptb:
            parts.append(f"PTB {w.ptb:,.2f}{'' if w.ptb_source == 'official' else '*'}")
        if spot and w.ptb:
            parts.append(f"d {spot - w.ptb:+.1f}")
        if m:
            parts.append(f"Pup {m['p_up'] * 100:.0f}%")
        for side in ("UP", "DOWN"):
            s = si.get(side)
            if s and s.get("ask") is not None:
                e = s.get("edge")
                parts.append(f"{side} {s['ask']:.2f}" + (f" ({e * 100:+.0f})" if e is not None else ""))
        parts.append(f"feeds {len(used)} basis:{basis_src}")
        if reasons:
            parts.append(f"{C_DIM}{reasons[0]}{C_RESET}")
        print("  ".join(parts))

    # =========================================================================
    # Dashboard state
    # =========================================================================
    def _recent_update(self, call_id: str, **kw: Any) -> None:
        for r in self.recent:
            if r["id"] == call_id:
                r.update(kw)
                return

    def has_open_trade(self) -> bool:
        """True while a live order, position or its settlement is pending, so a restart never loses one."""
        if any(getattr(t, "has_live", False) and not t.done() for t in self.pending_settles):
            return True
        w = self.win
        if not w:
            return False
        for pos in w.calls:
            if pos.live and (not pos.entry_done or (pos.filled_qty > pos.exit_qty and not w.closed)):
                return True
        return False

    def publish(self, w: Window, tau: float, comp: Optional[float], spot: Optional[float], basis: float,
                basis_src: str, status: str, used: List[str], m: Optional[dict], si: Dict[str, Any],
                reasons: List[str]) -> None:
        now = time.time()
        sides: Dict[str, Any] = {}
        best_edge, best_side = -1.0, None
        for side, s in si.items():
            sides[side] = {k: (round(v, 4) if isinstance(v, float) else v) for k, v in s.items()
                           if k in ("ask", "bid", "implied", "fee", "edge", "p", "ask_depth", "bid_depth")}
            sides[side]["persist"] = w.persist.get(side, 0)
            if s.get("edge") is not None and s["edge"] > best_edge:
                best_edge, best_side = s["edge"], side
        first = reasons[0] if reasons else ""
        if w.calls:
            verdict = f"CALLED {w.calls[-1].side}"
        elif first.startswith(("feeds", "no market", "no order book", "order book not open", "no price", "PTB not",
                               "Polymarket rate limit")):
            verdict = "WAITING FOR DATA"
        elif first.startswith(("chop", "dead-zone", "ATR", "loss-streak")):
            verdict = "NO TRADE"
        elif best_side and best_edge >= MIN_EDGE:
            verdict = f"WATCHING {best_side}"
        else:
            verdict = "WAIT"
        self.ui = {
            "window": {"slug": w.slug, "start": w.start, "end": w.end, "tau": round(tau, 1), "ptb": w.ptb,
                       "ptb_source": w.ptb_source, "crosses": w.crosses},
            "composite": round(comp, 2) if comp else None, "spot": round(spot, 2) if spot else None,
            "basis": round(basis, 2), "basis_src": basis_src, "feed_status": status,
            "feeds": [{"name": f.name, "healthy": f.healthy(now), "mid": round(f.mid, 2) if f.mid else None,
                       "age": round(now - f.last_msg, 1) if f.last_msg else None, "used": f.name in used}
                      for f in self.eng.feeds.values()],
            "brti_age": round(now - self.eng.brti_last_rx, 1) if self.eng.brti_last_rx else None,
            "model": None if not m else {k: round(m[k], 4) for k in
                                         ("p_up", "p_raw", "p_dist", "sd", "sigma1", "mom", "flow", "ll",
                                          "book_imb", "z", "sd60")},
            "sides": sides, "reason": first, "verdict": verdict,
            "atr": round(self.eng.atr_1m() or 0, 1),
            "updated": now,
        }

    def state(self) -> Dict[str, Any]:
        rec = list(self.recent)
        done = [r for r in rec if r.get("win") is not None]
        return {
            "app": APP_NAME, "version": VERSION, "mode": self.mode, "started": self.started, "now": time.time(),
            "clock_offset": round(self.eng.clock_offset, 2),
            "update": {k: self.gh[k] for k in ("state", "remote", "ready", "err", "checked")},
            "open_trade": self.has_open_trade(),
            "day_pnl": round(self.day_pnl, 2), "breaker": self.breaker_tripped,
            "consec_losses": self.consec_losses,
            "pm": {"blocks_today": self.pm_blocks_day, "paused_for": max(0.0, round(self.pm_backoff_until - time.time())),
                   "poll_sec": self.poll_sec},
            "cooldown": self.win is not None and self.win.start < self.cooldown_until_window,
            "session": {"wins": sum(1 for r in done if r["win"]), "losses": sum(1 for r in done if not r["win"]),
                        "pnl": round(sum(r.get("pnl") or 0 for r in done if "not executed" not in r["status"]), 2)},
            "settings": {"RULES": RULES, "MIN_EDGE": MIN_EDGE, "TAU_MAX": TAU_MAX, "TAU_MIN": TAU_MIN, "PRICE_MIN": PRICE_MIN,
                         "PRICE_MAX": PRICE_MAX, "MAX_RISK_PER_TRADE": MAX_RISK_PER_TRADE,
                         "DAILY_LOSS_LIMIT": DAILY_LOSS_LIMIT, "PERSIST_SECONDS": PERSIST_SECONDS, "LIVE_SLIP": LIVE_SLIP},
            "feed": self.feed_book(self.win.slug if self.win else None) is not None, "live_off": self.live_off,
            "live": self.ui, "compare": self.compare.summary(), "calls": rec[:25], "events": list(EVENTS)[-80:],
        }

    # =========================================================================
    # Local web dashboard (http://localhost:8791)
    # =========================================================================
    async def start_ui(self) -> Optional[asyncio.AbstractServer]:
        for _ in range(30):     # after a restart the old copy may still hold the port for a moment
            for port in (UI_PORT, UI_PORT + 1, UI_PORT + 2):
                try:
                    server = await asyncio.start_server(self.handle_http, UI_HOST, port)
                except OSError:
                    continue
                self.ui_port = port
                with open(PORT_FILE, "w") as f:
                    f.write(str(port))
                url = f"http://localhost:{port}"
                out(f"Dashboard: {url}", kind="info")
                if self.open_browser and not os.environ.get("POLY5M_RESTARTED"):
                    try:
                        webbrowser.open(url)
                    except Exception:
                        pass
                return server
            await asyncio.sleep(0.5)
        log.warning("Dashboard could not start: ports %d-%d are busy", UI_PORT, UI_PORT + 2)
        return None

    async def handle_http(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5)
            lines = head.decode("latin-1").split("\r\n")
            method, path = lines[0].split(" ")[:2]
            headers = {}
            for ln in lines[1:]:
                if ":" in ln:
                    k, v = ln.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            body = b""
            n = int(headers.get("content-length", "0") or 0)
            if 0 < n < 65536:
                body = await asyncio.wait_for(reader.readexactly(n), timeout=5)
            path = path.split("?")[0]
            code, ctype, payload = 200, "application/json", None
            if method == "GET" and path in ("/", "/index.html"):
                ctype, payload = "text/html; charset=utf-8", DASHBOARD_HTML.encode("utf-8")
            elif path == "/api/state":
                payload = self.state()
            elif path == "/favicon.ico":
                ctype, payload = "image/svg+xml", FAVICON_SVG.encode("utf-8")
            elif method == "POST" and not re.match(r"https?://(127\.0\.0\.1|localhost)(:\d+)?$",
                                                   headers.get("origin", "http://localhost")):
                code, payload = 403, {"ok": False, "msg": "Requests from other websites are refused."}
            elif path == "/api/stake" and method == "POST":
                payload = self.set_stake(json.loads(body or b"{}"))
            elif path == "/api/book" and method == "POST":
                payload = self.set_feed(json.loads(body or b"{}"))
            elif path == "/api/debug":
                payload = {"ok": True, "app": APP_NAME, "version": VERSION}
            elif path == "/api/update" and method == "POST":
                payload = await self.install_update()
            elif path == "/api/check" and method == "POST":
                payload = await self.check_github(force=True)
            elif path == "/api/mode" and method == "POST":
                payload = self.set_mode(json.loads(body or b"{}"))
            elif path == "/api/restart" and method == "POST":
                self.request_restart("restart requested from the dashboard")
                payload = {"ok": True, "msg": "Restarting..."}
            elif path == "/api/quit":
                self.stop.set()
                payload = {"ok": True, "msg": "Stopping."}
            else:
                code, payload = 404, {"error": "not found"}
            data = payload if isinstance(payload, bytes) else json.dumps(payload, default=str).encode("utf-8")
            hdr = (f"HTTP/1.1 {code} {'OK' if code == 200 else 'Not Found'}\r\nContent-Type: {ctype}\r\n"
                   f"Content-Length: {len(data)}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n")
            writer.write(hdr.encode("latin-1") + data)
            await writer.drain()
        except Exception as e:
            log.debug("http error: %s", e)
        finally:
            try:
                writer.close()
            except Exception:
                pass

    def set_mode(self, req: Dict[str, Any]) -> Dict[str, Any]:
        mode = str(req.get("mode", "")).upper()
        if mode not in ("CALL_ONLY", "LIVE_TRADE"):
            return {"ok": False, "msg": "Unknown mode."}
        if mode == "LIVE_TRADE":
            if str(req.get("confirm", "")) != "LIVE":
                return {"ok": False, "msg": "Type LIVE to confirm live trading."}
            if not os.environ.get(ENV_KEY) or not os.environ.get(ENV_SECRET):
                return {"ok": False, "msg": f"Set {ENV_KEY} and {ENV_SECRET} first (see README), then reopen the app."}
        if self.live_off:
            if mode == "CALL_ONLY":
                return {"ok": True, "msg": "Live trading is off. The open trade finishes first."}
            return {"ok": False, "msg": "Live trading is just switching off. Try again after the open trade settles."}
        if mode == self.mode:
            return {"ok": True, "msg": f"Already in {mode}."}
        if self.has_open_trade():                    # switching off must always work, right away
            self.live_off = True
            save_setting("MODE", mode)
            out(f"{C_CYAN}Live trading off: no new orders. The open trade finishes first.{C_RESET}")
            return {"ok": True, "msg": "Live trading is off. No new orders; the open trade finishes on its own."}
        save_setting("MODE", mode)
        self.request_restart(f"switching to {mode}")
        return {"ok": True, "msg": f"Switching to {mode}, restarting..."}

    def set_feed(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """Live order book from the app: market, bids and asks as [price, contracts], and its age in seconds."""
        slug, age = req.get("slug"), to_float(req.get("age"))
        if not isinstance(slug, str) or age is None or not 0 <= age < 3600:
            return {"ok": False, "msg": "bad price update"}
        bk = parse_book({"bids": req.get("bids"), "asks": req.get("asks"), "state": req.get("state")})
        bk.ts = time.time() - age
        self.feed = (slug, bk, time.time())
        if not self.feed_seen:
            self.feed_seen = True
            out(f"{C_CYAN}Live prices connected.{C_RESET}")
        return {"ok": True}

    def feed_book(self, slug: Optional[str]) -> Optional[Book]:
        """The live order book for this market, or None if it isn't truly live right now."""
        f_slug, bk, got = self.feed
        now = time.time()
        if bk is None or slug is None or f_slug != slug or now - got > FEED_MAX_SILENCE_SEC \
                or now - bk.ts > FEED_MAX_AGE_SEC or not bk.ok:
            return None
        return bk

    def set_stake(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """Amount per trade and daily loss stop, sent by the Poly AI app so live matches paper."""
        global MAX_RISK_PER_TRADE, DAILY_LOSS_LIMIT, LIVE_SLIP
        stake, loss = to_float(req.get("stake")), to_float(req.get("daily_loss"))
        slip = LIVE_SLIP if req.get("slip") is None else to_float(req.get("slip"))
        if slip is None or not 0 <= slip <= 0.0501:
            return {"ok": False, "msg": "The extra a live order may pay must be 0 to 5 cents."}
        if stake is None or loss is None or not 1 <= stake <= 100_000 or not 1 <= loss <= 1_000_000:
            return {"ok": False, "msg": "Amount or daily loss stop is out of range."}
        raises = stake > MAX_RISK_PER_TRADE or -loss < DAILY_LOSS_LIMIT or slip > LIVE_SLIP + 1e-9
        if self.mode == "LIVE_TRADE" and raises and req.get("confirm") != "LIVE":
            return {"ok": False, "msg": "Live trading is on: raising the amount needs a confirmation."}
        save_setting("MAX_RISK_PER_TRADE", stake)
        save_setting("DAILY_LOSS_LIMIT", -loss)
        save_setting("LIVE_SLIP", round(slip, 2))
        MAX_RISK_PER_TRADE, DAILY_LOSS_LIMIT, LIVE_SLIP = stake, -loss, round(slip, 2)
        out(f"{C_CYAN}Trade amount ${stake:,.2f}, daily loss stop ${loss:,.2f}, "
            f"live may pay up to {slip * 100:.0f}c over the call price.{C_RESET}")
        return {"ok": True, "msg": f"5M amount set to ${stake:,.2f} per trade."}

    def request_restart(self, why: str) -> None:
        out(f"{C_CYAN}Restarting: {why}{C_RESET}")
        self.restart_requested = True
        asyncio.get_running_loop().call_later(0.8, self.stop.set)   # let the HTTP reply go out first

    # =========================================================================
    # GitHub updates
    # =========================================================================
    async def gh_loop(self) -> None:
        await asyncio.sleep(3)
        while not self.stop.is_set():
            await self.check_github()
            await asyncio.sleep(GH_CHECK_SEC)

    async def check_github(self, force: bool = False) -> Dict[str, Any]:
        try:
            sha = await asyncio.to_thread(gh_head_sha)
            if force or sha != self.gh["sha"]:
                v = (await asyncio.to_thread(gh_raw, sha, "version.txt")).decode("utf-8", "ignore").strip()
                self.gh.update(remote=v, sha=sha)
                if v.startswith("v") and vnum(v) > vnum(VERSION):
                    if self.gh.get("ready") != v or not os.path.exists(DOWNLOAD_FILE):
                        await asyncio.to_thread(gh_download, sha, v)
                        self.gh["ready"] = v
                        out(f"{C_CYAN}Update {v} downloaded - click Update on the dashboard to install.{C_RESET}")
                    self.gh["state"] = "update ready"
                else:
                    self.gh.update(ready=None, state="up to date")
            self.gh.update(checked=time.time(), err=None)
        except Exception as e:
            self.gh.update(checked=time.time(), err=str(e)[:160],
                           state="can't reach GitHub" if isinstance(e, OSError) else "update check failed")
            log.info("update check: %s", e)
        return {"ok": self.gh["err"] is None, **{k: self.gh[k] for k in ("state", "remote", "ready", "err")}}

    async def install_update(self) -> Dict[str, Any]:
        if not self.gh.get("ready") or not os.path.exists(DOWNLOAD_FILE):
            await self.check_github(force=True)
        v = self.gh.get("ready")
        if not v:
            return {"ok": False, "msg": self.gh.get("err") or f"You're up to date ({VERSION})."}
        if self.has_open_trade():
            return {"ok": False, "msg": "A live trade is open - update after it settles."}
        try:
            check_bot_file(DOWNLOAD_FILE, v)
            shutil.copy2(BOT_FILE, PREVIOUS_FILE)
            os.replace(DOWNLOAD_FILE, BOT_FILE)
        except Exception as e:
            return {"ok": False, "msg": f"Install failed: {e}"}
        log.info("installed %s over %s", v, VERSION)
        self.request_restart(f"installing {v}")
        return {"ok": True, "msg": f"Installing {v} - back in a few seconds.", "version": v}

    # -- calls -----------------------------------------------------------------------------
    def exit_plan(self, side: str, entry: float, p_side: float, m: dict, spot: float, w: Window,
                  tau: float) -> Tuple[float, float, str]:
        tp = round_tick(min(TP_MAX_PRICE, entry + max(TP_MIN_TICKS * PRICE_TICK,
                                                       TP_EDGE_CAPTURE * (p_side - entry))), up=True)
        stop_dist = max(STOP_MIN_CENTS, STOP_RR * (tp - entry))
        sl = round_tick(max(STOP_FLOOR_PRICE, entry - stop_dist), up=False)
        cushion_need = HOLD_Z * m["sd60"]
        signed = (spot - w.ptb) * (1 if side == "UP" else -1)
        z_side = m["z"] * (1 if side == "UP" else -1)
        if tau <= SETTLE_AVG_SEC:
            if z_side >= HOLD_Z:
                plan = f"HOLD TO SETTLEMENT (cushion {z_side:.1f} sd)"
            elif z_side <= EXIT_Z:
                plan = f"EARLY EXIT at TP or bid (cushion only {z_side:.1f} sd)"
            else:
                plan = f"HOLD, exit at bid if cushion < {EXIT_Z:.1f} sd"
        else:
            plan = (f"At T-1:00: HOLD if BTC is >= ${cushion_need:,.0f} on our side of the strike "
                    f"(now {signed:+,.0f}); otherwise EARLY EXIT at TP/bid")
        return tp, sl, plan

    async def fire_call(self, w: Window, side: str, s: dict, m: dict, tau: float, spot: float) -> None:
        entry = s["ask"]
        p_side = s["p"]
        tp, sl, plan = self.exit_plan(side, entry, p_side, m, spot, w, tau)
        if self.mode == "LIVE_TRADE" and LIVE_COPIES_PAPER:
            plan = "Hold to the end."
        qty = trade_qty(entry)
        pos = Position(call_id=uuid.uuid4().hex[:10], side=side, entry=entry, p_model=p_side, qty=qty,
                       tp=tp, sl=sl, placed_at=time.time())
        w.calls.append(pos)
        # real order first, everything else (log, alert) after: the price can move in a fraction of a second
        go = self.mode == "LIVE_TRADE" and not self.live_off
        tripped = go and (self.breaker_tripped or self.day_pnl <= DAILY_LOSS_LIMIT
                          or (self.day_pnl < 0 and self.day_pnl - MAX_RISK_PER_TRADE < DAILY_LOSS_LIMIT - 0.01))
        if go and not tripped and qty >= 0.01:
            pos.live = True
            await self.place_entry(w, pos, s)
        colour = C_GREEN if side == "UP" else C_RED
        bar = "=" * 72
        ob = (f"asks {', '.join(f'{p:.2f}x{q:.0f}' for p, q in s['asks3']) or '-'} | "
              f"bids {', '.join(f'{p:.2f}x{q:.0f}' for p, q in s['bids3']) or '-'} | "
              f"spread {(s['ask'] - s['bid']) * 100:.0f}c | PM imbalance {m['book_imb']:+.2f}")
        print(f"\n{colour}{C_BOLD}{bar}\n  CALL {side}   {w.slug}\n{bar}{C_RESET}")
        print(f"  Entry ask       : ${entry:.2f}   (qty {qty:g} for ${MAX_RISK_PER_TRADE:.2f} risk)")
        print(f"  Model win       : {p_side * 100:.1f}%   (raw {m['p_raw'] * 100 if side == 'UP' else (1 - m['p_raw']) * 100:.1f}%, "
              f"distance-only {m['p_dist'] * 100 if side == 'UP' else (1 - m['p_dist']) * 100:.1f}%)")
        print(f"  Market implied  : {s['implied'] * 100:.1f}%   (ask + {s['fee'] * 100:.2f}c taker fee)")
        print(f"  Net edge        : {s['edge'] * 100:+.1f} pp   held {w.persist[side]}s")
        print(f"  Time remaining  : {fmt_tau(tau)}")
        print(f"  BTC vs strike   : {spot:,.2f} vs {w.ptb:,.2f} ({spot - w.ptb:+,.2f}); settle-avg sd ${m['sd']:.1f}")
        print(f"  Drivers         : mom {m['mom']:+.2f}  flow {m['flow']:+.2f}  lead-lag {m['ll']:+.2f}  "
              f"shift {m['shift']:+.2f} logit")
        print(f"  Order book      : {ob}")
        print(f"  {C_BOLD}Exit plan{C_RESET}       : take-profit ${tp:.2f} | hard stop ${sl:.2f}")
        print(f"                    {plan}")
        print(f"{colour}{bar}{C_RESET}\n")
        print("\a", end="", flush=True)
        record(f"CALL {side} @ ${entry:.2f}  model {p_side * 100:.0f}%  edge {s['edge'] * 100:+.1f}pp  "
               f"T-{fmt_tau(tau)}  TP ${tp:.2f} / stop ${sl:.2f}", "call")
        self.recent.appendleft({"id": pos.call_id, "t": time.time(), "slug": w.slug, "side": side, "entry": entry,
                                "p": round(p_side, 4), "implied": round(s["implied"], 4), "edge": round(s["edge"], 4),
                                "tp": tp, "sl": sl, "plan": plan, "tau": round(tau), "qty": qty,
                                "live": False, "outcome": None, "pnl": None, "win": None, "status": "called"})
        self.csv.write(event="CALL", call_id=pos.call_id, mode=self.mode, slug=w.slug, window_start=utc_iso(w.start),
                       tau=round(tau, 1), side=side, entry_ask=entry, p_model=round(p_side, 4),
                       p_raw=round(m["p_raw"] if side == "UP" else 1 - m["p_raw"], 4), implied=round(s["implied"], 4),
                       fee=round(s["fee"], 4), edge=round(s["edge"], 4), qty=qty, tp=tp, sl=sl, hold_plan=plan,
                       ptb=w.ptb, spot=round(spot, 2),
                       detail=json.dumps({"mom": round(m["mom"], 3), "flow": round(m["flow"], 3),
                                          "ll": round(m["ll"], 3), "book": round(m["book_imb"], 3),
                                          "sd": round(m["sd"], 2), "ptb_src": w.ptb_source}))
        if go:
            if tripped:
                self.breaker_tripped = True
                out(f"{C_RED}Circuit breaker active (day PnL {self.day_pnl:+.2f}) - not executing.{C_RESET}")
            elif qty < 0.01:
                out(f"{C_YELLOW}Price too high for ${MAX_RISK_PER_TRADE:.2f} risk - not executing.{C_RESET}")
            else:
                self._recent_update(pos.call_id, live=pos.live, qty=pos.qty,
                                    status="order working" if pos.live else "order rejected")

    # -- order helpers -----------------------------------------------------------------------
    def api_price(self, side: str, side_px: float) -> dict:
        px = side_px
        if side == "DOWN" and SHORT_PRICE_IS_LONG_EQUIVALENT:
            px = 1.0 - side_px
        return {"value": f"{round(px, 2):.2f}", "currency": "USD"}

    def side_px_from_api(self, side: str, px: Optional[float]) -> Optional[float]:
        if px is None:
            return None
        return 1.0 - px if side == "DOWN" and SHORT_PRICE_IS_LONG_EQUIVALENT else px

    async def place_entry(self, w: Window, pos: Position, s: dict) -> None:
        if LIVE_COPIES_PAPER:
            await self.place_entry_now(w, pos)
            return
        bid, ask = s["bid"], s["ask"]
        px = round_tick(bid + PRICE_TICK) if bid is not None else round_tick(ask - PRICE_TICK)
        if px >= ask:
            px = round_tick(ask - PRICE_TICK)
        qty = math.floor(MAX_RISK_PER_TRADE / (px + fee_per_contract(px, MAKER_THETA)))
        if qty < 1:
            return
        intent = "ORDER_INTENT_BUY_LONG" if pos.side == "UP" else "ORDER_INTENT_BUY_SHORT"
        params = {"marketSlug": w.slug, "intent": intent, "type": "ORDER_TYPE_LIMIT",
                  "price": self.api_price(pos.side, px), "quantity": qty,
                  "tif": "TIME_IN_FORCE_GOOD_TILL_CANCEL", "participateDontInitiate": True,
                  "manualOrderIndicator": "MANUAL_ORDER_INDICATOR_AUTOMATIC"}
        try:
            if pos.side == "DOWN" and not self.short_preview_done:
                self.short_preview_done = True
                pv = await self.client.orders.preview({"request": params})
                log.warning("SHORT price check - sent %s for NO @ %.2f; exchange preview echoed: %s",
                            params["price"]["value"], px, json.dumps(pv)[:400])
            resp = await self.client.orders.create(params)
            pos.entry_order_id = (resp or {}).get("id")
            pos.entry, pos.qty, pos.placed_at = px, qty, time.time()
            out(f"{C_CYAN}LIVE: maker entry {pos.side} {qty} @ {px:.2f} (order {pos.entry_order_id}){C_RESET}")
            log.info("entry order %s %s", pos.entry_order_id, params)
        except Exception as e:
            pos.live = False
            out(f"{C_RED}LIVE: entry order rejected: {e}{C_RESET}")
            log.warning("entry rejected: %s params=%s", e, params)

    async def place_entry_now(self, w: Window, pos: Position) -> None:
        """Buy right now at the best price there is, up to LIVE_SLIP over the call price; whatever can't
        fill is cancelled (IOC). Sized at that limit, so a trade never costs more than the set amount."""
        pos.limit = round(min(0.99, pos.entry + LIVE_SLIP), 2)
        pos.qty = trade_qty(pos.limit)
        age = time.time() - w.book.ts
        intent = "ORDER_INTENT_BUY_LONG" if pos.side == "UP" else "ORDER_INTENT_BUY_SHORT"
        params = {"marketSlug": w.slug, "intent": intent, "type": "ORDER_TYPE_LIMIT",
                  "price": self.api_price(pos.side, pos.limit), "quantity": pos.qty,
                  "tif": "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL",
                  "manualOrderIndicator": "MANUAL_ORDER_INDICATOR_AUTOMATIC"}
        t0 = time.time()
        try:
            resp = await self.client.orders.create(params)
            pos.entry_order_id = (resp or {}).get("id")
            pos.placed_at = time.time()
            out(f"{C_CYAN}LIVE: buy {pos.side} {pos.qty:g} @ {pos.limit:.2f} or better, call price {pos.entry:.2f} "
                f"(order {pos.entry_order_id}, answered in {(pos.placed_at - t0) * 1000:.0f} ms, "
                f"price was {age * 1000:.0f} ms old){C_RESET}")
            log.info("entry order %s %s", pos.entry_order_id, params)
        except Exception as e:
            pos.live = False
            out(f"{C_RED}LIVE: entry order rejected: {e}{C_RESET}")
            log.warning("entry rejected: %s params=%s", e, params)

    def fill_price(self, pos: Position, raw: Optional[float]) -> float:
        """Average fill as a price for our side. avgPx isn't documented for NO orders, so accept
        whichever reading fits a buy that can never cost more than its limit."""
        if raw is None or pos.side == "UP":
            return raw if raw is not None else pos.entry
        ok = [p for p in (1.0 - raw, raw) if p <= (pos.limit or pos.entry) + 0.0051]
        return min(ok, key=lambda p: pos.entry - p) if ok else pos.entry

    async def refresh_order(self, order_id: str) -> Optional[dict]:
        try:
            return ((await self.client.orders.retrieve(order_id)) or {}).get("order")
        except Exception as e:
            log.info("orders.retrieve(%s): %s", order_id, e)
            return None

    async def cancel(self, w: Window, order_id: Optional[str]) -> None:
        if not order_id:
            return
        try:
            await self.client.orders.cancel(order_id, {"marketSlug": w.slug})
        except Exception as e:
            log.info("cancel %s: %s", order_id, e)

    async def sell_now(self, w: Window, pos: Position, bid: float, why: str) -> None:
        """Aggressive IOC limit at the current bid for whatever is held."""
        held = pos.filled_qty - pos.exit_qty
        if held <= 0:
            return
        await self.cancel(w, pos.tp_order_id)
        intent = "ORDER_INTENT_SELL_LONG" if pos.side == "UP" else "ORDER_INTENT_SELL_SHORT"
        params = {"marketSlug": w.slug, "intent": intent, "type": "ORDER_TYPE_LIMIT",
                  "price": self.api_price(pos.side, max(0.01, bid)), "quantity": held,
                  "tif": "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL",
                  "manualOrderIndicator": "MANUAL_ORDER_INDICATOR_AUTOMATIC"}
        try:
            resp = await self.client.orders.create(params)
            oid = (resp or {}).get("id")
            await asyncio.sleep(0.5)
            o = await self.refresh_order(oid) if oid else None
            q = to_float((o or {}).get("cumQuantity")) or 0.0
            px = self.side_px_from_api(pos.side, to_float((o or {}).get("avgPx"))) or bid
            if q > 0:
                pos.exit_qty += q
                pos.exit_value += q * px
                pos.exit_fees += fee_total(px, q, TAKER_THETA)
            pos.exited = pos.exit_qty >= pos.filled_qty - 1e-9
            out(f"{C_YELLOW}LIVE: {why} - sold {q:g} @ {px:.2f}{C_RESET}")
        except Exception as e:
            log.warning("sell_now failed: %s", e)

    # -- position monitor (both modes) -----------------------------------------------------
    async def monitor_position(self, w: Window, pos: Position, tau: float, spot: Optional[float]) -> None:
        s = w.book.side(pos.side) if w.book.ok else {"bid": None}
        bid = s.get("bid")
        # paper bookkeeping for TP/SL touches
        if bid is not None:
            if bid >= pos.tp:
                pos.tp_hit = True
            if bid <= pos.sl:
                pos.sl_hit = True
        # final-minute advice
        if spot is not None and w.ptb and tau <= SETTLE_AVG_SEC and not pos.exited:
            sigma1 = (self.compare.old_eng if RULES == "old" else self.eng).sigma1()
            mean, sd = self.settle_distribution(w, self.eng.now(), spot, sigma1)
            z_side = (mean - w.ptb) / sd * (1 if pos.side == "UP" else -1)
            advice = ("HOLD" if z_side >= HOLD_Z else "EXIT" if z_side <= EXIT_Z else "WATCH")
            if advice != pos.last_advice:
                pos.last_advice = advice
                col = C_GREEN if advice == "HOLD" else C_RED if advice == "EXIT" else C_YELLOW
                out(f"{col}  [{pos.side} {pos.call_id}] T-{fmt_tau(tau)} {advice}: cushion {z_side:+.1f} sd, "
                      f"bid {bid if bid is not None else float('nan'):.2f}{C_RESET}")
                if advice == "EXIT" and not LIVE_COPIES_PAPER and pos.live and bid is not None and pos.filled_qty > pos.exit_qty:
                    await self.sell_now(w, pos, bid, "early exit (cushion gone)")
        if not pos.live:
            return
        # live order lifecycle
        if not pos.entry_done and pos.entry_order_id:
            o = await self.refresh_order(pos.entry_order_id)
            if o:
                q = to_float(o.get("cumQuantity")) or 0.0
                if q > pos.filled_qty:
                    pos.filled_qty = q
                    pos.avg_entry = self.fill_price(pos, to_float(o.get("avgPx")))
                    pos.fee_entry = fee_total(pos.avg_entry, q, REAL_FEE_THETA if LIVE_COPIES_PAPER else MAKER_THETA)
                    out(f"{C_CYAN}LIVE: filled {q:g} @ {pos.avg_entry:.2f}{C_RESET}")
                state = str(o.get("state", ""))
                done = state in ("ORDER_STATE_FILLED", "ORDER_STATE_CANCELED", "ORDER_STATE_REJECTED",
                                 "ORDER_STATE_EXPIRED")
                timed_out = time.time() - pos.placed_at > ENTRY_TTL_SEC or tau < TAU_MIN
                if not done and timed_out:
                    await self.cancel(w, pos.entry_order_id)
                    done = True
                if done:
                    pos.entry_done = True
                    if pos.filled_qty <= 0:
                        pos.live = False
                        out(f"{C_DIM}LIVE: entry not filled ({state or 'timeout'}).{C_RESET}")
                    elif not LIVE_COPIES_PAPER:
                        await self.place_tp(w, pos)
        elif pos.tp_order_id and not pos.exited:
            o = await self.refresh_order(pos.tp_order_id)
            if o:
                q = to_float(o.get("cumQuantity")) or 0.0
                if q > pos.exit_qty:
                    px = self.side_px_from_api(pos.side, to_float(o.get("avgPx"))) or pos.tp
                    new = q - pos.exit_qty
                    pos.exit_qty, pos.exit_value = q, pos.exit_value + new * px
                    pos.exit_fees += fee_total(px, new, MAKER_THETA)
                    pos.exited = pos.exit_qty >= pos.filled_qty - 1e-9
                    out(f"{C_GREEN}LIVE: take-profit filled {new:g} @ {px:.2f}{C_RESET}")
        # hard stop
        if not LIVE_COPIES_PAPER and pos.entry_done and pos.filled_qty > pos.exit_qty and bid is not None and bid <= pos.sl \
                and not pos.exited:
            await self.sell_now(w, pos, bid, f"stop-loss ({bid:.2f} <= {pos.sl:.2f})")

    async def place_tp(self, w: Window, pos: Position) -> None:
        intent = "ORDER_INTENT_SELL_LONG" if pos.side == "UP" else "ORDER_INTENT_SELL_SHORT"
        params = {"marketSlug": w.slug, "intent": intent, "type": "ORDER_TYPE_LIMIT",
                  "price": self.api_price(pos.side, pos.tp), "quantity": pos.filled_qty,
                  "tif": "TIME_IN_FORCE_GOOD_TILL_CANCEL", "participateDontInitiate": True,
                  "manualOrderIndicator": "MANUAL_ORDER_INDICATOR_AUTOMATIC"}
        try:
            resp = await self.client.orders.create(params)
            pos.tp_order_id = (resp or {}).get("id")
            out(f"{C_CYAN}LIVE: take-profit resting {pos.filled_qty:g} @ {pos.tp:.2f}{C_RESET}")
        except Exception as e:
            log.warning("TP order failed: %s", e)

    # -- window close & settlement ----------------------------------------------------------
    def close_window(self, w: Window) -> None:
        if w.closed:
            return
        w.closed = True
        reason = w.skips.most_common(1)[0][0] if w.skips else ""
        detail = json.dumps(dict(w.skips.most_common(6)))
        task = asyncio.create_task(self.settle_window(w, reason, detail))
        task.has_live = any(p.live for p in w.calls)
        self.pending_settles.append(task)
        self.pending_settles = [t for t in self.pending_settles if not t.done()]

    async def settle_window(self, w: Window, reason: str, detail: str) -> None:
        settle_px: Optional[float] = None
        payout_yes: Optional[float] = None
        src = ""
        if w.slug:
            deadline = time.time() + 300
            await asyncio.sleep(5)
            while time.time() < deadline and payout_yes is None and settle_px is None:
                if self.pm_paused():
                    await asyncio.sleep(5)
                    continue
                try:
                    r = await self.client.markets.settlement(w.slug)
                    v = to_float((r or {}).get("settlement"))
                    if v is not None:
                        if 0.0 <= v <= 1.0:
                            payout_yes, src = v, "pm-settlement"
                        else:
                            settle_px, src = v, "pm-settlement"
                except Exception:
                    pass
                if payout_yes is None and settle_px is None:
                    try:
                        r = await self.client.markets.retrieve_by_slug(w.slug)
                        v = to_float(deep_find(r, ("settlementPrice", "crypto_settlement_price")))
                        if v:
                            settle_px, src = v, "pm-metadata"
                    except Exception:
                        pass
                if payout_yes is None and settle_px is None:
                    await asyncio.sleep(10)
        if payout_yes is None and settle_px is None:
            vals = [w.settle_samples.get(s) for s in range(w.end - SETTLE_AVG_SEC, w.end)]
            vals = [v for v in vals if v is not None]
            if w.end - 1 in self.eng.brti:           # the last print of the round is the settlement average
                settle_px, src = self.eng.brti[w.end - 1], "official feed"
            elif len(vals) >= 45:
                settle_px, src = round(sum(vals) / len(vals), 2), "estimated"
        outcome = ""
        if payout_yes is not None:
            outcome = "UP" if payout_yes >= 0.5 else "DOWN"
        elif settle_px is not None and w.ptb is not None:
            outcome = "UP" if settle_px >= w.ptb else "DOWN"

        self.csv.write(event="WINDOW", mode=self.mode, slug=w.slug, window_start=utc_iso(w.start), ptb=w.ptb,
                       settle_price=settle_px, outcome=outcome, reason=reason if not w.calls else "CALLED",
                       detail=json.dumps({"skips": json.loads(detail), "crosses": w.crosses, "settle_src": src}))
        if not outcome:
            return
        for pos in w.calls:
            if pos.live and pos.entry_order_id and not pos.entry_done:      # fill never confirmed: ask once more
                o = await self.refresh_order(pos.entry_order_id)
                q = to_float((o or {}).get("cumQuantity")) or 0.0
                if q > pos.filled_qty:
                    pos.filled_qty, pos.avg_entry = q, self.fill_price(pos, to_float(o.get("avgPx")))
                    pos.fee_entry = fee_total(pos.avg_entry, q, REAL_FEE_THETA if LIVE_COPIES_PAPER else MAKER_THETA)
            if pos.live and pos.filled_qty <= 0:
                pos.live = False                                            # never filled: no real trade
            win = pos.side == outcome
            payout = 1.0 if win else 0.0
            if pos.live and pos.filled_qty > 0:
                held = pos.filled_qty - pos.exit_qty
                cost = pos.filled_qty * (pos.avg_entry or pos.entry) + pos.fee_entry
                pnl = pos.exit_value - pos.exit_fees + held * payout - cost
            else:
                fee = fee_total(pos.entry, pos.qty, REAL_FEE_THETA)
                pnl = pos.qty * (payout - pos.entry) - fee
            pnl = round(pnl, 4)
            if win:                             # counted for every call, so live and paper pause alike
                self.consec_losses = 0
            else:
                self.consec_losses += 1
                if self.consec_losses >= MAX_CONSEC_LOSSES:
                    self.cooldown_until_window = w.end + STREAK_COOLDOWN_WINDOWS * WINDOW_SEC
                    self.consec_losses = 0
                    out(f"{C_RED}{MAX_CONSEC_LOSSES} losses in a row - pausing calls for "
                        f"{STREAK_COOLDOWN_WINDOWS} windows.{C_RESET}")
            if self.mode == "LIVE_TRADE" and not pos.live:
                pnl_note = "not executed"
            else:
                pnl_note = ""
                self.day_pnl += pnl
                if self.mode == "LIVE_TRADE" and self.day_pnl <= DAILY_LOSS_LIMIT and not self.breaker_tripped:
                    self.breaker_tripped = True
                    out(f"{C_RED}{C_BOLD}DAILY LOSS LIMIT HIT ({self.day_pnl:+.2f}) - trading halted for "
                          f"today.{C_RESET}")
            self._recent_update(pos.call_id, outcome=outcome, pnl=pnl, win=win,
                                status=("WIN" if win else "LOSS") + (" (not executed)" if pnl_note else ""))
            col = C_GREEN if win else C_RED
            out(f"{col}SETTLED {w.slug}: {outcome}  call {pos.side} {'WIN' if win else 'LOSS'}  "
                  f"PnL {pnl:+.2f}  day {self.day_pnl:+.2f}  ({src}){C_RESET}")
            self.csv.write(event="SETTLE", call_id=pos.call_id,
                           mode=self.mode if (self.mode != "LIVE_TRADE" or pos.live) else "LIVE_SKIPPED",
                           slug=w.slug, window_start=utc_iso(w.start), side=pos.side, entry_ask=pos.entry,
                           p_model=round(pos.p_model, 4), qty=pos.filled_qty if pos.live else pos.qty,
                           ptb=w.ptb, settle_price=settle_px, outcome=outcome, win=1 if win else 0, pnl=pnl,
                           reason=pnl_note,
                           detail=json.dumps({"tp_hit": pos.tp_hit, "sl_hit": pos.sl_hit, "src": src,
                                              "exited_qty": pos.exit_qty}))


# =============================================================================
# GitHub helpers (no login, no hourly limit: git's ref list + raw files at a fixed commit)
# =============================================================================

def vnum(v: Any) -> int:
    m = re.search(r"\d+", str(v or ""))
    return int(m.group()) if m else -1


def gh_head_sha() -> str:
    req = urllib.request.Request(f"https://github.com/{GH_REPO}.git/info/refs?service=git-upload-pack",
                                 headers={"User-Agent": "5MPolyAI-updater", "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=10) as r:
        txt = r.read().decode("latin-1")
    m = re.search(r"([0-9a-f]{40}) refs/heads/%s\b" % re.escape(GH_BRANCH), txt)
    if not m:
        raise RuntimeError(f"branch {GH_BRANCH} not found in {GH_REPO}")
    return m.group(1)


def gh_raw(sha: str, path: str) -> bytes:
    req = urllib.request.Request(f"https://raw.githubusercontent.com/{GH_REPO}/{sha}/{path}",
                                 headers={"User-Agent": "5MPolyAI-updater"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return r.read()


def check_bot_file(path: str, v: str) -> None:
    with open(path, "r", encoding="utf-8") as f:
        txt = f.read()
    if f'VERSION = "{v}"' not in txt or "class Bot" not in txt or "DASHBOARD_HTML" not in txt:
        raise RuntimeError(f"downloaded file doesn't match version {v}")
    compile(txt, os.path.basename(path), "exec")


def gh_download(sha: str, v: str) -> None:
    data = gh_raw(sha, "btc5_call_bot.py")
    tmp = DOWNLOAD_FILE + ".part"
    with open(tmp, "wb") as f:
        f.write(data)
    check_bot_file(tmp, v)
    os.replace(tmp, DOWNLOAD_FILE)


def restart_command() -> List[str]:
    """How to start this same bot again (the desktop app runs it through its own .exe)."""
    args, skip = [], False
    for a in sys.argv[1:]:
        if skip:
            skip = False
            continue
        if a == "--mode":           # the saved MODE in settings_5m.json decides after a restart
            skip = True
            continue
        if a.startswith("--mode="):
            continue
        args.append(a)
    if getattr(sys, "frozen", False):
        return [sys.executable, "--engine"] + args
    return [sys.executable, BOT_FILE] + args


# =============================================================================
# Reporting
# =============================================================================

def load_rows(path: str) -> List[Dict[str, str]]:
    if not os.path.exists(path):
        return []
    with open(path, "r", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def report(path: str) -> None:
    rows = load_rows(path)
    if not rows:
        print(f"No data in {path}")
        return
    calls = {r["call_id"]: r for r in rows if r.get("event") == "CALL"}
    settles = [r for r in rows if r.get("event") == "SETTLE"]
    windows = [r for r in rows if r.get("event") == "WINDOW"]
    print(f"{C_BOLD}btc5_call_bot report - {path}{C_RESET}")
    print(f"Windows logged: {len(windows)}   Calls: {len(calls)}   Settled calls: {len(settles)}")
    for mode in sorted({r.get("mode", "") for r in settles}):
        rs = [r for r in settles if r.get("mode") == mode]
        wins = sum(1 for r in rs if r.get("win") == "1")
        pnl = sum(to_float(r.get("pnl")) or 0.0 for r in rs)
        n = len(rs)
        by_side = Counter((r.get("side"), r.get("win")) for r in rs)
        print(f"\n[{mode}]  trades {n}  win rate {wins / n * 100 if n else 0:.1f}%  net PnL ${pnl:+.2f}  "
              f"avg/trade ${pnl / n if n else 0:+.3f}")
        print(f"   UP  {by_side[('UP', '1')]}W/{by_side[('UP', '0')]}L    "
              f"DOWN {by_side[('DOWN', '1')]}W/{by_side[('DOWN', '0')]}L")
        edges = [to_float(calls[r["call_id"]].get("edge")) for r in rs if r.get("call_id") in calls]
        edges = [e for e in edges if e is not None]
        if edges:
            print(f"   avg called edge {sum(edges) / len(edges) * 100:+.1f}pp")
        tp = sum(1 for r in rs if '"tp_hit": true' in (r.get("detail") or ""))
        sl = sum(1 for r in rs if '"sl_hit": true' in (r.get("detail") or ""))
        print(f"   take-profit touched {tp}/{n}   stop touched {sl}/{n}")
    # calibration
    print(f"\n{C_BOLD}Calibration (model win % vs actual){C_RESET}")
    print(f"   {'bucket':>10} {'n':>5} {'avg model':>10} {'actual':>8} {'gap':>7}")
    edges_b = [0.5, 0.6, 0.65, 0.7, 0.75, 0.8, 0.85, 0.9, 1.01]
    brier, nb = 0.0, 0
    for lo, hi in zip(edges_b, edges_b[1:]):
        rs = [r for r in settles if lo <= (to_float(r.get("p_model")) or 0) < hi and r.get("win") in ("0", "1")]
        if not rs:
            continue
        pm = sum(to_float(r["p_model"]) for r in rs) / len(rs)
        act = sum(int(r["win"]) for r in rs) / len(rs)
        print(f"   {lo:.2f}-{min(hi, 1):.2f} {len(rs):>5} {pm * 100:>9.1f}% {act * 100:>7.1f}% {(act - pm) * 100:>+6.1f}")
    for r in settles:
        p = to_float(r.get("p_model"))
        if p is not None and r.get("win") in ("0", "1"):
            brier += (p - int(r["win"])) ** 2
            nb += 1
    if nb:
        print(f"   Brier score {brier / nb:.4f}  (0.25 = coin flip; lower is better)")
    # skip reasons
    reasons = Counter(r.get("reason") for r in windows if r.get("reason"))
    if reasons:
        print(f"\n{C_BOLD}Window outcomes / main skip reason{C_RESET}")
        for k, v in reasons.most_common(12):
            print(f"   {v:>5}  {k}")


def fit_calibration(path: str, out_path: str) -> None:
    rows = [r for r in load_rows(path) if r.get("event") == "SETTLE" and r.get("win") in ("0", "1")]
    pairs = sorted((to_float(r.get("p_model")) or 0.5, int(r["win"])) for r in rows)
    pairs = [(max(p, 0.5), w) for p, w in pairs]
    if len(pairs) < 30:
        print(f"Only {len(pairs)} settled calls - need at least 30 to fit a calibration map.")
        return
    # Pool-adjacent-violators isotonic regression, shrunk toward the diagonal.
    blocks: List[List[float]] = []   # [sum_p, sum_win, n]
    for p, w in pairs:
        blocks.append([p, float(w), 1.0])
        while len(blocks) >= 2 and blocks[-2][1] / blocks[-2][2] > blocks[-1][1] / blocks[-1][2]:
            b = blocks.pop()
            blocks[-1] = [blocks[-1][0] + b[0], blocks[-1][1] + b[1], blocks[-1][2] + b[2]]
    pts = [(0.5, 0.5)]
    k = 20.0  # prior strength
    for sp, sw, n in blocks:
        x = sp / n
        y = (sw + k * x) / (n + k)
        if x > pts[-1][0] + 1e-6:
            pts.append((round(x, 4), round(max(y, pts[-1][1]), 4)))
    if pts[-1][0] < 1.0:
        pts.append((1.0, max(pts[-1][1], min(0.99, pts[-1][1] + (1.0 - pts[-1][0])))))
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump({"fitted_utc": utc_iso(), "n": len(pairs), "points": pts}, f, indent=2)
    print(f"Wrote {out_path} from {len(pairs)} settled calls:")
    for x, y in pts:
        print(f"   model {x * 100:5.1f}% -> calibrated {y * 100:5.1f}%")


FAVICON_SVG = ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><rect width="64" height="64" rx="14" '
               'fill="#a371f7"/><text x="32" y="43" font-family="Segoe UI,Arial" font-size="30" font-weight="800" '
               'text-anchor="middle" fill="#fff">5M</text></svg>')

DASHBOARD_HTML = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>5M Poly AI</title><link rel="icon" href="/favicon.ico" type="image/svg+xml">
<style>
:root{--bg:#0e1116;--panel:#161b22;--panel2:#1c232c;--line:#2a323d;--text:#e6edf3;--dim:#8b949e;
--up:#2fbf71;--down:#f0565b;--warn:#e3b341;--live:#58a6ff;--accent:#a371f7}
*{box-sizing:border-box}html,body{margin:0;background:var(--bg);color:var(--text);
font:14px/1.4 "Segoe UI",system-ui,-apple-system,Roboto,sans-serif}
.num{font-variant-numeric:tabular-nums}
header{display:flex;align-items:center;gap:12px;padding:10px 16px;border-bottom:1px solid var(--line);background:var(--panel)}
header h1{font-size:17px;margin:0;letter-spacing:.3px}header h1 b{color:var(--accent)}
.ver{color:var(--dim);font-size:12px}
.badge{padding:3px 9px;border-radius:999px;font-size:12px;font-weight:600;border:1px solid var(--line)}
.badge.call{color:var(--live);border-color:#1f4a7a}.badge.live{color:#fff;background:#8b1d22;border-color:#c53030}
.spacer{flex:1}
button{background:var(--panel2);color:var(--text);border:1px solid var(--line);border-radius:7px;padding:6px 12px;
font:inherit;cursor:pointer}button:hover{border-color:#4b5563}button:disabled{opacity:.5;cursor:default}
button.update{border-color:#2f6f45}button.update.ready{background:#1f7a46;border-color:#2fbf71;color:#fff;font-weight:600;
animation:pulse 1.6s infinite}@keyframes pulse{50%{box-shadow:0 0 0 4px rgba(47,191,113,.25)}}
main{display:grid;grid-template-columns:minmax(0,1.35fr) minmax(0,1fr);gap:14px;padding:14px 16px;max-width:1500px;margin:0 auto}
@media(max-width:1000px){main{grid-template-columns:1fr}}
.card{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:14px}
.card h2{font-size:12px;text-transform:uppercase;letter-spacing:.8px;color:var(--dim);margin:0 0 10px;font-weight:600}
.hero{display:grid;grid-template-columns:auto 1fr;gap:18px;align-items:center}
.clock{font-size:46px;font-weight:700;line-height:1}.clock small{display:block;font-size:12px;color:var(--dim);font-weight:400;margin-top:4px}
.verdict{font-size:26px;font-weight:800;letter-spacing:.5px}
.verdict.up{color:var(--up)}.verdict.down{color:var(--down)}.verdict.wait{color:var(--dim)}.verdict.no{color:var(--warn)}
.reason{color:var(--dim);margin-top:4px;min-height:20px}
.bar{height:10px;border-radius:6px;background:linear-gradient(90deg,var(--down),#3a3f47 50%,var(--up));position:relative;margin:12px 0 4px}
.bar i{position:absolute;top:-4px;width:4px;height:18px;background:#fff;border-radius:2px;transform:translateX(-2px);transition:left .4s}
.barlbl{display:flex;justify-content:space-between;color:var(--dim);font-size:12px}
.kv{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-top:12px}
.kv div{background:var(--panel2);border-radius:8px;padding:8px 10px}.kv span{display:block;color:var(--dim);font-size:11px}
.kv b{font-size:16px}
.sides{display:grid;grid-template-columns:1fr 1fr;gap:12px}
.side{border-radius:10px;padding:12px;background:var(--panel2);border:1px solid var(--line)}
.side.up{border-top:3px solid var(--up)}.side.down{border-top:3px solid var(--down)}
.side h3{margin:0 0 8px;font-size:15px;display:flex;justify-content:space-between}
.side .edge{font-size:22px;font-weight:700}.pos{color:var(--up)}.neg{color:var(--down)}
.side table{width:100%;font-size:13px}.side td{padding:2px 0}.side td:last-child{text-align:right}
.persist{display:flex;gap:4px;margin-top:6px}.persist i{flex:1;height:5px;border-radius:3px;background:#2d3540}
.persist i.on{background:var(--up)}
.feeds{display:flex;flex-wrap:wrap;gap:8px}.feed{padding:5px 9px;border-radius:7px;background:var(--panel2);font-size:12px;border:1px solid var(--line)}
.feed.ok::before{content:"\25CF ";color:var(--up)}.feed.bad::before{content:"\25CF ";color:var(--down)}
.drivers{display:grid;grid-template-columns:repeat(5,1fr);gap:8px;margin-top:10px}
.drivers div{background:var(--panel2);border-radius:8px;padding:6px 8px;font-size:12px}.drivers b{display:block;font-size:15px}
table.calls{width:100%;border-collapse:collapse;font-size:13px}
table.calls th{color:var(--dim);font-weight:600;text-align:left;padding:4px 6px;border-bottom:1px solid var(--line);font-size:11px;text-transform:uppercase}
table.calls td{padding:6px;border-bottom:1px solid #20262f;vertical-align:top}
.tag{font-weight:700}.tag.UP{color:var(--up)}.tag.DOWN{color:var(--down)}
.plan{color:var(--dim);font-size:12px}
.log{height:300px;overflow:auto;font:12px/1.5 Consolas,"Cascadia Mono",monospace;background:#0b0e12;border-radius:8px;padding:8px}
.log div{white-space:pre-wrap}.log .good{color:var(--up)}.log .bad{color:var(--down)}.log .warn{color:var(--warn)}
.log .live{color:var(--live)}.log .call{color:#fff;font-weight:700;background:#24303f}.log .t{color:#566170}
.stats{display:flex;gap:18px;flex-wrap:wrap}.stats div span{display:block;color:var(--dim);font-size:11px}.stats b{font-size:18px}
#toast{position:fixed;bottom:18px;left:50%;transform:translateX(-50%);background:#24303f;border:1px solid var(--line);
padding:10px 16px;border-radius:8px;display:none;z-index:9}
.stale{opacity:.45}
</style></head>
<body>
<header>
  <h1><b>5M</b> Poly AI</h1><span class="ver" id="ver"></span>
  <span class="badge call" id="mode">CALL ONLY</span>
  <span class="spacer"></span>
  <span class="ver" id="upd"></span>
  <button class="update" id="btnUpdate" onclick="doUpdate()">Check for update</button>
  <button id="btnMode" onclick="toggleMode()">Switch to LIVE</button>
  <button onclick="api('/api/restart',{}).then(r=>toast(r.msg))">Restart</button>
</header>
<main>
 <div style="display:grid;gap:14px">
  <section class="card" id="heroCard">
   <div class="hero">
    <div class="clock num" id="clock">--:--<small id="win">window</small></div>
    <div><div class="verdict wait" id="verdict">STARTING</div><div class="reason" id="reason"></div></div>
   </div>
   <div class="bar"><i id="pin" style="left:50%"></i></div>
   <div class="barlbl"><span>DOWN</span><span id="pup" class="num">P(Up) --</span><span>UP</span></div>
   <div class="kv num">
    <div><span>BTC (settlement terms)</span><b id="spot">--</b></div>
    <div><span>Price to beat</span><b id="ptb">--</b></div>
    <div><span>Distance</span><b id="dist">--</b></div>
    <div><span>Settle-avg stdev</span><b id="sd">--</b></div>
   </div>
  </section>
  <section class="card"><h2>Polymarket book &amp; edge</h2>
   <div class="sides">
    <div class="side up" id="sideUP"></div><div class="side down" id="sideDOWN"></div>
   </div>
  </section>
  <section class="card"><h2>Calls</h2>
   <table class="calls"><thead><tr><th>Time</th><th>Call</th><th>Entry</th><th>Model</th><th>Edge</th><th>TP / Stop</th><th>Result</th></tr></thead>
   <tbody id="calls"><tr><td colspan="7" class="plan">No calls yet this session. Calls only fire between 2:30 and 0:20 left when every filter passes.</td></tr></tbody></table>
  </section>
 </div>
 <div style="display:grid;gap:14px;align-content:start">
  <section class="card"><h2>Today</h2>
   <div class="stats num">
    <div><span>Day PnL</span><b id="dayPnl">--</b></div>
    <div><span>Session W / L</span><b id="wl">--</b></div>
    <div><span>Session PnL</span><b id="sesPnl">--</b></div>
    <div><span>Loss streak</span><b id="streak">--</b></div>
   </div>
   <div class="plan" id="guards" style="margin-top:8px"></div>
  </section>
  <section class="card"><h2>Price feeds</h2>
   <div class="feeds" id="feeds"></div>
   <div class="plan" id="basis" style="margin-top:8px"></div>
   <div class="drivers num" id="drivers"></div>
  </section>
  <section class="card"><h2>Activity</h2><div class="log" id="log"></div></section>
 </div>
</main>
<div id="toast"></div>
<script>
let S=null,lastEv=0,lastCall=null,failCount=0,expectVersion=null;
const $=id=>document.getElementById(id);
const f2=v=>v==null?'--':Number(v).toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
const pct=(v,d=0)=>v==null?'--':(v*100).toFixed(d)+'%';
const pp=v=>v==null?'--':((v>=0?'+':'')+(v*100).toFixed(1)+'pp');
const money=v=>v==null?'--':((v>=0?'+$':'-$')+Math.abs(v).toFixed(2));
const tau=s=>{s=Math.max(0,Math.floor(s||0));return Math.floor(s/60)+':'+String(s%60).padStart(2,'0')};
const hhmm=t=>new Date(t*1000).toLocaleTimeString([], {hour:'2-digit',minute:'2-digit',second:'2-digit'});
function toast(m){const t=$('toast');t.textContent=m;t.style.display='block';clearTimeout(t._h);t._h=setTimeout(()=>t.style.display='none',4500)}
async function api(p,b){try{const r=await fetch(p,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b||{})});return await r.json()}catch(e){return{ok:false,msg:'Bot not reachable'}}}
function beep(){try{const a=new (window.AudioContext||window.webkitAudioContext)();[0,.18].forEach(d=>{const o=a.createOscillator(),g=a.createGain();
o.frequency.value=880;o.connect(g);g.connect(a.destination);g.gain.setValueAtTime(.2,a.currentTime+d);g.gain.exponentialRampToValueAtTime(.001,a.currentTime+d+.15);o.start(a.currentTime+d);o.stop(a.currentTime+d+.16)})}catch(e){}}
async function doUpdate(){
  const u=S&&S.update;
  if(!u||!u.ready){$('btnUpdate').disabled=true;const r=await api('/api/check');$('btnUpdate').disabled=false;
    toast(r.ready?('Update '+r.ready+' is ready - click Update to install'):(r.err?('Update check failed: '+r.err):'You\'re up to date ('+S.version+')'));return}
  if(S.open_trade){toast('A live trade is open - update after it settles.');return}
  $('btnUpdate').disabled=true;const r=await api('/api/update');toast(r.msg||'');
  if(r.ok){expectVersion=r.version;$('btnUpdate').textContent='Installing '+r.version+'...'}else $('btnUpdate').disabled=false;
}
async function toggleMode(){
  if(!S)return;
  if(S.mode==='LIVE_TRADE'){const r=await api('/api/mode',{mode:'CALL_ONLY'});toast(r.msg);return}
  const c=prompt('LIVE TRADING places real orders on Polymarket US.\nMax risk $'+S.settings.MAX_RISK_PER_TRADE.toFixed(2)+' per trade, stops for the day at $'+S.settings.DAILY_LOSS_LIMIT.toFixed(2)+'.\n\nType LIVE to switch:');
  if(c===null)return;const r=await api('/api/mode',{mode:'LIVE_TRADE',confirm:c.trim()});toast(r.msg);
}
function sideHtml(name,s,pUp){
  const p=name==='UP'?pUp:(pUp==null?null:1-pUp);
  if(!s||s.ask==null)return `<h3><span class="tag ${name}">${name}</span><span class="plan">no ask</span></h3><div class="plan">Model ${pct(p,1)}</div>`;
  const e=s.edge, need=S.settings.MIN_EDGE, n=S.settings.PERSIST_SECONDS;
  let pers='';for(let i=0;i<n;i++)pers+=`<i class="${i<Math.min(s.persist,n)?'on':''}"></i>`;
  const inBand=s.ask>=S.settings.PRICE_MIN&&s.ask<=S.settings.PRICE_MAX;
  return `<h3><span class="tag ${name}">${name==='UP'?'UP (Yes)':'DOWN (No)'}</span><span class="edge ${e>=need?'pos':e<0?'neg':''}">${pp(e)}</span></h3>
  <table class="num"><tr><td>Ask / Bid</td><td>$${s.ask.toFixed(2)} / ${s.bid==null?'--':'$'+s.bid.toFixed(2)}</td></tr>
  <tr><td>Model win</td><td>${pct(p,1)}</td></tr><tr><td>Implied (ask + fee)</td><td>${pct(s.implied,1)}</td></tr>
  <tr><td>Depth at ask</td><td>${Math.round(s.ask_depth||0)} sh</td></tr>
  <tr><td>Price band</td><td>${inBand?'in band':'<span class="neg">outside</span>'}</td></tr></table>
  <div class="persist" title="edge held ${s.persist}s of ${n}s">${pers}</div>`;
}
function render(){
  const s=S,L=s.live||{},w=L.window||{},m=L.model;
  $('ver').textContent=s.version;
  const live=s.mode==='LIVE_TRADE';$('mode').textContent=live?'LIVE TRADING':'CALL ONLY';$('mode').className='badge '+(live?'live':'call');
  $('btnMode').textContent=live?'Switch to CALL ONLY':'Switch to LIVE';
  const u=s.update||{},b=$('btnUpdate');
  if(!expectVersion){b.disabled=false;
    if(u.ready){b.textContent='Update to '+u.ready;b.classList.add('ready')}else{b.textContent='Check for update';b.classList.remove('ready')}}
  $('upd').textContent=u.err?('GitHub: '+u.state):(u.checked?('checked '+Math.round(s.now-u.checked)+'s ago'):'');
  $('clock').firstChild.nodeValue=w.tau!=null?tau(w.tau):'--:--';
  $('win').textContent=w.slug||'finding market...';
  const v=L.verdict||'STARTING',vc=v.includes('UP')?'up':v.includes('DOWN')?'down':v==='NO TRADE'?'no':'wait';
  $('verdict').textContent=v;$('verdict').className='verdict '+vc;$('reason').textContent=L.reason||'';
  const pUp=m?m.p_up:null;$('pin').style.left=(pUp==null?50:pUp*100)+'%';
  $('pup').textContent='P(Up) '+pct(pUp,1)+(m?'   distance-only '+pct(m.p_dist,1):'');
  $('spot').textContent=f2(L.spot);$('ptb').textContent=f2(w.ptb)+(w.ptb&&w.ptb_source!=='official'?' *':'');
  const d=(L.spot!=null&&w.ptb!=null)?L.spot-w.ptb:null;$('dist').textContent=d==null?'--':((d>=0?'+':'')+d.toFixed(1));
  $('dist').className=d==null?'':d>=0?'pos':'neg';$('sd').textContent=m?('$'+m.sd.toFixed(1)):'--';
  const sides=L.sides||{};$('sideUP').innerHTML=sideHtml('UP',sides.UP,pUp);$('sideDOWN').innerHTML=sideHtml('DOWN',sides.DOWN,pUp);
  $('dayPnl').textContent=money(s.day_pnl);$('dayPnl').className=s.day_pnl>=0?'pos':'neg';
  $('wl').textContent=s.session.wins+' / '+s.session.losses;$('sesPnl').textContent=money(s.session.pnl);
  $('streak').textContent=s.consec_losses;
  const g=[];if(s.breaker)g.push('Daily loss limit hit - no orders today.');if(s.cooldown)g.push('Loss-streak cooldown active.');
  if(s.open_trade)g.push('Live trade open.');
  if(s.pm&&s.pm.paused_for>0)g.push('Polymarket rate limit: paused '+s.pm.paused_for+'s.');
  if(s.pm&&s.pm.blocks_today)g.push('Rate-limit pauses today: '+s.pm.blocks_today+' (polling every '+s.pm.poll_sec+'s).');if(Math.abs(s.clock_offset)>1)g.push('PC clock off by '+(-s.clock_offset).toFixed(1)+'s (compensated).');
  $('guards').textContent=g.join('  ')||('Calls need +'+(s.settings.MIN_EDGE*100).toFixed(0)+'pp edge held '+s.settings.PERSIST_SECONDS+'s, $'+s.settings.PRICE_MIN.toFixed(2)+'-$'+s.settings.PRICE_MAX.toFixed(2)+', '+tau(s.settings.TAU_MAX)+' to '+tau(s.settings.TAU_MIN)+' left.');
  $('feeds').innerHTML=(L.feeds||[]).map(f=>`<span class="feed ${f.healthy?'ok':'bad'}" title="${f.age==null?'':f.age+'s since last message'}">${f.name} <span class="num">${f2(f.mid)}</span></span>`).join('');
  $('basis').textContent='Composite '+f2(L.composite)+'  |  basis to BRTI '+(L.basis>=0?'+':'')+(L.basis||0).toFixed(2)+' ('+(L.basis_src||'-')+')  |  BRTI feed '+(L.brti_age==null?'waiting':L.brti_age+'s old')+'  |  1m ATR $'+(L.atr||0)+'  |  '+(L.feed_status||'');
  $('drivers').innerHTML=m?[['Momentum',m.mom],['CB taker flow',m.flow],['Lead-lag',m.ll],['PM imbalance',m.book_imb],['Strike crosses',w.crosses]]
    .map(([k,x])=>`<div>${k}<b class="${x>0?'pos':x<0?'neg':''}">${typeof x==='number'?(k==='Strike crosses'?x:(x>=0?'+':'')+x.toFixed(2)):'--'}</b></div>`).join(''):'';
  if(s.calls.length){$('calls').innerHTML=s.calls.map(c=>`<tr><td class="num">${hhmm(c.t)}<div class="plan">T-${tau(c.tau)}</div></td>
   <td><span class="tag ${c.side}">${c.side}</span>${c.live?' <span class="badge live">LIVE</span>':''}</td>
   <td class="num">$${c.entry.toFixed(2)}<div class="plan">qty ${c.qty}</div></td><td class="num">${pct(c.p,1)}</td><td class="num pos">${pp(c.edge)}</td>
   <td class="num">$${c.tp.toFixed(2)} / $${c.sl.toFixed(2)}<div class="plan">${c.plan}</div></td>
   <td class="num ${c.win==null?'':c.win?'pos':'neg'}">${c.win==null?c.status:(c.status+'<div>'+money(c.pnl)+'</div>')}</td></tr>`).join('')}
  const box=$('log'),atBottom=box.scrollTop+box.clientHeight>=box.scrollHeight-20;
  for(const e of s.events){if(e.t<=lastEv)continue;lastEv=e.t;const d=document.createElement('div');d.className=e.kind;
   d.innerHTML='<span class="t">'+hhmm(e.t)+'</span> ';d.appendChild(document.createTextNode(e.text));box.appendChild(d)}
  while(box.children.length>400)box.removeChild(box.firstChild);if(atBottom)box.scrollTop=box.scrollHeight;
  const newest=s.calls[0];if(newest&&newest.id!==lastCall){if(lastCall!==null)beep();lastCall=newest.id}
}
async function tick(){
  try{const r=await fetch('/api/state',{cache:'no-store'});S=await r.json();failCount=0;document.body.classList.remove('stale');
    if(expectVersion&&S.version===expectVersion){toast('Updated to '+S.version);expectVersion=null}
    if(lastCall===null)lastCall=S.calls[0]?S.calls[0].id:'';render()}
  catch(e){failCount++;if(failCount>2){document.body.classList.add('stale');$('verdict').textContent=expectVersion?'UPDATING...':'RECONNECTING...'}}
  setTimeout(tick,1000)}
tick();
</script></body></html>
"""


# =============================================================================
# Entry point
# =============================================================================

def main() -> None:
    ap = argparse.ArgumentParser(description="Polymarket US 5-minute BTC call bot")
    ap.add_argument("--mode", choices=["CALL_ONLY", "LIVE_TRADE"], default=None, help="override MODE")
    ap.add_argument("--report", action="store_true", help="print stats from calls_5m.csv and exit")
    ap.add_argument("--fit-calibration", action="store_true", help="fit calibration_5m.json from logged calls")
    ap.add_argument("--yes", action="store_true", help="skip the LIVE confirmation prompt (unattended runs)")
    ap.add_argument("--csv", default=CSV_PATH, help="CSV path for --report / --fit-calibration")
    ap.add_argument("--app", action="store_true", help="started by the 5M Poly AI desktop app")
    ap.add_argument("--no-browser", action="store_true", help="don't open the dashboard in a browser")
    ap.add_argument("--version", action="store_true", help="print the version and exit")
    args = ap.parse_args()
    if args.version:
        print(f"{APP_NAME} {VERSION}")
        return
    applied = load_settings()

    if args.report:
        report(args.csv)
        return
    if args.fit_calibration:
        fit_calibration(args.csv, CALIBRATION_PATH)
        return

    missing = []
    try:
        import websockets  # noqa: F401
    except ImportError:
        missing.append("websockets")
    try:
        import polymarket_us  # noqa: F401
    except ImportError:
        missing.append("polymarket-us")
    if missing:
        raise SystemExit(f"Missing packages: py -m pip install {' '.join(missing)}")

    setup_logging()
    mode = (args.mode or MODE).upper()
    if args.mode:
        globals()["MODE"] = mode
    if mode not in ("CALL_ONLY", "LIVE_TRADE"):
        raise SystemExit("MODE must be CALL_ONLY or LIVE_TRADE")
    if applied:
        log.info("settings_5m.json: %s", applied)
    bot = Bot(mode, auto_yes=args.yes or args.app)
    bot.quiet = args.app
    bot.open_browser = not (args.app or args.no_browser)
    try:
        asyncio.run(bot.run())
    except KeyboardInterrupt:
        print("\nStopped.")
        return
    if bot.restart_requested:
        logging.shutdown()
        env = dict(os.environ, POLY5M_RESTARTED="1")
        flags = 0x08000000 if (os.name == "nt" and args.app) else 0     # no console window in app mode
        try:
            code = subprocess.call(restart_command(), env=env, creationflags=flags)
        except KeyboardInterrupt:
            code = 0
        sys.exit(code)


if __name__ == "__main__":
    main()

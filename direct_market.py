"""
direct_market.py — Shared, DEMAND-DRIVEN Bybit market-price collector
using plain HTTP requests through a Decodo ISP proxy (NO Playwright, NO
browser session).

Confirmed locally: Bybit's own public web endpoint
    POST https://www.bybit.com/x-api/fiat/otc/item/online
can be called directly with `requests` (no API key / HMAC signing needed —
this is the same request the public P2P page itself makes) as long as the
call is routed through a residential/ISP-class proxy (Bybit blocks plain
datacenter IPs from this endpoint) and sent with browser-like headers.
Decodo's ISP proxy satisfies that; this module never touches Browserbase
or a real browser.

ARCHITECTURE:
  1. ONE background asyncio loop (start_direct_market_collector), started
     once at bot startup — see bot.py's startup block. It does NOT start
     making requests immediately; see point 9 below.
  2. While a pair has demand, every REFRESH_SECONDS (default 2s) it makes ONE
     request for that pair through the Decodo proxy.
  3-4. The latest result REPLACES that pair's snapshot in the shared
     in-memory cache below (guarded by _lock).
  5-8. auto_update_loop (bot.py) never calls Bybit for this — it only
     ever reads get_direct_market_snapshot(). However many ads/users are
     in "decodo_market" (displayed as "Quick Market") mode on the same
     pair, this is still exactly ONE Bybit/Decodo request per pair per
     refresh cycle, total.
  9. DEMAND-DRIVEN, same idea as market_collector.py's Browserbase
     collector, to keep Decodo bandwidth/request usage down:
       - At boot, and whenever nobody wants a pair, that pair makes ZERO
         requests — the loop just polls its own demand registry cheaply.
       - bot.py calls register_demand()/unregister_demand() every cycle
         (see auto_update_loop's decodo_market branch) — never per-poll,
         never per-user.
       - A pair only actually goes idle again after IDLE_GRACE_SECONDS
         (default 60s = "at least 1 minute") of having NO demand at all —
         this absorbs brief gaps (e.g. mid-redeploy resume, or one user
         stopping right as another starts) without flapping the
         collector on and off.
       - The moment demand reappears for an idle pair, its status flips
         to 'starting' immediately and an internal wake event nudges the
         loop to fetch on its very next tick rather than waiting out a
         full idle-poll interval — so the "first request is a little
         slower" cold start is as short as practically possible, and
         every cycle after that is at full 10s speed.
  10-12. On a failed fetch, the snapshot's price/nickname/ad_id/fetched_at
     are left completely untouched — only `status` and `last_error`
     change. The next successful cycle is what actually replaces them.

CONCURRENCY: start_direct_market_collector() is idempotent — a second
call is a harmless no-op (logged), guarded by _start_lock. Within the one
loop that does run, each pair's fetch is awaited before starting the
next, and the whole cycle is awaited before sleeping — there is no path
by which two fetches for the same pair can ever be in flight at once.

DECODO ENV VARS (required):
    DECODO_USERNAME   — Decodo proxy username
    DECODO_PASSWORD   — Decodo proxy password
    DECODO_HOST       — the host/IP Decodo gave you for this proxy
    DECODO_PORT       — the port Decodo gave you for this proxy
Optional:
    DIRECT_MARKET_REFRESH_SECONDS     — default 2 (active-pair cadence)
    DIRECT_MARKET_IDLE_POLL_SECONDS   — default 3  (idle-check cadence
                                         while NOTHING has demand)
    DIRECT_MARKET_IDLE_GRACE_SECONDS  — default 60 (how long a pair keeps
                                         being refreshed after its last
                                         demand signal, before it's
                                         actually treated as idle)
    DIRECT_MARKET_BTC_NGN_AMOUNT      — default "200000" (matches the
                                         confirmed-working test payload)
    DIRECT_MARKET_USDT_USD_AMOUNT     — default "50"
    DIRECT_MARKET_ETH_NGN_AMOUNT      — default "200000" (NGN trade-size
                                         filter, same as BTC/NGN)
Credentials are read from the environment only — never logged, never
hardcoded.
"""

import os
import json
import time
import logging
import threading
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

import requests

logger = logging.getLogger(__name__)

BYBIT_ITEM_ONLINE_URL = "https://www.bybit.com/x-api/fiat/otc/item/online"

# ─────────────────────────────────────────
# Decodo ISP proxy credentials (env only — never hardcoded, never logged)
# ─────────────────────────────────────────
_DECODO_USERNAME = os.getenv("DECODO_USERNAME", "").strip()
_DECODO_PASSWORD = os.getenv("DECODO_PASSWORD", "").strip()
_DECODO_HOST     = os.getenv("DECODO_HOST", "").strip()
_DECODO_PORT     = os.getenv("DECODO_PORT", "").strip()


def _decodo_proxies():
    """Returns the {'http':..., 'https':...} proxies dict for requests, or
    None if Decodo isn't fully configured (logged ONCE, not every cycle,
    so a misconfigured deploy doesn't spam the log every 10 seconds)."""
    if not (_DECODO_USERNAME and _DECODO_PASSWORD and _DECODO_HOST and _DECODO_PORT):
        if not _decodo_proxies._warned:
            logger.error(
                "[DirectMarket] Decodo proxy not configured — set DECODO_USERNAME, "
                "DECODO_PASSWORD, DECODO_HOST and DECODO_PORT. Decodo Market mode "
                "will keep failing until these are set."
            )
            _decodo_proxies._warned = True
        return None
    proxy_url = f"http://{_DECODO_USERNAME}:{_DECODO_PASSWORD}@{_DECODO_HOST}:{_DECODO_PORT}"
    return {"http": proxy_url, "https": proxy_url}
_decodo_proxies._warned = False


# ─────────────────────────────────────────
# Pair configuration — adding a new pair is just a new entry here.
# side="0" + sortStrategyCode="DEFAULT_BUY" matches the confirmed-working
# BTC/NGN payload; both pairs use the site's "sell" page, so the same
# side/sort convention applies to USDT/USD too (mirrors market_collector.
# py's PAIR_CONFIGS, which points both pairs at .../sell/<PAIR> for the
# same reason).
# ─────────────────────────────────────────
PAIR_CONFIGS = {
    "BTC_NGN": {
        "token_id":    "BTC",
        "currency_id": "NGN",
        "referer":     "https://www.bybit.com/en/p2p/sell/BTC/NGN",
        "side":        "0",
        "amount":      os.getenv("DIRECT_MARKET_BTC_NGN_AMOUNT", "200000") or "200000",
    },
    "USDT_USD": {
        "token_id":    "USDT",
        "currency_id": "USD",
        "referer":     "https://www.bybit.com/en/p2p/sell/USDT/USD",
        "side":        "0",
        "amount":      os.getenv("DIRECT_MARKET_USDT_USD_AMOUNT", "50") or "50",
    },
    # ETH/NGN — same "sell" page convention (side="0") as BTC/NGN. `amount`
    # is the NGN trade-size filter (same meaning as BTC/NGN's), so it
    # defaults to the same 200000.
    "ETH_NGN": {
        "token_id":    "ETH",
        "currency_id": "NGN",
        "referer":     "https://www.bybit.com/en/p2p/sell/ETH/NGN",
        "side":        "0",
        "amount":      os.getenv("DIRECT_MARKET_ETH_NGN_AMOUNT", "200000") or "200000",
    },
    # USDT/NGN and USDC/NGN — Quick Market copies the SELL page's Rank #1
    # (side "0", like every pair above) but only edits while it is cheaper
    # than the BUY page's Rank #1 (the "profit gate", see get_profit_gate()).
    # The "<PAIR>_BUY" entries are companion feeds: they are fetched whenever
    # their main pair is wanted, never registered for demand themselves, and
    # direct_market_pair_key() never returns them.
    # NOTE: the buy page's sort code is not verified live — if the BUY feed
    # looks wrong in the logs, set DIRECT_MARKET_BUY_SORT_STRATEGY.
    "USDT_NGN": {
        "token_id":    "USDT",
        "currency_id": "NGN",
        "referer":     "https://www.bybit.com/en/p2p/sell/USDT/NGN",
        "side":        "0",
        "amount":      os.getenv("DIRECT_MARKET_USDT_NGN_AMOUNT", "200000") or "200000",
        "profit_gate": "USDT_NGN_BUY",
    },
    "USDT_NGN_BUY": {
        "token_id":    "USDT",
        "currency_id": "NGN",
        "referer":     "https://www.bybit.com/en/p2p/buy/USDT/NGN",
        "side":        "1",
        "amount":      os.getenv("DIRECT_MARKET_USDT_NGN_AMOUNT", "200000") or "200000",
        "sort_strategy": os.getenv("DIRECT_MARKET_BUY_SORT_STRATEGY", "DEFAULT_SELL") or "DEFAULT_SELL",
        "companion_of": "USDT_NGN",
    },
    "USDC_NGN": {
        "token_id":    "USDC",
        "currency_id": "NGN",
        "referer":     "https://www.bybit.com/en/p2p/sell/USDC/NGN",
        "side":        "0",
        "amount":      os.getenv("DIRECT_MARKET_USDC_NGN_AMOUNT", "200000") or "200000",
        "profit_gate": "USDC_NGN_BUY",
    },
    "USDC_NGN_BUY": {
        "token_id":    "USDC",
        "currency_id": "NGN",
        "referer":     "https://www.bybit.com/en/p2p/buy/USDC/NGN",
        "side":        "1",
        "amount":      os.getenv("DIRECT_MARKET_USDC_NGN_AMOUNT", "200000") or "200000",
        "sort_strategy": os.getenv("DIRECT_MARKET_BUY_SORT_STRATEGY", "DEFAULT_SELL") or "DEFAULT_SELL",
        "companion_of": "USDC_NGN",
    },
}

REFRESH_SECONDS    = int(os.getenv("DIRECT_MARKET_REFRESH_SECONDS", "2") or 2)
IDLE_POLL_SECONDS  = int(os.getenv("DIRECT_MARKET_IDLE_POLL_SECONDS", "3") or 3)
IDLE_GRACE_SECONDS = int(os.getenv("DIRECT_MARKET_IDLE_GRACE_SECONDS", "60") or 60)

_STATUS_IDLE     = "idle"        # collector hasn't started yet
_STATUS_STARTING = "starting"    # loop started, first fetch for this pair not done yet
_STATUS_OK       = "ok"
_STATUS_ERROR    = "error"

_USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
               "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36")


def _empty_snapshot() -> dict:
    return {
        "latest_price":        None,
        "latest_rank1_ad_id":  None,
        "latest_nickname":     None,
        "fetched_at":          None,
        "last_error":          None,
        "status":              _STATUS_IDLE,
        "since_mono":          None,   # time.monotonic() when this pair entered
                                        # 'starting' — lets a caller tell a normal
                                        # startup cold-start apart from a stuck feed
    }


# ── Bybit price-rotation tracker (analytics only) ────────────────────────
# Bybit re-shuffles the Rank #1 price on a schedule: for a minute or two the
# price keeps changing, then it settles and stays put until the next rotation.
# A "burst" = ROT_MIN_CHANGES+ price changes where each follows the previous
# one within ROT_CLUSTER_GAP_SECS. When the burst has been quiet for that long,
# its LAST change is recorded as the update time. Two updates seen in one
# uninterrupted watch window give the cycle length (1h, 30m, ...), which
# projects the next one. Purely read-only: it never affects pricing.
ROT_CLUSTER_GAP_SECS = int(os.getenv("DIRECT_MARKET_ROT_GAP_SECS", "60") or 60)
ROT_MIN_CHANGES      = int(os.getenv("DIRECT_MARKET_ROT_MIN_CHANGES", "3") or 3)
ROT_MIN_SPACING_MIN  = 10      # two updates closer than this are the same one
ROT_CONTINUITY_SECS  = 30      # fetch gap bigger than this = we weren't watching
ROT_MAX_EVENTS       = 6

_rot_lock    = threading.Lock()
_rot_state   = {pair: {"events": [], "cluster": None, "last_ok_mono": None,
                       "window_start": None, "last_price": None}
                for pair in PAIR_CONFIGS}
_rot_persist = {"save": None}


def set_rotation_persistence(load_fn, save_fn):
    """bot.py hands in db.load_market_rotation / db.save_market_rotation so the
    recorded updates survive redeploys. Safe to call once at startup."""
    _rot_persist["save"] = save_fn
    for pair in PAIR_CONFIGS:
        try:
            ev = load_fn(pair) or []
            ev = [e for e in ev if isinstance(e, dict) and e.get("end") and e.get("window")]
            with _rot_lock:
                _rot_state[pair]["events"] = ev[-ROT_MAX_EVENTS:]
        except Exception as e:
            logger.warning(f"[DirectMarket] could not load rotation history for {pair}: {e}")


def _parse_dt(v):
    try:
        return datetime.fromisoformat(v)
    except Exception:
        return None


def _rot_record(pair_key, end_dt, window_dt):
    st = _rot_state[pair_key]
    if st["events"]:
        prev = _parse_dt(st["events"][-1]["end"])
        if prev and (end_dt - prev).total_seconds() < ROT_MIN_SPACING_MIN * 60:
            return
    st["events"].append({"end": end_dt.isoformat(), "window": window_dt.isoformat()})
    st["events"] = st["events"][-ROT_MAX_EVENTS:]
    logger.info(f"[DirectMarket] {pair_key} Bybit price rotation recorded — settled at {end_dt.isoformat()}")
    save = _rot_persist.get("save")
    if save:
        try:
            save(pair_key, list(st["events"]))
        except Exception as e:
            logger.warning(f"[DirectMarket] could not save rotation history for {pair_key}: {e}")


def _rot_observe(pair_key, price, now_utc, now_mono):
    """Feed every successful fetch. Never raises into the collector."""
    try:
        with _rot_lock:
            st  = _rot_state[pair_key]
            gap = None if st["last_ok_mono"] is None else now_mono - st["last_ok_mono"]
            st["last_ok_mono"] = now_mono
            if gap is None or gap > ROT_CONTINUITY_SECS:
                st["cluster"]      = None          # we weren't watching — can't trust a burst
                st["window_start"] = now_utc
                st["last_price"]   = price
                return
            cl = st["cluster"]
            if cl and (now_utc - cl["last_change"]).total_seconds() >= ROT_CLUSTER_GAP_SECS:
                if cl["changes"] >= ROT_MIN_CHANGES:
                    _rot_record(pair_key, cl["last_change"], st["window_start"])
                st["cluster"] = cl = None
            if st["last_price"] is not None and price != st["last_price"]:
                if cl is None:
                    st["cluster"] = {"last_change": now_utc, "changes": 1}
                else:
                    cl["last_change"] = now_utc
                    cl["changes"]    += 1
            st["last_price"] = price
    except Exception as e:
        logger.warning(f"[DirectMarket] rotation tracker error for {pair_key}: {e}")


def _infer_interval_min(events):
    """Cycle length in minutes (rounded to 5), or None while still learning."""
    known, idx = None, None
    for i in range(len(events) - 1, 0, -1):
        a, b = events[i - 1], events[i]
        if a["window"] == b["window"]:
            da, db_ = _parse_dt(a["end"]), _parse_dt(b["end"])
            if da and db_:
                known = max(5, int(round(((db_ - da).total_seconds() / 60.0) / 5.0)) * 5)
                idx = i
                break
    if known is None:
        return None
    for j in range(idx + 1, len(events)):          # later events from another watch window
        da, db_ = _parse_dt(events[j - 1]["end"]), _parse_dt(events[j]["end"])
        if not da or not db_:
            return None
        d = (db_ - da).total_seconds() / 60.0
        k = max(1, int(round(d / known)))
        if abs(d - k * known) > max(8.0, known * 0.2):
            return None
    return known


def get_rotation_info(pair_key: str) -> dict:
    """{'last': aware-UTC dt|None, 'interval_min': int|None, 'next': dt|None,
        'projected': bool, 'updates': int, 'rotating': bool}"""
    with _rot_lock:
        st = _rot_state.get(pair_key)
        if not st:
            return {"last": None, "interval_min": None, "next": None,
                    "projected": False, "updates": 0, "rotating": False}
        events   = list(st["events"])
        cl       = st["cluster"]
        rotating = bool(cl and cl["changes"] >= ROT_MIN_CHANGES)
    last = _parse_dt(events[-1]["end"]) if events else None
    interval = _infer_interval_min(events) if len(events) >= 2 else None
    nxt, projected = None, False
    if last and interval:
        nxt = last + timedelta(minutes=interval)
        now = datetime.now(timezone.utc)
        if nxt < now:
            n = int((now - nxt).total_seconds() // (interval * 60)) + 1
            nxt += timedelta(minutes=interval * n)
            projected = True
    return {"last": last, "interval_min": interval, "next": nxt,
            "projected": projected, "updates": len(events), "rotating": rotating}


_lock = threading.Lock()
_snapshots: dict = {pair: _empty_snapshot() for pair in PAIR_CONFIGS}

_start_lock = threading.Lock()
_collector_started = False

# ── Demand registry ──
# {(chat_id, slot_idx): pair_key} — one entry per currently-running ad
# slot that's in "decodo_market" ("Quick Market") mode. bot.py's
# auto_update_loop calls register_demand()/unregister_demand() every
# cycle — never per-poll, never per-user Decodo session. This (plus
# _last_demand_mono below) is the ONLY thing that decides whether a pair
# is actively being refreshed or sitting idle making zero requests.
_demand: dict = {}
_last_demand_mono: dict = {pk: None for pk in PAIR_CONFIGS}   # last time ANY demand was seen for this pair

# Set whenever a pair transitions idle→wanted, so the main loop (which
# may be sleeping through an idle IDLE_POLL_SECONDS tick) wakes up and
# fetches on the very next iteration instead of waiting out the rest of
# that sleep. Plain asyncio.Event is safe here — register_demand() is
# only ever called from bot.py's own coroutines on the same event loop
# this collector runs on, never from a separate thread.
_wake_event = asyncio.Event()


def register_demand(chat_id, slot_idx, pair_key: str):
    with _lock:
        _demand[(chat_id, slot_idx)] = pair_key
        _last_demand_mono[pair_key]  = time.monotonic()
        snap = _snapshots.get(pair_key)
        if snap is not None and snap["status"] == _STATUS_IDLE:
            snap["status"]     = _STATUS_STARTING
            snap["since_mono"] = time.monotonic()
    try:
        _wake_event.set()
    except Exception:
        pass


def unregister_demand(chat_id, slot_idx):
    with _lock:
        _demand.pop((chat_id, slot_idx), None)


def _pair_wanted(pair_key: str) -> bool:
    """True if this pair currently has an active demand entry, OR had one
    recently enough (within IDLE_GRACE_SECONDS) to keep refreshing through
    a brief gap rather than immediately going idle and cold-starting again
    a moment later."""
    main = (PAIR_CONFIGS.get(pair_key) or {}).get("companion_of")
    if main:
        return _pair_wanted(main)      # companion feed follows its main pair
    with _lock:
        currently_active = pair_key in _demand.values()
        last_seen = _last_demand_mono.get(pair_key)
    if currently_active:
        return True
    if last_seen is None:
        return False
    return (time.monotonic() - last_seen) < IDLE_GRACE_SECONDS


def direct_market_pair_key(token_id: str, currency_id: str):
    """Map an ad's (tokenId, currencyId) to a supported collector pair key,
    or None if this ad's pair isn't one Decodo Market mode supports."""
    token = (token_id or "").strip().upper()
    currency = (currency_id or "").strip().upper()
    for key, cfg in PAIR_CONFIGS.items():
        if cfg.get("companion_of"):
            continue
        if cfg["token_id"] == token and cfg["currency_id"] == currency:
            return key
    return None


GATE_MAX_AGE_SECS = int(os.getenv("DIRECT_MARKET_GATE_MAX_AGE_SECS", "20") or 20)


def get_profit_gate(pair_key: str) -> dict:
    """USDT/NGN + USDC/NGN profit check. {"applies": False} for other pairs.
    Otherwise {"applies": True, "ok": True|False|None, "sell": Decimal|None,
    "buy": Decimal|None, "reason": str}. ok=True only when the SELL page's
    Rank #1 price is strictly LOWER than the BUY page's Rank #1 price; ok=None
    means one of the two feeds isn't ready/fresh (caller must not edit)."""
    buy_key = (PAIR_CONFIGS.get(pair_key) or {}).get("profit_gate")
    if not buy_key:
        return {"applies": False}
    sell, buy = get_direct_market_snapshot(pair_key), get_direct_market_snapshot(buy_key)
    out = {"applies": True, "ok": None, "sell": sell.get("latest_price"),
           "buy": buy.get("latest_price"), "reason": ""}
    now = datetime.now(timezone.utc)
    for name, sn in (("sell", sell), ("buy", buy)):
        if sn.get("status") != _STATUS_OK or sn.get("latest_price") is None or sn.get("fetched_at") is None:
            out["reason"] = f"{name} feed not ready"
            return out
        if (now - sn["fetched_at"]).total_seconds() > GATE_MAX_AGE_SECS:
            out["reason"] = f"{name} feed stale"
            return out
    out["ok"] = sell["latest_price"] < buy["latest_price"]
    return out


def get_direct_market_snapshot(pair_key: str) -> dict:
    """Read-only accessor for the shared cache. Always returns a dict
    (never raises). status is one of 'idle' | 'starting' | 'ok' | 'error'.

    When status is 'starting', the returned dict also carries
    'starting_elapsed_secs' — how long this pair has been warming up —
    so a caller can apply the same short cold-start grace period used
    elsewhere in the bot instead of alarming the user immediately."""
    with _lock:
        snap = _snapshots.get(pair_key)
        if snap is None:
            snap = _empty_snapshot()
        else:
            snap = dict(snap)   # shallow copy — callers never mutate shared state
    since_mono = snap.get("since_mono")
    snap["starting_elapsed_secs"] = (
        (time.monotonic() - since_mono)
        if (snap.get("status") == _STATUS_STARTING and since_mono is not None)
        else None
    )
    return snap


_DM_KEEPALIVE = (os.getenv("DIRECT_MARKET_KEEPALIVE", "1") or "1").strip() not in ("0", "false", "no")
_dm_sess_lock = threading.Lock()
_dm_sess = None


def _dm_session():
    """Shared keep-alive session for the price feeds (re-uses the proxy tunnel instead of
    a new TCP+TLS handshake per fetch). DIRECT_MARKET_KEEPALIVE=0 → one connection per fetch."""
    global _dm_sess
    if not _DM_KEEPALIVE:
        return requests
    with _dm_sess_lock:
        if _dm_sess is None:
            from requests.adapters import HTTPAdapter
            from http.cookiejar import DefaultCookiePolicy
            s = requests.Session()
            ad = HTTPAdapter(pool_connections=16, pool_maxsize=16, max_retries=0)
            s.mount("https://", ad)
            s.mount("http://", ad)
            s.cookies.set_policy(DefaultCookiePolicy(allowed_domains=[]))
            _dm_sess = s
        return _dm_sess


def _dm_session_reset():
    global _dm_sess
    with _dm_sess_lock:
        old, _dm_sess = _dm_sess, None
    try:
        if old is not None:
            old.close()
    except Exception:
        pass


def _fetch_pair_blocking(pair_key: str, cfg: dict):
    """Blocking network call — always run via run_in_executor, never
    directly on the event loop thread. Returns (price, ad_id, nickname)
    or raises on any failure (bad proxy config, timeout, HTTP error,
    unreadable body, empty items[])."""
    proxies = _decodo_proxies()
    if proxies is None:
        raise RuntimeError("Decodo proxy not configured (missing env vars)")

    body = {
        "userId": "",
        "tokenId": cfg["token_id"],
        "currencyId": cfg["currency_id"],
        "payment": [],
        "side": cfg["side"],
        "size": "10",
        "page": "1",
        "amount": str(cfg["amount"]),
        # All advertiser filters OFF so nothing is hidden from the ranking —
        # bulkMaker/vaMaker/canTrade = True were hiding some Rank #1 ads.
        "vaMaker": False,
        "authMaker": False,
        "bulkMaker": False,
        "canTrade": False,
        "verificationFilter": 0,
        "sortType": "OVERALL_RANKING",
        "sortStrategyCode": cfg.get("sort_strategy", "DEFAULT_BUY"),
        "paymentPeriod": [],
        "itemRegion": 1,
        "countryCode": "",
        "tradeWith": False,
    }
    headers = {
        "Content-Type": "application/json;charset=UTF-8",
        "Origin": "https://www.bybit.com",
        "Referer": cfg["referer"],
        "User-Agent": _USER_AGENT,
        "Accept": "application/json",
        "Accept-Language": "en",
    }
    # Deliberately no X-BAPI-SOURCE / X-BAPI-TRACE-ID — confirmed locally
    # that the successful browser request sent those as None, so adding
    # them here would deviate from the proven-working request shape.
    try:
        resp = _dm_session().post(BYBIT_ITEM_ONLINE_URL, json=body, headers=headers,
                                  proxies=proxies, timeout=15)
        resp.raise_for_status()
    except Exception:
        _dm_session_reset()     # drop pinned connections so the next try gets a fresh proxy IP
        raise
    try:
        from bybit import net_note
        net_note("decodo-proxy→bybit-web", 300 + len(json.dumps(body)) + sum(len(k) + len(v) for k, v in headers.items()),
                 len(resp.content or b""))
    except Exception:
        pass
    data = resp.json()
    items = ((data or {}).get("result") or {}).get("items") or []
    if not items:
        raise RuntimeError(f"no items[] in response (result keys: {list((data or {}).get('result') or {}).keys()})")

    top = items[0]
    price = Decimal(str(top["price"]))
    return price, top.get("id"), top.get("nickName")


PARALLEL_FETCH = (os.getenv("DIRECT_MARKET_PARALLEL", "1") or "1").strip() not in ("0", "false", "no")
_FETCH_POOL = ThreadPoolExecutor(max_workers=8, thread_name_prefix="dm-fetch")


async def _refresh_pair(pair_key: str, cfg: dict):
    """Fetch one pair and store its snapshot. Never raises."""
    t0 = time.monotonic()
    try:
        price, ad_id, nickname = await asyncio.get_event_loop().run_in_executor(
            _FETCH_POOL, _fetch_pair_blocking, pair_key, cfg
        )
        with _lock:
            _snapshots[pair_key].update({
                "latest_price":       price,
                "latest_rank1_ad_id": ad_id,
                "latest_nickname":    nickname,
                "fetched_at":         datetime.now(timezone.utc),
                "last_error":         None,
                "status":             _STATUS_OK,
            })
        if not cfg.get("companion_of"):
            _rot_observe(pair_key, price, datetime.now(timezone.utc), time.monotonic())
        logger.info(
            f"[DirectMarket] {pair_key} refreshed — price={price} "
            f"nickname={nickname} ad_id={ad_id} took={time.monotonic() - t0:.2f}s"
        )
    except (InvalidOperation, KeyError, Exception) as e:
        with _lock:
            # latest_price / latest_rank1_ad_id / latest_nickname /
            # fetched_at are DELIBERATELY left untouched here — a
            # transient failure must never wipe out a valid last
            # snapshot. Only status/last_error change.
            _snapshots[pair_key]["last_error"] = str(e)
            _snapshots[pair_key]["status"]     = _STATUS_ERROR
        logger.warning(f"[DirectMarket] {pair_key} fetch failed — keeping last snapshot: {e}")


async def start_direct_market_collector():
    """ONE shared background task — call once at bot startup. A second
    call is a safe, logged no-op; it never spins up a second loop.

    Makes ZERO requests until the first pair gets demand — see
    register_demand(). Boots with every pair sitting at status 'idle'."""
    global _collector_started
    with _start_lock:
        if _collector_started:
            logger.warning("[DirectMarket] start_direct_market_collector() called again — already running, ignoring")
            return
        _collector_started = True

    logger.info(
        f"[DirectMarket] collector ready (idle — zero requests) for {list(PAIR_CONFIGS)}; "
        f"will refresh every {REFRESH_SECONDS}s per pair once something asks for it, "
        f"and go idle again after {IDLE_GRACE_SECONDS}s with no demand"
    )

    while True:
        cycle_start = time.monotonic()
        any_active = False

        wanted = []
        for pair_key, cfg in PAIR_CONFIGS.items():
            if not _pair_wanted(pair_key):
                # Nobody wants this pair (and hasn't recently enough) —
                # skip it completely. This is the whole point: zero
                # Decodo/Bybit requests while idle.
                with _lock:
                    snap = _snapshots[pair_key]
                    if snap["status"] != _STATUS_IDLE:
                        logger.info(f"[DirectMarket] {pair_key} idle — no demand for {IDLE_GRACE_SECONDS}s+, pausing requests")
                        snap["status"]     = _STATUS_IDLE
                        snap["since_mono"] = None
                continue
            wanted.append((pair_key, cfg))

        any_active = bool(wanted)
        if wanted:
            # All wanted pairs are fetched AT THE SAME TIME (own thread pool).
            # One-after-another, each ~0.4s fetch pushed the cycle past
            # REFRESH_SECONDS once 5+ feeds were live (USDT/NGN + USDC/NGN each
            # add a buy-page feed), so every snapshot got older than 2s.
            if PARALLEL_FETCH:
                await asyncio.gather(*[_refresh_pair(pk, cfg) for pk, cfg in wanted])
            else:                       # DIRECT_MARKET_PARALLEL=0 → old one-by-one behaviour
                for pk, cfg in wanted:
                    await _refresh_pair(pk, cfg)

        _wake_event.clear()
        if not any_active:
            # Completely idle right now — sleep the short idle-poll
            # interval, but wake up immediately (not at the end of it) if
            # register_demand() fires in the meantime, so a brand-new
            # "Quick Market" ad gets its very first fetch as fast as
            # possible instead of waiting out a stale sleep.
            try:
                await asyncio.wait_for(_wake_event.wait(), timeout=IDLE_POLL_SECONDS)
            except asyncio.TimeoutError:
                pass
            continue

        elapsed = time.monotonic() - cycle_start
        # If a round overran REFRESH_SECONDS, start the next one almost at once.
        # (A fixed 1.0s floor here turned a 2.1s round into a 3.1s snapshot gap.)
        await asyncio.sleep(max(0.1, REFRESH_SECONDS - elapsed))

"""
bybit.py — Bybit P2P API wrapper.

MULTI-USER SAFE: Every function that calls the Bybit API accepts an optional
`creds` parameter: {"key": "...", "secret": "..."}.

  - If creds is supplied → use those keys for this call only.
  - If creds is None     → fall back to the active env account (admin use).

This eliminates the shared-global credential bug where User A's keys would
overwrite the globals and corrupt User B's (or admin's) session.

Usage in bot.py:
    creds = get_user_creds(user_id, slot)   # loads from DB for this user/slot
    result = get_ad_details(ad_id, creds=creds)
"""

import time
import threading
import hmac
import hashlib
import requests
import json
import logging
import uuid
import os
from decimal import Decimal
from http.cookiejar import DefaultCookiePolicy
from urllib.parse import urlparse
from requests.adapters import HTTPAdapter
from config import BYBIT_ACCOUNTS

logger = logging.getLogger(__name__)

BASE_URL = "https://api.bybit.com"

# ─────────────────────────────────────────────────────────────────────────
# Fixed-IP relay (optional)
# ─────────────────────────────────────────────────────────────────────────
# Render (and most PaaS platforms) don't give you a static outbound IP on
# the base plan — egress comes from a shared, rotating pool, which breaks
# Bybit's IP whitelist every time it rotates. The fix isn't listing more
# IPs (Bybit caps the whitelist at 100 entries; Render's shared ranges are
# ~500+ possible IPs — no combination of "which ones to list" solves that
# math). The fix is routing Bybit traffic through ONE small box you
# control with its own fixed IP (e.g. a small Vultr instance running a
# lightweight forward proxy) — Bybit only ever sees THAT IP, forever,
# regardless of what Render's IP does.
#
# Set BYBIT_PROXY_URL as an env var once that box exists, e.g.:
#   BYBIT_PROXY_URL=http://youruser:yourpass@203.0.113.5:8888
# Every authenticated request below then routes through it automatically.
# Leave it unset and nothing changes — this is a complete no-op until
# configured.
_BYBIT_PROXY_URL = os.getenv("BYBIT_PROXY_URL", "").strip()
BYBIT_PROXY_URL  = _BYBIT_PROXY_URL   # public alias — bot.py reads this to build a per-user proxy_url

# ─────────────────────────────────────────
# Active env account index (admin switching)
# Used ONLY when creds=None (admin/env mode)
# ─────────────────────────────────────────
_active_index = 0


def set_active_account(index: int):
    """Switch the active ENV account (admin only). Does NOT affect user creds."""
    global _active_index
    if BYBIT_ACCOUNTS and 0 <= index < len(BYBIT_ACCOUNTS):
        _active_index = index
        logger.info(f"[Bybit] Env active account → {BYBIT_ACCOUNTS[index]['label']}")


def get_active_account() -> dict:
    if not BYBIT_ACCOUNTS:
        return {"label": "No env account", "key": "", "secret": ""}
    return BYBIT_ACCOUNTS[_active_index]


def get_all_accounts() -> list:
    return BYBIT_ACCOUNTS  # may be empty — callers must handle []


def _resolve_creds(creds: dict | None) -> tuple[str, str]:
    """
    Return (api_key, api_secret) for a call.
    - If creds dict provided and non-empty → use it (per-user DB keys).
    - Otherwise → use active env account (admin/fallback).
    - If env account is also missing → return ("", "") so the API call
      fails with an auth error rather than a crash. The error will be
      surfaced to the user as a retCode != 0 response.
    """
    if creds and creds.get("key") and creds.get("secret"):
        return creds["key"].strip(), creds["secret"].strip()
    if BYBIT_ACCOUNTS:
        env = BYBIT_ACCOUNTS[_active_index]
        return env["key"], env["secret"]
    logger.warning("[Bybit] _resolve_creds: no creds supplied and no env account configured")
    return "", ""


# ─────────────────────────────────────────
# Max/Min float pct per currency and coin
# ─────────────────────────────────────────
MAX_FLOAT_PCT = {
    "NGN": {"BTC": 111, "ETH": 111, "USDT": 110, "USDC": 110},
    "USD": {"BTC": 131, "ETH": 131, "USDT": 120, "USDC": 120},
    "GHS": {"BTC": 130, "ETH": 130},
    "GBP": {"BTC": 130, "ETH": 130},
    "EUR": {"BTC": 125, "ETH": 125},
    "RUB": {"BTC": 120, "ETH": 120},
    "KES": {"BTC": 130, "ETH": 130},
}

MIN_FLOAT_PCT = {
    "NGN": {"BTC": 0, "ETH": 0, "USDT": 0, "USDC": 0},
    "USD": {"BTC": 0, "ETH": 0, "USDT": 0, "USDC": 0},
    "GHS": {"BTC": 70, "ETH": 70},
    "GBP": {"BTC": 70, "ETH": 70},
    "EUR": {"BTC": 75, "ETH": 75},
    "RUB": {"BTC": 80, "ETH": 80},
    "KES": {"BTC": 70, "ETH": 70},
}

NEEDS_LOCAL_REF = {"GHS", "GBP", "EUR", "RUB", "KES"}


def get_max_float_pct(currency_id: str, token_id: str) -> int:
    return MAX_FLOAT_PCT.get(currency_id.upper(), {}).get(token_id.upper(), 110)


def get_min_float_pct(currency_id: str, token_id: str) -> int:
    return MIN_FLOAT_PCT.get(currency_id.upper(), {}).get(token_id.upper(), 0)


def currency_needs_ref(currency_id: str) -> bool:
    return currency_id.upper() in NEEDS_LOCAL_REF


# ─────────────────────────────────────────
# Minimum PRICE gap for same-float multi-ad setups
# ─────────────────────────────────────────
# Multiple ads on the exact same (currency, coin) pair are now allowed to
# use the SAME floating % (or fixed base) — Bybit doesn't reject on % or
# starting price alone, it rejects when the *final posted prices* land too
# close together. So instead of forcing distinct floats, the bot keeps
# each ad's actual price at least this far apart, in the currency's own
# units, adjusting automatically (see _resolve_price_collision in bot.py).
# ₦7,000 / $5 confirmed via manual testing against Bybit directly (Aug
# 2026) — the old ₦5,000/$3 gap is no longer accepted between two ads on
# the same pair. With 3 ads on the same pair, Ad 2 sits gap below Ad 1,
# and Ad 3's own collision check then finds it's still too close to Ad 2's
# already-adjusted price and gets pushed a further gap below THAT — so
# Ad 3 naturally lands at 2x gap below Ad 1 (₦14,000 / $10) without any
# separate per-rank table, purely from _resolve_price_collision's
# cascading single-pass resolution in bot.py.
MIN_PRICE_GAP = {
    "NGN": Decimal("12600"),
    "USD": Decimal("9"),
    "GHS": Decimal("50"),
    "GBP": Decimal("50"),
    "EUR": Decimal("50"),
    "RUB": Decimal("500"),
    "KES": Decimal("500"),
}
DEFAULT_MIN_PRICE_GAP = Decimal("100")


# Stablecoins trade close to 1:1 with the local fx rate — a flat currency
# amount would be the wrong scale entirely (₦5,000 is enormous next to a
# ~₦1,600 USDT price, but tiny next to an ₦84,000,000 BTC price). So for
# USDT/USDC specifically, the gap is 1% of the actual price instead — this
# is the one place the original "1% rule" still applies, matching how
# these pairs are actually used (Fixed Mode, per the docs). BTC/ETH keep
# the flat currency-amount gap above, calibrated for their much larger
# price scale.
STABLECOIN_TOKENS  = {"USDT", "USDC"}
STABLECOIN_GAP_PCT = Decimal("0.01")   # 1% of price


def get_min_price_gap(currency_id: str, token_id: str = "", reference_price=None) -> Decimal:
    if token_id.upper() in STABLECOIN_TOKENS and reference_price:
        try:
            pct_gap = Decimal(str(reference_price)) * STABLECOIN_GAP_PCT
            if pct_gap > 0:
                return pct_gap.quantize(Decimal("0.01"))
        except Exception:
            pass
    return MIN_PRICE_GAP.get(currency_id.upper(), DEFAULT_MIN_PRICE_GAP)


# ─────────────────────────────────────────
# Multi-ad safety validation (up to 3 ads per user)
# ─────────────────────────────────────────
# Two independent guardrails, both enforced at INPUT time (when the user
# sets a value) rather than at submit time — this avoids any race between
# ─────────────────────────────────────────
# Multi-ad safety validation (up to 3 ads per user)
# ─────────────────────────────────────────
# Two independent guardrails, both enforced at INPUT time (when the user
# sets a value) rather than at submit time:
#   1. Bybit's own min/max floating % bounds per currency/coin (already
#      encoded in MAX_FLOAT_PCT / MIN_FLOAT_PCT above).
#   2. Update interval floor — see validate_interval below.
#
# NOTE: ads on the same pair are now allowed to use the SAME floating %
# (this used to be blocked by a 1-percentage-point gap requirement here —
# that's been removed). Bybit doesn't actually reject on matching %, it
# rejects when the final POSTED PRICES land too close together, so that's
# handled at the price level instead, live, right before each submission —
# see _resolve_price_collision() in bot.py.
MIN_AD_INTERVAL_MINUTES = 2
MAX_ADS_PER_USER = 3

# USDT/USD is the one pair allowed to run far tighter than the 2-minute
# floor. Two reasons it's safe there and nowhere else:
#   1. It's an ad_copy pair — it only ever submits an edit when the
#      dominant market price actually CHANGES. A fast poll is a read, not
#      a write, so the 10-edits-per-5-minutes-per-ad write limit isn't
#      the binding constraint it is for floating-mode BTC ads.
#   2. USDT/USD barely moves compared to BTC, so those price changes are
#      rare — polling often mostly confirms "nothing changed, skip".
MIN_USDT_INTERVAL_SECONDS = 5

# BTC/NGN in AD COPY mode only. Same reasoning as USDT/USD above — it's a
# copy mode, so a fast cycle is mostly reads and it only submits an edit
# when a new leading price actually appears in the tracked band. Floating
# BTC/NGN ads are unaffected and still sit behind the 2-minute floor.
MIN_BTC_NGN_ADCOPY_INTERVAL_SECONDS = 3

# QUICK MARKET mode only (BTC/NGN, ETH/NGN, USDT/USD). The loop reads the
# in-memory Rank #1 snapshot (no network) and only calls edit when that
# price differs from the ad's current price, so a 1s cycle is cheap.
MIN_QUICK_MARKET_INTERVAL_SECONDS = 1


# ─────────────────────────────────────────
# 📉 Down Price monitoring (floating mode only)
# ─────────────────────────────────────────
# After Fast Update RAISES a floating ad's price, Bybit restarts its own
# edit timer for that ad. Editing again before the market has actually
# fallen is wasted/unsafe, so the scheduled cycle's countdown is held back
# until the underlying spot price has dropped by the user's own "Down
# Price" amount from the reference price recorded at that Fast Update.
# (currency, token) pairs it applies to — USD/BTC and USD/ETH for now.
DOWN_PRICE_PAIRS = {("USD", "BTC"), ("USD", "ETH"), ("NGN", "BTC")}
MAX_DOWN_PRICE   = Decimal("100000")
MAX_DOWN_PRICE_NGN = Decimal("100000000")   # NGN/BTC trades at ~₦94M, so ₦ amounts are far larger than $ amounts


def validate_down_price(value, currency: str = "USD") -> tuple[bool, str, "Decimal | None"]:
    """Validate a user-entered Down Price threshold (a positive amount in the
    ad's own currency — $ for USD ads, ₦ for NGN ads). Returns
    (ok, error_message, Decimal_value)."""
    is_ngn = str(currency).upper() == "NGN"
    sym    = "₦" if is_ngn else "$"
    cap    = MAX_DOWN_PRICE_NGN if is_ngn else MAX_DOWN_PRICE
    example = "<code>1500000</code> or <code>2500000.5</code>" if is_ngn else "<code>10</code> or <code>7.5</code>"
    try:
        val = Decimal(str(value).strip().lstrip(sym).replace(",", ""))
    except Exception:
        return False, f"❌ Send a positive {sym} amount like {example}.", None
    if val <= 0:
        return False, "❌ Down Price must be greater than 0.", None
    if val > cap:
        return False, f"❌ Down Price can't be more than <code>{cap}</code>.", None
    return True, "", val


def validate_interval(minutes) -> tuple[bool, str]:
    """Reject any update interval below the safe floor. Keeping this at
    2 minutes minimum, even for a single ad, keeps every combination of
    up to 3 concurrent ads well under Bybit's 10-edits-per-5-minutes-per-ad
    limit and the 5-requests/second account-wide write limit."""
    try:
        val = int(minutes)
    except (TypeError, ValueError):
        return False, "❌ Interval must be a whole number of minutes."
    if val < MIN_AD_INTERVAL_MINUTES:
        return False, (
            f"❌ Minimum update interval is {MIN_AD_INTERVAL_MINUTES} minutes — "
            f"this keeps every ad safely within Bybit's rate limits, "
            f"especially when running more than one ad at once."
        )
    return True, ""


def validate_interval_seconds(seconds, floor: int = MIN_USDT_INTERVAL_SECONDS) -> tuple[bool, str]:
    """Seconds-based interval validation for the copy modes. `floor` is
    5s for USDT/USD and 3s for BTC/NGN Ad Copy. Above the floor the user
    can pick anything (60s, 600s for 10 minutes, etc.)."""
    try:
        val = int(seconds)
    except (TypeError, ValueError):
        return False, "❌ Interval must be a whole number of seconds."
    if val < floor:
        return False, (
            f"❌ Minimum interval for this ad is {floor} seconds. "
            f"Enter {floor} or higher (e.g. <code>{floor}</code>, "
            f"<code>60</code>, <code>300</code>)."
        )
    return True, ""


def validate_float_pct(currency_id: str, token_id: str, new_pct, other_active_pcts: list = None) -> tuple[bool, str]:
    """
    Validate a floating-mode percentage BEFORE it's saved to an ad slot.
    Only checks it against Bybit's allowed min/max for this currency/coin
    — matching another active ad's % is explicitly ALLOWED now (see note
    above). other_active_pcts is accepted-but-unused so existing call
    sites don't need to change; kept for signature compatibility.

    Returns (ok, error_message) — error_message is "" when ok is True.
    """
    try:
        pct = float(new_pct)
    except (TypeError, ValueError):
        return False, "❌ Floating % must be a number."

    lo = get_min_float_pct(currency_id, token_id)
    hi = get_max_float_pct(currency_id, token_id)
    if pct < lo or pct > hi:
        return False, f"❌ {token_id}/{currency_id} floating % must be between {lo}% and {hi}%."

    return True, ""


# ─────────────────────────────────────────
# Payment type map
# ─────────────────────────────────────────
PAYMENT_TYPE_MAP = {
    "470": "PalmPay", "500": "Kuda", "520": "Opay", "522": "Paycom / Opay",
    "528": "PAGA", "14": "Bank Transfer", "62": "Moniepoint",
    "377": "Balance", "583": "OPay", "576": "Wema Bank", "575": "Zenith Bank",
    "574": "GTBank", "573": "Access Bank", "572": "First Bank",
    "571": "UBA", "570": "Sterling Bank",
}


def get_payment_name(payment_type) -> str:
    return PAYMENT_TYPE_MAP.get(str(payment_type), f"Type {payment_type}")


# ─────────────────────────────────────────
# 🔌 Shared keep-alive HTTP session + traffic counters
# ─────────────────────────────────────────
# Every call used to be a bare requests.get/post — a brand-new TCP + TLS handshake
# each time. On a 0.5-CPU Render instance, 30-40 simultaneous handshakes during a
# market change exhausted the CPU quota, the whole process was throttled for
# seconds, signed requests arrived late (retCode 10002) and edits took 3-6s. One
# pooled session re-uses connections: far less CPU, fewer round trips, fewer bytes.
# BYBIT_HTTP_KEEPALIVE=0 restores the old one-connection-per-call behaviour.
HTTP_KEEPALIVE = (os.getenv("BYBIT_HTTP_KEEPALIVE", "1") or "1").strip() not in ("0", "false", "no")
_HTTP_POOL_SIZE = int(os.getenv("BYBIT_HTTP_POOL", "64") or 64)


def _make_session() -> "requests.Session":
    s = requests.Session()
    ad = HTTPAdapter(pool_connections=_HTTP_POOL_SIZE, pool_maxsize=_HTTP_POOL_SIZE, max_retries=0)
    s.mount("https://", ad)
    s.mount("http://", ad)
    # One session serves every user — never keep cookies between calls.
    s.cookies.set_policy(DefaultCookiePolicy(allowed_domains=[]))
    return s


_SESSION = _make_session()

_NET_LOCK  = threading.Lock()
_NET_STATS: dict = {}     # label -> [requests, est. bytes sent, bytes received]


def net_note(label: str, sent: int, recv: int):
    """Count one outbound call (est. HTTP payload bytes — TLS handshakes not included)."""
    with _NET_LOCK:
        e = _NET_STATS.setdefault(label, [0, 0, 0])
        e[0] += 1
        e[1] += int(sent)
        e[2] += int(recv)


def net_stats_pop() -> dict:
    """Return the counters since the last call and reset them."""
    with _NET_LOCK:
        out = {k: list(v) for k, v in _NET_STATS.items()}
        _NET_STATS.clear()
    return out


def http_request(method: str, url: str, **kw):
    """requests.request() through the shared keep-alive session, with traffic counting."""
    sent = 300 + sum(len(str(k)) + len(str(v)) + 4 for k, v in (kw.get("headers") or {}).items())
    body = kw.get("data")
    if body is not None:
        sent += len(body)
    elif kw.get("json") is not None:
        sent += len(json.dumps(kw["json"], separators=(",", ":")))
    if kw.get("params"):
        sent += len(str(kw["params"]))
    sender = _SESSION.request if HTTP_KEEPALIVE else requests.request
    t0 = time.monotonic()
    try:
        resp = sender(method, url, **kw)
    except requests.exceptions.ConnectionError as e:
        # A kept-alive socket the server already closed fails instantly with
        # "RemoteDisconnected" before our request was processed — safe to resend once.
        if HTTP_KEEPALIVE and time.monotonic() - t0 < 1.0 and any(
                k in str(e) for k in ("RemoteDisconnected", "Connection aborted", "Connection reset")):
            resp = sender(method, url, **kw)
        else:
            raise
    try:
        net_note(urlparse(url).netloc or "?", sent, len(resp.content or b""))
    except Exception:
        pass
    return resp


# ─────────────────────────────────────────
# 🔐 Signature — per-call credentials
# ─────────────────────────────────────────
def _generate_signature(api_key: str, api_secret: str, timestamp: str,
                         payload: str, recv_window: str = "5000") -> str:
    raw = f"{timestamp}{api_key}{recv_window}{payload}"
    return hmac.new(
        api_secret.encode("utf-8"),
        raw.encode("utf-8"),
        hashlib.sha256
    ).hexdigest()


def _get_headers(api_key: str, api_secret: str, payload: str = "") -> dict:
    timestamp   = str(int(time.time() * 1000))
    recv_window = "15000"   # was 5000 — a throttled server delayed signed requests past 5s (retCode 10002)
    sign        = _generate_signature(api_key, api_secret, timestamp, payload, recv_window)
    return {
        "X-BAPI-API-KEY":     api_key,
        "X-BAPI-TIMESTAMP":   timestamp,
        "X-BAPI-SIGN":        sign,
        "X-BAPI-RECV-WINDOW": recv_window,
        "Content-Type":       "application/json"
    }


def _read_rate_headers(response, endpoint: str) -> dict:
    """Bybit's per-endpoint rate-limit headers (X-Bapi-Limit = allowed per
    second, X-Bapi-Limit-Status = remaining now, X-Bapi-Limit-Reset-Timestamp
    = when the window resets, ms epoch)."""
    h = getattr(response, "headers", None) or {}
    def _num(name):
        v = h.get(name)
        try:
            return float(v) if v not in (None, "") else None
        except (TypeError, ValueError):
            return None
    limit, remaining, reset_ts = (_num("X-Bapi-Limit"),
                                  _num("X-Bapi-Limit-Status"),
                                  _num("X-Bapi-Limit-Reset-Timestamp"))
    reset_in = None
    if reset_ts is not None:
        reset_in = max(0.0, reset_ts / 1000.0 - time.time())
    return {"endpoint": endpoint,
            "limit": None if limit is None else int(limit),
            "remaining": None if remaining is None else int(remaining),
            "reset_in": reset_in}


def _rate_str(rate: dict) -> str:
    if not rate or rate.get("limit") is None:
        return "RATE headers: none"
    ri = rate.get("reset_in")
    return (f"RATE limit={rate['limit']}/s remaining={rate['remaining']} "
            f"reset_in={'?' if ri is None else f'{ri:.2f}s'}")


def parse_response(response, label=""):
    status = response.status_code
    text   = response.text or ""
    if not text.strip():
        logger.debug(f"[Bybit]{label} HTTP {status} | empty response")
        return {"retCode": -1, "retMsg": "Empty response — check IP whitelist"}
    if status == 404:
        logger.warning(f"[Bybit]{label} HTTP 404 — endpoint not found")
        return {"retCode": -1, "retMsg": "404 — endpoint not found"}
    if text.strip().startswith("<"):
        logger.warning(f"[Bybit]{label} HTTP {status} | CDN block")
        return {"retCode": -1, "retMsg": f"CDN block — HTTP {status}"}
    try:
        data = response.json()
        if "ret_code" in data and "retCode" not in data:
            data["retCode"] = data["ret_code"]
            data["retMsg"]  = data.get("ret_msg", "")
        ret_code = data.get("retCode", data.get("ret_code", -1))
        _ep = label.strip(" []").split(" ")[0]
        rate = _read_rate_headers(response, _ep)
        data["_rate"] = rate
        near_limit = rate.get("remaining") is not None and rate["remaining"] <= 1
        if ret_code != 0:
            logger.info(f"[Bybit]{label} HTTP {status} | retCode={ret_code} msg={data.get('retMsg','')!r} | {_rate_str(rate)}")
        elif _ep == "update" or near_limit:
            logger.info(f"[Bybit]{label} HTTP {status} | retCode=0 SUCCESS | {_rate_str(rate)}")
        else:
            logger.debug(f"[Bybit]{label} HTTP {status} | SUCCESS")
        if str(ret_code) == "10006" or status in (403, 429):
            logger.warning(f"[Bybit]{label} ⚠️ RATE LIMIT HIT on endpoint '{_ep}' (HTTP {status}) | {_rate_str(rate)}")
        return data
    except Exception as e:
        logger.error(f"[Bybit]{label} JSON parse error: {e} | body={text[:200]!r}")
        return {"retCode": -1, "retMsg": f"JSON error: {e}"}


def _resolve_proxies(creds: dict | None):
    """Per-call proxy override, for the Permanent IP feature. Deliberately
    has NO blanket fallback — this only ever activates when the caller's
    creds dict explicitly carries a "proxy_url" (set by bot.py's
    get_user_creds, based on THAT specific user's Permanent IP approval
    status, which is itself gated behind admin approval and tied to their
    Pro plan expiry). Every other call — which is to say, the vast
    majority of users — goes direct, exactly as it always has."""
    if creds and creds.get("proxy_url"):
        return {"http": creds["proxy_url"], "https": creds["proxy_url"]}
    return None


# ── Process-wide request counter (diagnostics for 10006) ──
# Bybit enforces limits per endpoint/key AND per source IP. On a shared host
# every user's traffic leaves from the same IP, so a 10006 can come from the
# IP's total volume rather than from this user's own edits. Logging how many
# requests the whole process sent in the last 1s / 5s whenever a 10006
# arrives shows which of the two it is.
from collections import deque as _deque
_req_times = _deque(maxlen=5000)
_req_times_lock = threading.Lock()

def _note_request():
    with _req_times_lock:
        _req_times.append(time.monotonic())

def _load_str() -> str:
    now = time.monotonic()
    with _req_times_lock:
        n1 = sum(1 for x in _req_times if now - x <= 1.0)
        n5 = sum(1 for x in _req_times if now - x <= 5.0)
    return f"process-wide load: {n1} req in last 1s, {n5} in last 5s (all users)"

def _log_if_10006(res: dict, endpoint: str, creds):
    if str(res.get("retCode", res.get("ret_code", -1))) == "10006":
        logger.warning(f"[Bybit]{_uid_tag(creds)} 10006 on {endpoint.split('/')[-1]} | {_load_str()}")
    return res


def _uid_tag(creds: dict | None) -> str:
    """' u=<telegram id>' for log lines (creds carry the id — see bot.get_user_creds)."""
    uid = (creds or {}).get("uid")
    return f" u={uid}" if uid else ""


def _post(endpoint: str, body: dict, creds: dict | None = None) -> dict:
    """All authenticated POST calls go through here. Creds resolved per-call."""
    api_key, api_secret = _resolve_creds(creds)
    url     = BASE_URL + endpoint
    payload = json.dumps(body, separators=(',', ':'))
    headers = _get_headers(api_key, api_secret, payload)
    try:
        _note_request()
        response = http_request("POST", url, headers=headers, data=payload, timeout=10, proxies=_resolve_proxies(creds))
        return _log_if_10006(parse_response(response, f" [{endpoint.split('/')[-1]}{_uid_tag(creds)}]"), endpoint, creds)
    except requests.exceptions.Timeout:
        return {"retCode": -1, "retMsg": "Request timed out"}
    except Exception as e:
        logger.error(f"[Bybit] POST {endpoint} error: {e}")
        return {"error": str(e)}


def _get_auth(endpoint: str, params: dict | None = None,
              creds: dict | None = None) -> dict:
    """Authenticated GET calls."""
    api_key, api_secret = _resolve_creds(creds)
    url     = BASE_URL + endpoint
    headers = _get_headers(api_key, api_secret, "")
    try:
        _note_request()
        response = http_request("GET", url, headers=headers, params=params, timeout=10, proxies=_resolve_proxies(creds))
        return _log_if_10006(parse_response(response, f" [{endpoint.split('/')[-1]}{_uid_tag(creds)}]"), endpoint, creds)
    except Exception as e:
        logger.error(f"[Bybit] GET {endpoint} error: {e}")
        return {"error": str(e)}


# ─────────────────────────────────────────
# 🌍 Egress IP sampling (diagnostics)
# ─────────────────────────────────────────
def get_egress_ips(creds: dict | None = None, samples: int = 3) -> list:
    """Return the DISTINCT public IPs outbound requests are leaving from,
    using the SAME route a Bybit call for these creds would take (i.e. through
    the Permanent-IP proxy if this user has it active, direct otherwise).

    Sampled several times on purpose: on shared-egress hosts (Render's base
    plan) consecutive requests can leave from DIFFERENT addresses in a pool.
    If this returns more than one IP, whitelisting a single address can never
    be reliable — that's the signature of the problem, not a DB/key issue.
    """
    proxies = _resolve_proxies(creds)
    seen: list = []
    for _ in range(max(1, samples)):
        for svc in ("https://api.ipify.org", "https://ifconfig.me/ip", "https://icanhazip.com"):
            try:
                ip = requests.get(svc, timeout=5, proxies=proxies).text.strip()
            except Exception:
                continue
            if ip:
                if ip not in seen:
                    seen.append(ip)
                break
    return seen


def credential_source(creds: dict | None) -> tuple[str, str]:
    """(source_label, key_tail) for the creds a call will actually use — so a
    failed ping can say WHICH key was sent (per-user DB key vs. admin env
    fallback) instead of leaving that as a guess."""
    if creds and creds.get("key") and creds.get("secret"):
        return "your saved key", creds["key"].strip()[-4:]
    if BYBIT_ACCOUNTS:
        return "server env key (no DB key found)", str(BYBIT_ACCOUNTS[_active_index].get("key", ""))[-4:]
    return "no key", ""


# ─────────────────────────────────────────
# 🏓 Ping
# ─────────────────────────────────────────
def ping_api(creds: dict | None = None) -> dict:
    try:
        r = http_request("GET", f"{BASE_URL}/v3/public/time", timeout=5)
        logger.info(f"[Bybit] Server time: {r.json().get('result',{}).get('timeSecond')}")
    except Exception as e:
        return {"retCode": -1, "retMsg": f"Cannot reach Bybit: {e}"}
    return _get_auth("/v5/user/query-api", creds=creds)


# ─────────────────────────────────────────
# 💲 Market prices (public — no auth needed)
# ─────────────────────────────────────────
def get_btc_usdt_price() -> float:
    try:
        r     = http_request("GET", f"{BASE_URL}/v5/market/tickers",
                             params={"category": "spot", "symbol": "BTCUSDT"}, timeout=10)
        items = r.json().get("result", {}).get("list", [])
        if items:
            return float(items[0].get("lastPrice", 0))
    except Exception as e:
        logger.error(f"[Bybit] BTC/USDT error: {e}")
    return 0.0


def get_eth_usdt_price() -> float:
    try:
        r     = http_request("GET", f"{BASE_URL}/v5/market/tickers",
                             params={"category": "spot", "symbol": "ETHUSDT"}, timeout=10)
        items = r.json().get("result", {}).get("list", [])
        if items:
            return float(items[0].get("lastPrice", 0))
    except Exception as e:
        logger.error(f"[Bybit] ETH/USDT error: {e}")
    return 0.0


def get_token_usdt_price(token_id: str) -> float:
    token = token_id.upper()
    if token == "BTC":
        return get_btc_usdt_price()
    if token == "ETH":
        return get_eth_usdt_price()
    if token in ("USDT", "USDC"):
        return 1.0
    try:
        r     = http_request("GET", f"{BASE_URL}/v5/market/tickers",
                             params={"category": "spot", "symbol": f"{token}USDT"}, timeout=10)
        items = r.json().get("result", {}).get("list", [])
        if items:
            return float(items[0].get("lastPrice", 0))
    except Exception as e:
        logger.error(f"[Bybit] {token}/USDT error: {e}")
    return 0.0


# ─────────────────────────────────────────
# 📋 Ad Details
# ─────────────────────────────────────────
def get_ad_details(ad_id: str, creds: dict | None = None) -> dict:
    return _post("/v5/p2p/item/info", {"itemId": ad_id}, creds=creds)


# ─────────────────────────────────────────
# 📃 My Ads List
# ─────────────────────────────────────────
def get_my_ads(creds: dict | None = None) -> dict:
    api_key, api_secret = _resolve_creds(creds)
    url     = BASE_URL + "/v5/p2p/item/personal/list"
    headers = _get_headers(api_key, api_secret, "{}")
    try:
        return parse_response(
            http_request("POST", url, headers=headers, data="{}", timeout=10, proxies=_resolve_proxies(creds)),
            " [personal/list]"
        )
    except Exception as e:
        return {"error": str(e)}


def get_market_ads(token_id: str, currency_id: str, side, page: int = 1, size: int = 10,
                    creds: dict | None = None) -> dict:
    """
    Live public market ad listing (/v5/p2p/item/online) — powers Ad Copy
    mode and the "View Market Ads List" diagnostic. Per Bybit's own docs,
    "side" is simply 0=buy / 1=sell for the ads being RETURNED — it says
    nothing about your own ad. The endpoint takes no sort parameter at
    all, so whatever order Bybit returns items[] in on page 1 IS its
    default "price highest to lowest" ordering — the same order a person
    sees live on the site. Never re-sort or re-rank items[] locally.

    side handling: pass the value straight through, unmodified. An
    earlier version of this comment (and of bot.py's
    _market_ads_query_side) claimed the caller must FLIP the side before
    calling this — that was tested live on 2026-09-13 and produced a
    stale/wrong price cluster that did not match the live site. Ads that
    actually compete with a given ad are the ones posted with the SAME
    side value, so callers now pass the ad's own side through unchanged.
    This function must never flip or otherwise transform "side" itself.

    Authenticated endpoint — needs real API creds despite being "public"
    market data, per Bybit's own docs.
    """
    api_key, api_secret = _resolve_creds(creds)
    url     = BASE_URL + "/v5/p2p/item/online"
    body    = {
        "tokenId": token_id,
        "currencyId": currency_id,
        "side": str(side),
        "page": str(page),
        "size": str(size),
    }
    payload = json.dumps(body, separators=(',', ':'))
    headers = _get_headers(api_key, api_secret, payload)
    try:
        response = http_request("POST", url, headers=headers, data=payload, timeout=10, proxies=_resolve_proxies(creds))
        return parse_response(response, " [item/online]")
    except Exception as e:
        logger.error(f"[Bybit] get_market_ads error: {e}")
        return {"error": str(e)}


# ─────────────────────────────────────────
# 📦 Orders
# ─────────────────────────────────────────
def get_pending_orders(creds: dict | None = None) -> dict:
    return _post("/v5/p2p/order/pending/simplifyList",
                 {"status": 10, "side": 0, "page": 1, "size": 30}, creds=creds)


def get_sell_orders(creds: dict | None = None) -> dict:
    return _post("/v5/p2p/order/pending/simplifyList",
                 {"status": 20, "side": 1, "page": 1, "size": 30}, creds=creds)


def get_incoming_sell_orders(creds: dict | None = None) -> dict:
    return _post("/v5/p2p/order/pending/simplifyList",
                 {"status": 10, "side": 1, "page": 1, "size": 30}, creds=creds)

def get_cancel_pending_buy_orders(creds: dict | None = None) -> dict:
    """Fetch buy orders in cancel-pending status (seller requested cancel).
    status=100 (objectioning) catches seller cancel requests.
    status=110 (waiting buyer objection) catches pre-cancel state.
    Both are polled and merged into one items list.
    """
    items = []
    for status in (100, 110):
        r = _post("/v5/p2p/order/pending/simplifyList",
                  {"status": status, "side": 0, "page": 1, "size": 30}, creds=creds)
        ret_code = r.get("retCode", -1)
        if ret_code == 0:
            items += r.get("result", {}).get("items", [])
        else:
            # Previously swallowed silently — a rate-limit hit here meant
            # seller cancel requests could go undetected with no trace in
            # the logs. Surface it instead.
            logger.warning(
                f"[Bybit] get_cancel_pending_buy_orders status={status} "
                f"failed: retCode={ret_code} msg={r.get('retMsg','')!r}"
            )
    return {"retCode": 0, "result": {"items": items}}




def get_order_detail(order_id: str, creds: dict | None = None) -> dict:
    return _post("/v5/p2p/order/info", {"orderId": order_id}, creds=creds)


# ─────────────────────────────────────────
# 👤 Counterparty Info
# ─────────────────────────────────────────
def get_counterparty_info(user_id: str, order_id: str,
                          creds: dict | None = None) -> dict:
    return _post("/v5/p2p/user/order/personal/info",
                 {"originalUid": str(user_id), "orderId": str(order_id)}, creds=creds)


# ─────────────────────────────────────────
# ✅ Mark Order Paid
# ─────────────────────────────────────────
def mark_order_paid(order_id: str, payment_type: str, payment_id: str,
                    creds: dict | None = None) -> dict:
    logger.info(f"[Bybit] Mark paid: {order_id} | type={payment_type} id={payment_id}")
    return _post("/v5/p2p/order/pay",
                 {"orderId": order_id, "paymentType": str(payment_type),
                  "paymentId": str(payment_id)}, creds=creds)


# ─────────────────────────────────────────
# 🪙 Release Assets
# ─────────────────────────────────────────
def release_assets(order_id: str, creds: dict | None = None) -> dict:
    logger.info(f"[Bybit] Releasing assets: {order_id}")
    return _post("/v5/p2p/order/finish", {"orderId": order_id}, creds=creds)


# ─────────────────────────────────────────
# ─────────────────────────────────────────
# 💳 User Payment Methods
# ─────────────────────────────────────────
def get_user_payment_list(creds: dict | None = None) -> dict:
    """POST /v5/p2p/user/payment/list
    Returns user's saved payment methods with paymentType → paymentName mapping.
    """
    return _post("/v5/p2p/user/payment/list", {}, creds=creds)


# ─────────────────────────────────────────
# 🚫 Seller Cancel Order Review
# ─────────────────────────────────────────
def review_seller_cancel(order_id: str, examine_result: str,
                         reject_reason: str = "",
                         reject_proofs: str = "",
                         reject_remark: str = "",
                         creds: dict | None = None) -> dict:
    """POST /v5/p2p/order/buyer/examine/sellerCancelOrderApply
    examine_result: 'PASS' to accept cancel, 'REJECT' to refuse.
    reject_reason values:
        buyerRefuseOrderCancelReason_haveMadePayment
        buyerRefuseOrderCancelReason_haveNotReceivedFullRefund
        buyerRefuseOrderCancelReason_others
    """
    payload = {"orderId": order_id, "examineResult": examine_result}
    if examine_result == "REJECT":
        if reject_reason:  payload["rejectReason"] = reject_reason
        if reject_proofs:  payload["rejectProofs"] = reject_proofs
        if reject_remark:  payload["rejectRemark"] = reject_remark
    return _post("/v5/p2p/order/buyer/examine/sellerCancelOrderApply",
                 payload, creds=creds)


# 💬 Chat
# ─────────────────────────────────────────
# Bybit RETIRED the old per-order chat endpoints
# (/v5/p2p/order/message/send and /v5/p2p/order/message/listpage). Chat is
# now session-based: you resolve a counterparty's AES-encrypted sessionId
# once, then send/read against THAT, passing orderId only for validation.
#
# The two public helpers below (send_chat_message / get_chat_messages)
# deliberately keep their ORIGINAL order_id-based signatures and their
# original return shape, so none of bot.py's ~10 call sites had to change.
# All the new session plumbing and the response-shape translation is
# contained here.

def get_chat_session_list(last_id: int = 0, size: int = 50,
                          read_status: int = 2, session_type: str = "",
                          creds: dict | None = None) -> dict:
    """POST /v5/p2p/chat/session/list_v1
    read_status: 0=unread, 1=read, 2=all. session_type: "SINGLE"/"GROUP"."""
    payload = {"lastId": last_id, "size": size, "readStatus": read_status}
    if session_type:
        payload["type"] = session_type
    return _post("/v5/p2p/chat/session/list_v1", payload, creds=creds)


def get_session_id(user_mask_id: str, creds: dict | None = None) -> dict:
    """POST /v5/p2p/chat/session/getSessionId
    user_mask_id comes from an order detail's targetUserMaskId field."""
    return _post("/v5/p2p/chat/session/getSessionId",
                 {"userMaskId": user_mask_id}, creds=creds)


# sessionId is stable per counterparty, and resolving it costs 1-2 extra
# API calls, so cache it rather than re-resolving on every 8-second chat
# poll. Keyed by (api_key, order_id) so one user's cache can never leak
# into another's — the same multi-user safety rule as the rest of this file.
_session_id_cache: dict = {}


def _resolve_chat_context(order_id: str, creds: dict | None = None) -> tuple:
    """Find (sessionId, counterparty_nickname) for an order.

    The counterparty nickname matters because the new message-list
    endpoint no longer returns userId/accountId — only sendUserNickName.
    Resolving the counterparty's nick from the order detail (where it's
    authoritative) lets callers forward ONLY their messages, instead of
    trying to guess which messages are the user's own and risking echoing
    the user's own messages back at them.

    Returns ("", "") if it can't be resolved — callers should skip rather
    than fire a request that's guaranteed to fail.
    """
    cache_key = ((creds or {}).get("key", "_env"), str(order_id))
    cached = _session_id_cache.get(cache_key)
    if cached:
        return cached

    detail = get_order_detail(order_id, creds=creds)
    if detail.get("retCode", detail.get("ret_code", -1)) != 0:
        logger.warning(f"[Chat] Could not load order {order_id} to resolve sessionId")
        return "", ""
    result      = detail.get("result", {}) or {}
    mask_id     = str(result.get("targetUserMaskId", "") or "").strip()
    target_nick = str(result.get("targetNickName", "") or "").strip()
    if not mask_id:
        logger.warning(f"[Chat] Order {order_id} has no targetUserMaskId — cannot resolve sessionId")
        return "", target_nick

    resp = get_session_id(mask_id, creds=creds)
    if resp.get("retCode", resp.get("ret_code", -1)) != 0:
        logger.warning(f"[Chat] getSessionId failed for order {order_id}: "
                       f"{resp.get('retMsg', resp.get('ret_msg', ''))}")
        return "", target_nick
    session_id = str((resp.get("result", {}) or {}).get("sessionId", "") or "").strip()
    if session_id:
        _session_id_cache[cache_key] = (session_id, target_nick)
    return session_id, target_nick


def _resolve_session_id(order_id: str, creds: dict | None = None) -> str:
    return _resolve_chat_context(order_id, creds=creds)[0]


def send_chat_message(order_id: str, message: str,
                      creds: dict | None = None) -> dict:
    """POST /v5/p2p/chat/message/send_v1 — same signature as before."""
    session_id = _resolve_session_id(order_id, creds=creds)
    if not session_id:
        return {"retCode": -1, "retMsg": "Could not resolve chat sessionId for this order"}
    return _post("/v5/p2p/chat/message/send_v1", {
        "message":     message,
        "contentType": "str",
        "sessionId":   session_id,
        "orderId":     str(order_id),
    }, creds=creds)


# New contentType strings → the numeric msgType codes bot.py already
# branches on, so its existing type handling keeps working untouched.
_CONTENT_TYPE_TO_MSGTYPE = {"str": 1, "pic": 2, "pdf": 7, "video": 8}


def get_chat_messages(order_id: str, page: str = "1", size: str = "30",
                      creds: dict | None = None) -> dict:
    """POST /v5/p2p/chat/message/listpage_v1

    Signature and return shape are unchanged from the retired endpoint, so
    bot.py's parsing keeps working. The `page` argument is now ignored —
    the new endpoint paginates by message-ID cursor rather than page
    number, and every caller only ever asks for page 1 (the latest
    messages) anyway.

    Each message is translated back to the old field names:
      sendUserNickName -> nickName
      contentType      -> msgType (numeric)
      message (JSON)   -> message (the plain `content` string inside it)
    """
    session_id, target_nick = _resolve_chat_context(order_id, creds=creds)
    if not session_id:
        return {"retCode": -1, "retMsg": "Could not resolve chat sessionId for this order",
                "result": [], "counterpartyNick": target_nick}

    try:
        limit = min(int(size), 30)   # new endpoint caps page size at 30
    except (TypeError, ValueError):
        limit = 30

    resp = _post("/v5/p2p/chat/message/listpage_v1",
                 {"lastId": 0, "limit": limit, "sessionId": session_id},
                 creds=creds)
    if resp.get("retCode", resp.get("ret_code", -1)) != 0:
        return resp

    raw = (resp.get("result", {}) or {}).get("messages", []) or []
    normalized = []
    for m in raw:
        content_type = str(m.get("contentType", "str"))
        # `message` is a JSON string: {"content", "msgCode", "msgType",
        # "fileName", "size"}. Fall back to the raw value if it isn't
        # valid JSON, so a format change can't blank out the whole chat.
        content = ""
        try:
            content = str(json.loads(m.get("message", "") or "{}").get("content", "") or "")
        except (ValueError, TypeError):
            content = str(m.get("message", "") or "")
        normalized.append({
            "id":        str(m.get("id", "")),
            "nickName":  str(m.get("sendUserNickName", "")),
            "message":   content,
            "msgType":   _CONTENT_TYPE_TO_MSGTYPE.get(content_type, 1),
            "createDate": m.get("createDate", ""),
            # The new endpoint no longer returns userId/accountId/roleType/
            # onlyForCustomer. Emit them as empty so bot.py's own-message
            # filters degrade gracefully to nickname matching instead of
            # raising KeyError — see _poll_order_chat.
            "userId":    "",
            "accountId": "",
            "roleType":  "",
            "onlyForCustomer": 0,
        })
    # counterpartyNick is the reliable way to tell whose message is whose
    # now that userId/accountId are gone — see _poll_order_chat in bot.py.
    return {"retCode": 0, "retMsg": "", "result": normalized,
            "counterpartyNick": target_nick}


# ─────────────────────────────────────────
# 🚦 Paced modify — one gate per API key
# ─────────────────────────────────────────
# Bybit now limits ad edits per second (see the RATE line in the logs). A
# fast-chase probe is TWO edits back to back (probe + boundary post), and
# several ads of one user can fire together, so even a single ad tripped
# 10006. Every edit for one API key now goes through one lock and leaves at
# least `gap` seconds after the previous one STARTED. The gap begins at
# BYBIT_MODIFY_MIN_GAP_SECS (1.25s) and is re-learned from Bybit's own
# X-Bapi-Limit header: gap = 1/limit + 0.25 (limit=1 → 1.25s, limit=10 → 0.35s).
# If Bybit reports remaining=0 we also wait for its reset time. A 10006 that
# still gets through waits for Bybit's reset, then retries (up to 3 times).
_MODIFY_MIN_GAP       = float(os.getenv("BYBIT_MODIFY_MIN_GAP_SECS", "1.25") or 1.25)
_MODIFY_10006_RETRIES = 4
# Safety margin on top of 1/limit: Bybit counts when it RECEIVES a request, and
# network latency varies, so two edits sent exactly 1/limit apart can still
# land inside the same window.
_MODIFY_JITTER_MARGIN = 0.25
_modify_gates: dict   = {}
_modify_gates_lock    = threading.Lock()


def _modify_gate(creds: dict | None) -> dict:
    api_key = _resolve_creds(creds)[0] or "_none_"
    with _modify_gates_lock:
        gate = _modify_gates.get(api_key)
        if gate is None:
            gate = {"lock": threading.Lock(), "gap": _MODIFY_MIN_GAP,
                    "last": 0.0, "blocked_until": 0.0}
            _modify_gates[api_key] = gate
        return gate


def _paced_modify(ad_id: str, body: dict, creds: dict | None) -> dict:
    gate = _modify_gate(creds)
    res: dict = {}
    with gate["lock"]:
        for attempt in range(_MODIFY_10006_RETRIES + 1):
            gap_eff = gate["gap"] + gate.get("penalty", 0.0)
            now  = time.monotonic()
            wait = max(gap_eff - (now - gate["last"]), gate.get("blocked_until", 0.0) - now)
            if wait > 0:
                time.sleep(wait)
            since_prev = time.monotonic() - gate["last"] if gate["last"] else None
            gate["last"] = time.monotonic()          # time the request STARTS
            res  = _post("/v5/p2p/item/update", body, creds=creds)
            rate = res.get("_rate") or {}
            if rate.get("limit"):
                gate["gap"] = max(1.0 / rate["limit"] + _MODIFY_JITTER_MARGIN, 0.3)
            if rate.get("remaining") == 0 and rate.get("reset_in"):
                gate["blocked_until"] = time.monotonic() + rate["reset_in"] + 0.05
            if (str(res.get("retCode", res.get("ret_code", -1))) == "10002"
                    and attempt < _MODIFY_10006_RETRIES):
                # Request reached Bybit after its recv window (our process was stalled) —
                # nothing was applied; re-sign with a fresh timestamp and resend at once.
                logger.warning(f"[Bybit]{_uid_tag(creds)} 10002 on edit (late request) — resending with a fresh timestamp")
                continue
            if str(res.get("retCode", res.get("ret_code", -1))) != "10006":
                # Success (or a normal rejection): let any penalty fade.
                gate["penalty"] = max(0.0, gate.get("penalty", 0.0) - 0.1)
                return res
            # Bybit confirmed (Nov 2026) that 10006 here means the PLATFORM-wide limit
            # for this endpoint was reached — not this key's own traffic — and the
            # request should simply be repeated after a few seconds. So widening this
            # key's own gap would only slow the user down for nothing; instead wait
            # a little longer on each successive retry.
            logger.warning(
                f"[Bybit]{_uid_tag(creds)} 10006 (platform-wide limit) — previous edit started "
                f"{'?' if since_prev is None else f'{since_prev:.2f}s'} earlier (gap={gap_eff:.2f}s) | {_rate_str(rate)}")
            if attempt < _MODIFY_10006_RETRIES:
                _pause = max((rate.get("reset_in") or 0) + 0.1, gate["gap"]) + attempt * 1.0
                logger.warning(f"[Bybit]{_uid_tag(creds)} MODIFY {ad_id} hit rate limit (10006) — "
                               f"retry {attempt + 1}/{_MODIFY_10006_RETRIES} in {_pause:.1f}s")
                time.sleep(_pause)
    return res


# ─────────────────────────────────────────
# 🔄 Modify Ad
# ─────────────────────────────────────────
def modify_ad(ad_id: str, new_price: str, ad_data: dict,
              creds: dict | None = None) -> dict:
    payment_terms = ad_data.get("paymentTerms", [])
    payment_ids   = [str(pt["id"]) for pt in payment_terms if pt.get("id")]
    tps           = ad_data.get("tradingPreferenceSet", {})
    trading_pref  = {k: str(tps.get(k, "0")) for k in [
        "hasUnPostAd", "isKyc", "isEmail", "isMobile", "hasRegisterTime",
        "registerTimeThreshold", "orderFinishNumberDay30", "completeRateDay30",
        "hasOrderFinishNumberDay30", "hasCompleteRateDay30", "hasNationalLimit"
    ]}
    trading_pref["nationalLimit"] = str(tps.get("nationalLimit", ""))
    body = {
        "id": ad_id, "actionType": "MODIFY",
        "priceType": str(ad_data.get("priceType", "0")),
        "price": str(new_price), "premium": str(ad_data.get("premium", "")),
        "minAmount": str(ad_data.get("minAmount", "")),
        "maxAmount": str(ad_data.get("maxAmount", "")),
        "quantity": str(ad_data.get("lastQuantity", ad_data.get("quantity", ""))),
        "paymentIds": payment_ids,
        "paymentPeriod": str(ad_data.get("paymentPeriod", "15")),
        "remark": str(ad_data.get("remark", "")),
        "tradingPreferenceSet": trading_pref,
    }
    logger.info(f"[Bybit]{_uid_tag(creds)} MODIFY {ad_id} → price={new_price}")
    return _paced_modify(ad_id, body, creds)


# ─────────────────────────────────────────
# 📢 Post New Ad
# ─────────────────────────────────────────
def post_new_ad(token_id, currency_id, side, price_type, premium, price,
                min_amount, max_amount, quantity, payment_ids, payment_period,
                remark, trading_pref, item_type="ORIGIN",
                creds: dict | None = None) -> dict:
    body = {
        "tokenId": token_id, "currencyId": currency_id, "side": side,
        "priceType": price_type, "premium": premium, "price": price,
        "minAmount": min_amount, "maxAmount": max_amount, "quantity": quantity,
        "paymentIds": payment_ids, "paymentPeriod": payment_period,
        "remark": remark, "tradingPreferenceSet": trading_pref,
        "itemType": item_type,
    }
    logger.info(f"[Bybit] POST new ad: {token_id}/{currency_id} side={side} price={price}")
    return _post("/v5/p2p/item/create", body, creds=creds)


def post_ad_from_data(ad_data: dict, creds: dict | None = None) -> dict:
    tps          = ad_data.get("tradingPreferenceSet", {}) or {}
    trading_pref = {k: str(tps.get(k, "0")) for k in [
        "hasUnPostAd", "isKyc", "isEmail", "isMobile", "hasRegisterTime",
        "registerTimeThreshold", "orderFinishNumberDay30", "completeRateDay30",
        "hasOrderFinishNumberDay30", "hasCompleteRateDay30", "hasNationalLimit"
    ]}
    trading_pref["nationalLimit"] = str(tps.get("nationalLimit", ""))
    pay_terms   = ad_data.get("paymentTerms", [])
    payment_ids = [str(pt["id"]) for pt in pay_terms if pt.get("id")]
    body = {
        "tokenId": ad_data.get("tokenId", ""),
        "currencyId": ad_data.get("currencyId", ""),
        "side": str(ad_data.get("side", "1")),
        "priceType": str(ad_data.get("priceType", "0")),
        "premium": str(ad_data.get("premium", "0")),
        "price": str(ad_data.get("price", "")),
        "minAmount": str(ad_data.get("minAmount", "")),
        "maxAmount": str(ad_data.get("maxAmount", "")),
        "remark": str(ad_data.get("remark", "")),
        "tradingPreferenceSet": trading_pref,
        "paymentIds": payment_ids,
        "quantity": str(ad_data.get("lastQuantity", ad_data.get("quantity", ""))),
        "paymentPeriod": str(ad_data.get("paymentPeriod", "15")),
        "itemType": str(ad_data.get("itemType", "ORIGIN")),
    }
    logger.info(f"[Bybit] POST ad from data: {body['tokenId']}/{body['currencyId']}")
    return _post("/v5/p2p/item/create", body, creds=creds)


# ─────────────────────────────────────────
# 🗑 Remove Ad
# ─────────────────────────────────────────
def remove_ad(ad_id: str, creds: dict | None = None) -> dict:
    logger.info(f"[Bybit] Remove ad: {ad_id}")
    return _post("/v5/p2p/item/cancel", {"itemId": ad_id}, creds=creds)


def take_ad_offline(ad_id: str, ad_data: dict = None,
                    creds: dict | None = None) -> dict:
    return remove_ad(ad_id, creds=creds)


def put_ad_online(ad_id: str, ad_data: dict = None,
                  creds: dict | None = None) -> dict:
    if not ad_data:
        return {"retCode": -1, "retMsg": "No ad data provided — fetch the ad first"}
    return post_ad_from_data(ad_data, creds=creds)


# ─────────────────────────────────────────
# REMOVED: set_user_credentials / restore_env_account
# These were the source of the multi-user global-overwrite bug.
# Credentials are now passed per-call via creds= parameter.
# bot.py uses get_user_creds(user_id, slot) to build the creds dict.
# ─────────────────────────────────────────

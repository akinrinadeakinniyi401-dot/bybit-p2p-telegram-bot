import asyncio
import time
import os
import random
import json
import re
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import logging
from decimal import Decimal, ROUND_HALF_UP, ROUND_FLOOR, ROUND_CEILING, InvalidOperation
from datetime import datetime, timedelta
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, InputMediaPhoto
from telegram.error import RetryAfter, Forbidden
from telegram.ext import (
    ApplicationBuilder, CommandHandler, CallbackQueryHandler,
    MessageHandler, ContextTypes, filters
)
from config import TELEGRAM_TOKEN, ADMIN_IDS
import bybit
from bybit import (
    get_ad_details, get_my_ads, modify_ad, get_market_ads,
    get_btc_usdt_price, get_eth_usdt_price, get_token_usdt_price,
    get_max_float_pct, get_min_float_pct, currency_needs_ref,
    get_pending_orders, get_sell_orders, get_incoming_sell_orders, get_order_detail,
    get_counterparty_info, mark_order_paid,
    send_chat_message, get_payment_name, release_assets,
    set_active_account, get_active_account, get_all_accounts,
    get_chat_messages, post_new_ad, remove_ad,
    take_ad_offline, put_ad_online,
    get_user_payment_list,
    review_seller_cancel,
    validate_interval, validate_interval_seconds, validate_float_pct, MAX_ADS_PER_USER,
    get_min_price_gap,
)
from fraud_check import check_buyer_name, load_scammers, get_scammer_count, get_last_updated
from market_collector import (
    get_market_snapshot, browserbase_pair_key, start_market_collector,
    register_demand as _bb_register_demand,
    unregister_demand as _bb_unregister_demand,
)
from direct_market import (
    get_direct_market_snapshot, direct_market_pair_key, start_direct_market_collector,
    get_rotation_info, set_rotation_persistence, get_profit_gate,
    register_demand as _dm_register_demand,
    unregister_demand as _dm_unregister_demand,
)
import db
import subscription as sub
from admin_commands import (
    cmd_upgrade, cmd_downgrade, cmd_requests, cmd_listusers, cmd_userdata,
    cmd_awardref, cmd_addbalance, cmd_deductbalance, cmd_referrals,
    cmd_withdrawals, cmd_approvewithdraw, cmd_rejectwithdraw,
)
import help_agent
import media_downloader as mediadl
from config import REFERRAL_REWARD_NGN, BOT_OWNER_USERNAME, MIN_WITHDRAWAL_NGN, PUBLIC_BASE_URL

logger = logging.getLogger(__name__)

# ─────────────────────────────────────────
# ⏳ Browserbase/Decodo Market modes — cold-start grace period
# ─────────────────────────────────────────
# market_collector.py closes its shared Browserbase session the instant
# demand hits zero (to conserve the free plan's hour budget), so every
# start/restart of a browserbase_market ad pays a real ~10-15s cold start:
# new session create + CDP connect + page nav + first Bybit XHR. That is
# normal, not an error, so we don't alarm the user with a Telegram warning
# during this window — instead we poll quickly and quietly until either
# the price is ready or the grace period itself runs out.
# direct_market.py's collector (decodo_market mode) is always-on rather
# than demand-gated, but still has a short cold start right after the bot
# boots (first fetch per pair hasn't completed yet) — these same
# constants cover that window too.
BB_WARMUP_GRACE_SECONDS = int(os.getenv("BB_WARMUP_GRACE_SECONDS", "20") or 20)
BB_WARMUP_POLL_SECONDS  = 2

# ─────────────────────────────────────────
# 🖼️ Welcome banner image
# ─────────────────────────────────────────
BANNER_URL = "https://raw.githubusercontent.com/akinrinadeakinniyi401-dot/bybit-p2p-telegram-bot/main/photo_6017280178934975538_x.jpg"


async def _get_current_ip() -> str:
    import requests as _r
    for svc in ["https://api.ipify.org", "https://ifconfig.me/ip"]:
        try:
            return _r.get(svc, timeout=4).text.strip()
        except Exception:
            continue
    return "unknown"


# ─────────────────────────────────────────
# 🧠 Per-user session state — replaces ALL globals
# ─────────────────────────────────────────
# All P2P state (settings, ad_data, orders, toggles, tasks) is now stored
# per user inside a SessionState object from user_session.py.
# Globals below are ONLY kept for:
#   - admin-level Paga queue (shared infra, not per-user state)
#   - _current_user_id / _current_plan_badge (display-only, refreshed per request)
from user_session import get_session, clear_session, get_all_sessions, SessionState, _default_extra_ad_slot

# Dedicated thread pool for ad modification calls (modify_ad via run_in_executor).
# Isolated from the default executor so order/chat monitor threads can never starve
# ad-update threads (and vice versa), which was causing Telegram timeouts under load.
# 8 workers capped the whole bot at ~6 edits/second (each edit holds a worker 0.7-1.3s):
# with 30 users all editing the instant Rank #1 moves, the 30th edit waited ~4-5s in the
# queue and some went out with an already-outdated price. These threads just wait on the
# network, so a bigger pool is cheap; each user's own key is still paced separately.
_AD_WORKERS = max(8, int(os.getenv("AD_MODIFY_WORKERS", "16") or 16))
_ad_executor = ThreadPoolExecutor(max_workers=_AD_WORKERS, thread_name_prefix="ad_modify")

# Admin-level Paga queue (shared worker, but each user's jobs are tagged with their uid)
import asyncio as _asyncio
_paga_queue: _asyncio.Queue = None
_paga_worker_task           = None

# Display-only — refreshed at the top of every button/command handler
_current_user_id    = 0
_current_plan_badge = "⚪ Free"

# Legacy admin-scope globals still used by admin-only features (single admin session)
# These are ONLY read/written when is_admin(uid) is True.
user_state: dict = {}   # admin input action state (non-admins use context.user_data)

# ── FLW Transfer Registry ──────────────────────────────────────────────────────
# Maps transfer_ref → {order_id, user_id, slot, amount, pay_term}
# Written at transfer initiation; read by the webhook handler to reconnect the
# webhook event back to the correct Telegram user and Bybit order.
_flw_transfer_registry: dict = {}   # {transfer_ref: {order_id, user_id, slot, amount, pay_term}}

# ── Order Final State Tracker ──────────────────────────────────────────────────
# Prevents re-use of buttons after a terminal action.
# States: "completed", "rejected", "warned", "failed", "expired", "skipped"
_order_final_states: dict = {}      # {(chat_id, order_id): state_str}

# Next time _session_auto_reset_loop will fire, so the menu caption can show
# a countdown. Seeded with a sane default here (in case anything reads it
# before the loop's own task starts); the loop itself refreshes this every
# cycle — see _session_auto_reset_loop.
_next_session_reset_ts: float = datetime.now().timestamp() + 3600

def _seconds_until_session_reset() -> int:
    return max(0, int(_next_session_reset_ts - datetime.now().timestamp()))


# ── Per-order Action Locks ─────────────────────────────────────────────────────
# Prevents concurrent auto-pay + manual tap on the same order.
_order_action_locks: dict = {}      # {(chat_id, order_id): asyncio.Lock}

def _s(uid: int) -> SessionState:
    """Shorthand: get the per-user session for uid."""
    sess = get_session(uid)
    # Ensure per-user slot field exists (backfill for sessions created before this patch)
    if not hasattr(sess, "selected_slot"):
        sess.selected_slot = 0   # 0 = slot 1, 1 = slot 2 (matches bybit._active_index values)
    return sess


def _get_user_slot(uid: int) -> int:
    """Return the active account slot index (0-based) for this specific user."""
    return _s(uid).selected_slot


def _get_user_slot_str(uid: int) -> str:
    """Return slot as 1-based string: '1' or '2'."""
    return str(_s(uid).selected_slot + 1)


# ─────────────────────────────────────────
# Multi-ad slot accessors (up to 3 concurrent ads per user)
# ─────────────────────────────────────────
# NOTE: this "ad slot" (-1 / 0 / 1, meaning Ad 1 / Ad 2 / Ad 3 — up to 3
# ads running concurrently) is a completely different axis from the
# existing "_get_user_slot" (which Bybit ACCOUNT, 1 or 2, is active).
# Ads 2 and 3 always run against whichever account is currently active —
# they share that account's API keys and UID, same as Ad 1 does.
def _valid_slot(sess, slot_idx: int) -> int:
    """Clamp a possibly-stale slot index back to -1 (Ad 1) if it no longer
    exists — e.g. the slot was removed from another tab/click in between.
    -2/-3 (the dedicated hidden USDT AD2/AD3 slots) are never clamped —
    they live in their own separate storage, not extra_ad_slots, and are
    always considered valid once initialized (see _usdt_dedicated_slot)."""
    if slot_idx in (-2, -3):
        return slot_idx
    if slot_idx != -1 and slot_idx >= len(sess.extra_ad_slots):
        return -1
    return slot_idx

def _usdt_dedicated_slot(sess, slot_idx: int):
    """Returns the dedicated dict backing 'USDT AD2' (-2) or 'USDT AD3'
    (-3), creating it (mode locked to ad_copy) on first access. Returns
    None for any other slot_idx — callers use that to fall through to the
    normal extra_ad_slots-based logic."""
    if slot_idx == -2:
        if sess.usdt_ad2 is None:
            sess.usdt_ad2 = _default_extra_ad_slot()
            sess.usdt_ad2["settings"]["mode"] = "ad_copy"
        return sess.usdt_ad2
    if slot_idx == -3:
        if sess.usdt_ad3 is None:
            sess.usdt_ad3 = _default_extra_ad_slot()
            sess.usdt_ad3["settings"]["mode"] = "ad_copy"
        return sess.usdt_ad3
    return None

def _ad_settings(sess, slot_idx: int) -> dict:
    slot_idx = _valid_slot(sess, slot_idx)
    _usdt = _usdt_dedicated_slot(sess, slot_idx)
    if _usdt is not None:
        return _usdt["settings"]
    return sess.settings if slot_idx == -1 else sess.extra_ad_slots[slot_idx]["settings"]

def _ad_data_of(sess, slot_idx: int) -> dict:
    slot_idx = _valid_slot(sess, slot_idx)
    _usdt = _usdt_dedicated_slot(sess, slot_idx)
    if _usdt is not None:
        return _usdt["ad_data"]
    return sess.ad_data if slot_idx == -1 else sess.extra_ad_slots[slot_idx]["ad_data"]

def _ad_running(sess, slot_idx: int) -> bool:
    slot_idx = _valid_slot(sess, slot_idx)
    _usdt = _usdt_dedicated_slot(sess, slot_idx)
    if _usdt is not None:
        return _usdt["running"]
    if slot_idx == -1:
        return sess.refresh_running
    return sess.extra_ad_slots[slot_idx]["running"]

def _any_ad_running(sess) -> bool:
    """True if ANY of this user's ad price bots is running — Ad 1, any extra
    slot, or the dedicated USDT Ad 2 / Ad 3. The monitor/auto-pay start
    guards must use THIS, not just `sess.refresh_running`, which only
    reflects Ad 1 and let a user running only Ad 2/3 switch Order Monitor,
    Chat Monitor or Auto-Pay on alongside it."""
    if sess.refresh_running:
        return True
    if any(slot.get("running") for slot in sess.extra_ad_slots):
        return True
    for _u in (getattr(sess, "usdt_ad2", None), getattr(sess, "usdt_ad3", None)):
        if _u is not None and _u.get("running"):
            return True
    return False

def _autopay_on(sess) -> bool:
    return bool(sess.auto_pay_enabled or sess.flw_pay_enabled or sess.paga_pay_enabled)

def _active_monitor_names(sess) -> list:
    """Names of the monitor-side features currently on. These are mutually
    exclusive with the ad price bot (shared thread pool / event loop)."""
    names = []
    if sess.order_monitor_running: names.append("Order Monitor")
    if sess.chat_monitor_enabled:  names.append("Chat Monitor")
    if _autopay_on(sess):          names.append("Auto-Pay")
    return names

# ── Ad Price Bot order engine (Auto Pay + Send Message, 1-minute "safe mode") ──
# Both toggles live INSIDE the Ad Price Bot menu and share one light task
# (ad_order_loop) that polls pending BUY orders once per minute. They are
# separate from the main-menu Order Monitor / Auto-Pay, which stay locked out
# while an ad runs exactly as before.
AD_ORDER_ENGINE_SECONDS = 60
AD_MSG_MAX_LEN          = 500

def _ad_engines_on(sess) -> bool:
    return bool(getattr(sess, "ad_autopay_enabled", False) or getattr(sess, "ad_sendmsg_enabled", False))

def _main_order_flow_on(sess) -> bool:
    """Main-menu Order Monitor or any main-menu Auto-Pay is on."""
    return bool(sess.order_monitor_running or _autopay_on(sess))

# Two saved messages, routed by the order's fiat currency: NGN orders get the
# NGN message, USD orders the USD message. The NGN message keeps the original
# "ad_msg_text" settings key, so a message saved before this split simply
# becomes the NGN message. Both live in settings → persisted to the DB.
_AD_MSG_KEYS = {"NGN": "ad_msg_text", "USD": "ad_msg_text_usd"}

def _ad_msg_text(sess, cur: str = "NGN") -> str:
    key = _AD_MSG_KEYS.get(str(cur).upper())
    return str(sess.settings.get(key, "") or "").strip() if key else ""

def _ad_any_msg(sess) -> bool:
    return any(_ad_msg_text(sess, c) for c in _AD_MSG_KEYS)

def _set_ad_running(sess, slot_idx: int, val: bool):
    slot_idx = _valid_slot(sess, slot_idx)
    _usdt = _usdt_dedicated_slot(sess, slot_idx)
    if _usdt is not None:
        _usdt["running"] = val
        return
    if slot_idx == -1:
        sess.refresh_running = val
    else:
        sess.extra_ad_slots[slot_idx]["running"] = val

def _set_ad_task(sess, slot_idx: int, task):
    slot_idx = _valid_slot(sess, slot_idx)
    _usdt = _usdt_dedicated_slot(sess, slot_idx)
    if _usdt is not None:
        _usdt["task"] = task
        return
    if slot_idx == -1:
        sess.refresh_task = task
    else:
        sess.extra_ad_slots[slot_idx]["task"] = task

def _ip_error_already_notified(sess, slot_idx: int) -> bool:
    return getattr(sess, "ip_error_notified_by_slot", {}).get(slot_idx, False)

def _set_ip_error_notified(sess, slot_idx: int, val: bool):
    store = getattr(sess, "ip_error_notified_by_slot", None)
    if store is None:
        store = {}
        sess.ip_error_notified_by_slot = store
    store[slot_idx] = val

def _fiat_amount_error_already_notified(sess, slot_idx: int) -> bool:
    return getattr(sess, "fiat_amount_error_notified_by_slot", {}).get(slot_idx, False)

def _set_fiat_amount_error_notified(sess, slot_idx: int, val: bool):
    store = getattr(sess, "fiat_amount_error_notified_by_slot", None)
    if store is None:
        store = {}
        sess.fiat_amount_error_notified_by_slot = store
    store[slot_idx] = val

async def _handle_ad_ip_error(bot, chat_id: int, sess, slot_idx: int, ret_code, ret_msg) -> bool:
    """Detects Bybit's "Unmatched IP" rejection (10010) for the ad price
    bot — fast-chase and the scheduled cycle both hit this identically
    whenever the account's IP genuinely isn't whitelisted for this call,
    whether that's because it was never whitelisted, or because a
    Permanent IP approval just expired/got rejected and Render's IP was
    never re-added. Previously this was either silent (fast-chase just
    logged a warning and moved on) or simply never checked at all (the
    scheduled cycle kept retrying every interval forever with no
    detection whatsoever) — this brings both in line with order monitor's
    existing, working pattern: ONE notification, then stop this slot
    until the user manually restarts it, rather than silently burning
    budget/cycles against an IP problem that won't resolve itself.
    Returns True if this WAS an IP error (caller should stop processing
    immediately) — False otherwise (do nothing, not this kind of error).
    """
    if ret_code != 10010 and "IP" not in str(ret_msg).upper():
        return False
    if _ip_error_already_notified(sess, slot_idx):
        _set_ad_running(sess, slot_idx, False)
        return True
    _set_ip_error_notified(sess, slot_idx, True)
    label = _ad_slot_label(slot_idx)
    pip_status = db.permanent_ip_status(chat_id)["status"]
    if pip_status in ("expired", "rejected"):
        text = (
            f"🔒 <b>{label} — Permanent IP Access Required</b>\n\n"
            f"Bybit rejected this request as an unmatched IP, and your Permanent IP access has "
            f"{'expired' if pip_status == 'expired' else 'been declined'}.\n\n"
            "👉 Request approval for this Permanent IP from admin before continuing "
            "(see 🌍 Get My IP in the main menu).\n\n"
            f"⚠️ {label} has been <b>stopped</b> to avoid wasting requests. Restart it after this is resolved."
        )
    else:
        ip = await _get_current_ip()
        text = (
            f"🚫 <b>{label} — Bybit IP Whitelist Error (10010)</b>\n\n"
            f"Your API key isn't whitelisted for this server's IP.\n\n"
            f"👉 Add <code>{_esc(ip)}</code> to your Bybit API key's IP whitelist:\n"
            "Bybit → Account → API Management → Edit Key → Bind IP\n\n"
            f"⚠️ {label} has been <b>stopped</b> to avoid wasting requests. Restart it after whitelisting the IP."
        )
    try:
        await bot.send_message(chat_id=chat_id, text=text, parse_mode="HTML")
    except Exception as e:
        logger.warning(f"[IPError] Failed to notify user {chat_id} for {label}: {e}")
    _set_ad_running(sess, slot_idx, False)
    return True

def _ad_current_price(sess, slot_idx: int) -> Decimal:
    slot_idx = _valid_slot(sess, slot_idx)
    _usdt = _usdt_dedicated_slot(sess, slot_idx)
    if _usdt is not None:
        return _usdt["current_price"]
    return sess.current_price if slot_idx == -1 else sess.extra_ad_slots[slot_idx]["current_price"]

def _ceiling_ref(sess, slot_idx: int):
    """Last real ceiling Bybit has confirmed for THIS ad slot (see
    _set_ad_current_price, which keeps this in sync with reality)."""
    return getattr(sess, "last_known_ceiling_by_slot", {}).get(slot_idx)

def _set_ceiling_ref(sess, slot_idx: int, value):
    store = getattr(sess, "last_known_ceiling_by_slot", None)
    if store is None:
        store = {}
        sess.last_known_ceiling_by_slot = store
    store[slot_idx] = value

def _pending_ceiling(sess, slot_idx: int):
    """A discovered-but-not-yet-posted ceiling for THIS ad slot (ran out of
    budget, or the post itself was rejected) — worth a plain 1-call retry
    before ever spending 2 calls on a fresh probe."""
    return getattr(sess, "pending_ceiling_by_slot", {}).get(slot_idx)

def _set_pending_ceiling(sess, slot_idx: int, value):
    store = getattr(sess, "pending_ceiling_by_slot", None)
    if store is None:
        store = {}
        sess.pending_ceiling_by_slot = store
    store[slot_idx] = value

def _last_ceiling_attempt(sess, slot_idx: int):
    """The raw (pre-collision) ceiling value THIS slot last actually acted
    on — attempted a post against, whether it succeeded, got nudged, or
    was rejected. Used to tell "the raw ceiling genuinely moved higher
    since last time" apart from "my own posted price sits below the raw
    ceiling because collision-avoidance deliberately nudged it down" —
    the two look identical if you only compare last_known vs cur_p, which
    is what caused the endless-identical-repost bug: an ad nudged $10-17
    below the true ceiling for collision reasons would see that same
    static gap as "room to catch up" on EVERY poll forever, re-triggering
    a retry that just re-posts the exact same number again and again."""
    return getattr(sess, "last_ceiling_attempt_by_slot", {}).get(slot_idx)

def _set_last_ceiling_attempt(sess, slot_idx: int, value):
    store = getattr(sess, "last_ceiling_attempt_by_slot", None)
    if store is None:
        store = {}
        sess.last_ceiling_attempt_by_slot = store
    store[slot_idx] = value

# NGN fast-chase: the spot-derived (formula) price and Bybit's real ceiling are
# on DIFFERENT scales for NGN (Bybit's own NGN reference differs from the
# user's NGN/USDT ref — e.g. formula 94,006,803 vs real ceiling 94,378,381),
# so "formula − real ceiling" is permanently hugely negative and never clears
# the threshold. For NGN the question that actually matters is "has the
# spot-derived price RISEN since the last time we probed/posted", so this keeps
# the formula value as of the last probe per slot and fast-chase compares
# fresh formula values against THAT (formula vs formula). USD keeps its
# original ceiling comparison untouched (its formula and ceiling line up).
def _uses_formula_baseline(currency_id: str) -> bool:
    return str(currency_id).upper() == "NGN"

def _formula_baseline(sess, slot_idx: int):
    return getattr(sess, "formula_baseline_by_slot", {}).get(slot_idx)

def _set_formula_baseline(sess, slot_idx: int, value):
    store = getattr(sess, "formula_baseline_by_slot", None)
    if store is None:
        store = {}
        sess.formula_baseline_by_slot = store
    store[slot_idx] = value

def _required_fresh_move(sess, slot_idx: int, currency: str, token: str, reference_price, fallback_gap):
    """How much the underlying raw ceiling needs to have moved past what
    this slot already probed/resolved a post from before it's worth
    trying again — matched to THIS ad's own real spacing requirement
    instead of one flat number shared by every slot:
      - Senior-most ad (nothing to defer to, e.g. Ad 1): no extra
        requirement beyond the normal fast-chase reaction gap
        (fallback_gap, $0.50/₦1,500) — it can react to any real move.
      - One ad below it (e.g. Ad 2): needs its own real spacing to have
        opened up — $9/₦12,600 — before a re-probe can possibly produce
        a genuinely different final price.
      - Two ads below (e.g. Ad 3): $18/₦25,200.
    A flat number was wrong in both directions: too loose for Ad 1
    (which doesn't need this extra gate at all) and too tight for
    Ad 2/Ad 3, whose own required spacing is bigger than any single flat
    guess — confirmed in production by repeated wasted probe-and-repost
    cycles for a price that could never have been different once you
    account for the ad's own $9/$18 offset.
    """
    resolved, _ = _resolve_price_collision(sess, slot_idx, currency, token, reference_price)
    own_gap = reference_price - resolved
    return own_gap if own_gap > 0 else fallback_gap

# ─────────────────────────────────────────────────────────────────────────
# Cycle-restart-on-fast-chase (floating mode only)
# ─────────────────────────────────────────────────────────────────────────
# Bybit resets its own "5 min to auto-offline" countdown on a USD/NGN ad
# every time the ad is successfully modified — not just on the bot's own
# scheduled cycle. So whenever fast-chase pushes a price up between
# scheduled cycles, the bot's own next-scheduled-cycle timer for THAT slot
# should restart too, the same way Bybit's real countdown just did —
# otherwise the bot's schedule silently drifts out of sync with what
# Bybit is actually counting down, and a scheduled cycle can fire only a
# couple of minutes after a fast-chase post instead of a full interval
# later.
#
# Tracked PER SLOT (Ad 1/2/3 each have their own independent Bybit-side
# countdown, same convention as the modify budget / ceiling ref above) and
# uses the asyncio loop's own monotonic clock — the same clock
# auto_update_loop already schedules its waits against — so there's no
# wall-clock/monotonic-clock mismatch between the two tasks.
def _last_fast_modify_ts(sess, slot_idx: int):
    """Loop-clock timestamp of this slot's last successful fast-chase
    post, or None if fast-chase hasn't posted anything for it yet since
    this loop iteration's wait phase began watching."""
    return getattr(sess, "last_fast_modify_ts_by_slot", {}).get(slot_idx)

def _touch_last_fast_modify(sess, slot_idx: int):
    store = getattr(sess, "last_fast_modify_ts_by_slot", None)
    if store is None:
        store = {}
        sess.last_fast_modify_ts_by_slot = store
    store[slot_idx] = asyncio.get_event_loop().time()


# ─────────────────────────────────────────────────────────────────────────
# 📉 Down Price monitoring (floating mode, USD/BTC + USD/ETH only)
# ─────────────────────────────────────────────────────────────────────────
# Why: when Fast Update RAISES a floating ad's price, Bybit restarts its own
# edit timer for that ad. The scheduled cycle exists to follow the market
# back DOWN, so it must not start counting (and edit) until the spot price
# has genuinely fallen far enough. Per ad slot, independently:
#
#   state "monitoring" — a Fast Update just raised the price. The cycle
#       countdown is NOT running. Every fast-chase tick measures the gap
#         gap = (ad's current live price) − (latest spot-derived price)
#       i.e. how far the market-derived price has fallen BELOW what the ad is
#       posting right now. Once  gap  >  the user's Down Price the state flips
#       to "countdown". (A Fast Update raise lifts the ad to the derived price,
#       so the gap restarts from ~0 — that is the "reference reset". If the ad
#       already sits more than Down Price above the derived price, the
#       countdown starts on the very next tick.)
#   state "countdown"  — the normal cycle countdown (the user's configured
#       interval) is running from `cd_started_ts`. If Fast Update raises the
#       price again meanwhile, the countdown is cancelled and the state goes
#       back to "monitoring" with a fresh reference.
#
# There is exactly ONE timer: `_down_gate` at the top of every scheduled
# cycle. While a slot is monitored, auto_update_loop skips its own wait phase
# and lets the gate decide when the next cycle may start.
#
# Everything lives in the slot's own settings dict under "down_price" (the
# user's threshold) and "down_mon" (the state below) — both JSON-safe wall-
# clock values — so _save_settings persists them to the DB and the Auto
# Resume Agent / a redeploy restores them (see _down_init_on_start).
#   down_mon = {"state", "ref" (ad price at the last raise), "derived" (latest
#               spot-derived price), "gap", "last_edit_ts", "cd_started_ts"}
_DOWN_STATE_MAX_AGE_SECS = 1800   # a persisted state older than this is ignored on restart
_DOWN_PERSIST_MIN_GAP    = 15     # throttle DB writes while the market is moving
_down_last_persist: dict = {}     # uid -> epoch of last write
_down_dirty: set         = set()  # uids with a throttled write still pending


def _down_threshold(s: dict, ad_data: dict):
    """The user's Down Price (Decimal) if monitoring applies to this ad
    right now — floating mode on USD/BTC or USD/ETH with a threshold set —
    else None."""
    if not s or not ad_data or s.get("mode") != "floating":
        return None
    pair = (str(ad_data.get("currencyId", "")).upper(), str(ad_data.get("tokenId", "")).upper())
    if pair not in bybit.DOWN_PRICE_PAIRS:
        return None
    try:
        val = Decimal(str(s.get("down_price") or "").strip() or "0")
    except Exception:
        return None
    return val if val > 0 else None


def _down_mon(s: dict) -> dict:
    mon = s.get("down_mon")
    if not isinstance(mon, dict):
        mon = {}
        s["down_mon"] = mon
    return mon


def _down_persist(uid: int, force: bool = False):
    """Write settings (incl. down_mon) to the DB. Throttled while the
    market is moving; transitions pass force=True."""
    now = datetime.now().timestamp()
    if not force and now - _down_last_persist.get(uid, 0) < _DOWN_PERSIST_MIN_GAP:
        _down_dirty.add(uid)
        return
    _down_last_persist[uid] = now
    _down_dirty.discard(uid)
    try:
        _save_settings(uid)
    except Exception as e:
        logger.debug(f"[DownPrice] persist failed for {uid}: {e}")


def _down_flush(uid: int):
    """Called every fast-chase tick — writes a throttled-away update once
    the throttle window has passed."""
    if uid in _down_dirty:
        _down_persist(uid)


def _down_record_edit(uid: int, s: dict):
    """A successful ad edit just happened (scheduled cycle or Fast Update)."""
    _down_mon(s)["last_edit_ts"] = datetime.now().timestamp()
    _down_persist(uid)


def _down_note_edit(uid: int, s: dict, ad_data: dict):
    if _down_threshold(s, ad_data) is not None:
        _down_record_edit(uid, s)


def _down_on_fast_increase(uid: int, s: dict, posted_price: Decimal, derived: Decimal, label: str):
    """Fast Update raised the price → the gap between the ad and the derived
    price restarts from this post (reference := the price just posted) and
    downward monitoring (re)starts. Cancels any running countdown."""
    mon = _down_mon(s)
    was = mon.get("state")
    mon.update(state="monitoring", ref=str(posted_price), ref_derived=str(derived), derived=str(derived), gap="0",
               last_edit_ts=datetime.now().timestamp(), cd_started_ts=None)
    logger.info(f"[DownPrice] {label} Fast Update raised the price to {posted_price} (derived {derived}) — "
                f"reference reset, monitoring restarted (was {was or 'idle'}); cycle countdown cancelled")
    _down_persist(uid)


def _down_on_cycle_done(uid: int, s: dict):
    """A scheduled cycle just finished → the normal countdown starts now —
    UNLESS a Fast Update landed mid-cycle and put the slot back into
    monitoring, in which case that state wins."""
    mon = _down_mon(s)
    if mon.get("state") == "monitoring":
        return
    mon["state"] = "countdown"
    mon["cd_started_ts"] = datetime.now().timestamp()
    _down_persist(uid)


def _down_tick(uid: int, s: dict, ad_data: dict, derived: Decimal, cur_p: Decimal, label: str):
    """One monitoring comparison (called every fast-chase tick):
    gap = ad's current price − latest spot-derived price. Returns a
    user-facing message string when the countdown has just started."""
    thr = _down_threshold(s, ad_data)
    if thr is None:
        return None
    mon = _down_mon(s)
    gap = cur_p - derived
    # NGN: the ad's price is Bybit's real ceiling, which isn't on the same
    # scale as the spot-derived formula price — so measure the fall of the
    # derived price from the derived price recorded at the last raise.
    if str(ad_data.get("currencyId", "")).upper() == "NGN":
        _rd = mon.get("ref_derived")
        if _rd not in (None, ""):
            try:
                gap = Decimal(str(_rd)) - derived
            except Exception:
                pass
    mon["derived"] = str(derived)
    mon["gap"] = str(gap)
    if mon.get("state") != "monitoring":
        return None
    if gap > thr:
        mon["state"] = "countdown"
        mon["cd_started_ts"] = datetime.now().timestamp()
        logger.info(f"[DownPrice] {label} derived {derived} is {gap} below the ad's price {cur_p} "
                    f"(> threshold {thr}) — cycle countdown started")
        _down_persist(uid, force=True)
        return (f"📉 <b>{label} — Down Price reached</b>\n"
                f"Derived price <code>{derived:.2f}</code> is <code>{gap:.2f}</code> below your ad "
                f"<code>{cur_p:.2f}</code> (threshold <code>{thr}</code>). Cycle countdown started.")
    return None


def _down_log_cycle_start(s: dict, ad_data: dict, label: str, cycle: int):
    """Spec: record, at the start of every cycle, the reference price, the
    latest market price, the threshold, the monitoring state and the last
    successful edit time."""
    thr = _down_threshold(s, ad_data)
    if thr is None:
        return
    mon = _down_mon(s)
    last = mon.get("last_edit_ts")
    last_s = datetime.fromtimestamp(last).strftime("%H:%M:%S") if last else "n/a"
    logger.info(f"[DownPrice] {label} cycle {cycle} start — ref={mon.get('ref')} derived={mon.get('derived')} gap={mon.get('gap')} "
                f"threshold={thr} state={mon.get('state') or 'idle'} last_edit={last_s}")


def _down_init_on_start(uid: int, s: dict, ad_data: dict, label: str, resumed: bool):
    """Called when an ad's loop starts. A MANUAL start always begins clean
    (the first cycle posts right away, exactly as before). An Auto Resume /
    redeploy restart keeps a recent persisted state, so a slot that was
    waiting for the market to fall keeps waiting instead of editing the
    moment the bot comes back."""
    if _down_threshold(s, ad_data) is None:
        return
    mon = _down_mon(s)
    last = mon.get("last_edit_ts") or 0
    fresh = (datetime.now().timestamp() - last) <= _DOWN_STATE_MAX_AGE_SECS
    if resumed and fresh and mon.get("state") in ("monitoring", "countdown"):
        logger.info(f"[DownPrice] {label} resumed with saved state={mon.get('state')} ref={mon.get('ref')}")
        return
    s["down_mon"] = {}
    logger.info(f"[DownPrice] {label} started clean (resumed={resumed})")


def _down_flag_resume(sess, slot_idx: int):
    """Mark that this slot's loop is being restarted by Auto Resume."""
    st = getattr(sess, "down_resume_slots", None)
    if st is None:
        st = set()
        sess.down_resume_slots = st
    st.add(slot_idx)


async def _down_gate(sess, slot_idx: int, s: dict, ad_data: dict, interval_secs: int, label: str) -> bool:
    """The single cycle timer for a monitored slot. Blocks while monitoring,
    and for the remainder of the countdown (interval measured from when the
    countdown started). Returns False only if the ad was stopped meanwhile."""
    logged = False
    while _ad_running(sess, slot_idx):
        if _down_threshold(s, ad_data) is None:
            return True
        mon = _down_mon(s)
        st = mon.get("state")
        if st == "monitoring":
            if not logged:
                logger.info(f"[DownPrice] {label} holding next cycle — monitoring for a drop of "
                            f"{s.get('down_price')} from ref {mon.get('ref')}")
                logged = True
            await asyncio.sleep(1)
            continue
        if st == "countdown" and mon.get("cd_started_ts"):
            remaining = mon["cd_started_ts"] + interval_secs - datetime.now().timestamp()
            if remaining > 0:
                await asyncio.sleep(min(1.0, remaining))
                continue
        return True
    return False


async def _resync_price_from_bybit(ad_id: str, creds: dict, sess, slot_idx: int, fallback_price, tag: str):
    """
    A 90043 rejection ("price differs from your existing ad by less than
    0%") only tells us the price we just tried was too close to what's
    live — it does NOT confirm our guess IS what's live. The old recovery
    here just assumed the rejected submission was now the real price and
    wrote it straight into the tracked state. At the old $3/₦5,000 gaps
    that assumption was usually close enough not to matter; at tighter
    thresholds a wrong guess drifts the tracked price away from Bybit's
    actual value, and every later decision compounds the error — this is
    exactly what produced the Ad 2/Ad 3 stall in production logs (endless
    90043s, never an accepted modify, while Ad 1 kept succeeding).

    So instead of guessing, ask Bybit directly via get_ad_details — one
    extra read call, only on the rejection path (never on every poll),
    cheap insurance against that whole class of bug. Falls back to the
    old guess only if the lookup itself fails, so a transient API error
    doesn't leave the tracked price stale forever.
    """
    try:
        details = await asyncio.get_event_loop().run_in_executor(
            _ad_executor, partial(get_ad_details, ad_id, creds=creds)
        )
        if details.get("retCode", details.get("ret_code", -1)) == 0:
            real_price = details.get("result", {}).get("price")
            if real_price not in (None, ""):
                real_price = Decimal(str(real_price))
                _set_ad_current_price(sess, slot_idx, real_price)
                logger.info(f"{tag} confirmed real live price from Bybit directly: {real_price}")
                return real_price
    except Exception as e:
        logger.warning(f"{tag} get_ad_details lookup failed during 90043 resync — {e}")
    _set_ad_current_price(sess, slot_idx, fallback_price)
    logger.warning(f"{tag} get_ad_details lookup unavailable — falling back to guess-sync at {fallback_price}")
    return fallback_price


def _set_ad_current_price(sess, slot_idx: int, price, collision_adjusted: bool = False):
    slot_idx = _valid_slot(sess, slot_idx)
    _usdt = _usdt_dedicated_slot(sess, slot_idx)
    if _usdt is not None:
        _usdt["current_price"] = price
    elif slot_idx == -1:
        sess.current_price = price
    else:
        sess.extra_ad_slots[slot_idx]["current_price"] = price
    # Keep the fast-chase chase-ceiling reference in sync with reality, for
    # ANY ad slot (Ad 1/2/3, not just Ad 1). This is the fix for a real
    # staleness bug: the scheduled cycle can push an ad's price up or down
    # independently of fast-chase, and if the ceiling reference weren't
    # refreshed here too, fast-chase would keep comparing fresh spot prices
    # against a stale number that no longer reflects what's actually live
    # on Bybit. Every confirmed price change, from ANY source, is new
    # information about reality and resets this baseline for that slot.
    #
    # EXCEPTION — collision_adjusted=True: this price was deliberately
    # nudged BELOW the real known ceiling to stay clear of a senior ad
    # (Ad 2 under Ad 1, Ad 3 under Ad 1/2), so `price` here is NOT a fresh
    # statement about where the true ceiling is — it's a intentionally
    # lower number. Overwriting ceiling_ref down to it was the actual bug
    # behind Ad 2/Ad 3 endlessly re-posting the exact same price every
    # poll: next poll would see (true ceiling we just threw away) minus
    # (the nudged price we kept) as if it were fresh room to catch up,
    # when it was really just the static collision gap, forever re-
    # triggering a retry that resolves to the same number every time.
    # Leave the real discovered ceiling in place instead so future polls
    # only re-trigger when it genuinely rises further.
    if not collision_adjusted:
        _set_ceiling_ref(sess, slot_idx, price)
    _set_pending_ceiling(sess, slot_idx, None)

def _pick_ad_copy_price(competing: list):
    """Selection rule for Ad Copy: within an already-filtered (self-ads
    removed, wrong token/currency removed), already-ordered window of
    candidates (Bybit's own page-1 listing order — never re-sorted or
    re-ranked by us), copy exactly the price of the FIRST ad in that
    window — i.e. whatever ad sits at position #1 on page 1 once your
    own ad(s) are excluded. Bybit's /v5/p2p/item/online has no sort
    parameter at all, so items[] on page 1 already comes back in the
    exact "price highest to lowest" order a person sees live on the
    site; the only thing we do on top of that is skip past any of your
    own ad IDs.

    Previously this picked whichever price was the MOST COMMON across
    the window, to guard against a single outlier sitting at #1. That
    "clustering" behaviour is intentionally removed — it could copy a
    different ad than the one actually in position #1 on the real page,
    which no longer matches what the market shows. Copy Range (1-10 /
    1-20) still controls how deep to look ONLY for the purpose of
    skipping past your own ad(s); it no longer affects price selection.

    Returns (chosen_price_str, chosen_item) or (None, None) if the
    window is empty.
    """
    if not competing:
        return None, None
    top = competing[0]
    return str(top.get("price", "")), top


def _pick_ad_copy_price_windowed(combined: list):
    """Selection rule for the USDT/USD deep-window Ad Copy comparison.

    Given a deep window of market ads (ranks 1-300), choose whichever
    price appears MOST OFTEN within it — a price several independent ads
    have converged on is treated as a more reliable signal of the "real"
    market price than whatever sits at position #1, which can be a single
    outlier or a boosted/stale listing.

    JUNK PRICES ARE SKIPPED — some ads park at an obviously-fake decoy
    price (1 or below, or exactly 1.2) just to sit in the listing; no
    matter how many ads happen to share one of those exact values, it's
    never treated as the real dominant price. Ranking instead moves on to the
    next most-common price down the list. E.g. if 1 appears 46 times,
    1.014 appears 30 times, and 1.017 appears 40 times, the bot skips the
    46-count junk price entirely and copies 1.017 (the next-highest
    genuine ranking, not just whatever beats the junk price).

    Ties among genuine (non-junk) prices sharing the top frequency are
    broken by whichever appears EARLIEST in `combined` — i.e. Bybit's own
    return order (closer to rank 1 wins ties over ranks closer to 300).

    Returns (chosen_price_str, chosen_item) or (None, None) if the
    combined set is empty or every distinct price found is junk.
    """
    if not combined:
        return None, None
    from collections import Counter
    prices = [str(it.get("price", "")) for it in combined]
    counts = Counter(prices)
    first_seen = {}
    for idx, p in enumerate(prices):
        first_seen.setdefault(p, idx)
    # Rank distinct prices by frequency (highest first), ties broken by
    # earliest occurrence in `combined`.
    ranked = sorted(counts.keys(), key=lambda p: (-counts[p], first_seen[p]))
    for p in ranked:
        if _is_ad_copy_junk_price(p):
            logger.info(
                f"[AdCopy] skipping junk price {p} ({counts[p]} occurrence(s)) — "
                f"moving to next-ranked price"
            )
            continue
        idx = first_seen[p]
        return p, combined[idx]
    return None, None   # every distinct price found was junk


# Decoy/junk prices some USDT/USD ads park at just to sit in the listing —
# never realistic values for this pair, so never eligible to be copied no
# matter how many ads share one of them. See _pick_ad_copy_price_windowed.
# Anything at or below 0.99 is junk (covers 1, 0.9, 0.8, and everything
# else down that far), plus 1.2 specifically as an extra known decoy.
# Applies to USDT AD1, USDT AD2, and USDT AD3 alike (same function used by
# both the single-ad picker and the 3-way rank-rotation engine). Anything
# at or below 1 is junk — no legitimate USDT/USD price sits at or under
# parity — plus 1.2 specifically as an extra known decoy above parity.
_AD_COPY_JUNK_THRESHOLD = Decimal("1")
_AD_COPY_JUNK_EXTRA_VALUES = {Decimal("1.2")}

def _is_ad_copy_junk_price(price_str: str) -> bool:
    try:
        val = Decimal(price_str)
    except Exception:
        return False
    return val <= _AD_COPY_JUNK_THRESHOLD or val in _AD_COPY_JUNK_EXTRA_VALUES


def _market_ads_query_side(ad_data: dict) -> str:
    """Which 'side' value to pass to /v5/p2p/item/online when looking for
    ads that actually compete with this one.

    REVERTED from the earlier "flip" logic. Live test (2026-09-13) showed
    querying the FLIPPED side returned a stale, wrong-looking cluster of
    prices (e.g. Adi_Melo at 0.800 when the live site showed ~0.98) —
    the flip was not correct in production despite the earlier note
    claiming it was confirmed empirically. Per Bybit's own docs, "side"
    on /v5/p2p/item/online is just 0=buy / 1=sell for the ads being
    RETURNED, with no reference to "your own ad" at all — so the ads
    that actually compete with yours are simply the ones posted with the
    SAME side value as your own ad. No flipping.
    """
    return str(ad_data.get("side", "0")).strip()


async def _fetch_market_ads_up_to(token: str, currency: str, side: str,
                                   total: int, creds) -> list:
    """Fetch up to `total` market ads for the "View Market Ads List"
    diagnostic, paging in chunks of 100 (Bybit's per-page cap) and
    concatenating in the SAME order Bybit returns them (page 1's order is
    the live "price highest to lowest" ordering — never re-sort here).
    Stops early if a page comes back short (no more ads available).
    """
    items: list = []
    page = 1
    PAGE_CAP = 100
    while len(items) < total:
        remaining  = total - len(items)
        fetch_size = min(PAGE_CAP, max(remaining, 10))
        resp = await asyncio.get_event_loop().run_in_executor(
            _ad_executor, get_market_ads, token, currency, side, page, fetch_size, creds
        )
        page_items = (resp.get("result") or {}).get("items", []) if isinstance(resp, dict) else []
        if not page_items:
            break
        items.extend(page_items)
        if len(page_items) < fetch_size:
            break  # Bybit ran out of ads before filling the page
        page += 1
    return items[:total]


async def _fetch_market_ads_range(token: str, currency: str, side: str,
                                   start_rank: int, end_rank: int, creds) -> list:
    """Fetch ONLY the market-ad ranks in [start_rank, end_rank] (1-based,
    inclusive), using Bybit's own page numbers DIRECTLY rather than always
    accumulating from page 1 — e.g. ranks 301-600 needs only pages 4-6
    (3 requests), not 6 requests starting from page 1.

    This is what makes Merchant Watch's sticky-range preference actually
    fast: once a cycle knows the merchant lives in 301-600, EVERY cycle
    after that fetches only those 3 pages, not both halves (6 pages)
    every time — cutting fetch time roughly in half for the common case
    where the merchant hasn't moved.
    """
    PAGE_CAP    = 100
    first_page  = (start_rank - 1) // PAGE_CAP + 1
    last_page   = (end_rank   - 1) // PAGE_CAP + 1
    items: list = []
    for page in range(first_page, last_page + 1):
        resp = await asyncio.get_event_loop().run_in_executor(
            _ad_executor, get_market_ads, token, currency, side, page, PAGE_CAP, creds
        )
        page_items = (resp.get("result") or {}).get("items", []) if isinstance(resp, dict) else []
        items.extend(page_items)
        if len(page_items) < PAGE_CAP:
            break   # Bybit ran out of ads before filling the page
    # `items` currently spans ranks [(first_page-1)*100+1 .. ...] — slice
    # down to the EXACT window the caller asked for.
    offset_start = start_rank - ((first_page - 1) * PAGE_CAP) - 1
    offset_end   = offset_start + (end_rank - start_rank + 1)
    return items[max(offset_start, 0):offset_end]


# ─────────────────────────────────────────
# ➕ Quick Market "Additional Amount" (BTC/NGN only) + Bybit rotation caption
# ─────────────────────────────────────────
# Only users who SET an amount are affected — `_qm_add_amount` returns None for
# everyone else and every old code path then runs exactly as before.
# Driven ONLY by the Rank #1 snapshot price S (never by ad IDs / rank position):
#   • new snapshot price S          → post S + amount IMMEDIATELY (no waiting)
#   • then compare with the snapshot once it has had a moment to reflect the edit:
#       - snapshot == our price     → settled, nothing to do
#       - snapshot unchanged (S)    → Bybit didn't take it → edit back to S
#       - snapshot shows another new price → post (new price + amount) again
#   • no new snapshot price         → no edit
_QM_ADD_MAX = Decimal("1000000")
# Grace (seconds) after our edit before "snapshot didn't change" is judged — gives
# Bybit + the 2s snapshot refresh time to show the new price. Not a pre-edit wait.
_QM_ADD_SETTLE_SECS = float(os.getenv("QM_ADD_SETTLE_SECS", "4") or 4)
_QM_ADD_STATE: dict = {}   # (chat_id, slot_idx) -> {"base","posted","posted_at","amt","pending_base"}


def _qm_add_amount(s: dict, ad_data: dict):
    """Decimal > 0 when this slot runs Quick Market on BTC/NGN with an additional
    amount set; otherwise None (feature off)."""
    if s.get("mode") != "decodo_market" or not _is_btc_ngn_ad(ad_data or {}):
        return None
    raw = str(s.get("qm_add_amount") or "").strip().replace(",", "")
    if not raw:
        return None
    try:
        v = Decimal(raw)
    except (InvalidOperation, ValueError):
        return None
    return v if v > 0 else None


def _qm_add_commit(chat_id, slot_idx, posted_price):
    """Called after Bybit accepted a post made by the additional-amount logic."""
    st = _QM_ADD_STATE.get((chat_id, slot_idx))
    if st and "pending_base" in st:
        try:
            from datetime import timezone as _tz
            st["base"]      = st.pop("pending_base")
            st["posted"]    = Decimal(str(posted_price))
            st["posted_at"] = datetime.now(_tz.utc)
        except (InvalidOperation, ValueError):
            pass


def _qm_add_decide(chat_id, slot_idx, s, ad_data, snap, add):
    """Returns ("skip", reason) or ("post", {"target","base","kind"}); kind is
    "add" (snapshot + amount) or "revert" (back to the plain snapshot price)."""
    st = _QM_ADD_STATE.setdefault((chat_id, slot_idx), {})
    S = snap["latest_price"]
    ad_price = ad_data.get("price")
    base, posted = st.get("base"), st.get("posted")
    amt_changed = st.get("amt") != add
    st["amt"] = add

    # User just changed the amount and we know the price it was built on → re-apply once.
    if amt_changed and base is not None and not _price_str_equal(ad_price, base + add):
        st["pending_base"] = base
        return "post", {"target": base + add, "base": base, "kind": "add"}

    if _price_str_equal(ad_price, S):
        return "skip", f"ad price equals snapshot ({S}) — in sync"

    # We posted base+amount and the snapshot is still the old price → was it accepted?
    if (base is not None and posted is not None
            and _price_str_equal(S, base) and _price_str_equal(ad_price, posted)):
        posted_at, fetched = st.get("posted_at"), snap.get("fetched_at")
        if posted_at is not None and (fetched is None
                or (fetched - posted_at).total_seconds() < _QM_ADD_SETTLE_SECS):
            return "skip", "waiting for the snapshot to reflect our edit"
        st["pending_base"] = S
        return "post", {"target": S, "base": S, "kind": "revert"}

    # A snapshot price we haven't acted on (or the ad drifted) → apply now, no waiting.
    st["pending_base"] = S
    return "post", {"target": S + add, "base": S, "kind": "add"}


def _fmt_lagos(dt) -> str:
    """Aware datetime → 'h:mm AM/PM' in Nigeria time (WAT)."""
    try:
        from zoneinfo import ZoneInfo
        local = dt.astimezone(ZoneInfo("Africa/Lagos"))
    except Exception:
        from datetime import timezone as _tz
        local = dt.astimezone(_tz(timedelta(hours=1)))
    return local.strftime("%I:%M %p").lstrip("0")


def _interval_text(minutes: int) -> str:
    if minutes % 60 == 0:
        h = minutes // 60
        return "1 hour" if h == 1 else f"{h} hours"
    return f"{minutes} min"


def _rotation_pair_for_ad(ad_data: dict):
    """(collector pair key, label) whose Bybit price rotation we show for this
    ad, or None. BTC/NGN, USDT/NGN and USDC/NGN."""
    tok = (ad_data.get("tokenId") or "").upper()
    cur = (ad_data.get("currencyId") or "").upper()
    if cur == "NGN" and tok in ("BTC", "USDT", "USDC"):
        return f"{tok}_NGN", f"{tok}/NGN"
    return None


def _rotation_next_line(pair_key: str) -> str:
    """One short line for warnings: when the next Bybit rotation is expected."""
    try:
        info = get_rotation_info(pair_key)
    except Exception:
        return ""
    if info.get("next"):
        return f"\n🔄 Next Bybit rotation is expected around <code>{_fmt_lagos(info['next'])}</code> (Nigeria time)."
    return ""


def _rotation_caption(pair_key: str = "BTC_NGN", label: str = "BTC/NGN") -> str:
    """Bybit price-rotation analytics block for the Ad Price Bot caption."""
    try:
        info = get_rotation_info(pair_key)
    except Exception:
        return ""
    if info["rotating"]:
        return f"📡 <b>Bybit {label} price:</b> 🔄 rotating right now — new price settling…\n"
    if not info["last"]:
        return (f"📡 <b>Bybit {label} price rotation:</b> not recorded yet — it is learned "
                f"while a {label} Quick Market ad is running.\n")
    out = f"📡 <b>Bybit {label} price rotation</b>\n  • Last update: <code>{_fmt_lagos(info['last'])}</code> (Nigeria time)\n"
    if info["interval_min"] and info["next"]:
        out += (f"  • Cycle: about every {_interval_text(info['interval_min'])} (2 updates confirmed)\n"
                f"  • Next update: ~<code>{_fmt_lagos(info['next'])}</code>"
                f"{' (projected)' if info['projected'] else ''}\n")
    else:
        out += "  • Cycle: learning — one more update needed to confirm the timing\n"
    return out


# ── USDT/NGN + USDC/NGN Quick Market profit check ──
# Quick Market copies the SELL page's Rank #1 price, but only edits while it is
# LOWER than the BUY page's Rank #1 price. Otherwise the market is "in loss":
# no edit, a warning, and the bot waits for the market to rotate.
_QM_GATE_PAIRS = ("USDT_NGN", "USDC_NGN")
_QM_GATE_WARN_SECS = int(os.getenv("QM_GATE_WARN_MINS", "30") or 30) * 60
_QM_UNCHANGED_LOGGED: dict = {}   # (chat_id, slot_idx) -> last price we logged "unchanged" for (log de-dupe)


def _qm_lat_log(label, chat_id, ctx):
    """[QM-LAT] timing line after a Quick Market edit went through:
    snapshot_age_at_decision = how old the snapshot was when the loop acted on it,
    edit_took = decision -> Bybit answered (includes pacing/10006 waits),
    total_since_snapshot = their sum. No-op when ctx is None."""
    if not ctx:
        return
    try:
        pair, age, t_dec = ctx
        took = time.time() - t_dec
        logger.info(f"[QM-LAT] u={chat_id} {label} {pair} snapshot_age_at_decision={age:.2f}s "
                    f"edit_took={took:.2f}s total_since_snapshot={age + took:.2f}s")
    except Exception:
        pass


_QM_GATE_STATE: dict = {}   # (chat_id, slot_idx) -> {"blocked": bool, "last_warn": float, "unknown_since": float|None}


def _price_str_equal(a, b) -> bool:
    """True if two price-like values represent the SAME number, even if
    their exact text differs (trailing zeros, '1200' vs '1200.00', etc).
    Comparing prices as raw text is what caused USDT AD2/AD3 to get
    re-edited every single cycle even though the price hadn't actually
    changed: different competing ads (or the same ad reported with
    different formatting between polls) can list numerically-identical
    prices with cosmetically different strings, and a raw `==` treats
    those as a real change. Falls back to exact string equality only if
    either value truly isn't parseable as a number."""
    if a is None or b is None:
        return False
    try:
        return Decimal(str(a)) == Decimal(str(b))
    except (InvalidOperation, ValueError, TypeError):
        return str(a) == str(b)


def _rank_ad_copy_prices(combined: list, top_n: int) -> list:
    """Like _pick_ad_copy_price_windowed but returns up to `top_n` DISTINCT
    non-junk prices, ranked by occurrence count (highest first, ties
    broken by earliest occurrence in `combined`). Used by the USDT triad
    coordinator, which needs the whole top-N ranking at once (not just
    #1) to decide which participant holds which rank.

    Groups by NUMERIC VALUE (Decimal), not raw string — two ads listing
    the "same" price with different formatting (e.g. "1200" vs "1200.00")
    are the same price on Bybit and must be counted together, or a
    genuinely-leading price can get split across its cosmetic variants
    and under-counted/mis-ranked.
    """
    if not combined:
        return []
    from collections import Counter
    raw_prices  = [str(it.get("price", "")) for it in combined]
    decimal_of  = {}   # Decimal value -> first raw string seen for it (kept for display/posting)
    values      = []
    for p in raw_prices:
        try:
            d = Decimal(p)
        except (InvalidOperation, ValueError):
            continue
        values.append(d)
        decimal_of.setdefault(d, p)
    counts = Counter(values)
    first_seen = {}
    for idx, d in enumerate(values):
        first_seen.setdefault(d, idx)
    ranked = sorted(counts.keys(), key=lambda d: (-counts[d], first_seen[d]))
    result = []
    for d in ranked:
        p = decimal_of[d]
        if _is_ad_copy_junk_price(p):
            continue
        result.append(p)
        if len(result) >= top_n:
            break
    return result


def _find_usdt_ad1_slot_idx(sess):
    """Whichever REAL ad slot (never -2/-3 — those are USDT AD2/AD3
    themselves) is confirmed USDT/USD AND in ad_copy mode — i.e.
    'USDT AD1', wherever the user happened to configure it. None if not
    set up yet."""
    for i in range(-1, sess.total_ad_slots() - 1):
        ad_data = _ad_data_of(sess, i)
        s = _ad_settings(sess, i)
        if (ad_data.get("tokenId","").upper() == "USDT"
                and ad_data.get("currencyId","").upper() == "USD"
                and s.get("mode") == "ad_copy"):
            return i
    return None


def _usdt_triad_participants(sess) -> list:
    """Slot indices of whichever of {USDT AD1, USDT AD2, USDT AD3} are
    CURRENTLY marked running right now. AD1's slot_idx varies (wherever
    the user configured it); AD2/AD3 are always -2/-3."""
    participants = []
    ad1_idx = _find_usdt_ad1_slot_idx(sess)
    if ad1_idx is not None and _ad_running(sess, ad1_idx):
        participants.append(ad1_idx)
    if sess.usdt_ad2 is not None and _ad_running(sess, -2):
        participants.append(-2)
    if sess.usdt_ad3 is not None and _ad_running(sess, -3):
        participants.append(-3)
    return participants


async def _usdt_triad_reconcile(bot, chat_id: int, sess):
    """Call this right after starting OR stopping any of {USDT AD1, USDT
    AD2, USDT AD3} — decides whether the shared rank-rotation coordinator
    should be running, and starts/stops it (and any individual per-slot
    task) accordingly:
      • 0 or 1 active participants → coordinator OFF. Exactly 1 active
        participant gets the plain individual auto_update_loop (original
        single-ad Ad Copy behavior — always just copies the #1 dominant
        price, nothing to rotate with).
      • 2+ active participants → coordinator ON, and any individual task
        one of them might still be holding is cancelled first (the
        coordinator posts on their behalf directly — see
        _usdt_triad_loop).
    """
    participants = _usdt_triad_participants(sess)

    if len(participants) >= 2:
        # Kill any individual tasks these participants might still be
        # running solo — the coordinator takes over posting for all of them.
        for idx in participants:
            t = None
            if idx == -2 and sess.usdt_ad2:
                t = sess.usdt_ad2.get("task")
            elif idx == -3 and sess.usdt_ad3:
                t = sess.usdt_ad3.get("task")
            elif idx == -1:
                t = sess.refresh_task
            elif idx >= 0 and idx < len(sess.extra_ad_slots):
                t = sess.extra_ad_slots[idx].get("task")
            if t and not t.done():
                t.cancel()
            _set_ad_task(sess, idx, None)
        _was_running = sess.usdt_triad_running
        if not _was_running:
            sess.usdt_triad_running = True
            sess.usdt_triad_task = asyncio.create_task(_usdt_triad_loop(bot, chat_id))
            logger.info(f"[USDT Triad] coordinator started for user {chat_id} — participants: {[_ad_slot_label(i) for i in participants]}")
        # Short note only — the coordinator's own first cycle (which
        # starts immediately, no initial delay) will follow within
        # seconds with each participant's own detailed status message,
        # so a full bundled status here would just be a near-duplicate.
        try:
            note = "▶️ USDT/USD rank rotation engaged." if not _was_running else "🔁 USDT/USD rank rotation participant set changed."
            await _safe_send(bot, chat_id=chat_id, text=note)
        except Exception:
            pass
    else:
        if sess.usdt_triad_running:
            sess.usdt_triad_running = False
            if sess.usdt_triad_task and not sess.usdt_triad_task.done():
                sess.usdt_triad_task.cancel()
            sess.usdt_triad_task = None
            logger.info(f"[USDT Triad] coordinator stopped for user {chat_id} — fewer than 2 active participants")
        if len(participants) == 1:
            solo_idx = participants[0]
            task = asyncio.create_task(auto_update_loop(bot, chat_id, solo_idx))
            _set_ad_task(sess, solo_idx, task)
            logger.info(f"[USDT Triad] {_ad_slot_label(solo_idx)} handed back to solo Ad Copy loop")
            try:
                await _safe_send(bot, 
                    chat_id=chat_id,
                    text=(
                        f"⏸ USDT/USD rank rotation paused — only one participant left active.\n\n"
                        f"<b>{_ad_slot_label(solo_idx)}</b> switched back to solo Ad Copy mode "
                        f"(always tracks rank #1 of ranks 1-300)."
                    ),
                    parse_mode="HTML"
                )
            except Exception:
                pass
        else:
            try:
                await _safe_send(bot, chat_id=chat_id, text="⏹ USDT/USD rank rotation stopped — no participants active.")
            except Exception:
                pass


def _usdt_triad_status_text(sess, participants) -> str:
    """Human-readable rank/price summary for whichever of {USDT AD1, AD2,
    AD3} are currently active — sent every coordinator cycle, and on
    start/stop, so the user always has visibility into what the rotation
    engine currently thinks without needing to check logs."""
    lines = ["📊 <b>USDT/USD Rank Status</b>"]
    ranks = sess.usdt_triad_last_ranks or {}
    for idx in participants:
        price    = _ad_data_of(sess, idx).get("price", "?")
        rank     = ranks.get(idx)
        rank_str = f"Rank {rank}" if rank else "Rank —"
        lines.append(f"• <b>{_ad_slot_label(idx)}</b> — {rank_str} — <code>{_esc(str(price))}</code>")
    return "\n".join(lines)


async def _usdt_triad_loop(bot, chat_id: int):
    """Shared coordinator for the USDT/USD Ad Copy rank-rotation engine —
    started/stopped by _usdt_triad_reconcile once 2+ of {USDT AD1, USDT
    AD2, USDT AD3} are running together. Every cycle:

      1. Fetches the market ONCE (ranks 1-300) and ranks distinct
         non-junk prices by occurrence — P1 (most common) down to P_n,
         one per active participant.
      2. Checks each active participant's CURRENT live price against
         {P1..P_n}. Anyone already sitting on one of those prices KEEPS
         IT — zero edits, zero disruption to that ad's first-come-first-
         served position on Bybit — and is simply relabeled with
         whichever rank that price now holds.
      3. Anyone whose current price fell OUT of {P1..P_n} gets moved to
         whichever rank is left unclaimed by a "staying" participant —
         only THAT ad gets an actual modify_ad call this cycle.

    A market rotation that only shuffles WHICH ad holds which rank (with
    everyone already parked on a genuine top-N price) costs ZERO API
    calls — the same "skip unless something truly changed" principle the
    single-ad version already had, now coordinated across all
    participants at once instead of each deciding in isolation.
    """
    sess  = _s(chat_id)
    label = "[USDT Triad]"
    try:
        while sess.usdt_triad_running:
            participants = _usdt_triad_participants(sess)
            if len(participants) < 2:
                logger.info(f"{label} fewer than 2 active participants — stopping for user {chat_id}")
                await _usdt_triad_reconcile(bot, chat_id, sess)
                return

            creds = get_user_creds(chat_id, slot=_get_user_slot(chat_id))
            ref_ad_data = _ad_data_of(sess, participants[0])
            token    = ref_ad_data.get("tokenId", "USDT")
            currency = ref_ad_data.get("currencyId", "USD")
            side     = _market_ads_query_side(ref_ad_data)
            own_ids  = {_ad_settings(sess, i).get("ad_id", "") for i in participants}

            win_items = await _fetch_market_ads_up_to(token, currency, side, 300, creds)
            competing = [
                it for it in win_items
                if str(it.get("id","")) not in own_ids
                and it.get("tokenId","").upper()    == token.upper()
                and it.get("currencyId","").upper() == currency.upper()
            ]
            ranked_prices = _rank_ad_copy_prices(competing, len(participants))

            if not ranked_prices:
                logger.warning(f"{label} no usable (non-junk) price found in ranks 1-300 for user {chat_id} — skipping this pass")
                if _should_notify_now(_ad_settings(sess, participants[0]), "usdt_no_usable_price"):
                    await _safe_send(bot, chat_id=chat_id,
                        text="⚠️ <b>USDT/USD Rank Check</b> — no usable (non-junk) price found in ranks 1-300 this cycle. No changes made.",
                        parse_mode="HTML")
            else:
                current_prices = {i: str(_ad_data_of(sess, i).get("price","")) for i in participants}
                claimed_ranks  = {}
                staying        = set()
                for rank_i, price in enumerate(ranked_prices):
                    for idx in participants:
                        if idx in staying:
                            continue
                        if _price_str_equal(current_prices.get(idx), price):
                            claimed_ranks[rank_i] = idx
                            staying.add(idx)
                            break

                movers        = [idx for idx in participants if idx not in staying]
                vacant_ranks  = [i for i in range(len(ranked_prices)) if i not in claimed_ranks]
                moved_ok      = set()   # movers that actually succeeded this cycle
                move_fail     = {}      # mover_idx -> (ret_code, ret_msg) for movers that did NOT succeed
                auto_stopped  = set()   # movers stopped this cycle after 2 failures in a row

                if not movers:
                    logger.info(
                        f"{label} user {chat_id} — all {len(participants)} participant(s) already on "
                        f"genuine top-{len(participants)} prices {ranked_prices} — SKIPPING modify for all of them, "
                        f"nothing changed"
                    )
                else:
                    for mover_idx, rank_i in zip(movers, vacant_ranks):
                        price = ranked_prices[rank_i]
                        try:
                            new_p = Decimal(price)
                        except Exception:
                            logger.warning(f"{label} unreadable price {price!r} for {_ad_slot_label(mover_idx)} — skipping")
                            move_fail[mover_idx] = (-1, f"Unreadable market price {price!r}")
                            continue
                        s       = _ad_settings(sess, mover_idx)
                        ad_data = _ad_data_of(sess, mover_idx)
                        result = await asyncio.get_event_loop().run_in_executor(
                            _ad_executor, modify_ad, s["ad_id"], str(new_p), ad_data, creds
                        )
                        ret_code = result.get("retCode", result.get("ret_code", -1))
                        ret_msg  = result.get("retMsg",  result.get("ret_msg", "Unknown"))
                        if ret_code == 0:
                            ad_data["price"] = str(new_p)
                            _set_ad_current_price(sess, mover_idx, new_p)
                            _reset_ad_failures(sess, mover_idx)
                            claimed_ranks[rank_i] = mover_idx   # record where it actually landed
                            moved_ok.add(mover_idx)
                            logger.info(f"{label} {_ad_slot_label(mover_idx)} PRICE CHANGED — moved to rank {rank_i+1}: {new_p}")
                        else:
                            move_fail[mover_idx] = (ret_code, ret_msg)
                            n = _increment_ad_failures(sess, mover_idx)
                            logger.warning(
                                f"{label} {_ad_slot_label(mover_idx)} move to rank {rank_i+1} failed "
                                f"({ret_msg}) — failures={n}"
                            )
                            # Same 2-in-a-row threshold auto_update_loop's
                            # _handle_ad_cycle_failure uses elsewhere — this
                            # loop previously counted failures but never
                            # acted on them, so an ad could sit here failing
                            # every single cycle indefinitely while looking
                            # identical to "nothing needed to change" in the
                            # notification below.
                            if n >= 2:
                                _set_ad_running(sess, mover_idx, False)
                                _set_ad_task(sess, mover_idx, None)
                                auto_stopped.add(mover_idx)
                                try:
                                    await bot.send_message(chat_id=chat_id,
                                        text=(
                                            f"🛑 <b>{_ad_slot_label(mover_idx)} auto-stopped</b>\n\n"
                                            f"2 failed USDT/USD rank-move updates in a row.\n"
                                            f"Last error: <code>{ret_code}</code> — <code>{_esc(str(ret_msg))}</code>\n\n"
                                            f"Check/edit this ad directly on Bybit, then restart it from the bot."
                                        ),
                                        parse_mode="HTML")
                                except Exception:
                                    pass

                # Record the final rank assignment (used purely for status
                # messages — e.g. confirming "Ad 2 still in rank 2" the
                # next time the user starts/stops any of these 3 ads).
                sess.usdt_triad_last_ranks = {idx: rank_i + 1 for rank_i, idx in claimed_ranks.items()}

                # ── Per-participant notification, on EACH ONE'S OWN
                # interval — NOT a single bundled message on the shared
                # (fastest) checking cadence. The market is checked at
                # the fastest configured interval among all participants
                # (needed for the ranking comparison to be accurate and
                # for a mover to be caught promptly), but a slower ad
                # (e.g. Ad 1 set to 5 min) only gets ITS OWN notification
                # every 5 minutes — not every time a faster sibling's
                # 2-minute check happens to run.
                now = datetime.now()
                for idx in participants:
                    if idx in auto_stopped:
                        continue   # already got its own dedicated auto-stop message above
                    own_interval_secs = _ad_interval_seconds(
                        _ad_settings(sess, idx), _ad_data_of(sess, idx)
                    )
                    last = sess.usdt_triad_last_notify.get(idx)
                    if last is not None and (now - last).total_seconds() < own_interval_secs:
                        continue
                    sess.usdt_triad_last_notify[idx] = now
                    price = _ad_data_of(sess, idx).get("price", "?")
                    rank  = sess.usdt_triad_last_ranks.get(idx)
                    rank_str = f"Rank {rank}" if rank else "Rank —"
                    if idx in moved_ok:
                        verdict = "🔄 <b>Price changed</b> — moved to a new rank this cycle."
                    elif idx in move_fail:
                        # This is the case that used to be misreported as
                        # "No change — modify skipped": the ad WAS supposed
                        # to move and Bybit's modify call was actually
                        # attempted and rejected — this ad is stuck at its
                        # old price/rank until that's resolved, which looks
                        # nothing like "no change needed."
                        _fc, _fm = move_fail[idx]
                        verdict = (
                            f"⚠️ <b>Move FAILED</b> — Bybit rejected the edit: "
                            f"<code>{_fc}</code> — <code>{_esc(str(_fm))}</code>. "
                            f"Still at its previous price/rank."
                        )
                    else:
                        # Repeats of "no change" are pure noise on a fast interval — send
                        # at most one per cooldown per ad (moves/failures always go out).
                        if not _should_notify_now(_ad_settings(sess, idx), "usdt_rank_nochange"):
                            continue
                        verdict = "✅ <b>No change</b> — same price still holds this rank, modify skipped."
                    try:
                        await bot.send_message(
                            chat_id=chat_id,
                            text=(
                                f"📊 <b>{_ad_slot_label(idx)} — USDT/USD Rank Check</b>\n"
                                f"{rank_str} — <code>{_esc(str(price))}</code>\n"
                                f"{verdict}"
                            ),
                            parse_mode="HTML"
                        )
                    except Exception:
                        pass

            intervals = [
                _ad_interval_seconds(_ad_settings(sess, i), _ad_data_of(sess, i))
                for i in participants
            ]
            wait_secs = max(bybit.MIN_USDT_INTERVAL_SECONDS, min(intervals))
            for _ in range(wait_secs):
                if not sess.usdt_triad_running or len(_usdt_triad_participants(sess)) < 2:
                    break
                await asyncio.sleep(1)
    except asyncio.CancelledError:
        logger.info(f"{label} coordinator cancelled for user {chat_id}")
        raise
    except Exception as e:
        logger.error(f"{label} coordinator crashed for user {chat_id}: {e}")
    finally:
        sess.usdt_triad_running = False
        sess.usdt_triad_task    = None


def _is_usdt_usd_ad(ad_data: dict) -> bool:
    """True if this ad's pair is USDT/USD — the one pair allowed to run on
    a seconds-level interval (floor 5s, see MIN_USDT_INTERVAL_SECONDS)."""
    return (ad_data.get("tokenId", "").upper() == "USDT"
            and ad_data.get("currencyId", "").upper() == "USD")


def _interval_floor_secs(s: dict, ad_data: dict):
    """The seconds-level interval floor for this ad, or None if this ad
    uses the normal whole-minutes floor instead.
      • Quick Market (BTC/NGN, ETH/NGN, USDT/USD) → 1s
      • USDT/USD               → 5s
      • BTC/NGN in ad_copy / browserbase mode → 3s
    Floating/fixed BTC/NGN ads are NOT included — they keep the 2-minute
    floor, since they submit an edit every cycle rather than only on a
    genuine price change.
    """
    # Quick Market (BTC/NGN, ETH/NGN, USDT/NGN, USDC/NGN, USDT/USD) → 1s. Checked first so it
    # overrides the per-pair floors below; every other mode is unchanged.
    if s.get("mode") == "decodo_market" and direct_market_pair_key(
            ad_data.get("tokenId", ""), ad_data.get("currencyId", "")):
        return bybit.MIN_QUICK_MARKET_INTERVAL_SECONDS
    if _is_usdt_usd_ad(ad_data):
        return bybit.MIN_USDT_INTERVAL_SECONDS
    if _is_btc_ngn_ad(ad_data) and s.get("mode") in ("ad_copy", "browserbase_market"):
        return bybit.MIN_BTC_NGN_ADCOPY_INTERVAL_SECONDS
    return None


def _ad_interval_seconds(s: dict, ad_data: dict) -> int:
    """This ad's update interval in SECONDS.

    Most ads store `interval` as whole MINUTES (floor 2), so seconds =
    interval * 60. The copy modes (USDT/USD, and BTC/NGN in ad_copy) also
    support an `interval_secs` field holding a raw seconds value, which
    takes precedence when set and valid for that ad's floor. Keeping the
    old minutes field untouched means every other ad, and any copy-mode ad
    configured before this existed, keeps behaving exactly as before.
    """
    floor = _interval_floor_secs(s, ad_data)
    if floor is not None:
        raw = s.get("interval_secs")
        if raw:
            try:
                val = int(raw)
                if val >= floor:
                    return val
            except (TypeError, ValueError):
                pass
        # USDT/NGN + USDC/NGN Quick Market: when the user hasn't picked a seconds
        # interval, run at the floor (1s) instead of falling back to 2 minutes.
        if (s.get("mode") == "decodo_market"
                and direct_market_pair_key(ad_data.get("tokenId", ""), ad_data.get("currencyId", "")) in _QM_GATE_PAIRS):
            return floor
    try:
        return max(1, int(s.get("interval", 2))) * 60
    except (TypeError, ValueError):
        return 120


def _ad_interval_label(s: dict, ad_data: dict) -> str:
    """Human-readable interval for menus/status text."""
    secs = _ad_interval_seconds(s, ad_data)
    if secs % 60 == 0:
        return f"{secs // 60} min"
    return f"{secs} sec"


def _is_btc_ngn_ad(ad_data: dict) -> bool:
    """True if this ad's pair is BTC/NGN — the pair that uses prefix-based
    ("Close Price Range") Ad Copy rather than dominant-price Ad Copy."""
    return (ad_data.get("tokenId", "").upper() == "BTC"
            and ad_data.get("currencyId", "").upper() == "NGN")


def _find_btc_ngn_ad_copy_slot(sess, exclude_slot=None):
    """Slot index of the ONE ad already set to ad_copy mode on BTC/NGN, or
    None. Used to enforce the single-slot rule — two BTC/NGN ad_copy ads
    would chase the same prefix in the same market list and fight each
    other for the same price."""
    for i in range(-1, sess.total_ad_slots() - 1):
        if exclude_slot is not None and i == exclude_slot:
            continue
        s = _ad_settings(sess, i)
        if s.get("mode") != "ad_copy":
            continue
        if _is_btc_ngn_ad(_ad_data_of(sess, i)):
            return i
    return None


def _pick_close_range_price(items: list, prefix: str, own_ids: set = None, top_range: int = 1):
    """BTC/NGN "Close Price Range" pick.

    The user saves a leading-digits prefix (e.g. 1047435). Among all
    fetched market ads whose price starts with those exact digits, this
    ranks them highest-to-lowest and returns the `top_range`'th one —
    1 = the leading (highest) price in that band, 2 = second-highest,
    3 = third-highest, and so on.

    e.g. prefix 100200 against 100200.9, 100200.5, 100200.3, 100200.03:
      top_range=1 -> 100200.9  (leading)
      top_range=2 -> 100200.5  (2nd highest)
      top_range=3 -> 100200.3  (3rd highest)

    Comparison is done on the digits of the price with any decimal point
    stripped, so "1047435" matches 104743520.00 regardless of where the
    decimal falls. Returns (price_str, item) or (None, None) if there
    aren't at least `top_range` matches in the band.
    """
    prefix = str(prefix or "").strip()
    if not prefix or not items:
        return None, None
    own_ids = own_ids or set()
    try:
        top_range = max(1, int(top_range))
    except (TypeError, ValueError):
        top_range = 1

    matches = []   # [(Decimal price, item), ...]
    for it in items:
        if str(it.get("id", "")) in own_ids:
            continue          # never match against the user's own ad
        price_str = str(it.get("price", "") or "").strip()
        if not price_str:
            continue
        digits = price_str.replace(".", "").replace(",", "")
        if not digits.startswith(prefix):
            continue
        try:
            val = Decimal(price_str)
        except Exception:
            continue
        matches.append((val, it))

    if len(matches) < top_range:
        return None, None

    matches.sort(key=lambda pair: pair[0], reverse=True)
    picked_val, picked_item = matches[top_range - 1]
    return str(picked_item.get("price")), picked_item


def _ad_copy_range_n(s: dict) -> int:
    """How many page-1 positions deep to look — ONLY to skip past your
    own ad id(s), never to change which price gets picked (that's always
    strictly position #1 of whatever remains after skipping your own
    ads — see _pick_ad_copy_price). Two choices: 1-10 or 1-20.

    Stored setting values are "top10" / "top20". Old saved values from
    before this change ("top5" / "top10") are migrated in place so
    existing users don't silently keep the old, narrower depth:
    legacy "top5" (was depth 5)  → depth 10 (new first option)
    legacy "top10" (was depth 10) → depth 20 (new second option)
    """
    v = s.get("ad_copy_range", "top10")
    if v == "top20":
        return 20
    if v == "top10":
        return 10
    if v == "top5":       # legacy value
        return 10
    return 10             # unknown/legacy fallback


def _ad_copy_range_label(v: str) -> str:
    return "1 - 20" if v in ("top20",) else "1 - 10"


def _ad_slot_label(slot_idx: int) -> str:
    if slot_idx == -2:
        return "USDT AD2"
    if slot_idx == -3:
        return "USDT AD3"
    return "Ad 1" if slot_idx == -1 else f"Ad {slot_idx + 2}"

# ─────────────────────────────────────────────────────────────────────────
# Ad 4 / Ad 5 / Ad 6 — Pro-only extra ads (extra_ad_slots index 2 / 3 / 4)
#   Ad 4, Ad 5 → BTC/USD only        Ad 6 → USDT/USD only
# Access: 1-day trial on first start, then admin approval (until plan expiry).
# ─────────────────────────────────────────────────────────────────────────
AD456_SLOTS      = (2, 3, 4)
AD456_RULES      = {2: ("BTC", "USD"), 3: ("BTC", "USD"), 4: ("USDT", "USD")}
AD456_MAX_BTCUSD = 4          # BTC/USD ads allowed to run at once (Ad 1-5 combined)

def _is_ad456(slot_idx: int) -> bool:
    return slot_idx in AD456_SLOTS

def _ad_pair(ad_data: dict):
    return (str(ad_data.get("tokenId", "")).upper(), str(ad_data.get("currencyId", "")).upper())

def _ad456_pair_error(slot_idx: int, ad_data: dict):
    """None if the loaded ad fits this slot, else a user-facing explanation."""
    rule = AD456_RULES.get(slot_idx)
    if rule is None:
        return None
    tok, cur = _ad_pair(ad_data)
    if (tok, cur) == rule:
        return None
    return (f"❌ <b>{_ad_slot_label(slot_idx)} only accepts {rule[0]}/{rule[1]} ads.</b>\n\n"
            f"The ad you fetched is <code>{tok or '?'}/{cur or '?'}</code>, so it was <b>not loaded</b>.\n"
            f"Set the Ad ID of a <b>{rule[0]}/{rule[1]}</b> ad here — other pairs belong in Ad 1, Ad 2 or Ad 3"
            + (" (Ad 4 and Ad 5 take BTC/USD, Ad 6 takes USDT/USD)." if True else "."))

def _running_pair_slots(sess, tok: str, cur: str, exclude=None) -> list:
    """Slot indices (incl. hidden USDT AD2/AD3) currently RUNNING this pair."""
    out = []
    for i in list(range(-1, len(sess.extra_ad_slots))) + [-2, -3]:
        if i == exclude:
            continue
        if i in (-2, -3) and (sess.usdt_ad2 if i == -2 else sess.usdt_ad3) is None:
            continue
        if not _ad_running(sess, i):
            continue
        if _ad_pair(_ad_data_of(sess, i)) == (tok, cur):
            out.append(i)
    return out

def _ad_pair_conflict(sess, slot_idx: int, ad_data: dict):
    """Start-time rules for the new ads. Returns an HTML reason or None.
      • Ad 6 (USDT/USD) cannot run while any other USDT/USD ad is running, and
        no other USDT/USD ad can start while Ad 6 runs — Bybit rejects two ads
        of the same pair posting the same price.
      • At most AD456_MAX_BTCUSD BTC/USD ads at once."""
    pair = _ad_pair(ad_data)
    if pair == ("USDT", "USD"):
        others = _running_pair_slots(sess, "USDT", "USD", exclude=slot_idx)
        if slot_idx == 4 and others:
            return ("⚠️ <b>Cannot start Ad 6</b>\n\n"
                    f"<b>{', '.join(_ad_slot_label(i) for i in others)}</b> is already running a USDT/USD ad.\n\n"
                    "Ads of the same currency can't post the same price — Bybit rejects it — so only "
                    "<b>one USDT/USD ad</b> can be active alongside Ad 6. Stop that ad first.")
        if slot_idx != 4 and 4 in others:
            return ("⚠️ <b>Cannot start this USDT/USD ad</b>\n\n"
                    "<b>Ad 6</b> is already running USDT/USD. Ads of the same currency can't post the same "
                    "price — Bybit rejects it — so only one USDT/USD ad can be active. Stop Ad 6 first.")
    if pair == ("BTC", "USD"):
        others = _running_pair_slots(sess, "BTC", "USD", exclude=slot_idx)
        if len(others) >= AD456_MAX_BTCUSD:
            return (f"⚠️ <b>Cannot start {_ad_slot_label(slot_idx)}</b>\n\n"
                    f"{len(others)} BTC/USD ads are already running — the maximum is {AD456_MAX_BTCUSD}. "
                    "Stop one of them first.")
    return None

def _ad456_st(uid: int) -> dict:
    """Access status; admins always have access."""
    if is_admin(uid):
        return {"state": "approved", "trial_ends": None, "expires": None}
    return db.ad456_status(uid)

def _ad456_request_keyboard(uid: int):
    st = _ad456_st(uid)["state"]
    rows = []
    if st in ("trial_expired", "rejected"):
        rows.append([InlineKeyboardButton("📨 Request Access", callback_data="request_ad456")])
    elif st == "locked":
        rows.append([InlineKeyboardButton("⬆️ Upgrade to Pro", callback_data="upgrade_plan")])
    rows += back_section("section_ads")
    return InlineKeyboardMarkup(rows)

def _ad456_block_text(uid: int) -> str:
    st = _ad456_st(uid)
    s = st["state"]
    if s == "locked":
        return ("🔒 <b>Ad 4, Ad 5 and Ad 6 are Pro features</b>\n\n"
                "Upgrade to Pro to unlock them — every Pro user gets a free <b>1-day trial</b> "
                "the first time they start one.")
    if s == "pending":
        return ("⏳ <b>Access request pending</b>\n\nYour request for Ad 4 / Ad 5 / Ad 6 has been sent to the admin. "
                "You'll be notified as soon as it's reviewed.")
    note = "\n\n⚠️ Your previous request was declined — you can ask again." if s == "rejected" else ""
    return ("⏰ <b>Your Ad 4 / Ad 5 / Ad 6 trial has ended</b>\n\n"
            "Ad 4, Ad 5 and Ad 6 are stopped. Request access from the admin to keep using them — "
            "if approved, they stay active until your Pro plan expires." + note)

def _stop_ad_slot_runtime(sess, slot_idx: int):
    """Stop one slot the same way the Stop button does."""
    _set_ad_running(sess, slot_idx, False)
    try:
        _tk = sess.extra_ad_slots[slot_idx].get("task")
        if _tk and not _tk.done():
            _tk.cancel()
    except Exception:
        pass
    _set_ad_task(sess, slot_idx, None)
    _set_ad_current_price(sess, slot_idx, Decimal("0"))

def _increment_ad_failures(sess, slot_idx: int) -> int:
    slot_idx = _valid_slot(sess, slot_idx)
    _usdt = _usdt_dedicated_slot(sess, slot_idx)
    if _usdt is not None:
        _usdt["consecutive_failures"] += 1
        return _usdt["consecutive_failures"]
    if slot_idx == -1:
        sess.consecutive_failures += 1
        return sess.consecutive_failures
    slot = sess.extra_ad_slots[slot_idx]
    slot["consecutive_failures"] += 1
    return slot["consecutive_failures"]

def _reset_ad_failures(sess, slot_idx: int):
    slot_idx = _valid_slot(sess, slot_idx)
    _usdt = _usdt_dedicated_slot(sess, slot_idx)
    if _usdt is not None:
        _usdt["consecutive_failures"] = 0
    elif slot_idx == -1:
        sess.consecutive_failures = 0
    else:
        sess.extra_ad_slots[slot_idx]["consecutive_failures"] = 0
    # A successful post or a manual (re)start both mean whatever IP issue
    # existed before is either resolved or the user is trying again —
    # either way, a FUTURE ip error deserves a fresh notification, not
    # permanent silence from a stale flag set the last time this happened.
    _set_ip_error_notified(sess, slot_idx, False)
    _set_fiat_amount_error_notified(sess, slot_idx, False)


# ─────────────────────────────────────────
# Fast-chase modify budget (Ad 1, single-ad, floating mode only)
# Bybit's own DOCUMENTED limit is "a single advertisement can be modified
# no more than 10 times within 5 minutes." This is set to 60 — above that
# documented limit — by explicit request (raised 10 → 20 → 40 → 60 over
# time, each time by request, with no observed real Bybit-side rate-limit
# rejection at the previous value). This constant no longer acts as real
# protection against Bybit's own rate limiting: calls beyond whatever
# Bybit actually enforces will simply get rejected by Bybit itself (handled
# as an ordinary failure, same as any other rejection). It still exists so
# every part of the codebase shares one consistent, adjustable number.
_FAST_CHASE_BUDGET       = 60
_FAST_CHASE_WINDOW_SECS  = 300

# Sentinel ret_code used ONLY internally when a scheduled cycle skips its
# own post because the shared modify budget is exhausted (protecting
# Bybit's real 10-per-5-minutes limit). _handle_ad_cycle_failure treats
# this as a soft skip, never as a real Bybit-side failure.
_BUDGET_COOLDOWN = "BUDGET_COOLDOWN"

# How often the fast-chase price check runs while waiting out the rest of
# the scheduled interval. Was implicitly 10s (tick counter % 10), then 8s.
# Dropped to 5s for faster reaction to price moves — this only affects how
# often we CHECK, not how many edits we're allowed (still capped by
# _FAST_CHASE_BUDGET/_FAST_CHASE_WINDOW_SECS above, shared with the
# scheduled cycle, so the 8-edits-per-5-minutes ceiling is unchanged).
# Safe at current scale: this poll only drives calls to Bybit's PUBLIC,
# unauthenticated price endpoint (get_token_usdt_price), shared by IP
# across all users, limited to 600 req/5s (120 req/s) there. Worst case
# today — under 20 users, all 3 ad slots each, all floating — is ~60
# requests per tick, i.e. ~12 req/s at 5s polling: comfortably inside the
# limit even accounting for ticks landing in sync across users (bursty
# rather than smoothed). Re-check this math before dropping it further or
# if concurrent active floating ad slots grow well past ~100-150.
_FAST_CHASE_POLL_SECS    = 5

# ─────────────────────────────────────────────────────────────────────────
# Shared per-user fast-chase coordinator
# ─────────────────────────────────────────────────────────────────────────
# Previously each ad slot's auto_update_loop ran its OWN independent
# fast-chase timer, started whenever THAT specific ad was activated. With
# 2-3 ads on the same pair, those timers drifted out of phase with each
# other — Ad 1 might be 3 seconds into its own 8-second window while Ad 2
# was 7 seconds in, so a market move could get picked up by one ad several
# seconds (or, if a user activated them minutes apart, much longer) before
# a sibling even looked. That's what read as the bot "forgetting" to
# fast-chase Ad 2/3 and only reacting for Ad 1.
#
# One coordinator task per user now owns ALL of that user's fast-chase
# polling: a single timer, one tick every _FAST_CHASE_POLL_SECS, checking
# every currently-active floating-mode ad slot for that user IN THE SAME
# TICK, always in Ad 1 → Ad 2 → Ad 3 order. A price move now reaches every
# active ad within the same few-second window instead of drifting apart,
# and there's no separate per-ad clock that can silently fall out of sync.
_fast_chase_coordinators: dict = {}   # chat_id -> asyncio.Task


def _ensure_fast_chase_coordinator(bot, chat_id):
    """Start the shared fast-chase coordinator for this user if it isn't
    already running. Cheap and safe to call every time any ad slot for
    this user (re)activates — a coordinator already running for this
    chat_id is left alone."""
    existing = _fast_chase_coordinators.get(chat_id)
    if existing is not None and not existing.done():
        return
    task = asyncio.create_task(_fast_chase_coordinator(bot, chat_id))
    _fast_chase_coordinators[chat_id] = task


async def _fast_chase_coordinator(bot, chat_id):
    """
    One shared timer, all of this user's active floating-mode ad slots
    checked on every tick, always Ad 1 → Ad 2 → Ad 3. Exits once none of
    this user's ad slots are running; a later ad activation starts a fresh
    coordinator via _ensure_fast_chase_coordinator.
    """
    sess = _s(chat_id)
    logger.info(f"[FastChase] coordinator started for user {chat_id}")
    try:
        while True:
            any_running = False
            for slot_idx in [-1] + list(range(len(sess.extra_ad_slots))):
                # Only ever look at a slot index that actually exists.
                # _ad_running/_ad_settings/_ad_data_of all route through
                # _valid_slot(), which — for a DIFFERENT, legitimate reason
                # (gracefully handling a stale UI reference to a slot that
                # was just removed) — silently CLAMPS an out-of-range index
                # back down to -1 (Ad 1) rather than signalling "doesn't
                # exist". That's fine for a one-off UI lookup, but here it
                # meant a user with only Ad 1 + Ad 2 running still had
                # slot_idx=1 ("Ad 3") checked every tick, silently aliased
                # to Ad 1's own settings/ad_id/running-flag — so the
                # coordinator ran a SECOND, fully independent fast-chase
                # process against Ad 1's own physical ad, mislabeled "Ad 3",
                # each treating the other as a sibling to dodge. That's what
                # was crashing Ad 1's price against itself. A slot index
                # only really exists if it's -1 (always) or strictly less
                # than how many extra slots this user has actually added.
                if slot_idx != -1 and slot_idx >= len(sess.extra_ad_slots):
                    continue
                if not _ad_running(sess, slot_idx):
                    continue
                any_running = True
                s = _ad_settings(sess, slot_idx)
                if s.get("mode") != "floating":
                    continue   # fixed-mode ads don't fast-chase
                ad_data = _ad_data_of(sess, slot_idx)
                if not ad_data:
                    continue
                try:
                    float_pct = float(s.get("float_pct") or 0)
                except (TypeError, ValueError):
                    float_pct = 0
                if float_pct <= 0:
                    continue
                creds = get_user_creds(chat_id)
                if not creds or not creds.get("key"):
                    continue
                _quant = Decimal("0.01")   # floating mode's precision, matches auto_update_loop
                try:
                    await _try_fast_chase(bot, chat_id, sess, slot_idx, ad_data, s, float_pct, creds, _quant)
                except asyncio.CancelledError:
                    raise
                except Exception as _fce:
                    # Belt-and-braces — _try_fast_chase already catches
                    # everything internally, but this guarantees one slot's
                    # failure can never take down the coordinator (and with
                    # it, every OTHER active ad's fast-chase) for this user.
                    logger.error(
                        f"[FastChase] coordinator uncaught error for user {chat_id} slot {slot_idx}: {_fce}",
                        exc_info=True
                    )
            if not any_running:
                break
            _down_flush(chat_id)
            await asyncio.sleep(_FAST_CHASE_POLL_SECS)
    except asyncio.CancelledError:
        logger.info(f"[FastChase] coordinator cancelled for user {chat_id}")
        raise
    finally:
        _fast_chase_coordinators.pop(chat_id, None)
        logger.info(f"[FastChase] coordinator stopped for user {chat_id}")

def _modify_times(sess, slot_idx: int) -> list:
    """
    Per-ad-slot rolling list of recent modify_ad() call timestamps. Bybit
    enforces its 10-per-5-minutes limit PER AD (per ad_id), not per user —
    so each ad slot (-1/0/1 = Ad 1/2/3) needs its own independent budget.
    A single shared counter across all of a user's ads (the old design)
    would throttle Ad 2 and Ad 3 based on Ad 1's activity for no real
    reason, and vice versa.

    Stored as a dynamic dict attribute rather than something declared in
    SessionState (user_session.py) — Python objects allow this as long as
    they don't use __slots__, and it means this works without needing to
    touch that file at all.
    """
    store = getattr(sess, "modify_times_by_slot", None)
    if store is None:
        store = {}
        sess.modify_times_by_slot = store
    return store.setdefault(slot_idx, [])

def _can_modify_slot(sess, slot_idx: int, need: int = 1) -> bool:
    now   = datetime.now().timestamp()
    times = _modify_times(sess, slot_idx)
    times[:] = [t for t in times if now - t < _FAST_CHASE_WINDOW_SECS]
    return len(times) <= _FAST_CHASE_BUDGET - need

def _record_modify_slot(sess, slot_idx: int):
    _modify_times(sess, slot_idx).append(datetime.now().timestamp())

# Back-compat aliases — Ad 1 (slot -1) used to be the only ad allowed to
# fast-chase, so every existing call site uses these names. They're now
# thin wrappers over the general per-slot functions above, hardcoded to
# slot -1, so nothing else needs to change.
def _can_modify_ad1(sess, need: int = 1) -> bool:
    return _can_modify_slot(sess, -1, need)

def _record_modify_ad1(sess):
    _record_modify_slot(sess, -1)

def _fast_chase_lock(sess, slot_idx: int) -> asyncio.Lock:
    """
    Defense-in-depth: even though the real cause of overlapping runs on the
    same ad was a task-duplication race in the start/stop toggle (now
    fixed — see toggle_refresh), this guarantees two fast-chase checks for
    the SAME ad slot can never execute concurrently regardless of cause.
    Without it, two overlapping runs read/write the same cur_p and ceiling
    state with no ordering guarantee — exactly what produced near-
    simultaneous MODIFY calls with drifting internal price state and
    repeated 90043 "price unchanged" rejections in production logs.
    """
    store = getattr(sess, "fast_chase_locks", None)
    if store is None:
        store = {}
        sess.fast_chase_locks = store
    lock = store.get(slot_idx)
    if lock is None:
        lock = asyncio.Lock()
        store[slot_idx] = lock
    return lock


# Fast-chase-only gap thresholds. This is separate from get_min_price_gap
# (used everywhere else — collision avoidance between ads, retry nudges)
# because that gap is sized to keep ads safely apart, not to decide
# "was this worth an early post". BTC/ETH move in much smaller increments
# than a $1/₦1,500 swing most 10-second windows, so using the same gap
# here meant fast-chase rarely found a move big enough to act on. Only
# applies inside _try_fast_chase — the scheduled cycle and multi-ad
# collision logic are untouched.
_FAST_CHASE_GAP_OVERRIDE = {
    ("NGN", "BTC"): Decimal("1500"),
    ("NGN", "ETH"): Decimal("1500"),
    ("USD", "BTC"): Decimal("0.5"),
    ("USD", "ETH"): Decimal("0.5"),
}

# Ad 1 (the senior-most ad, nothing to defer to) on USD/BTC and USD/ETH no
# longer waits for a $0.50 move before Fast Update acts: any rise of at least
# one price step (0.01 — the smallest change Bybit will accept as a genuine
# edit) is posted, so the Down Price reference is reset on EVERY real raise.
# Ad 2/Ad 3 keep the $0.50 reaction gap.
_FAST_CHASE_AD1_MIN_RISE = Decimal("0.01")

def _fast_chase_gap(currency_id: str, token_id: str, reference_price=None, slot_idx=None) -> Decimal:
    override = _FAST_CHASE_GAP_OVERRIDE.get((currency_id.upper(), token_id.upper()))
    if override is not None:
        # USD only — NGN/BTC keeps its ₦1,500 reaction gap on every slot
        # (a 0.01 gap there would probe Bybit on every tick of ordinary jitter).
        if slot_idx == -1 and currency_id.upper() == "USD" and (currency_id.upper(), token_id.upper()) in bybit.DOWN_PRICE_PAIRS:
            return _FAST_CHASE_AD1_MIN_RISE
        return override
    return get_min_price_gap(currency_id, token_id, reference_price)


# Pairs eligible for the manual "Nudge Amount" override (Ad 2/Ad 3 only —
# see _MANUAL_NUDGE_ELIGIBLE_PAIRS usage in ads_section_keyboard and
# _resolve_price_collision). These are exactly the 4 pairs that currently
# get an automatic fixed-amount nudge ($9/₦12,600 per gap level) rather
# than the stablecoin 1%-of-price gap, so a manual override actually makes
# sense as a flat currency amount here.
_MANUAL_NUDGE_ELIGIBLE_PAIRS = {("USD", "BTC"), ("USD", "ETH"), ("NGN", "BTC"), ("NGN", "ETH")}


def _manual_nudge_for_slot(sess, slot_idx: int, currency_id: str, token_id: str):
    """Return this slot's manually-set nudge amount (Decimal) if the user
    has set one for an eligible pair, else None (meaning: fall back to the
    automatic get_min_price_gap()-derived amount)."""
    if slot_idx == -1:
        return None
    if (currency_id.upper(), token_id.upper()) not in _MANUAL_NUDGE_ELIGIBLE_PAIRS:
        return None
    raw = (_ad_settings(sess, slot_idx) or {}).get("manual_nudge", "")
    if not raw:
        return None
    try:
        val = Decimal(str(raw))
        return val if val > 0 else None
    except Exception:
        return None


# How far to nudge a price off of ITS OWN last posted value when Bybit
# rejects it as an exact duplicate (90043 — "differs from your existing ad
# by less than 0%"). Deliberately tiny, and shared by every place that
# handles a self-duplicate rejection: that 90043 check is Bybit comparing
# an ad against ONLY its own previous price, it has nothing to do with the
# real inter-ad collision gap (get_min_price_gap / _fast_chase_gap), which
# exists to keep DIFFERENT ads apart. Using the full inter-ad gap (or worse,
# an exponentially growing multiple of it) here used to stack an unearned
# extra $3/$6/$9+ on top of a price that may already have correctly cleared
# every real ad-vs-ad collision.
_SELF_DUPLICATE_EPSILON = Decimal("0.01")


def _resolve_price_collision(sess, slot_idx: int, currency_id: str, token_id: str, natural_price: Decimal):
    """
    Multiple ads on the SAME (currency, coin) pair are allowed to use the
    same floating % (or fixed base) — Bybit doesn't reject on the % or the
    starting price, it rejects when the actual POSTED prices land too
    close together. So: if this ad's naturally-computed price is within
    get_min_price_gap() of another active ad's currently-known price on
    the same pair, step this one down below the lowest conflicting price
    by that gap — e.g. Ad 1 posts ₦84,908,465.23, Ad 2 (same pair, same
    float) would naturally compute the same number, so it gets pushed to
    ₦84,903,465.23 or lower instead.

    Fixed-amount gap for BTC/ETH pairs (₦5,000 / $3 etc — see
    MIN_PRICE_GAP in bybit.py). For USDT/USDC specifically, the gap is 1%
    of the actual price instead, since a flat amount would be the wrong
    scale for a stablecoin price (see get_min_price_gap in bybit.py).

    This only ever looks at OTHER slots (plus this ad's own last-posted
    price, to avoid a 90043 "unchanged" rejection) — never changes which
    ad "wins" the natural price, it just moves the others out of the way.
    Resolves iteratively so a 3-way collision clears every conflict, not
    just the nearest one.

    Returns (resolved_price, collided_with) — collided_with is a list of
    human-readable labels (e.g. ["Ad 1"], or ["its own last posted price"])
    this price was adjusted away from, empty if no adjustment was needed.
    Callers use this to tell the user WHY a price isn't at the natural
    maximum, instead of leaving it unexplained.

    IMPORTANT — single pass, never re-checks a conflict it already
    resolved. This used to be an iterative "keep looping until nothing
    changes" loop that re-scanned the FULL conflict list on every pass.
    That looks safe but isn't: once a conflict is resolved the running
    price sits EXACTLY `gap` away from it, and on the very next pass that
    same conflict (or a different one at the same price) could still read
    as "too close" and get subtracted a second time — silently doubling
    (or worse) the actual nudge while the notification only ever recorded
    the label once, so users saw "nudged by $3" while the real drop was
    $6, $9, etc. Processing conflicts exactly once, highest price first,
    gives the same correct multi-way-collision behavior (a price that's
    too close to two different ads still clears both) without ever
    touching the same conflict twice.

    IMPORTANT — the self-conflict ("its own last posted price") uses a
    tiny epsilon, NOT the full inter-ad gap. Bybit's 90043 rejection
    ("price differs from your existing ad by less than 0%") only fires on
    an EXACT duplicate — it has nothing to do with staying $3/₦5,000 away
    from your own old price, that requirement only applies BETWEEN
    different ads. Treating the self-check with the full gap used to
    stack an extra, unearned full-gap deduction on top of any real ad-vs-
    ad collision (natural price clears Ad 2's gap fine, but then lands
    close enough to this ad's OWN prior price — itself only ever gap-
    distant from Ad 2's PREVIOUS price — to trip a second full
    deduction), which is what produced $6/$9 nudges for what was really
    only ever one $3 collision.
    """
    gap = get_min_price_gap(currency_id, token_id, natural_price)
    _manual = _manual_nudge_for_slot(sess, slot_idx, currency_id, token_id)
    if _manual is not None:
        gap = _manual
    conflicts = []   # list of (price, label, required_gap)
    for i in range(-1, len(sess.extra_ad_slots)):
        if i == slot_idx:
            continue
        # SENIORITY: only ever defer to a slot that's senior to this one —
        # Ad 1 (-1) is senior to Ad 2 (0) and Ad 3 (1); Ad 2 is senior to
        # Ad 3. Slot indices already sort this way (-1 < 0 < 1), so a plain
        # i < slot_idx check IS the seniority check. Without this, Ad 1
        # could get pushed DOWN below Ad 2/3's price — backwards, since
        # Ad 1 is supposed to be free to hold the top of the market and
        # everyone else steps around IT, never the other way.
        if i > slot_idx:
            continue
        # ACTIVE ONLY: a slot that isn't actually running can still have
        # cached ad_data + a stale current_price sitting in session state
        # (e.g. it was configured once, then stopped, or never fully
        # removed) — that's not a live competing ad, it's leftover memory.
        # Treating it as a real conflict is exactly what caused "Ad 3"
        # collisions to show up for users who only ever had Ad 1 and Ad 2
        # actually running.
        if not _ad_running(sess, i):
            continue
        other_ad_data = _ad_data_of(sess, i)
        if not other_ad_data:
            continue
        if (other_ad_data.get("currencyId","").upper() != currency_id.upper()
                or other_ad_data.get("tokenId","").upper() != token_id.upper()):
            continue
        other_price = _ad_current_price(sess, i)
        if other_price and other_price > 0:
            conflicts.append((other_price, _ad_slot_label(i), gap))

    # NOTE — deliberately no "own last posted price" entry here anymore.
    # An earlier version preventatively avoided this ad's own tracked price
    # too, on the theory that it was cheap insurance against a 90043
    # self-duplicate. In practice that made results UNPREDICTABLE instead:
    # a price that already cleared every real sibling conflict could still
    # get an extra, hard-to-predict cascade tacked on just because it
    # happened to land near this ad's own price history — e.g. a discovered
    # boundary $3.02 clear of every real conflict getting knocked down a
    # further $3 anyway, for no reason a user watching the logs could
    # anticipate. Sibling conflicts are the only thing this function
    # protects against now — fully deterministic (N other ads on the same
    # pair means at most N applications of `gap`, cascading from whichever
    # sibling price is highest). A genuine self-duplicate (this ad's new
    # price rounding to exactly what's already live) is comparatively rare
    # and is caught REACTIVELY instead — every call site posts, and if
    # Bybit comes back with 90043, retries once with a single real-gap
    # nudge. That's simpler to reason about and matches how Bybit itself
    # actually enforces it (an exact-match check on ITS side, not a
    # $3-radius exclusion zone).

    # Process highest conflicting price first. Each conflict is visited
    # EXACTLY ONCE: we check it against whatever the running price is at
    # that point (so a genuine multi-way collision still cascades
    # correctly — clearing the top ad can bring you within range of a
    # lower one) but we never go back and re-check a conflict already
    # handled, which is what caused the double-subtraction bug.
    price = natural_price
    collided_with = []
    for cp, label, req_gap in sorted(conflicts, key=lambda c: c[0], reverse=True):
        if abs(price - cp) < req_gap:
            candidate = cp - req_gap
            if candidate < price:
                price = candidate
            if label not in collided_with:
                collided_with.append(label)
    return price, collided_with


def _settings(uid: int) -> dict:
    """Shorthand: get the mutable settings dict for uid."""
    return get_session(uid).settings

def _save_settings(uid: int):
    """Persist the user's current session settings to disk — Ad 1's fields
    AND any extra ad slots (Ad 2/Ad 3), so a redeploy doesn't silently
    delete multi-ad configuration that was never being saved before.
    Also persists the dedicated USDT AD2/USDT AD3 slots when present."""
    sess = get_session(uid)

    def _persistable(d: dict) -> dict:
        # `_notify_last_*` are runtime-only notification throttles (see
        # _should_notify_now) — no reason to write them to disk, and keeping
        # them out guarantees a stray non-JSON value there can never block
        # a save again.
        return {k: v for k, v in d.items() if not str(k).startswith(("_notify_last_", "_notify_count_"))}

    _main_settings = _persistable(sess.settings)
    # "Set Sell Message" / "Set Message Count" (Order Monitor) live on the session
    # as attributes — store them in the persisted settings so they survive the
    # 2-hour reset, a redeploy and the Auto Resume Agent.
    _main_settings["sell_custom_msg"] = sess.sell_custom_msg
    _main_settings["sell_msg_count"]  = int(sess.sell_msg_count or 1)
    db.save_settings(uid, _main_settings)
    db.save_extra_slots(uid, [_persistable(slot["settings"]) for slot in sess.extra_ad_slots])
    if sess.usdt_ad2 is not None:
        db.save_usdt_ad_slot(uid, "2", _persistable(sess.usdt_ad2["settings"]))
    if sess.usdt_ad3 is not None:
        db.save_usdt_ad_slot(uid, "3", _persistable(sess.usdt_ad3["settings"]))

def _load_settings_from_disk(uid: int):
    """Load persisted settings from disk into the user's session on first access.

    Also back-populates slot-keyed keys from generic keys (and vice versa)
    so that both ad_id_1/bybit_uid_1 and ad_id/bybit_uid are always in sync.
    This ensures UID and Ad ID survive /start, restarts, and slot switches.

    AD BOT settings (mode, increment, float_pct, local_usdt_ref, interval) are
    also stored per-slot and restored here for the user's active slot.
    """
    saved = db.load_settings(uid)
    if saved:
        sess = get_session(uid)
        # Restore the sell message + count (see _save_settings).
        if isinstance(saved.get("sell_custom_msg"), str) and saved["sell_custom_msg"].strip():
            sess.sell_custom_msg = saved["sell_custom_msg"]
        try:
            _smc = int(saved.get("sell_msg_count") or 0)
            if 1 <= _smc <= 5:
                sess.sell_msg_count = _smc
        except (TypeError, ValueError):
            pass
        for k, v in saved.items():
            # Down Price monitoring state is written to disk throttled, so the
            # in-memory copy of a running ad is always at least as fresh —
            # never let a /start roll it back to an older saved snapshot.
            if k == "down_mon" and sess.settings.get("down_mon"):
                continue
            sess.settings[k] = v
        # Back-fill: if only generic key exists, populate slot-keyed keys (slots 1 & 2)
        for field in ("ad_id", "bybit_uid"):
            generic_val = sess.settings.get(field, "")
            for slot in ("1", "2"):
                slot_key = f"{field}_{slot}"
                if not sess.settings.get(slot_key) and generic_val:
                    sess.settings[slot_key] = generic_val
        # Back-fill: if only slot-keyed keys exist, populate generic key from slot 1
        for field in ("ad_id", "bybit_uid"):
            if not sess.settings.get(field):
                slot1_val = sess.settings.get(f"{field}_1", "")
                if slot1_val:
                    sess.settings[field] = slot1_val

        # ── Restore active slot's AD BOT settings into generic keys ──
        # This ensures the correct slot's config is active after /start or restart.
        # Ensure selected_slot is set first (default to 0)
        if not hasattr(sess, "selected_slot"):
            sess.selected_slot = 0
        active_slot_str = str(sess.selected_slot + 1)
        for field, default in [("mode", "fixed"), ("increment", "0.05"),
                                ("float_pct", ""), ("local_usdt_ref", ""), ("interval", 2)]:
            slot_val = sess.settings.get(f"{field}_{active_slot_str}")
            if slot_val is not None and slot_val != "":
                sess.settings[field] = slot_val
            elif not sess.settings.get(field):
                sess.settings[field] = default

        logger.debug(f"[Settings] Loaded for user={uid}: ad_id={sess.settings.get('ad_id')!r} "
                     f"bybit_uid={sess.settings.get('bybit_uid')!r} "
                     f"ad_id_1={sess.settings.get('ad_id_1')!r} bybit_uid_1={sess.settings.get('bybit_uid_1')!r} "
                     f"mode={sess.settings.get('mode')!r} slot={active_slot_str}")

    # ── Restore Ad 2 / Ad 3 (extra ad slots) ──
    # These previously had NO persistence at all (see save_extra_slots'
    # docstring in db.py) — a redeploy deleted Ad 2/Ad 3's configuration
    # outright, with nothing to recover. Idempotent: only ever CREATES a
    # slot here if it doesn't already exist in this session, so calling
    # this repeatedly (e.g. every time the menu loads) never duplicates
    # or overwrites a slot the user is actively editing right now.
    saved_extra = db.load_extra_slots(uid)
    if saved_extra:
        sess = get_session(uid)
        for i, extra_settings in enumerate(saved_extra):
            if not extra_settings:
                continue
            while len(sess.extra_ad_slots) <= i:
                sess.add_ad_slot()
            if not sess.extra_ad_slots[i]["settings"].get("ad_id"):
                sess.extra_ad_slots[i]["settings"].update(extra_settings)
        logger.debug(f"[Settings] Restored {len(saved_extra)} extra ad slot(s) for user={uid}")

    # ── Restore USDT AD2 / USDT AD3 (dedicated hidden slots) ──
    # Same idempotent pattern as extra_ad_slots above — only ever CREATES
    # the dedicated slot here if it doesn't already exist in this session,
    # and only fills in the ad_id if one isn't already set (never clobbers
    # something the user is actively editing right now).
    sess = get_session(uid)
    for which, attr in (("2", "usdt_ad2"), ("3", "usdt_ad3")):
        saved_usdt = db.load_usdt_ad_slot(uid, which)
        if not saved_usdt:
            continue
        if getattr(sess, attr) is None:
            setattr(sess, attr, _default_extra_ad_slot())
            getattr(sess, attr)["settings"]["mode"] = "ad_copy"
        slot = getattr(sess, attr)
        if not slot["settings"].get("ad_id"):
            slot["settings"].update(saved_usdt)
            slot["settings"]["mode"] = "ad_copy"   # always locked, regardless of what was saved
        logger.debug(f"[Settings] Restored USDT AD{which} for user={uid}")

SELLER_WARN_MSG = (
    "Dear seller, your average release time is too long, I can't proceed with the payment. "
    "Kindly check your order page at the top right corner to request cancel. Thank you"
)

NO_ACCOUNT_WARN_MSG = (
    "Dear seller, your payment details (account name / account number) are incomplete. "
    "Kindly request a cancel on this order. Thank you."
)

def is_admin(uid): return uid in ADMIN_IDS

def _get_or_register_user(telegram_user):
    """Register user in DB on first access and update last_active. Returns (user_dict, is_new)."""
    uid   = telegram_user.id
    uname = telegram_user.username or ""
    dname = telegram_user.full_name or ""
    # get_or_create_user already writes last_active on every call (db.py line 160)
    return db.get_or_create_user(uid, uname, dname)

# Pre-populate admin chat IDs from environment config so upgrade notifications
# work even before the admin has sent /start in this deploy session.
_admin_chat_ids: set = set(ADMIN_IDS)  # seeded from config; updated on /start

def _get_admin_chat_ids() -> set:
    return _admin_chat_ids


# ─────────────────────────────────────────
# 📊 Setup progress checker (per-user)
# ─────────────────────────────────────────
def setup_progress(uid: int) -> tuple:
    s     = _settings(uid)
    sess  = _s(uid)
    slot  = _get_user_slot_str(uid)   # per-user slot — NOT global
    steps = [
        bool(s.get(f"ad_id_{slot}") or s.get("ad_id")),
        bool(s.get(f"bybit_uid_{slot}") or s.get("bybit_uid")),
        bool(sess.ad_data),
        bool(s.get("increment") or s.get("float_pct")),
        bool(s.get("interval")),
    ]
    done  = sum(steps)
    total = len(steps)
    bar   = "".join("✅" if s else "⬜" for s in steps)
    return done, total, bar


def next_setup_hint(uid: int) -> str:
    s    = _settings(uid)
    sess = _s(uid)
    slot = _get_user_slot_str(uid)   # per-user slot — NOT global
    ad_id    = s.get(f"ad_id_{slot}") or s.get("ad_id","")
    bybit_uid = s.get(f"bybit_uid_{slot}") or s.get("bybit_uid","")
    if not ad_id:
        return "👉 Start by tapping *🆔 Set Ad ID*"
    if not bybit_uid:
        return "👉 Next: tap *👤 Set UID* to set your Bybit user ID"
    if not sess.ad_data:
        return "👉 Next: tap *📋 Fetch Ad Details* to load your ad from Bybit"
    mode = s.get("mode", "fixed")
    if mode == "fixed" and not s.get("increment"):
        return "👉 Next: tap *➕ Set Increment* to set your price step"
    if mode == "floating" and not s.get("float_pct"):
        return "👉 Next: tap *📊 Set Float %* to set your market percentage"
    currency_upper = sess.ad_data.get("currencyId","").upper()
    needs_ref_cur  = currency_needs_ref(currency_upper) or currency_upper == "NGN"
    if mode == "floating" and needs_ref_cur and not s.get("local_usdt_ref"):
        return f"👉 Next: tap *💱 Set {currency_upper}/USDT Ref* to set the reference rate"
    return "✅ *All set!* Tap *🟢 Start Auto-Update* to begin"


# ─────────────────────────────────────────
# 🔑 Per-user credential helper
# ─────────────────────────────────────────
def get_user_creds(user_id: int, slot: int | None = None) -> dict | None:
    """
    Load Bybit credentials for a user using THEIR OWN per-user slot from DB.

    CRITICAL: Uses _s(user_id).selected_slot — NOT the global bybit._active_index.
    This ensures User A switching slots never affects User B.

    ALL users — including admins — now load from DB first.
    Admins fall back to env account ONLY if no DB key is saved for their slot,
    so the bot works with or without Render env keys.

    Args:
        user_id: Telegram user ID
        slot: Optional override (0-based index). If None, uses user's own selected_slot.

    Return values:
      - User/admin w/ DB key  → {"key": ..., "secret": ...}
      - Admin w/ no DB key    → None  (bybit._resolve_creds(None) uses env account if set)
      - Non-admin no DB key   → {"key": "", "secret": ""}  ← SENTINEL: no key saved
    """
    user_slot = slot if slot is not None else _get_user_slot(user_id)
    slot_str  = str(user_slot + 1)   # "1" or "2"

    key    = db.get_api(user_id, f"bybit_key_{slot_str}")
    secret = db.get_api(user_id, f"bybit_secret_{slot_str}")

    # Permanent IP — strictly opt-in, per user, admin-approved and tied to
    # their Pro plan expiry (see db.py). Attached here so EVERY existing
    # Bybit call site (ad price bot, order monitor, everything) picks it
    # up automatically via bybit.py's _resolve_proxies, with no other
    # code needing to know this feature exists.
    proxy_url = bybit.BYBIT_PROXY_URL if (bybit.BYBIT_PROXY_URL and db.is_permanent_ip_active(user_id)) else None

    if key and secret:
        logger.debug(f"[Creds] User {user_id} slot {slot_str} — DB key found")
        creds = {"key": key, "secret": secret, "uid": user_id}
        if proxy_url:
            creds["proxy_url"] = proxy_url
        return creds

    # No DB key for this user/slot
    if is_admin(user_id):
        # Admin fallback: use env account (may also be empty if no env keys set)
        logger.info(f"[Creds] Admin {user_id} slot {slot_str} — no DB key, falling back to env account")
        return None   # bybit._resolve_creds(None) uses BYBIT_ACCOUNTS[_active_index] if available

    # Non-admin: return sentinel (empty strings) — callers show "No API set" error
    logger.info(f"[Creds] User {user_id} slot {slot_str} — NO API KEY SAVED")
    creds = {"key": "", "secret": "", "uid": user_id}
    if proxy_url:
        creds["proxy_url"] = proxy_url
    return creds


# ─────────────────────────────────────────
# 📋 Ad details fetch — retries Bybit's platform-wide rate limit
# ─────────────────────────────────────────
# Bybit confirmed 10006 on these endpoints means the PLATFORM-wide limit for the
# endpoint was reached (not this user's own traffic) and the request should be
# repeated after a few seconds. So a fetch that hits it is retried with a
# growing wait (using Bybit's own reset time when it gives one) instead of
# being reported as a failure or — in Auto Resume — silently skipped.
_FETCH_RETRY_WAITS = (1.5, 2.5, 4.0, 6.0, 8.0, 12.0)

def _is_transient_bybit_error(result: dict) -> bool:
    rc  = result.get("retCode", result.get("ret_code", None))
    msg = str(result.get("retMsg", result.get("ret_msg", "")) or result.get("error", "")).lower()
    if str(rc) == "10006":
        return True
    if rc in (None, -1):
        return any(x in msg for x in ("timed out", "timeout", "too many", "cdn block", "connection", "temporar"))
    return False

def _rate_wait_seconds(result: dict, attempt: int) -> float:
    """Seconds to wait before retrying: Bybit's own reset time if it sent one,
    otherwise a growing schedule, plus a little jitter so many users retrying
    together don't all land on the same instant."""
    base = _FETCH_RETRY_WAITS[min(attempt, len(_FETCH_RETRY_WAITS) - 1)]
    reset_in = ((result.get("_rate") or {}).get("reset_in")) or 0
    return max(base, reset_in + 0.3) + random.uniform(0.0, 0.8)

async def _fetch_ad_with_retry(ad_id: str, creds, attempts: int = 5, tag: str = "") -> dict:
    """get_ad_details with retry on rate limit / transient errors. Returns the
    last Bybit result (success or the final failure)."""
    result: dict = {}
    for i in range(max(1, attempts)):
        result = await asyncio.get_event_loop().run_in_executor(
            None, partial(get_ad_details, ad_id, creds=creds))
        if result.get("retCode", result.get("ret_code", -1)) == 0:
            return result
        if not _is_transient_bybit_error(result) or i == attempts - 1:
            return result
        wait = _rate_wait_seconds(result, i)
        logger.info(f"{tag} fetch ad {ad_id} hit rate limit/transient error — retry {i + 1}/{attempts - 1} in {wait:.1f}s")
        await asyncio.sleep(wait)
    return result


# ─────────────────────────────────────────
# 🏠 MAIN MENU
# ─────────────────────────────────────────
def main_menu_keyboard(uid: int = 0):
    sess   = _s(uid) if uid else None
    o_icon = "🔔" if (sess and sess.order_monitor_running) else "🔕"
    p_icon = "💳✅" if (sess and (sess.auto_pay_enabled or sess.flw_pay_enabled)) else "💳"
    r_icon = "🟢" if (sess and sess.refresh_running) else "📊"
    all_ac = get_all_accounts()

    # ── Account slot buttons ──
    # Always show 2 slots regardless of whether env keys are set.
    # Labels come from BYBIT_ACCOUNTS if available; otherwise use "Account N" fallback.
    # This ensures the switcher is visible even in pure multi-user (no env keys) mode.
    _user_slot_idx = _s(uid).selected_slot if uid else 0
    _num_slots = max(len(all_ac), 2)   # always at least 2 slots
    _slot_row = []
    for i in range(_num_slots):
        label = all_ac[i]["label"] if i < len(all_ac) else f"Account {i + 1}"
        tick  = "✅ " if i == _user_slot_idx else ""
        _slot_row.append(InlineKeyboardButton(f"{tick}{label}", callback_data=f"switch_account_{i}"))
    kb = [_slot_row]

    kb += [
        [InlineKeyboardButton(f"{r_icon} AD PRICE BOT",  callback_data="section_ads"),
         InlineKeyboardButton(f"{o_icon} ORDER MONITOR", callback_data="section_orders")],
        [InlineKeyboardButton(f"{p_icon} AUTO-PAY",      callback_data="section_autopay"),
         InlineKeyboardButton("🔑 Set APIs",             callback_data="section_apis")],
        [InlineKeyboardButton("⬆️ Upgrade Plan",         callback_data="upgrade_plan"),
         InlineKeyboardButton("🎁 Referrals",            callback_data="referrals")],
        [InlineKeyboardButton("🎬 Video Downloader",     callback_data="video_downloader"),
         InlineKeyboardButton("💬 Contact Support",      callback_data="contact_support")],
        [InlineKeyboardButton("📡 Bot Status",           callback_data="bot_status"),
         InlineKeyboardButton("🌍 Get My IP",            callback_data="get_my_ip")],
        [InlineKeyboardButton("🤖 Auto Resume Agent",    callback_data="auto_resume_menu")],
        [InlineKeyboardButton("🔁 Reset Session",        callback_data="reset_confirm")],
    ]
    return InlineKeyboardMarkup(kb)


def main_menu_text(uid: int = 0) -> str:
    uid      = uid or _current_user_id
    sess     = _s(uid)
    done, total, bar = setup_progress(uid)
    o_status = "🔔 Active"  if sess.order_monitor_running else "🔕 Off"
    p_status = "💳 ON"      if sess.auto_pay_enabled       else "💳 OFF"
    r_status = "🟢 Running" if sess.refresh_running        else "🔴 Off"
    # Per-user active account — NOT global
    _uid_slot = _s(uid).selected_slot
    _all_ac   = get_all_accounts()
    if _all_ac and _uid_slot < len(_all_ac):
        acct = _all_ac[_uid_slot]
    elif _all_ac:
        acct = _all_ac[0]
    else:
        acct = {"label": f"Account {_uid_slot + 1}"}
    bp_status = f"🛡 ON ({sess.buyer_protection_mins}min)" if sess.buyer_protection_on else "🛡 OFF"
    nm_status = "🔍 ON"     if sess.name_match_enabled     else "🔍 OFF"
    badge     = sub.plan_badge(uid) if uid else _current_plan_badge

    _reset_secs = _seconds_until_session_reset()
    _reset_m, _reset_s = divmod(_reset_secs, 60)
    reset_line = f"⏱ Next system reset in: <b>{_reset_m}m {_reset_s}s</b>\n\n"

    return (
        "🤖 *P2P Auto Bot — Control Panel*\n\n"
        f"🆔 Your ID: <code>{uid}</code> | {badge}\n"
        f"🔑 Active Account: <b>{acct['label']}</b>\n"
        f"📋 Setup: {bar} <code>{done}/{total}</code>\n\n"
        f"┌ 📊 Price Bot: {r_status}\n"
        f"├ 📦 Orders: {o_status}\n"
        f"├ 💳 Auto-Pay: {p_status}\n"
        f"├ {bp_status} Buyer Protection\n"
        f"└ {nm_status} Name Match\n\n"
        f"{reset_line}"
        "_Select a section below to get started:_"
    )


def back_main():
    return [[InlineKeyboardButton("🏠 Main Menu", callback_data="main_menu")]]


def back_section(section: str):
    labels = {
        "section_ads":     "📊 AD Price Bot",
        "section_orders":  "📦 Order Monitor",
        "section_autopay": "💳 Auto-Pay",
        "ad_sendmsg_menu": "✉️ Send Message",
    }
    return [[InlineKeyboardButton(f"⬅️ Back — {labels.get(section,'Back')}", callback_data=section)]]


def back_manager():
    """Back button that returns to the Post/Remove Ad Manager."""
    return [[InlineKeyboardButton("⬅️ Back — 📢 Post/Remove Manager", callback_data="post_ad_prompt")]]


def back_prev(prev: str):
    """Back to previous section button — used after text input success."""
    labels = {
        "section_ads":     "📊 AD Price Bot",
        "section_orders":  "📦 Order Monitor",
        "section_autopay": "💳 Auto-Pay",
        "main_menu":       "🏠 Main Menu",
        "post_ad_prompt":  "📢 Post/Remove Manager",
        "ad_sendmsg_menu": "✉️ Send Message",
    }
    label = labels.get(prev, "⬅️ Back")
    return InlineKeyboardMarkup([[InlineKeyboardButton(f"⬅️ Back to {label}", callback_data=prev)]])


# ─────────────────────────────────────────
# 📊 AD PRICE BOT SECTION
# ─────────────────────────────────────────
def _has_usdt_usd_ad_configured(sess) -> bool:
    """True once ANY real ad slot (Ad 1/2/3...) has confirmed USDT/USD ad
    data fetched — the trigger condition for the hidden 'USDT AD2' button
    to appear. Deliberately checks ad_data only (not mode) — the user
    just needs to have fetched a USDT/USD ad on any slot, mode can be
    switched to Ad Copy separately."""
    for i in range(-1, sess.total_ad_slots() - 1):
        ad_data = _ad_data_of(sess, i)
        if ad_data.get("tokenId","").upper() == "USDT" and ad_data.get("currencyId","").upper() == "USD":
            return True
    return False


_flood_controlled_until: dict = {}   # chat_id -> datetime after which sends may be attempted again

def _mark_flood_controlled(chat_id, retry_after_seconds):
    _flood_controlled_until[chat_id] = datetime.now() + timedelta(seconds=(retry_after_seconds or 0) + 5)

def _is_flood_controlled(chat_id) -> bool:
    until = _flood_controlled_until.get(chat_id)
    return until is not None and datetime.now() < until


async def _safe_send(bot, **kwargs) -> bool:
    """Drop-in replacement for `bot.send_message(...)` that NEVER raises.

    This exists because of a real incident: auto_update_loop and the USDT
    triad loop call bot.send_message on almost every cycle — every 5s in
    Quick Market mode, across up to 3 ads. Once Telegram's flood control
    kicks in for a chat (telegram.error.RetryAfter), EVERY subsequent
    send_message to that chat raises the same exception until the
    cooldown expires — observed in production at ~3997 seconds (over an
    hour). Since none of these call sites were wrapped, that exception
    propagated straight up and silently killed the whole asyncio task —
    which is to say, that user's ad just stopped auto-updating with
    nothing in the chat to explain why ("the bot suddenly stopped
    working"). This wrapper catches that (and any other send failure),
    logs it, and lets the loop continue normally on its next cycle
    instead of dying.

    Also remembers which chats are currently flood-controlled and skips
    even ATTEMPTING a send during that window, rather than hitting the
    exact same RetryAfter every single cycle for the next hour — that
    both wastes an outbound call every cycle and spams the log.

    Returns True if the message was actually sent, False otherwise —
    callers that don't care can just ignore the return value, exactly
    like the `await bot.send_message(...)` statements this replaces.
    """
    chat_id = kwargs.get("chat_id")
    if chat_id is not None and _is_flood_controlled(chat_id):
        return False
    try:
        await bot.send_message(**kwargs)
        return True
    except RetryAfter as e:
        logger.warning(
            f"[TelegramFlood] chat={chat_id} flood-controlled — "
            f"retry_after={e.retry_after}s; suppressing further sends to "
            f"this chat until then instead of hitting this on every cycle"
        )
        if chat_id is not None:
            _mark_flood_controlled(chat_id, e.retry_after)
        return False
    except Forbidden:
        logger.info(f"[Telegram] chat={chat_id} has blocked the bot or is unreachable — message dropped")
        return False
    except Exception as e:
        logger.warning(f"[Telegram] send_message to {chat_id} failed: {e} — message dropped, loop continues")
        return False


_NOTIFY_COOLDOWN_SECONDS = int(os.getenv("AD_EDIT_NOTIFY_COOLDOWN_SECONDS", "300") or 300)

def _should_notify_now(s: dict, key: str, cooldown_secs: int = None) -> bool:
    """Throttles a repetitive per-cycle notification (e.g. "price
    unchanged, skipping") to at most once per `cooldown_secs` (default 5
    minutes) PER AD SLOT, regardless of how fast that ad's own interval
    is. Without this, a fast-polling mode like Quick Market (5s interval)
    sends the exact same "no change" message every single cycle — up to
    720/hour per ad — which is what triggered Telegram's flood control in
    production (a reported >3900 second, i.e. over an hour, lockout for
    that chat). Always returns True the first time a given `key` is seen
    for this ad, so the user still gets immediate confirmation the first
    time something happens; only REPEATS of the same state are throttled.
    The underlying event is still logged to Render's own logs every
    cycle regardless — this only throttles the Telegram message."""
    if cooldown_secs is None:
        cooldown_secs = _NOTIFY_COOLDOWN_SECONDS
    # IMPORTANT: `s` is the ad's SETTINGS dict, which db.save_settings()
    # writes straight to disk as JSON. This used to store a datetime object
    # here, and json.dump can't serialize one — so every save for that user
    # failed with "Object of type datetime is not JSON serializable" (logged
    # by db._write_json, but never raised), silently freezing ALL of that
    # user's persisted settings (ad_id, mode, interval, slots...) at whatever
    # was last saved before the first throttled notification fired. A plain
    # epoch float is JSON-safe. Legacy/odd values (an old datetime, or a
    # string left behind by a previous version) are treated as "never sent".
    now_ts = datetime.now().timestamp()
    field = f"_notify_last_{key}"
    last = s.get(field)
    if isinstance(last, (int, float)) and not isinstance(last, bool):
        if now_ts - last < cooldown_secs:
            return False
    s[field] = now_ts
    return True


# Successful-edit notices ("✅ Cycle N 💲 price", "⚡ Fast update") are the
# highest-volume Telegram messages the bot sends. Quick Market polls every
# 5s and USDT/USD ads can run at similar fine intervals, so a market that
# keeps moving would otherwise produce up to 12 messages/minute per ad —
# the same pattern that got a chat flood-locked for over an hour in
# production. Cap them to one per AD_EDIT_SUCCESS_NOTIFY_SECONDS per ad
# slot. Ads whose own interval is already >= that cap are NOT affected
# (they naturally send at most one per cycle, exactly as before). The edit
# itself is never skipped — only the Telegram message — and the next
# message that does go out says how many edits it is summarising.
_EDIT_NOTIFY_SECONDS = int(os.getenv("AD_EDIT_SUCCESS_NOTIFY_SECONDS", "60") or 60)

def _edit_notice(s: dict, interval_secs: int):
    """Decide whether a successful-edit notice should be sent now.
    Returns (send, suppressed): `suppressed` is how many edit notices were
    held back since the last one that was sent (0 if none)."""
    count_key = "_notify_count_edit_ok"
    try:
        interval_secs = int(interval_secs)
    except (TypeError, ValueError):
        interval_secs = _EDIT_NOTIFY_SECONDS
    if interval_secs >= _EDIT_NOTIFY_SECONDS:
        return True, 0                       # slow ad — one per cycle, as always
    if _should_notify_now(s, "edit_ok", _EDIT_NOTIFY_SECONDS):
        held = int(s.get(count_key, 0) or 0)
        s[count_key] = 0
        return True, held
    s[count_key] = int(s.get(count_key, 0) or 0) + 1
    return False, 0

def _edit_notice_suffix(suppressed: int) -> str:
    if not suppressed:
        return ""
    return (f"\n<i>(+{suppressed} more edit{'s' if suppressed != 1 else ''} since the last "
            f"message — notices are limited to one per {_EDIT_NOTIFY_SECONDS}s to protect your "
            f"Telegram account from rate limits)</i>")


async def _safe_reply(message, text: str, **kwargs) -> bool:
    """Drop-in replacement for `message.reply_text(...)` that never raises
    — same reasoning as _safe_send above, applied to direct command
    replies (ping_bybit_command, etc.) rather than the per-cycle loops.
    A chat already flood-controlled (see _is_flood_controlled) would
    otherwise make a command's FINAL reply vanish with no error shown —
    the command actually ran and got a real result, but the user sees
    nothing, indistinguishable from the bot hanging."""
    chat_id = getattr(getattr(message, "chat", None), "id", None)
    if chat_id is not None and _is_flood_controlled(chat_id):
        return False
    try:
        await message.reply_text(text, **kwargs)
        return True
    except RetryAfter as e:
        logger.warning(f"[TelegramFlood] chat={chat_id} flood-controlled on reply — retry_after={e.retry_after}s")
        if chat_id is not None:
            _mark_flood_controlled(chat_id, e.retry_after)
        return False
    except Forbidden:
        logger.info(f"[Telegram] chat={chat_id} has blocked the bot or is unreachable — reply dropped")
        return False
    except Exception as e:
        logger.warning(f"[Telegram] reply_text to {chat_id} failed: {e} — reply dropped")
        return False


def _mode_display_label(mode: str) -> str:
    """User-facing mode name for Telegram messages. Deliberately generic
    for decodo_market — its DISPLAY name is "QUICK MARKET" everywhere the
    user sees it, even though the setting is still stored internally as
    "decodo_market" (so nothing about already-saved settings needs to
    change, and the Auto Resume Agent / disk persistence keep working
    exactly as before). Never call mode.upper() directly in a string that
    reaches the user — always go through this."""
    return {"decodo_market": "QUICK MARKET"}.get(
        mode, (mode or "").replace("_", " ").upper())


def ads_section_keyboard(uid: int = 0):
    sess       = _s(uid) if uid else None
    slot_idx   = sess.editing_slot if sess else -1
    s          = _ad_settings(sess, slot_idx) if sess else {}
    ad_data    = _ad_data_of(sess, slot_idx) if sess else {}
    mode       = s.get("mode", "fixed")
    mode_icon  = {"fixed": "💲", "floating": "📈", "ad_copy": "🪞", "browserbase_market": "🌐", "decodo_market": "⚡"}.get(mode, "💲")
    mode_label = f"{mode_icon} Mode: {_mode_display_label(mode)}"
    ad_loaded  = bool(ad_data)
    running    = _ad_running(sess, slot_idx) if sess else False
    status     = "🟢 Stop Auto-Update" if running else "▶️ Start Auto-Update"
    total_ads  = sess.total_ad_slots() if sess else 1

    rows = []

    # ── Ad slot switcher — only shown once the user has more than 1 ad ──
    if total_ads > 1:
        switch_row = []
        for i in range(-1, min(total_ads, 3) - 1):      # Ad 1 / Ad 2 / Ad 3
            label = _ad_slot_label(i)
            if i == slot_idx:
                label = f"• {label} •"
            switch_row.append(InlineKeyboardButton(label, callback_data=f"edit_ad_{i+2}"))
        rows.append(switch_row)
    # Second row — Ad 4 / Ad 5 / Ad 6 (Pro: 1-day trial, then admin approval)
    _acc = _ad456_st(uid)["state"] if uid else "locked"
    _row2 = []
    for i in AD456_SLOTS:
        label = _ad_slot_label(i)
        if i == slot_idx:
            label = f"• {label} •"
        elif _acc in ("locked", "trial_expired", "pending", "rejected"):
            label = f"🔒 {label}"
        _row2.append(InlineKeyboardButton(label, callback_data=f"edit_ad_{i+2}"))
    rows.append(_row2)
    if total_ads > 1:
        rows.append([InlineKeyboardButton("🗂 All My Ads (Dashboard)", callback_data="ads_dashboard")])

    if slot_idx == -1:
        rows.append([
            InlineKeyboardButton("🆔 Set Ad ID",    callback_data="set_ad_id"),
            InlineKeyboardButton("👤 Set UID",      callback_data="set_uid"),
            InlineKeyboardButton("🗑 Del UID",      callback_data="delete_uid"),
        ])
    else:
        # Ads 2/3 share Ad 1's Bybit account + UID — only the Ad ID differs.
        rows.append([InlineKeyboardButton("🆔 Set Ad ID", callback_data="set_ad_id")])

    rows.append([InlineKeyboardButton("📋 Fetch Ad Details", callback_data="fetch_ad")])

    # Hidden USDT AD2/AD3 — dedicated 2nd/3rd participants in the USDT/USD
    # ad_copy rank-rotation engine. AD2 appears once ANY real ad slot has
    # a confirmed USDT/USD ad fetched; AD3 only after AD2 itself has an
    # ad_id saved. Shown on every slot's view (not just while looking at
    # the USDT/USD one), since they're independent of whichever slot is
    # currently being edited.
    if sess and _has_usdt_usd_ad_configured(sess):
        _ad2_id = sess.usdt_ad2["settings"].get("ad_id") if sess.usdt_ad2 else ""
        _usdt_row = [InlineKeyboardButton(
            ("🪞 USDT AD2 ✅" if _ad2_id else "🪞 USDT AD2"),
            callback_data="usdt_ad2_menu"
        )]
        if _ad2_id:
            _ad3_id = sess.usdt_ad3["settings"].get("ad_id") if sess.usdt_ad3 else ""
            _usdt_row.append(InlineKeyboardButton(
                ("🪞 USDT AD3 ✅" if _ad3_id else "🪞 USDT AD3"),
                callback_data="usdt_ad3_menu"
            ))
        rows.append(_usdt_row)

    rows.append([InlineKeyboardButton("📃 My Ads List", callback_data="fetch_my_ads")])
    rows.append([
        InlineKeyboardButton(mode_label,        callback_data="mode_menu"),
        InlineKeyboardButton("⏱ Set Interval", callback_data="set_interval"),
    ])

    if mode == "fixed":
        rows.append([InlineKeyboardButton("➕ Set Increment", callback_data="set_increment")])
    elif mode == "ad_copy":
        if _is_btc_ngn_ad(ad_data):
            _cpr = (s.get("close_price_range") or "").strip()
            rows.append([InlineKeyboardButton(
                f"🎯 Close Price Range: {_cpr}" if _cpr else "🎯 Set Close Price Range",
                callback_data="set_close_price_range"
            )])
            _top_range = int(s.get("top_range", 1) or 1)
            rows.append([InlineKeyboardButton(
                f"🏆 Top Range: {_top_range}", callback_data="set_top_range"
            )])
            _merchant = (s.get("merchant_username") or "").strip()
            rows.append([InlineKeyboardButton(
                f"👤 Merchant Watch: {_merchant}" if _merchant else "👤 Set Merchant Watch",
                callback_data="set_merchant_watch"
            )])
            rows.append([InlineKeyboardButton("🔍 View Market Ads List (BTC/NGN)", callback_data="view_market_ads")])
        else:
            _range = s.get("ad_copy_range", "top10")
            _range_label = _ad_copy_range_label(_range)
            rows.append([InlineKeyboardButton(f"🔝 Copy Range: {_range_label}", callback_data="set_ad_copy_range")])
            rows.append([InlineKeyboardButton("🔍 View Market Ads List", callback_data="view_market_ads")])
    elif mode == "browserbase_market":
        # Copies Bybit's live rank-1 price directly from the shared
        # Browserbase feed — same idea as Ad Copy, just a different price
        # source. It has NO settings of its own: Set Float %, the
        # NGN/USDT ref, and manual Nudge Amount are all floating-mode-only
        # concepts and must never appear (or be interacted with) here —
        # showing them previously was a bug (this mode fell through to
        # the floating-mode `else` branch below by accident).
        pass
    elif mode == "decodo_market":
        # Same idea as Browserbase Market — copies Bybit's live Rank #1
        # price every edit — just backed by direct_market.py's lighter
        # always-on direct-HTTP collector (Decodo ISP proxy) instead of a
        # Browserbase/Playwright session. No settings of its own for the
        # same reason Browserbase Market has none.
        # Exception: BTC/NGN gets an optional "Additional Amount" added on
        # top of the Rank #1 snapshot price (off until the user sets it).
        if _is_btc_ngn_ad(ad_data):
            _qa_v = s.get("qm_add_amount") if _qm_add_amount(s, ad_data) is not None else None
            rows.append([InlineKeyboardButton(
                f"➕ Additional Amount: +{_qa_v}" if _qa_v else "➕ Set Additional Amount",
                callback_data="set_qm_add")])
    else:
        rows.append([InlineKeyboardButton("📊 Set Float %",   callback_data="set_float_pct")])
        _cur = ad_data.get("currencyId","").upper()
        _tok = ad_data.get("tokenId","").upper()
        if currency_needs_ref(_cur) or _cur == "NGN":
            rows.append([InlineKeyboardButton(f"💱 Set {_cur}/USDT Ref", callback_data="set_ngn_ref")])
        # Manual nudge amount — Ad 2/Ad 3 only, and only for the 4 pairs
        # where fast-chase auto-nudges a junior ad below a senior sibling
        # (-$9/₦12,600 for Ad 2, -$18/₦25,200 for Ad 3 by default). Ad 1
        # never gets this button — it has nothing senior to defer to, so
        # there's nothing to nudge away from.
        if slot_idx != -1 and (_cur, _tok) in _MANUAL_NUDGE_ELIGIBLE_PAIRS:
            _nudge_val = (s.get("manual_nudge") or "").strip()
            _nudge_label = f"↔️ Nudge Amount: {_nudge_val}" if _nudge_val else "↔️ Set Nudge Amount"
            rows.append([InlineKeyboardButton(_nudge_label, callback_data="set_manual_nudge")])
        # Down Price monitoring — floating USD/BTC, USD/ETH and NGN/BTC (any ad slot).
        if (_cur, _tok) in bybit.DOWN_PRICE_PAIRS:
            _dp_val = (s.get("down_price") or "").strip()
            _dp_sym = "₦" if _cur == "NGN" else "$"
            rows.append([InlineKeyboardButton(
                f"📉 Down Price: {_dp_sym}{_dp_val}" if _dp_val else "📉 Set Down Price",
                callback_data="set_down_price")])

    # Dedicated BTC/NGN market list — same 1-300 windowed viewer the
    # USDT/USD ad_copy mode gets, but shown for BTC/NGN ads in ANY mode
    # (BTC/NGN ads run floating, not ad_copy, so they'd never hit the
    # ad_copy branch above). Strictly tied to the currently-loaded ad:
    # fetch a non-BTC/NGN ad into this slot and the button disappears
    # again, since the viewer always queries the loaded ad's own pair.
    if (ad_data.get("tokenId","").upper() == "BTC"
            and ad_data.get("currencyId","").upper() == "NGN"
            and mode != "ad_copy"):
        rows.append([InlineKeyboardButton("🔍 View Market Ads List (BTC/NGN)",
                                          callback_data="view_market_ads")])

    # Update Once Now only makes sense — and is only offered — when the
    # user is running a single ad. With multiple ads active, a one-off
    # manual update on one of them can no longer be validated against the
    # others' prices at that exact instant, so it's disabled entirely.
    if ad_loaded and total_ads == 1:
        rows.append([InlineKeyboardButton("🔄 Update Once Now", callback_data="update_now")])

    if slot_idx == -1:
        rows.append([InlineKeyboardButton("📢 Post / Remove Ad", callback_data="post_ad_prompt")])

    # Ad Price Bot order engine — Auto Pay (1-min) and Send Message. The
    # whole row turns green once active so the state is visible at a glance.
    if sess:
        _ap_lbl = "🟢 Auto Pay: ON ✅" if sess.ad_autopay_enabled else "💳 Auto Pay"
        _sm_lbl = "🟢 Send Message: ON ✅" if sess.ad_sendmsg_enabled else "✉️ Send Message"
        rows.append([
            InlineKeyboardButton(_ap_lbl, callback_data="toggle_ad_autopay"),
            InlineKeyboardButton(_sm_lbl, callback_data="ad_sendmsg_menu"),
        ])

    rows.append([InlineKeyboardButton(status, callback_data="toggle_refresh")])

    if total_ads < MAX_ADS_PER_USER:
        rows.append([InlineKeyboardButton(f"➕ Add {_ad_slot_label(total_ads - 1)}", callback_data="add_ad_slot")])
    if slot_idx != -1:
        rows.append([InlineKeyboardButton(f"🗑 Remove {_ad_slot_label(slot_idx)}", callback_data="remove_ad_slot")])

    rows += back_main()
    return InlineKeyboardMarkup(rows)


def ads_section_text(uid: int = 0) -> str:
    uid      = uid or _current_user_id
    sess     = _s(uid)
    slot_idx = sess.editing_slot
    s        = _ad_settings(sess, slot_idx)
    ad_data  = _ad_data_of(sess, slot_idx)
    acct_slot = _get_user_slot_str(uid)   # per-user BYBIT ACCOUNT slot — NOT the ad slot

    if slot_idx == -1:
        ad_id     = s.get(f"ad_id_{acct_slot}") or s.get("ad_id","") or "❗ Not set"
        bybit_uid = s.get(f"bybit_uid_{acct_slot}") or s.get("bybit_uid","") or "❗ Not set"
    else:
        ad_id     = s.get("ad_id","") or "❗ Not set"
        # Ads 2/3 always use the same UID as the active account (Ad 1's UID).
        bybit_uid = (
            sess.settings.get(f"bybit_uid_{acct_slot}")
            or sess.settings.get("bybit_uid","")
            or "❗ Not set"
        )

    mode      = s.get("mode",           "fixed")
    interval  = s.get("interval",       2)
    increment = s.get("increment",      "0.05")
    float_pct = s.get("float_pct",     "") or "❗ Not set"
    local_ref = sess.shared_local_usdt_ref or s.get("local_usdt_ref","") or "❗ Not set"
    cur_label = ad_data.get("currencyId","NGN").upper() if ad_data else "NGN"
    cur       = str(_ad_current_price(sess, slot_idx)) if _ad_current_price(sess, slot_idx) else "—"
    status    = "🟢 Running" if _ad_running(sess, slot_idx) else "🔴 Stopped"

    if ad_data:
        price    = ad_data.get("price",        "—")
        min_amt  = ad_data.get("minAmount",    "—")
        max_amt  = ad_data.get("maxAmount",    "—")
        qty      = ad_data.get("lastQuantity", ad_data.get("quantity","—"))
        token    = ad_data.get("tokenId",      "—")
        currency = ad_data.get("currencyId",   "—")
        ad_stat  = {10:"🟢 Online",20:"🔴 Offline",30:"✅ Done"}.get(ad_data.get("status"),"?")
        max_pct  = get_max_float_pct(currency, token)
        ad_info  = (
            f"\n📋 <b>Loaded Ad:</b>\n"
            f"  💱 <code>{token}/{currency}</code> | 💲 <code>{price}</code>\n"
            f"  Min: <code>{min_amt}</code> | Max: <code>{max_amt}</code> | Qty: <code>{qty}</code>\n"
            f"  Status: {ad_stat} | Max float: <code>{max_pct}%</code>\n"
        )
    else:
        ad_info = "\n  ⚠️ No ad loaded yet\n"

    if mode == "fixed":
        mode_info = f"  ➕ Increment: `+{increment}` per cycle"
    elif mode == "browserbase_market":
        mode_info = "  🌐 Copies Bybit's live Rank #1 price (Market Sync)"
    elif mode == "decodo_market":
        mode_info = "  ⚡ Copies Bybit's live Rank #1 price (Quick Market)"
        _gpk = direct_market_pair_key(ad_data.get("tokenId", ""), ad_data.get("currencyId", ""))
        if _gpk in _QM_GATE_PAIRS:
            _gg = get_profit_gate(_gpk)
            _gtxt = ("✅ profitable — editing" if _gg.get("ok") else
                     "⛔ in loss — waiting for rotation" if _gg.get("ok") is False else
                     "… waiting for market data")
            mode_info += (f"\n  🛡 Edits only while Sell Rank #1 &lt; Buy Rank #1"
                          f"\n  📈 Market now: {_gtxt}")
        _qa_cap = _qm_add_amount(s, ad_data)
        if _qa_cap is not None:
            mode_info += f"\n  ➕ Additional amount: <code>+{_qa_cap}</code> added on top of Rank #1"
    else:
        mode_info = f"  📊 Float: `{float_pct}%`"
        if ad_data.get("currencyId","").upper() == "NGN":
            mode_info += f" | 💱 {cur_label}/USDT: `{local_ref}`"
        _dp_thr = _down_threshold(s, ad_data)
        if _dp_thr is not None:
            _dp_state = (s.get("down_mon") or {}).get("state")
            _dp_txt = {"monitoring": "watching for a drop", "countdown": "cycle countdown running"}.get(_dp_state, "ready")
            mode_info += f"\n  📉 Down Price: `${_dp_thr}` — {_dp_txt}"

    hint = next_setup_hint(uid) if slot_idx == -1 else "Set this ad's Ad ID, fetch its details, then set its mode."
    if _is_ad456(slot_idx):
        _r = AD456_RULES[slot_idx]
        hint = f"{_ad_slot_label(slot_idx)} accepts <b>{_r[0]}/{_r[1]}</b> ads only. " + hint
        _a = _ad456_st(uid)
        if _a["state"] == "available":
            hint += "\n🎁 Starting it activates your free 1-day trial of Ad 4/5/6."
        elif _a["state"] == "trial":
            hint += f"\n🎁 Trial ends: {_a['trial_ends']}"
        elif _a["state"] == "approved":
            hint += f"\n✅ Access approved" + (f" until {_a['expires']}" if _a["expires"] else " (lifetime Pro)")
        if slot_idx == 2 or slot_idx == 3:
            if not (_ad_settings(sess, slot_idx).get("manual_nudge") or "").strip():
                hint += "\n↔️ No Nudge Amount set — the built-in nudge is used to keep this ad below the ads above it."
    user_slot_idx = _get_user_slot(uid)
    acct_label = bybit.BYBIT_ACCOUNTS[user_slot_idx]["label"] if (bybit.BYBIT_ACCOUNTS and user_slot_idx < len(bybit.BYBIT_ACCOUNTS)) else f"Account {acct_slot}"
    slot_header = _ad_slot_label(slot_idx)
    multi_note = f" ({sess.total_ad_slots()} ads active)" if sess.total_ad_slots() > 1 else ""

    _eng = []
    if sess.ad_autopay_enabled: _eng.append("💳 Auto Pay")
    if sess.ad_sendmsg_enabled: _eng.append("✉️ Send Message")
    engine_line = (f"🟢 Order engine (checks every 1 min): {' + '.join(_eng)}\n" if _eng else "")

    _rot_pair = _rotation_pair_for_ad(ad_data or {})
    _rot_block = _rotation_caption(*_rot_pair) if _rot_pair else ""
    if _rot_block:
        _rot_block = "\n" + _rot_block
    return (
        f"📊 <b>AD PRICE BOT — {slot_header}{multi_note}</b>\n"
        f"<i>{acct_label}</i>\n\n"
        f"🆔 Ad ID: <code>{ad_id}</code>\n"
        f"👤 UID (Acct {acct_slot}): <code>{bybit_uid}</code>\n"
        f"🔀 Mode: <code>{_mode_display_label(mode)}</code> | ⏱ Every <code>{_ad_interval_label(s, ad_data)}</code>\n"
        f"{mode_info}\n"
        f"{ad_info}\n"
        f"📈 Session price: <code>{cur}</code> | {status}\n"
        f"{engine_line}"
        f"{_rot_block}\n"
        f"<i>{hint}</i>"
    )


def ad_sendmsg_text(uid: int) -> str:
    sess = _s(uid)
    status = "🟢 ON — sending to every new BUY order" if sess.ad_sendmsg_enabled else "⚪ OFF"
    def _prev(cur):
        m = _ad_msg_text(sess, cur)
        return _esc(m) if m else "<i>— not set —</i>"
    return (
        "✉️ <b>SEND MESSAGE (Ad Price Bot)</b>\n\n"
        f"Status: {status}\n\n"
        "When ON, a message is sent automatically to the seller on every "
        "<b>new BUY order</b>. The bot checks each order's currency and sends the "
        "matching message — set one or both. New orders are checked once every "
        "1 minute to keep your API in safe mode.\n\n"
        f"🇳🇬 <b>NGN orders</b> (BTC/NGN, ETH/NGN, USDT/NGN, USDC/NGN):\n{_prev('NGN')}\n\n"
        f"💵 <b>USD orders</b> (BTC/USD, ETH/USD, USDT/USD, USDC/USD):\n{_prev('USD')}"
    )


def ad_sendmsg_keyboard(uid: int):
    sess = _s(uid)
    tog = "🟢 Send Message: ON — tap to turn OFF" if sess.ad_sendmsg_enabled else "⚪ Send Message: OFF — tap to turn ON"
    rows = [[InlineKeyboardButton(tog, callback_data="toggle_ad_sendmsg")]]
    for cur, flag in (("NGN", "🇳🇬"), ("USD", "💵")):
        has = bool(_ad_msg_text(sess, cur))
        rows.append([InlineKeyboardButton(
            f"{flag} Rewrite {cur} Message ✅" if has else f"{flag} Set {cur} Message",
            callback_data=f"set_ad_msg_{cur.lower()}")])
        if has:
            rows.append([InlineKeyboardButton(f"♻️ Reset {cur} Message", callback_data=f"reset_ad_msg_{cur.lower()}")])
    rows += back_section("section_ads")
    return InlineKeyboardMarkup(rows)


def ads_dashboard_text(uid: int) -> str:
    """All-ads-at-a-glance view — coin/pair + status per ad, per user's request."""
    sess = _s(uid)
    _cfg = 1 + sum(1 for sl in sess.extra_ad_slots if sl["settings"].get("ad_id"))
    lines = [f"🗂 <b>All My Ads ({_cfg} set up)</b>\n"]
    for i in range(-1, len(sess.extra_ad_slots)):
        ad_data = _ad_data_of(sess, i)
        running = _ad_running(sess, i)
        s       = _ad_settings(sess, i)
        icon    = "🟢" if running else "🔴"
        if ad_data:
            pair = f"{ad_data.get('tokenId','?')}/{ad_data.get('currencyId','?')}"
            price = ad_data.get("price", "—")
        else:
            pair, price = "not loaded yet", "—"
        mode = _mode_display_label(s.get("mode", "fixed"))
        lines.append(f"{icon} <b>{_ad_slot_label(i)}</b> — {pair} | 💲{price} | {mode} | {'Running' if running else 'Stopped'}")
    _a = _ad456_st(uid)
    if _a["state"] == "trial":
        lines.append(f"\n🎁 Ad 4/5/6 trial ends: <code>{_a['trial_ends']}</code>")
    elif _a["state"] == "approved" and not is_admin(uid):
        lines.append("\n✅ Ad 4/5/6 access: " + (f"until <code>{_a['expires']}</code>" if _a["expires"] else "lifetime Pro"))
    elif _a["state"] in ("trial_expired", "rejected", "pending"):
        lines.append("\n🔒 Ad 4/5/6 trial ended — request access from the Ad 4/5/6 buttons.")
    return "\n".join(lines)


def ads_dashboard_keyboard(uid: int) -> InlineKeyboardMarkup:
    sess = _s(uid)
    rows = []
    stop_row = []
    for i in range(-1, len(sess.extra_ad_slots)):
        if _ad_running(sess, i):
            stop_row.append(InlineKeyboardButton(f"⏹ Stop {_ad_slot_label(i)}", callback_data=f"stop_ad_{i+2}"))
    if stop_row:
        rows.append(stop_row)
    if sum(1 for i in range(-1, len(sess.extra_ad_slots)) if _ad_running(sess, i)) > 1:
        rows.append([InlineKeyboardButton("⏹ Stop All Ads", callback_data="stop_all_ads")])
    edit_row = [InlineKeyboardButton(f"✏️ Edit {_ad_slot_label(i)}", callback_data=f"edit_ad_{i+2}") for i in range(-1, len(sess.extra_ad_slots))]
    rows.append(edit_row)
    rows += back_main()
    return InlineKeyboardMarkup(rows)




# ─────────────────────────────────────────
# 📦 ORDER MONITOR SECTION
# ─────────────────────────────────────────
def orders_section_keyboard(uid: int = 0):
    sess     = _s(uid) if uid else None
    mon      = "🔔 Stop Monitoring" if (sess and sess.order_monitor_running) else "🔕 Start Monitoring"
    sell_tog = "✉️ Sell Msg: ON — tap to OFF" if (sess and sess.sell_msg_enabled) else "✉️ Sell Msg: OFF — tap to ON"
    chat_tog = "💬 Chat Monitor: ON ✅ — tap to OFF" if (sess and sess.chat_monitor_enabled) else "💬 Chat Monitor: OFF ❌ — tap to ON"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(mon,                        callback_data="toggle_order_monitor")],
        [InlineKeyboardButton(chat_tog,                   callback_data="toggle_chat_monitor")],
        [InlineKeyboardButton("📋 Check Orders Now",      callback_data="check_orders_now")],
        [InlineKeyboardButton("🗑 Clear Seen Orders",     callback_data="clear_seen_orders")],
        [InlineKeyboardButton("📈 Check Sell Price (USDT)", callback_data="check_sell_price")],
        [InlineKeyboardButton(sell_tog,                   callback_data="toggle_sell_msg")],
        [InlineKeyboardButton("✏️ Set Sell Message",      callback_data="set_sell_msg")],
        [InlineKeyboardButton("🔢 Set Message Count",     callback_data="set_sell_msg_count")],
        *back_main()
    ])


def orders_section_text(uid: int = 0) -> str:
    uid  = uid or _current_user_id
    sess = _s(uid)
    status    = "🔔 Active — checking every 10 sec" if sess.order_monitor_running else "🔕 Stopped"
    seen_buy  = len(sess.seen_order_ids)
    seen_sell = len(sess.seen_sell_ids)
    paid      = len(sess.paid_order_ids)
    released  = len(sess.released_ids)
    ap_status = "💳 ON — auto marking orders paid" if sess.auto_pay_enabled else "💳 OFF — manual only"
    sm_status = f"✅ ON — sending {sess.sell_msg_count}x per order" if sess.sell_msg_enabled else "❌ OFF"
    msg_preview = sess.sell_custom_msg[:60] + "..." if len(sess.sell_custom_msg) > 60 else sess.sell_custom_msg
    chat_status = "💬 ON — forwarding messages every 8s" if sess.chat_monitor_enabled else "💬 OFF"
    return (
        "📦 *ORDER MONITOR*\n\n"
        f"Status: {status}\n"
        f"BUY orders seen: <code>{seen_buy}</code> | Marked paid: <code>{paid}</code>\n"
        f"SELL orders seen: <code>{seen_sell}</code> | Released: <code>{released}</code>\n\n"
        f"Auto-Pay (BUY): {ap_status}\n\n"
        f"💬 <b>Chat Monitor:</b> {chat_status}\n\n"
        f"✉️ <b>Sell Order Message: {sm_status}</b>\n"
        f"Message (<code>{sess.sell_msg_count}x</code>): _{msg_preview}_\n\n"
        "_BUY orders → Mark as Paid buttons_\n"
        "_SELL orders → Release Coin button_\n"
        "_Both show seller/buyer info + payment details_"
    )


# ─────────────────────────────────────────
# 💳 AUTO-PAY SECTION
# ─────────────────────────────────────────
def autopay_section_keyboard(uid: int = 0):
    sess    = _s(uid) if uid else None
    pay     = "💳 Disable Auto-Pay (Bybit)" if (sess and sess.auto_pay_enabled)  else "💳 Enable Auto-Pay (Bybit)"
    flw     = "🟢 Disable Flutterwave Pay ✅" if (sess and sess.flw_pay_enabled) else "🔴 Enable Flutterwave Pay"
    paga    = "🟡 Disable Paga Pay ✅" if (sess and sess.paga_pay_enabled) else "🟡 Enable Paga Pay"
    bp_tog  = f"🛡 Buyer Protection: {'ON ✅' if (sess and sess.buyer_protection_on) else 'OFF ❌'}"
    nm_tog  = f"🔍 Name Match: {'ON ✅' if (sess and sess.name_match_enabled) else 'OFF ❌'}"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(pay,  callback_data="toggle_auto_pay")],
        [InlineKeyboardButton(flw,  callback_data="toggle_flw_pay")],
        [InlineKeyboardButton(paga, callback_data="toggle_paga_pay")],
        [InlineKeyboardButton("✏️ Set My Sender Name",        callback_data="set_sender_name")],
        [InlineKeyboardButton("🛡 Buyer Protection Settings", callback_data="buyer_protection_menu")],
        [InlineKeyboardButton(bp_tog,                         callback_data="toggle_buyer_protection")],
        [InlineKeyboardButton(nm_tog,                         callback_data="toggle_name_match")],
        [InlineKeyboardButton("📋 View Unpaid Orders",        callback_data="view_unpaid_orders")],
        [InlineKeyboardButton("📊 Buy Volume (24h)",          callback_data="view_buy_volume")],
        [InlineKeyboardButton("ℹ️ How Auto-Pay Works",        callback_data="autopay_info")],
        [InlineKeyboardButton("ℹ️ How Flutterwave Pay Works", callback_data="flw_info")],
        [InlineKeyboardButton("ℹ️ How Paga Pay Works",        callback_data="paga_info")],
        *back_main()
    ])


def autopay_section_text(uid: int = 0) -> str:
    uid  = uid or _current_user_id
    sess = _s(uid)
    bybit_status = "✅ ENABLED" if sess.auto_pay_enabled  else "❌ DISABLED"
    flw_status   = "✅ ENABLED" if sess.flw_pay_enabled   else "❌ DISABLED"
    paga_status  = "✅ ENABLED" if sess.paga_pay_enabled  else "❌ DISABLED"
    # All API keys are per-user — stored in DB only
    # FLW only needs: PUBLIC_KEY, SECRET_HASH, SECRET_KEY (3 keys)
    flw_fully_set = all(db.get_api(uid, k) for k in (
        "flw_public_key", "flw_secret_hash", "flw_secret_key"
    ))
    paga_key  = db.get_api(uid, "paga_principal")
    flw_configured  = "✅ Configured (3/3 keys)" if flw_fully_set else "❌ Not configured"
    paga_configured = "✅ Configured" if paga_key else "❌ Not configured"
    sender_name  = sess.settings.get("sender_name", "Not set")
    unpaid_count = len(sess.unpaid_log)
    bp_status    = f"✅ ON — threshold: {sess.buyer_protection_mins} min" if sess.buyer_protection_on else "❌ OFF"
    nm_status    = "✅ ON — skips orders with missing account info" if sess.name_match_enabled else "❌ OFF"
    bv_lines     = sess.get_buy_volume_lines()
    bv_summary   = ", ".join(l.split("  (")[0] for l in bv_lines) if bv_lines else "No buy orders yet"
    return (
        f"💳 <b>AUTO-PAY</b>\n\n"
        f"Bybit Mark-Paid: <b>{bybit_status}</b>\n"
        f"Flutterwave Pay: <b>{flw_status}</b>\n"
        f"Paga Pay: <b>{paga_status}</b>\n\n"
        f"Flutterwave: {flw_configured}\n"
        f"Paga: {paga_configured}\n"
        f"✏️ Sender name: <code>{sender_name}</code>\n"
        f"📋 Unpaid orders this session: <code>{unpaid_count}</code>\n"
        f"📊 Buy volume (24h): <code>{bv_summary}</code>\n\n"
        f"🛡 <b>Buyer Protection:</b> {bp_status}\n"
        f"🔍 <b>Name Match:</b> {nm_status}\n\n"
        "⚠️ Enable only ONE of Bybit or Flutterwave at a time.\n"
        "Bybit marks the order paid without sending money.\n"
        "Flutterwave actually sends the money then marks paid.\n\n"
        "ℹ️ FLW Auto-Pay falls back to Bybit mark-paid + warning\n"
        "   if seller release time exceeds the Buyer Protection threshold."
    )


# ─────────────────────────────────────────
# 🛡 BUYER PROTECTION MENU
# ─────────────────────────────────────────
def buyer_protection_menu_keyboard(uid: int = 0):
    sess   = _s(uid) if uid else None
    bp_tog = f"🛡 Buyer Protection: {'ON ✅ — tap to OFF' if (sess and sess.buyer_protection_on) else 'OFF ❌ — tap to ON'}"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("⏱ 10 min", callback_data="bp_set_10"),
         InlineKeyboardButton("⏱ 15 min", callback_data="bp_set_15")],
        [InlineKeyboardButton("⏱ 20 min", callback_data="bp_set_20"),
         InlineKeyboardButton("⏱ 30 min", callback_data="bp_set_30")],
        [InlineKeyboardButton("✏️ Custom minutes", callback_data="bp_set_custom")],
        [InlineKeyboardButton(bp_tog, callback_data="toggle_buyer_protection")],
        *back_section("section_autopay"),
    ])


def buyer_protection_menu_text(uid: int = 0):
    sess   = _s(uid) if uid else None
    thresh = sess.buyer_protection_mins if sess else 30
    on     = bool(sess and sess.buyer_protection_on)
    status = f"✅ ON — threshold: *{thresh} min*" if on else "❌ OFF"
    return (
        "🛡 *Buyer Protection*\n\n"
        f"Current status: {status}\n\n"
        "When enabled, if a seller's average release time is at or above "
        "your chosen threshold, the bot will:\n\n"
        "  1️⃣ Mark the order as paid on Bybit\n"
        "  2️⃣ Send a warning message to the seller\n"
        "  3️⃣ Skip Flutterwave transfer (if FLW Pay is active)\n\n"
        f"⏱ <b>Choose your threshold time:</b>\n"
        f"  Current: <code>{thresh} min</code>\n\n"
        "_Tap a time button below or enter a custom value:_"
    )


# ─────────────────────────────────────────
# 💳 Payment helpers
# ─────────────────────────────────────────

# Per-user payment method name cache: {user_id: {paymentType_str: paymentName_str}}
# Populated lazily on first use; survives the session but is lightweight (just strings).
_payment_name_cache: dict = {}


def _fetch_user_payment_map(creds: dict) -> dict:
    """
    Call POST /v5/p2p/user/payment/list and return a dict mapping
    paymentType (str) -> paymentName (str).
    Falls back to empty dict on any error — callers always have the
    static PAYMENT_TYPE_MAP in bybit.get_payment_name() as last resort.
    """
    try:
        res = get_user_payment_list(creds=creds)
        if res.get("retCode", -1) != 0:
            return {}
        items = res.get("result", {})
        # result may be a list directly or wrapped in a key
        if isinstance(items, dict):
            items = items.get("paymentConfigVoList", items.get("list", []))
        if not isinstance(items, list):
            return {}
        mapping = {}
        for item in items:
            ptype = str(item.get("paymentType", "")).strip()
            pname = (
                item.get("paymentConfigVo", {}).get("paymentName", "").strip()
                or item.get("paymentName", "").strip()
            )
            if ptype and pname:
                mapping[ptype] = pname
        return mapping
    except Exception as e:
        logger.debug(f"[PaymentMap] Could not fetch user payment list: {e}")
        return {}


def _get_payment_name_for_user(ptype: str, uid: int) -> str:
    """
    Resolve a paymentType code to a human-readable name.
    Priority: user's own payment list cache → static map → 'Type XXX' fallback.
    """
    if not ptype:
        return "—"
    ptype_str = str(ptype)
    # 1. User's own cached map (most accurate — reflects their actual payment methods)
    user_map = _payment_name_cache.get(uid, {})
    if ptype_str in user_map:
        return user_map[ptype_str]
    # 2. Static built-in map in bybit.py
    static = get_payment_name(ptype_str)
    if not static.startswith("Type "):
        return static
    # 3. Fallback
    return f"Type {ptype_str}"


def _resolve_pay_term(order_detail: dict) -> dict:
    """
    Return the best available pay_term dict from an order.
    Merges confirmedPayTerm + paymentTermList[0] so missing fields in one
    can be filled from the other.
    """
    confirmed = order_detail.get("confirmedPayTerm", {}) or {}
    terms     = order_detail.get("paymentTermList",   []) or []
    fallback  = terms[0] if terms else {}
    if not confirmed:
        return dict(fallback)
    if not fallback:
        return dict(confirmed)
    # Merge: confirmed takes priority; fallback fills any blank fields
    merged = dict(fallback)
    merged.update({k: v for k, v in confirmed.items() if v not in (None, "", {}, [])})
    return merged


def _get_pay_name(pay_term: dict, uid: int = 0) -> str:
    """Resolve payment method name from a pay_term dict."""
    # 1. paymentConfig.paymentName (richest source — comes from Bybit's own config)
    cfg      = pay_term.get("paymentConfig", {}) or {}
    cfg_name = cfg.get("paymentName", "").strip()
    if cfg_name:
        return cfg_name
    # 2. bankName field (sometimes contains the method name for bank transfers)
    bank = pay_term.get("bankName", "").strip()
    # 3. paymentType code → resolved name
    ptype = str(pay_term.get("paymentType", "")).strip()
    if ptype:
        resolved = _get_payment_name_for_user(ptype, uid)
        if not resolved.startswith("Type "):
            return resolved
        # If we only have "Type XXX" and also have a bankName, prefer bankName
        if bank:
            return bank
        return resolved
    if bank:
        return bank
    return "—"


def _has_account_info(order_detail: dict) -> tuple:
    """
    Returns (has_info: bool, account_no: str, real_name: str).
    Uses merged pay_term from confirmedPayTerm + paymentTermList.
    """
    pay_term   = _resolve_pay_term(order_detail)
    account_no = pay_term.get("accountNo", "").strip()
    real_name  = (
        pay_term.get("realName", "").strip()
        or order_detail.get("sellerRealName", "").strip()
    )
    has_info = bool(account_no) and bool(real_name)
    return has_info, account_no, real_name


# ─────────────────────────────────────────
# 📦 FORMAT ORDER MESSAGES
# ─────────────────────────────────────────
def format_order_message(order_detail: dict, seller_info: dict, uid: int = 0) -> str:
    order_type = order_detail.get("orderType", "ORIGIN")
    quantity   = order_detail.get("quantity",  "—")
    amount     = order_detail.get("amount",    "—")
    currency   = order_detail.get("currencyId","—")
    price      = order_detail.get("price",     "—")
    order_id   = order_detail.get("id",        "—")
    token      = order_detail.get("tokenId",   "—")

    # Unified resolver: merges confirmedPayTerm + paymentTermList[0] so no field is lost
    pay_term   = _resolve_pay_term(order_detail)

    pay_name   = _get_pay_name(pay_term, uid)
    bank_name  = pay_term.get("bankName",  "").strip() or "—"
    real_name  = (
        pay_term.get("realName", "").strip()
        or order_detail.get("sellerRealName", "").strip()
        or "—"
    )
    account_no = pay_term.get("accountNo", "").strip() or "—"

    good_rate   = seller_info.get("goodAppraiseRate", "—")
    avg_release = seller_info.get("averageReleaseTime", "0")

    try:
        release_mins = float(avg_release)
        release_str  = f"{release_mins:.0f} min"
        _bp_thresh   = _s(uid).buyer_protection_mins if uid else 30
        slow_warn    = f"\n\n⚠️ *Seller release time too long!* ({release_mins:.0f} min)" \
                       if release_mins >= _bp_thresh else ""
    except (ValueError, TypeError):
        release_mins = 0
        release_str  = str(avg_release)
        slow_warn    = ""

    missing_warn = "\n\n❗ *Missing account info — Name Match will skip FLW transfer.*" \
                   if (account_no == "—" or real_name == "—") else ""

    return (
        f"{'─' * 28}\n"
        f"🆔 <code>{order_id}</code>\n"
        f"🔄 <code>{order_type}</code> | 🪙 <code>{token}</code>\n"
        f"📦 Qty: <code>{quantity}</code> | 💵 <code>{amount} {currency}</code>\n"
        f"💲 Price: <code>{price}</code>\n"
        f"{'─' * 28}\n"
        f"💳 Payment: <b>{pay_name}</b>\n"
        f"🏦 Bank: <code>{bank_name}</code>\n"
        f"👤 Seller Name: <code>{real_name}</code>\n"
        f"🔢 Account: <code>{account_no}</code>\n"
        f"{'─' * 28}\n"
        f"📊 Seller Rating: <code>{good_rate}%</code>\n"
        f"⏱ Avg Release: <code>{release_str}</code>"
        f"{slow_warn}"
        f"{missing_warn}"
    )


def format_sell_order_message(order_detail: dict, buyer_info: dict, uid: int = 0) -> str:
    quantity  = order_detail.get("quantity",  "—")
    amount    = order_detail.get("amount",    "—")
    currency  = order_detail.get("currencyId","—")
    price     = order_detail.get("price",     "—")
    order_id  = order_detail.get("id",        "—")
    token     = order_detail.get("tokenId",   "—")

    buyer_name = (
        order_detail.get("buyerRealName", "").strip()
        or buyer_info.get("realName", "").strip()
        or "—"
    )

    # For sell orders MY payment details are in paymentTermList (seller's own terms).
    # Use _resolve_pay_term to merge confirmedPayTerm + paymentTermList[0] so no field is lost.
    my_pay_term  = _resolve_pay_term(order_detail)
    my_pay_name  = _get_pay_name(my_pay_term, uid)
    my_bank      = my_pay_term.get("bankName",  "").strip() or "—"
    my_name      = (
        my_pay_term.get("realName", "").strip()
        or order_detail.get("sellerRealName", "").strip()
        or "—"
    )
    my_account   = my_pay_term.get("accountNo", "").strip() or "—"

    good_rate    = buyer_info.get("goodAppraiseRate",    "—")
    avg_transfer = buyer_info.get("averageTransferTime", "—")

    return (
        f"{'─' * 28}\n"
        f"🆔 <code>{order_id}</code>\n"
        f"🪙 Token: <code>{token}</code> | Qty: <code>{quantity}</code>\n"
        f"💵 Amount: <code>{amount} {currency}</code> | 💲 <code>{price}</code>\n"
        f"{'─' * 28}\n"
        f"👤 <b>Buyer Name:</b> <code>{buyer_name}</code>\n"
        f"📊 Buyer Rating: <code>{good_rate}%</code>\n"
        f"⏱ Avg Transfer Time: <code>{avg_transfer} min</code>\n"
        f"{'─' * 28}\n"
        f"🏦 <b>My Payment Details:</b>\n"
        f"💳 Method: <b>{my_pay_name}</b>\n"
        f"🏦 Bank: <code>{my_bank}</code>\n"
        f"👤 My Name: <code>{my_name}</code>\n"
        f"🔢 Account: <code>{my_account}</code>\n"
        f"{'─' * 28}"
    )


def order_buttons(order_id: str, autopay_failed: bool = False, uid: int = 0) -> InlineKeyboardMarkup | None:
    """
    BUY order buttons.
    - If auto-pay succeeded → return None (no buttons — order is handled)
    - If auto-pay failed or manual → show Mark Paid buttons
    """
    if not autopay_failed and uid and order_id in _s(uid).paid_order_ids:
        return None   # already paid — remove buttons
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Mark as Paid",            callback_data=f"pay_{order_id}")],
        [InlineKeyboardButton("⚠️ Paid + Warn Seller 🐌", callback_data=f"paywarn_{order_id}")],
    ])


def sell_order_buttons(order_id: str, uid: int = 0) -> InlineKeyboardMarkup | None:
    """SELL order buttons — disappear once coins are released."""
    if uid and order_id in _s(uid).released_ids:
        return None
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🪙 RELEASE COIN", callback_data=f"release_{order_id}")],
    ])


# ─────────────────────────────────────────
# 📦 ORDER MONITOR LOOP
# ─────────────────────────────────────────
async def _flw_autopay(bot, chat_id, order_id, order_detail):
    """
    Flutterwave auto-pay flow — fully NoneType-safe, correct order:
      STEP 1 → Name Match / Buyer Protection checks
      STEP 2 → Resolve bank code
      STEP 3 → Verify account
      STEP 4 → Initiate transfer
      STEP 5 → Poll transfer until SUCCESSFUL or FAILED
      STEP 6 → ONLY if SUCCESSFUL → mark Bybit order paid
      STEP 7 → Send confirmation to user

    Per-user isolated: uses chat_id to load FLW keys and Bybit creds.
    NEVER marks Bybit paid before transfer is confirmed SUCCESSFUL.
    """
    from flutterwave import match_bank_code, verify_account, send_transfer, get_transfer_status

    # ── Per-user FLW secret key (slot-independent — FLW is shared across slots) ──
    flw_secret_key = db.get_api(chat_id, "flw_secret_key")
    user_slot      = _get_user_slot_str(chat_id)

    # ── Abort if this order was already finalized (manual pay, webhook, etc.) ──
    if _is_order_finalized(chat_id, order_id):
        logger.info(f"[FLW] Order {order_id} already finalized — skipping autopay")
        return

    logger.info(
        f"[FLW] _flw_autopay START | user={chat_id} slot={user_slot} order={order_id}"
    )

    if not flw_secret_key:
        oid = _esc(order_id)
        logger.warning(f"[FLW] No FLW secret key for user={chat_id} — aborting order={order_id}")
        await bot.send_message(chat_id=chat_id,
            text=(
                f"❌ <b>FLW Auto-Pay</b> — Order <code>{oid}</code>\n\n"
                "No Flutterwave API configured.\n"
                "Go to 🔑 <b>Set APIs</b> → Set Flutterwave API first."
            ),
            parse_mode="HTML")
        return

    try:
        # ── STEP 1a: Name Match check ──
        if _s(chat_id).name_match_enabled:
            has_info, account_no_chk, real_name_chk = _has_account_info(order_detail)
            if not has_info:
                logger.info(f"[FLW][NameMatch] Missing account info on order={order_id} — marking paid + warn, skipping FLW")
                pay_term_nm = order_detail.get("confirmedPayTerm", {}) or {}
                if not pay_term_nm:
                    terms_nm    = order_detail.get("paymentTermList", [])
                    pay_term_nm = terms_nm[0] if terms_nm else {}
                pt  = str(pay_term_nm.get("paymentType", ""))
                pid = str(pay_term_nm.get("id", ""))
                if pt and pid:
                    await asyncio.get_event_loop().run_in_executor(
                        None, partial(mark_order_paid, order_id, pt, pid, creds=get_user_creds(chat_id))
                    )
                    _s(chat_id).paid_order_ids.add(order_id)
                    _track_buy_volume(chat_id, order_id, order_detail)
                await asyncio.get_event_loop().run_in_executor(
                    None, partial(send_chat_message, order_id, NO_ACCOUNT_WARN_MSG,
                                  creds=get_user_creds(chat_id))
                )
                _s(chat_id).expecting_cancel_ids.add(order_id)
                oid = _esc(order_id)
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"🔍 <b>Name Match — Missing Info</b>\n\n"
                        f"Order: <code>{oid}</code>\n"
                        f"Account details incomplete — FLW transfer skipped.\n"
                        f"Marked paid on Bybit + seller asked to cancel."
                    ),
                    parse_mode="HTML")
                return

        # ── Extract payment term details ──
        pay_term = order_detail.get("confirmedPayTerm", {}) or {}
        if not pay_term:
            terms    = order_detail.get("paymentTermList", [])
            pay_term = terms[0] if terms else {}

        account_no    = pay_term.get("accountNo", "").strip()
        bank_name     = pay_term.get("bankName",  "").strip()
        pay_cfg       = pay_term.get("paymentConfigVo", {}) or pay_term.get("paymentConfig", {}) or {}
        pay_type_name = pay_cfg.get("paymentName", "").strip()
        seller_name   = pay_term.get("realName", order_detail.get("sellerRealName", "Seller")).strip() or "Seller"

        # ── Amount: parse safely, format as float rounded to 2 dp ──
        try:
            amount = round(float(str(order_detail.get("amount", "0")).replace(",", "")), 2)
        except (ValueError, TypeError):
            amount = 0.0

        currency = str(order_detail.get("currencyId", "NGN")).upper()

        logger.info(
            f"[FLW] Payload preview | user={chat_id} slot={user_slot} order={order_id} "
            f"account_no={account_no!r} bank_name={bank_name!r} pay_type_name={pay_type_name!r} "
            f"amount={amount} currency={currency} seller={seller_name!r}"
        )

        if not account_no:
            oid = _esc(order_id)
            logger.warning(f"[FLW] No account_no for order={order_id} | user={chat_id}")
            await bot.send_message(chat_id=chat_id,
                text=f"❌ <b>FLW Auto-Pay</b> — Order <code>{oid}</code>\nNo account number found in order. Mark manually.",
                parse_mode="HTML")
            return

        if amount <= 0:
            oid = _esc(order_id)
            logger.warning(f"[FLW] Invalid amount={amount} for order={order_id} | user={chat_id}")
            await bot.send_message(chat_id=chat_id,
                text=f"❌ <b>FLW Auto-Pay</b> — Order <code>{oid}</code>\nInvalid order amount: <code>{amount}</code>. Mark manually.",
                parse_mode="HTML")
            return

        # ── STEP 1b: Buyer Protection — slow seller → skip FLW, mark paid + warn ──
        if _s(chat_id).buyer_protection_on:
            release_mins = 0.0
            try:
                release_mins = float(order_detail.get("_seller_release_mins", 0) or 0)
            except (ValueError, TypeError):
                release_mins = 0.0
            release_unknown = bool(order_detail.get("_seller_release_unknown", False))
            if release_unknown or release_mins >= _s(chat_id).buyer_protection_mins:
                reason = (
                    "Seller release time unknown (fetch failed) — flagged as high-risk"
                    if release_unknown else
                    f"Seller avg release time ({release_mins:.0f} min) ≥ threshold ({_s(chat_id).buyer_protection_mins} min)"
                )
                logger.info(f"[FLW][BuyerProtection] Skipping FLW — {reason} | order={order_id} user={chat_id}")
                _s(chat_id).unpaid_log.append({
                    "order_id":   order_id,
                    "account_no": account_no,
                    "bank":       bank_name or pay_type_name,
                    "amount":     amount,
                    "reason":     reason,
                    "timestamp":  datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                })
                pay_type   = str(pay_term.get("paymentType", ""))
                payment_id = str(pay_term.get("id", ""))
                if pay_type and payment_id:
                    await asyncio.get_event_loop().run_in_executor(
                        None, partial(mark_order_paid, order_id, pay_type, payment_id, creds=get_user_creds(chat_id))
                    )
                    _s(chat_id).paid_order_ids.add(order_id)
                    _track_buy_volume(chat_id, order_id, order_detail)
                await asyncio.get_event_loop().run_in_executor(
                    None, partial(send_chat_message, order_id, SELLER_WARN_MSG,
                                  creds=get_user_creds(chat_id))
                )
                _s(chat_id).expecting_cancel_ids.add(order_id)
                oid    = _esc(order_id)
                thresh = _s(chat_id).buyer_protection_mins
                # ── Update order message: remove buttons, show ⏭ Skipped badge ──
                await _update_order_message_final(bot, chat_id, order_id, "BP Triggered", "skipped")
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"🛡 <b>Buyer Protection Triggered</b> — Order <code>{oid}</code>\n\n"
                        f"Seller release time: <code>{release_mins:.0f} min</code> ≥ <code>{thresh} min</code>\n"
                        f"✅ Marked paid on Bybit + warning sent to seller.\n"
                        f"FLW transfer was skipped."
                    ),
                    parse_mode="HTML")
                return

        acct_safe = _esc(account_no)
        bank_safe = _esc(bank_name or pay_type_name)
        oid       = _esc(order_id)

        # ── STEP 2: Resolve bank code ──
        bank_code = match_bank_code(bank_name, pay_type_name, secret_key=flw_secret_key)
        logger.info(f"[FLW] Bank resolve | user={chat_id} order={order_id} bank_name={bank_name!r} pay_type={pay_type_name!r} → bank_code={bank_code!r}")
        if not bank_code:
            logger.warning(f"[FLW] Unknown bank for order={order_id} | user={chat_id} | bank={bank_name!r} type={pay_type_name!r}")
            await bot.send_message(chat_id=chat_id,
                text=(
                    f"❌ <b>FLW Auto-Pay</b> — Order <code>{oid}</code>\n"
                    f"Unknown bank: <code>{bank_safe}</code>\n"
                    f"Cannot resolve bank code — mark this order manually."
                ),
                parse_mode="HTML")
            return

        # ── STEP 3: Verify account ──
        await bot.send_message(chat_id=chat_id,
            text=(
                f"⏳ <b>FLW</b> — Order <code>{oid}</code>\n"
                f"Verifying account <code>{acct_safe}</code> ({bank_safe})...\n"
                f"Amount: <b>{amount:,.2f} {currency}</b>"
            ),
            parse_mode="HTML")

        verify = await asyncio.get_event_loop().run_in_executor(
            None, verify_account, account_no, bank_code, flw_secret_key
        )

        # Safely extract verify data — data may be null
        verify_data   = verify.get("data") or {}
        verify_status = verify.get("status", "")
        verify_error  = verify.get("message", verify.get("error", ""))

        logger.info(
            f"[FLW] Account verify result | user={chat_id} order={order_id} "
            f"status={verify_status!r} data={verify_data} error={verify_error!r}"
        )

        if verify_status != "success" or "error" in verify:
            err = _esc(str(verify_error or "Unknown verification error")[:200])
            _s(chat_id).unpaid_log.append({
                "order_id":   order_id,
                "account_no": account_no,
                "bank":       bank_name or pay_type_name,
                "amount":     amount,
                "reason":     f"Account verification failed: {verify_error}",
                "timestamp":  datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })
            await bot.send_message(chat_id=chat_id,
                text=(
                    f"❌ <b>FLW Account Invalid</b> — Order <code>{oid}</code>\n\n"
                    f"Account <code>{acct_safe}</code> @ {bank_safe}\n"
                    f"Reason: <code>{err}</code>\n\n"
                    f"Transfer aborted. Mark order manually."
                ),
                parse_mode="HTML")
            return

        verified_name = (verify_data.get("account_name") or seller_name or "Seller").strip()
        working_code  = verify.get("_working_bank_code") or bank_code
        vname_safe    = _esc(verified_name)

        await bot.send_message(chat_id=chat_id,
            text=(
                f"✅ <b>Account Verified:</b> {vname_safe}\n"
                f"Account: <code>{acct_safe}</code> ({bank_safe})\n\n"
                f"⏳ Initiating transfer of <b>{amount:,.2f} {currency}</b>..."
            ),
            parse_mode="HTML")

        # ── STEP 4: Initiate transfer ──
        sender_name = (_s(chat_id).settings.get("sender_name") or "P2P Bot").strip()
        narration   = f"{sender_name} payment to {verified_name}"[:100]
        ref         = f"p2p{order_id[-12:]}"

        transfer_payload = {
            "account_no":    account_no,
            "bank_code":     working_code,
            "amount":        amount,
            "narration":     narration,
            "reference":     ref,
            "currency":      currency,
            "beneficiary":   verified_name,
        }
        logger.info(
            f"[FLW] Transfer payload | user={chat_id} slot={user_slot} order={order_id} "
            f"account={account_no} bank_code={working_code} amount={amount} "
            f"currency={currency} ref={ref!r} narration={narration!r}"
        )

        result = await asyncio.get_event_loop().run_in_executor(
            None, send_transfer, account_no, working_code, amount,
            narration, ref, flw_secret_key
        )

        # ── Sanitised response log (never log full response to avoid key leaks) ──
        result_status = result.get("status", "")
        result_msg    = result.get("message", "")
        result_error  = result.get("error", "")
        # Safely get data — Flutterwave sometimes returns "data": null on errors
        result_data   = result.get("data") or {}
        logger.info(
            f"[FLW] Transfer response | user={chat_id} slot={user_slot} order={order_id} "
            f"status={result_status!r} message={result_msg!r} error={result_error!r} "
            f"data_keys={list(result_data.keys()) if result_data else 'null'}"
        )

        # ── Handle hard error key ──
        if result_error:
            err_msg  = str(result_error)
            ip       = await _get_current_ip()
            err_safe = _esc(err_msg[:250])
            ip_safe  = _esc(ip)
            logger.error(f"[FLW] Transfer error | user={chat_id} order={order_id} | {err_msg}")
            _s(chat_id).unpaid_log.append({
                "order_id": order_id, "account_no": account_no,
                "bank": bank_name or pay_type_name, "amount": amount,
                "reason": err_msg[:300],
                "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })
            if "Empty response" in err_msg or "401" in err_msg or "403" in err_msg:
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"❌ <b>FLW Blocked</b> — Order <code>{oid}</code>\n\n"
                        f"<code>{err_safe}</code>\n\n"
                        f"👉 Add <code>{ip_safe}</code> to Flutterwave IP Whitelist.\n"
                        f"Mark order manually."
                    ),
                    parse_mode="HTML")
            else:
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"❌ <b>FLW Transfer Error</b> — Order <code>{oid}</code>\n\n"
                        f"<code>{err_safe}</code>\n\n"
                        f"Mark order manually."
                    ),
                    parse_mode="HTML")
            return

        # ── Handle API-level error status (e.g. "data": null + "status": "error") ──
        if result_status == "error" or (not result_data and result_status != "success"):
            api_err  = _esc((result_msg or "Flutterwave rejected the transfer request")[:300])
            logger.error(
                f"[FLW] API-level error | user={chat_id} slot={user_slot} order={order_id} "
                f"message={result_msg!r} data=null"
            )
            _s(chat_id).unpaid_log.append({
                "order_id": order_id, "account_no": account_no,
                "bank": bank_name or pay_type_name, "amount": amount,
                "reason": result_msg or "FLW API error — data null",
                "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })
            # Check for the specific "contact administrator" error
            if "administrator" in (result_msg or "").lower() or "cannot be processed" in (result_msg or "").lower():
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"❌ <b>FLW Transfer Rejected</b> — Order <code>{oid}</code>\n\n"
                        f"Flutterwave returned an account restriction error:\n"
                        f"<code>{api_err}</code>\n\n"
                        f"⚠️ <b>Action required:</b> Log into your Flutterwave dashboard and check:\n"
                        f"  • Account limits or KYC requirements\n"
                        f"  • Transfer restrictions or compliance holds\n"
                        f"  • Contact Flutterwave support if this persists\n\n"
                        f"Order has NOT been marked paid. Mark manually when resolved."
                    ),
                    parse_mode="HTML")
            else:
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"❌ <b>FLW Transfer Failed</b> — Order <code>{oid}</code>\n\n"
                        f"<code>{api_err}</code>\n\n"
                        f"Order has NOT been marked paid. Mark manually."
                    ),
                    parse_mode="HTML")
            return

        # ── result_data is guaranteed non-None from here ──
        transfer_id  = str(result_data.get("id") or "")
        status       = str(result_data.get("status") or "NEW")
        tid_safe     = _esc(transfer_id)
        # tx_ref is the reference we sent — used by webhook to look up this job
        tx_ref       = str(result_data.get("reference") or ref)

        # ── Register transfer so webhook can reconnect to user + order ──
        if tx_ref:
            _flw_transfer_registry[tx_ref] = {
                "order_id":  order_id,
                "user_id":   chat_id,
                "slot":      user_slot,
                "amount":    amount,
                "currency":  currency,
                "pay_term":  pay_term,
            }
            logger.info(
                f"[FLW] Transfer registered | ref={tx_ref!r} transfer_id={transfer_id!r} "
                f"user={chat_id} order={order_id}"
            )

        logger.info(
            f"[FLW] Transfer initiated | user={chat_id} slot={user_slot} order={order_id} "
            f"transfer_id={transfer_id!r} initial_status={status!r}"
        )

        # ── Register transfer in global registry for webhook reconnection ──
        # This allows the /flw-webhook endpoint to find the right user + order
        # when Flutterwave sends a status update callback, even if polling timed out.
        _flw_transfer_registry[transfer_id] = {
            "transfer_ref": transfer_id,
            "order_id":     order_id,
            "user_id":      chat_id,       # Telegram chat_id of the bot user
            "slot":         user_slot,
            "amount":       amount,
            "currency":     currency,
            "pay_term":     pay_term,
            "verified_name": verified_name,
        }
        logger.info(f"[FLW] Registered transfer {transfer_id!r} in registry for order {order_id}")

        # ── Handle immediate FAILED status on creation ──
        if status == "FAILED":
            complete_msg = str(result_data.get("complete_message") or "Rejected by bank")
            logger.warning(f"[FLW] Transfer immediately FAILED | user={chat_id} order={order_id} | {complete_msg}")
            _s(chat_id).unpaid_log.append({
                "order_id": order_id, "account_no": account_no,
                "bank": bank_name or pay_type_name, "amount": amount,
                "reason": complete_msg,
                "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })
            cmsg_safe = _esc(complete_msg)
            if "insufficient" in complete_msg.lower() or "funds" in complete_msg.lower():
                fail_text = (
                    f"❌ <b>FLW Failed — Insufficient Funds</b>\n\nOrder: <code>{oid}</code>\n"
                    f"Amount needed: <b>{amount:,.2f} {currency}</b>\n\n"
                    f"👉 Top up Flutterwave → Balances → Fund Wallet\n\n"
                    f"Order has NOT been marked paid."
                )
            else:
                fail_text = (
                    f"❌ <b>FLW Transfer Failed on Creation</b>\n\nOrder: <code>{oid}</code>\n"
                    f"Transfer ID: <code>{tid_safe}</code>\n"
                    f"Reason: <code>{cmsg_safe}</code>\n\n"
                    f"Order has NOT been marked paid. Mark manually."
                )
            await bot.send_message(chat_id=chat_id, text=fail_text, parse_mode="HTML")
            return

        # ── STEP 5: Poll transfer status up to 60 seconds ──
        final_status = status
        for attempt in range(12):
            await asyncio.sleep(5)
            if final_status in ("SUCCESSFUL", "FAILED"):
                break
            poll      = await asyncio.get_event_loop().run_in_executor(
                None, get_transfer_status, transfer_id, flw_secret_key
            )
            # Safely extract — data can be null even on polling
            poll_data    = poll.get("data") or {}
            final_status = str(poll_data.get("status") or final_status)
            logger.debug(
                f"[FLW] Poll attempt={attempt+1} | user={chat_id} order={order_id} "
                f"transfer_id={transfer_id!r} status={final_status!r}"
            )

        logger.info(
            f"[FLW] Final transfer status | user={chat_id} slot={user_slot} order={order_id} "
            f"transfer_id={transfer_id!r} final_status={final_status!r}"
        )

        if final_status == "SUCCESSFUL":
            # ── Guard: webhook may have already handled this order ──
            # The FLW webhook fires within seconds of transfer completion.
            # If it arrived while we were polling, it already marked Bybit paid
            # and sent a success notification. Don't duplicate.
            if _is_order_final(order_id):
                logger.info(
                    f"[FLW] Poll got SUCCESSFUL but order already finalized by webhook "
                    f"| user={chat_id} order={order_id} — skipping duplicate notification"
                )
                return
            # ── STEP 6: ONLY now mark Bybit order paid ──
            pay_type   = str(pay_term.get("paymentType", ""))
            payment_id = str(pay_term.get("id", ""))
            bybit_ok   = False
            if pay_type and payment_id:
                pr = await asyncio.get_event_loop().run_in_executor(
                    None, partial(mark_order_paid, order_id, pay_type, payment_id,
                                  creds=get_user_creds(chat_id))
                )
                bybit_ok = (pr or {}).get("retCode", -1) == 0
                logger.info(
                    f"[FLW] Bybit mark-paid | user={chat_id} order={order_id} "
                    f"bybit_ok={bybit_ok} retCode={(pr or {}).get('retCode','?')}"
                )
            _s(chat_id).paid_order_ids.add(order_id)
            _track_buy_volume(chat_id, order_id, order_detail)
            _set_order_final(order_id, "completed")
            # ── Update order message: remove action buttons, show ✅ Completed badge ──
            await _update_order_message_final(bot, chat_id, order_id, "Transfer Completed", "completed")
            # ── STEP 7: Send Telegram confirmation ──
            await bot.send_message(chat_id=chat_id,
                text=(
                    f"✅ <b>FLW Transfer Successful</b>\n\n"
                    f"Amount: <b>₦{amount:,.2f}</b>\n"
                    f"Recipient: <b>{vname_safe}</b>\n"
                    f"Order: <code>{oid}</code>\n"
                    f"Transfer ID: <code>{tid_safe}</code>\n"
                    f"✅ Bybit order marked as paid."
                ),
                parse_mode="HTML")

        elif final_status == "FAILED":
            # Fetch final state for complete_message
            last_poll    = await asyncio.get_event_loop().run_in_executor(
                None, get_transfer_status, transfer_id, flw_secret_key
            )
            last_data    = last_poll.get("data") or {}
            complete_msg = str(last_data.get("complete_message") or "")
            logger.warning(
                f"[FLW] Transfer FAILED after polling | user={chat_id} order={order_id} "
                f"transfer_id={transfer_id!r} complete_message={complete_msg!r}"
            )
            _s(chat_id).unpaid_log.append({
                "order_id": order_id, "account_no": account_no,
                "bank": bank_name or pay_type_name, "amount": amount,
                "reason": complete_msg or "Transfer FAILED after polling",
                "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })
            # ── Update order message to show ❌ Transfer Failed badge ──
            await _update_order_message_final(bot, chat_id, order_id, "Transfer Failed", "failed")
            cmsg_safe = _esc(complete_msg)
            if "insufficient" in complete_msg.lower() or "funds" in complete_msg.lower():
                fail_text = (
                    f"❌ <b>FLW Failed — Insufficient Funds</b>\n\n"
                    f"Order: <code>{oid}</code>\n"
                    f"Amount: <b>{amount:,.2f} {currency}</b>\n\n"
                    f"👉 Top up Flutterwave → Balances → Fund Wallet\n\n"
                    f"Order has NOT been marked paid."
                )
            else:
                reason_line = f"Reason: <code>{cmsg_safe}</code>\n" if complete_msg else ""
                fail_text = (
                    f"❌ <b>FLW Transfer FAILED</b>\n\n"
                    f"Order: <code>{oid}</code>\n"
                    f"Transfer ID: <code>{tid_safe}</code>\n"
                    f"{reason_line}"
                    f"Order has NOT been marked paid. Mark manually."
                )
            await bot.send_message(chat_id=chat_id, text=fail_text, parse_mode="HTML")

        else:
            # Status still pending after 60s polling — check if webhook already handled it
            if _is_order_final(order_id):
                logger.info(
                    f"[FLW] Still-pending exit but order already finalized by webhook "
                    f"| user={chat_id} order={order_id} — skipping pending notification"
                )
                return
            fstatus_safe = _esc(final_status)
            logger.info(
                f"[FLW] Transfer still pending after polling | user={chat_id} order={order_id} "
                f"transfer_id={transfer_id!r} status={final_status!r}"
            )
            await _update_order_message_final(
                bot.bot if hasattr(bot, "bot") else bot,
                chat_id, order_id, "Transfer Pending", "skipped"
            )
            await bot.send_message(chat_id=chat_id,
                text=(
                    f"⏳ <b>FLW Transfer Pending</b>\n\n"
                    f"Order: <code>{oid}</code>\n"
                    f"Transfer ID: <code>{tid_safe}</code> | Status: <code>{fstatus_safe}</code>\n\n"
                    f"Order has NOT been marked paid yet.\n"
                    f"Flutterwave webhook will confirm and auto-mark when complete.\n"
                    f"Transfer ID is registered — webhook will reconnect automatically."
                ),
                parse_mode="HTML")

    except Exception as e:
        import traceback
        tb = traceback.format_exc()
        logger.error(
            f"[FLW] _flw_autopay UNHANDLED ERROR | user={chat_id} order={order_id} | "
            f"error={e}\n{tb}"
        )
        oid      = _esc(order_id)
        err_safe = _esc(str(e)[:250])
        try:
            await bot.send_message(chat_id=chat_id,
                text=(
                    f"❌ <b>FLW Auto-Pay Error</b> — Order <code>{oid}</code>\n\n"
                    f"<code>{err_safe}</code>\n\n"
                    f"Order has NOT been marked paid. Mark manually."
                ),
                parse_mode="HTML")
        except Exception as _notify_err:
            logger.error(f"[FLW] Could not notify user {chat_id} of error: {_notify_err}")


# ─────────────────────────────────────────
# 🟡 PAGA PAYMENT QUEUE WORKER
# Processes Paga payments strictly one at a time.
# Orders arriving while one is processing are queued and notified.
# ─────────────────────────────────────────
async def _paga_queue_worker():
    """
    Single background worker that drains the Paga payment queue.
    Each order is fully resolved (success / fail / pending timeout)
    before the next one starts — prevents Paga rate-limit rejections
    when multiple Bybit orders arrive simultaneously.
    """
    global _paga_queue_list
    logger.info("[Paga Queue] Worker started")
    while True:
        try:
            item = await _paga_queue.get()
            if item is None:
                logger.info("[Paga Queue] Worker received stop signal")
                break

            bot, chat_id, order_id, order_detail = item

            # Remove from display list
            _paga_queue_list = [x for x in _paga_queue_list if x[0] != order_id]

            remaining = _paga_queue.qsize()
            pos_msg   = f"\n\n📋 *{remaining} order(s) still in queue after this.*" if remaining > 0 else ""

            logger.info(f"[Paga Queue] Processing order {order_id} | queue remaining={remaining}")

            if remaining > 0:
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"🟡 <b>Paga Queue</b> — Processing order <code>{_esc(order_id)}</code>\n"
                        f"📋 <code>{remaining}</code> order(s) waiting after this one."
                    ),
                    parse_mode="HTML"
                )

            try:
                await _paga_autopay(bot, chat_id, order_id, order_detail)
            except Exception as e:
                logger.error(f"[Paga Queue] Error processing {order_id}: {e}")
                try:
                    oid      = _esc(order_id)
                    err_safe = _esc(str(e)[:200])
                    await bot.send_message(
                        chat_id=chat_id,
                        text=f"❌ <b>Paga Queue error</b> — Order <code>{oid}</code>\n<code>{err_safe}</code>",
                        parse_mode="HTML"
                    )
                except Exception:
                    pass

            _paga_queue.task_done()

        except Exception as e:
            logger.error(f"[Paga Queue] Worker loop error: {e}")
            await asyncio.sleep(2)

    logger.info("[Paga Queue] Worker stopped")


def _enqueue_paga_order(bot, chat_id, order_id, order_detail):
    """
    Add a Paga payment job to the queue.
    Also updates the display list with order summary for status reporting.
    """
    global _paga_queue_list
    amount   = order_detail.get("amount", "?")
    pay_term = order_detail.get("confirmedPayTerm", {}) or {}
    if not pay_term:
        terms    = order_detail.get("paymentTermList", [])
        pay_term = terms[0] if terms else {}
    bank = pay_term.get("bankName", "") or pay_term.get("paymentType", "?")
    _paga_queue_list.append((order_id, amount, bank))
    _paga_queue.put_nowait((bot, chat_id, order_id, order_detail))
    pos = _paga_queue.qsize()
    logger.info(f"[Paga Queue] Enqueued {order_id} | queue size={pos}")
    return pos


def _is_order_final(order_id: str) -> bool:
    """Return True if this order has already reached a final state (prevents duplicate actions)."""
    return order_id in _order_final_states


def _set_order_final(order_id: str, state: str):
    """Mark an order as final. state ∈ {'completed','rejected','warned','failed','expired'}."""
    _order_final_states[order_id] = state


async def _update_order_message(bot, chat_id: int, order_id: str,
                                 status_text: str, *, keep_buttons: bool = False):
    """
    Edit the original BUY order Telegram message to:
      1. Append a status line at the end
      2. Remove all inline keyboard buttons (unless keep_buttons=True)

    Falls back silently if the message is no longer editable (e.g. too old).
    """
    msg_id = _s(chat_id).order_msg_ids.get(order_id)
    if not msg_id:
        return
    try:
        # Fetch the current message text if possible, then append status
        try:
            current = await bot.get_message_text(chat_id=chat_id, message_id=msg_id)
        except Exception:
            current = None

        new_markup = InlineKeyboardMarkup([]) if not keep_buttons else None

        if current:
            new_text = current + f"\n\n{status_text}"
            try:
                await bot.edit_message_text(
                    chat_id=chat_id,
                    message_id=msg_id,
                    text=new_text,
                    reply_markup=new_markup,
                    parse_mode="HTML"
                )
                return
            except Exception:
                pass
        # If we can't edit the text, at minimum remove the buttons
        await bot.edit_message_reply_markup(
            chat_id=chat_id,
            message_id=msg_id,
            reply_markup=InlineKeyboardMarkup([])
        )
    except Exception as e:
        logger.debug(f"[AutoPay] Could not update message for order {order_id}: {e}")


# ─────────────────────────────────────────
# 🔒 ORDER LOCK + STATE HELPERS
# ─────────────────────────────────────────

def _get_order_lock(chat_id: int, order_id: str) -> asyncio.Lock:
    """Return (and create if needed) the asyncio.Lock for (chat_id, order_id).
    Prevents concurrent auto-pay and manual button taps on the same order."""
    key = (chat_id, order_id)
    if key not in _order_action_locks:
        _order_action_locks[key] = asyncio.Lock()
    return _order_action_locks[key]


def _is_order_finalized(chat_id: int, order_id: str) -> bool:
    """Return True if this order has already reached a terminal state.
    All further callbacks for this order are silently ignored."""
    return (chat_id, order_id) in _order_final_states


def _set_order_final_state(chat_id: int, order_id: str, state: str):
    """Mark an order as having reached a terminal state.
    Valid states: 'completed', 'rejected', 'warned', 'failed', 'expired', 'skipped'"""
    _order_final_states[(chat_id, order_id)] = state
    logger.info(f"[OrderState] ({chat_id}, {order_id}) → {state}")


async def _update_order_message_final(
    bot, chat_id: int, order_id: str,
    status_text: str, state: str
):
    """Edit the original BUY order Telegram message to show a final status badge
    and remove all action buttons so users cannot re-press them.

    state: one of 'completed', 'rejected', 'warned', 'failed', 'skipped', 'expired'
    """
    _set_order_final_state(chat_id, order_id, state)

    badge_map = {
        "completed": "✅ Completed",
        "rejected":  "❌ Rejected",
        "warned":    "⚠️ Warning Sent",
        "failed":    "❌ Transfer Failed",
        "skipped":   "⏭ Skipped",
        "expired":   "⏰ Expired",
    }
    badge_label = badge_map.get(state, f"ℹ️ {state.title()}")
    status_keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton(badge_label, callback_data=f"order_status_noop_{order_id}")]
    ])

    msg_id = _s(chat_id).order_msg_ids.get(order_id)
    if not msg_id:
        return
    try:
        await bot.edit_message_reply_markup(
            chat_id=chat_id,
            message_id=msg_id,
            reply_markup=status_keyboard
        )
        logger.info(f"[OrderMsg] Updated order message for {order_id} → state={state}")
    except Exception as e:
        logger.debug(f"[OrderMsg] Could not update order message for {order_id}: {e}")


async def _remove_order_buttons(bot, chat_id: int, order_id: str):
    """Remove pay buttons from the BUY order notification message after auto-pay success.
    Delegates to _update_order_message_final with 'completed' state."""
    await _update_order_message_final(bot, chat_id, order_id, "Completed", "completed")


# ─────────────────────────────────────────
# 🔔 FLW WEBHOOK PROCESSOR
# Called by the web server (server.py / main.py) when Flutterwave POSTs a webhook.
# STEP 1: Verify signature using FLW_SECRET_HASH per user
# STEP 2: Check transfer status == SUCCESSFUL
# STEP 3: Look up order via _flw_transfer_registry
# STEP 4: Mark Bybit order paid
# STEP 5: Notify Telegram user
# STEP 6: Remove/update buttons
# ─────────────────────────────────────────
async def handle_flw_webhook(bot, payload: dict, signature_header: str | None):
    """
    Process an incoming Flutterwave webhook event.

    Args:
        bot: Telegram Bot instance
        payload: Parsed JSON body from Flutterwave
        signature_header: Value of the 'verif-hash' (or 'X-Flw-Signature') HTTP header

    Returns:
        (ok: bool, reason: str)
    """
    import hmac, hashlib

    logger.info(f"[FLW Webhook] Received | event={payload.get('event','?')} "
                f"has_signature={'yes' if signature_header else 'no'}")

    # ── STEP 1: Verify signature ──
    # The FLW_SECRET_HASH is stored per user. We must find which user owns this transfer
    # first, then verify the signature against their secret hash.
    # However, we can do a fast pre-check: look up the transfer ref in the registry first.

    data       = payload.get("data", {}) or {}
    event_type = payload.get("event", "")

    # Flutterwave sends transfer events as "transfer.completed"
    if "transfer" not in event_type.lower() and "transfer" not in str(payload.get("event_type", "")).lower():
        logger.info(f"[FLW Webhook] Non-transfer event: {event_type!r} — ignoring")
        return True, "not_transfer"

    ref    = str(data.get("reference") or data.get("narration", "")).strip()
    status = str(data.get("status", "")).upper()

    logger.info(f"[FLW Webhook] Transfer event | ref={ref!r} status={status!r}")

    if not ref:
        logger.warning("[FLW Webhook] No reference in payload — cannot identify transfer")
        return False, "no_reference"

    # ── Look up registry ──
    entry = _flw_transfer_registry.get(ref)
    if not entry:
        logger.warning(f"[FLW Webhook] ref={ref!r} not in registry — may be from a different session or manual transfer")
        return False, "unknown_ref"

    chat_id  = entry["user_id"]
    order_id = entry["order_id"]
    amount   = entry["amount"]
    currency = entry.get("currency", "NGN")
    pay_term = entry.get("pay_term", {})

    # ── STEP 1b: Verify signature against this user's FLW_SECRET_HASH ──
    secret_hash = db.get_api(chat_id, "flw_secret_hash")
    if not signature_header:
        logger.warning(f"[FLW Webhook] ⚠️ No signature header — rejecting for security | ref={ref!r} user={chat_id}")
        return False, "no_signature"

    if secret_hash:
        if signature_header != secret_hash:
            logger.warning(
                f"[FLW Webhook] 🔒 Signature MISMATCH — rejecting | "
                f"ref={ref!r} user={chat_id} expected={secret_hash[:6]}... got={signature_header[:6]}..."
            )
            return False, "invalid_signature"
        logger.info(f"[FLW Webhook] ✅ Signature verified | ref={ref!r} user={chat_id}")
    else:
        logger.warning(f"[FLW Webhook] No FLW_SECRET_HASH configured for user={chat_id} — skipping verification")

    # ── STEP 2: Check status ──
    if status != "SUCCESSFUL":
        reason_map = {
            "FAILED":    "Transfer failed",
            "REVERSED":  "Transfer reversed",
            "CANCELLED": "Transfer cancelled",
            "PENDING":   "Transfer still pending",
        }
        reason_msg = reason_map.get(status, f"Transfer status: {status}")
        logger.warning(f"[FLW Webhook] Non-success status={status!r} | ref={ref!r} user={chat_id} order={order_id}")

        if status in ("FAILED", "REVERSED", "CANCELLED"):
            # Notify user of failure
            oid = _esc(order_id)
            try:
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"❌ <b>FLW Transfer {status}</b>\n\n"
                        f"Order: <code>{oid}</code>\n"
                        f"Amount: <b>{amount:,.2f} {currency}</b>\n"
                        f"Reason: {_esc(reason_msg)}\n\n"
                        f"Order has <b>NOT</b> been marked paid. Mark manually."
                    ),
                    parse_mode="HTML"
                )
            except Exception as _notify_err:
                logger.error(f"[FLW Webhook] Could not notify user {chat_id}: {_notify_err}")
            # Remove buttons since transfer is definitively done (failed)
            _set_order_final(order_id, "failed")
            await _remove_order_buttons(bot, chat_id, order_id)
        return False, f"status_{status.lower()}"

    # ── STEP 3: Guard against duplicate webhook processing ──
    if order_id in _s(chat_id).paid_order_ids:
        logger.info(f"[FLW Webhook] Order {order_id} already marked paid — ignoring duplicate")
        return True, "already_paid"

    # ── STEP 4: Mark Bybit order paid ──
    pay_type   = str(pay_term.get("paymentType", ""))
    payment_id = str(pay_term.get("id", ""))
    bybit_ok   = False
    if pay_type and payment_id:
        try:
            pr = await asyncio.get_event_loop().run_in_executor(
                None, partial(mark_order_paid, order_id, pay_type, payment_id,
                              creds=get_user_creds(chat_id))
            )
            bybit_ok = (pr or {}).get("retCode", -1) == 0
            logger.info(
                f"[FLW Webhook] Bybit mark-paid | user={chat_id} order={order_id} "
                f"bybit_ok={bybit_ok} retCode={(pr or {}).get('retCode','?')}"
            )
        except Exception as _bp_err:
            logger.error(f"[FLW Webhook] Bybit mark-paid error | user={chat_id} order={order_id}: {_bp_err}")
    else:
        logger.warning(f"[FLW Webhook] Missing pay_type or payment_id — cannot mark Bybit paid | order={order_id}")

    _s(chat_id).paid_order_ids.add(order_id)
    try:
        _od_bv = await asyncio.get_event_loop().run_in_executor(
            None, partial(get_order_detail, order_id, creds=get_user_creds(chat_id))
        )
        if _od_bv.get("retCode", -1) == 0:
            _track_buy_volume(chat_id, order_id, _od_bv.get("result", {}))
    except Exception as _bv_err:
        logger.debug(f"[BuyVolume] FLW webhook fetch failed for {order_id}: {_bv_err}")
    _set_order_final(order_id, "completed")

    # ── STEP 5: Remove buttons + update message ──
    await _remove_order_buttons(bot, chat_id, order_id)

    # ── STEP 6: Notify user ──
    recipient_name = str(data.get("beneficiary_name") or data.get("full_name") or "Recipient")
    transfer_id    = str(data.get("id") or "")
    oid        = _esc(order_id)
    tid_safe   = _esc(transfer_id)
    rname_safe = _esc(recipient_name)
    bybit_line = "✅ Bybit order marked as paid." if bybit_ok else "⚠️ Could not auto-mark on Bybit — please mark manually."

    try:
        await bot.send_message(
            chat_id=chat_id,
            text=(
                f"✅ <b>Flutterwave Transfer Successful</b>\n\n"
                f"Amount: <b>₦{amount:,.0f}</b>\n"
                f"Recipient: <b>{rname_safe}</b>\n"
                f"Order: <code>{oid}</code>\n"
                f"Transfer ID: <code>{tid_safe}</code>\n\n"
                f"{bybit_line}"
            ),
            parse_mode="HTML"
        )
        logger.info(f"[FLW Webhook] ✅ Webhook processed successfully | ref={ref!r} user={chat_id} order={order_id} bybit_ok={bybit_ok}")
    except Exception as _notify_err:
        logger.error(f"[FLW Webhook] Could not send success notification to user {chat_id}: {_notify_err}")

    # Clean up registry to free memory
    _flw_transfer_registry.pop(ref, None)

    return True, "success"


# ─────────────────────────────────────────
# 🟡 PAGA SUCCESS / FAILURE HELPERS
# ─────────────────────────────────────────
async def _paga_handle_success(bot, chat_id, order_id, pay_term, amount, holder_name, txn_id, ref):
    """Mark Bybit order paid and notify admin on Paga success."""
    pay_type   = str(pay_term.get("paymentType", ""))
    payment_id = str(pay_term.get("id", ""))
    bybit_ok   = False
    if pay_type and payment_id:
        pr       = await asyncio.get_event_loop().run_in_executor(
            None, partial(mark_order_paid, order_id, pay_type, payment_id, creds=get_user_creds(chat_id))
        )
        bybit_ok = pr.get("retCode", -1) == 0
    _s(chat_id).paid_order_ids.add(order_id)
    try:
        _od_bv = await asyncio.get_event_loop().run_in_executor(
            None, partial(get_order_detail, order_id, creds=get_user_creds(chat_id))
        )
        if _od_bv.get("retCode", -1) == 0:
            _track_buy_volume(chat_id, order_id, _od_bv.get("result", {}))
    except Exception as _bv_err:
        logger.debug(f"[BuyVolume] Paga success fetch failed for {order_id}: {_bv_err}")
    logger.info(f"[Paga] ✅ SUCCESS: txnId={txn_id} | Bybit={bybit_ok}")
    await _remove_order_buttons(bot, chat_id, order_id)
    await bot.send_message(chat_id=chat_id,
        text=(
            f"✅ <b>Paga Payment SUCCESS</b>\n\n"
            f"Order: <code>{order_id}</code>\n"
            f"Amount: <b>{amount:,.2f} NGN</b> → <code>{holder_name}</code>\n"
            f"Transaction ID: <code>{txn_id or 'N/A'}</code>\n"
            f"Reference: <code>{ref}</code>\n"
            f"Bybit marked paid: {'✅' if bybit_ok else '⚠️ Mark manually'}"
        ),
        parse_mode="HTML")


async def _paga_handle_failure(bot, chat_id, order_id, account_no, bank, amount, code, message_txt):
    """Log unpaid order and notify admin on Paga failure."""
    err_lower = (message_txt or "").lower()
    _s(chat_id).unpaid_log.append({
        "order_id":   order_id,
        "account_no": account_no,
        "bank":       bank,
        "amount":     amount,
        "reason":     message_txt or f"Paga responseCode={code}",
        "timestamp":  datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    })
    logger.error(f"[Paga] ❌ FAILED: order={order_id} code={code} msg={message_txt}")
    if "insufficient" in err_lower or "balance" in err_lower or "funds" in err_lower:
        fail_text = (
            f"❌ <b>Paga Failed — Insufficient Funds</b>\n\n"
            f"Order: <code>{order_id}</code>\nAmount needed: <b>{amount:,.2f} NGN</b>\n\n"
            f"👉 Top up your Paga business account balance.\n"
            f"Mark this order manually."
        )
    else:
        fail_text = (
            f"❌ <b>Paga Transfer Failed</b>\n\n"
            f"Order: <code>{order_id}</code>\n"
            f"Code: <code>{code}</code> | Message: <code>{(message_txt or 'Unknown')[:200]}</code>\n\n"
            f"Mark order manually."
        )
    await bot.send_message(chat_id=chat_id, text=fail_text, parse_mode="HTML")


# ─────────────────────────────────────────
# 🟡 PAGA AUTO-PAY
# Flow: Name Match → Buyer Protection → validate account → depositToBank → poll → mark paid
# ─────────────────────────────────────────
async def _paga_autopay(bot, chat_id, order_id, order_detail):
    from paga import match_bank_uuid, validate_account, deposit_to_bank, check_status
    import os

    # Load this user's Paga credentials from DB
    paga_api_key    = db.get_api(chat_id, "paga_api_key")
    paga_credential = db.get_api(chat_id, "paga_credential")
    paga_principal  = db.get_api(chat_id, "paga_principal")

    if not (paga_api_key and paga_credential and paga_principal):
        oid = _esc(order_id)
        await bot.send_message(chat_id=chat_id,
            text=(
                f"❌ <b>Paga Auto-Pay</b> — Order <code>{oid}</code>\n\n"
                "No Paga API configured.\n"
                "Go to 🔑 <b>Set APIs</b> → Set Paga API first."
            ),
            parse_mode="HTML")
        return

    try:
        # ── Name Match check ──
        if _s(chat_id).name_match_enabled:
            has_info, _, _ = _has_account_info(order_detail)
            if not has_info:
                logger.info(f"[Paga NameMatch] Missing info on order {order_id} — marking paid + warn")
                pay_term_nm = order_detail.get("confirmedPayTerm", {}) or {}
                if not pay_term_nm:
                    terms_nm    = order_detail.get("paymentTermList", [])
                    pay_term_nm = terms_nm[0] if terms_nm else {}
                pt  = str(pay_term_nm.get("paymentType", ""))
                pid = str(pay_term_nm.get("id", ""))
                if pt and pid:
                    await asyncio.get_event_loop().run_in_executor(
                        None, partial(mark_order_paid, order_id, pt, pid, creds=get_user_creds(chat_id))
                    )
                    _s(chat_id).paid_order_ids.add(order_id)
                    _track_buy_volume(chat_id, order_id, order_detail)
                await asyncio.get_event_loop().run_in_executor(
                    None, partial(send_chat_message, order_id, NO_ACCOUNT_WARN_MSG,
                                  creds=get_user_creds(chat_id))
                )
                _s(chat_id).expecting_cancel_ids.add(order_id)
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"🔍 <b>Name Match — Missing Info</b>\n\n"
                        f"Order: <code>{order_id}</code>\n"
                        f"Account details incomplete — Paga transfer skipped.\n"
                        f"Marked paid on Bybit + seller asked to cancel."
                    ),
                    parse_mode="HTML")
                return

        pay_term = order_detail.get("confirmedPayTerm", {}) or {}
        if not pay_term:
            terms    = order_detail.get("paymentTermList", [])
            pay_term = terms[0] if terms else {}

        account_no    = pay_term.get("accountNo", "").strip()
        bank_name     = pay_term.get("bankName",  "").strip()
        pay_cfg       = pay_term.get("paymentConfigVo", {}) or pay_term.get("paymentConfig", {}) or {}
        pay_type_name = pay_cfg.get("paymentName", "").strip()
        amount_str    = order_detail.get("amount", "0")
        seller_name   = pay_term.get("realName", order_detail.get("sellerRealName", "Seller"))

        if not account_no:
            oid = _esc(order_id)
            await bot.send_message(chat_id=chat_id,
                text=f"❌ <b>Paga Auto-Pay</b> — Order <code>{oid}</code>\nNo account number found.",
                parse_mode="HTML")
            return

        bank_uuid = match_bank_uuid(bank_name, pay_type_name,
                                    paga_principal, paga_credential, paga_api_key)
        if not bank_uuid:
            oid  = _esc(order_id)
            bank = _esc(bank_name or pay_type_name)
            await bot.send_message(chat_id=chat_id,
                text=(
                    f"❌ <b>Paga Auto-Pay</b> — Order <code>{oid}</code>\n"
                    f"Unknown bank: <code>{bank}</code>\nMark this order manually."
                ),
                parse_mode="HTML")
            return

        amount = float(amount_str)

        # ── Buyer Protection ──
        if _s(chat_id).buyer_protection_on:
            release_mins    = float(order_detail.get("_seller_release_mins", 0))
            release_unknown = bool(order_detail.get("_seller_release_unknown", False))
            if release_unknown or release_mins >= _s(chat_id).buyer_protection_mins:
                reason = (
                    "Seller release time unknown (fetch failed) — flagged as high-risk"
                    if release_unknown else
                    f"Seller avg release time ({release_mins:.0f} min) ≥ threshold ({_s(chat_id).buyer_protection_mins} min)"
                )
                logger.info(f"[Paga BuyerProtection] Skipping — {reason}")
                _s(chat_id).unpaid_log.append({
                    "order_id":   order_id,
                    "account_no": account_no,
                    "bank":       bank_name or pay_type_name,
                    "amount":     amount,
                    "reason":     reason,
                    "timestamp":  datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                })
                pay_type   = str(pay_term.get("paymentType", ""))
                payment_id = str(pay_term.get("id", ""))
                if pay_type and payment_id:
                    await asyncio.get_event_loop().run_in_executor(
                        None, partial(mark_order_paid, order_id, pay_type, payment_id, creds=get_user_creds(chat_id))
                    )
                    _s(chat_id).paid_order_ids.add(order_id)
                    _track_buy_volume(chat_id, order_id, order_detail)
                await asyncio.get_event_loop().run_in_executor(
                    None, partial(send_chat_message, order_id, SELLER_WARN_MSG,
                                  creds=get_user_creds(chat_id))
                )
                _s(chat_id).expecting_cancel_ids.add(order_id)
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"🛡 <b>Buyer Protection Triggered</b> — Order <code>{order_id}</code>\n\n"
                        f"Seller release time: <code>{release_mins:.0f} min</code> ≥ <code>{_s(chat_id).buyer_protection_mins} min</code>\n"
                        f"✅ Marked paid on Bybit + warning sent.\n"
                        f"Paga transfer was skipped."
                    ),
                    parse_mode="HTML")
                return

        # ── Step 1: Validate account ──
        await bot.send_message(chat_id=chat_id,
            text=f"⏳ <b>Paga</b> Validating account <code>{_esc(account_no)}</code> ({_esc(bank_name or pay_type_name)})...",
            parse_mode="HTML")

        validate = await asyncio.get_event_loop().run_in_executor(
            None, validate_account, account_no, bank_uuid, amount,
            paga_principal, paga_credential, paga_api_key
        )

        if validate.get("responseCode") != 0 or "error" in validate:
            err = validate.get("message", validate.get("error", "Unknown error"))
            _s(chat_id).unpaid_log.append({
                "order_id":   order_id,
                "account_no": account_no,
                "bank":       bank_name or pay_type_name,
                "amount":     amount,
                "reason":     f"Paga account validation failed: {err}",
                "timestamp":  datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })
            await bot.send_message(chat_id=chat_id,
                text=(
                    f"❌ <b>Paga Account Invalid</b> — Order <code>{order_id}</code>\n\n"
                    f"Account <code>{_esc(account_no)}</code> @ {_esc(bank_name or pay_type_name)} failed validation.\n"
                    f"Reason: <code>{_esc(str(err))}</code>\n\nTransfer aborted. Mark order manually."
                ),
                parse_mode="HTML")
            return

        # Use helper functions that try all known field names (visible in Render logs)
        from paga import _extract_account_name, _extract_fee
        verified_name = _extract_account_name(validate, fallback=seller_name)
        fee           = _extract_fee(validate)
        logger.info(f"[Paga] Validated: {verified_name} | fee={fee}")

        await bot.send_message(chat_id=chat_id,
            text=(
                f"✅ <b>Account Verified</b>: <b>{verified_name}</b>\n"
                f"Account: <code>{account_no}</code> ({bank_name or pay_type_name})\n"
                f"Fee: <b>₦{fee:,.2f}</b>\n\n"
                f"⏳ Sending <b>{amount:,.2f} NGN</b>..."
            ),
            parse_mode="HTML")
        # ── Step 2: Send transfer ──
        render_url   = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
        callback_url = f"{render_url}/paga-webhook" if render_url else ""
        sender_name  = _s(chat_id).settings.get("sender_name", "Akinrinade Akinniyi")
        ref          = f"p2p{order_id[-16:]}"
        narration    = f"{sender_name[:14]} P2P"   # Paga remarks: 30 char limit

        result = await asyncio.get_event_loop().run_in_executor(
            None, deposit_to_bank,
            account_no, bank_uuid, amount,
            verified_name, "",          # recipient_name, recipient_phone
            narration, callback_url, ref,
            paga_principal, paga_credential, paga_api_key
        )

        if "error" in result:
            err_msg = result["error"]
            ip = await _get_current_ip()
            if "401" in err_msg or "403" in err_msg or "IP" in err_msg:
                oid      = _esc(order_id)
                err_safe = _esc(err_msg[:200])
                ip_safe  = _esc(ip)
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"❌ <b>Paga blocked</b> — Order <code>{oid}</code>\n\n"
                        f"<code>{err_safe}</code>\n\n"
                        f"👉 Whitelist IP <code>{ip_safe}</code> on Paga dashboard → Settings → IP Whitelist"
                    ),
                    parse_mode="HTML")
            else:
                oid      = _esc(order_id)
                err_safe = _esc(err_msg[:300])
                await bot.send_message(chat_id=chat_id,
                    text=f"❌ <b>Paga error</b> — Order <code>{oid}</code>\n<code>{err_safe}</code>",
                    parse_mode="HTML")
            return

        response_code = result.get("responseCode", -1)
        txn_id        = result.get("transactionId", "") or ""
        message_txt   = result.get("message", "") or ""
        from paga import _extract_account_name, check_status
        holder_name   = _extract_account_name(result, fallback=verified_name)

        # ── responseCode meanings from Paga docs ──
        # 0  → SUCCESS (immediate)
        # 3  → PENDING (processing, must poll check_status)
        # anything else → FAILED

        if response_code == 0:
            # Immediate success — mark Bybit paid
            await _paga_handle_success(
                bot, chat_id, order_id, pay_term,
                amount, holder_name, txn_id, ref
            )

        elif response_code == 3 or message_txt.upper() == "PENDING":
            # ── PENDING: poll check_status up to 12×10s = 120 seconds ──
            logger.info(f"[Paga] PENDING — polling check_status for ref={ref}")
            await bot.send_message(chat_id=chat_id,
                text=(
                    f"⏳ <b>Paga Transfer Pending</b>\n\n"
                    f"Order: <code>{order_id}</code>\n"
                    f"Amount: <b>{amount:,.2f} NGN</b> → <code>{holder_name}</code>\n"
                    f"Reference: <code>{ref}</code>\n\n"
                    f"Polling for status update (up to 2 minutes)..."
                ),
                parse_mode="HTML")

            final_code = response_code
            final_msg  = message_txt
            final_txn  = txn_id

            for attempt in range(12):
                await asyncio.sleep(10)
                poll = await asyncio.get_event_loop().run_in_executor(
                    None, check_status, ref,
                    paga_principal, paga_credential, paga_api_key
                )
                final_code = poll.get("responseCode", -1)
                final_msg  = poll.get("message", "") or ""
                final_txn  = poll.get("transactionId", "") or final_txn
                logger.info(
                    f"[Paga] Poll {attempt+1}/12 → code={final_code} "
                    f"msg={final_msg} txnId={final_txn}"
                )
                if final_code == 0:
                    break
                if final_code not in (3, -1) and final_msg.upper() != "PENDING":
                    break  # definitive failure

            if final_code == 0:
                await _paga_handle_success(
                    bot, chat_id, order_id, pay_term,
                    amount, holder_name, final_txn, ref
                )
            elif final_code == 3 or final_msg.upper() == "PENDING":
                # Still pending after 2 min — notify but don't mark failed
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"⏳ <b>Paga Still Pending After 2 Min</b>\n\n"
                        f"Order: <code>{order_id}</code>\n"
                        f"Reference: <code>{ref}</code>\n\n"
                        f"Paga webhook will notify you when complete.\n"
                        f"Check your Paga dashboard if no update arrives.\n"
                        f"Do NOT mark Bybit order paid yet."
                    ),
                    parse_mode="HTML")
            else:
                await _paga_handle_failure(
                    bot, chat_id, order_id,
                    account_no, bank_name or pay_type_name,
                    amount, final_code, final_msg
                )
        else:
            # Immediate failure
            await _paga_handle_failure(
                bot, chat_id, order_id,
                account_no, bank_name or pay_type_name,
                amount, response_code, message_txt
            )

    except Exception as e:
        logger.error(f"[Paga] _paga_autopay error: {e}")
        oid      = _esc(order_id)
        err_safe = _esc(str(e)[:200])
        await bot.send_message(chat_id=chat_id,
            text=f"❌ <b>Paga error</b> — Order <code>{oid}</code>\n<code>{err_safe}</code>",
            parse_mode="HTML")


# ─────────────────────────────────────────
# 💬 CHAT MONITOR — Poll Bybit order chats
# Fetches new messages every 12 seconds for all active orders.
# Forwards new messages to Telegram with a Reply button.
# ─────────────────────────────────────────

def _get_active_order_ids(chat_id: int) -> set:
    """Return all order IDs currently being tracked (buy + sell, not yet released)."""
    sess   = _s(chat_id)
    active = set()
    active.update(sess.seen_order_ids - sess.paid_order_ids)
    for oid in sess.seen_sell_ids:
        if not oid.startswith("paid_") and oid not in sess.released_ids:
            active.add(oid)
    active.update(sess.paid_order_ids)
    return active


async def _poll_order_chat(bot, chat_id: int, order_id: str):
    """
    Fetch latest messages for one order.
    Forward only NEW messages from the counterparty to Telegram.

    Own-message detection uses bybit_uid (set in AD PRICE BOT → Set UID) as the
    primary identifier, checked against both userId and accountId fields in the message.
    Auto-learns accountId and nick from the first matching message for faster future matching.
    """
    try:
        result = await asyncio.get_event_loop().run_in_executor(
            None, partial(get_chat_messages, order_id, "1", "30", creds=get_user_creds(chat_id))
        )
        rc = result.get("retCode", result.get("ret_code", -1))
        if rc != 0:
            return

        # Bybit wraps messages in result.result (list)
        inner    = result.get("result", {})
        messages = inner.get("result", inner) if isinstance(inner, dict) else inner
        if not isinstance(messages, list):
            return

        # The current chat endpoint no longer returns userId/accountId, so
        # "is this my own message?" can't be answered by UID any more.
        # Instead bybit.py resolves the ORDER's counterparty nickname from
        # the order detail (authoritative) and passes it back here, and we
        # forward only messages whose sender matches it. This is strictly
        # safer than the old approach: previously anything that failed the
        # own-message checks got forwarded, so a missed match meant echoing
        # the user's own message back at them. Now the default is to
        # forward NOTHING unless it's positively identified as theirs.
        counterparty_nick = str(result.get("counterpartyNick", "") or "").strip()

        my_uid     = str(_s(chat_id).settings.get("bybit_uid", "")).strip()
        _chat_msgs = _s(chat_id).seen_chat_msgs   # per-user dict: {order_id: set(msg_ids)}

        if order_id not in _chat_msgs:
            # Seed seen IDs — do not forward existing messages on startup
            _chat_msgs[order_id] = {str(m.get("id", "")) for m in messages}
            return

        already_seen = _chat_msgs[order_id]

        # Reverse: messages are newest-first — forward in chronological order
        for msg in reversed(messages):
            msg_id       = str(msg.get("id",              ""))
            msg_type     = int(msg.get("msgType",         0))
            content      = str(msg.get("message",        "")).strip()
            nick         = str(msg.get("nickName",   "Unknown"))
            user_id      = str(msg.get("userId",          ""))
            account_id   = str(msg.get("accountId",       ""))
            role         = str(msg.get("roleType",        ""))
            only_cust    = int(msg.get("onlyForCustomer", 0))

            if msg_id in already_seen:
                continue
            already_seen.add(msg_id)

            # ── Skip system/admin types ──
            if msg_type in (0, 5, 6):
                continue
            if role == "sys":
                continue
            if only_cust == 1:
                continue
            if not content:
                continue

            # ── Forward ONLY positively-identified counterparty messages ──
            # Allow-list, not deny-list: if we can't confirm the sender is
            # the order's counterparty, we stay silent rather than risk
            # echoing the user's own message back to them.
            if counterparty_nick:
                if nick != counterparty_nick:
                    logger.debug(
                        f"[ChatMonitor] ⏭ msg {msg_id} from '{nick}' is not the "
                        f"counterparty ('{counterparty_nick}') — skipping"
                    )
                    continue
            else:
                # Couldn't resolve the counterparty nick for this order —
                # fall back to the learned-own-nick deny check so the
                # feature still works, just less strictly.
                if _s(chat_id).my_nick and nick == _s(chat_id).my_nick:
                    logger.debug(f"[ChatMonitor] ⏭ Own msg {msg_id} (nick match)")
                    continue

            # ── This is a counterparty message — forward it ──
            logger.debug(f"[ChatMonitor] ✅ Forwarding msg {msg_id} from '{nick}' (userId={user_id} acctId={account_id})")
            type_label = {1: "💬", 2: "🖼 Image", 7: "📄 PDF", 8: "🎥 Video"}.get(msg_type, "💬")
            display_content = content if len(content) <= 300 else content[:297] + "..."

            text = (
                f"💬 <b>New Bybit Message</b>\n\n"
                f"🆔 Order: <code>{order_id}</code>\n"
                f"👤 From: <b>{nick}</b>\n"
                f"{type_label} _{display_content}_"
            )

            reply_kb = InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    "↩️ Reply",
                    callback_data=f"chatreply_{order_id}_{nick[:20]}"
                )
            ]])

            await bot.send_message(
                chat_id=chat_id,
                text=text,
                reply_markup=reply_kb,
                parse_mode="HTML"
            )
            logger.info(
                f"[ChatMonitor] ✅ Forwarded msg {msg_id} from '{nick}' "
                f"(acctId={account_id}) on order {order_id}"
            )

    except Exception as e:
        logger.error(f"[ChatMonitor] _poll_order_chat {order_id} error: {e}")


async def chat_monitor_loop(bot, chat_id: int):
    """Background loop — polls all active order chats every 8 seconds.

    Rate-limit fix: orders are polled SEQUENTIALLY with a 1.5 s gap between each,
    instead of all at once via asyncio.gather.  With up to ~5 active orders this
    keeps us comfortably below Bybit's 10 read-req/s per-UID limit even when the
    order monitor is also running in parallel.
    """
    # Note: chat_monitor_enabled is set to True by the toggle handler BEFORE
    # this task is created, so the UI reflects the change immediately.
    logger.info("💬 CHAT MONITOR STARTED")

    while _s(chat_id).chat_monitor_enabled:
        try:
            active_ids = _get_active_order_ids(chat_id)
            for oid in active_ids:
                # Stop mid-loop immediately if monitor was disabled
                if not _s(chat_id).chat_monitor_enabled:
                    break
                try:
                    await _poll_order_chat(bot, chat_id, oid)
                except Exception as e:
                    logger.error(f"[ChatMonitor] Poll error for order {oid}: {e}")
                # 1.5 s gap between each order poll — prevents burst spikes
                await asyncio.sleep(1.5)
        except Exception as e:
            logger.error(f"[ChatMonitor] Loop error: {e}")

        await asyncio.sleep(8)

    logger.info("💬 CHAT MONITOR STOPPED")


async def order_monitor_loop(bot, chat_id):
    """
    Per-user order monitor loop. chat_id == user_id in private Telegram chats.

    ISOLATION: Each user gets their own task, their own creds (via get_user_creds),
    their own sess object. No shared state with other users.
    """
    sess = _s(chat_id)
    sess.order_monitor_running = True
    logger.info(f"🔔 ORDER MONITOR STARTED for user {chat_id} (slot {_get_user_slot_str(chat_id)})")

    _ip_error_notified = False   # Track if we already warned this user about IP issue

    while sess.order_monitor_running:
        try:
            # ── Load THIS user's credentials using THEIR slot (not global) ──
            creds = get_user_creds(chat_id)

            # ── Guard: no API key saved for this user's slot ──
            if not is_admin(chat_id) and not creds.get("key"):
                sess.order_monitor_running = False
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        "❌ <b>Order Monitor stopped.</b>\n\n"
                        f"No Bybit API key found for Account {_get_user_slot_str(chat_id)}.\n"
                        "Go to 🔑 <b>Set APIs</b> and add your API key first."
                    ),
                    parse_mode="HTML"
                )
                break

            buy_res, sell_incoming_res, sell_paid_res = await asyncio.gather(
                asyncio.get_event_loop().run_in_executor(None, partial(get_pending_orders, creds=creds)),
                asyncio.get_event_loop().run_in_executor(None, partial(get_incoming_sell_orders, creds=creds)),
                asyncio.get_event_loop().run_in_executor(None, partial(get_sell_orders, creds=creds)),
            )

            # ── IP Whitelist error (10010) — stop polling, notify once ──
            for res, label in [
                (buy_res,          "pending orders"),
                (sell_incoming_res, "incoming sell orders"),
                (sell_paid_res,    "paid sell orders"),
            ]:
                rc  = res.get("retCode", res.get("ret_code", -1))
                msg = res.get("retMsg",  res.get("ret_msg", ""))
                if rc == 10010 or (rc != 0 and "IP" in str(msg).upper()):
                    if not _ip_error_notified:
                        _ip_error_notified = True
                        # If this user previously had Permanent IP access that's
                        # since expired or been rejected, the generic "add this
                        # IP" message is actively misleading — they may have
                        # already replaced Render's ranges with the Permanent
                        # IP on Bybit's side, so Render's IP genuinely isn't
                        # whitelisted for them anymore. Point them back to
                        # requesting approval instead of a whitelist step that
                        # doesn't reflect their actual setup.
                        _pip_status = db.permanent_ip_status(chat_id)["status"]
                        if _pip_status in ("expired", "rejected"):
                            await bot.send_message(
                                chat_id=chat_id,
                                text=(
                                    "🔒 <b>Permanent IP Access Required</b>\n\n"
                                    f"Your API key for Account {_get_user_slot_str(chat_id)} isn't reachable "
                                    "on Render's IP right now, and your Permanent IP access has "
                                    f"{'expired' if _pip_status == 'expired' else 'been declined'}.\n\n"
                                    "👉 Request approval for this Permanent IP from admin before continuing "
                                    "(see 🌍 Get My IP in the main menu).\n\n"
                                    "⚠️ Order monitor has been <b>paused</b> to prevent error spam."
                                ),
                                parse_mode="HTML"
                            )
                            sess.order_monitor_running = False
                            break
                        ip = await _get_current_ip()
                        await bot.send_message(
                            chat_id=chat_id,
                            text=(
                                "🚫 <b>Bybit IP Whitelist Error (10010)</b>\n\n"
                                f"Your API key for Account {_get_user_slot_str(chat_id)} "
                                "is not whitelisted for this server IP.\n\n"
                                f"👉 Add <code>{_esc(ip)}</code> to your Bybit API key's IP whitelist:\n"
                                "Bybit → Account → API Management → Edit Key → Bind IP\n\n"
                                "⚠️ Order monitor has been <b>paused</b> to prevent error spam.\n"
                                "Restart monitoring after whitelisting the IP."
                            ),
                            parse_mode="HTML"
                        )
                        sess.order_monitor_running = False
                    break
            if not sess.order_monitor_running:
                break

            _ip_error_notified = False   # Reset on successful poll

            def _items(res):
                rc = res.get("retCode", res.get("ret_code", -1))
                return res.get("result", {}).get("items", []) if rc == 0 else []

            buy_items       = _items(buy_res)
            sell_incoming   = _items(sell_incoming_res)
            sell_paid_items = _items(sell_paid_res)

            # Build list of (coroutine) for new orders — stored as coroutines NOT tasks
            # so we can run them sequentially and avoid bursting the Bybit rate limit
            # when multiple orders arrive in the same poll cycle.
            tasks = []
            for item in buy_items:
                oid = item.get("id")
                if oid and oid not in sess.seen_order_ids:
                    sess.seen_order_ids.add(oid)
                    tasks.append(_handle_buy_order(bot, chat_id, oid))

            for item in sell_incoming:
                oid = item.get("id")
                if oid and oid not in sess.seen_sell_ids:
                    sess.seen_sell_ids.add(oid)
                    tasks.append(_handle_sell_incoming(bot, chat_id, oid))

            for item in sell_paid_items:
                oid         = item.get("id")
                release_key = f"paid_{oid}"
                if oid and release_key not in sess.seen_sell_ids:
                    sess.seen_sell_ids.add(release_key)
                    tasks.append(_handle_sell_paid(bot, chat_id, oid))

            # Rate-limit fix: run each new-order handler one at a time with a short gap.
            # Each handler makes 2 API calls (get_order_detail + get_counterparty_info).
            # Running them all in parallel when 5 orders arrive = 10 simultaneous calls
            # which reliably triggers Bybit's 10 req/s limit (retCode 10006).
            for coro in tasks:
                if not sess.order_monitor_running:
                    break
                try:
                    await coro
                except Exception as e:
                    logger.error(f"[Orders] Task error for user {chat_id}: {e}")
                # 1.2 s stagger — allows up to ~8 new orders per 10 s cycle
                # before the next poll, well within the 10 req/s read limit.
                if tasks.index(coro) < len(tasks) - 1:
                    await asyncio.sleep(1.2)

        except asyncio.CancelledError:
            logger.info(f"[Orders] Monitor task cancelled for user {chat_id}")
            break
        except Exception as e:
            logger.error(f"[Orders] Loop error for user {chat_id}: {e}")

        # ── Check flagged orders for a seller cancel request ──
        # Per Bybit's official /v5/p2p/order/info docs, status 100/110 mean
        # "objectioning" / "waiting for the user to raise an objection" —
        # that's the APPEAL/DISPUTE flow, not a seller cancel request. That
        # was the actual bug this whole time: we were watching the wrong
        # field. Bybit provides a dedicated boolean for exactly this:
        #
        #   needBuyerExamineCancel: true → a seller cancel application is
        #   pending and the buyer (us) should show the Accept/Reject UI.
        #
        # We check this DIRECTLY on each order we're expecting a cancel
        # from — the same targeted get_order_detail() lookup used
        # everywhere else in the bot — rather than scanning a broad
        # status-filtered list.
        #
        # This only runs for orders the bot itself flagged (buyer-protection /
        # slow-release / name-match) and marked paid + warned the seller about.
        # If the seller never requests a cancel on a flagged order, nothing
        # happens — we just keep checking it each cycle until it resolves.
        expecting = list(_s(chat_id).expecting_cancel_ids)
        for oid in expecting:
            if oid in _s(chat_id).pending_cancel_reviews:
                continue   # already notified, waiting on the user's Accept/Reject
            try:
                od = await asyncio.get_event_loop().run_in_executor(
                    None, partial(get_order_detail, oid, creds=creds)
                )
                if od.get("retCode", -1) != 0:
                    logger.debug(f"[CancelPoll] Could not fetch order {oid} for {chat_id}: {od.get('retMsg')}")
                    continue
                result = od.get("result", {})
                status = str(result.get("status", ""))
                if result.get("needBuyerExamineCancel"):
                    asyncio.create_task(
                        _handle_seller_cancel_request(bot, chat_id, oid)
                    )
                elif status not in ("10", "20") and not result.get("needBuyerExamineCancel"):
                    # Order left the normal in-flight window (10=waiting buy pay,
                    # 20=waiting seller release) some other way — appeal, or it
                    # simply completed/cancelled without a cancel review ever
                    # being needed. Stop tracking it so we don't poll forever.
                    _s(chat_id).expecting_cancel_ids.discard(oid)
            except Exception as _ce:
                logger.debug(f"[CancelPoll] Error checking order {oid} for {chat_id}: {_ce}")

        await asyncio.sleep(10)

    sess.order_monitor_running = False
    logger.info(f"🔕 ORDER MONITOR STOPPED for user {chat_id}")


# ─────────────────────────────────────────
# 🚫 SELLER CANCEL REQUEST HANDLER
# ─────────────────────────────────────────

def _cancel_review_buttons(order_id: str) -> InlineKeyboardMarkup:
    """Inline buttons for seller cancel review: Accept or Reject."""
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✅ Accept Cancellation", callback_data=f"sc_accept_{order_id}"),
            InlineKeyboardButton("❌ Reject",              callback_data=f"sc_reject_{order_id}"),
        ]
    ])


def _cancel_reject_reason_buttons(order_id: str) -> InlineKeyboardMarkup:
    """Inline buttons for rejection reason selection."""
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(
            "💸 I have already made payment",
            callback_data=f"sc_reason_{order_id}_haveMadePayment"
        )],
        [InlineKeyboardButton(
            "💰 I have not received a full refund",
            callback_data=f"sc_reason_{order_id}_haveNotReceivedFullRefund"
        )],
        [InlineKeyboardButton(
            "📝 Other reason",
            callback_data=f"sc_reason_{order_id}_others"
        )],
    ])


async def _handle_seller_cancel_request(bot, chat_id: int, order_id: str):
    """
    Called when order_monitor_loop sees needBuyerExamineCancel=true on a
    flagged buy order (i.e. one the bot itself marked paid + warned the
    seller about).
    Fetches full order details, builds the notification with original flag reason
    (buyer protection slow-seller), then sends Accept / Reject buttons to the user.
    Per-user: uses chat_id for creds and session state.
    """
    sess = _s(chat_id)

    # Guard: only process once per order
    if order_id in sess.pending_cancel_reviews:
        return

    try:
        # Fetch full order detail for payment info
        det = await asyncio.get_event_loop().run_in_executor(
            None, partial(get_order_detail, order_id, creds=get_user_creds(chat_id))
        )
        if det.get("retCode", -1) != 0:
            logger.warning(f"[CancelReview] Could not fetch order {order_id}: {det.get('retMsg')}")
            return
        order_detail = det.get("result", {})

        # Fetch seller info for release time display
        seller_uid  = order_detail.get("targetUserId", "")
        seller_info = {}
        if seller_uid:
            si = await asyncio.get_event_loop().run_in_executor(
                None, partial(get_counterparty_info, str(seller_uid), order_id,
                              creds=get_user_creds(chat_id))
            )
            if si.get("retCode", -1) == 0:
                seller_info = si.get("result", {})

        # Build flag reason — reuse buyer protection data if available
        try:
            release_mins = float(seller_info.get("averageReleaseTime", "0") or 0)
        except (ValueError, TypeError):
            release_mins = 0.0

        thresh = sess.buyer_protection_mins if sess.buyer_protection_on else 0
        if sess.buyer_protection_on and release_mins >= thresh:
            flag_reason = (
                f"Seller avg release time: {release_mins:.0f} min "
                f"≥ your threshold: {thresh} min"
            )
        else:
            flag_reason = "Seller requested order cancellation"

        # Store in session so the button handler can retrieve it
        sess.pending_cancel_reviews[order_id] = {
            "order_detail": order_detail,
            "seller_info":  seller_info,
            "flag_reason":  flag_reason,
        }

        # Format the order details the same way as the original buy order message
        order_detail["_seller_release_mins"] = release_mins
        msg = format_order_message(order_detail, seller_info, uid=chat_id)

        quantity = order_detail.get("quantity", "—")
        amount   = order_detail.get("amount",   "—")
        currency = order_detail.get("currencyId", "—")

        await bot.send_message(
            chat_id=chat_id,
            text=(
                f"🚨 <b>Seller Cancel Request</b>\n\n"
                f"The seller has requested to cancel this buy order.\n\n"
                f"⚠️ <b>Reason flagged:</b> {_esc(flag_reason)}\n\n"
                f"{msg}\n\n"
                f"<b>What would you like to do?</b>\n"
                f"• <b>Accept</b> — allow the seller to cancel the order\n"
                f"• <b>Reject</b> — refuse the cancellation and choose a reason"
            ),
            reply_markup=_cancel_review_buttons(order_id),
            parse_mode="HTML"
        )
        logger.info(
            f"[CancelReview] Notified user {chat_id} about cancel request "
            f"for order {order_id} | reason: {flag_reason}"
        )

    except Exception as e:
        logger.error(f"[CancelReview] Error handling cancel request {order_id} for user {chat_id}: {e}")


async def _handle_cancel_review(bot, chat_id: int, order_id: str,
                                 examine_result: str, reject_reason_key: str = ""):
    """
    Execute the buyer's decision (PASS or REJECT) via Bybit API.
    Called from button_handler after the user taps Accept or a Reject reason.
    """
    sess = _s(chat_id)
    creds = get_user_creds(chat_id)

    # Map short key → full Bybit reason string
    reason_map = {
        "haveMadePayment":          "buyerRefuseOrderCancelReason_haveMadePayment",
        "haveNotReceivedFullRefund": "buyerRefuseOrderCancelReason_haveNotReceivedFullRefund",
        "others":                   "buyerRefuseOrderCancelReason_others",
    }
    full_reason = reason_map.get(reject_reason_key, "") if reject_reason_key else ""

    try:
        result = await asyncio.get_event_loop().run_in_executor(
            None, partial(
                review_seller_cancel,
                order_id,
                examine_result,
                full_reason,
                "",   # rejectProofs — not required for text reasons
                "",   # rejectRemark
                creds=creds,
            )
        )
        ret_code = result.get("retCode", -1)
        ret_msg  = result.get("retMsg", "")

        if ret_code == 0:
            # Clean up session
            sess.pending_cancel_reviews.pop(order_id, None)
            sess.expecting_cancel_ids.discard(order_id)
            if examine_result == "PASS":
                # Order will be cancelled — mark as finalized
                _set_order_final(order_id, "cancelled")
                sess.paid_order_ids.discard(order_id)
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"✅ <b>Cancellation Accepted</b>\n\n"
                        f"Order <code>{_esc(order_id)}</code> has been cancelled.\n"
                        f"The seller's cancellation request was approved."
                    ),
                    parse_mode="HTML"
                )
            else:
                # Readable label for the reason
                reason_labels = {
                    "haveMadePayment":           "I have already made payment",
                    "haveNotReceivedFullRefund":  "I have not received a full refund",
                    "others":                    "Other reason",
                }
                reason_label = reason_labels.get(reject_reason_key, reject_reason_key)
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"❌ <b>Cancellation Rejected</b>\n\n"
                        f"Order <code>{_esc(order_id)}</code> — the seller's cancellation "
                        f"request has been rejected.\n\n"
                        f"<b>Reason given:</b> {_esc(reason_label)}\n\n"
                        f"The order remains active. Bybit will handle the dispute."
                    ),
                    parse_mode="HTML"
                )
            logger.info(
                f"[CancelReview] {examine_result} for order {order_id} "
                f"user={chat_id} reason={full_reason!r} retCode=0"
            )
        else:
            await bot.send_message(
                chat_id=chat_id,
                text=(
                    f"❌ <b>Cancel Review Failed</b>\n\n"
                    f"Order: <code>{_esc(order_id)}</code>\n"
                    f"Error: <code>{_esc(ret_msg)}</code>\n\n"
                    f"Please try again or handle manually on Bybit."
                ),
                parse_mode="HTML"
            )
            logger.warning(
                f"[CancelReview] API error | order={order_id} user={chat_id} "
                f"examine={examine_result} retCode={ret_code} msg={ret_msg!r}"
            )
    except Exception as e:
        logger.error(f"[CancelReview] _handle_cancel_review error: {e}")
        await bot.send_message(
            chat_id=chat_id,
            text=(
                f"❌ <b>Error processing cancel review</b>\n"
                f"<code>{_esc(str(e)[:200])}</code>"
            ),
            parse_mode="HTML"
        )


def _track_buy_volume(uid: int, order_id: str, order_detail: dict):
    """Add this buy order's coin quantity (quantity/tokenId — NOT the fiat
    amount/currencyId) to the user's rolling 24h buy-volume analytics.
    Safe to call from every pay path — idempotent per order_id, so it will
    never double-count even if called more than once for the same order."""
    try:
        token = str(order_detail.get("tokenId", "")).upper().strip()
        qty   = order_detail.get("quantity", "0")
        if token and qty:
            _s(uid).record_buy_volume(order_id, token, qty)
    except Exception as _e:
        logger.debug(f"[BuyVolume] Failed to record order {order_id} for user {uid}: {_e}")


async def _handle_buy_order(bot, chat_id, order_id):
    try:
        det = await asyncio.get_event_loop().run_in_executor(None, partial(get_order_detail, order_id, creds=get_user_creds(chat_id)))
        if det.get("retCode", -1) != 0:
            return
        order_detail = det.get("result", {})
        seller_uid   = order_detail.get("targetUserId", "")

        # ── Fetch seller counterparty info (used for buyer-protection release-time check) ──
        # IMPORTANT: this call can fail transiently (rate limit, timeout). Previously a
        # failure here silently left seller_info={} for the rest of the function, which
        # made release_mins default to 0 and silently bypassed buyer protection entirely
        # — the order would get auto-paid with no warning even if the seller's real
        # release time was high. We now retry once and, if still unavailable, flag it
        # as unknown rather than silently treating it as "safe" (0 min).
        seller_info = {}
        seller_info_unknown = False
        if seller_uid:
            si = await asyncio.get_event_loop().run_in_executor(
                None, partial(get_counterparty_info, str(seller_uid), order_id, creds=get_user_creds(chat_id))
            )
            if si.get("retCode", -1) == 0:
                seller_info = si.get("result", {})
            else:
                logger.warning(
                    f"[BuyOrder] get_counterparty_info failed for order {order_id} "
                    f"user={chat_id} seller={seller_uid}: retCode={si.get('retCode')} "
                    f"msg={si.get('retMsg','')!r} — retrying once"
                )
                await asyncio.sleep(2)
                si_retry = await asyncio.get_event_loop().run_in_executor(
                    None, partial(get_counterparty_info, str(seller_uid), order_id, creds=get_user_creds(chat_id))
                )
                if si_retry.get("retCode", -1) == 0:
                    seller_info = si_retry.get("result", {})
                else:
                    seller_info_unknown = True
                    logger.warning(
                        f"[BuyOrder] get_counterparty_info retry also failed for order "
                        f"{order_id} user={chat_id}: retCode={si_retry.get('retCode')} "
                        f"msg={si_retry.get('retMsg','')!r} — release time unknown, "
                        f"treating as high-risk for buyer protection"
                    )

        # Populate payment name cache for this user so Type XXX is resolved to real names
        creds_for_map = get_user_creds(chat_id)
        if chat_id not in _payment_name_cache or not _payment_name_cache[chat_id]:
            fetched_map = await asyncio.get_event_loop().run_in_executor(
                None, partial(_fetch_user_payment_map, creds_for_map)
            )
            if fetched_map:
                _payment_name_cache[chat_id] = fetched_map

        msg = format_order_message(order_detail, seller_info, uid=chat_id)
        sent_msg = await bot.send_message(
            chat_id=chat_id,
            text=f"🛒 <b>BUY Order — Pay Seller</b>\n{msg}",
            reply_markup=order_buttons(order_id),
            parse_mode="HTML"
        )
        # Store message_id so auto-pay can remove buttons without a query object
        _s(chat_id).order_msg_ids[order_id] = sent_msg.message_id

        # ── Persist cumulative buy order count to DB ──
        try:
            db.count_order_once(chat_id, "total_buy_orders", order_id)
        except Exception as _stat_err:
            logger.debug(f"[Stats] Could not update buy count for {chat_id}: {_stat_err}")

        # ── Name Match check (Bybit auto-pay path) ──
        if _s(chat_id).name_match_enabled and (_s(chat_id).auto_pay_enabled or _s(chat_id).flw_pay_enabled or _s(chat_id).paga_pay_enabled):
            has_info, _, _ = _has_account_info(order_detail)
            if not has_info and order_id not in _s(chat_id).paid_order_ids:
                pay_term_nm = order_detail.get("confirmedPayTerm", {}) or {}
                if not pay_term_nm:
                    terms_nm    = order_detail.get("paymentTermList", [])
                    pay_term_nm = terms_nm[0] if terms_nm else {}
                pt  = str(pay_term_nm.get("paymentType", ""))
                pid = str(pay_term_nm.get("id", ""))
                if pt and pid:
                    await asyncio.get_event_loop().run_in_executor(
                        None, partial(mark_order_paid, order_id, pt, pid,
                                      creds=get_user_creds(chat_id))
                    )
                    _s(chat_id).paid_order_ids.add(order_id)
                    _track_buy_volume(chat_id, order_id, order_detail)
                    await _update_order_message_final(bot, chat_id, order_id, "Warning Sent", "warned")
                await asyncio.get_event_loop().run_in_executor(
                    None, partial(send_chat_message, order_id, NO_ACCOUNT_WARN_MSG,
                                  creds=get_user_creds(chat_id))
                )
                _s(chat_id).expecting_cancel_ids.add(order_id)
                await bot.send_message(chat_id=chat_id,
                    text=(
                        f"🔍 <b>Name Match — Missing Info</b>\n\n"
                        f"Order <code>{order_id}</code>\nNo account details found.\n"
                        f"Marked paid + seller asked to cancel."
                    ),
                    parse_mode="HTML")
                return

        # ── compute seller release time once (shared by all pay paths) ──
        try:
            seller_release = float(seller_info.get("averageReleaseTime", "0") or 0)
        except (ValueError, TypeError):
            seller_release = 0
        order_detail["_seller_release_mins"]    = seller_release
        order_detail["_seller_release_unknown"] = seller_info_unknown

        if _s(chat_id).paga_pay_enabled and order_id not in _s(chat_id).paid_order_ids:
            await asyncio.sleep(5)
            # ── Enqueue instead of calling directly ──
            # This ensures orders are paid one at a time, preventing
            # Paga rate-limit failures when multiple orders arrive at once.
            pos = _enqueue_paga_order(bot, chat_id, order_id, order_detail)
            if pos > 1:
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"🟡 <b>Paga Queue</b> — Order <code>{order_id}</code> added\n"
                        f"📋 Position: <code>{_esc(str(pos))}</code> in queue\n"
                        f"Will be processed after the current order completes."
                    ),
                    parse_mode="HTML"
                )

        elif _s(chat_id).flw_pay_enabled and order_id not in _s(chat_id).paid_order_ids:
            await asyncio.sleep(5)
            await _flw_autopay(bot, chat_id, order_id, order_detail)

        elif _s(chat_id).auto_pay_enabled and order_id not in _s(chat_id).paid_order_ids:
            try:
                release_mins = float(seller_info.get("averageReleaseTime", "0") or 0)
            except (ValueError, TypeError):
                release_mins = 0

            # ── Buyer Protection check BEFORE marking paid ──
            # If we couldn't confirm the seller's release time (API fetch failed
            # twice), fail safe: treat it as if it's above your threshold so the
            # order gets the warning + review flow instead of silently auto-paying
            # with zero visibility into the actual release time.
            bp_triggered = _s(chat_id).buyer_protection_on and (
                seller_info_unknown or release_mins >= _s(chat_id).buyer_protection_mins
            )
            if bp_triggered:
                pay_term_bp = order_detail.get("confirmedPayTerm", {}) or {}
                if not pay_term_bp:
                    terms_bp    = order_detail.get("paymentTermList", [])
                    pay_term_bp = terms_bp[0] if terms_bp else {}
                pt_bp  = str(pay_term_bp.get("paymentType", ""))
                pid_bp = str(pay_term_bp.get("id", ""))
                if pt_bp and pid_bp and order_id not in _s(chat_id).paid_order_ids:
                    pr_bp = await asyncio.get_event_loop().run_in_executor(
                        None, partial(mark_order_paid, order_id, pt_bp, pid_bp,
                                      creds=get_user_creds(chat_id))
                    )
                    if pr_bp.get("retCode", -1) == 0:
                        _s(chat_id).paid_order_ids.add(order_id)
                        _track_buy_volume(chat_id, order_id, order_detail)
                        # Use the "warned" badge, not "completed" — this order was
                        # flagged by buyer protection, it wasn't a plain successful
                        # auto-pay. The badge should make that visible at a glance.
                        await _update_order_message_final(bot, chat_id, order_id, "Warning Sent", "warned")
                await asyncio.get_event_loop().run_in_executor(
                    None, partial(send_chat_message, order_id, SELLER_WARN_MSG,
                                  creds=get_user_creds(chat_id))
                )
                _s(chat_id).expecting_cancel_ids.add(order_id)
                bp_reason = (
                    "Buyer Protection: seller release time unknown (fetch failed) — flagged as high-risk"
                    if seller_info_unknown else
                    f"Buyer Protection: seller release {release_mins:.0f} min ≥ {_s(chat_id).buyer_protection_mins} min"
                )
                _s(chat_id).unpaid_log.append({
                    "order_id":   order_id,
                    "account_no": str(pay_term_bp.get("accountNo","—")),
                    "bank":       get_payment_name(str(pay_term_bp.get("paymentType",""))),
                    "amount":     float(order_detail.get("amount","0")),
                    "reason":     bp_reason,
                    "timestamp":  datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                })
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"🛡 <b>Buyer Protection</b> — Order <code>{_esc(order_id)}</code>\n\n"
                        + (
                            "Seller release time: <code>unknown</code> (info fetch failed twice — flagged as high-risk)\n"
                            if seller_info_unknown else
                            f"Seller release: <code>{release_mins:.0f} min</code> ≥ <code>{_s(chat_id).buyer_protection_mins} min</code>\n"
                        )
                        + "✅ Marked paid on Bybit + warning sent to seller."
                    ),
                    parse_mode="HTML"
                )
            else:
                # ── Normal auto-pay path ──
                await asyncio.sleep(5)   # brief delay before marking

                # Re-fetch order to confirm it is still unpaid
                recheck = await asyncio.get_event_loop().run_in_executor(
                    None, partial(get_order_detail, order_id, creds=get_user_creds(chat_id))
                )
                if recheck.get("retCode", -1) != 0:
                    logger.warning(f"[AutoPay] Could not re-fetch order {order_id} — skipping")
                    return
                recheck_detail = recheck.get("result", {})
                # Bybit order status: 10=pending, 20=paid, 30=done, 40=cancelled
                if str(recheck_detail.get("status","")) not in ("10",):
                    logger.info(f"[AutoPay] Order {order_id} already processed (status={recheck_detail.get('status')}) — skipping")
                    return
                if order_id in _s(chat_id).paid_order_ids:
                    return   # already handled by a parallel path

                pay_term = recheck_detail.get("confirmedPayTerm", {}) or {}
                if not pay_term:
                    terms    = recheck_detail.get("paymentTermList", [])
                    pay_term = terms[0] if terms else {}

                payment_type = str(pay_term.get("paymentType", ""))
                payment_id   = str(pay_term.get("id", ""))

                if payment_type and payment_id:
                    pr = await asyncio.get_event_loop().run_in_executor(
                        None, partial(mark_order_paid, order_id, payment_type, payment_id,
                                      creds=get_user_creds(chat_id))
                    )
                    if pr.get("retCode", -1) == 0:
                        _s(chat_id).paid_order_ids.add(order_id)
                        _track_buy_volume(chat_id, order_id, order_detail)
                        await _remove_order_buttons(bot, chat_id, order_id)
                        await bot.send_message(
                            chat_id=chat_id,
                            text=f"💳 <b>Auto-Pay ✅</b> Order <code>{_esc(order_id)}</code> marked paid.",
                            parse_mode="HTML"
                        )
                    else:
                        await bot.send_message(
                            chat_id=chat_id,
                            text=(
                                f"❌ <b>Auto-Pay failed</b> — Order <code>{_esc(order_id)}</code>\n"
                                f"<code>{_esc(pr.get('retMsg',''))}</code>"
                            ),
                            parse_mode="HTML"
                        )
    except Exception as e:
        logger.error(f"[BUY] _handle_buy_order {order_id} error: {e}")


# ─────────────────────────────────────────
# 🤖 AD PRICE BOT ORDER ENGINE — Auto Pay + Send Message (1-minute safe mode)
# ─────────────────────────────────────────
# One light task per user, started by either of the two Ad Price Bot
# buttons. Every AD_ORDER_ENGINE_SECONDS it makes ONE request (pending BUY
# orders) and only touches Bybit again when a genuinely new order shows up,
# so a user's API key stays well inside Bybit's rate limits. Never runs
# alongside the main-menu Order Monitor / Auto-Pay (the toggles enforce it).
def _ad_done_ids(sess) -> list:
    lst = sess.settings.get("ad_order_done")
    if not isinstance(lst, list):
        lst = []
        sess.settings["ad_order_done"] = lst
    return lst


def _ad_mark_done(uid: int, order_id: str):
    """Remember an order was already shown / messaged. Persisted with the
    user's settings so a redeploy or Auto Resume never re-sends the message
    or re-notifies for an order that's still sitting unpaid."""
    sess = _s(uid)
    lst = _ad_done_ids(sess)
    if order_id not in lst:
        lst.append(order_id)
        del lst[:-100]
        try:
            _save_settings(uid)
        except Exception as e:
            logger.debug(f"[AdOrders] could not persist done ids for {uid}: {e}")


async def _handle_ad_buy_order(bot, chat_id, order_id, show: bool, pay: bool, send_msg: bool):
    """Handle one pending BUY order for the Ad Price Bot engine.
      show      — first time we see it: notify the user + count it in the DB
      pay       — Ad Auto Pay is on: mark it paid on Bybit
      send_msg  — Send Message is on: send the saved NGN/USD message (chosen by
                  the order's own currencyId from the order-detail call)
    Returns nothing; failures are logged and retried on the next cycle only
    where retrying is safe (detail fetch / rate limit)."""
    sess = _s(chat_id)
    loop = asyncio.get_event_loop()
    creds = get_user_creds(chat_id)

    det = await loop.run_in_executor(None, partial(get_order_detail, order_id, creds=creds))
    if det.get("retCode", -1) != 0:
        logger.warning(f"[AdOrders] user={chat_id} order {order_id} detail failed: "
                       f"{det.get('retCode')} {det.get('retMsg','')!r} — will retry next cycle")
        return
    od = det.get("result", {}) or {}
    # 10 = waiting for the buyer (us) to pay. Anything else was already
    # handled (paid by the user manually, cancelled, etc.) — nothing to do.
    if str(od.get("status", "")) != "10":
        _ad_mark_done(chat_id, order_id)
        return

    # ── 1. Send the order to the user + persist the buy count to the DB ──
    if show:
        try:
            body = format_order_message(od, {}, uid=chat_id)
        except Exception as _fe:
            logger.debug(f"[AdOrders] format_order_message failed for {order_id}: {_fe}")
            body = f"\nOrder: <code>{_esc(order_id)}</code>"
        sent_msg = await bot.send_message(
            chat_id=chat_id,
            text=f"🛒 <b>BUY Order — Ad Price Bot</b>\n{body}",
            reply_markup=order_buttons(order_id),
            parse_mode="HTML",
        )
        sess.order_msg_ids[order_id] = sent_msg.message_id
        try:
            db.count_order_once(chat_id, "total_buy_orders", order_id)
        except Exception as _stat_err:
            logger.debug(f"[Stats] Could not update buy count for {chat_id}: {_stat_err}")
        _ad_mark_done(chat_id, order_id)

    # ── 2. Auto Pay (mark paid) ──
    paid_now = False
    if pay and order_id not in sess.paid_order_ids:
        pay_term = od.get("confirmedPayTerm", {}) or {}
        if not pay_term:
            terms = od.get("paymentTermList", []) or []
            pay_term = terms[0] if terms else {}
        ptype = str(pay_term.get("paymentType", ""))
        pid   = str(pay_term.get("id", ""))
        fails = sess.ad_pay_fail
        if not (ptype and pid):
            fails[order_id] = 3
            await _safe_send(bot, chat_id=chat_id,
                text=(f"⚠️ <b>Ad Auto Pay</b> — Order <code>{_esc(order_id)}</code>\n"
                      "No payment method found on this order. Please mark it paid manually."),
                parse_mode="HTML")
        else:
            pr = await loop.run_in_executor(
                None, partial(mark_order_paid, order_id, ptype, pid, creds=creds))
            rc = pr.get("retCode", -1)
            if rc == 0:
                sess.paid_order_ids.add(order_id)
                _track_buy_volume(chat_id, order_id, od)
                paid_now = True
                await _remove_order_buttons(bot, chat_id, order_id)
                await _safe_send(bot, chat_id=chat_id,
                    text=f"💳 <b>Ad Auto Pay ✅</b> Order <code>{_esc(order_id)}</code> marked paid.",
                    parse_mode="HTML")
            elif rc == 10006:
                # Rate limit — safe to retry on the next 1-minute cycle.
                fails[order_id] = fails.get(order_id, 0) + 1
                logger.warning(f"[AdOrders] user={chat_id} pay {order_id} rate-limited "
                               f"(attempt {fails[order_id]}/3)")
                if fails[order_id] >= 3:
                    await _safe_send(bot, chat_id=chat_id,
                        text=(f"❌ <b>Ad Auto Pay failed</b> — Order <code>{_esc(order_id)}</code>\n"
                              "Bybit rate limit hit 3 times. Please mark it paid manually."),
                        parse_mode="HTML")
            else:
                fails[order_id] = 3   # not retryable — tell the user once
                await _safe_send(bot, chat_id=chat_id,
                    text=(f"❌ <b>Ad Auto Pay failed</b> — Order <code>{_esc(order_id)}</code>\n"
                          f"<code>{_esc(str(pr.get('retMsg',''))[:200])}</code>"),
                    parse_mode="HTML")

    # ── 3. Send Message — to the seller, once per new order ──
    send_text = ""
    if show and send_msg:
        _ord_cur = str(od.get("currencyId", "")).upper().strip()
        send_text = _ad_msg_text(sess, _ord_cur)
        if not send_text:
            logger.info(f"[AdOrders] user={chat_id} order {order_id} currency={_ord_cur or '?'} "
                        f"— no message saved for it, nothing sent")
    if send_text:
        try:
            mr = await loop.run_in_executor(
                None, partial(send_chat_message, order_id, send_text, creds=creds))
            if mr.get("retCode", -1) == 0:
                logger.info(f"[AdOrders] user={chat_id} message sent on order {order_id}")
            else:
                logger.warning(f"[AdOrders] user={chat_id} message on {order_id} failed: "
                               f"{mr.get('retCode')} {mr.get('retMsg','')!r}")
                await _safe_send(bot, chat_id=chat_id,
                    text=(f"⚠️ <b>Send Message</b> — couldn't message the seller on order "
                          f"<code>{_esc(order_id)}</code>\n<code>{_esc(str(mr.get('retMsg',''))[:160])}</code>"),
                    parse_mode="HTML")
        except Exception as _me:
            logger.warning(f"[AdOrders] user={chat_id} message on {order_id} raised: {_me}")


async def ad_order_loop(bot, chat_id):
    """Per-user 1-minute order engine for the Ad Price Bot (see block comment
    above). Runs while either Ad Auto Pay or Send Message is on."""
    sess = _s(chat_id)
    sess.ad_order_running = True
    logger.info(f"🤖 AD ORDER ENGINE STARTED for user {chat_id}")
    _ip_notified = False
    try:
        while sess.ad_order_running and _ad_engines_on(sess):
            try:
                creds = get_user_creds(chat_id)
                if not is_admin(chat_id) and not creds.get("key"):
                    sess.ad_autopay_enabled = False
                    sess.ad_sendmsg_enabled = False
                    _maybe_snapshot_resume_state(chat_id)
                    await _safe_send(bot, chat_id=chat_id,
                        text=("❌ <b>Ad Price Bot Auto Pay / Send Message stopped.</b>\n\n"
                              f"No Bybit API key found for Account {_get_user_slot_str(chat_id)}. "
                              "Go to 🔑 <b>Set APIs</b> and add your API key first."),
                        parse_mode="HTML")
                    break

                res = await asyncio.get_event_loop().run_in_executor(
                    None, partial(get_pending_orders, creds=creds))
                rc  = res.get("retCode", res.get("ret_code", -1))
                msg = res.get("retMsg", res.get("ret_msg", ""))
                if rc == 10010 or (rc != 0 and "IP" in str(msg).upper()):
                    if not _ip_notified:
                        _ip_notified = True
                        ip = await _get_current_ip()
                        await _safe_send(bot, chat_id=chat_id,
                            text=("🚫 <b>Bybit IP Whitelist Error (10010)</b>\n\n"
                                  f"Ad Price Bot Auto Pay / Send Message can't reach your account.\n"
                                  f"👉 Add <code>{_esc(ip)}</code> to your Bybit API key's IP whitelist, "
                                  "then switch them on again."),
                            parse_mode="HTML")
                    sess.ad_autopay_enabled = False
                    sess.ad_sendmsg_enabled = False
                    _maybe_snapshot_resume_state(chat_id)
                    break
                if rc == 0:
                    _ip_notified = False
                    items = (res.get("result", {}) or {}).get("items", []) or []
                    done  = set(_ad_done_ids(sess))
                    todo  = []
                    for item in items:
                        oid = item.get("id")
                        if not oid:
                            continue
                        is_new   = oid not in done
                        need_pay = (sess.ad_autopay_enabled
                                    and oid not in sess.paid_order_ids
                                    and sess.ad_pay_fail.get(oid, 0) < 3)
                        if is_new or need_pay:
                            todo.append((oid, is_new, need_pay))
                    for n, (oid, is_new, need_pay) in enumerate(todo):
                        if not (sess.ad_order_running and _ad_engines_on(sess)):
                            break
                        try:
                            await _handle_ad_buy_order(
                                bot, chat_id, oid,
                                show=is_new,
                                pay=bool(need_pay and sess.ad_autopay_enabled),
                                send_msg=bool(sess.ad_sendmsg_enabled),
                            )
                        except asyncio.CancelledError:
                            raise
                        except Exception as e:
                            logger.error(f"[AdOrders] user={chat_id} order {oid} error: {e}")
                        if n < len(todo) - 1:
                            await asyncio.sleep(1.5)   # spread bursts, stay under the rate limit
                else:
                    logger.warning(f"[AdOrders] user={chat_id} pending-orders poll failed: {rc} {msg!r}")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"[AdOrders] Loop error for user {chat_id}: {e}")

            for _ in range(AD_ORDER_ENGINE_SECONDS):
                if not (sess.ad_order_running and _ad_engines_on(sess)):
                    break
                await asyncio.sleep(1)
    except asyncio.CancelledError:
        logger.info(f"[AdOrders] engine task cancelled for user {chat_id}")
    finally:
        sess.ad_order_running = False
        logger.info(f"🤖 AD ORDER ENGINE STOPPED for user {chat_id}")


def _ensure_ad_order_engine(bot, uid: int):
    """Start the shared engine task if either toggle is on and it isn't running."""
    sess = _s(uid)
    if not _ad_engines_on(sess):
        return
    if sess.ad_order_task and not sess.ad_order_task.done():
        return
    sess.ad_order_running = True
    sess.ad_order_task = asyncio.create_task(ad_order_loop(bot, uid))


def _stop_ad_order_engine_if_idle(uid: int):
    """Cancel the shared engine task once BOTH toggles are off."""
    sess = _s(uid)
    if _ad_engines_on(sess):
        return
    sess.ad_order_running = False
    if sess.ad_order_task and not sess.ad_order_task.done():
        sess.ad_order_task.cancel()
    sess.ad_order_task = None


# ─────────────────────────────────────────
# 📈 CHECK SELL PRICE — USDT market scan (side 1), runs in the background
# ─────────────────────────────────────────
# Pulls ranks 1-300 of the live USDT market (3 requests of 100), keeps only
# merchants with a high 30-day completed-order count, groups them by the
# price they are advertising right now, and sends back the top 10 price
# levels from highest downward — with how many strong merchants sit on each
# and their 30-day order counts. Runs as its own task so the menu stays
# responsive; the result arrives as a new message when it's ready.
SELL_SCAN_MIN_30D_ORDERS = int(os.getenv("SELL_PRICE_MIN_30D_ORDERS", "500") or 500)
SELL_SCAN_TOP_LEVELS     = 10
SELL_SCAN_COOLDOWN_SECS  = 45
_sell_scan_state: dict   = {}   # uid -> {"running": bool, "last": epoch_secs}


def _sell_scan_bucket(price: Decimal, currency: str) -> Decimal:
    """Group ads onto a price level. NGN rates are quoted in whole naira
    (1450, 1380…), so ads within the same naira share a level; other
    currencies group to 3 decimals."""
    if currency.upper() == "NGN":
        return price.quantize(Decimal("1"), rounding=ROUND_FLOOR)
    return price.quantize(Decimal("0.001"), rounding=ROUND_FLOOR)


def _sell_scan_fmt_price(p: Decimal, currency: str) -> str:
    return f"{p:,.0f}" if currency.upper() == "NGN" else f"{p:.3f}"


def _sell_scan_analyse(items: list, currency: str, min_orders: int) -> dict:
    """Pure calculation (no I/O) so it can be checked on its own."""
    prices = []
    for it in items:
        try:
            prices.append(Decimal(str(it.get("price", ""))))
        except Exception:
            continue
    prices = [p for p in prices if p > 0]
    median = sorted(prices)[len(prices) // 2] if prices else None

    from collections import Counter
    price_counts = Counter(_sell_scan_bucket(p, currency) for p in prices)

    levels: dict = {}          # bucket -> {merchant_key: orders}
    qualifying_merchants = set()
    for it in items:
        try:
            p = Decimal(str(it.get("price", "")))
        except Exception:
            continue
        # Sanity filter: a decoy/typo price far from the market is never a
        # real "top rate" — ignore anything >15% away from the median.
        if median and (p <= 0 or abs(p - median) / median > Decimal("0.15")):
            continue
        try:
            orders = int(float(str(it.get("recentOrderNum", 0) or 0)))
        except (ValueError, TypeError):
            orders = 0
        if orders < min_orders:
            continue
        mkey = str(it.get("userId") or it.get("nickName") or it.get("id") or "")
        if not mkey:
            continue
        qualifying_merchants.add(mkey)
        bucket = _sell_scan_bucket(p, currency)
        lvl = levels.setdefault(bucket, {})
        lvl[mkey] = max(lvl.get(mkey, 0), orders)

    rows = []
    for bucket, merchants in levels.items():
        counts = list(merchants.values())
        rows.append({
            "price":     bucket,
            "merchants": len(counts),
            "avg":       sum(counts) / len(counts),
            "min":       min(counts),
            "max":       max(counts),
            "total":     sum(counts),
            "ads":       price_counts.get(bucket, 0),
        })
    rows.sort(key=lambda r: r["price"], reverse=True)       # highest price first
    most_common = price_counts.most_common(1)[0] if price_counts else None
    best_volume = max(rows, key=lambda r: r["total"]) if rows else None
    return {
        "rows": rows[:SELL_SCAN_TOP_LEVELS],
        "levels_total": len(rows),
        "ads_scanned": len(items),
        "qualifying_merchants": len(qualifying_merchants),
        "most_common": most_common,
        "best_volume": best_volume,
    }


async def _run_sell_price_scan(bot, chat_id: int, currency: str):
    st = _sell_scan_state.setdefault(chat_id, {"running": False, "last": 0})
    loop = asyncio.get_event_loop()
    try:
        creds = get_user_creds(chat_id, slot=_get_user_slot(chat_id))
        items: list = []
        err = ""
        for page in range(1, 4):                      # ranks 1-300, 100 per page
            resp = await loop.run_in_executor(
                None, partial(get_market_ads, "USDT", currency, "1", page, 100, creds))
            rc = resp.get("retCode", -1) if isinstance(resp, dict) else -1
            if rc != 0:
                err = str((resp or {}).get("retMsg") or (resp or {}).get("error") or f"retCode {rc}")
                logger.warning(f"[SellScan] user={chat_id} page {page} failed: {rc} {err!r}")
                break
            page_items = (resp.get("result") or {}).get("items", []) or []
            items.extend(page_items)
            if len(page_items) < 100:
                break
            await asyncio.sleep(0.5)                  # gentle on the rate limit

        kb = InlineKeyboardMarkup(back_section("section_orders"))
        if not items:
            await _safe_send(bot, chat_id=chat_id, reply_markup=kb, parse_mode="HTML",
                text=("❌ <b>Check Sell Price failed</b>\n\n"
                      f"<code>{_esc(err or 'No ads returned')}</code>\n\nPlease try again in a minute."))
            return

        res = await loop.run_in_executor(
            None, partial(_sell_scan_analyse, items, currency, SELL_SCAN_MIN_30D_ORDERS))
        sym = "₦" if currency.upper() == "NGN" else ""
        lines = [
            f"📈 <b>USDT/{_esc(currency)} — Top Sell Prices (side 1)</b>",
            f"Scanned <code>{res['ads_scanned']}</code> ads · "
            f"<code>{res['qualifying_merchants']}</code> merchants with "
            f"≥ <code>{SELL_SCAN_MIN_30D_ORDERS:,}</code> completed orders (30 days)",
            "",
        ]
        if not res["rows"]:
            lines.append("No merchant met the 30-day order threshold in ranks 1-300.")
        else:
            medals = ["1️⃣", "2️⃣", "3️⃣", "4️⃣", "5️⃣", "6️⃣", "7️⃣", "8️⃣", "9️⃣", "🔟"]
            for i, r in enumerate(res["rows"]):
                lines.append(
                    f"{medals[i]} <b>{sym}{_sell_scan_fmt_price(r['price'], currency)}</b> — "
                    f"{r['merchants']} merchant{'s' if r['merchants'] != 1 else ''} · "
                    f"avg <code>{r['avg']:,.0f}</code> orders "
                    f"(min <code>{r['min']:,}</code> · max <code>{r['max']:,}</code>)"
                )
            lines.append("")
            if res["levels_total"] > len(res["rows"]):
                lines.append(f"<i>Showing top {len(res['rows'])} of {res['levels_total']} price levels.</i>")
        if res["most_common"]:
            mc_p, mc_n = res["most_common"]
            lines.append(f"📊 Most common price: <b>{sym}{_sell_scan_fmt_price(mc_p, currency)}</b> ({mc_n} ads)")
        if res["best_volume"]:
            bv = res["best_volume"]
            lines.append(f"🏆 Strongest price (most 30-day orders combined): "
                         f"<b>{sym}{_sell_scan_fmt_price(bv['price'], currency)}</b> "
                         f"({bv['total']:,} orders across {bv['merchants']} merchant"
                         f"{'s' if bv['merchants'] != 1 else ''})")
        if err:
            lines.append(f"\n⚠️ <i>Partial result — a later page failed: {_esc(err[:100])}</i>")
        await _safe_send(bot, chat_id=chat_id, text="\n".join(lines),
                         reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        logger.error(f"[SellScan] user={chat_id} scan error: {e}")
        await _safe_send(bot, chat_id=chat_id, parse_mode="HTML",
            text="❌ <b>Check Sell Price failed</b> — something went wrong. Please try again.")
    finally:
        st["running"] = False
        st["last"] = datetime.now().timestamp()


async def _handle_sell_incoming(bot, chat_id, order_id):
    try:
        det = await asyncio.get_event_loop().run_in_executor(None, partial(get_order_detail, order_id, creds=get_user_creds(chat_id)))
        if det.get("retCode", -1) != 0:
            return
        order_detail = det.get("result", {})
        buyer_uid    = order_detail.get("targetUserId", "")

        buyer_info = {}
        if buyer_uid:
            bi = await asyncio.get_event_loop().run_in_executor(
                None, partial(get_counterparty_info, str(buyer_uid), order_id, creds=get_user_creds(chat_id))
            )
            if bi.get("retCode", -1) == 0:
                buyer_info = bi.get("result", {})

        msg = format_sell_order_message(order_detail, buyer_info, uid=chat_id)
        await bot.send_message(
            chat_id=chat_id,
            text=f"💰 <b>SELL Order — Awaiting Buyer Payment</b>\n{msg}",
            parse_mode="HTML"
        )

        # ── 🚨 Fraud Check (SELL orders only) ──
        # Try every possible field Bybit may use for buyer name
        buyer_name = (
            order_detail.get("buyerRealName", "").strip()
            or order_detail.get("targetRealName", "").strip()
            or buyer_info.get("realName", "").strip()
            or buyer_info.get("nickName", "").strip()
            or ""
        )

        # Always show verification status so you know it ran
        scammer_count = get_scammer_count()
        if not buyer_name:
            await bot.send_message(
                chat_id=chat_id,
                text=(
                    f"🔍 <b>Fraud Check — Order <code>{order_id}</code></b>\n\n"
                    f"⚠️ Buyer name not available yet at this stage.\n"
                    f"Name will be checked again when buyer pays (status 20).\n"
                    f"_(Database: {scammer_count} names loaded)_"
                ),
                parse_mode="HTML"
            )
        else:
            await bot.send_message(
                chat_id=chat_id,
                text=f"🔍 <b>Verifying buyer name...</b>\n👤 <code>{buyer_name}</code>",
                parse_mode="HTML"
            )
            fraud = await asyncio.get_event_loop().run_in_executor(
                None, check_buyer_name, buyer_name
            )
            if fraud["flagged"]:
                match_label = {
                    "exact":   "🔴 Exact match",
                    "partial": "🟠 Partial match",
                    "fuzzy":   "🟡 Similar name",
                }.get(fraud["match_type"], "⚠️ Match")
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"🚨 <b>FRAUD WARNING — Order <code>{order_id}</code></b>\n\n"
                        f"👤 Buyer: <b>{buyer_name}</b>\n"
                        f"{match_label}: <code>{fraud['matched_name']}</code>\n"
                        f"Similarity: <code>{fraud['similarity']:.0%}</code>\n\n"
                        f"⛔ <b>Do NOT accept payment from this buyer.</b>\n"
                        f"Fraudulent / chargeback records found.\n\n"
                        f"👉 Request order cancellation immediately."
                    ),
                    parse_mode="HTML"
                )
                logger.warning(
                    f"[FraudCheck] 🚨 FLAGGED {order_id} | buyer='{buyer_name}' "
                    f"matched='{fraud['matched_name']}' type={fraud['match_type']}"
                )
            else:
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"✅ <b>Buyer Verified — Not in fraud list</b>\n\n"
                        f"👤 <code>{buyer_name}</code>\n"
                        f"_(Checked against {scammer_count} names)_"
                    ),
                    parse_mode="HTML"
                )
                logger.info(f"[FraudCheck] ✅ Clean: '{buyer_name}' on order {order_id}")

        # ── Custom sell message ──
        if _s(chat_id).sell_msg_enabled and _s(chat_id).sell_custom_msg:
            for i in range(_s(chat_id).sell_msg_count):
                await asyncio.get_event_loop().run_in_executor(
                    None, partial(send_chat_message, order_id, _s(chat_id).sell_custom_msg,
                                  creds=get_user_creds(chat_id))
                )
                if i < _s(chat_id).sell_msg_count - 1:
                    await asyncio.sleep(1)
    except Exception as e:
        logger.error(f"[SELL incoming] {order_id} error: {e}")


async def _handle_sell_paid(bot, chat_id, order_id):
    try:
        det = await asyncio.get_event_loop().run_in_executor(None, partial(get_order_detail, order_id, creds=get_user_creds(chat_id)))
        if det.get("retCode", -1) != 0:
            return
        order_detail = det.get("result", {})
        buyer_uid    = order_detail.get("targetUserId", "")

        buyer_info = {}
        if buyer_uid:
            bi = await asyncio.get_event_loop().run_in_executor(
                None, partial(get_counterparty_info, str(buyer_uid), order_id, creds=get_user_creds(chat_id))
            )
            if bi.get("retCode", -1) == 0:
                buyer_info = bi.get("result", {})

        msg = format_sell_order_message(order_detail, buyer_info, uid=chat_id)
        await bot.send_message(
            chat_id=chat_id,
            text=f"✅ <b>SELL Order — Buyer Has Paid! Release Coin Now</b>\n{msg}",
            reply_markup=sell_order_buttons(order_id),
            parse_mode="HTML"
        )

        # ── Persist cumulative sell order count to DB ──
        try:
            db.count_order_once(chat_id, "total_sell_orders", order_id)
        except Exception as _stat_err:
            logger.debug(f"[Stats] Could not update sell count for {chat_id}: {_stat_err}")

        # ── 🚨 Fraud Check at paid stage (buyer name most reliable here) ──
        buyer_name = (
            order_detail.get("buyerRealName", "").strip()
            or order_detail.get("targetRealName", "").strip()
            or buyer_info.get("realName", "").strip()
            or ""
        )
        if buyer_name:
            scammer_count = get_scammer_count()
            await bot.send_message(
                chat_id=chat_id,
                text=f"🔍 <b>Verifying buyer name before release...</b>\n👤 <code>{buyer_name}</code>",
                parse_mode="HTML"
            )
            fraud = await asyncio.get_event_loop().run_in_executor(
                None, check_buyer_name, buyer_name
            )
            if fraud["flagged"]:
                match_label = {
                    "exact":   "🔴 Exact match",
                    "partial": "🟠 Partial match",
                    "fuzzy":   "🟡 Similar name",
                }.get(fraud["match_type"], "⚠️ Match")
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"🚨 <b>FRAUD WARNING — DO NOT RELEASE</b>\n\n"
                        f"Order: <code>{order_id}</code>\n"
                        f"👤 Buyer: <b>{buyer_name}</b>\n"
                        f"{match_label}: <code>{fraud['matched_name']}</code>\n"
                        f"Similarity: <code>{fraud['similarity']:.0%}</code>\n\n"
                        f"⛔ <b>Do NOT release coins to this buyer.</b>\n"
                        f"Fraudulent / chargeback records found.\n\n"
                        f"👉 Open a dispute or request cancellation."
                    ),
                    parse_mode="HTML"
                )
                logger.warning(
                    f"[FraudCheck] 🚨 PAID-STAGE FLAGGED {order_id} | "
                    f"buyer='{buyer_name}' matched='{fraud['matched_name']}'"
                )
            else:
                await bot.send_message(
                    chat_id=chat_id,
                    text=(
                        f"✅ <b>Buyer Verified — Not in fraud list</b>\n\n"
                        f"👤 <code>{buyer_name}</code>\n"
                        f"_(Checked against {scammer_count} names)_\n\n"
                        f"Safe to release coins."
                    ),
                    parse_mode="HTML"
                )

    except Exception as e:
        logger.error(f"[SELL paid] {order_id} error: {e}")


# ─────────────────────────────────────────
# 💲 Float price calc
# ─────────────────────────────────────────
def _extract_bybit_max(error_msg: str) -> str | None:
    import re
    _lo, _hi = _extract_bybit_bounds(error_msg)
    return _hi


def _extract_bybit_bounds(error_msg: str):
    """
    Parse BOTH bounds from Bybit's out-of-range message, e.g.
    'The fixed price set is lower than X or higher than Y.'
    Returns (min_str, max_str) — either may be None if not present in
    this particular message.

    Matches optional thousands-separator commas too (e.g. "79,126,068.63")
    and strips them before returning — NGN bounds are large enough that if
    Bybit ever formats them with commas, a comma-blind regex would match
    only the digits up to the first comma (e.g. "79" instead of
    "79126068.63") and silently post a price a thousand times too small.
    """
    import re
    min_match = re.search(r'lower than ([\d,]*\d(?:\.\d+)?)',  error_msg or "")
    max_match = re.search(r'higher than ([\d,]*\d(?:\.\d+)?)', error_msg or "")
    min_val = min_match.group(1).replace(",", "").rstrip(".") if min_match else None
    max_val = max_match.group(1).replace(",", "").rstrip(".") if max_match else None
    if min_val is None and max_val is None:
        # Bybit's newer wording: "The fixed price must be between A and B."
        # (A = lowest accepted price, B = highest accepted price.) The old
        # "lower than / higher than" wording is tried first, so nothing that
        # worked before changes.
        bm = re.search(r'between\s+([\d,]*\d(?:\.\d+)?)\s+and\s+([\d,]*\d(?:\.\d+)?)', error_msg or "", re.I)
        if bm:
            lo = bm.group(1).replace(",", "").rstrip(".")
            hi = bm.group(2).replace(",", "").rstrip(".")
            try:
                if Decimal(lo) > Decimal(hi):
                    lo, hi = hi, lo
            except Exception:
                pass
            min_val, max_val = lo, hi
    return min_val, max_val


def _safety_margin(price: Decimal) -> Decimal:
    """
    Small buffer used when retrying at a Bybit-stated boundary, so we land
    safely INSIDE the valid range instead of riding exactly on the edge.
    Posting the exact boundary value sometimes gets rejected again if
    Bybit's live min/max shifted a hair between it telling us the number
    and us submitting it (normal market movement over the round-trip).
    0.02% of price, with a small currency-agnostic floor so it's never
    effectively zero on cheap-priced pairs.
    """
    margin = price * Decimal("0.0002")
    return margin if margin > Decimal("0.01") else Decimal("0.01")


def _wants_live_ceiling(currency_id: str, token_id: str, float_pct) -> bool:
    """
    True when the floating % is set to the very top of what this bot
    allows for this pair, or one point below it (e.g. 110% or 111% for
    NGN/BTC, 130% or 131% for USD/BTC — get_max_float_pct(NGN,BTC) is 111,
    get_max_float_pct(USD,BTC) is 131).

    At that setting, the user's real intent is "give me the highest price
    Bybit will currently let me list at" — not literally "market price
    times this exact multiplier". A fixed multiplier can drift from what
    Bybit will actually accept as the live order book moves, so instead of
    trusting the formula number, the caller (auto_update_loop) deliberately
    forces an out-of-range rejection every cycle so Bybit hands back its
    OWN live ceiling in the error message, then posts that instead. See
    the 912120022 handling in auto_update_loop for where that gets used.
    """
    try:
        pct = float(float_pct)
    except (TypeError, ValueError):
        return False
    hi = get_max_float_pct(currency_id, token_id)
    return hi - 1 <= pct <= hi


def calc_floating_price(ad_data, float_pct, local_usdt_ref):
    """
    Calculate floating price for any supported currency/token pair.

    Formula:
      NGN/USD:  token_usdt_price × local_usdt_ref × float_pct / 100
      GHS/GBP/EUR/RUB/KES:  token_usdt_price × local_usdt_ref × float_pct / 100
      (same formula — local_usdt_ref is the local currency per 1 USDT rate)

    For USDT/USDC pairs the ref is not needed (token IS the dollar).
    """
    currency = ad_data.get("currencyId", "").upper()
    token    = ad_data.get("tokenId",   "").upper()

    token_price = get_token_usdt_price(token)
    if token_price <= 0:
        return None, f"Failed to fetch {token}/USDT price from Bybit"

    # Currencies that need a local/USDT reference rate
    needs_ref = currency_needs_ref(currency) or currency == "NGN"

    if needs_ref:
        if local_usdt_ref <= 0:
            return None, f"{currency}/USDT reference price not set — tap 💱 Set {currency}/USDT Ref"
        raw = token_price * local_usdt_ref * float_pct / 100
    elif currency == "USD":
        # USD: token_price already in USD
        raw = token_price * float_pct / 100
    else:
        # Unknown currency — treat as direct
        raw = token_price * float_pct / 100

    return str(Decimal(str(raw)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)), None


async def _try_fast_chase(bot, chat_id, sess, slot_idx, ad_data, s, float_pct, creds, _quant):
    """
    Called once per tick, for this ad slot, by the shared per-user
    _fast_chase_coordinator (see _FAST_CHASE_POLL_SECS) — every active
    floating-mode ad slot for a user is checked on the SAME tick, in
    Ad 1 → Ad 2 → Ad 3 order, rather than each slot running its own
    independent timer. Budget (_can_modify_slot/_record_modify_slot) and
    the chase-ceiling reference (_ceiling_ref/_pending_ceiling) are still
    tracked PER SLOT, since Bybit enforces its modify-rate limit per
    ad_id, not per user — Ad 2's fast-chase doesn't eat into Ad 1's budget
    or vice versa. Where two ads share the same (currency, coin) pair and
    could otherwise land on the same computed/discovered price,
    _resolve_price_collision() is applied before every submission here,
    the same guard the scheduled cycle already uses.

    Pulls from the SAME rolling modify budget as this ad's own scheduled
    cycle (_can_modify_slot/_record_modify_slot, keyed by slot_idx) so the
    two together can never exceed Bybit's modifies-per-5-minutes limit on
    this one ad.

    Two different modes, handled separately:

    PLAIN FLOATING (not at this pair's max %): the formula price IS the
    real candidate. Only bother Bybit if it's risen by at least the
    fast-chase gap since the last post.

    CHASE-CEILING (float % at this pair's max): the formula price is a
    deliberate overshoot — the only way to learn Bybit's real current
    boundary is to probe and read the rejection. That boundary can
    legitimately move DOWN as the order book shifts, not just up, so it
    gets checked against the ad's own current price AFTER being
    discovered, before ever being submitted as a real update. This is the
    fix for a real bug: it used to trust whatever boundary Bybit reported
    and repost it unconditionally — which meant reposting the exact same
    price twice in a row, then even a LOWER price, every ~10-40 seconds,
    each one logged as if it were a genuine rise. Now a discovered
    boundary is only ever posted if it's at least one gap ABOVE what's
    already live; otherwise nothing is sent and the ad is left exactly
    where it is — the whole point of chase mode is to keep the ad on the
    highest price seen so far, never to drift it down.

    RELIABILITY: every skip/decision point below is logged (why it did or
    didn't act), and the whole function is wrapped in try/except so a
    single bad response, timeout, or bug here can NEVER kill the parent
    auto_update_loop task — it used to be able to, silently, since nothing
    upstream caught exceptions raised from here. A failure past the budget
    check is still treated as "skip, try again next cycle" rather than
    counted towards the scheduled-cycle auto-stop counter — this is a
    bonus opportunistic update, not a scheduled cycle.
    """
    lock = _fast_chase_lock(sess, slot_idx)
    if lock.locked():
        logger.info(f"[FastChase u={chat_id} ad={s.get('ad_id')}] skipped — a check is already in progress for this ad (defense-in-depth against overlapping runs)")
        return
    async with lock:
        tag = f"[FastChase u={chat_id} ad={s.get('ad_id')}]"
        try:
            logger.info(f"{tag} poll start")

            if not _can_modify_slot(sess, slot_idx):
                logger.info(
                    f"{tag} skipped — modify budget exhausted "
                    f"({len(_modify_times(sess, slot_idx))}/{_FAST_CHASE_BUDGET} used in the last "
                    f"{_FAST_CHASE_WINDOW_SECS}s window, shared with this ad's scheduled cycle)"
                )
                return

            local_usdt_ref = float(sess.shared_local_usdt_ref or s.get("local_usdt_ref") or 0)

            # calc_floating_price() ultimately calls requests.get() against Bybit's
            # public ticker endpoint — a BLOCKING network call. Calling it directly
            # on the event loop (as before) stalls the entire bot — every other
            # user's monitor, every Telegram reply — for however long that HTTP
            # call takes, with no exception and therefore no log line. Running it
            # in the executor is what actually makes "the loop never stops
            # unless disabled" true.
            new_p_str, err = await asyncio.get_event_loop().run_in_executor(
                _ad_executor, calc_floating_price, ad_data, float_pct, local_usdt_ref
            )
            if err:
                logger.warning(f"{tag} skipped — spot price fetch failed: {err}")
                return

            new_p = Decimal(new_p_str)

            cur_p = _ad_current_price(sess, slot_idx)

            # ── Down Price monitoring tick (USD/BTC + USD/ETH floating) ──
            # gap = the ad's current live price − this tick's spot-derived
            # price (new_p, from the same fetch Fast Update already makes —
            # no extra request).
            _dn_thr = _down_threshold(s, ad_data)
            if _dn_thr is not None and cur_p > 0:
                try:
                    _dn_msg = _down_tick(chat_id, s, ad_data, new_p, cur_p, _ad_slot_label(slot_idx))
                    if _dn_msg and _should_notify_now(s, "down_price_hit", 60):
                        await _safe_send(bot, chat_id=chat_id, text=_dn_msg, parse_mode="HTML")
                except Exception as _dn_err:
                    logger.warning(f"{tag} down-price tick failed: {_dn_err}")

            logger.info(f"{tag} spot-derived price={new_p} | current ad price={cur_p}")
            if cur_p <= 0:
                logger.warning(f"{tag} skipped — no known current ad price yet")
                return

            currency = ad_data.get("currencyId", "")
            token    = ad_data.get("tokenId", "")
            gap      = _fast_chase_gap(currency, token, new_p, slot_idx)

            chase_ceiling = _wants_live_ceiling(currency, token, float_pct)
            posted_price  = None
            collided_with = []   # which other ad(s)/self this price had to dodge, for the user-facing notice
            # The pre-collision "natural" price, captured at whichever call
            # site actually invokes _resolve_price_collision. Used only to
            # compute the REAL total nudge (natural - final) for the
            # user-facing message, instead of re-deriving a nominal gap
            # from the already-adjusted price (see message block below).
            natural_before_collision = None

            if not chase_ceiling:
                # Plain floating mode: the formula number is the real candidate.
                diff = new_p - cur_p
                logger.info(f"{tag} plain-floating | diff={diff} threshold={gap}")
                if diff < gap:
                    logger.info(f"{tag} skipped — diff {diff} below the {gap} threshold, not worth a post yet")
                    return
                # Collision guard — with fast-chase now able to run on Ad 2/3 as
                # well as Ad 1, two ads on the same pair can independently see
                # the same threshold-clearing spot move at nearly the same
                # moment and compute the same candidate price. This steps this
                # ad's price below any other active ad on the same pair before
                # ever submitting — same guard, same convention, as the
                # scheduled cycle already uses.
                resolved_p = new_p
                if sess.total_ad_slots() > 1:
                    natural_before_collision = new_p
                    resolved_p, collided_with = _resolve_price_collision(sess, slot_idx, currency, token, new_p)
                submit_price = resolved_p.quantize(_quant, rounding=ROUND_HALF_UP)
                _record_modify_slot(sess, slot_idx)
                logger.info(f"{tag} threshold met — submitting {submit_price}")
                result = await asyncio.get_event_loop().run_in_executor(
                    _ad_executor, modify_ad, s["ad_id"], str(submit_price), ad_data, creds
                )
                code = result.get("retCode", result.get("ret_code", -1))
                if await _handle_ad_ip_error(bot, chat_id, sess, slot_idx, code, result.get("retMsg", result.get("ret_msg", ""))):
                    return
                if code == 0:
                    posted_price = submit_price
                    logger.info(f"{tag} modify accepted — new ad price {posted_price}")
                elif code == 90043 and _can_modify_slot(sess, slot_idx):
                    if collided_with:
                        # This price was ALREADY pushed down to sit correctly
                        # below a senior ad (the $5/₦7,000 — or $10/₦14,000 for
                        # Ad 3 — spacing that's confirmed to work against
                        # Bybit's own real minimum). That offset IS the
                        # intended gap. Applying a SECOND, independent
                        # real_gap nudge on top of it here would double-
                        # deduct — Ad 2 landing $10 below Ad 1 instead of the
                        # intended $5, which is exactly the bug this guards
                        # against. If even the correctly-spaced price still
                        # looks like a duplicate to Bybit, the tracked price
                        # is just stale — resync directly instead of
                        # squeezing further.
                        logger.info(f"{tag} collision-adjusted price also hit 90043 — resyncing instead of stacking a second nudge")
                        await _resync_price_from_bybit(s["ad_id"], creds, sess, slot_idx, submit_price, tag)
                    else:
                        # Self-duplicate — this ad's own new price rounds to
                        # what's already live (can happen if the market barely
                        # moved since the last successful post). Nudge by the
                        # REAL minimum gap Bybit actually enforces (get_min_price_gap
                        # — $5/₦7,000, confirmed by manual testing), NOT `gap`
                        # (the $0.50/₦1,500 fast-chase reaction threshold used
                        # just above). Those answer different questions — "was
                        # this market move worth trying" vs "how far do I
                        # actually have to move to stop looking like a
                        # duplicate to Bybit" — and nudging by the tiny
                        # reaction threshold here was just retrying a value
                        # barely different from the one that already got
                        # rejected. Only reached when collided_with is empty
                        # (no senior ad involved), so there's no risk of
                        # stacking this on top of a collision offset.
                        real_gap = get_min_price_gap(currency, token, submit_price)
                        nudged = (submit_price - real_gap).quantize(_quant, rounding=ROUND_HALF_UP)
                        logger.info(f"{tag} modify got 90043 (self-duplicate) — retrying at {nudged}")
                        _record_modify_slot(sess, slot_idx)
                        nudge_result = await asyncio.get_event_loop().run_in_executor(
                            _ad_executor, modify_ad, s["ad_id"], str(nudged), ad_data, creds
                        )
                        if nudge_result.get("retCode", nudge_result.get("ret_code", -1)) == 0:
                            posted_price = nudged
                            logger.info(f"{tag} nudged modify accepted — new ad price {posted_price}")
                        else:
                            logger.warning(
                                f"{tag} nudged modify also rejected — code="
                                f"{nudge_result.get('retCode', nudge_result.get('ret_code', -1))} "
                                f"msg={nudge_result.get('retMsg', nudge_result.get('ret_msg',''))!r}"
                            )
                            if nudge_result.get("retCode", nudge_result.get("ret_code", -1)) == 90043:
                                await _resync_price_from_bybit(s["ad_id"], creds, sess, slot_idx, nudged, tag)
                else:
                    logger.warning(
                        f"{tag} modify rejected — code={code} "
                        f"msg={result.get('retMsg', result.get('ret_msg',''))!r}"
                    )

            else:
                # Chase-ceiling needs TWO calls to ever actually change anything:
                # the probe (guaranteed to be rejected, purely to learn Bybit's
                # current boundary) and the follow-up post of that boundary. If
                # only one slot is left in the shared budget, spending it on the
                # probe burns the last slot on a call that can NEVER succeed by
                # itself — the follow-up that would have actually raised the
                # price then gets silently skipped for lack of budget. That's
                # exactly what was happening: a single "MODIFY... 912120022"
                # logged, then nothing — the discovered boundary was a real $21+
                # improvement, but there was no budget left to post it. Wait for
                # 2 free slots instead of spending on a probe we can't follow up.
                #
                # THE ACTUAL FIX: unlike plain-floating mode (which only spends
                # budget once diff >= gap against the ad's own current price),
                # chase-ceiling had NO local gate at all — it asked Bybit
                # (spending 1-2 of the 8 shared slots) on every single poll,
                # whether or not the market had moved at all. That's what burns
                # the budget down to nothing within the first minute, timer-
                # throttled or not.
                #
                # get_token_usdt_price()/calc_floating_price() hit Bybit's PUBLIC
                # market endpoint (no API key, no signature) — it does not touch
                # the account's rate limit at all, only modify_ad() does. So we
                # can fetch that price as often as we like for free, and use it
                # to decide WHETHER to spend a Bybit call, the same way plain-
                # floating mode already does.
                #
                # Two pieces of memory, kept deliberately separate:
                #   last_known_ceiling  — a boundary Bybit ITSELF has told us,
                #                         via a real rejection message. This is
                #                         confirmed information regardless of
                #                         whether we managed to post it.
                #   pending_ceiling     — set only when we discovered a real
                #                         improvement but couldn't post it (ran
                #                         out of budget, or the post itself was
                #                         rejected) — something worth trying
                #                         again with a plain 1-call post before
                #                         ever spending 2 calls on a fresh probe.
                # cur_p (the ad's actual live price on Bybit, only ever updated
                # on a CONFIRMED successful post) is never touched by either of
                # these — that bug (comparing against an attempted-but-unposted
                # price as if it were live) is exactly what made the bot think
                # nothing had changed while the real Bybit ad sat at its old,
                # lower, unconfirmed price.
                pending_ceiling = _pending_ceiling(sess, slot_idx)
                last_known      = _ceiling_ref(sess, slot_idx)

                # Prefer an explicit pending ceiling, but ALSO fall back to the
                # last CONFIRMED ceiling if the ad's own live price has simply
                # fallen behind it. This is the fix for a real bug: pending_
                # ceiling only gets set when a discovered boundary was actually
                # attempted and rejected/skipped in the SAME cycle it was
                # found. If that attempt was never made at all (e.g. the
                # candidate cleared the gap against cur_p at discovery time but
                # something else short-circuited before the post), last_known
                # still holds a real, Bybit-confirmed number the ad has never
                # caught up to — and the old code only ever compared FRESH
                # spot movement against last_known, never the ad's own current
                # price against it. That let an ad sit $9+ below a ceiling
                # Bybit had already told it was valid, waiting for the market
                # to rise even further before trying again.
                actionable_ceiling = None
                if pending_ceiling is not None and pending_ceiling - cur_p >= gap:
                    actionable_ceiling = pending_ceiling
                elif last_known is not None and last_known - cur_p >= gap:
                    _prior_attempt = _last_ceiling_attempt(sess, slot_idx)
                    if _prior_attempt is not None and _prior_attempt > last_known:
                        # STALE HIGH-WATER MARK — _last_ceiling_attempt only
                        # ever gets written when we act on a discovery, so it
                        # can end up recording a HIGHER historical peak than
                        # the CURRENT last_known if the real ceiling has since
                        # legitimately dropped (a market dip, or a corrective
                        # post landing lower) — last_known correctly tracks
                        # that drop, but this high-water mark doesn't. Left
                        # unclamped, the gate below compares fresh movement
                        # against that stale, artificially-high peak forever,
                        # permanently refusing to probe again until the
                        # market claws all the way back past a number that's
                        # no longer the real ceiling — confirmed in
                        # production: an ad stuck skipping for minutes while
                        # sitting genuinely far below its OWN current,
                        # legitimate last_known. Once last_known itself has
                        # moved past the old high-water mark, that mark is
                        # simply irrelevant history — drop it.
                        _prior_attempt = None
                    _required = _required_fresh_move(sess, slot_idx, currency, token, last_known, gap)
                    if _prior_attempt is not None and last_known - _prior_attempt < _required:
                        # Already tried this raw ceiling recently. With
                        # _set_ad_current_price now leaving ceiling_ref alone
                        # on a collision-adjusted post, last_known correctly
                        # keeps holding the TRUE higher ceiling instead of
                        # getting dragged down to this ad's own nudged
                        # price — but that means last_known - cur_p is now
                        # PERMANENTLY >= gap for any ad sitting below a
                        # senior sibling by design, not just when the market
                        # actually moves. Gating on "any improvement at all"
                        # wasn't enough either — ordinary tick jitter clears
                        # that easily. Only act again once the raw ceiling
                        # has risen past what we already tried by THIS ad's
                        # own real spacing requirement ($9/$18, or the tiny
                        # reaction gap for the senior-most ad).
                        logger.info(
                            f"{tag} chase-ceiling | {last_known - cur_p} below known ceiling {last_known}, "
                            f"but that's this ad's own collision-avoidance gap (already tried {last_known}) "
                            f"— not fresh movement (need {_required} more), skipping until it rises further"
                        )
                    else:
                        actionable_ceiling = last_known
                        logger.info(
                            f"{tag} chase-ceiling | live price {cur_p} has room to catch up to the last "
                            f"confirmed ceiling {last_known} (diff={last_known - cur_p} >= {gap}) — "
                            f"retrying it directly instead of waiting on fresh spot movement"
                        )

                if actionable_ceiling is not None:
                    if not _can_modify_slot(sess, slot_idx):
                        logger.info(f"{tag} skipped — have a known unposted ceiling {actionable_ceiling} but no budget yet")
                        return
                    _set_last_ceiling_attempt(sess, slot_idx, actionable_ceiling)
                    # Same collision guard the scheduled cycle uses — with fast-
                    # chase now running on Ad 2/3 too, two ads on the same pair
                    # could otherwise land on the same discovered ceiling at
                    # nearly the same moment and one of them gets rejected.
                    natural_before_collision = actionable_ceiling
                    resolved_ceiling, collided_with = _resolve_price_collision(sess, slot_idx, currency, token, actionable_ceiling)
                    logger.info(f"{tag} retrying known ceiling {resolved_ceiling} directly (1 call, no re-probe)")
                    _record_modify_slot(sess, slot_idx)
                    retry_result = await asyncio.get_event_loop().run_in_executor(
                        _ad_executor, modify_ad, s["ad_id"], str(resolved_ceiling), ad_data, creds
                    )
                    retry_code = retry_result.get("retCode", retry_result.get("ret_code", -1))
                    if retry_code == 0:
                        posted_price = resolved_ceiling
                        logger.info(f"{tag} pending ceiling post accepted — new ad price {posted_price}")
                    elif retry_code == 90043:
                        # Bybit says this price "differs from your existing
                        # ad by less than 0%" — our tracked cur_p disagreed
                        # (that's WHY we thought this was worth posting), so
                        # it's fallen out of sync with reality. But the
                        # rejection alone doesn't PROVE resolved_ceiling is
                        # what's actually live — ask Bybit directly instead
                        # of guessing (see _resync_price_from_bybit; this is
                        # the exact spot that produced the Ad 2/Ad 3 stall —
                        # repeated 90043s while the tracked price silently
                        # drifted from a chain of unconfirmed guesses).
                        await _resync_price_from_bybit(s["ad_id"], creds, sess, slot_idx, resolved_ceiling, tag)
                    else:
                        # Still couldn't post it (budget/collision/transient) —
                        # remember it so the next check retries directly again.
                        _set_pending_ceiling(sess, slot_idx, actionable_ceiling)
                        logger.warning(f"{tag} pending ceiling post still rejected — code={retry_code} — will keep retrying as budget allows")

                else:
                    if last_known is not None:
                        _fb = _formula_baseline(sess, slot_idx) if _uses_formula_baseline(currency) else None
                        if _uses_formula_baseline(currency):
                            if _fb is None:
                                # No probe baseline yet for this slot — adopt the
                                # current spot-derived price as the reference
                                # (free, no API call) so the NEXT rise is caught.
                                _set_formula_baseline(sess, slot_idx, new_p)
                                logger.info(f"{tag} chase-ceiling | NGN baseline initialised at spot-derived {new_p} (no API call)")
                                return
                            formula_diff = new_p - _fb
                        else:
                            formula_diff = new_p - last_known
                        logger.info(
                            f"{tag} chase-ceiling | fetched price={new_p} vs "
                            + (f"last probed spot-derived price={_fb} " if _uses_formula_baseline(currency) else f"last known real ceiling={last_known} ")
                            + f"diff={formula_diff} threshold={gap}"
                        )
                        if formula_diff < gap:
                            logger.info(
                                f"{tag} skipped — underlying price hasn't moved enough above the last "
                                f"confirmed Bybit ceiling to be worth spending a call (no API request made)"
                            )
                            return
                        _prior_attempt = _last_ceiling_attempt(sess, slot_idx)
                        if _prior_attempt is not None and _prior_attempt > last_known:
                            # STALE HIGH-WATER MARK — same issue as the
                            # actionable_ceiling branch above: this can hold
                            # a HIGHER historical peak than the CURRENT
                            # last_known if the real ceiling has since
                            # legitimately dropped. Confirmed as the exact
                            # cause of an ad sitting stuck for minutes,
                            # perpetually "not fresh enough", while genuinely
                            # $20-30+ behind its own current last_known —
                            # new_p was being compared against an old peak
                            # (from before a market dip) that was HIGHER
                            # than new_p itself, so no amount of real
                            # movement could ever clear it. Once last_known
                            # itself has moved past the old high-water mark,
                            # that mark is irrelevant history — drop it.
                            _prior_attempt = None
                        if _prior_attempt is not None:
                            _required = _required_fresh_move(sess, slot_idx, currency, token, new_p, gap)
                            _fresh_moved = (new_p - _fb) if _fb is not None else (new_p - _prior_attempt)
                            if _fresh_moved < _required:
                                # We already ran a full probe off essentially this
                                # same underlying ceiling recently. Gated on THIS
                                # ad's own real spacing requirement, not one flat
                                # number for every slot — ordinary BTC tick jitter
                                # between polls routinely exceeds a few dollars on
                                # its own, with the REAL account-wide ceiling not
                                # having moved at all, which is exactly what let
                                # 2-3 wasted probe-and-repost cycles through in a
                                # row for the identical final price (confirmed in
                                # production logs). A one-gap-junior (Ad 2) needs
                                # its own $9/₦12,600 of real movement before a
                                # re-probe could possibly land somewhere different;
                                # a two-gap-junior (Ad 3) needs $18/₦25,200; the
                                # senior-most ad needs none of this extra gating.
                                logger.info(
                                    f"{tag} skipped — still within {_required} of the ceiling we already probed and "
                                    f"resolved a post from ({_prior_attempt}), not fresh enough for another probe"
                                )
                                return
                    if not _can_modify_slot(sess, slot_idx, need=2):
                        logger.info(f"{tag} skipped — chase-ceiling needs 2 free budget slots, don't have them")
                        return
                    # Probe first (always — the natural formula number tells us
                    # nothing about where Bybit's real boundary currently sits),
                    # then decide whether the DISCOVERED boundary is worth
                    # posting — never the probe itself.
                    # 50x (not 5x) — confirmed in production that 5x wasn't
                    # always enough to force Bybit's out-of-range rejection:
                    # some ads' real accepted price band is wider than a flat
                    # 5x multiplier assumes, so an inflated-but-not-inflated-
                    # ENOUGH probe was briefly accepted outright and went
                    # live at ~5x its real price before the correction below
                    # caught it. 50x pushes the probe far beyond any
                    # realistic accepted band so that acceptance case should
                    # no longer happen at all — the correction logic stays
                    # in place regardless, as a second layer of defense.
                    probe_price = (new_p * Decimal("50")).quantize(_quant, rounding=ROUND_HALF_UP)
                    if _uses_formula_baseline(currency):
                        _set_formula_baseline(sess, slot_idx, new_p)   # reference for the next NGN rise check
                    _record_modify_slot(sess, slot_idx)
                    logger.info(f"{tag} chase-ceiling probe — submitting {probe_price}")
                    result = await asyncio.get_event_loop().run_in_executor(
                        _ad_executor, modify_ad, s["ad_id"], str(probe_price), ad_data, creds
                    )
                    last_code = result.get("retCode", result.get("ret_code", -1))
                    last_msg  = result.get("retMsg",  result.get("ret_msg","Unknown"))
                    logger.info(f"{tag} probe result code={last_code} msg={last_msg!r}")
                    if await _handle_ad_ip_error(bot, chat_id, sess, slot_idx, last_code, last_msg):
                        return

                    if last_code == 0:
                        # Extremely unlikely — the 50x probe was accepted
                        # outright instead of triggering the out-of-range
                        # rejection it's designed to guarantee. A 50x-inflated
                        # number is NEVER a real, usable price under any
                        # circumstance — it exists purely to be rejected.
                        # Leaving it live actually mispriced real ads on
                        # Bybit in production (confirmed: an ad stuck at
                        # several times its real value, permanently, since
                        # fast-chase then compares future spot prices against
                        # this nonsense number and never finds room to act
                        # again). Correct it back to the real target
                        # immediately instead of accepting it.
                        logger.warning(f"{tag} 50x probe price {probe_price} was UNEXPECTEDLY accepted — correcting immediately to the real target {new_p}, never leaving an inflated price live")
                        if _can_modify_slot(sess, slot_idx):
                            _record_modify_slot(sess, slot_idx)
                            correction = await asyncio.get_event_loop().run_in_executor(
                                _ad_executor, modify_ad, s["ad_id"], str(new_p), ad_data, creds
                            )
                            if correction.get("retCode", correction.get("ret_code", -1)) == 0:
                                posted_price = new_p
                                logger.info(f"{tag} corrected back to real target {new_p} after unexpected probe acceptance")
                            else:
                                # Correction failed too — do NOT record the
                                # inflated price as current either way, and
                                # do NOT claim a successful post. Loudly flag
                                # it so a human checks Bybit directly rather
                                # than silently leaving a wrong live price.
                                await bot.send_message(chat_id=chat_id,
                                    text=(
                                        f"🚨 <b>{_ad_slot_label(slot_idx)}</b>\n"
                                        f"Fast-chase's ceiling probe was unexpectedly accepted at <code>{probe_price}</code> "
                                        f"and the automatic correction back to <code>{new_p}</code> ALSO failed. "
                                        f"This ad may be live on Bybit at the wrong price right now — please check it manually."
                                    ),
                                    parse_mode="HTML")
                        else:
                            await bot.send_message(chat_id=chat_id,
                                text=(
                                    f"🚨 <b>{_ad_slot_label(slot_idx)}</b>\n"
                                    f"Fast-chase's ceiling probe was unexpectedly accepted at <code>{probe_price}</code> "
                                    f"but there's no modify budget left to correct it this instant. "
                                    f"This ad is live on Bybit at the wrong price right now — please check it manually."
                                ),
                                parse_mode="HTML")
                    elif last_code == 912120022:
                        min_str, max_str = _extract_bybit_bounds(last_msg)
                        bound_str = max_str if max_str else min_str
                        if not bound_str:
                            logger.warning(f"{tag} could not parse a boundary out of msg={last_msg!r}")
                        else:
                            candidate = Decimal(bound_str)
                            # Confirmed information from Bybit itself — record it
                            # regardless of what happens with the follow-up post.
                            _set_ceiling_ref(sess, slot_idx, candidate)
                            logger.info(f"{tag} discovered boundary={candidate} vs current={cur_p} threshold={gap}")
                            if candidate - cur_p >= gap and _can_modify_slot(sess, slot_idx):
                                # Same collision guard as above — with 2+ ads on
                                # the same pair fast-chasing independently, the
                                # discovered boundary can coincide with another
                                # ad's live price even though it clears the gap
                                # against THIS ad's own last price.
                                natural_before_collision = candidate
                                _set_last_ceiling_attempt(sess, slot_idx, candidate)
                                post_candidate, collided_with = _resolve_price_collision(sess, slot_idx, currency, token, candidate)
                                _record_modify_slot(sess, slot_idx)
                                retry_result = await asyncio.get_event_loop().run_in_executor(
                                    _ad_executor, modify_ad, s["ad_id"], str(post_candidate), ad_data, creds
                                )
                                retry_code = retry_result.get("retCode", retry_result.get("ret_code", -1))
                                if retry_code == 0:
                                    posted_price = post_candidate
                                    logger.info(f"{tag} boundary post accepted — new ad price {posted_price}")
                                elif retry_code == 90043 and _can_modify_slot(sess, slot_idx):
                                    if collided_with:
                                        # This candidate was ALREADY pushed down to sit
                                        # correctly below a senior ad — that offset IS
                                        # the intended, Bybit-tested $5/₦7,000 (or
                                        # $10/₦14,000 for Ad 3) spacing. A second,
                                        # independent real_gap nudge on top of it here
                                        # is exactly what compounded Ad 2's spacing
                                        # into $10 below Ad 1 instead of the intended
                                        # $5 — confirmed in production logs. If even
                                        # the correctly-spaced candidate still looks
                                        # like a duplicate to Bybit, the tracked price
                                        # is just stale — resync instead of squeezing
                                        # further.
                                        logger.info(f"{tag} collision-adjusted boundary also hit 90043 — resyncing instead of stacking a second nudge")
                                        await _resync_price_from_bybit(s["ad_id"], creds, sess, slot_idx, post_candidate, tag)
                                    else:
                                        # Discovered boundary matches what's live after all —
                                        # nudge once, using the REAL minimum gap Bybit
                                        # enforces (get_min_price_gap — $5/₦7,000), not
                                        # `gap` (the $0.50/₦1,500 fast-chase reaction
                                        # threshold) — same distinction as the
                                        # plain-floating branch above. Still gated by
                                        # the same "is it actually an improvement"
                                        # check so this can't sneak in a downgrade.
                                        # Only reached when collided_with is empty (no
                                        # senior ad involved), so no risk of stacking
                                        # this on top of a collision offset.
                                        real_gap = get_min_price_gap(currency, token, post_candidate)
                                        nudged = (post_candidate - real_gap).quantize(_quant, rounding=ROUND_HALF_UP)
                                        if nudged - cur_p >= gap:
                                            _record_modify_slot(sess, slot_idx)
                                            nudge_result = await asyncio.get_event_loop().run_in_executor(
                                                _ad_executor, modify_ad, s["ad_id"], str(nudged), ad_data, creds
                                            )
                                            nudge_code = nudge_result.get("retCode", nudge_result.get("ret_code", -1))
                                            if nudge_code == 0:
                                                posted_price = nudged
                                                logger.info(f"{tag} nudged post accepted — new ad price {posted_price}")
                                            else:
                                                logger.warning(f"{tag} nudged post also rejected — code={nudge_code}")
                                                if nudge_code == 90043:
                                                    await _resync_price_from_bybit(s["ad_id"], creds, sess, slot_idx, nudged, tag)
                                else:
                                    # Discovered a real improvement but couldn't post it
                                    # right now (out of budget, or a transient rejection).
                                    # Remember it so the NEXT check can try posting it
                                    # directly for 1 call instead of re-probing for 2.
                                    _set_pending_ceiling(sess, slot_idx, candidate)
                                    logger.warning(
                                        f"{tag} boundary post rejected/skipped — code={retry_code} — "
                                        f"remembered {candidate} as a pending ceiling to retry"
                                    )
                            else:
                                logger.info(
                                    f"{tag} skipped — Bybit's real ceiling hasn't risen enough above what's "
                                    f"already live (candidate-cur={candidate - cur_p} < {gap}, or budget exhausted)"
                                )
                    elif last_code == 912300014:
                        # "Error retrieving fiat amount parameter" — seen on
                        # the 50x-inflated PROBE price itself, not on a real
                        # target price. This isn't Bybit telling us the price
                        # is out of range (that's 912120022, handled above);
                        # it's Bybit's backend failing to compute this ad's
                        # min/maxAmount fiat bounds against such an extreme
                        # price at all, which points at the ad's own
                        # minAmount/maxAmount/quantity combination being at
                        # or near Bybit's own limits — the 50x probe just
                        # happens to be what exposes it. No boundary can be
                        # discovered from this response, so nothing is
                        # posted this cycle, but it's surfaced to the user
                        # (once, not every poll) since it otherwise looks
                        # identical to "nothing happened" in the logs while
                        # actually meaning fast-chase can't probe this ad at
                        # all until its amount range is fixed on Bybit.
                        logger.warning(
                            f"{tag} probe hit fiat-amount-parameter error (912300014) at probe price "
                            f"{probe_price} — likely this ad's minAmount/maxAmount/quantity can't be "
                            f"validated against such an inflated price; no boundary discovered this cycle"
                        )
                        if not _fiat_amount_error_already_notified(sess, slot_idx):
                            _set_fiat_amount_error_notified(sess, slot_idx, True)
                            await bot.send_message(chat_id=chat_id,
                                text=(
                                    f"⚠️ <b>{_ad_slot_label(slot_idx)} — fast-chase probe error (912300014)</b>\n\n"
                                    f"Bybit rejected fast-chase's price probe with "
                                    f"<code>Error retrieving fiat amount parameter</code>, not a normal "
                                    f"out-of-range rejection. This usually means this ad's Min/Max "
                                    f"transaction amount (or quantity) is set in a way Bybit can't validate "
                                    f"against fast-chase's probe price.\n\n"
                                    f"👉 Check/adjust this ad's Min/Max Amount directly on Bybit — fast-chase "
                                    f"will keep skipping this ceiling-discovery step until it's resolved.\n"
                                    f"<i>(This notice only shows once per run for this ad.)</i>"
                                ),
                                parse_mode="HTML")
                    else:
                        logger.warning(f"{tag} probe returned an unexpected code={last_code} msg={last_msg!r}")

            if posted_price is not None:
                _set_ad_current_price(sess, slot_idx, posted_price, collision_adjusted=bool(collided_with))
                # A real, confirmed modify just happened for this slot — this
                # is what Bybit itself would restart its own 5-min countdown
                # on. Mirror that by restarting this slot's own scheduled-
                # cycle timer too (see auto_update_loop's wait phase).
                _touch_last_fast_modify(sess, slot_idx)
                _dn_note = ""
                if _dn_thr is not None:
                    if posted_price > cur_p:
                        # Fast Update RAISED the price → the ad-vs-derived gap
                        # restarts from this post, back to monitoring,
                        # countdown cancelled.
                        _down_on_fast_increase(chat_id, s, posted_price, new_p, _ad_slot_label(slot_idx))
                        _dn_note = (f"\n📉 Down-price watch restarted — countdown starts once the derived price "
                                    f"falls more than <code>{_dn_thr}</code> below <code>{posted_price}</code>")
                    else:
                        _down_record_edit(chat_id, s)
                now   = datetime.now().strftime("%H:%M:%S")
                label = _ad_slot_label(slot_idx)
                if collided_with:
                    # Explain the deduction instead of leaving a lower-than-expected
                    # price unexplained — e.g. "Fast update for Ad 2 matched Ad 1's
                    # price — nudged by $3 to post 84276.08 for Ad 2".
                    #
                    # This reports the ACTUAL total amount subtracted
                    # (natural price computed before collision resolution
                    # minus what was actually posted), not a nominal gap
                    # re-derived from the final price. The two used to be
                    # able to disagree — e.g. the message would say "nudged
                    # by 3" while the real drop was 6 or more — because the
                    # old code recalculated a fresh "gap" for display
                    # instead of reporting what collision resolution
                    # actually did.
                    if natural_before_collision is not None:
                        gap_amt = natural_before_collision - posted_price
                    else:
                        gap_amt = get_min_price_gap(currency, token, posted_price)
                    reason  = " and ".join(collided_with)
                    text = (
                        f"⚡ <b>Fast update — {label}</b> <code>{now}</code>\n"
                        f"⚠️ Matched {reason} — nudged by {gap_amt} to stay clear\n"
                        f"💲 <code>{posted_price}</code> posted for {label}"
                    )
                else:
                    text = (
                        f"⚡ <b>Fast update — {label}</b> <code>{now}</code>\n"
                        f"💲 <code>{posted_price}</code> — price rose before the next scheduled cycle"
                    )
                _send_ok, _held = _edit_notice(s, _ad_interval_seconds(s, ad_data))
                if _send_ok:
                    await _safe_send(bot, chat_id=chat_id, text=text + _dn_note + _edit_notice_suffix(_held), parse_mode="HTML")
            else:
                logger.info(f"{tag} poll complete — no update posted")

        except asyncio.CancelledError:
            raise
        except Exception as e:
            # This is the critical guarantee: nothing raised in this function can
            # ever escape and take the parent auto_update_loop task down with it.
            logger.error(f"{tag} unhandled exception: {e}", exc_info=True)


# ─────────────────────────────────────────
# 🔄 PRICE UPDATE LOOP
# ─────────────────────────────────────────
async def auto_update_loop(bot, chat_id, slot_idx: int = -1):
    """
    Runs one ad's price-update cycle. slot_idx=-1 is Ad 1 (the original
    single-ad behavior, completely unchanged); 0/1 are Ad 2/Ad 3.

    Auto-stop-on-failure: when a user has MORE THAN ONE ad active, two
    consecutive failed updates on this specific ad auto-stops just this
    slot and notifies the user to fix it on Bybit directly. This is now
    only a fallback for genuinely unexpected errors — the two known,
    recoverable cases are handled directly instead of counting as
    failures: 912120022 (out-of-range — retried with Bybit's own stated
    max) and 90043 (new price rounds to the same value the ad already has
    live — retried with a small nudge). Single-ad users keep the original
    behavior on any other error: it keeps retrying forever, since there's
    no other ad's price at risk for them.
    """
    sess = _s(chat_id)
    _set_ad_running(sess, slot_idx, True)
    _ensure_fast_chase_coordinator(bot, chat_id)   # shared timer covers this slot now — see note above
    label     = _ad_slot_label(slot_idx)
    s         = _ad_settings(sess, slot_idx)
    ad_data   = _ad_data_of(sess, slot_idx)
    interval  = s.get("interval", 2)
    # Seconds-resolution interval. Non-USDT ads resolve to interval*60
    # exactly as before; USDT/USD ads may carry a finer interval_secs
    # (floor 5s). Every wait below uses this instead of interval*60.
    interval_secs = _ad_interval_seconds(s, ad_data)
    increment = Decimal(str(s.get("increment","0.05")))
    # Sync our tracked state to Bybit's REAL live price for this ad the
    # moment the loop (re)starts — for BOTH modes, not just "fixed". This
    # used to only run for fixed mode, which meant every restart of a
    # FLOATING-mode ad kept whatever current_price/ceiling_ref/
    # pending_ceiling were left over from before it was last stopped —
    # completely untethered from reality. That stale number then fed every
    # downstream check: fast-chase's "has the market moved enough" gate,
    # and sibling-collision math for OTHER ads reading this ad's price via
    # _ad_current_price. A newly (re)started ad's first cycle could get an
    # unexplained deduction purely because of a leftover number from a
    # previous run, and any sibling ad's collision math against it would be
    # wrong too. _set_ad_current_price also resets ceiling_ref to match and
    # clears any stale pending_ceiling, so this brings the whole tracked
    # state for this slot back in sync with Bybit in one call.
    _set_ad_current_price(sess, slot_idx, Decimal(str(ad_data.get("price","0"))))

    # ── Load this user's credentials ONCE at loop start ──
    # Re-read from DB so any key updates take effect on next loop restart.
    creds = get_user_creds(chat_id)
    if not creds or not creds.get("key"):
        await _safe_send(bot, chat_id=chat_id,
            text=(
                f"❌ <b>{label} Auto-Update stopped</b>\n\n"
                "No Bybit API key found for your account.\n"
                "Go to 🔑 <b>Set APIs</b> → <b>Set Bybit API</b> first."
            ),
            parse_mode="HTML")
        _set_ad_running(sess, slot_idx, False)
        return

    # Down Price monitoring: a manual start begins clean; an Auto Resume /
    # redeploy restart keeps a recent persisted monitoring/countdown state.
    _dp_resumed = slot_idx in getattr(sess, "down_resume_slots", set())
    getattr(sess, "down_resume_slots", set()).discard(slot_idx)
    _down_init_on_start(chat_id, s, ad_data, label, _dp_resumed)

    cycle = 0
    _QM_GATE_STATE.pop((chat_id, slot_idx), None)
    _QM_UNCHANGED_LOGGED.pop((chat_id, slot_idx), None)
    _QM_ADD_STATE.pop((chat_id, slot_idx), None)   # fresh start — forget any old Quick Market +amount memory
    try:
      while _ad_running(sess, slot_idx):
        try:
            # ── Down Price gate — the ONE timer for monitored floating ads ──
            # (USD/BTC + USD/ETH with a Down Price set). Holds this cycle
            # while the market hasn't fallen far enough since the last Fast
            # Update raise, then for the rest of the countdown. A no-op for
            # every other ad/mode.
            if not await _down_gate(sess, slot_idx, s, ad_data, interval_secs, label):
                break
            cycle += 1
            _down_log_cycle_start(s, ad_data, label, cycle)
            now  = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            mode = s.get("mode","fixed")
            prefix = f"[{label}] " if sess.total_ad_slots() > 1 else ""
            _qa_note = ""   # "+amount on Rank #1" suffix — only set by Quick Market additional amount
            _lat_ctx = None # (pair, snapshot_age, t_decision) for the [QM-LAT] timing log

            # Demand for the shared Browserbase collector is driven purely
            # off this registry (see market_collector.py) — default to
            # "not currently wanting it" every cycle; the browserbase_market
            # branch below re-registers it the moment it knows this cycle's
            # pair. This keeps the collector idle (zero Browserbase usage)
            # the instant every ad using this mode is stopped or switched
            # to something else, without needing to hook every stop path.
            _bb_unregister_demand(chat_id, slot_idx)
            # Same idea for the Quick Market (direct_market.py/Decodo)
            # collector — default to "not wanting it" every cycle too, so
            # it makes zero requests the instant nothing needs this pair
            # anymore (see direct_market.py's IDLE_GRACE_SECONDS for the
            # short buffer before it actually treats a pair as idle).
            _dm_unregister_demand(chat_id, slot_idx)

            if mode == "fixed":
                new_p    = _ad_current_price(sess, slot_idx) + increment
                _quant   = Decimal("0.00000001")   # unchanged — fixed mode's original precision
                chase_ceiling = False   # live-ceiling chase only applies to floating mode
            elif mode == "ad_copy":
                # USD/USDT only. Doesn't compute a price at all — copies
                # whatever a real competing ad is CURRENTLY charging,
                # straight from Bybit's own live market listing. Exists
                # because this specific market is thin/volatile enough
                # that Bybit itself reportedly reshuffles ad positions
                # unpredictably — a formula-based price can't track that,
                # but mirroring the real current top-of-market price can.
                _quant = Decimal("0.0001")
                chase_ceiling = False   # not applicable — this mode never probes for a ceiling
                _range_n = _ad_copy_range_n(s)
                _own_ad_ids = {
                    (_ad_settings(sess, i) or {}).get("ad_id","")
                    for i in range(-1, sess.total_ad_slots() - 1)
                    if (_ad_settings(sess, i) or {}).get("ad_id")
                }
                _want_token    = ad_data.get("tokenId","").upper()
                _want_currency = ad_data.get("currencyId","").upper()
                _side = _market_ads_query_side(ad_data)

                if _want_token == "BTC" and _want_currency == "NGN":
                    # ── BTC/NGN "Close Price Range" copy ──
                    # Completely different rule from USDT/USD. The user
                    # saves a leading-digit prefix (the price band they
                    # want to sit in); each cycle we pull ranks 1-300 and
                    # copy the HIGHEST market price whose digits start
                    # with that prefix — i.e. whoever currently leads that
                    # band. If no new leader has appeared since last
                    # cycle, we skip the edit entirely rather than
                    # re-posting the same number.
                    _prefix = (s.get("close_price_range") or "").strip()
                    if not _prefix:
                        await _safe_send(bot, chat_id=chat_id,
                            text=(f"⚠️ {prefix}<b>Cycle {cycle}</b> — No Close Price Range set for "
                                  f"{label}. Set one in the ad menu to start copying. Skipping this cycle."),
                            parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue

                    _merchant = (s.get("merchant_username") or "").strip()
                    _merchant_range_used = "1-300"

                    def _match_merchant(pool):
                        return [
                            it for it in pool
                            if str(it.get("nickName", "")).strip().lower() == _merchant.lower()
                        ]

                    if _merchant:
                        # Sticky range preference: once we know which half
                        # (1-300 or 301-600) the merchant is CURRENTLY
                        # sitting in, fetch and check ONLY that half every
                        # cycle — via _fetch_market_ads_range, which hits
                        # Bybit's page numbers directly (e.g. pages 4-6 for
                        # 301-600) instead of always re-fetching both
                        # halves (6 pages) every single cycle. Only falls
                        # back to fetching the OTHER half when the merchant
                        # isn't in the preferred one any more.
                        _preferred = s.get("merchant_last_range", "1-300")
                        _tok, _cur = ad_data.get("tokenId",""), ad_data.get("currencyId","")

                        if _preferred == "301-600":
                            _win_items = await _fetch_market_ads_range(_tok, _cur, _side, 301, 600, creds)
                            _search_items = _match_merchant(_win_items)
                            if _search_items:
                                _merchant_range_used = "301-600"
                            else:
                                _win_items_1_300 = await _fetch_market_ads_range(_tok, _cur, _side, 1, 300, creds)
                                _search_items = _match_merchant(_win_items_1_300)
                                if _search_items:
                                    _merchant_range_used = "1-300"
                                    _win_items = _win_items_1_300
                        else:
                            _win_items = await _fetch_market_ads_range(_tok, _cur, _side, 1, 300, creds)
                            _search_items = _match_merchant(_win_items)
                            if _search_items:
                                _merchant_range_used = "1-300"
                            else:
                                # Bybit's own ranking rotates constantly — a
                                # merchant sitting around rank 249 one moment
                                # can be past 300 the next. Fall back to
                                # ranks 301-600 within the SAME cycle before
                                # concluding they're not there at all.
                                logger.info(f"[{label}] Ad Copy (BTC/NGN) Merchant Watch — '{_merchant}' not in ranks 1-300, trying 301-600")
                                _win_items_301_600 = await _fetch_market_ads_range(_tok, _cur, _side, 301, 600, creds)
                                _search_items = _match_merchant(_win_items_301_600)
                                if _search_items:
                                    _merchant_range_used = "301-600"
                                    _win_items = _win_items_301_600

                        if not _search_items:
                            # Not found in EITHER half this cycle — leave the
                            # sticky preference untouched so next cycle
                            # retries the same (still most-likely) range
                            # first, rather than resetting back to 1-300.
                            logger.info(f"[{label}] Ad Copy (BTC/NGN) Merchant Watch — '{_merchant}' not found in ranks 1-300 or 301-600 this cycle")
                            await _safe_send(bot, chat_id=chat_id,
                                text=(f"⚠️ {prefix}<b>Cycle {cycle}</b> — Merchant <code>{_esc(_merchant)}</code> "
                                      f"not found in ranks 1-300 or 301-600 right now. Skipping this cycle."),
                                parse_mode="HTML")
                            for _ in range(interval_secs):
                                if not _ad_running(sess, slot_idx): break
                                await asyncio.sleep(1)
                            continue

                        if s.get("merchant_last_range") != _merchant_range_used:
                            logger.info(f"[{label}] Ad Copy (BTC/NGN) Merchant Watch — '{_merchant}' shifted to ranks {_merchant_range_used}, now focusing there")
                        s["merchant_last_range"] = _merchant_range_used
                    else:
                        _win_items = await _fetch_market_ads_up_to(
                            ad_data.get("tokenId",""), ad_data.get("currencyId",""), _side, 300, creds
                        )
                        _search_items = _win_items
                    _top_range = int(s.get("top_range", 1) or 1)
                    _btc_match_price, _btc_match_item = _pick_close_range_price(
                        _search_items, _prefix, _own_ad_ids, top_range=_top_range
                    )
                    logger.info(
                        f"[{label}] Ad Copy (BTC/NGN) prefix={_prefix} top_range={_top_range}"
                        + (f" merchant={_merchant} (checked ranks {_merchant_range_used})" if _merchant else "")
                        + f" — fetched {len(_win_items)} item(s) in that range"
                        + (f", {len(_search_items)} from merchant" if _merchant else "")
                        + f", matched price: {_btc_match_price}"
                    )

                    if not _btc_match_price:
                        if _merchant:
                            _scope_msg = (
                                f"Fewer than {_top_range} ad(s) from merchant <code>{_esc(_merchant)}</code> "
                                f"match prefix <code>{_esc(_prefix)}</code> right now"
                            )
                        else:
                            _scope_msg = (
                                f"Fewer than {_top_range} BTC/NGN ad(s) in ranks 1-300 "
                                f"match <code>{_esc(_prefix)}</code> right now"
                            )
                        await _safe_send(bot, chat_id=chat_id,
                            text=(f"⚠️ {prefix}<b>Cycle {cycle}</b> — {_scope_msg} "
                                  f"(Top Range {_top_range} needs at least that many matches). Skipping this cycle."),
                            parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue

                    # Only move when a genuinely NEW price appears at this
                    # rank — re-posting an unchanged price would just reset
                    # this ad's own position for nothing.
                    #
                    # Compares against the ad's ACTUAL live price
                    # (ad_data["price"], kept fresh below on every
                    # successful post AND refreshed by "Fetch Ad Details")
                    # rather than only our own memory of what we last
                    # posted — that memory alone goes stale the moment the
                    # ad is edited some other way (manually on Bybit, or
                    # from a previous bot run) while this bot wasn't the
                    # one doing it, which used to make the bot wrongly
                    # "confirm" no change was needed against a price the
                    # ad was never actually at.
                    _prev = ad_data.get("price")
                    if _prev is not None and _price_str_equal(_prev, _btc_match_price):
                        logger.info(
                            f"[{label}] Ad Copy (BTC/NGN) rank {_top_range} price unchanged "
                            f"({_btc_match_price}) — skipping edit this cycle"
                        )
                        if _should_notify_now(s, "ad_copy_btc_unchanged"):
                            await _safe_send(bot, chat_id=chat_id,
                                text=(f"⏭ {prefix}<b>Cycle {cycle}</b> — Band <code>{_esc(_prefix)}</code> "
                                      f"rank {_top_range} still <code>{_esc(str(_btc_match_price))}</code> "
                                      f"(no change) — skipping edit."),
                                parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue

                    try:
                        new_p = Decimal(_btc_match_price)
                    except Exception:
                        await _safe_send(bot, chat_id=chat_id,
                            text=f"⚠️ {prefix}<b>Cycle {cycle}</b> — Unreadable price from the market listing. Skipping this cycle.",
                            parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue
                    _quant = Decimal("0.01")   # NGN prices are 2dp, not USDT's 4dp
                    logger.info(
                        f"[{label}] Ad Copy (BTC/NGN) copying rank {_top_range} price {new_p} "
                        f"from {(_btc_match_item or {}).get('nickName','?')}"
                    )

                elif _want_token == "USDT" and _want_currency == "USD":
                    # ── USDT/USD deep-window comparison ──
                    # Copy Range (1-10 / 1-20) no longer picks a shallow
                    # page-1 depth for this pair. Both settings now do the
                    # SAME thing: fetch ONE window — ranks 1-300 — and copy
                    # whichever single price shows up most often (the
                    # "dominant" price) within it. A price several
                    # independent ads have converged on is treated as the
                    # more reliable "real" market price than whatever sits
                    # at position #1 alone, which can be a single outlier
                    # or a stale/boosted listing.
                    _win_items = await _fetch_market_ads_up_to(
                        ad_data.get("tokenId",""), ad_data.get("currencyId",""), _side, 300, creds
                    )
                    _window = _win_items[0:300]   # ranks 1-300
                    _competing = [
                        it for it in _window
                        if str(it.get("id","")) not in _own_ad_ids
                        and it.get("tokenId","").upper()    == _want_token
                        and it.get("currencyId","").upper() == _want_currency
                    ]
                    logger.info(
                        f"[{label}] Ad Copy (USDT/USD) fetched {len(_win_items)} item(s), "
                        f"{len(_competing)} in ranks 1-300."
                    )

                    if not _competing:
                        await _safe_send(bot, chat_id=chat_id,
                            text=(
                                f"⚠️ {prefix}<b>Cycle {cycle}</b> — Ad Copy found no other "
                                f"{_want_currency}/{_want_token} ads in ranks 1-300 "
                                f"of the live market right now. Skipping this cycle."
                            ), parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue

                    try:
                        _chosen_price, _chosen_item = _pick_ad_copy_price_windowed(_competing)
                    except Exception:
                        await _safe_send(bot, chat_id=chat_id,
                            text=f"⚠️ {prefix}<b>Cycle {cycle}</b> — Ad Copy got an unreadable price from the market listing. Skipping this cycle.",
                            parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue
                    _match_count = sum(1 for it in _competing if str(it.get("price","")) == _chosen_price)
                    logger.info(
                        f"[{label}] Ad Copy (USDT/USD) dominant price {_chosen_price} "
                        f"({_match_count} match(es) in ranks 1-300) from "
                        f"{_chosen_item.get('nickName','?') if _chosen_item else '?'}"
                    )

                    # ── Skip-until-new-highest-common-price gate ──
                    # Bybit's USDT/USD ranking is first-come-first-served:
                    # among ads sitting at the identical price, whichever
                    # posted that price EARLIEST ranks higher. Blindly
                    # re-submitting the same price every scheduled cycle
                    # (even though nothing actually changed) resets this
                    # ad's own "posted at" timestamp for that price and
                    # pushes it to the BACK of that first-come-first-served
                    # queue — actively hurting ranking despite the price
                    # itself being correct. So once a price has been
                    # copied, do nothing more cycle after cycle until the
                    # highest-common price this window computes actually
                    # CHANGES to something new — only then is there a real
                    # reason to move and it's worth re-claiming a fresh
                    # "first" position at the new price.
                    # Compares against the ad's ACTUAL live price
                    # (ad_data["price"]) rather than only our own memory of
                    # what we last posted — see the identical fix and full
                    # explanation on the BTC/NGN Ad Copy check above.
                    _prev_price = ad_data.get("price")
                    if _prev_price is not None and _price_str_equal(_prev_price, _chosen_price):
                        logger.info(
                            f"[{label}] Ad Copy (USDT/USD) highest-common price unchanged "
                            f"({_chosen_price}) since last copy — skipping edit this cycle "
                            f"to avoid resetting this ad's first-come-first-served queue position."
                        )
                        if _should_notify_now(s, "ad_copy_usdt_unchanged"):
                            await _safe_send(bot, chat_id=chat_id,
                                text=(
                                    f"⏭ {prefix}<b>Cycle {cycle}</b> — Highest-common price is still "
                                    f"<code>{_esc(str(_chosen_price))}</code> (no change since last copy) — "
                                    f"skipping this edit. USDT/USD ranking is first-come-first-served, so "
                                    f"re-posting an unchanged price would only push {label} to the back of the queue."
                                ), parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue
                    # (ad_copy_last_price is intentionally NOT set here — only
                    # committed downstream once modify_ad actually confirms
                    # success. Setting it here unconditionally was the bug:
                    # a failed post still "remembered" the new price as if it
                    # had gone live, so every later cycle compared the real
                    # market price against a price the ad was never actually
                    # moved to, and kept "confirming" no change was needed
                    # forever — even though the ad was frozen at its old
                    # price on Bybit the whole time.)
                    try:
                        new_p = Decimal(_chosen_price)
                    except Exception:
                        await _safe_send(bot, chat_id=chat_id,
                            text=f"⚠️ {prefix}<b>Cycle {cycle}</b> — Ad Copy got an unreadable price from the market listing. Skipping this cycle.",
                            parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue
                else:
                    # ── Fallback for any other pair: original shallow
                    # page-1, position-#1 behaviour (unchanged). ──
                    # Fetch a full 100-item page-1 window regardless of the
                    # self-exclusion range setting — gives us more raw data to
                    # look at / potentially filter on later, since Bybit's own
                    # support confirmed the API's page-1 order doesn't match
                    # what's actually visible on the site (server-side hidden
                    # ads + boosted visibility that the API doesn't expose).
                    # _range_n still controls how deep we search for the first
                    # non-self ad — this only widens what we fetch.
                    _market = await asyncio.get_event_loop().run_in_executor(
                        _ad_executor, get_market_ads,
                        ad_data.get("tokenId",""), ad_data.get("currencyId",""),
                        _side, 1, 100, creds
                    )
                    _items = (_market.get("result") or {}).get("items", []) if isinstance(_market, dict) else []
                    logger.info(
                        f"[{label}] Ad Copy fetched {len(_items)} item(s) for requested "
                        f"tokenId={_want_token} currencyId={_want_currency} — "
                        f"sample: {[(it.get('tokenId'), it.get('currencyId'), it.get('price')) for it in _items[:3]]}"
                    )
                    # EXPLICIT verification — don't trust the API's own filtering
                    # blindly. Confirmed in production: a request for USDT/USD
                    # returned (or was matched against) a USDC price, which got
                    # copied as if it were USDT — a real, meaningful pricing
                    # error since USDC/USD and USDT/USD traded at genuinely
                    # different rates (1.20 vs 1.015). Every candidate must
                    # match the ad's own tokenId AND currencyId exactly before
                    # it's ever eligible to be copied.
                    _competing = [
                        it for it in _items
                        if str(it.get("id","")) not in _own_ad_ids
                        and it.get("tokenId","").upper()    == _want_token
                        and it.get("currencyId","").upper() == _want_currency
                    ][:_range_n]
                    if not _competing:
                        await _safe_send(bot, chat_id=chat_id,
                            text=(
                                f"⚠️ {prefix}<b>Cycle {cycle}</b> — Ad Copy found no other "
                                f"{_want_currency}/{_want_token} ads to copy "
                                f"in the top {_range_n} of the live market right now. Skipping this cycle."
                            ), parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue
                    try:
                        _chosen_price, _chosen_item = _pick_ad_copy_price(_competing)
                        new_p = Decimal(_chosen_price)
                        logger.info(
                            f"[{label}] Ad Copy window (top {_range_n}): "
                            f"{[it.get('price') for it in _competing]} — chose {_chosen_price} "
                            f"from {_chosen_item.get('nickName','?')}"
                        )
                    except Exception:
                        await _safe_send(bot, chat_id=chat_id,
                            text=f"⚠️ {prefix}<b>Cycle {cycle}</b> — Ad Copy got an unreadable price from the market listing. Skipping this cycle.",
                            parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue

            elif mode == "browserbase_market":
                # ── Browserbase Market Price mode (BTC/NGN + USDT/USD only) ──
                # Every edit reads the shared Rank #1 snapshot that
                # market_collector.py's background loop refreshes — this
                # loop never talks to Browserbase itself, never scrapes
                # Bybit's website, and never touches bybit.get_market_ads.
                # It only reads the cache and, further below, calls the
                # SAME existing modify_ad() path every other mode uses.
                _pair_key = browserbase_pair_key(ad_data.get("tokenId",""), ad_data.get("currencyId",""))
                if _pair_key:
                    # This is what actually wakes the shared collector up
                    # (or keeps it awake) — see market_collector.py's
                    # demand registry. Registered BEFORE the "not ready
                    # yet" check below so the very first cycle after a
                    # user starts this mode already triggers the
                    # collector to open a session, instead of waiting a
                    # full extra cycle.
                    _bb_register_demand(chat_id, slot_idx, _pair_key)
                if not _pair_key:
                    await _safe_send(bot, chat_id=chat_id,
                        text=(
                            f"❌ <b>{label} Market Sync mode stopped</b>\n\n"
                            "This mode only supports BTC/NGN and USDT/USD ads.\n"
                            "Switch this ad to a different mode, or point it at one of those pairs."
                        ),
                        parse_mode="HTML")
                    _set_ad_running(sess, slot_idx, False)
                    _set_ad_task(sess, slot_idx, None)
                    return

                snap = get_market_snapshot(_pair_key)
                if snap["status"] != "ok" or snap["latest_price"] is None:
                    # Cold start is normal here: a fresh Browserbase session +
                    # page nav + first Bybit response genuinely takes a few
                    # seconds, and market_collector.py only just opened one
                    # because register_demand() was called above. Within the
                    # grace window we poll quietly and quickly instead of
                    # sending a Telegram warning for something that's about
                    # to resolve on its own.
                    _elapsed = snap.get("starting_elapsed_secs")
                    if snap["status"] == "starting" and _elapsed is not None \
                            and _elapsed < BB_WARMUP_GRACE_SECONDS:
                        for _ in range(BB_WARMUP_POLL_SECONDS):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue

                    _err_note = f" ({_esc(str(snap['last_error']))})" if snap.get("last_error") else ""
                    if _should_notify_now(s, "browserbase_not_ready"):
                        await _safe_send(bot, chat_id=chat_id,
                            text=(f"⚠️ {prefix}<b>Cycle {cycle}</b> — Market Sync price not "
                                  f"ready yet (status: {snap['status']}){_err_note}. Skipping this cycle."),
                            parse_mode="HTML")
                    for _ in range(interval_secs):
                        if not _ad_running(sess, slot_idx): break
                        await asyncio.sleep(1)
                    continue

                new_p  = snap["latest_price"]
                _quant = Decimal("0.01") if _pair_key == "USDT_USD" else Decimal("0.01")
                chase_ceiling = False   # not applicable — this mode always targets a specific real price
                logger.info(
                    f"[{label}] Browserbase Market ({_pair_key}) rank #1 price {new_p} "
                    f"from {snap.get('latest_nickname','?')} (fetched_at={snap.get('fetched_at')})"
                )

            elif mode == "decodo_market":
                # ── Quick Market mode (BTC/NGN + USDT/USD only) ──
                # Same idea as Browserbase Market mode — every edit copies
                # Bybit's live Rank #1 price — but backed by
                # direct_market.py's lightweight collector (plain requests
                # through a proxy) instead of a Browserbase/Playwright
                # session. Demand-driven exactly like Browserbase Market:
                # register BEFORE checking the snapshot so the very first
                # cycle after this mode starts already wakes the collector
                # up, instead of waiting a full extra cycle.
                _dm_pair_key = direct_market_pair_key(ad_data.get("tokenId",""), ad_data.get("currencyId",""))
                if not _dm_pair_key:
                    await _safe_send(bot, chat_id=chat_id,
                        text=(
                            f"❌ <b>{label} Quick Market mode stopped</b>\n\n"
                            "Quick Market isn't available for this ad's pair.\n"
                            "Switch this ad to a different mode, or point it at a supported pair "
                            "(BTC/NGN, ETH/NGN, USDT/NGN, USDC/NGN, USDT/USD)."
                        ),
                        parse_mode="HTML")
                    _set_ad_running(sess, slot_idx, False)
                    _set_ad_task(sess, slot_idx, None)
                    return
                _dm_register_demand(chat_id, slot_idx, _dm_pair_key)

                dm_snap = get_direct_market_snapshot(_dm_pair_key)
                if dm_snap["status"] != "ok" or dm_snap["latest_price"] is None:
                    # Same cold-start reasoning as Browserbase Market: the
                    # collector was idle (zero requests) until the
                    # register_demand() call just above woke it up, and its
                    # very first fetch for this pair genuinely takes a
                    # moment. Poll quietly instead of alarming the user
                    # during that normal startup window — by the NEXT
                    # scheduled cycle it's already caught up and fast.
                    _dm_elapsed = dm_snap.get("starting_elapsed_secs")
                    if dm_snap["status"] == "starting" and _dm_elapsed is not None \
                            and _dm_elapsed < BB_WARMUP_GRACE_SECONDS:
                        for _ in range(BB_WARMUP_POLL_SECONDS):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue

                    _dm_err_note = f" ({_esc(str(dm_snap['last_error']))})" if dm_snap.get("last_error") else ""
                    if _should_notify_now(s, "quick_market_not_ready"):
                        await _safe_send(bot, chat_id=chat_id,
                            text=(f"⚠️ {prefix}<b>Cycle {cycle}</b> — Quick Market price not "
                                  f"ready yet (status: {dm_snap['status']}){_dm_err_note}. Skipping this cycle."),
                            parse_mode="HTML")
                    for _ in range(interval_secs):
                        if not _ad_running(sess, slot_idx): break
                        await asyncio.sleep(1)
                    continue

                # ── Skip-until-price-actually-changes gate ──
                # Same reasoning as Ad Copy's own gate a bit further up:
                # Bybit's ranking rewards whichever ad edited to a given
                # price FIRST. Re-submitting the identical price every
                # scheduled cycle — even though nothing changed — still
                # counts as a fresh edit, which resets THIS ad's own
                # position and can push it down behind ads that were
                # genuinely edited more recently. So once a price has been
                # posted, do nothing more until the snapshot's rank #1
                # price actually changes to something new.
                #
                # Compares against the ad's ACTUAL live price
                # (ad_data["price"]) rather than only the bot's own memory
                # of what it last posted — that memory alone goes stale
                # the instant the ad is changed some other way (manually
                # on Bybit's app, or a previous bot run) while auto-update
                # is stopped: the bot would otherwise still think "already
                # there" against a price the ad was never actually
                # returned to, and silently never re-sync it. ad_data
                # itself is refreshed either by "Fetch Ad Details" or by
                # this same mode's own successful posts below, so it's
                # always the true current state, not just this bot's
                # memory of its own actions.
                if _dm_pair_key in _QM_GATE_PAIRS:
                    # USDT/NGN + USDC/NGN: edit only while Sell Rank #1 < Buy Rank #1.
                    _g = get_profit_gate(_dm_pair_key)
                    _gst = _QM_GATE_STATE.setdefault(
                        (chat_id, slot_idx), {"blocked": False, "last_warn": 0.0, "unknown_since": None})
                    _nowt = time.time()
                    if _g.get("ok") is None:
                        # One of the two feeds isn't ready/fresh — never edit blind.
                        _gst["unknown_since"] = _gst["unknown_since"] or _nowt
                        logger.info(f"[{label}] Quick Market gate waiting — {_g.get('reason')}")
                        if _nowt - _gst["unknown_since"] > 90 and _should_notify_now(s, "quick_market_not_ready"):
                            await _safe_send(bot, chat_id=chat_id,
                                text=(f"⚠️ {prefix}<b>Cycle {cycle}</b> — Market data isn't ready yet "
                                      f"({_esc(str(_g.get('reason')))}). No edit this cycle."),
                                parse_mode="HTML")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue
                    _gst["unknown_since"] = None
                    if _g["ok"] is False:
                        logger.info(f"[{label}] Quick Market gate BLOCKED — sell rank1 {_g['sell']} >= buy rank1 {_g['buy']}")
                        if (not _gst["blocked"]) or (_nowt - _gst["last_warn"] >= _QM_GATE_WARN_SECS):
                            _gst["last_warn"] = _nowt
                            await _safe_send(bot, chat_id=chat_id,
                                text=(f"⚠️ {prefix}<b>Market is currently in loss with the current rate</b>\n\n"
                                      f"Sell Rank #1: <code>{_g['sell']:,.2f}</code>\n"
                                      f"Buy Rank #1: <code>{_g['buy']:,.2f}</code>\n\n"
                                      f"{label} was <b>not edited</b>. Kindly wait for the market to rotate again — "
                                      f"the bot will resume by itself when Sell Rank #1 drops below Buy Rank #1."
                                      f"{_rotation_next_line(_dm_pair_key)}"),
                                parse_mode="HTML")
                        _gst["blocked"] = True
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue
                    if _gst["blocked"]:
                        _gst["blocked"] = False
                        logger.info(f"[{label}] Quick Market gate OPEN again — sell rank1 {_g['sell']} < buy rank1 {_g['buy']}")
                        _qa_note = "\n✅ Market is profitable again — resumed."
                _dm_new_p = dm_snap["latest_price"]
                _qa = _qm_add_amount(s, ad_data)
                if _qa is not None:
                    # BTC/NGN "Set Additional Amount" is ON for this user.
                    _qa_act, _qa_info = _qm_add_decide(chat_id, slot_idx, s, ad_data, dm_snap, _qa)
                    if _qa_act == "skip":
                        logger.info(f"[{label}] Quick Market u={chat_id} +{_qa} skip — {_qa_info}")
                        for _ in range(interval_secs):
                            if not _ad_running(sess, slot_idx): break
                            await asyncio.sleep(1)
                        continue
                    _dm_new_p = _qa_info["target"]
                    if _qa_info["kind"] == "revert":
                        _qa_note = (f"\n↩️ Snapshot still <code>{_qa_info['base']}</code> — "
                                    f"edited back to the snapshot price")
                    else:
                        _qa_note = f"\n➕ Rank #1 <code>{_qa_info['base']}</code> + <code>{_qa}</code>"
                _dm_prev_price = ad_data.get("price")
                if _qa is None and _dm_prev_price is not None and _price_str_equal(_dm_prev_price, _dm_new_p):
                    if _QM_UNCHANGED_LOGGED.get((chat_id, slot_idx)) != str(_dm_new_p):
                        _QM_UNCHANGED_LOGGED[(chat_id, slot_idx)] = str(_dm_new_p)
                        logger.info(
                            f"[{label}] Quick Market u={chat_id} ({_dm_pair_key}) price unchanged "
                            f"({_dm_new_p}) since last copy — holding (repeat cycles not logged)"
                        )
                    if _should_notify_now(s, "quick_market_unchanged"):
                        await _safe_send(bot, chat_id=chat_id,
                            text=(
                                f"⏭ {prefix}<b>Cycle {cycle}</b> — Rank #1 price is still "
                                f"<code>{_esc(str(_dm_new_p))}</code> (no change since last copy) — "
                                f"skipping this edit to avoid resetting {label}'s ranking position."
                            ), parse_mode="HTML")
                    for _ in range(interval_secs):
                        if not _ad_running(sess, slot_idx): break
                        await asyncio.sleep(1)
                    continue

                new_p  = _dm_new_p
                _quant = Decimal("0.01")
                chase_ceiling = False   # not applicable — this mode always targets a specific real price
                _QM_UNCHANGED_LOGGED.pop((chat_id, slot_idx), None)   # price moved — next hold gets logged again
                try:
                    from datetime import timezone as _tzu
                    _snap_age = (datetime.now(_tzu.utc) - dm_snap["fetched_at"]).total_seconds()
                except Exception:
                    _snap_age = -1.0
                _lat_ctx = (_dm_pair_key, _snap_age, time.time())
                logger.info(
                    f"[{label}] Quick Market u={chat_id} ({_dm_pair_key}) rank #1 price {new_p} "
                    f"from {dm_snap.get('latest_nickname','?')} (snapshot_age={_snap_age:.2f}s)"
                )

            else:
                try:
                    float_pct = float(s.get("float_pct") or 0)
                except (TypeError, ValueError):
                    float_pct = 0
                if float_pct <= 0:
                    await _safe_send(bot, chat_id=chat_id,
                        text=(
                            f"⚠️ {prefix}<b>Cycle {cycle}</b> — Float % isn't set yet.\n"
                            f"Set it from the AD Price Bot menu, then restart {label}."
                        ), parse_mode="HTML")
                    _set_ad_running(sess, slot_idx, False)
                    _set_ad_task(sess, slot_idx, None)
                    return
                local_usdt_ref = float(sess.shared_local_usdt_ref or s.get("local_usdt_ref") or 0)
                # Offload — calc_floating_price() blocks on a real HTTP call
                # (Bybit's public ticker endpoint). Never call it directly on
                # the event loop thread; see the matching fix in
                # _try_fast_chase for why that silently stalls the whole bot.
                new_p_str, err = await asyncio.get_event_loop().run_in_executor(
                    _ad_executor, calc_floating_price, ad_data, float_pct, local_usdt_ref
                )
                if err:
                    await _safe_send(bot, chat_id=chat_id,
                        text=f"⚠️ {prefix}<b>Cycle {cycle} float error</b>\n<code>{_esc(str(err))}</code>", parse_mode="HTML")
                    for _ in range(interval_secs):
                        if not _ad_running(sess, slot_idx): break
                        await asyncio.sleep(1)
                    continue
                new_p  = Decimal(new_p_str)   # calc_floating_price's own 0.01 precision
                _quant = Decimal("0.01")
                chase_ceiling = _wants_live_ceiling(
                    ad_data.get("currencyId",""), ad_data.get("tokenId",""), float_pct
                )

            # ── Same-float multi-ad support: same % is allowed across ads on
            # the same pair now — this nudges the actual PRICE apart instead,
            # only when another active ad on the identical pair would
            # otherwise land within the minimum gap. ──
            # Ad Copy is deliberately EXCLUDED: it already targets a specific,
            # real price it discovered on the live market (the dominant
            # USDT/USD price, or the leading price in a BTC/NGN band) —
            # nudging it away from that price for sibling separation defeats
            # the entire point of copying it, and the extra unplanned edits
            # were silently burning through this ad's modify-rate budget,
            # which then made LATER cycles appear to "do nothing" while they
            # were actually just waiting for that budget to free up.
            _pre_collision_p = new_p   # raw value before any sibling-collision nudge (NGN fast-chase baseline)
            if sess.total_ad_slots() > 1 and mode not in ("ad_copy", "browserbase_market", "decodo_market"):
                new_p, _cycle_collided = _resolve_price_collision(
                    sess, slot_idx,
                    ad_data.get("currencyId",""), ad_data.get("tokenId",""),
                    new_p
                )
            if mode in ("ad_copy", "browserbase_market", "decodo_market"):
                # Copy modes post EXACTLY what the market/snapshot gave —
                # no rounding. Forcing these through the same 2-decimal
                # quantize() used by fixed/floating mode was silently
                # turning e.g. "1.015" into "1.02", which isn't the price
                # that was actually copied.
                new_p_str = str(new_p)
            else:
                new_p_str = str(new_p.quantize(_quant, rounding=ROUND_HALF_UP))

            # ── Live-ceiling chase (max floating %) ──
            # At the top float % for this pair, submit a price deliberately
            # far beyond anything Bybit would ever accept, guaranteeing an
            # out-of-range (912120022) rejection. Bybit's error message always
            # includes its OWN current real max — the 912120022 handler below
            # then posts exactly that. This makes the ad always track Bybit's
            # true live ceiling every cycle instead of a fixed formula number
            # that can drift from it as the order book moves.
            # 50x (not 5x) — confirmed in production that 5x wasn't always
            # enough to force the rejection: some ads' real accepted price
            # band is wider than a flat 5x assumes, so the probe was briefly
            # accepted outright at ~5x the real price before the correction
            # further below caught it. 50x pushes it far beyond any realistic
            # accepted band.
            if chase_ceiling:
                probe_price = (new_p * Decimal("50")).quantize(_quant, rounding=ROUND_HALF_UP)
                if _uses_formula_baseline(ad_data.get("currencyId", "")):
                    # NGN fast-chase compares fresh spot-derived prices against
                    # THIS value (see _formula_baseline) — record what the
                    # scheduled probe was based on. new_p may have been
                    # collision-nudged above, so use the pre-nudge number.
                    _set_formula_baseline(sess, slot_idx, _pre_collision_p)
                submit_price, submit_str = probe_price, str(probe_price)
            else:
                submit_price, submit_str = new_p, new_p_str

            if not _can_modify_slot(sess, slot_idx, need=2 if chase_ceiling else 1):
                # RETRY-UNTIL-SUCCESS: the modify budget is a ROLLING 300s
                # window (40 edits/5min, shared with this ad's own fast-
                # chase) — "no budget right now" almost always clears up
                # within seconds as the oldest edit in the window ages out,
                # confirmed by the fact "Update Now" still works fine mid-
                # wait. Previously this gave up on the WHOLE cycle and made
                # the user wait a full scheduled interval (e.g. 5 more
                # minutes) before trying again, leaving the ad stuck at a
                # stale price that whole time unless fast-chase happened to
                # pick it back up. Now it waits out the budget and falls
                # through to the SAME unconditional post below the moment
                # it frees, instead of abandoning the cycle entirely.
                #
                # IMPORTANT: this block only WAITS — it must never itself
                # post or set ret_code. The actual post (and ret_code
                # assignment) lives once, unconditionally, right after this
                # whole if-block, so both "had to wait" and "budget was
                # already free" paths converge on exactly the same call.
                # An earlier version of this fix nested the post INSIDE
                # this branch instead, which meant the common case (budget
                # already free, no wait needed) skipped the post entirely
                # and left ret_code completely unset for the rest of the
                # cycle — an UnboundLocalError crash on every single cycle
                # that didn't need to wait.
                logger.info(f"[{label}] Cycle {cycle} waiting for modify budget to free up for user {chat_id} (retry-until-success, not skipping the cycle)")
                _budget_wait_notified = False
                while not _can_modify_slot(sess, slot_idx, need=2 if chase_ceiling else 1):
                    if not _ad_running(sess, slot_idx):
                        return
                    if not _budget_wait_notified and _should_notify_now(s, "budget_wait"):
                        await _safe_send(bot, chat_id=chat_id,
                            text=(
                                f"⏳ {prefix}<b>Cycle {cycle}</b> <code>{datetime.now().strftime('%H:%M:%S')}</code>\n"
                                f"Protecting Bybit's rate limit (too many recent edits) — retrying "
                                f"automatically as budget frees up, not waiting for the next full interval."
                            ),
                            parse_mode="HTML")
                        _budget_wait_notified = True
                    await asyncio.sleep(5)

            _record_modify_slot(sess, slot_idx)   # this ad's own budget, shared with its own fast-chase checks
            result   = await asyncio.get_event_loop().run_in_executor(
                _ad_executor, modify_ad, s["ad_id"], submit_str, ad_data, creds
            )
            ret_code = result.get("retCode", result.get("ret_code",-1))
            ret_msg  = result.get("retMsg",  result.get("ret_msg","Unknown"))
            if await _handle_ad_ip_error(bot, chat_id, sess, slot_idx, ret_code, ret_msg):
                return

            if ret_code == 912120022:
                # Out-of-range — Bybit tells us its own max/min. The FIRST
                # retry posts that exact number — it's what Bybit itself just
                # told us is valid, and with live BTC/ETH prices constantly
                # moving there's essentially no risk of it colliding with
                # anything. Only if that exact-boundary attempt ALSO fails
                # do later attempts back off with a small safety margin, each
                # time reading a FRESH boundary from the latest response.
                #
                # One specific failure mode handled here: if this ad already
                # sits EXACTLY at Bybit's stated boundary (e.g. a previous
                # cycle already parked it at the live max), resubmitting that
                # same exact number gets rejected with 90043 ("price differs
                # by less than 0%") instead of 912120022 — Bybit is telling us
                # the number is valid, just unchanged. That used to bubble up
                # as a totally different, unhandled error and get counted as
                # a cycle failure after only 2 occurrences, auto-stopping the
                # ad. Now it's treated the same way the top-level 90043 branch
                # handles it: nudge off it by this pair's minimum price gap,
                # in whichever direction we were already heading, and keep
                # trying — rather than stopping the ad over a price that's
                # perfectly fine, just identical to what's already live.
                last_code, last_msg = ret_code, ret_msg
                posted_price   = None
                was_too_high   = None
                candidate      = None
                for _attempt in range(4):
                    if last_code == 912120022:
                        min_str, max_str = _extract_bybit_bounds(last_msg)
                        was_too_high = max_str is not None
                        bound_str = max_str if was_too_high else min_str
                        if not bound_str:
                            break   # couldn't parse a boundary at all — nothing more we can do
                        bound_dec = Decimal(bound_str)
                        if _attempt < 2:
                            # Use Bybit's own string EXACTLY — no re-quantizing. Bybit
                            # doesn't always use the same decimal precision we do
                            # (e.g. 3 decimals on some USD pairs vs 2 on NGN), so
                            # rounding this to our own precision can round IT UP
                            # past Bybit's actual limit and fail again for a reason
                            # that has nothing to do with the price being wrong.
                            candidate = bound_dec
                        else:
                            # Last resort: nudge off the boundary. Round in the SAFE
                            # direction (down if we were too high, up if too low) so
                            # quantizing can never push us back out of range.
                            margin    = _safety_margin(bound_dec)
                            candidate = (bound_dec - margin) if was_too_high else (bound_dec + margin)
                            safe_rounding = ROUND_FLOOR if was_too_high else ROUND_CEILING
                            candidate     = candidate.quantize(_quant, rounding=safe_rounding)
                        # Sibling-collision guard — Bybit's stated boundary is a
                        # real market number, but with 2+ ads on the same pair
                        # it can still land within another active ad's gap.
                        # This loop used to post it straight to Bybit with no
                        # check at all (fast-chase's equivalent path already
                        # did this; the scheduled cycle didn't).
                        if sess.total_ad_slots() > 1:
                            candidate, _cycle_collided3 = _resolve_price_collision(
                                sess, slot_idx,
                                ad_data.get("currencyId",""), ad_data.get("tokenId",""),
                                candidate
                            )
                        candidate_str = str(candidate)
                    elif last_code == 90043 and candidate is not None:
                        # Reactive recovery from an ACTUAL rejection — unlike
                        # the preventative self-check in
                        # _resolve_price_collision (which only needs to dodge
                        # an avoidable duplicate before ever submitting),
                        # real-world testing showed Bybit's own duplicate
                        # threshold for this is bigger than a cent: repeated
                        # $0.01 nudges (84789.161 → .15 → .14 → .13) all
                        # still came back 90043 here. Use the pair's real
                        # minimum gap instead — flat, not the old
                        # exponentially-doubling version, so a genuine retry
                        # sequence costs at most a few flat gaps, never 7x+.
                        gap = get_min_price_gap(ad_data.get("currencyId",""), ad_data.get("tokenId",""), candidate)
                        candidate = (candidate - gap) if was_too_high else (candidate + gap)
                        candidate = candidate.quantize(_quant, rounding=ROUND_HALF_UP)
                        candidate_str = str(candidate)
                    else:
                        break   # a genuinely different error — stop retrying, fall through to failure handling

                    if not _can_modify_slot(sess, slot_idx):
                        logger.warning(f"[{label}] Cycle {cycle} retry stopped for user {chat_id} — modify budget exhausted mid-retry")
                        break
                    _record_modify_slot(sess, slot_idx)
                    retry_result = await asyncio.get_event_loop().run_in_executor(
                        _ad_executor, modify_ad, s["ad_id"], candidate_str, ad_data, creds
                    )
                    last_code = retry_result.get("retCode", retry_result.get("ret_code",-1))
                    last_msg  = retry_result.get("retMsg",  retry_result.get("ret_msg","Unknown"))
                    if last_code == 0:
                        posted_price = candidate
                        break
                    if last_code not in (912120022, 90043):
                        break   # a different error now — stop retrying, fall through to failure handling

                if posted_price is not None:
                    _reset_ad_failures(sess, slot_idx)
                    _set_ad_current_price(sess, slot_idx, posted_price)
                    _down_note_edit(chat_id, s, ad_data)
                    if mode in ("ad_copy", "decodo_market"):
                        # ad_data["price"] is the actual source of truth the
                        # skip-checks above compare against — keep it in
                        # sync immediately rather than waiting for the next
                        # manual "Fetch Ad Details".
                        ad_data["price"] = str(posted_price)
                    if mode == "ad_copy":
                        if _is_btc_ngn_ad(ad_data):
                            s["close_range_last_price"] = str(posted_price)
                        elif _is_usdt_usd_ad(ad_data):
                            s["ad_copy_last_price"] = str(posted_price)
                    elif mode == "decodo_market":
                        s["quick_market_last_price"] = str(posted_price)
                        _qm_add_commit(chat_id, slot_idx, posted_price)
                        _qm_lat_log(label, chat_id, _lat_ctx)
                    if chase_ceiling:
                        await _safe_send(bot, chat_id=chat_id,
                            text=(
                                f"✅ {prefix}<b>Cycle {cycle}</b> <code>{now}</code>\n"
                                f"🏔 Chasing Bybit's live ceiling (max float {float_pct}%)\n"
                                f"💲 Posted at Bybit's real-time max: <code>{posted_price}</code> ({_mode_display_label(mode)})"
                            ),
                            parse_mode="HTML")
                    else:
                        await _safe_send(bot, chat_id=chat_id,
                            text=(
                                f"✅ {prefix}<b>Cycle {cycle}</b> <code>{now}</code>\n"
                                f"⚠️ Original <code>{new_p_str}</code> was out of range\n"
                                f"💲 Posted within Bybit's limit: <code>{posted_price}</code> ({_mode_display_label(mode)})"
                            ),
                            parse_mode="HTML")
                else:
                    if await _handle_ad_cycle_failure(bot, chat_id, sess, slot_idx, label, cycle, last_code, last_msg, ad_data):
                        return


            elif ret_code == 90043 and mode in ("ad_copy", "browserbase_market", "decodo_market"):
                # For every OTHER mode this means "the computed price
                # happens to round to what's already live — nudge off it".
                # For Ad Copy (and, for the same reason, Browserbase Market)
                # it means something different and much simpler: the ad is
                # ALREADY sitting at the exact market price we just
                # discovered and tried to (re)post. That's not a problem to
                # nudge away from — nudging here would actively move this ad
                # OFF the real market price it's supposed to be mirroring,
                # for no reason at all. Treat it as confirmation of success.
                _reset_ad_failures(sess, slot_idx)
                _set_ad_current_price(sess, slot_idx, new_p)
                if mode in ("ad_copy", "decodo_market"):
                    ad_data["price"] = str(new_p)
                if mode == "ad_copy":
                    if _is_btc_ngn_ad(ad_data):
                        s["close_range_last_price"] = str(new_p)
                    elif _is_usdt_usd_ad(ad_data):
                        s["ad_copy_last_price"] = str(new_p)
                elif mode == "decodo_market":
                    s["quick_market_last_price"] = str(new_p)
                    _qm_add_commit(chat_id, slot_idx, new_p)
                    _qm_lat_log(label, chat_id, _lat_ctx)
                logger.info(f"[{label}] Cycle {cycle} — 90043 (already at {new_p}) treated as success for {mode}, no nudge")
                await _safe_send(bot, chat_id=chat_id,
                    text=(
                        f"✅ {prefix}<b>Cycle {cycle}</b> <code>{now}</code>\n"
                        f"Already at the target price — no change needed\n"
                        f"💲 <code>{new_p}</code> ({_mode_display_label(mode)})"
                    ),
                    parse_mode="HTML")

            elif ret_code == 90043:
                # "The price of this P2P ad differs from your existing ad by
                # less than 0%." — this fires when the computed price rounds
                # to the SAME value the ad already has live on Bybit (happens
                # when the underlying market barely moves between cycles, or
                # when this ad hasn't changed since its last successful post).
                # This is fully recoverable — nudge the price by this pair's
                # real minimum gap and retry, instead of counting it as a
                # failure.
                #
                # This used to double on every attempt (1x, then 2x, then
                # 4x — up to 7x the gap across 3 attempts), which is what
                # produced unexplained -6/-7/-10 swings instead of -3. A
                # tiny epsilon nudge was tried in place of the real gap, but
                # real Bybit responses showed that's too small to register
                # as a genuine change at all — repeated $0.01 decrements
                # (84789.161 → .15 → .14 → .13) still came back 90043 every
                # time. So: flat, single gap per attempt — big enough to
                # actually register, never compounding.
                last_code, last_msg = ret_code, ret_msg
                candidate = new_p
                posted_price = None
                for _attempt in range(3):
                    if last_code == 90043:
                        gap = get_min_price_gap(ad_data.get("currencyId",""), ad_data.get("tokenId",""), candidate)
                        candidate = candidate - gap
                        candidate = candidate.quantize(_quant, rounding=ROUND_HALF_UP)
                    elif last_code == 912120022:
                        min_str, max_str = _extract_bybit_bounds(last_msg)
                        bound_str = max_str if max_str else min_str
                        if not bound_str:
                            break
                        candidate = Decimal(bound_str)
                    else:
                        break   # a genuinely different error — stop retrying, fall through to failure handling

                    # Sibling-collision guard — this loop previously posted
                    # candidate straight to Bybit with no check against other
                    # active ads on the same pair at all, unlike fast-chase's
                    # equivalent paths. A self-duplicate recovery here could
                    # land right on top of another ad's live price.
                    if sess.total_ad_slots() > 1:
                        candidate, _cycle_collided2 = _resolve_price_collision(
                            sess, slot_idx,
                            ad_data.get("currencyId",""), ad_data.get("tokenId",""),
                            candidate
                        )

                    candidate_str = str(candidate)
                    if not _can_modify_slot(sess, slot_idx):
                        logger.warning(f"[{label}] Cycle {cycle} retry stopped for user {chat_id} — modify budget exhausted mid-retry")
                        break
                    _record_modify_slot(sess, slot_idx)
                    retry_result = await asyncio.get_event_loop().run_in_executor(
                        _ad_executor, modify_ad, s["ad_id"], candidate_str, ad_data, creds
                    )
                    last_code = retry_result.get("retCode", retry_result.get("ret_code",-1))
                    last_msg  = retry_result.get("retMsg",  retry_result.get("ret_msg","Unknown"))
                    if last_code == 0:
                        posted_price = candidate
                        break
                    if last_code not in (90043, 912120022):
                        break

                if posted_price is not None:
                    _reset_ad_failures(sess, slot_idx)
                    _set_ad_current_price(sess, slot_idx, posted_price)
                    _down_note_edit(chat_id, s, ad_data)
                    _send_ok, _held = _edit_notice(s, _ad_interval_seconds(s, ad_data))
                    if _send_ok:
                        await _safe_send(bot, chat_id=chat_id,
                            text=(
                                f"✅ {prefix}<b>Cycle {cycle}</b> <code>{now}</code>\n"
                                f"⚠️ Price unchanged from last post — nudged\n"
                                f"💲 <code>{posted_price}</code> ({_mode_display_label(mode)})"
                                + _edit_notice_suffix(_held)
                            ),
                            parse_mode="HTML")
                else:
                    if await _handle_ad_cycle_failure(bot, chat_id, sess, slot_idx, label, cycle, last_code, last_msg, ad_data):
                        return

            elif ret_code == 0:
                if chase_ceiling:
                    # Extremely unlikely — the probe price (50x the formula
                    # number) was accepted outright instead of triggering an
                    # out-of-range rejection. A 50x-inflated number is NEVER a
                    # real, usable price — it exists purely to guarantee a
                    # rejection so the true boundary can be read from
                    # Bybit's error message. Leaving it live actually
                    # mispriced real ads on Bybit in production, and
                    # permanently broke fast-chase for that ad afterward
                    # (it compares future spot prices against this nonsense
                    # number and never finds room to act again). Correct it
                    # back to the real target immediately instead of just
                    # flagging it and moving on.
                    logger.warning(f"[{label}] Cycle {cycle} probe price {submit_price} was UNEXPECTEDLY accepted for user {chat_id} — correcting immediately, never leaving a 50x-inflated price live")
                    if _can_modify_slot(sess, slot_idx):
                        _record_modify_slot(sess, slot_idx)
                        correction_result = await asyncio.get_event_loop().run_in_executor(
                            _ad_executor, modify_ad, s["ad_id"], new_p_str, ad_data, creds
                        )
                        correction_code = correction_result.get("retCode", correction_result.get("ret_code", -1))
                        if correction_code == 0:
                            _reset_ad_failures(sess, slot_idx)
                            _set_ad_current_price(sess, slot_idx, new_p)
                            _down_note_edit(chat_id, s, ad_data)
                            await _safe_send(bot, chat_id=chat_id,
                                text=(
                                    f"⚠️ {prefix}<b>Cycle {cycle}</b> <code>{now}</code>\n"
                                    f"🏔 Live-ceiling probe was unexpectedly accepted at <code>{submit_str}</code> — "
                                    f"corrected automatically back to <code>{new_p_str}</code>."
                                ),
                                parse_mode="HTML")
                        else:
                            # Correction itself failed — do NOT record the
                            # inflated price as current either way. Flag it
                            # loudly so a human checks Bybit directly.
                            await _safe_send(bot, chat_id=chat_id,
                                text=(
                                    f"🚨 {prefix}<b>Cycle {cycle}</b> <code>{now}</code>\n"
                                    f"Live-ceiling probe was unexpectedly accepted at <code>{submit_str}</code> and "
                                    f"the automatic correction back to <code>{new_p_str}</code> ALSO failed "
                                    f"(code={correction_code}). This ad may be live on Bybit at the wrong price "
                                    f"right now — please check it manually."
                                ),
                                parse_mode="HTML")
                    else:
                        await _safe_send(bot, chat_id=chat_id,
                            text=(
                                f"🚨 {prefix}<b>Cycle {cycle}</b> <code>{now}</code>\n"
                                f"Live-ceiling probe was unexpectedly accepted at <code>{submit_str}</code> but there's "
                                f"no modify budget left to correct it this instant — it will self-correct on the very "
                                f"next available modify. This ad is live on Bybit at the wrong price right now."
                            ),
                            parse_mode="HTML")
                else:
                    _reset_ad_failures(sess, slot_idx)
                    _set_ad_current_price(sess, slot_idx, submit_price)
                    _down_note_edit(chat_id, s, ad_data)
                    # Only NOW — after Bybit has confirmed ret_code==0 — do
                    # we commit the copy-mode "last price" trackers. Doing
                    # this any earlier (before knowing the post succeeded)
                    # was the root cause of ad_copy ads permanently freezing:
                    # a failed/rejected modify would still get remembered as
                    # if it had gone live, so every later cycle compared the
                    # real market price against a price the ad was never
                    # actually moved to, and kept "confirming" no change was
                    # needed forever while the real ad sat frozen at its old
                    # price on Bybit.
                    if mode in ("ad_copy", "decodo_market"):
                        ad_data["price"] = submit_str
                    if mode == "ad_copy":
                        if _is_btc_ngn_ad(ad_data):
                            s["close_range_last_price"] = submit_str
                        elif _is_usdt_usd_ad(ad_data):
                            s["ad_copy_last_price"] = submit_str
                    elif mode == "decodo_market":
                        s["quick_market_last_price"] = submit_str
                        _qm_add_commit(chat_id, slot_idx, submit_str)
                        _qm_lat_log(label, chat_id, _lat_ctx)
                    _send_ok, _held = _edit_notice(s, _ad_interval_seconds(s, ad_data))
                    if _send_ok:
                        await _safe_send(bot, chat_id=chat_id,
                            text=(f"✅ {prefix}<b>Cycle {cycle}</b> <code>{now}</code>\n💲 <code>{submit_str}</code> ({_mode_display_label(mode)})"
                                  + _qa_note + _edit_notice_suffix(_held)),
                            parse_mode="HTML")
            else:
                if await _handle_ad_cycle_failure(bot, chat_id, sess, slot_idx, label, cycle, ret_code, ret_msg, ad_data):
                    return

            # ── Wait out the rest of the scheduled interval ────────────────
            # Fast-chase polling for this slot is now handled entirely by
            # the shared per-user coordinator (_fast_chase_coordinator) —
            # see the note near _FAST_CHASE_POLL_SECS for why. This loop just
            # waits for the next scheduled cycle, scheduled off the
            # monotonic clock so a slow iteration can only ever delay
            # itself, never stack up and stall later checks.
            #
            # ── Cycle-restart-on-fast-chase (floating mode only) ───────────
            # Bybit resets its own 5-min countdown-to-offline on THIS ad
            # every time it's actually modified — including a fast-chase
            # post that lands between scheduled cycles, not just this
            # loop's own scheduled posts. So while waiting, watch this
            # slot's last-fast-modify timestamp: every time fast-chase
            # posts a real update here, push wait_until out a full fresh
            # interval from that moment, exactly mirroring what Bybit's
            # own countdown just did. No cap — if the market keeps moving
            # every few seconds, this keeps restarting indefinitely, same
            # as Bybit's real countdown would. Fixed-mode ads never touch
            # last_fast_modify_ts_by_slot (fast-chase skips them entirely),
            # so this is a no-op for them and behaves exactly as before.
            loop_clock = asyncio.get_event_loop()
            wait_until = loop_clock.time() + interval_secs
            if _down_threshold(s, ad_data) is not None:
                # Down Price monitoring owns this slot's timer: the cycle just
                # finished, so the countdown starts now (unless a Fast Update
                # landed mid-cycle and put it back into monitoring), and the
                # gate at the top of the loop does ALL the waiting — skipping
                # this wait avoids a second, competing timer.
                _down_on_cycle_done(chat_id, s)
                wait_until = loop_clock.time()
            # ── Rate-limited cycle → quick retry ──
            # A cycle that ended on Bybit's 10006 shouldn't leave the ad stale for
            # a whole interval. Retry in ~5-9s, up to 6 times in a row, then fall
            # back to the normal interval.
            _rr = getattr(sess, "rate_retry_slots", None)
            _rc = getattr(sess, "rate_retry_count", None)
            if _rc is None:
                _rc = {}; sess.rate_retry_count = _rc
            if _rr is not None and slot_idx in _rr:
                _rr.discard(slot_idx)
                _rc[slot_idx] = _rc.get(slot_idx, 0) + 1
                if _rc[slot_idx] <= 6:
                    _quick = 5.0 + random.uniform(0.0, 4.0)
                    wait_until = min(wait_until, loop_clock.time() + _quick)
                    logger.info(f"[{label}] Cycle {cycle} rate-limited (10006) for user {chat_id} — retrying in {_quick:.0f}s "
                                f"({_rc[slot_idx]}/6)")
            else:
                _rc[slot_idx] = 0
            _seen_fast_modify_ts = _last_fast_modify_ts(sess, slot_idx) if mode == "floating" else None
            while _ad_running(sess, slot_idx) and loop_clock.time() < wait_until:
                await asyncio.sleep(1)
                if mode == "floating":
                    _fc_ts = _last_fast_modify_ts(sess, slot_idx)
                    if _fc_ts is not None and _fc_ts != _seen_fast_modify_ts:
                        _seen_fast_modify_ts = _fc_ts
                        wait_until = _fc_ts + interval_secs
                        logger.info(
                            f"[{label}] Fast-chase modified price during wait for user {chat_id} — "
                            f"cycle timer restarted, next scheduled cycle now ~{interval}min from that post"
                        )
        except asyncio.CancelledError:
            logger.info(f"[{label}] Auto-update task cancelled for user {chat_id}")
            raise
        except Exception as _cycle_exc:
            # This is the core reliability fix: previously NOTHING wrapped the
            # scheduled cycle body, so any unexpected exception here (a bad
            # API response shape, a KeyError, a Decimal conversion issue, etc.)
            # would propagate all the way out of auto_update_loop and silently
            # kill the asyncio Task — refresh_running stayed True, the menu kept
            # showing "running", and nothing was ever logged pointing at why it
            # stopped. Now it's caught, logged loudly, and the loop keeps going.
            logger.error(
                f"[{label}] Cycle {cycle} crashed unexpectedly for user {chat_id}: {_cycle_exc}",
                exc_info=True
            )
            await asyncio.sleep(2)   # brief backoff so a persistent error can't hot-loop
    finally:
        # Always release this slot's Browserbase demand registration when
        # the loop stops — however it stops (normal stop, auto-stop after
        # repeated failures, cancellation, or an unexpected crash) — so a
        # slot that was using browserbase_market mode can never leave a
        # phantom "still active" entry behind that would keep the shared
        # collector's Browserbase session open (and burning the free
        # plan's monthly hour budget) after nothing is actually using it.
        _bb_unregister_demand(chat_id, slot_idx)
        # Same for Quick Market — otherwise a phantom demand entry would
        # keep direct_market.py's collector refreshing this pair (and
        # spending Decodo bandwidth) for up to IDLE_GRACE_SECONDS after
        # this ad has actually stopped.
        _dm_unregister_demand(chat_id, slot_idx)
        _QM_ADD_STATE.pop((chat_id, slot_idx), None)
        _QM_GATE_STATE.pop((chat_id, slot_idx), None)
        _QM_UNCHANGED_LOGGED.pop((chat_id, slot_idx), None)

    logger.info(f"🛑 PRICE LOOP STOPPED ({label}) for user {chat_id}")


async def _handle_ad_cycle_failure(bot, chat_id, sess, slot_idx, label, cycle, ret_code, ret_msg, ad_data=None) -> bool:
    """
    Shared failure handler for auto_update_loop. Returns True if the loop
    should stop immediately (this slot was auto-stopped), False if it
    should keep going to its normal inter-cycle sleep.
    """
    prefix = f"[{label}] " if sess.total_ad_slots() > 1 else ""

    if ret_code == _BUDGET_COOLDOWN:
        # Not a real Bybit-side failure — just this one cycle's post being
        # skipped to stay under the shared modify budget. Never counts
        # towards the 2-in-a-row auto-stop.
        await _safe_send(bot, chat_id=chat_id,
            text=(
                f"⏳ {prefix}<b>Cycle {cycle}</b> <code>{datetime.now().strftime('%H:%M:%S')}</code>\n"
                f"Skipped — protecting Bybit's rate limit (too many recent edits). "
                f"Resumes next cycle automatically."
            ),
            parse_mode="HTML")
        return False

    if ret_code == 10006:
        # Ask the loop to try again in a few seconds instead of waiting out a
        # whole interval (Bybit: platform-wide limit — "repeat in a few seconds").
        try:
            _rr = getattr(sess, "rate_retry_slots", None)
            if _rr is None:
                _rr = set(); sess.rate_retry_slots = _rr
            _rr.add(slot_idx)
        except Exception:
            pass
        # Bybit's account-wide request-rate limit ("Too many visits"). Purely
        # transient and not this ad's fault — it must NEVER count towards the
        # 2-in-a-row auto-stop (that stopped users' ads for a momentary
        # burst when several of their ads fired together). The loop simply
        # tries again next cycle; the notice itself is throttled.
        if _should_notify_now(_ad_settings(sess, slot_idx), "bybit_rate_limit"):
            await _safe_send(bot, chat_id=chat_id,
                text=(
                    f"⏳ {prefix}<b>Cycle {cycle}</b> <code>{datetime.now().strftime('%H:%M:%S')}</code>\n"
                    f"Bybit asked us to slow down (rate limit). Retrying next cycle automatically — "
                    f"your ad has NOT been stopped."
                ),
                parse_mode="HTML")
        return False

    extra = ""
    if ad_data:
        _ecur = ad_data.get("currencyId","").upper()
        extra = f"\n💱 Update {_ecur}/USDT ref if rate changed" if (currency_needs_ref(_ecur) or _ecur == "NGN") else ""

    if sess.total_ad_slots() > 1:
        fail_count = _increment_ad_failures(sess, slot_idx)
        if fail_count >= 2:
            _set_ad_running(sess, slot_idx, False)
            _set_ad_task(sess, slot_idx, None)
            await _safe_send(bot, chat_id=chat_id,
                text=(
                    f"🛑 <b>{label} auto-stopped</b>\n\n"
                    f"2 failed updates in a row — likely too close to another ad's price, "
                    f"or a Bybit-side rejection.\n"
                    f"Last error: <code>{ret_code}</code> — <code>{_esc(str(ret_msg))}</code>{extra}\n\n"
                    f"Check/edit this ad directly on Bybit, then restart it from the bot."
                ),
                parse_mode="HTML")
            return True

    await _safe_send(bot, chat_id=chat_id,
        text=f"❌ {prefix}<b>Cycle {cycle} failed</b>\n<code>{ret_code}</code> — <code>{_esc(str(ret_msg))}</code>{extra}",
        parse_mode="HTML")
    return False



# ─────────────────────────────────────────
# 📤 Send / edit menu with banner image
# ─────────────────────────────────────────
async def send_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Send the main menu with the banner image attached."""
    uid     = update.effective_user.id
    chat_id = update.effective_chat.id
    text    = main_menu_text(uid)
    kb      = main_menu_keyboard(uid)
    try:
        await context.bot.send_photo(
            chat_id=chat_id,
            photo=BANNER_URL,
            caption=text,
            reply_markup=kb,
            parse_mode="HTML"
        )
    except Exception as e:
        logger.warning(f"[Menu] Failed to send photo, falling back to text: {e}")
        await context.bot.send_message(
            chat_id=chat_id, text=text, reply_markup=kb, parse_mode="HTML"
        )


async def edit_menu(query, text: str, keyboard: InlineKeyboardMarkup):
    """Edit the existing menu message (photo caption or plain text).
    Tries caption first (photo messages), falls back to text, then sends new message."""
    # Try caption edit (for photo/banner messages)
    try:
        await query.edit_message_caption(caption=text, reply_markup=keyboard, parse_mode="HTML")
        return
    except Exception as _ce:
        # Same content re-sent (double tap / refresh) — nothing to change and
        # nothing to re-send. Previously this fell through and posted a
        # DUPLICATE menu message.
        if "not modified" in str(_ce).lower():
            return
    try:
        await query.edit_message_text(text=text, reply_markup=keyboard, parse_mode="HTML")
        return
    except Exception as e:
        if "not modified" in str(e).lower():
            return
        logger.warning(f"[edit_menu] edit failed: {e}")
    # Last resort — send as new message
    try:
        await query.message.reply_text(text=text, reply_markup=keyboard, parse_mode="HTML")
    except Exception as e:
        logger.error(f"[edit_menu] send fallback also failed: {e}")


def _esc(value: str) -> str:
    """HTML-escape a string so it is safe inside parse_mode='HTML' messages.
    Escapes &, <, > which are the only three Telegram HTML mode cares about.
    API keys often contain underscores, dashes, dots — none of those need escaping.
    """
    return (value or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


async def _typing(context: ContextTypes.DEFAULT_TYPE, chat_id: int, min_delay: float = 0.5, max_delay: float = 1.4):
    """
    Show the 'typing…' indicator and hold for a short human-feeling delay
    before the caller sends its reply. Called at the top of every
    user-facing handler (buttons, free text, commands) so nothing lands
    instantly. Failures here are swallowed — this is cosmetic only and
    must never block or crash a real response.
    """
    try:
        await context.bot.send_chat_action(chat_id=chat_id, action="typing")
    except Exception:
        pass
    try:
        await asyncio.sleep(random.uniform(min_delay, max_delay))
    except Exception:
        pass


_TG_USERNAME_RE = re.compile(r'^@[A-Za-z][A-Za-z0-9_]{4,31}$')
_PHONE_RE       = re.compile(r'^\+[1-9]\d{6,14}$')


def validate_contact(text: str):
    """
    Validates a contact string as either a Telegram username (@name) or a
    WhatsApp/phone number in international format (+countrycode...).
    Returns (ok, normalized_contact, error_message) — error_message is ""
    when ok is True.
    """
    t = (text or "").strip()
    if not t:
        return False, "", "❌ Please send your Telegram username or WhatsApp number."
    if t.startswith("@"):
        if _TG_USERNAME_RE.match(t):
            return True, t, ""
        return False, "", (
            "❌ That doesn't look like a valid Telegram username.\n"
            "It should start with @ and be 5-32 characters (letters, numbers, underscores).\n"
            "Example: <code>@johnsmith</code>"
        )
    if t.startswith("+"):
        if _PHONE_RE.match(t):
            return True, t, ""
        return False, "", (
            "❌ That doesn't look like a valid WhatsApp number.\n"
            "Include your country code starting with +, digits only, no spaces or dashes.\n"
            "Example: <code>+2348012345678</code>"
        )
    return False, "", (
        "❌ Please start with <code>@</code> for a Telegram username (e.g. <code>@johnsmith</code>) "
        "or <code>+</code> for a WhatsApp number with country code (e.g. <code>+2348012345678</code>)."
    )


async def _submit_upgrade_request(bot, uid: int, uname: str, dname: str, contact: str):
    """
    Shared upgrade-request submission — saves to DB and notifies every
    admin, now including the contact detail the user provided. Used from
    the free-text message handler (after contact info passes validation);
    confirming to the user is handled separately by the caller since that
    differs by call site.
    """
    logger.info(f"[Upgrade] Request from uid={uid} uname=@{uname} — saving to DB")
    try:
        db.request_upgrade(uid, uname, dname, contact)
        logger.info(f"[Upgrade] DB write OK for uid={uid}")
    except Exception as _db_err:
        logger.error(f"[Upgrade] DB write FAILED for uid={uid}: {_db_err}")

    _ref_line = ""
    _referrer_id = db.get_referrer(uid)
    if _referrer_id:
        _referrer = db.get_user(_referrer_id)
        _rname = _esc(_referrer.get("username") or _referrer.get("display_name") or str(_referrer_id)) if _referrer else str(_referrer_id)
        _ref_line = f"🎁 Referred by: @{_rname} (<code>{_referrer_id}</code>)\n\n"
    _admin_msg = (
        f"🔔 <b>New Upgrade Request!</b>\n\n"
        f"👤 User ID: <code>{uid}</code>\n"
        f"Username: @{uname if uname else 'None'}\n"
        f"Name: {_esc(dname)}\n"
        f"📞 Contact: {_esc(contact)}\n\n"
        f"{_ref_line}"
        f"Approve: <code>/upgrade {uid} 30</code>"
    )
    for _admin_id in list(_admin_chat_ids):
        try:
            await bot.send_message(chat_id=_admin_id, text=_admin_msg, parse_mode="HTML")
            logger.info(f"[Upgrade] Admin {_admin_id} notified for uid={uid}")
        except Exception as _notify_err:
            logger.error(f"[Upgrade] Could not notify admin {_admin_id}: {_notify_err}")


async def edit_menu_html(query, text: str, keyboard: InlineKeyboardMarkup):
    """Like edit_menu but uses HTML parse mode — safe for raw API keys / UUIDs."""
    try:
        await query.edit_message_caption(caption=text, reply_markup=keyboard, parse_mode="HTML")
        return
    except Exception as _ce:
        # Same content re-sent (double tap / refresh) — nothing to change and
        # nothing to re-send. Previously this fell through and posted a
        # DUPLICATE menu message.
        if "not modified" in str(_ce).lower():
            return
    try:
        await query.edit_message_text(text=text, reply_markup=keyboard, parse_mode="HTML")
        return
    except Exception as e:
        if "not modified" in str(e).lower():
            return
        logger.warning(f"[edit_menu_html] edit failed: {e}")
    try:
        await query.message.reply_text(text=text, reply_markup=keyboard, parse_mode="HTML")
    except Exception as e:
        logger.error(f"[edit_menu_html] send fallback also failed: {e}")


# ─────────────────────────────────────────
# /start   /menu
# ─────────────────────────────────────────
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    tuser = update.effective_user
    user, is_new = _get_or_register_user(tuser)
    if is_admin(tuser.id):
        _admin_chat_ids.add(update.message.chat_id)

    # ── Referral capture ──
    # Deep link looks like https://t.me/<bot>?start=ref_R<code> — only ever
    # takes effect for genuinely new accounts, and never for self-referral
    # (db.record_referral_join() enforces both, plus "referrer must exist").
    if is_new and context.args:
        payload = context.args[0]
        if payload.startswith("ref_"):
            referrer_id = db.resolve_referral_code(payload[len("ref_"):])
            if referrer_id:
                linked = db.record_referral_join(
                    tuser.id, referrer_id, tuser.username or "", tuser.full_name or ""
                )
                if linked:
                    logger.info(f"[Referral] {tuser.id} linked to referrer {referrer_id}")
                    try:
                        await context.bot.send_message(
                            chat_id=referrer_id,
                            text=(
                                f"🎁 <b>New referral!</b>\n\n"
                                f"@{tuser.username or tuser.full_name or tuser.id} joined using your link.\n"
                                f"You'll earn ₦{REFERRAL_REWARD_NGN:,} once they upgrade to Pro and the admin approves it."
                            ),
                            parse_mode="HTML"
                        )
                    except Exception:
                        pass

    # Auto-downgrade expired pro users
    _downgrade_check_and_stop(tuser.id)

    # ── Always refresh plan badge from DB so Pro shows instantly after upgrade ──
    global _current_user_id, _current_plan_badge
    _current_user_id    = tuser.id
    _current_plan_badge = sub.plan_badge(tuser.id)

    # ── Load persisted settings from disk into session ──
    # This ensures settings (Ad ID, UID, mode, interval, etc.) survive restarts.
    _load_settings_from_disk(tuser.id)

    # Load scammer list if empty
    if get_scammer_count() == 0:
        asyncio.get_event_loop().run_in_executor(None, load_scammers)

    # Load help-agent knowledge base if empty
    if help_agent.get_entry_count() == 0:
        asyncio.get_event_loop().run_in_executor(None, help_agent.load_knowledge)

    await send_menu(update, context)


async def menu_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await start(update, context)


# ─────────────────────────────────────────
# 🏓 Ping commands
# ─────────────────────────────────────────
async def ping_bybit_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Test Bybit API — works for all Pro users and admin, using their own saved keys."""
    uid   = update.effective_user.id
    creds = get_user_creds(uid)
    if not is_admin(uid) and not creds.get("key"):
        await _safe_reply(update.message,
            "❌ *No Bybit API set.*\n\nGo to 🔑 *Set APIs* → Set Bybit Account 1 API first.",
            parse_mode="HTML"
        )
        return
    uid  = update.effective_user.id
    slot = _get_user_slot_str(uid)   # per-user slot
    await _safe_reply(update.message, f"⏳ Testing Bybit Account {slot} API...")
    from bybit import ping_api
    try:
        result = await asyncio.wait_for(
            asyncio.get_event_loop().run_in_executor(None, partial(ping_api, creds=creds)),
            timeout=20
        )
    except asyncio.TimeoutError:
        # Without this bound, a hung proxy/network path (or Bybit itself
        # being slow) left the user with the "⏳ Testing..." message and
        # NOTHING after it — indistinguishable from the bot having frozen.
        logger.warning(f"[PingBybit] user={uid} ping_api timed out after 20s")
        await _safe_reply(update.message,
            "⏱ <b>Bybit didn't respond in time.</b>\n\nThis can happen if Bybit or the "
            "network path to it (including the Permanent IP relay, if that's active for "
            "your account) is briefly slow. Please try again in a moment.",
            parse_mode="HTML"
        )
        return
    except Exception as e:
        logger.error(f"[PingBybit] user={uid} ping_api raised: {e}")
        await _safe_reply(update.message,
            f"❌ <b>Something went wrong testing the API.</b>\n<code>{_esc(str(e))}</code>",
            parse_mode="HTML"
        )
        return
    ret_code = result.get("retCode", -1)
    if ret_code == 0:
        info      = result.get("result", {})
        perms     = info.get("permissions", {})
        ips       = info.get("ips", [])
        fiat_p2p  = perms.get("FiatP2P", [])
        has_ads   = "Advertising" in fiat_p2p
        read_only = info.get("readOnly", 1)
        plines    = [f"  {'✅' if v else '➖'} {k}: {', '.join(v) if v else 'none'}" for k,v in perms.items()]
        ad_stat   = "✅ Can edit ads" if has_ads and not read_only else \
                    "⚠️ Read only"   if has_ads else "❌ No P2P permission"
        await _safe_reply(update.message,
            f"✅ <b>Bybit Account {slot} API connected!</b>\n\n"
            f"🔑 <code>...{info.get('apiKey','')[-6:]}</code>\n"
            f"🔒 Read only: <code>{'Yes' if read_only else 'No'}</code>\n"
            f"🌍 IPs: <code>{', '.join(ips) if ips else 'None'}</code>\n\n"
            f"🔓 <b>Permissions:</b>\n" + "\n".join(plines) + f"\n\n🛒 <b>P2P: {ad_stat}</b>",
            parse_mode="HTML"
        )
    else:
        _msg = result.get("retMsg", "")
        if ret_code == 10010 or "IP" in str(_msg).upper():
            # Bybit only returns 10010 AFTER it has recognised the API key —
            # a missing/wrong key gets a different error. So this is an IP
            # mismatch, not a "bot can't read the key" problem. Show exactly
            # which key was sent and which IP(s) this server is really using,
            # so the user whitelists what Bybit actually sees.
            src, tail = bybit.credential_source(creds)
            ips = await asyncio.get_event_loop().run_in_executor(
                None, partial(bybit.get_egress_ips, creds, 3)
            )
            logger.warning(f"[PingBybit] user={uid} 10010 | key=...{tail} ({src}) | egress IPs seen: {ips}")
            via_proxy = bool(creds and creds.get("proxy_url"))
            if len(ips) > 1:
                ip_note = (
                    "⚠️ This server is leaving from <b>more than one IP</b>:\n"
                    + "\n".join(f"  • <code>{_esc(i)}</code>" for i in ips)
                    + "\n\nWhitelisting just one of them will fail intermittently. Whitelist ALL of "
                      "them, or use the Permanent IP option."
                )
            elif ips:
                ip_note = f"🌍 Server IP right now: <code>{_esc(ips[0])}</code>"
            else:
                ip_note = "🌍 Couldn't determine the server's outbound IP."
            await _safe_reply(update.message,
                f"🚫 <b>Bybit rejected the IP (10010)</b>\n\n"
                f"🔑 Key sent: <code>...{_esc(tail)}</code> — {_esc(src)}\n"
                f"🛣 Route: {'Permanent IP relay' if via_proxy else 'direct (shared server IP)'}\n"
                + ("ℹ️ Permanent IP is <b>approved</b> on this account, so Bybit only sees the relay IP below — "
                   "the shared Render IP is NOT used while it's approved.\n" if via_proxy else "")
                + f"{ip_note}\n\n"
                f"👉 On Bybit → API Management → <b>this exact key</b> → Edit → Bind IP, "
                f"make sure the IP above is listed (and the key's IP-restriction is saved).",
                parse_mode="HTML"
            )
        else:
            await _safe_reply(update.message,
                f"❌ <b>API failed</b>\n<code>{_esc(_msg)}</code>", parse_mode="HTML"
            )


async def ping_flutterwave_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Test Flutterwave API — uses the user's own saved FLW secret key from DB."""
    uid        = update.effective_user.id
    secret_key = db.get_api(uid, "flw_secret_key")

    if not secret_key:
        await update.message.reply_text(
            "❌ <b>No Flutterwave API set.</b>\n\n"
            "Go to 🔑 <b>Set APIs</b> → Set Flutterwave API first.\n\n"
            "You need to provide 3 credentials:\n"
            "  FLW_PUBLIC_KEY\n"
            "  FLW_SECRET_HASH\n"
            "  FLW_SECRET_KEY",
            parse_mode="HTML"
        )
        return

    await update.message.reply_text("⏳ Testing Flutterwave v3 API...")
    from flutterwave import ping_flutterwave
    result = await asyncio.get_event_loop().run_in_executor(None, ping_flutterwave, secret_key)
    if "error" in result:
        ip = await _get_current_ip()
        err_text = _esc(result["error"][:300])
        ip_safe  = _esc(ip)
        await update.message.reply_text(
            f"❌ <b>Flutterwave connection failed</b>\n\n"
            f"<code>{err_text}</code>\n\n"
            f"• Ensure FLW_SECRET_KEY starts with <code>FLWSECK_</code>\n"
            f"• Whitelist IP <code>{ip_safe}</code> on Flutterwave → Settings → API → IP Whitelist",
            parse_mode="HTML"
        )
    else:
        banks = result.get("banks", [])
        if banks:
            lines = [f"✅ <b>Flutterwave Connected!</b> {len(banks)} Nigerian banks:\n"]
            for bank in banks[:60]:
                code = _esc(bank.get("code", ""))
                name = _esc(bank.get("name", ""))
                lines.append(f"<code>{code}</code> — {name}")
            msg = "\n".join(lines)
            if len(msg) > 4000:
                msg = msg[:4000] + "\n...(truncated)"
            await update.message.reply_text(msg, parse_mode="HTML")
        else:
            await update.message.reply_text(
                "✅ <b>Flutterwave v3 Connected!</b>\nSecret key valid ✅\nDynamic bank matching active ✅",
                parse_mode="HTML"
            )


async def ping_paga_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Test Paga API — uses the user's own saved Paga keys from DB."""
    uid        = update.effective_user.id
    principal  = db.get_api(uid, "paga_principal")
    credential = db.get_api(uid, "paga_credential")
    api_key    = db.get_api(uid, "paga_api_key")

    if not (principal and credential and api_key):
        await update.message.reply_text(
            "❌ <b>No Paga API set.</b>\n\n"
            "Go to 🔑 <b>Set APIs</b> → Set Paga API first.\n\n"
            "You need to provide:\n"
            "  PAGA_API_KEY\n"
            "  PAGA_CREDENTIAL\n"
            "  PAGA_PRINCIPAL",
            parse_mode="HTML"
        )
        return

    await update.message.reply_text("⏳ Testing Paga Business API...")
    from paga import ping_paga
    result = await asyncio.get_event_loop().run_in_executor(
        None, ping_paga, principal, credential, api_key
    )
    if "error" in result:
        ip      = await _get_current_ip()
        err_s   = _esc(result["error"][:300])
        ip_safe = _esc(ip)
        await update.message.reply_text(
            f"❌ <b>Paga connection failed</b>\n\n"
            f"<code>{err_s}</code>\n\n"
            f"• <b>PAGA_PRINCIPAL</b> = Public Key / Principal\n"
            f"• <b>PAGA_CREDENTIAL</b> = Live Primary Secret Key\n"
            f"• <b>PAGA_API_KEY</b> = HMAC Hash Key\n"
            f"• Whitelist IP <code>{ip_safe}</code> on Paga dashboard → Settings → IP Whitelist",
            parse_mode="HTML"
        )
    else:
        banks = result.get("banks", [])
        if banks:
            lines = [f"✅ <b>Paga Connected!</b> {len(banks)} banks available:\n"]
            for bank in banks[:50]:
                uuid_safe = _esc(bank.get("uuid", "?")[:8])
                name_safe = _esc(bank.get("name", ""))
                lines.append(f"<code>{uuid_safe}...</code> — {name_safe}")
            msg = "\n".join(lines)
            if len(msg) > 4000:
                msg = msg[:4000] + "\n...(truncated)"
            await update.message.reply_text(msg, parse_mode="HTML")
        else:
            await update.message.reply_text(
                "✅ <b>Paga Connected!</b>\nCredentials valid ✅\nDynamic bank UUID matching active ✅",
                parse_mode="HTML"
            )


# ─────────────────────────────────────────
# 🎛️ BUTTON HANDLER
# ─────────────────────────────────────────
async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Main callback button handler. Wrapped with full exception logging so
    any crash is visible in Render logs with exact line + traceback.
    """
    try:
        await _button_handler_inner(update, context)
    except Exception as _bh_err:
        import traceback
        logger.error(
            f"[ButtonHandler] UNHANDLED EXCEPTION\n"
            f"  data={getattr(getattr(update, 'callback_query', None), 'data', '?')!r}\n"
            f"  user={getattr(getattr(update, 'callback_query', None), 'from_user', None)}\n"
            f"  error={_bh_err}\n"
            f"{traceback.format_exc()}"
        )
        try:
            q = update.callback_query
            if q:
                await q.answer("⚠️ An error occurred. Please try again.", show_alert=True)
        except Exception:
            pass


async def _button_handler_inner(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # All per-user state accessed via _s(tuser.id).field — no globals needed

    query   = update.callback_query
    data    = query.data if update.callback_query else ""
    chat_id = query.message.chat_id if query and query.message else 0
    logger.debug(f"[ButtonHandler] Received callback: data={data!r} chat_id={chat_id}")
    try:
        await query.answer()
    except Exception as _ans_err:
        logger.warning(f"[ButtonHandler] query.answer() failed: {_ans_err}")

    # ── Register/update user on every interaction ──
    global _current_user_id, _current_plan_badge
    tuser = query.from_user
    user_rec, _ = _get_or_register_user(tuser)
    _downgrade_check_and_stop(tuser.id)
    _current_user_id    = tuser.id
    _current_plan_badge = sub.plan_badge(tuser.id)

    # ── Per-user isolated state for non-admin users ──
    # Admin uses the global user_state; non-admins get their own isolated dict
    if is_admin(tuser.id):
        _btn_state = user_state
    else:
        if "state" not in context.user_data:
            context.user_data["state"] = {}
        _btn_state = context.user_data["state"]
    # NOTE: Bybit credentials are loaded per-call via get_user_creds(tuser.id)
    # — no globals are mutated here. See get_user_creds() for details.


    # ── Pro feature guard ──
    # Block non-admin free users from ALL functional sections.
    # They can only access: main_menu, upgrade_plan, upgrade_request_yes, bot_status,
    # get_my_ip, section_apis, set_api_*, delete_apis, delete_apis_confirm, reset_*
    _FREE_ALLOWED = {
        "main_menu", "upgrade_plan", "upgrade_request_yes",
        "referrals", "contact_support",
        "bot_status", "reset_confirm", "reset_do",
        "section_apis", "set_api_bybit", "set_api_flw", "set_api_paga",
        "set_api_bybit_1", "set_api_bybit_2",
        "delete_apis", "delete_apis_confirm",
        "delete_bybit1_apis", "delete_bybit1_confirm",
        "delete_bybit2_apis", "delete_bybit2_confirm",
        "delete_flw_apis",   "delete_flw_confirm",
        "delete_paga_apis",  "delete_paga_confirm",
    }
    _is_free_allowed = (
        data in _FREE_ALLOWED
        or data.startswith("switch_account_")
        or data.startswith("sc_accept_")
        or data.startswith("sc_reject_")
        or data.startswith("sc_reason_")
    )
    if not is_admin(tuser.id) and not sub.is_pro(tuser.id) and not _is_free_allowed:
        await query.answer(
            "🔒 Upgrade to Pro to access this feature.",
            show_alert=True
        )
        await edit_menu(query,
            "🔒 *Pro Plan Required*\n\nYou need a Pro plan to use this bot.\n\nTap *⬆️ Upgrade Plan* to request access from the admin.",
            main_menu_keyboard(tuser.id)
        )
        return

    # Legacy per-feature guard (still applies for admin-visible toggles)
    if sub.requires_pro(data) and not sub.is_pro(tuser.id) and not is_admin(tuser.id):
        await query.answer(
            "🔒 Pro plan required. Tap Upgrade Plan in the menu.",
            show_alert=True
        )
        return

    # ── 🏠 Main menu ──
    if data == "main_menu":
        # Always refresh plan badge when returning to main menu so upgrades
        # are reflected immediately without needing a redeploy.
        _downgrade_check_and_stop(tuser.id)
        _current_plan_badge = sub.plan_badge(tuser.id)
        await edit_menu(query, main_menu_text(tuser.id), main_menu_keyboard(tuser.id))

    # ── 🌍 Get My IP ──
    elif data == "get_my_ip":
        await query.edit_message_caption(caption="⏳ Fetching public IP...", parse_mode="HTML") \
            if query.message.photo else await query.edit_message_text("⏳ Fetching public IP...")
        import requests as _req
        ip = None
        for svc in ["https://api.ipify.org", "https://ifconfig.me/ip", "https://icanhazip.com"]:
            try:
                ip = _req.get(svc, timeout=5).text.strip()
                if ip: break
            except Exception:
                continue
        txt = (
            f"🌍 <b>Public IP Address</b>\n\n<code>{ip}</code>\n\n"
            "👉 Add this to your Bybit API whitelist if it changed."
        ) if ip else "❌ Could not fetch IP. Try again."

        kb_rows = list(back_main())
        # ── Permanent IP block ──
        # A fixed, non-rotating IP (see bybit.BYBIT_PROXY_URL) — unlike the
        # address above, which is Render's shared, rotating IP and can
        # change on its own. Access is strictly per-user and admin-gated,
        # tied to that user's Pro plan expiry — see db.py's
        # request/approve/reject_permanent_ip.
        if bybit.BYBIT_PROXY_URL:
            permanent_ip_host = bybit.BYBIT_PROXY_URL.split("@")[-1].split(":")[0]
            pip = db.permanent_ip_status(tuser.id)
            if pip["status"] == "approved":
                exp_str = f"until <code>{pip['expires']}</code>" if pip["expires"] else "for the lifetime of your Pro plan"
                txt += (
                    f"\n\n🔒 <b>Permanent IP</b>\n<code>{permanent_ip_host}</code>\n\n"
                    f"✅ Approved and active {exp_str}."
                )
            elif pip["status"] == "pending":
                txt += (
                    f"\n\n🔒 <b>Permanent IP</b>\n<code>{permanent_ip_host}</code>\n\n"
                    f"⏳ Your request is pending admin approval."
                )
            else:
                # "none", "rejected", or "expired"
                note = ""
                if pip["status"] == "rejected":
                    note = "\n\n⚠️ A previous request was declined."
                elif pip["status"] == "expired":
                    note = "\n\n⚠️ A previous approval has expired."
                txt += (
                    f"\n\n🔒 <b>Permanent IP</b>\n<code>{permanent_ip_host}</code>\n\n"
                    f"It's a permanent IP — it won't work without admin approval. "
                    f"Request approval below.{note}"
                )
                kb_rows = [[InlineKeyboardButton("🔒 Request Permanent IP Approval", callback_data="request_permanent_ip")]] + kb_rows

        try:
            await query.edit_message_caption(caption=txt, reply_markup=InlineKeyboardMarkup(kb_rows), parse_mode="HTML")
        except Exception:
            await query.edit_message_text(txt, reply_markup=InlineKeyboardMarkup(kb_rows), parse_mode="HTML")

    # ── 🔒 Request Permanent IP Approval ──
    elif data == "request_permanent_ip":
        db.request_permanent_ip(tuser.id)
        uname = f"@{tuser.username}" if tuser.username else "(no username)"
        badge = sub.plan_badge(tuser.id)
        admin_text = (
            f"🔒 <b>Permanent IP requested</b>\n\n"
            f"User: <code>{tuser.id}</code> {uname}\n"
            f"Plan: {badge}\n\n"
            f"✅ Approve: <code>/approveip {tuser.id}</code>\n"
            f"❌ Reject: <code>/rejectip {tuser.id}</code>"
        )
        for admin_id in list(_admin_chat_ids):
            try:
                await context.bot.send_message(chat_id=admin_id, text=admin_text, parse_mode="HTML")
            except Exception as e:
                logger.warning(f"[PermanentIP] Failed to notify admin {admin_id}: {e}")
        await edit_menu(query,
            "🔒 <b>Request sent</b>\n\nYour Permanent IP request has been sent to the admin — "
            "you'll be notified here once it's reviewed.",
            InlineKeyboardMarkup(back_main())
        )

    # ── 🤖 Auto Resume Agent menu ──
    elif data == "auto_resume_menu":
        ar = db.auto_resume_agent_status(tuser.id)
        kb_rows = []
        if ar["status"] == "approved":
            enabled = db.get_auto_resume_agent_enabled(tuser.id)
            exp_str = f"until <code>{ar['expires']}</code>" if ar["expires"] else "for the lifetime of your Pro plan"
            txt = (
                f"🤖 <b>Auto Resume Agent</b>\n\n"
                f"✅ Approved and active {exp_str}.\n\n"
                f"While <b>ON</b>, whatever you had running (Ad Price Bot, Order Monitor, "
                f"Chat Monitor, Auto-Pay, Buyer Protection, Sell Message) gets automatically "
                f"restarted after every scheduled 2-hour reset — no need to open the bot.\n\n"
                f"Current status: {'🟢 ON' if enabled else '🔴 OFF'}"
            )
            kb_rows.append([InlineKeyboardButton(
                "🔴 Turn OFF" if enabled else "🟢 Turn ON",
                callback_data="toggle_auto_resume_agent"
            )])
        elif ar["status"] == "pending":
            txt = (
                f"🤖 <b>Auto Resume Agent</b>\n\n"
                f"⏳ Your request is pending admin approval."
            )
        else:
            note = ""
            if ar["status"] == "rejected":
                note = "\n\n⚠️ A previous request was declined."
            elif ar["status"] == "expired":
                note = "\n\n⚠️ A previous approval has expired."
            txt = (
                f"🤖 <b>Auto Resume Agent</b>\n\n"
                f"Automatically restarts whatever you had running (Ad Price Bot, Order Monitor, "
                f"Chat Monitor, Auto-Pay, Buyer Protection, Sell Message) after every scheduled "
                f"2-hour reset — without you needing to open the bot.\n\n"
                f"Requires admin approval (tied to your Pro plan, same as Permanent IP).{note}"
            )
            kb_rows.append([InlineKeyboardButton("🤖 Request Auto Resume Agent Approval", callback_data="request_auto_resume_agent")])
        kb_rows += back_main()
        await edit_menu(query, txt, InlineKeyboardMarkup(kb_rows))

    # ── 🤖 Request Auto Resume Agent Approval ──
    elif data == "request_auto_resume_agent":
        db.request_auto_resume_agent(tuser.id)
        uname = f"@{tuser.username}" if tuser.username else "(no username)"
        badge = sub.plan_badge(tuser.id)
        admin_text = (
            f"🤖 <b>Auto Resume Agent requested</b>\n\n"
            f"User: <code>{tuser.id}</code> {uname}\n"
            f"Plan: {badge}\n\n"
            f"✅ Approve: <code>/approveresume {tuser.id}</code>\n"
            f"❌ Reject: <code>/rejectresume {tuser.id}</code>"
        )
        for admin_id in list(_admin_chat_ids):
            try:
                await context.bot.send_message(chat_id=admin_id, text=admin_text, parse_mode="HTML")
            except Exception as e:
                logger.warning(f"[AutoResume] Failed to notify admin {admin_id}: {e}")
        await edit_menu(query,
            "🤖 <b>Request sent</b>\n\nYour Auto Resume Agent request has been sent to the admin — "
            "you'll be notified here once it's reviewed.",
            InlineKeyboardMarkup(back_main())
        )

    # ── 🤖 Toggle Auto Resume Agent on/off ──
    elif data == "toggle_auto_resume_agent":
        currently_on = db.get_auto_resume_agent_enabled(tuser.id)
        db.set_auto_resume_agent_enabled(tuser.id, not currently_on)
        if not currently_on:
            # Just turned it ON — snapshot whatever is running RIGHT NOW so
            # there's something to resume even if the very next event is a
            # reset a moment later, rather than waiting for the next toggle.
            _maybe_snapshot_resume_state(tuser.id)
        await query.answer(f"Auto Resume Agent {'disabled' if currently_on else 'enabled'}.")
        ar = db.auto_resume_agent_status(tuser.id)
        enabled = db.get_auto_resume_agent_enabled(tuser.id)
        exp_str = f"until <code>{ar['expires']}</code>" if ar["expires"] else "for the lifetime of your Pro plan"
        txt = (
            f"🤖 <b>Auto Resume Agent</b>\n\n"
            f"✅ Approved and active {exp_str}.\n\n"
            f"While <b>ON</b>, whatever you had running (Ad Price Bot, Order Monitor, "
            f"Chat Monitor, Auto-Pay, Buyer Protection, Sell Message) gets automatically "
            f"restarted after every scheduled 2-hour reset — no need to open the bot.\n\n"
            f"Current status: {'🟢 ON' if enabled else '🔴 OFF'}"
        )
        kb_rows = [[InlineKeyboardButton(
            "🔴 Turn OFF" if enabled else "🟢 Turn ON",
            callback_data="toggle_auto_resume_agent"
        )]] + back_main()
        await edit_menu(query, txt, InlineKeyboardMarkup(kb_rows))

    # ── 🔑 Switch Account ──
    elif data.startswith("switch_account_"):
        idx      = int(data.split("_")[-1])
        accounts = get_all_accounts()
        # Allow up to 2 slots regardless of env keys — credentials come from DB
        if idx >= max(len(accounts), 2):
            await query.answer("Invalid account", show_alert=True)
            return
        if _s(tuser.id).refresh_running or _s(tuser.id).order_monitor_running:
            await query.answer("⚠️ Stop all running tasks before switching accounts.", show_alert=True)
            return

        # ── PER-USER slot switch — does NOT affect any other user ──
        # NEVER call set_active_account() here — that modifies the global
        # bybit._active_index which is shared across ALL users.

        # ── Save current slot's AD BOT settings before switching ──
        old_slot_str = _get_user_slot_str(tuser.id)
        _s(tuser.id).settings[f"mode_{old_slot_str}"]          = _s(tuser.id).settings.get("mode", "fixed")
        _s(tuser.id).settings[f"increment_{old_slot_str}"]     = _s(tuser.id).settings.get("increment", "0.05")
        _s(tuser.id).settings[f"float_pct_{old_slot_str}"]     = _s(tuser.id).settings.get("float_pct", "")
        _s(tuser.id).settings[f"local_usdt_ref_{old_slot_str}"]= _s(tuser.id).settings.get("local_usdt_ref", "")
        _s(tuser.id).settings[f"interval_{old_slot_str}"]      = _s(tuser.id).settings.get("interval", 2)
        _save_settings(tuser.id)   # persist before slot change

        _s(tuser.id).selected_slot = idx   # only this user changes
        new_slot_str = _get_user_slot_str(tuser.id)

        # Clear volatile order/ad data (other users are untouched)
        _s(tuser.id).ad_data.clear()
        _s(tuser.id).seen_order_ids.clear(); _s(tuser.id).paid_order_ids.clear()
        _s(tuser.id).seen_sell_ids.clear();  _s(tuser.id).released_ids.clear()

        # ── Restore new slot's saved AD BOT settings (do NOT overwrite with defaults) ──
        _s(tuser.id).settings["ad_id"]          = _s(tuser.id).settings.get(f"ad_id_{new_slot_str}", "")
        _s(tuser.id).settings["bybit_uid"]      = _s(tuser.id).settings.get(f"bybit_uid_{new_slot_str}", "")
        _s(tuser.id).settings["mode"]           = _s(tuser.id).settings.get(f"mode_{new_slot_str}", "fixed")
        _s(tuser.id).settings["increment"]      = _s(tuser.id).settings.get(f"increment_{new_slot_str}", "0.05")
        _s(tuser.id).settings["float_pct"]      = _s(tuser.id).settings.get(f"float_pct_{new_slot_str}", "")
        _s(tuser.id).settings["local_usdt_ref"] = _s(tuser.id).settings.get(f"local_usdt_ref_{new_slot_str}", "")
        _s(tuser.id).settings["interval"]       = _s(tuser.id).settings.get(f"interval_{new_slot_str}", 2)

        acct_label = accounts[idx]["label"] if idx < len(accounts) else f"Account {idx + 1}"
        logger.info(f"[Slot] User {tuser.id} switched to slot {idx+1} ({acct_label}) — other users unaffected")
        await edit_menu(query,
            f"✅ <b>Switched to {acct_label}</b>\n\nYour session cleared.\n\n" + main_menu_text(tuser.id),
            main_menu_keyboard(tuser.id)
        )

    # ── Section navigations ──
    elif data == "section_ads":
        _sess_ads = _s(tuser.id)
        if _sess_ads.editing_slot >= len(_sess_ads.extra_ad_slots):
            _sess_ads.editing_slot = -1   # guard against a stale index if a slot was removed elsewhere
        await edit_menu(query, ads_section_text(tuser.id), ads_section_keyboard(tuser.id))

    elif data == "section_orders":
        await edit_menu(query, orders_section_text(tuser.id), orders_section_keyboard(tuser.id))

    elif data == "section_autopay":
        await edit_menu(query, autopay_section_text(tuser.id), autopay_section_keyboard(tuser.id))

    # ── 📡 Bot Status ──
    elif data == "bot_status":
        done, total, bar = setup_progress(tuser.id)
        r_status = f"🟢 Running | `{str(_s(tuser.id).current_price) if _s(tuser.id).current_price else _s(tuser.id).ad_data.get('price','—')}`" \
                   if _s(tuser.id).refresh_running else "🔴 Stopped"
        o_status = "🔔 Active — every 10s" if _s(tuser.id).order_monitor_running else "🔕 Stopped"
        bp_s = f"🛡 ON ({_s(tuser.id).buyer_protection_mins}min)" if _s(tuser.id).buyer_protection_on else "🛡 OFF"
        nm_s = "🔍 ON" if _s(tuser.id).name_match_enabled else "🔍 OFF"
        txt = (
            f"📡 <b>Bot Status</b>\n\n"
            f"🔑 Active: <b>{(get_all_accounts()[_s(tuser.id).selected_slot] if get_all_accounts() and _s(tuser.id).selected_slot < len(get_all_accounts()) else (get_all_accounts()[0] if get_all_accounts() else {'label': f'Account {_s(tuser.id).selected_slot + 1}'}))['label']}</b>\n"
            f"Setup: {bar} <code>{done}/{total}</code>\n\n"
            f"📊 Price Bot: {r_status}\n"
            f"📦 Order Monitor: {o_status}\n"
            f"💳 Auto-Pay: {'ON' if _s(tuser.id).auto_pay_enabled else 'OFF'}\n"
            f"💸 FLW Pay: {'ON' if _s(tuser.id).flw_pay_enabled else 'OFF'}\n"
            f"{bp_s} | {nm_s}\n\n"
            f"🆔 Ad: <code>{_s(tuser.id).settings.get('ad_id') or 'Not set'}</code>\n"
            f"🔀 Mode: <code>{_mode_display_label(_s(tuser.id).settings.get('mode','fixed'))}</code>\n"
            f"⏱ Interval: <code>{_s(tuser.id).settings.get('interval',2)} min</code>\n\n"
            f"BUY seen: <code>{len(_s(tuser.id).seen_order_ids)}</code> | Paid: <code>{len(_s(tuser.id).paid_order_ids)}</code>\n"
            f"SELL seen: <code>{len(_s(tuser.id).seen_sell_ids)}</code> | Released: <code>{len(_s(tuser.id).released_ids)}</code>"
        )
        await edit_menu(query, txt, InlineKeyboardMarkup(back_main()))

    # ── 🔁 Reset confirm ──
    elif data == "reset_confirm":
        await edit_menu(query,
            "⚠️ *Reset Session?*\n\nThis clears all settings and stops all running tasks.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Yes, Reset", callback_data="reset_do")],
                [InlineKeyboardButton("❌ Cancel",     callback_data="main_menu")],
            ])
        )

    elif data == "reset_do":
        _s(tuser.id).refresh_running = False; _s(tuser.id).order_monitor_running = False
        _s(tuser.id).auto_pay_enabled = False; _s(tuser.id).flw_pay_enabled = False; _s(tuser.id).paga_pay_enabled = False
        _s(tuser.id).buyer_protection_on = False; _s(tuser.id).name_match_enabled = False
        _s(tuser.id).chat_monitor_enabled = False
        if _s(tuser.id).chat_monitor_task:
            _s(tuser.id).chat_monitor_task.cancel()
            _s(tuser.id).chat_monitor_task = None
        _s(tuser.id).seen_chat_msgs.clear()
        _s(tuser.id).reply_state.clear()
        _s(tuser.id).order_msg_ids.clear()
        _s(tuser.id).my_account_id = ""
        _s(tuser.id).my_nick       = ""
        if _s(tuser.id).refresh_task:      _s(tuser.id).refresh_task.cancel();      _s(tuser.id).refresh_task = None
        if _s(tuser.id).order_monitor_task: _s(tuser.id).order_monitor_task.cancel(); _s(tuser.id).order_monitor_task = None
        _s(tuser.id).current_price = Decimal("0"); _s(tuser.id).ad_data.clear()
        _s(tuser.id).seen_order_ids = set(); _s(tuser.id).paid_order_ids = set()
        _s(tuser.id).seen_sell_ids = set(); _s(tuser.id).released_ids = set()
        _s(tuser.id).sell_msg_enabled = False   # message text + count are saved settings — kept
        # Reset ONLY this user's slot — NOT global
        _s(tuser.id).selected_slot = 0
        for k, v in [("ad_id",""),("bybit_uid",""),("mode","fixed"),
                     ("increment","0.05"),("float_pct",""),("local_usdt_ref",""),("interval",2)]:
            _s(tuser.id).settings[k] = v
        _s(tuser.id).settings.pop("manage_ad_id",   None)
        _s(tuser.id).settings.pop("manage_ad_data", None)
        _s(tuser.id).settings.pop("post_ad_qty",    None)
        await edit_menu(query,
            "✅ *Session reset!* All settings cleared.\n\nTap /menu to start fresh.",
            InlineKeyboardMarkup(back_main())
        )

    # ── ℹ️ Auto-pay info ──
    elif data == "autopay_info":
        await edit_menu(query,
            "ℹ️ *How Auto-Pay Works*\n\n"
            "1. Order Monitor must be running\n"
            "2. New BUY order arrives → bot waits 5 seconds\n"
            "3. Reads full order and payment details\n"
            "4. Marks the order as paid on Bybit automatically\n"
            "5. 🛡 If Buyer Protection is ON and seller release time ≥ threshold,\n"
            "   bot also sends a warning message to the seller\n"
            "6. 🔍 If Name Match is ON and account info is missing,\n"
            "   bot marks paid + tells seller to cancel\n\n"
            "⚠️ Ensure you have funds to cover orders before enabling.",
            InlineKeyboardMarkup(back_section("section_autopay"))
        )

    # ── ℹ️ FLW info ──
    elif data == "flw_info":
        await edit_menu(query,
            "ℹ️ *How Flutterwave Auto-Pay Works*\n\n"
            "1. Order Monitor must be running\n"
            "2. New BUY order → bot waits 5 seconds\n"
            "3. 🔍 Name Match: if account info missing → mark paid + ask seller to cancel\n"
            "4. 🛡 Buyer Protection: if seller release time ≥ threshold → mark paid + warn seller (no FLW transfer)\n"
            "5. Verifies seller's bank account via Flutterwave\n"
            "6. Sends NGN transfer\n"
            "7. Polls status up to 60s — if SUCCESSFUL → marks Bybit order paid\n\n"
            "⚠️ Cannot run with Bybit Auto-Pay simultaneously.\n"
            "⚠️ Keep enough NGN balance on Flutterwave.",
            InlineKeyboardMarkup(back_section("section_autopay"))
        )

    # ── 🛡 Buyer Protection menu ──
    elif data == "buyer_protection_menu":
        await edit_menu(query, buyer_protection_menu_text(tuser.id), buyer_protection_menu_keyboard(tuser.id))

    elif data == "toggle_buyer_protection":
        _s(tuser.id).buyer_protection_on = not _s(tuser.id).buyer_protection_on
        _maybe_snapshot_resume_state(tuser.id)
        status = "✅ ON" if _s(tuser.id).buyer_protection_on else "❌ OFF"
        await edit_menu(query,
            f"🛡 <b>Buyer Protection {status}</b>\n\nThreshold: <code>{_s(tuser.id).buyer_protection_mins} min</code>\n\n"
            + buyer_protection_menu_text(tuser.id),
            buyer_protection_menu_keyboard(tuser.id)
        )

    elif data.startswith("bp_set_") and data != "bp_set_custom":
        mins = int(data.split("_")[-1])
        _s(tuser.id).buyer_protection_mins = mins
        await edit_menu(query,
            f"✅ <b>Buyer Protection threshold set to <code>{mins} min</code></b>\n\n" + buyer_protection_menu_text(tuser.id),
            buyer_protection_menu_keyboard(tuser.id)
        )

    elif data == "bp_set_custom":
        _btn_state["action"]       = "bp_custom_threshold"
        _btn_state["prev_section"] = "buyer_protection_menu"
        await edit_menu(query,
            f"✏️ <b>Custom Buyer Protection Threshold</b>\n\n"
            f"Current: <code>{_s(tuser.id).buyer_protection_mins} min</code>\n\n"
            "Send the number of minutes you want to use as the threshold.\n"
            "Example: `25`",
            InlineKeyboardMarkup(back_section("section_autopay"))
        )

    # ── 🔍 Name Match toggle ──
    elif data == "toggle_name_match":
        _s(tuser.id).name_match_enabled = not _s(tuser.id).name_match_enabled
        _maybe_snapshot_resume_state(tuser.id)
        status = "✅ ON" if _s(tuser.id).name_match_enabled else "❌ OFF"
        await edit_menu(query,
            f"🔍 <b>Name Match {status}</b>\n\n"
            + ("When enabled, if the bot detects no account name or account number "
               "on a BUY order, it will:\n\n"
               "  • Mark the order as paid on Bybit\n"
               "  • Tell the seller to request a cancel\n"
               "  • Skip Flutterwave transfer entirely\n\n"
               if _s(tuser.id).name_match_enabled else
               "Name Match is now disabled.\n\n")
            + autopay_section_text(tuser.id),
            autopay_section_keyboard(tuser.id)
        )

    # ── 💳 Toggle Auto-Pay ──
    elif data == "toggle_auto_pay":
        if not _s(tuser.id).auto_pay_enabled and (_any_ad_running(_s(tuser.id)) or _ad_engines_on(_s(tuser.id))):
            await edit_menu(query,
                "⚠️ <b>Cannot turn on Auto-Pay</b>\n\n"
                "The <b>Ad Price Bot</b> is running (or its Auto Pay / Send Message is on). "
                "Stop it first — Auto-Pay can't run alongside it.",
                InlineKeyboardMarkup(back_section("section_autopay")))
            return
        _s(tuser.id).auto_pay_enabled = not _s(tuser.id).auto_pay_enabled
        if _s(tuser.id).auto_pay_enabled and _s(tuser.id).flw_pay_enabled:
            _s(tuser.id).flw_pay_enabled = False
        if _s(tuser.id).auto_pay_enabled and _s(tuser.id).paga_pay_enabled:
            _s(tuser.id).paga_pay_enabled = False
        _maybe_snapshot_resume_state(tuser.id)
        await edit_menu(query, autopay_section_text(tuser.id), autopay_section_keyboard(tuser.id))

    # ── 🟢 Toggle Flutterwave Pay ──
    elif data == "toggle_flw_pay":
        if not _s(tuser.id).flw_pay_enabled and (_any_ad_running(_s(tuser.id)) or _ad_engines_on(_s(tuser.id))):
            await edit_menu(query,
                "⚠️ <b>Cannot turn on Auto-Pay</b>\n\n"
                "The <b>Ad Price Bot</b> is running (or its Auto Pay / Send Message is on). "
                "Stop it first — Auto-Pay can't run alongside it.",
                InlineKeyboardMarkup(back_section("section_autopay")))
            return
        if not _s(tuser.id).flw_pay_enabled:
            # All users (including admin) must have all 3 FLW keys in DB
            _flw_ready = all(db.get_api(tuser.id, k) for k in (
                "flw_public_key", "flw_secret_hash", "flw_secret_key"
            ))
            if not _flw_ready:
                await query.answer(
                    "❌ Flutterwave API incomplete. Go to 🔑 Set APIs → Set Flutterwave API and enter all 3 credentials.",
                    show_alert=True
                )
                return
        _s(tuser.id).flw_pay_enabled = not _s(tuser.id).flw_pay_enabled
        if _s(tuser.id).flw_pay_enabled and _s(tuser.id).auto_pay_enabled:
            _s(tuser.id).auto_pay_enabled = False
        if _s(tuser.id).flw_pay_enabled and _s(tuser.id).paga_pay_enabled:
            _s(tuser.id).paga_pay_enabled = False
        _maybe_snapshot_resume_state(tuser.id)
        await edit_menu(query, autopay_section_text(tuser.id), autopay_section_keyboard(tuser.id))

    # ── 🟡 Toggle Paga Pay ──
    elif data == "toggle_paga_pay":
        if not _s(tuser.id).paga_pay_enabled and (_any_ad_running(_s(tuser.id)) or _ad_engines_on(_s(tuser.id))):
            await edit_menu(query,
                "⚠️ <b>Cannot turn on Paga Pay</b>\n\n"
                "The <b>Ad Price Bot</b> is running (or its Auto Pay / Send Message is on). "
                "Stop it first — Auto-Pay can't run alongside it.",
                InlineKeyboardMarkup(back_section("section_autopay")))
            return
        if not _s(tuser.id).paga_pay_enabled:
            _paga_key = db.get_api(tuser.id, "paga_principal")
            if not _paga_key:
                await query.answer(
                    "❌ No Paga API saved. Go to 🔑 Set APIs → Set Paga API first.",
                    show_alert=True
                )
                return
        _s(tuser.id).paga_pay_enabled = not _s(tuser.id).paga_pay_enabled
        if _s(tuser.id).paga_pay_enabled and _s(tuser.id).auto_pay_enabled:
            _s(tuser.id).auto_pay_enabled = False
        if _s(tuser.id).paga_pay_enabled and _s(tuser.id).flw_pay_enabled:
            _s(tuser.id).flw_pay_enabled = False
        _maybe_snapshot_resume_state(tuser.id)
        await edit_menu(query, autopay_section_text(tuser.id), autopay_section_keyboard(tuser.id))

    # ── ℹ️ Paga info ──
    elif data == "paga_info":
        await edit_menu(query,
            "ℹ️ *How Paga Auto-Pay Works*\n\n"
            "1. Order Monitor must be running\n"
            "2. New BUY order → bot waits 5 seconds\n"
            "3. 🔍 Name Match: if account info missing → mark paid + ask seller to cancel\n"
            "4. 🛡 Buyer Protection: if seller release time ≥ threshold → mark paid + warn seller (no Paga transfer)\n"
            "5. Fetches bank UUID from Paga's bank list\n"
            "6. Validates seller's bank account via Paga\n"
            "7. Sends NGN transfer via Paga depositToBank\n"
            "8. If successful → marks Bybit order paid\n"
            "9. Paga webhook notifies you in Telegram of transfer status\n\n"
            "⚠️ Only ONE of Bybit, Flutterwave, or Paga can be active at a time.\n"
            "⚠️ Keep enough NGN balance on your Paga business account.\n"
            "⚠️ Whitelist your Render IP on Paga dashboard → Settings → IP Whitelist.",
            InlineKeyboardMarkup(back_section("section_autopay"))
        )

    # ── ✏️ Set Sender Name ──
    elif data == "set_sender_name":
        _btn_state["action"]       = "sender_name"
        _btn_state["prev_section"] = "section_autopay"
        cur = _s(tuser.id).settings.get("sender_name", "Not set")
        await edit_menu(query,
            f"✏️ <b>Set Your Sender Name</b>\n\nCurrent: <code>{cur}</code>\n\n"
            "This name appears in the Flutterwave transfer narration:\n"
            f"<code>[Your Name] payment to [Receiver Name]</code>\n\n"
            "Send your full name — e.g. `Akinrinade Akinniyi`",
            InlineKeyboardMarkup(back_section("section_autopay"))
        )

    # ── 📋 View Unpaid Orders ──
    elif data == "view_unpaid_orders":
        if not _s(tuser.id).unpaid_log:
            await edit_menu(query,
                "📋 *Unpaid Orders*\n\nNo unpaid orders recorded this session. ✅",
                InlineKeyboardMarkup([
                    [InlineKeyboardButton("🗑 Clear Log", callback_data="clear_unpaid_log")],
                    *back_section("section_autopay")
                ])
            )
            return
        lines = [f"📋 *Unpaid Orders ({len(_s(tuser.id).unpaid_log)}):*\n"]
        for i, entry in enumerate(_s(tuser.id).unpaid_log[-20:], 1):
            lines.append(
                f"<b>{i}.</b> <code>{entry['order_id']}</code>\n"
                f"  👤 <code>{entry.get('account_no','—')}</code> ({entry.get('bank','—')})\n"
                f"  💵 <code>{entry.get('amount',0):,.2f} NGN</code>\n"
                f"  ❌ {entry.get('reason','Unknown')}\n"
                f"  🕐 {entry.get('timestamp','')}\n"
            )
        msg = "\n".join(lines)
        if len(msg) > 4000: msg = msg[:4000] + "\n...(truncated)"
        await edit_menu(query, msg,
            InlineKeyboardMarkup([
                [InlineKeyboardButton("🗑 Clear Log", callback_data="clear_unpaid_log")],
                *back_section("section_autopay")
            ])
        )

    elif data == "clear_unpaid_log":
        _s(tuser.id).unpaid_log.clear()
        await edit_menu(query, "✅ Unpaid orders log cleared.", InlineKeyboardMarkup(back_section("section_autopay")))

    # ── 📊 View Buy Volume Analytics (24h) ──
    elif data == "view_buy_volume":
        sess_bv = _s(tuser.id)
        lines_bv = sess_bv.get_buy_volume_lines()
        secs_left = sess_bv.buy_volume_reset_in_seconds()
        hrs_left  = secs_left // 3600
        mins_left = (secs_left % 3600) // 60
        if not lines_bv:
            body = "No buy orders recorded in the current 24h window yet."
        else:
            body = "<code>" + "\n".join(lines_bv) + "</code>"
        await edit_menu(query,
            f"📊 <b>Buy Volume — 24h Window</b>\n\n"
            f"{body}\n\n"
            f"⏱ Window resets in <b>{hrs_left}h {mins_left}m</b>\n\n"
            f"<i>Coin quantities only (not fiat) — total volume you've bought "
            f"across all accepted/auto-paid buy orders in this window. "
            f"Not affected by the scheduled session reset.</i>",
            InlineKeyboardMarkup(back_section("section_autopay"))
        )

    # ── 💬 Toggle Chat Monitor ──
    elif data == "toggle_chat_monitor":
        if _s(tuser.id).chat_monitor_enabled:
            _s(tuser.id).chat_monitor_enabled = False
            if _s(tuser.id).chat_monitor_task:
                _s(tuser.id).chat_monitor_task.cancel()
                _s(tuser.id).chat_monitor_task = None
            _maybe_snapshot_resume_state(tuser.id)
            await edit_menu(query,
                "💬 *Chat Monitor stopped.*\n\n" + orders_section_text(tuser.id),
                orders_section_keyboard(tuser.id)
            )
        else:
            # Conflict guard: block chat monitor while ANY ad auto-update is running
            if _any_ad_running(_s(tuser.id)):
                await edit_menu(query,
                    "⚠️ <b>Cannot start Chat Monitor</b>\n\n"
                    "<b>Ad Auto-Update</b> is currently running.\n\n"
                    "Running both simultaneously overloads the bot and causes delays "
                    "for all users.\n\n"
                    "Please stop Auto-Update first, then start Chat Monitor.",
                    InlineKeyboardMarkup(back_section("section_orders"))
                )
                return
            # Set flag BEFORE creating task so UI reflects it immediately
            _s(tuser.id).chat_monitor_enabled = True
            _s(tuser.id).chat_monitor_task = asyncio.create_task(
                chat_monitor_loop(context.bot, chat_id)
            )
            _maybe_snapshot_resume_state(tuser.id)
            await edit_menu(query,
                "💬 *Chat Monitor started!*\nPolling Bybit order chats every 8 seconds.\n\n"
                + orders_section_text(tuser.id),
                orders_section_keyboard(tuser.id)
            )

    # ── ↩️ Chat Reply — set reply state ──
    elif data.startswith("chatreply_"):
        # Format: chatreply_{order_id}_{nick}
        parts    = data.split("_", 2)
        order_id = parts[1] if len(parts) > 1 else ""
        nick     = parts[2] if len(parts) > 2 else "counterparty"
        _s(tuser.id).reply_state[chat_id] = {"order_id": order_id, "nick": nick}
        _btn_state["action"]       = "chat_reply"
        _btn_state["prev_section"] = "section_orders"
        try:
            await query.edit_message_reply_markup(reply_markup=InlineKeyboardMarkup([]))
        except Exception:
            pass
        await context.bot.send_message(
            chat_id=chat_id,
            text=(
                f"↩️ <b>Reply to {nick}</b>\n"
                f"Order: <code>{order_id}</code>\n\n"
                "Type your message and send it.\n"
                "_Tap ❌ Cancel to cancel._"
            ),
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("❌ Cancel Reply", callback_data="cancel_chat_reply")
            ]]),
            parse_mode="HTML"
        )

    # ── ❌ Cancel Chat Reply ──
    elif data == "cancel_chat_reply":
        _s(tuser.id).reply_state.pop(chat_id, None)
        _btn_state["action"] = None
        await context.bot.send_message(
            chat_id=chat_id,
            text="❌ Reply cancelled.",
        )

    # ── 🔔 Toggle Order Monitor ──
    elif data == "toggle_order_monitor":
        if _s(tuser.id).order_monitor_running:
            _s(tuser.id).order_monitor_running = False
            if _s(tuser.id).order_monitor_task:
                _s(tuser.id).order_monitor_task.cancel()
                _s(tuser.id).order_monitor_task = None
            _maybe_snapshot_resume_state(tuser.id)
            await edit_menu(query,
                "🔕 *Order monitoring stopped.*\n\n" + orders_section_text(tuser.id),
                orders_section_keyboard(tuser.id)
            )
        else:
            # Conflict guard: block order monitor while ANY ad auto-update is running
            if _ad_engines_on(_s(tuser.id)):
                await edit_menu(query,
                    "⚠️ <b>Cannot start Order Monitor</b>\n\n"
                    "The <b>Ad Price Bot's Auto Pay / Send Message</b> is currently ON and already "
                    "handles new BUY orders.\n\n"
                    "Turn it off in the Ad Price Bot menu first, then start Order Monitor.",
                    InlineKeyboardMarkup(back_section("section_orders"))
                )
                return
            if _any_ad_running(_s(tuser.id)):
                await edit_menu(query,
                    "⚠️ <b>Cannot start Order Monitor</b>\n\n"
                    "<b>Ad Auto-Update</b> is currently running.\n\n"
                    "Running both simultaneously overloads the bot and causes delays "
                    "for all users.\n\n"
                    "Please stop Auto-Update first, then start Order Monitor.",
                    InlineKeyboardMarkup(back_section("section_orders"))
                )
                return
            _s(tuser.id).order_monitor_task = asyncio.create_task(
                order_monitor_loop(context.bot, chat_id)
            )
            # _s(tuser.id).order_monitor_running is set to True inside the loop itself,
            # but we set it here immediately so the UI reflects it instantly
            _s(tuser.id).order_monitor_running = True
            _maybe_snapshot_resume_state(tuser.id)
            await edit_menu(query,
                "🔔 *Order monitoring started!*\nChecking every 10 seconds.\n\n"
                + orders_section_text(tuser.id),
                orders_section_keyboard(tuser.id)
            )

    # ── 📋 Check Orders Now ──
    elif data == "check_orders_now":
        await edit_menu(query, "⏳ Checking for orders...", orders_section_keyboard(tuser.id))
        result   = await asyncio.get_event_loop().run_in_executor(None, partial(get_pending_orders, creds=get_user_creds(tuser.id)))
        ret_code = result.get("retCode", result.get("ret_code",-1))
        if ret_code == 0:
            items = result.get("result",{}).get("items",[])
            txt   = f"📦 Found `{len(items)}` active order(s)." if items else "📦 No active orders at this time."
        else:
            txt = f"❌ `{result.get('retMsg','')}`"
        await edit_menu(query, txt + "\n\n" + orders_section_text(tuser.id), orders_section_keyboard(tuser.id))

    # ── 📈 Check Sell Price (USDT market scan, runs in the background) ──
    elif data == "check_sell_price":
        await edit_menu(query,
            "📈 <b>Check Sell Price (USDT)</b>\n\n"
            "Scans the live USDT market (side 1, ranks 1-300), finds merchants with the most "
            "completed orders in the last 30 days, and shows the top 10 prices they are "
            "advertising — from highest down.\n\n"
            "The scan runs in the background; the result is sent as a new message.\n\n"
            "Which market?",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("🇳🇬 USDT / NGN", callback_data="sell_price_scan_NGN"),
                 InlineKeyboardButton("💵 USDT / USD", callback_data="sell_price_scan_USD")],
                *back_section("section_orders"),
            ]))

    elif data in ("sell_price_scan_NGN", "sell_price_scan_USD"):
        _cur = data.rsplit("_", 1)[1]
        _st = _sell_scan_state.setdefault(tuser.id, {"running": False, "last": 0})
        _wait = SELL_SCAN_COOLDOWN_SECS - (datetime.now().timestamp() - _st["last"])
        if _st["running"]:
            _msg = "⏳ A scan is already running — the result will arrive here shortly."
        elif _wait > 0:
            _msg = f"⏱ Please wait <code>{int(_wait)+1}s</code> before scanning again (keeps your API safe)."
        else:
            _st["running"] = True
            asyncio.create_task(_run_sell_price_scan(context.bot, tuser.id, _cur))
            _msg = (f"⏳ <b>Scanning USDT/{_cur}…</b>\nThis runs in the background — "
                    "I'll send the result as a new message in a few seconds.")
        await edit_menu(query, _msg + "\n\n" + orders_section_text(tuser.id), orders_section_keyboard(tuser.id))

    # ── 🗑 Clear Seen Orders ──
    elif data == "clear_seen_orders":
        _s(tuser.id).seen_order_ids.clear(); _s(tuser.id).seen_sell_ids.clear()
        await edit_menu(query,
            "✅ All seen orders cleared. Bot will re-notify on next check.\n\n" + orders_section_text(tuser.id),
            orders_section_keyboard(tuser.id)
        )

    # ── 💳 Ad Price Bot: Auto Pay (1-minute safe mode) ──
    elif data == "toggle_ad_autopay":
        _sa = _s(tuser.id)
        if not _sa.ad_autopay_enabled and _main_order_flow_on(_sa):
            await edit_menu(query,
                "⚠️ <b>Cannot turn on Ad Auto Pay</b>\n\n"
                "<b>Order Monitor / Auto-Pay</b> from the main menu is currently ON, "
                "and both would handle the same orders.\n\n"
                "Turn that off first, then switch Ad Auto Pay on.",
                InlineKeyboardMarkup(back_section("section_ads")))
            return
        _sa.ad_autopay_enabled = not _sa.ad_autopay_enabled
        if _sa.ad_autopay_enabled:
            _ensure_ad_order_engine(context.bot, tuser.id)
        else:
            _stop_ad_order_engine_if_idle(tuser.id)
        _maybe_snapshot_resume_state(tuser.id)
        _note = ("🟢 <b>Ad Auto Pay ON</b> — new BUY orders are sent to you and marked paid, "
                 "checked once every 1 minute.\n\n") if _sa.ad_autopay_enabled else "⚪ <b>Ad Auto Pay OFF</b>\n\n"
        await edit_menu(query, _note + ads_section_text(tuser.id), ads_section_keyboard(tuser.id))

    # ── ✉️ Ad Price Bot: Send Message menu ──
    elif data == "ad_sendmsg_menu":
        await edit_menu(query, ad_sendmsg_text(tuser.id), ad_sendmsg_keyboard(tuser.id))

    elif data == "toggle_ad_sendmsg":
        _sa = _s(tuser.id)
        if not _sa.ad_sendmsg_enabled:
            if not _ad_any_msg(_sa):
                await edit_menu(query,
                    "⚠️ <b>No message saved yet</b>\n\nSet the NGN and/or USD message first, then turn Send Message on.\n\n"
                    + ad_sendmsg_text(tuser.id), ad_sendmsg_keyboard(tuser.id))
                return
            if _main_order_flow_on(_sa):
                await edit_menu(query,
                    "⚠️ <b>Cannot turn on Send Message</b>\n\n"
                    "<b>Order Monitor / Auto-Pay</b> from the main menu is currently ON, "
                    "and both would handle the same orders.\n\n"
                    "Turn that off first, then switch Send Message on.",
                    InlineKeyboardMarkup(back_section("ad_sendmsg_menu")))
                return
        _sa.ad_sendmsg_enabled = not _sa.ad_sendmsg_enabled
        if _sa.ad_sendmsg_enabled:
            _ensure_ad_order_engine(context.bot, tuser.id)
        else:
            _stop_ad_order_engine_if_idle(tuser.id)
        _maybe_snapshot_resume_state(tuser.id)
        await edit_menu(query, ad_sendmsg_text(tuser.id), ad_sendmsg_keyboard(tuser.id))

    elif data in ("set_ad_msg_ngn", "set_ad_msg_usd"):
        _cur_code = data.rsplit("_", 1)[1].upper()
        _btn_state["action"]       = f"ad_msg_text_{_cur_code.lower()}"
        _btn_state["prev_section"] = "ad_sendmsg_menu"
        _cur = _ad_msg_text(_s(tuser.id), _cur_code)
        await edit_menu(query,
            f"✏️ <b>{'Rewrite' if _cur else 'Set'} {_cur_code} Message</b>\n\n"
            + (f"Current:\n<i>{_esc(_cur)}</i>\n\n" if _cur else "")
            + f"Send the message to deliver to the seller on every new <b>{_cur_code}</b> BUY order "
              f"(max {AD_MSG_MAX_LEN} characters).",
            InlineKeyboardMarkup(back_section("ad_sendmsg_menu")))

    elif data in ("reset_ad_msg_ngn", "reset_ad_msg_usd"):
        _cur_code = data.rsplit("_", 1)[1].upper()
        _sa = _s(tuser.id)
        _sa.settings[_AD_MSG_KEYS[_cur_code]] = ""
        _off_note = ""
        if _sa.ad_sendmsg_enabled and not _ad_any_msg(_sa):
            _sa.ad_sendmsg_enabled = False
            _stop_ad_order_engine_if_idle(tuser.id)
            _off_note = " Send Message was turned OFF because there is nothing left to send."
        _save_settings(tuser.id)
        _maybe_snapshot_resume_state(tuser.id)
        await edit_menu(query,
            f"♻️ <b>{_cur_code} message reset.</b>{_off_note}\n\n" + ad_sendmsg_text(tuser.id),
            ad_sendmsg_keyboard(tuser.id))

    # ── ✉️ Toggle Sell Msg ──
    elif data == "toggle_sell_msg":
        _s(tuser.id).sell_msg_enabled = not _s(tuser.id).sell_msg_enabled
        _maybe_snapshot_resume_state(tuser.id)
        await edit_menu(query, orders_section_text(tuser.id), orders_section_keyboard(tuser.id))

    # ── ✏️ Set Sell Message ──
    elif data == "set_sell_msg":
        _btn_state["action"]       = "sell_custom_msg"
        _btn_state["prev_section"] = "section_orders"
        cur = _s(tuser.id).sell_custom_msg[:80] + "..." if len(_s(tuser.id).sell_custom_msg) > 80 else _s(tuser.id).sell_custom_msg
        await edit_menu(query,
            f"✏️ <b>Set Sell Order Message</b>\n\nCurrent:\n_{cur}_\n\n"
            "Send your new custom message to send to buyers on SELL orders.",
            InlineKeyboardMarkup(back_section("section_orders"))
        )

    # ── 🔢 Set Message Count ──
    elif data == "set_sell_msg_count":
        _btn_state["action"]       = "sell_msg_count"
        _btn_state["prev_section"] = "section_orders"
        await edit_menu(query,
            f"🔢 <b>Set Message Count</b>\n\nCurrent: <code>{_s(tuser.id).sell_msg_count}x</code>\n\n"
            "How many times to send to buyer? (1–5)",
            InlineKeyboardMarkup(back_section("section_orders"))
        )

    # ── 🪞 USDT AD2 / USDT AD3 (hidden dedicated slots) ──
    elif data in ("usdt_ad2_menu", "usdt_ad3_menu"):
        sess = _s(tuser.id)
        which_idx = -2 if data == "usdt_ad2_menu" else -3
        if which_idx == -3 and not (sess.usdt_ad2 and sess.usdt_ad2["settings"].get("ad_id")):
            await query.answer("Set up USDT AD2 first.", show_alert=True)
            return
        _usdt_dedicated_slot(sess, which_idx)   # creates it (mode locked to ad_copy) on first open
        sess.editing_slot = which_idx
        await edit_menu(query, ads_section_text(tuser.id), ads_section_keyboard(tuser.id))

    # ── 🆔 Set Ad ID ──
    elif data == "set_ad_id":
        _btn_state["action"]       = "ad_id"
        _btn_state["prev_section"] = "section_ads"
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        if slot_idx == -1:
            slot_str = _get_user_slot_str(tuser.id)
            cur = (
                sess.settings.get(f"ad_id_{slot_str}", "")
                or sess.settings.get("ad_id", "")
                or "Not set"
            )
            label = f"Account {slot_str}"
        else:
            cur = _ad_settings(sess, slot_idx).get("ad_id", "") or "Not set"
            label = _ad_slot_label(slot_idx)
        await edit_menu(query,
            f"🆔 <b>Set Ad ID — {label}</b>\n\nCurrent: <code>{_esc(cur)}</code>\n\n"
            "Send your Bybit Ad ID.\n💡 Use 📃 My Ads List to find it.\n\n"
            "Example: `2040156088201854976`",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── 👤 Set UID ──
    elif data == "set_uid":
        _btn_state["action"]       = "bybit_uid"
        _btn_state["prev_section"] = "section_ads"
        slot_str = _get_user_slot_str(tuser.id)
        # Read the slot-keyed value first (what ads_section_text displays),
        # fall back to the generic key for backwards compatibility
        cur = (
            _s(tuser.id).settings.get(f"bybit_uid_{slot_str}", "")
            or _s(tuser.id).settings.get("bybit_uid", "")
            or "Not set"
        )
        await edit_menu(query,
            f"👤 <b>Set Bybit UID — Account {slot_str}</b>\n\nCurrent: <code>{_esc(cur)}</code>\n\n"
            "Bybit App → Profile → copy UID under your username.\n\n"
            "Example: `520097760`",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── 🗑 Delete UID ──
    elif data == "delete_uid":
        slot_str = _get_user_slot_str(tuser.id)
        cur = (
            _s(tuser.id).settings.get(f"bybit_uid_{slot_str}", "")
            or _s(tuser.id).settings.get("bybit_uid", "")
            or "Not set"
        )
        await edit_menu(query,
            f"🗑 <b>Delete UID — Account {slot_str}</b>\n\n"
            f"Current UID: <code>{_esc(cur)}</code>\n\n"
            f"This removes the UID for Account {slot_str} only.\n"
            f"Other accounts and users are not affected.\n\n"
            f"Tap confirm to delete.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Yes, Delete UID", callback_data="delete_uid_confirm")],
                [InlineKeyboardButton("❌ Cancel",          callback_data="set_uid")],
            ])
        )

    elif data == "delete_uid_confirm":
        slot_str = _get_user_slot_str(tuser.id)
        _s(tuser.id).settings[f"bybit_uid_{slot_str}"] = ""
        # Clear generic key only if it was pointing at this slot's value
        if _s(tuser.id).settings.get("bybit_uid") == _s(tuser.id).settings.get(f"bybit_uid_{slot_str}", ""):
            _s(tuser.id).settings["bybit_uid"] = ""
        # In all cases, sync generic key from slot key (which is now "")
        _s(tuser.id).settings["bybit_uid"] = ""
        _save_settings(tuser.id)
        logger.info(f"[UID] Deleted bybit_uid for user={tuser.id} slot={slot_str}")
        await edit_menu(query,
            f"✅ <b>UID deleted for Account {slot_str}.</b>\n\n"
            f"Tap 👤 Set UID to enter a new one.",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── 📃 My Ads ──
    elif data == "fetch_my_ads":
        uid   = tuser.id
        creds = get_user_creds(tuser.id)
        # Guard: non-admin user with no API key saved
        # Guard: non-admin user with no API key saved
        if not is_admin(tuser.id) and not creds.get("key"):
            await edit_menu(query,
                "\u274c *No Bybit API set.*\n\nGo to \U0001f511 *Set APIs* \u2192 Set Bybit Account 1 API to add your key first.",
                InlineKeyboardMarkup(back_section("section_ads"))
            )
            return
            return
        await edit_menu(query, "⏳ Fetching your ads...", ads_section_keyboard(tuser.id))
        try:
            result = await asyncio.wait_for(
                asyncio.get_event_loop().run_in_executor(None, partial(get_my_ads, creds=creds)),
                timeout=20
            )
        except asyncio.TimeoutError:
            # Bybit (or, if Permanent IP is active, the proxy relay) never
            # responded — without this bound the user was left stuck on
            # "⏳ Fetching your ads..." forever with no error shown,
            # looking exactly like the bot had hung.
            logger.warning(f"[MyAds] user={tuser.id} get_my_ads timed out after 20s")
            await edit_menu(query,
                "⏱ <b>Bybit didn't respond in time.</b>\n\nThis can happen if Bybit or the "
                "network path to it is briefly slow. Please try again in a moment.",
                InlineKeyboardMarkup(back_section("section_ads"))
            )
            return
        except Exception as e:
            logger.error(f"[MyAds] user={tuser.id} get_my_ads raised: {e}")
            await edit_menu(query,
                f"❌ <b>Something went wrong fetching your ads.</b>\n<code>{_esc(str(e))}</code>",
                InlineKeyboardMarkup(back_section("section_ads"))
            )
            return
        ret_code = result.get("retCode", result.get("ret_code",-1))
        if ret_code == 0:
            items = result.get("result",{}).get("items",[])
            if not items:
                await edit_menu(query, "📃 No ads found.", InlineKeyboardMarkup(back_section("section_ads")))
                return
            # Slot-aware lookup — matches next_setup_hint() and every other
            # UID consumer in this file. The generic settings["bybit_uid"]
            # key is only kept in sync with the ACTIVE slot's
            # bybit_uid_{slot} value by the explicit "switch account" path;
            # if that resync is ever missed (or hasn't happened yet for
            # this session), the generic key can silently point at a
            # DIFFERENT account's UID than the one whose ads were just
            # fetched with this slot's API key. That mismatch filtered out
            # every ad with no error anywhere — Bybit's API call succeeded
            # fine, the userId just never matched the wrong UID being
            # compared against. Always prefer the slot-specific key first.
            slot_str  = _get_user_slot_str(tuser.id)
            bybit_uid = _s(tuser.id).settings.get(f"bybit_uid_{slot_str}") or _s(tuser.id).settings.get("bybit_uid","")
            lines = ["📃 *Your P2P Ads:*\n"]
            for item in items:
                if bybit_uid and str(item.get("userId","")) != str(bybit_uid):
                    continue
                side  = "BUY" if str(item.get("side","")) == "0" else "SELL"
                stat  = {10:"🟢",20:"🔴",30:"✅"}.get(item.get("status",0),"❓")
                lines.append(
                    f"{stat} <b>{side}</b> <code>{item.get('tokenId','')}/{item.get('currencyId','')}</code>"
                    f" | 💲<code>{item.get('price','')}</code>\n🆔 <code>{item.get('id','')}</code>\n"
                )
            if len(lines) == 1: lines.append("No ads match your UID.")
            lines.append("\n_Tap any ID to copy → use 🆔 Set Ad ID_")
            msg = "\n".join(lines)
            if len(msg) > 4000: msg = msg[:4000] + "...(truncated)"
            await edit_menu(query, msg, InlineKeyboardMarkup(back_section("section_ads")))
        else:
            await edit_menu(query,
                f"❌ <code>{result.get('retMsg',result.get('ret_msg',''))}</code>",
                InlineKeyboardMarkup(back_section("section_ads"))
            )

    # ── 📋 Fetch Ad Details ──
    elif data == "fetch_ad":
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        if not s.get("ad_id"):
            await edit_menu(query, "❌ Set your Ad ID first.", InlineKeyboardMarkup(back_section("section_ads")))
            return
        _creds = get_user_creds(tuser.id)
        if not is_admin(tuser.id) and not _creds.get("key"):
            await edit_menu(query,
                "\u274c *No Bybit API set.*\n\nGo to \U0001f511 *Set APIs* \u2192 Set Bybit Account 1 API first.",
                InlineKeyboardMarkup(back_section("section_ads"))
            )
            return
        await edit_menu(query, "⏳ Loading ad from Bybit...", ads_section_keyboard(tuser.id))
        result   = await _fetch_ad_with_retry(s["ad_id"], _creds, attempts=4, tag=f"[Fetch u={tuser.id}]")
        ret_code = result.get("retCode", result.get("ret_code",-1))
        if ret_code == 0 and _is_ad456(slot_idx):
            _pair_err = _ad456_pair_error(slot_idx, result.get("result", {}) or {})
            if _pair_err:
                await edit_menu(query, _pair_err, InlineKeyboardMarkup(back_section("section_ads")))
                return
        if ret_code == 0:
            ad_data = _ad_data_of(sess, slot_idx)
            ad_data.clear()
            ad_data.update(result.get("result",{}))
            token    = ad_data.get("tokenId","—")
            currency = ad_data.get("currencyId","—")
            max_pct  = get_max_float_pct(currency, token)
            ad_stat  = {10:"🟢 Online",20:"🔴 Offline",30:"✅ Done"}.get(ad_data.get("status"),"?")
            next_hint = next_setup_hint(tuser.id) if slot_idx == -1 else "Now set mode + interval for this ad."
            await edit_menu(query,
                f"✅ <b>Ad Loaded! ({_ad_slot_label(slot_idx)})</b>\n\n"
                f"🆔 <code>{s['ad_id']}</code>\n"
                f"💱 <code>{token}/{currency}</code> | 💲 <code>{ad_data.get('price','')}</code>\n"
                f"Min: <code>{ad_data.get('minAmount','')}</code> | Max: <code>{ad_data.get('maxAmount','')}</code> | Qty: <code>{ad_data.get('lastQuantity','')}</code>\n"
                f"Status: {ad_stat} | Max float: <code>{max_pct}%</code>\n\n"
                f"_{next_hint}_",
                InlineKeyboardMarkup(back_section("section_ads"))
            )
        else:
            await edit_menu(query,
                f"❌ <code>{result.get('retMsg',result.get('ret_msg',''))}</code>",
                InlineKeyboardMarkup(back_section("section_ads"))
            )

    # ── 🔀 Switch Mode ──
    elif data == "mode_menu":
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        ad_data = _ad_data_of(sess, slot_idx)
        cur_mode = s.get("mode", "fixed")
        if slot_idx in (-2, -3):
            await edit_menu(query,
                f"🔒 <b>{_ad_slot_label(slot_idx)} mode is locked to 🪞 AD COPY</b>\n\n"
                f"This slot exists specifically to be the 2nd/3rd participant in the "
                f"USDT/USD ad_copy rank-rotation engine, so its mode can't be changed.",
                InlineKeyboardMarkup(back_section("section_ads"))
            )
            return
        is_usdt_usd = ad_data.get("currencyId","").upper() == "USD" and ad_data.get("tokenId","").upper() == "USDT"
        is_btc_ngn  = _is_btc_ngn_ad(ad_data)
        rows = [
            [InlineKeyboardButton(("✅ " if cur_mode == "fixed" else "") + "💲 Fixed",    callback_data="set_mode_fixed")],
            [InlineKeyboardButton(("✅ " if cur_mode == "floating" else "") + "📈 Floating", callback_data="set_mode_floating")],
        ]
        if is_usdt_usd or is_btc_ngn:
            rows.append([InlineKeyboardButton(("✅ " if cur_mode == "ad_copy" else "") + "🪞 Ad Copy", callback_data="set_mode_ad_copy")])
            rows.append([InlineKeyboardButton(("✅ " if cur_mode == "browserbase_market" else "") + "🌐 Market Sync", callback_data="set_mode_browserbase_market")])
            rows.append([InlineKeyboardButton(("✅ " if cur_mode == "decodo_market" else "") + "⚡ Quick Market", callback_data="set_mode_decodo_market")])
        elif direct_market_pair_key(ad_data.get("tokenId",""), ad_data.get("currencyId","")):
            # Any other pair the Quick Market collector supports (e.g. ETH/NGN) —
            # Quick Market only; Ad Copy / Browserbase stay USDT/USD + BTC/NGN.
            rows.append([InlineKeyboardButton(("✅ " if cur_mode == "decodo_market" else "") + "⚡ Quick Market", callback_data="set_mode_decodo_market")])
        rows += back_section("section_ads")
        txt = (
            f"🔀 <b>{_ad_slot_label(slot_idx)} — Choose Mode</b>\n\n"
            "💲 <b>Fixed</b> — increments by a set amount each cycle.\n"
            "📈 <b>Floating</b> — tracks a % of live spot price.\n"
        )
        if is_usdt_usd:
            txt += "🪞 <b>Ad Copy</b> — copies the top live market ad price directly (USD/USDT only).\n"
        elif is_btc_ngn:
            txt += (
                "🪞 <b>Ad Copy</b> — matches a price prefix you set and copies the highest "
                "market ad sharing it (BTC/NGN).\n\n"
                "<i>Only one ad on the bot can use Ad Copy for BTC/NGN at a time.</i>\n"
            )
        if is_usdt_usd or is_btc_ngn:
            txt += (
                "🌐 <b>Market Sync</b> — every edit copies Bybit's live Rank #1 "
                f"{'BTC/NGN' if is_btc_ngn else 'USDT/USD'} price, read from a shared "
                "price feed (BTC/NGN and USDT/USD only).\n"
                "⚡ <b>Quick Market</b> — same idea as Market Sync (copies Bybit's live "
                "Rank #1 price every edit), but reads from a faster always-on direct feed.\n"
            )
        elif direct_market_pair_key(ad_data.get("tokenId",""), ad_data.get("currencyId","")):
            txt += (
                f"⚡ <b>Quick Market</b> — every edit copies Bybit's live Rank #1 "
                f"{ad_data.get('tokenId','').upper()}/{ad_data.get('currencyId','').upper()} price, "
                "read from a fast always-on direct feed.\n"
            )
            if direct_market_pair_key(ad_data.get("tokenId",""), ad_data.get("currencyId","")) in _QM_GATE_PAIRS:
                txt += (
                    "\n🛡 <b>Profit check:</b> your ad is only edited while Bybit's Sell Rank #1 price is "
                    "<b>lower</b> than the Buy Rank #1 price. If not, the market is in loss — the bot "
                    "does NOT edit, warns you, and waits for the market to rotate.\n"
                )
        await edit_menu(query, txt, InlineKeyboardMarkup(rows))

    elif data in ("set_mode_fixed", "set_mode_floating", "set_mode_ad_copy", "set_mode_browserbase_market", "set_mode_decodo_market"):
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        if slot_idx in (-2, -3):
            await query.answer("This slot's mode is locked to AD COPY.", show_alert=True)
            return
        s = _ad_settings(sess, slot_idx)
        ad_data = _ad_data_of(sess, slot_idx)
        new_mode = data[len("set_mode_"):]
        if new_mode == "browserbase_market":
            _is_usdt = (ad_data.get("currencyId","").upper() == "USD"
                        and ad_data.get("tokenId","").upper() == "USDT")
            _is_btc_ngn = _is_btc_ngn_ad(ad_data)
            if not (_is_usdt or _is_btc_ngn):
                await query.answer("Market Sync is only available for USD/USDT and BTC/NGN ads.", show_alert=True)
                return
        if new_mode == "decodo_market":
            _is_usdt = (ad_data.get("currencyId","").upper() == "USD"
                        and ad_data.get("tokenId","").upper() == "USDT")
            _is_btc_ngn = _is_btc_ngn_ad(ad_data)
            if not (_is_usdt or _is_btc_ngn
                    or direct_market_pair_key(ad_data.get("tokenId",""), ad_data.get("currencyId",""))):
                await query.answer("Quick Market isn't available for this ad's pair.", show_alert=True)
                return
        if new_mode == "ad_copy":
            _is_usdt = (ad_data.get("currencyId","").upper() == "USD"
                        and ad_data.get("tokenId","").upper() == "USDT")
            _is_btc_ngn = _is_btc_ngn_ad(ad_data)
            if not (_is_usdt or _is_btc_ngn):
                await query.answer("Ad Copy is only available for USD/USDT and BTC/NGN ads.", show_alert=True)
                return
            if _is_btc_ngn:
                # Exactly ONE BTC/NGN ad_copy slot per user. Two of them
                # would chase the same prefix against the same market list
                # and end up fighting each other for the same price.
                existing = _find_btc_ngn_ad_copy_slot(sess, exclude_slot=slot_idx)
                if existing is not None:
                    await query.answer(
                        f"{_ad_slot_label(existing)} is already using Ad Copy for BTC/NGN. "
                        f"Only one BTC/NGN Ad Copy ad is allowed — switch that one off first.",
                        show_alert=True
                    )
                    return
        s["mode"] = new_mode
        next_hint = ""
        if slot_idx == -1:
            slot_str = _get_user_slot_str(tuser.id)
            sess.settings[f"mode_{slot_str}"] = new_mode
            next_hint = f"\n\n_{next_setup_hint(tuser.id)}_"
        _save_settings(tuser.id)   # persists Ad 1 AND any extra slots, regardless of which was just edited
        note = " (takes effect next cycle)" if _ad_running(sess, slot_idx) else ""
        await edit_menu(query,
            f"🔀 <b>{_ad_slot_label(slot_idx)} switched to {_mode_display_label(new_mode)}{note}</b>{next_hint}",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── ➕ Set Additional Amount (BTC/NGN Quick Market) ──
    elif data == "set_qm_add":
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        ad_data = _ad_data_of(sess, slot_idx)
        if not _is_btc_ngn_ad(ad_data) or s.get("mode") != "decodo_market":
            await query.answer("Additional Amount is for BTC/NGN ads in Quick Market mode only.", show_alert=True)
            return
        _btn_state["action"]       = "qm_add"
        _btn_state["prev_section"] = "section_ads"
        _cur = (s.get("qm_add_amount") or "").strip()
        _cur_txt = f"+{_esc(_cur)}" if _qm_add_amount(s, ad_data) is not None else "— off —"
        await edit_menu(query,
            f"➕ <b>Additional Amount — {_ad_slot_label(slot_idx)}</b>\n\n"
            f"Current: <code>{_cur_txt}</code>\n\n"
            f"The bot adds this amount to Bybit's Rank #1 BTC/NGN price and posts the total "
            f"as your ad price.\n"
            f"Example: Rank #1 <code>68800001.21</code> + <code>0.20</code> → your ad "
            f"<code>68800001.41</code>.\n\n"
            f"• Every <b>new</b> Rank #1 price is applied straight away (price + amount).\n"
            f"• If Rank #1 still shows the old price afterwards, your ad is edited back to it.\n"
            f"• If Rank #1 shows another new price, it adds again. No new price, no edit.\n\n"
            f"Send an amount in NGN (up to 2 decimals), e.g. <code>0.20</code>.\n"
            f"Send <code>0</code> to turn it off — Quick Market then copies Rank #1 exactly, as before.",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── 🔝 Ad Copy Range ──
    # ── 🏆 Set Top Range (BTC/NGN Ad Copy) ──
    elif data == "set_top_range":
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        ad_data = _ad_data_of(sess, slot_idx)
        if not _is_btc_ngn_ad(ad_data):
            await query.answer("Top Range is for BTC/NGN Ad Copy ads only.", show_alert=True)
            return
        _btn_state["action"]       = "top_range"
        _btn_state["prev_section"] = "section_ads"
        _cur = int(s.get("top_range", 1) or 1)
        await edit_menu(query,
            f"🏆 <b>Top Range — {_ad_slot_label(slot_idx)}</b>\n\n"
            f"Current: <code>{_cur}</code>\n\n"
            f"How far down the ranked band (from your Close Price Range) to copy:\n"
            f"• <code>1</code> — the leading (highest) price in the band\n"
            f"• <code>2</code> — the 2nd-highest price in the band\n"
            f"• <code>3</code> — the 3rd-highest, and so on\n\n"
            f"Example with band <code>100200</code>: 100200.9, 100200.5, 100200.3, 100200.03\n"
            f"→ Top Range <code>2</code> copies <code>100200.5</code>.\n\n"
            f"Send a whole number, 1 or higher.",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── 👤 Set Merchant Watch (BTC/NGN Ad Copy) ──
    elif data == "set_merchant_watch":
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        ad_data = _ad_data_of(sess, slot_idx)
        if not _is_btc_ngn_ad(ad_data):
            await query.answer("Merchant Watch is for BTC/NGN Ad Copy ads only.", show_alert=True)
            return
        _btn_state["action"]       = "merchant_watch"
        _btn_state["prev_section"] = "section_ads"
        _cur = (s.get("merchant_username") or "").strip() or "— not set, whole market —"
        await edit_menu(query,
            f"👤 <b>Merchant Watch — {_ad_slot_label(slot_idx)}</b>\n\n"
            f"Current: <code>{_esc(_cur)}</code>\n\n"
            f"Send the exact Bybit nickname of the merchant to track.\n\n"
            f"Once set, each cycle the bot fetches BTC/NGN market ads (ranks 1-300), keeps ONLY "
            f"that merchant's ad(s), then matches your Close Price Range digits against them and "
            f"copies whichever one sits at your Top Range position — the same rule as before, just "
            f"restricted to this one merchant instead of the whole market.\n\n"
            f"If the merchant isn't found that cycle, the bot skips and waits for the next one. "
            f"If the price hasn't changed, it also skips — only a genuine change gets copied.\n\n"
            f"Send <code>clear</code> to remove the restriction and go back to watching the whole market.",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── 🎯 Set Close Price Range (BTC/NGN Ad Copy) ──
    elif data == "set_close_price_range":
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        ad_data = _ad_data_of(sess, slot_idx)
        if not _is_btc_ngn_ad(ad_data):
            await query.answer("Close Price Range is for BTC/NGN Ad Copy ads only.", show_alert=True)
            return
        _btn_state["action"]       = "close_price_range"
        _btn_state["prev_section"] = "section_ads"
        _cur = (s.get("close_price_range") or "").strip() or "— not set —"
        await edit_menu(query,
            f"🎯 <b>Close Price Range — {_ad_slot_label(slot_idx)}</b>\n\n"
            f"Current: <code>{_esc(_cur)}</code>\n\n"
            f"Send the leading digits of the price band you want to track.\n"
            f"Example: <code>1047435</code>\n\n"
            f"Each cycle the bot fetches BTC/NGN market ads (ranks 1-300), keeps only the ads "
            f"whose price starts with those digits, and copies the <b>highest</b> one of them.\n\n"
            f"<i>e.g. with 1047435, against 104743520.00 / 104743530.20 / 104743590.50 / "
            f"104743730.80 it copies 104743590.50 — the last one is a different band (1047437).</i>",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── 🔍 View Market Ads List (diagnostic) ──
    elif data == "view_market_ads" or data.startswith("view_market_ads_"):
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        ad_data = _ad_data_of(sess, slot_idx)
        if not ad_data:
            await query.answer("Fetch ad details first.", show_alert=True)
            return
        # Params encoded directly in callback_data
        # (view_market_ads_s{side}_r{start}-{end}_t{token}) — stateless,
        # so no session storage needed just for a diagnostic view.
        # Range windows go up to 300 now (was capped at 100): 1-50, 50-100,
        # 100-150, 150-200, 200-250, 250-300 — same window set for both
        # BTC and USDT.
        RANGE_OPTIONS = [(1, 50), (50, 100), (100, 150), (150, 200), (200, 250), (250, 300)]
        # BTC/NGN only — extends the manual viewer just past 300, matching
        # the territory Merchant Watch itself falls back to.
        # BTC/NGN only — extends the manual viewer well past 300, up to
        # Bybit's 900-deep territory, in the same 50-item windows as the
        # rest of the viewer.
        EXTENDED_RANGE_OPTIONS_BTC_NGN = [
            (301, 350), (351, 400), (401, 450), (451, 500),
            (501, 550), (551, 600), (601, 650), (651, 700),
            (701, 750), (751, 800), (801, 850), (851, 900),
        ]
        side_override, start_n, end_n, token_override = None, 1, 50, None
        if data.startswith("view_market_ads_"):
            for part in data[len("view_market_ads_"):].split("_"):
                if part.startswith("s"):
                    side_override = part[1:]
                elif part.startswith("r"):
                    try:
                        a, b = part[1:].split("-")
                        start_n, end_n = int(a), int(b)
                    except (ValueError, IndexError):
                        pass
                elif part.startswith("t"):
                    token_override = part[1:]
        want_token    = token_override if token_override is not None else ad_data.get("tokenId","")
        want_currency = ad_data.get("currencyId","")
        want_side     = side_override if side_override is not None else _market_ads_query_side(ad_data)
        creds = get_user_creds(tuser.id, slot=_get_user_slot(tuser.id))
        await query.answer("Fetching live market ads...")
        items = await _fetch_market_ads_up_to(want_token, want_currency, want_side, end_n, creds)
        window = items[start_n - 1:end_n]   # the ranked positions this button actually shows

        # ── Raw field diagnostic dump (server logs only, not sent to the
        # user) ──
        # Investigating whether Bybit's own response already flags an ad
        # as ineligible/eligible for display (authTag, blocked, etc.)
        # rather than that only being decided client-side. Dumping the
        # full raw item — not just the fields bot.py otherwise reads —
        # so nothing Bybit sends back is hidden from this investigation.
        # Kept as one JSON line per ad so it's easy to grep/diff across
        # ranges (rank 1-50 vs 50-100, etc.) in Render's log viewer.
        _diag_fields = [
            "price", "userId", "isOnline", "lastQuantity", "minAmount",
            "maxAmount", "payments", "recentOrderNum", "recentExecuteRate",
            "authTag", "paymentPeriod", "blocked", "makerContact",
            "tradingPreferenceSet",
        ]
        logger.info(
            f"[MarketAdsDiag] {want_token}/{want_currency} side={want_side} "
            f"ranks {start_n}-{end_n} — {len(window)} item(s) — raw field dump follows"
        )
        for _rank, _it in enumerate(window, start_n):
            _diag = {f: _it.get(f, "<MISSING>") for f in _diag_fields}
            logger.info(f"[MarketAdsDiag] rank={_rank} id={_it.get('id','?')} {json.dumps(_diag, default=str)}")

        own_ids = {
            (_ad_settings(sess, i) or {}).get("ad_id","")
            for i in range(-1, sess.total_ad_slots() - 1)
            if (_ad_settings(sess, i) or {}).get("ad_id")
        }
        # Same filtering AND selection the live cycle actually uses — so
        # this view shows exactly what would get copied, not just a raw
        # unfiltered dump. "Would copy" is always evaluated over the full
        # fetched list (rank 1 downward), independent of which window the
        # buttons are currently showing.
        _competing = [
            it for it in items
            if str(it.get("id","")) not in own_ids
            and it.get("tokenId","").upper()    == want_token.upper()
            and it.get("currencyId","").upper() == want_currency.upper()
        ]
        _chosen_price, _chosen_item = _pick_ad_copy_price(_competing)
        header_lines = [
            f"🔍 <b>Live Market Ads</b>",
            f"<code>{_esc(want_token)}/{_esc(want_currency)}</code> · side=<code>{_esc(str(want_side))}</code> "
            f"(your ad's own side is <code>{_esc(str(ad_data.get('side','?')))}</code>)",
            f"👉 Would copy: <code>{_esc(str(_chosen_price))}</code>" if _chosen_price else "⚠️ No eligible ad found.",
            f"📄 Showing ranks {start_n}-{end_n} · {len(items)} item(s) fetched total.",
            "",
        ]
        if not window:
            header_lines.append("No items in this window.")
        # Build each item as ONE complete, self-contained HTML chunk (never
        # split a tag across the truncation boundary) then only add whole
        # chunks while there's room — this is what was crashing edit_menu:
        # blindly slicing the final joined string at a fixed character
        # count could cut a <code> or <b> tag in half, and Telegram's HTML
        # parser rejects the whole message ("unsupported start tag").
        item_chunks = []
        for i, it in enumerate(window, start_n):
            mark = " 🔸YOURS" if str(it.get("id","")) in own_ids else ""
            if _chosen_item is not None and it.get("id") == _chosen_item.get("id"):
                mark += " ⭐WOULD COPY"
            nick = it.get("nickName","?")
            if len(nick) > 18:
                nick = nick[:17] + "…"
            item_chunks.append(
                f"<b>{i}.</b> <code>{_esc(str(it.get('price','?')))}</code>{mark}\n"
                f"    {_esc(nick)} {'🟢' if it.get('isOnline') else '⚪'} · "
                f"{_esc(str(it.get('minAmount','?')))}-{_esc(str(it.get('maxAmount','?')))}"
            )
        header_txt = "\n".join(header_lines)
        budget = 3800 - len(header_txt)
        shown_lines, used = [], 0
        for chunk in item_chunks:
            cost = len(chunk) + 1  # +1 for the joining newline
            if used + cost > budget:
                break
            shown_lines.append(chunk)
            used += cost
        if len(shown_lines) < len(item_chunks):
            shown_lines.append(f"…({len(item_chunks) - len(shown_lines)} more not shown — narrow the range to see them)")
        txt = "\n".join(header_lines + shown_lines)
        rows = [
            [
                InlineKeyboardButton(("✅ " if want_token.upper() == "USDT" else "") + "USDT", callback_data=f"view_market_ads_s{want_side}_r{start_n}-{end_n}_tUSDT"),
                InlineKeyboardButton(("✅ " if want_token.upper() == "BTC"  else "") + "BTC",  callback_data=f"view_market_ads_s{want_side}_r{start_n}-{end_n}_tBTC"),
            ],
            [
                InlineKeyboardButton(("✅ " if want_side == "0" else "") + "Side 0", callback_data=f"view_market_ads_s0_r{start_n}-{end_n}_t{want_token}"),
                InlineKeyboardButton(("✅ " if want_side == "1" else "") + "Side 1", callback_data=f"view_market_ads_s1_r{start_n}-{end_n}_t{want_token}"),
            ],
        ]
        # Range window buttons — 3 per row, same 6 windows for BTC and USDT.
        for row_pair in (RANGE_OPTIONS[0:3], RANGE_OPTIONS[3:6]):
            rows.append([
                InlineKeyboardButton(
                    ("✅ " if (a, b) == (start_n, end_n) else "") + f"{a}-{b}",
                    callback_data=f"view_market_ads_s{want_side}_r{a}-{b}_t{want_token}"
                )
                for a, b in row_pair
            ])
        # Extra ranges beyond 300, BTC/NGN only — matches how deep
        # Merchant Watch itself searches. 3 per row, same style as the
        # base RANGE_OPTIONS above.
        if want_token.upper() == "BTC" and want_currency.upper() == "NGN":
            for i in range(0, len(EXTENDED_RANGE_OPTIONS_BTC_NGN), 3):
                row_pair = EXTENDED_RANGE_OPTIONS_BTC_NGN[i:i+3]
                rows.append([
                    InlineKeyboardButton(
                        ("✅ " if (a, b) == (start_n, end_n) else "") + f"{a}-{b}",
                        callback_data=f"view_market_ads_s{want_side}_r{a}-{b}_t{want_token}"
                    )
                    for a, b in row_pair
                ])
        rows += back_section("section_ads")
        await edit_menu(query, txt, InlineKeyboardMarkup(rows))

    elif data == "set_ad_copy_range":
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        cur = "top20" if s.get("ad_copy_range") == "top20" else "top10"  # legacy "top5"/"top10" both normalize to "top10" here
        rows = [
            [InlineKeyboardButton(("✅ " if cur == "top10" else "") + "1 - 10", callback_data="ad_copy_range_top10")],
            [InlineKeyboardButton(("✅ " if cur == "top20" else "") + "1 - 20", callback_data="ad_copy_range_top20")],
        ] + back_section("section_ads")
        await edit_menu(query,
            f"🔝 <b>{_ad_slot_label(slot_idx)} — Ad Copy Range</b>\n\n"
            "How deep into the live market listing (page 1) to look ONLY for the "
            "purpose of skipping past your own ad(s). The price copied is always "
            "whatever ad sits at position #1 once your own ads are skipped — this "
            "setting never picks a 'highest' price, just how far it's allowed to "
            "look for the first non-self ad.",
            InlineKeyboardMarkup(rows)
        )

    elif data in ("ad_copy_range_top10", "ad_copy_range_top20"):
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        s["ad_copy_range"] = "top20" if data.endswith("top20") else "top10"
        _save_settings(tuser.id)
        note = " (takes effect next cycle)" if _ad_running(sess, slot_idx) else ""
        await edit_menu(query,
            f"🔝 <b>{_ad_slot_label(slot_idx)} Ad Copy range set to "
            f"{_ad_copy_range_label(s['ad_copy_range'])}{note}</b>",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── ➕ Set Increment ──
    elif data == "set_increment":
        _btn_state["action"]       = "increment"
        _btn_state["prev_section"] = "section_ads"
        sess = _s(tuser.id)
        s = _ad_settings(sess, sess.editing_slot)
        await edit_menu(query,
            f"➕ <b>Set Increment — {_ad_slot_label(sess.editing_slot)}</b>\n\nCurrent: <code>+{s.get('increment','0.05')}</code> per cycle\n\n"
            "Send the amount to add each cycle.\nExamples: `0.05` | `1` | `0.5`",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── 📉 Set Down Price (floating USD/BTC + USD/ETH, any ad slot) ──
    elif data == "set_down_price":
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        ad_data = _ad_data_of(sess, slot_idx)
        _pair = (ad_data.get("currencyId","").upper(), ad_data.get("tokenId","").upper())
        if not ad_data or _pair not in bybit.DOWN_PRICE_PAIRS or s.get("mode") != "floating":
            await edit_menu(query,
                "❌ Down Price is only available for <b>Floating</b> mode on <b>BTC/USD</b>, <b>ETH/USD</b> and <b>BTC/NGN</b> ads.\n"
                "Fetch the ad details and set the mode to Floating first.",
                InlineKeyboardMarkup(back_section("section_ads")))
            return
        _btn_state["action"]       = "down_price"
        _btn_state["prev_section"] = "section_ads"
        _cur_dp = (s.get("down_price") or "").strip()
        _dp_sym = "₦" if _pair[0] == "NGN" else "$"
        _dp_unit = "naira" if _pair[0] == "NGN" else "dollars"
        _dp_ex = "1500000" if _pair[0] == "NGN" else "10"
        await edit_menu(query,
            f"📉 <b>Set Down Price — {_ad_slot_label(slot_idx)}</b>\n\n"
            f"Pair: <code>{_esc(_pair[1])}/{_esc(_pair[0])}</code>\n"
            f"Current: <code>{(_dp_sym + _cur_dp) if _cur_dp else '— not set —'}</code>\n\n"
            "After Fast Update raises this ad's price, the bot measures the gap between your ad's "
            "current price and the live market-derived price. Once the derived price is more than this "
            "amount BELOW your ad, the normal cycle countdown starts — so the ad isn't edited before "
            "Bybit's own timer has progressed. If Fast Update raises the price again during the "
            "countdown, monitoring restarts.\n\n"
            f"Send the drop in {_dp_unit}, e.g. <code>{_dp_ex}</code> — the cycle interval you already set is used "
            "for the countdown.\n"
            "Send <code>0</code> or <code>clear</code> to turn Down Price off.",
            InlineKeyboardMarkup(back_section("section_ads")))

    # ── ↔️ Set Manual Nudge Amount (Ad 2/Ad 3 only) ──
    elif data == "set_manual_nudge":
        _btn_state["action"]       = "manual_nudge"
        _btn_state["prev_section"] = "section_ads"
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        ad_data = _ad_data_of(sess, slot_idx)
        cur = ad_data.get("currencyId","").upper()
        tok = ad_data.get("tokenId","").upper()
        _auto_gap = get_min_price_gap(cur, tok, None)
        _cur_val = (s.get("manual_nudge") or "").strip()
        await edit_menu(query,
            f"↔️ <b>Set Nudge Amount — {_ad_slot_label(slot_idx)}</b>\n\n"
            f"Pair: <code>{_esc(tok)}/{_esc(cur)}</code>\n"
            f"Automatic default for this pair: <code>{_auto_gap}</code>\n"
            f"Current manual override: <code>{_cur_val if _cur_val else '— none, using automatic —'}</code>\n\n"
            f"Send the amount to nudge {_ad_slot_label(slot_idx)}'s price down whenever it "
            f"would otherwise land too close to a senior ad's price (or, for fast-chase, "
            f"how much to subtract from Ad 1's freshly fetched price).\n"
            f"Example: <code>5</code> or <code>10</code>\n\n"
            f"Send <code>0</code> or <code>clear</code> to remove the override and go back to the automatic amount.",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── 📊 Set Float % ──
    elif data == "set_float_pct":
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        ad_data = _ad_data_of(sess, slot_idx)
        if not ad_data:
            await edit_menu(query, "❌ Fetch Ad Details first.", InlineKeyboardMarkup(back_section("section_ads")))
            return
        token    = ad_data.get("tokenId","USDT").upper()
        currency = ad_data.get("currencyId","NGN").upper()
        max_pct  = get_max_float_pct(currency, token)
        min_pct  = get_min_float_pct(currency, token)
        needs_ref = currency_needs_ref(currency) or currency == "NGN"
        _btn_state["action"]       = "float_pct"
        _btn_state["prev_section"] = "section_ads"
        s   = _ad_settings(sess, slot_idx)
        cur = s.get("float_pct","") or "Not set"
        formula = (
            f"<code>{token}/USDT × {currency}/USDT ref × your% ÷ 100</code>"
            if needs_ref else
            f"<code>{token}/USDT × your% ÷ 100</code>"
        )
        other_pcts = sess.get_active_float_pcts(exclude_index=slot_idx, currency_id=currency, token_id=token)
        gap_note = (
            f"\n\nℹ️ Your other active {token}/{currency} ad(s) are also using: "
            f"{', '.join(f'{p}%' for p in other_pcts)} — that's fine, using the same % is allowed. "
            f"The bot automatically keeps the posted PRICES far enough apart."
            if other_pcts else ""
        )
        await edit_menu(query,
            f"📊 <b>Set Float % — {_ad_slot_label(slot_idx)}</b>\n\nPair: <code>{token}/{currency}</code> | Range: <code>{min_pct}%–{max_pct}%</code>\nCurrent: <code>{cur}</code>\n\n"
            f"Formula: {formula}{gap_note}\n\n"
            f"Send a value between <code>{min_pct}</code> and <code>{max_pct}</code>. Example: <code>105</code>",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── 💱 Set NGN Ref ──
    elif data == "set_ngn_ref":
        _btn_state["action"]       = "ngn_usdt_ref"
        _btn_state["prev_section"] = "section_ads"
        sess = _s(tuser.id)
        ad_data = _ad_data_of(sess, sess.editing_slot)
        _rcur = ad_data.get("currencyId","NGN").upper() if ad_data else "NGN"
        cur   = sess.shared_local_usdt_ref or "Not set"
        shared_note = " (shared by all your ads)" if sess.total_ad_slots() > 1 else ""
        await edit_menu(query,
            f"💱 <b>{_rcur}/USDT Reference Price{shared_note}</b>\n\nCurrent: <code>{cur}</code>\n\n"
            f"Check Bybit P2P market for current {_rcur}/USDT rate.\n"
            f"Example: <code>{'1580' if _rcur == 'NGN' else '1.25' if _rcur == 'EUR' else '100'}</code> ({_rcur} per 1 USDT)",
            InlineKeyboardMarkup(back_section("section_ads"))
        )

    # ── ⏱ Set Interval ──
    elif data == "set_interval":
        _btn_state["action"]       = "interval"
        _btn_state["prev_section"] = "section_ads"
        sess = _s(tuser.id)
        s = _ad_settings(sess, sess.editing_slot)
        ad_data = _ad_data_of(sess, sess.editing_slot)
        _floor = _interval_floor_secs(s, ad_data)
        if _floor is not None:
            _pair = f"{ad_data.get('tokenId','')}/{ad_data.get('currencyId','')}"
            await edit_menu(query,
                f"⏱ <b>Set Interval — {_ad_slot_label(sess.editing_slot)}</b> ({_esc(_pair)})\n\n"
                f"Current: every <code>{_ad_interval_label(s, ad_data)}</code>\n\n"
                f"Send the number of <b>SECONDS</b> between each market check "
                f"(minimum {_floor}).\n"
                f"Examples: <code>{_floor}</code> | <code>60</code> (1 min) | <code>300</code> (5 min)\n\n"
                f"<i>Checking often is safe in copy mode — the price is only edited when a new "
                f"price actually appears, otherwise the check just skips.</i>",
                InlineKeyboardMarkup(back_section("section_ads"))
            )
        else:
            await edit_menu(query,
                f"⏱ <b>Set Interval — {_ad_slot_label(sess.editing_slot)}</b>\n\nCurrent: every <code>{s.get('interval',2)}</code> min\n\n"
                f"Send minutes between each price update (minimum {bybit.MIN_AD_INTERVAL_MINUTES}).\nExamples: `2` | `5` | `10`",
                InlineKeyboardMarkup(back_section("section_ads"))
            )

    # ── 🔄 Update Once Now ──
    elif data == "update_now":
        if _s(tuser.id).total_ad_slots() > 1:
            await edit_menu(query,
                "❌ <b>Update Once Now</b> is only available with a single active ad.\n\n"
                "Stop or remove your extra ads first if you need a one-off manual update.",
                InlineKeyboardMarkup(back_section("section_ads"))
            )
            return
        if not _s(tuser.id).ad_data or not _s(tuser.id).settings.get("ad_id"):
            await edit_menu(query, "❌ Load ad details first.", InlineKeyboardMarkup(back_section("section_ads")))
            return
        # ── Conflict guard: block manual update while order/chat monitor is running ──
        _sess_chk2 = _s(tuser.id)
        if _sess_chk2.order_monitor_running or _sess_chk2.chat_monitor_enabled:
            _active2 = []
            if _sess_chk2.order_monitor_running: _active2.append("Order Monitor")
            if _sess_chk2.chat_monitor_enabled:  _active2.append("Chat Monitor")
            await edit_menu(query,
                "⚠️ <b>Cannot update while monitoring is active</b>\n\n"
                f"<b>{' and '.join(_active2)}</b> is currently running.\n\n"
                "Stop your active monitors first before updating ad price.",
                InlineKeyboardMarkup(back_section("section_ads"))
            )
            return
        # Load per-user creds — MUST be done before modify_ad
        _update_creds = get_user_creds(tuser.id)
        if not _update_creds or not _update_creds.get("key"):
            await edit_menu(query,
                "❌ <b>No Bybit API key found.</b>\n\nGo to 🔑 Set APIs → Set Bybit API first.",
                InlineKeyboardMarkup(back_section("section_ads")))
            return
        mode = _s(tuser.id).settings.get("mode","fixed")
        await edit_menu(query, f"⏳ Updating ({_mode_display_label(mode)} mode)...", ads_section_keyboard(tuser.id))
        if mode == "fixed":
            # ── FIX: always compute the NEXT price (base + increment), not the last applied price.
            # current_price is 0 if the auto-loop has never run, so we start from ad_data["price"].
            # This mirrors exactly what auto_update_loop does on each cycle.
            _increment = Decimal(str(_s(tuser.id).settings.get("increment", "0.05")))
            _base = _s(tuser.id).current_price if _s(tuser.id).current_price else Decimal(str(_s(tuser.id).ad_data.get("price", "0")))
            _next_price = _base + _increment
            price = str(_next_price.quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP))
        else:
            # ── FIX: call calc_floating_price directly (it is sync) — do NOT wrap in
            # run_in_executor which causes tuple-unpacking to silently fail.
            try:
                float_pct = float(_s(tuser.id).settings.get("float_pct") or 0)
            except (TypeError, ValueError):
                float_pct = 0
            if float_pct <= 0:
                await edit_menu(query,
                    "❌ Float % isn't set yet. Tap 📊 Set Float % first, then Update Once Now.",
                    InlineKeyboardMarkup(back_section("section_ads")))
                return
            local_usdt_ref = float(_s(tuser.id).settings.get("local_usdt_ref") or 0)
            price, err     = calc_floating_price(_s(tuser.id).ad_data, float_pct, local_usdt_ref)
            if err:
                await edit_menu(query, f"❌ <code>{_esc(str(err))}</code>", InlineKeyboardMarkup(back_section("section_ads")))
                return
        _record_modify_ad1(_s(tuser.id))
        result = await asyncio.get_event_loop().run_in_executor(
            _ad_executor, modify_ad, _s(tuser.id).settings["ad_id"], price, _s(tuser.id).ad_data, _update_creds
        )
        rc = result.get("retCode", result.get("ret_code",-1))
        rm = result.get("retMsg",  result.get("ret_msg",""))
        if rc == 912120022:
            # Same bounded retry as auto_update_loop — see there for why a
            # single exact-boundary attempt wasn't reliable enough.
            for _attempt in range(3):
                min_str, max_str = _extract_bybit_bounds(rm)
                was_too_high = max_str is not None
                bound_str = max_str if was_too_high else min_str
                if not bound_str:
                    break
                bound_dec = Decimal(bound_str)
                if _attempt < 2:
                    candidate_str = bound_str   # Bybit's own string, exactly — see auto_update_loop for why
                else:
                    margin        = _safety_margin(bound_dec)
                    candidate     = (bound_dec - margin) if was_too_high else (bound_dec + margin)
                    safe_rounding = ROUND_FLOOR if was_too_high else ROUND_CEILING
                    candidate_str = str(candidate.quantize(Decimal("0.01"), rounding=safe_rounding))
                if not _can_modify_ad1(_s(tuser.id)):
                    logger.info(f"[UpdateOnce] user {tuser.id} — proceeding past internal budget (blocking disabled by request)")
                _record_modify_ad1(_s(tuser.id))
                result = await asyncio.get_event_loop().run_in_executor(
                    _ad_executor, modify_ad, _s(tuser.id).settings["ad_id"], candidate_str, _s(tuser.id).ad_data, _update_creds
                )
                rc    = result.get("retCode", result.get("ret_code",-1))
                rm    = result.get("retMsg",  result.get("ret_msg",""))
                price = candidate_str
                if rc == 0 or rc != 912120022:
                    break
        elif rc == 90043:
            # Price rounds to the same value the ad already has live —
            # nudge by this pair's minimum gap and retry once (same
            # recoverable case as in auto_update_loop, see there for why).
            _ad_data_now = _s(tuser.id).ad_data
            _nudge = get_min_price_gap(_ad_data_now.get("currencyId",""), _ad_data_now.get("tokenId",""), Decimal(str(price)))
            _nudged_price = str((Decimal(str(price)) - _nudge).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
            _record_modify_ad1(_s(tuser.id))
            result = await asyncio.get_event_loop().run_in_executor(
                _ad_executor, modify_ad, _s(tuser.id).settings["ad_id"], _nudged_price, _ad_data_now, _update_creds
            )
            rc    = result.get("retCode", result.get("ret_code",-1))
            rm    = result.get("retMsg",  result.get("ret_msg",""))
            price = _nudged_price
        if rc == 0:
            # ── Advance current_price so the next cycle (auto or manual) continues from here.
            # Routed through _set_ad_current_price (not a direct assignment) so a manual
            # update also keeps the fast-chase ceiling reference in sync with reality —
            # same fix as the scheduled-cycle staleness bug, applied here too.
            _set_ad_current_price(_s(tuser.id), -1, Decimal(str(price)))
            await edit_menu(query,
                f"✅ <b>Updated!</b> Price: <code>{price}</code> ({_mode_display_label(mode)})\n\n_{next_setup_hint(tuser.id)}_",
                InlineKeyboardMarkup(back_section("section_ads"))
            )
        else:
            await edit_menu(query, f"❌ <code>{rc}</code> — <code>{_esc(rm)}</code>", InlineKeyboardMarkup(back_section("section_ads")))

    # ── 📢 Post/Remove Ad Manager — independent from auto-update ──
    # ── 📢 Post / Remove Ad Manager ──
    elif data == "post_ad_prompt":
        manage_id = _s(tuser.id).settings.get("manage_ad_id", "")
        mdata     = _s(tuser.id).settings.get("manage_ad_data", {})
        cur_id_line = f"Manage Ad ID: `{manage_id}`" if manage_id else "⚠️ No Manage Ad ID set yet."
        if mdata:
            stat   = {10:"🟢 Online", 20:"🔴 Offline", 30:"✅ Done"}.get(mdata.get("status"), "?")
            loaded = f"\nStatus: {stat} | 💲`{mdata.get('price','—')}`"
        else:
            loaded = "\n_No ad fetched yet._"
        await edit_menu(query,
            f"📢 <b>Post / Remove Ad Manager</b>\n\n"
            f"⚠️ Completely separate from Auto-Update.\n"
            f"Setting IDs here will NOT affect your auto-price bot.\n\n"
            f"{cur_id_line}{loaded}\n\n"
            f"• <b>Post Ad</b> — brings a paused/offline ad back online (same ID)\n"
            f"• <b>Remove Ad</b> — pauses/takes an online ad offline (same ID)",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("🆔 Set Manage Ad ID",       callback_data="set_manage_ad_id")],
                [InlineKeyboardButton("📋 Fetch Manage Ad",        callback_data="fetch_manage_ad")],
                [InlineKeyboardButton("🟢 Post Ad (go online)",    callback_data="post_ad_do")],
                [InlineKeyboardButton("🔴 Remove Ad (go offline)", callback_data="remove_ad_confirm")],
                *back_section("section_ads"),
            ])
        )

    elif data == "set_manage_ad_id":
        _btn_state["action"]       = "manage_ad_id"
        _btn_state["prev_section"] = "post_ad_prompt"
        cur     = _s(tuser.id).settings.get("manage_ad_id", "") or "Not set"
        auto_id = _s(tuser.id).settings.get("ad_id", "not set")
        await edit_menu(query,
            f"🆔 <b>Set Manage Ad ID</b>\n\n"
            f"Current Manage Ad ID: <code>{cur}</code>\n"
            f"Auto-Update Ad ID: <code>{auto_id}</code> (unchanged)\n\n"
            f"Send the Bybit Ad ID you want to post or remove.\n"
            f"Example: <code>2040156088201854976</code>",
            InlineKeyboardMarkup(back_manager())
        )

    elif data == "fetch_manage_ad":
        manage_id = _s(tuser.id).settings.get("manage_ad_id", "")
        if not manage_id:
            await edit_menu(query, "❌ Set a Manage Ad ID first.", InlineKeyboardMarkup(back_manager()))
            return
        await edit_menu(query, f"⏳ Fetching ad `{manage_id}`...", InlineKeyboardMarkup(back_manager()))
        result = await asyncio.get_event_loop().run_in_executor(None, partial(get_ad_details, manage_id, creds=get_user_creds(tuser.id)))
        rc = result.get("retCode", result.get("ret_code", -1))
        if rc == 0:
            mdata = result.get("result", {})
            _s(tuser.id).settings["manage_ad_data"] = mdata
            token    = mdata.get("tokenId", "—")
            currency = mdata.get("currencyId", "—")
            side_val = "BUY" if str(mdata.get("side", "1")) == "0" else "SELL"
            stat     = {10:"🟢 Online", 20:"🔴 Offline", 30:"✅ Done"}.get(mdata.get("status"), "?")
            await edit_menu(query,
                f"✅ <b>Manage Ad Loaded!</b>\n\n"
                f"🆔 <code>{manage_id}</code>\n"
                f"💱 <code>{token}/{currency}</code> | Side: <code>{side_val}</code>\n"
                f"💲 Price: <code>{mdata.get('price','—')}</code> | Qty: <code>{mdata.get('lastQuantity', mdata.get('quantity','—'))}</code>\n"
                f"Min: <code>{mdata.get('minAmount','—')}</code> | Max: <code>{mdata.get('maxAmount','—')}</code>\n"
                f"Status: {stat}\n\n"
                f"<i>Tap Post Ad if offline, or Remove Ad if online.</i>",
                InlineKeyboardMarkup([
                    [InlineKeyboardButton("🟢 Post Ad (go online)",    callback_data="post_ad_do")],
                    [InlineKeyboardButton("🔴 Remove Ad (go offline)", callback_data="remove_ad_confirm")],
                    *back_manager(),
                ])
            )
        else:
            await edit_menu(query,
                f"❌ <code>{result.get('retMsg', result.get('ret_msg',''))}</code>",
                InlineKeyboardMarkup(back_manager())
            )

    # ── 🟢 Post Ad = bring offline ad back ONLINE (LISTING, same ID) ──
    elif data == "post_ad_do":
        mdata     = _s(tuser.id).settings.get("manage_ad_data", {})
        manage_id = _s(tuser.id).settings.get("manage_ad_id", "")
        if not mdata or not manage_id:
            await edit_menu(query, "❌ Fetch Manage Ad details first.", InlineKeyboardMarkup(back_manager()))
            return
        await edit_menu(query, f"⏳ Posting ad `{manage_id}` back online...", InlineKeyboardMarkup(back_manager()))
        result = await asyncio.get_event_loop().run_in_executor(None, partial(put_ad_online, manage_id, mdata, creds=get_user_creds(tuser.id)))
        rc = result.get("retCode", result.get("ret_code", -1))
        rm = result.get("retMsg",  result.get("ret_msg", ""))
        if rc == 0:
            fresh = await asyncio.get_event_loop().run_in_executor(None, partial(get_ad_details, manage_id, creds=get_user_creds(tuser.id)))
            if fresh.get("retCode", -1) == 0:
                _s(tuser.id).settings["manage_ad_data"] = fresh.get("result", mdata)
            await edit_menu(query,
                f"✅ <b>Ad is now Online!</b>\n\n"
                f"🆔 Ad ID: <code>{manage_id}</code> (same — unchanged)\n"
                f"Your ad is live on Bybit P2P.\n\n"
                f"Auto-Update Ad ID: <code>{_s(tuser.id).settings.get('ad_id','not set')}</code> — unchanged.",
                InlineKeyboardMarkup(back_manager())
            )
        else:
            await edit_menu(query,
                f"❌ <b>Failed to post ad online</b>\n\nCode: <code>{rc}</code>\nMessage: <code>{rm}</code>",
                InlineKeyboardMarkup(back_manager())
            )

    # ── 🔴 Remove Ad = take online ad OFFLINE (CANCEL, same ID) ──
    elif data == "remove_ad_confirm":
        manage_id = _s(tuser.id).settings.get("manage_ad_id", "")
        if not manage_id:
            await edit_menu(query,
                "❌ No Manage Ad ID set. Tap 🆔 Set Manage Ad ID first.",
                InlineKeyboardMarkup(back_manager())
            )
            return
        auto_id   = _s(tuser.id).settings.get("ad_id", "")
        same_warn = (
            f"\n\n⚠️ <b>This is also your Auto-Update Ad ID.</b>\n"
            f"Stop auto-price update manually if needed."
        ) if manage_id == auto_id else ""
        await edit_menu(query,
            f"🔴 <b>Remove Ad (go offline)?</b>\n\n"
            f"Manage Ad ID: <code>{manage_id}</code>\n"
            f"Auto-Update Ad ID: <code>{auto_id or 'not set'}</code> (unchanged)\n"
            f"{same_warn}\n\n"
            f"Ad will be paused/taken offline. Same ID — not permanently deleted.\n"
            f"Bring it back online anytime with Post Ad.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Yes, Take Offline", callback_data="remove_ad_do")],
                [InlineKeyboardButton("❌ Cancel",            callback_data="post_ad_prompt")],
            ])
        )

    elif data == "remove_ad_do":
        mdata     = _s(tuser.id).settings.get("manage_ad_data", {})
        manage_id = _s(tuser.id).settings.get("manage_ad_id", "")
        if not manage_id:
            await edit_menu(query, "❌ No Manage Ad ID set.", InlineKeyboardMarkup(back_manager()))
            return
        await edit_menu(query, f"⏳ Taking ad `{manage_id}` offline...", InlineKeyboardMarkup(back_manager()))
        result = await asyncio.get_event_loop().run_in_executor(None, partial(take_ad_offline, manage_id, mdata, creds=get_user_creds(tuser.id)))
        rc = result.get("retCode", result.get("ret_code", -1))
        rm = result.get("retMsg",  result.get("ret_msg", ""))
        if rc == 0:
            fresh = await asyncio.get_event_loop().run_in_executor(None, partial(get_ad_details, manage_id, creds=get_user_creds(tuser.id)))
            if fresh.get("retCode", -1) == 0:
                _s(tuser.id).settings["manage_ad_data"] = fresh.get("result", mdata)
            await edit_menu(query,
                f"✅ <b>Ad is now Offline (Paused)!</b>\n\n"
                f"🆔 Ad ID: <code>{manage_id}</code> (same — not deleted)\n"
                f"Bring it back online anytime using Post Ad.\n\n"
                f"Auto-Update Ad ID: <code>{_s(tuser.id).settings.get('ad_id','not set')}</code> — unchanged.",
                InlineKeyboardMarkup(back_manager())
            )
        else:
            await edit_menu(query,
                f"❌ <b>Failed to take ad offline</b>\n\nCode: <code>{rc}</code>\nMessage: <code>{rm}</code>",
                InlineKeyboardMarkup(back_manager())
            )


    # ── 🔑 API Setup Section ──
    elif data == "section_apis":
        uid  = query.from_user.id
        bk1  = "✅" if db.get_api(uid, "bybit_key_1")    else "❌"
        bk2  = "✅" if db.get_api(uid, "bybit_key_2")    else "❌"
        # FLW is fully configured only when all 3 keys are saved
        flw_keys = all(db.get_api(uid, k) for k in (
            "flw_public_key", "flw_secret_hash", "flw_secret_key"
        ))
        fk   = "✅" if flw_keys else "❌"
        pk   = "✅" if db.get_api(uid, "paga_principal") else "❌"
        await edit_menu_html(query,
            f"🔑 <b>API Setup</b>\n\n"
            f"Your API keys are stored securely on the server.\n\n"
            f"Bybit Account 1 API: {bk1}\n"
            f"Bybit Account 2 API: {bk2}\n"
            f"Flutterwave API (3 keys): {fk}\n"
            f"Paga API: {pk}\n\n"
            f"⚠️ Keys are stored per user and never shared.\n"
            f"⚠️ FLW and Paga work across both Bybit accounts.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton(f"🔑 {bk1} Set Bybit Account 1 API", callback_data="set_api_bybit_1")],
                [InlineKeyboardButton(f"🔑 {bk2} Set Bybit Account 2 API", callback_data="set_api_bybit_2")],
                [InlineKeyboardButton(f"🟢 {fk} Set Flutterwave API",      callback_data="set_api_flw")],
                [InlineKeyboardButton(f"🟡 {pk} Set Paga API",             callback_data="set_api_paga")],
                [InlineKeyboardButton("🗑 Delete All APIs",                 callback_data="delete_apis")],
                *back_main()
            ])
        )

    elif data == "set_api_bybit":
        # Legacy callback — redirect to account 1
        _btn_state["action"]       = "api_bybit_key_1"
        _btn_state["prev_section"] = "section_apis"
        _btn_state["_api_bybit_slot"] = "1"
        uid = query.from_user.id
        has = bool(db.get_api(uid, "bybit_key_1"))
        await edit_menu(query,
            f"🔑 <b>Set Bybit Account 1 API Key</b>\n\n"
            f"Status: {'✅ Key saved — new key will replace it' if has else '❌ Not set'}\n\n"
            "Send your Bybit API Key for Account 1.",
            InlineKeyboardMarkup(back_section("section_apis"))
        )

    elif data == "set_api_bybit_1":
        _btn_state["action"]          = "api_bybit_key_1"
        _btn_state["prev_section"]    = "section_apis"
        _btn_state["_api_bybit_slot"] = "1"
        uid = query.from_user.id
        has = bool(db.get_api(uid, "bybit_key_1"))
        await edit_menu(query,
            f"🔑 <b>Set Bybit Account 1 API Key</b>\n\n"
            f"Status: {'✅ Key saved — new key will replace it' if has else '❌ Not set'}\n\n"
            "Send your Bybit API Key for Account 1.",
            InlineKeyboardMarkup(back_section("section_apis"))
        )

    elif data == "set_api_bybit_2":
        _btn_state["action"]          = "api_bybit_key_2"
        _btn_state["prev_section"]    = "section_apis"
        _btn_state["_api_bybit_slot"] = "2"
        uid = query.from_user.id
        has = bool(db.get_api(uid, "bybit_key_2"))
        await edit_menu(query,
            f"🔑 <b>Set Bybit Account 2 API Key</b>\n\n"
            f"Status: {'✅ Key saved — new key will replace it' if has else '❌ Not set'}\n\n"
            "Send your Bybit API Key for Account 2.",
            InlineKeyboardMarkup(back_section("section_apis"))
        )

    elif data == "set_api_flw":
        _btn_state["action"]       = "api_flw_public_key"
        _btn_state["prev_section"] = "section_apis"
        uid = query.from_user.id
        has = bool(db.get_api(uid, "flw_secret_key"))
        status_line = "✅ Already configured — new values will replace existing ones" if has else "❌ Not yet configured"
        await edit_menu_html(query,
            f"🟢 <b>Set Flutterwave API</b>\n\n"
            f"Status: {status_line}\n\n"
            f"You will enter <b>3 credentials</b> one at a time:\n"
            f"  1️⃣ FLW_PUBLIC_KEY\n"
            f"  2️⃣ FLW_SECRET_HASH\n"
            f"  3️⃣ FLW_SECRET_KEY\n\n"
            f"<b>Step 1 of 3:</b> Send your <b>FLW_PUBLIC_KEY</b>\n"
            f"<i>(starts with FLWPUBK_ — Flutterwave dashboard → Settings → API)</i>",
            InlineKeyboardMarkup(back_section("section_apis"))
        )

    elif data == "set_api_paga":
        _btn_state["action"]       = "api_paga_api_key"
        _btn_state["prev_section"] = "section_apis"
        uid = query.from_user.id
        has = bool(db.get_api(uid, "paga_principal"))
        await edit_menu(query,
            f"🟡 <b>Set Paga API</b>\n\n"
            f"Status: {'✅ Already configured — new values will replace it' if has else '❌ Not set'}\n\n"
            "Step 1 of 3: Send your *PAGA_API_KEY*\n_(HMAC Hash Key from Paga dashboard)_",
            InlineKeyboardMarkup(back_section("section_apis"))
        )

    elif data == "delete_apis":
        uid_d = query.from_user.id
        bk1 = "✅" if db.get_api(uid_d, "bybit_key_1")    else "—"
        bk2 = "✅" if db.get_api(uid_d, "bybit_key_2")    else "—"
        fk  = "✅" if db.get_api(uid_d, "flw_secret_key")  else "—"
        pk  = "✅" if db.get_api(uid_d, "paga_principal") else "—"
        await edit_menu(query,
            f"🗑 <b>Delete API Keys</b>\n\n"
            f"Choose which keys to delete. This cannot be undone.\n\n"
            f"Bybit Account 1: {bk1}\n"
            f"Bybit Account 2: {bk2}\n"
            f"Flutterwave: {fk}\n"
            f"Paga: {pk}",
            InlineKeyboardMarkup([
                [InlineKeyboardButton(f"🔑 Delete Bybit Acct 1 API {bk1}", callback_data="delete_bybit1_apis")],
                [InlineKeyboardButton(f"🔑 Delete Bybit Acct 2 API {bk2}", callback_data="delete_bybit2_apis")],
                [InlineKeyboardButton(f"🟢 Delete Flutterwave API {fk}",   callback_data="delete_flw_apis")],
                [InlineKeyboardButton(f"🟡 Delete Paga API {pk}",          callback_data="delete_paga_apis")],
                [InlineKeyboardButton("🗑 Delete ALL APIs",                 callback_data="delete_apis_confirm")],
                [InlineKeyboardButton("❌ Cancel",                          callback_data="section_apis")],
            ])
        )

    elif data == "delete_apis_confirm":
        uid_del = query.from_user.id
        db.delete_all_apis(uid_del)
        await edit_menu(query,
            "✅ *All API keys deleted.*\n\n"
            "Your account is still active but API credentials have been removed.\n"
            "Re-enter them anytime via 🔑 Set APIs.",
            InlineKeyboardMarkup([*back_section("section_apis")])
        )

    # ── Granular delete confirmations ──
    elif data == "delete_bybit1_apis":
        uid_d = query.from_user.id
        has   = bool(db.get_api(uid_d, "bybit_key_1"))
        await edit_menu(query,
            f"🔑 <b>Delete Bybit Account 1 API?</b>\n\n"
            f"Status: {'✅ Saved' if has else '❌ Already empty'}\n\n"
            "This permanently removes your Account 1 API key and secret.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Yes, Delete", callback_data="delete_bybit1_confirm")],
                [InlineKeyboardButton("❌ Cancel",       callback_data="delete_apis")],
            ])
        )

    elif data == "delete_bybit1_confirm":
        uid_del = query.from_user.id
        db.save_api(uid_del, "bybit_key_1",    "")
        db.save_api(uid_del, "bybit_secret_1", "")
        # If this user is currently on slot 1, reset their slot to 0 (no global change)
        if _s(uid_del).selected_slot == 0:
            logger.info(f"[APIs] Bybit Account 1 keys deleted for user {uid_del} (was on slot 1)")
        await edit_menu(query,
            "✅ *Bybit Account 1 API deleted.*\n\nYou can re-add it anytime via 🔑 Set APIs.",
            InlineKeyboardMarkup([*back_section("section_apis")])
        )

    elif data == "delete_bybit2_apis":
        uid_d = query.from_user.id
        has   = bool(db.get_api(uid_d, "bybit_key_2"))
        await edit_menu(query,
            f"🔑 <b>Delete Bybit Account 2 API?</b>\n\n"
            f"Status: {'✅ Saved' if has else '❌ Already empty'}\n\n"
            "This permanently removes your Account 2 API key and secret.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Yes, Delete", callback_data="delete_bybit2_confirm")],
                [InlineKeyboardButton("❌ Cancel",       callback_data="delete_apis")],
            ])
        )

    elif data == "delete_bybit2_confirm":
        uid_del = query.from_user.id
        db.save_api(uid_del, "bybit_key_2",    "")
        db.save_api(uid_del, "bybit_secret_2", "")
        # If this user is currently on slot 2, reset their slot to 0 (no global change)
        if _s(uid_del).selected_slot == 1:
            _s(uid_del).selected_slot = 0
            logger.info(f"[APIs] Bybit Account 2 keys deleted for user {uid_del} — slot reset to 1")
        await edit_menu(query,
            "✅ *Bybit Account 2 API deleted.*\n\nYou can re-add it anytime via 🔑 Set APIs.",
            InlineKeyboardMarkup([*back_section("section_apis")])
        )

    elif data == "delete_flw_apis":
        uid_d = query.from_user.id
        has   = bool(db.get_api(uid_d, "flw_secret_key"))
        status_str = "✅ Saved" if has else "❌ Already empty"
        await edit_menu_html(query,
            f"🟢 <b>Delete Flutterwave API?</b>\n\n"
            f"Status: {status_str}\n\n"
            "This permanently removes all 3 FLW credentials:\n"
            "FLW_PUBLIC_KEY, FLW_SECRET_HASH, FLW_SECRET_KEY",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Yes, Delete", callback_data="delete_flw_confirm")],
                [InlineKeyboardButton("❌ Cancel",       callback_data="delete_apis")],
            ])
        )

    elif data == "delete_flw_confirm":
        uid_del = query.from_user.id
        for k in ("flw_public_key", "flw_secret_hash", "flw_secret_key"):
            db.save_api(uid_del, k, "")
        logger.info(f"[APIs] All FLW keys deleted for user {uid_del}")
        await edit_menu_html(query,
            "✅ <b>Flutterwave API deleted.</b>\n\nAll 3 credentials removed.\n"
            "You can re-add them anytime via 🔑 Set APIs.",
            InlineKeyboardMarkup([*back_section("section_apis")])
        )

    elif data == "delete_paga_apis":
        uid_d = query.from_user.id
        has   = bool(db.get_api(uid_d, "paga_principal"))
        await edit_menu(query,
            f"🟡 <b>Delete Paga API?</b>\n\n"
            f"Status: {'✅ Saved' if has else '❌ Already empty'}\n\n"
            "This permanently removes your Paga Principal, Credential and API Key.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Yes, Delete", callback_data="delete_paga_confirm")],
                [InlineKeyboardButton("❌ Cancel",       callback_data="delete_apis")],
            ])
        )

    elif data == "delete_paga_confirm":
        uid_del = query.from_user.id
        for k in ("paga_principal", "paga_credential", "paga_api_key"):
            db.save_api(uid_del, k, "")
        logger.info(f"[APIs] Paga keys deleted for user {uid_del}")
        await edit_menu(query,
            "✅ *Paga API deleted.*\n\nYou can re-add it anytime via 🔑 Set APIs.",
            InlineKeyboardMarkup([*back_section("section_apis")])
        )

    # ── ⬆️ Upgrade Plan ──
    elif data == "upgrade_plan":
        uid   = query.from_user.id
        badge = sub.plan_badge(uid)
        exp   = db.get_plan_expiry_str(uid)
        user_rec = db.get_user(uid)
        pend  = user_rec.get("upgrade_pending", False) if user_rec else False
        if db.is_pro(uid):
            await edit_menu(query,
                f"💎 <b>You are already on Pro!</b>\n\n{exp}\n\nAll features are unlocked.",
                InlineKeyboardMarkup(back_main())
            )
            return
        if pend:
            await edit_menu(query,
                "⏳ *Upgrade request already pending.*\n\n"
                "The admin will review and approve shortly.\n"
                "You will receive a notification when approved.",
                InlineKeyboardMarkup(back_main())
            )
            return
        await edit_menu(query,
            f"⬆️ <b>Upgrade to Pro Plan</b>\n\n"
            f"Current: {badge}\n\n"
            f"Pro unlocks:\n"
            f"  ✅ Auto Price Update bot\n"
            f"  ✅ Order Monitor + Chat Monitor\n"
            f"  ✅ Auto-Pay (Bybit, FLW, Paga)\n"
            f"  ✅ Buyer Protection & Name Match\n"
            f"  ✅ All ad management features\n\n"
            f"Tap <b>Request Upgrade</b> to send a request to the admin.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Request Upgrade", callback_data="upgrade_request_yes")],
                [InlineKeyboardButton("❌ Cancel",          callback_data="main_menu")],
            ])
        )

    elif data == "upgrade_request_yes":
        _btn_state["action"] = "upgrade_contact"
        await edit_menu(query,
            "📞 <b>One more step before we submit your request</b>\n\n"
            "Send your Telegram username or WhatsApp number (with country code) so the admin can reach you before approving:\n\n"
            "• Telegram: <code>@johnsmith</code>\n"
            "• WhatsApp: <code>+2348012345678</code>",
            InlineKeyboardMarkup(back_main())
        )
                # The background _upgrade_notifier_loop will retry in 30 s

    # ── 🎵 Convert a downloaded video to audio ──
    elif data.startswith("conv_audio_"):
        # IMPORTANT: this callback's message IS the video itself. edit_menu()
        # tries edit_message_caption() first, which succeeds on a video
        # message too — so calling it here would silently rewrite the
        # video's own caption (and any Main Menu button attached that way
        # would then try to turn this same video message into the full
        # dashboard). Everything below sends separate NEW messages instead,
        # and only ever touches the video's reply_markup (never its caption
        # or the video itself) to clear the button once it's been used.
        uid         = query.from_user.id
        sess        = _s(uid)
        download_id = data[len("conv_audio_"):]
        entry       = sess.video_downloads.get(download_id)   # per-user dict — another user's ID can never match here
        if not entry:
            await query.answer(
                f"⌛ This video has expired (files are auto-deleted after {mediadl.FILE_TTL_SECONDS}s). Send the link again.",
                show_alert=True
            )
            return

        await query.answer("🎵 Converting to audio...")
        result = await asyncio.get_event_loop().run_in_executor(None, mediadl.convert_to_audio, entry["file_path"])
        if not result["ok"]:
            msg = (f"⌛ This video has expired (files are auto-deleted after {mediadl.FILE_TTL_SECONDS} seconds).\n\n"
                   "Send the link again to get a fresh copy.") if result["reason"] == "expired" else f"❌ {result['reason']}"
            await context.bot.send_message(chat_id=uid, text=msg)
            return
        try:
            with open(result["audio_path"], "rb") as f:
                await context.bot.send_audio(chat_id=uid, audio=f, caption="🎵 Converted from your video")
            try:
                await query.edit_message_reply_markup(reply_markup=None)   # clear the button only — video/caption untouched
            except Exception:
                pass
        except Exception as e:
            logger.error(f"[MediaDL] send_audio failed: {type(e).__name__}")
            await context.bot.send_message(chat_id=uid, text="❌ Could not send the audio file.")

    # ── 📢 Broadcast — confirm/cancel ──
    elif data == "broadcast_confirm":
        if not is_admin(tuser.id):
            return
        draft = user_state.get("broadcast_draft")
        if not draft:
            await query.answer("❌ No broadcast draft found — start again with /broadcast.", show_alert=True)
            return
        user_state["broadcast_draft"] = None
        _bc_target = user_state.get("broadcast_target") or {"mode": "all", "ids": []}
        user_state["broadcast_target"] = None
        await query.answer("📢 Broadcasting — this runs in the background, you'll get a summary when it's done.", show_alert=True)
        try:
            await query.edit_message_reply_markup(reply_markup=None)   # clear buttons only — preview content untouched
        except Exception:
            pass
        asyncio.create_task(_run_broadcast(context.bot, query.message.chat_id, draft, _bc_target))

    elif data == "broadcast_cancel":
        if not is_admin(tuser.id):
            return
        user_state["broadcast_draft"] = None
        user_state["broadcast_target"] = None
        await query.answer("❌ Broadcast cancelled.")
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass

    # ── 💬 Contact Support — prompt for a message ──
    elif data == "contact_support":
        _btn_state["action"] = "support_message"
        await edit_menu(query,
            "💬 <b>Contact Support</b>\n\n"
            "Send your message and the admin will get back to you directly.",
            InlineKeyboardMarkup(back_main())
        )

    # ── 💬 Admin taps Reply on a forwarded support message ──
    elif data.startswith("support_reply_"):
        if not is_admin(tuser.id):
            return
        target_uid = data[len("support_reply_"):]
        try:
            target_uid = int(target_uid)
        except ValueError:
            await query.answer("❌ Invalid user ID.", show_alert=True)
            return
        user_state["support_reply_target"] = target_uid
        user_state["action"] = "support_reply_awaiting"
        await query.answer()
        target_user = db.get_user(target_uid)
        target_label = target_user.get("username") or target_user.get("display_name") or str(target_uid) if target_user else str(target_uid)
        await context.bot.send_message(
            chat_id=query.message.chat_id,
            text=f"↩️ Type your reply to @{_esc(target_label)} (<code>{target_uid}</code>):",
            parse_mode="HTML"
        )

    # ── 🎬 Video Downloader — prompt for a link ──
    elif data == "video_downloader":
        _btn_state["action"] = "video_link"
        await edit_menu(query,
            "🎬 <b>Social Media Video Downloader</b>\n\n"
            "Send me a video link (YouTube, TikTok, Instagram, Twitter/X, Facebook, etc.) "
            "and I'll download it for you.\n\n"
            f"⏱ Videos are kept for {mediadl.FILE_TTL_SECONDS} seconds after download — "
            "if you want the audio version, tap 🎵 Convert to Audio right away.",
            InlineKeyboardMarkup(back_main())
        )

    # ── 🎁 Referrals ──
    elif data == "referrals":
        uid  = query.from_user.id
        bot_username = (await context.bot.get_me()).username
        code = db.get_or_create_referral_code(uid)
        link = f"https://t.me/{bot_username}?start=ref_{code}"
        bal  = db.get_referral_balance(uid)
        rows = db.get_referrals_for(uid)

        status_icon = {"none": "⏳", "pending": "💵", "approved": "✅"}
        if rows:
            invite_lines = []
            for r in rows[:15]:
                uname = _esc(r.get("referred_username") or "someone")
                icon  = status_icon.get(r.get("reward_status"), "•")
                invite_lines.append(f"{icon} @{uname}")
            invite_block = "\n".join(invite_lines)
            if len(rows) > 15:
                invite_block += f"\n…and {len(rows) - 15} more"
        else:
            invite_block = "No referrals yet — share your link below!"

        upgraded_count = sum(1 for r in rows if r.get("reward_status") in ("pending", "approved"))

        keyboard = [
            [InlineKeyboardButton("💸 Withdraw",            callback_data="withdraw_start")],
            [InlineKeyboardButton("📜 Withdrawal History",  callback_data="withdraw_history")],
        ] + back_main()

        await edit_menu(query,
            f"🎁 <b>Your Referral Program</b>\n\n"
            f"Share your link — when someone joins and later upgrades to "
            f"Pro, you earn <b>₦{REFERRAL_REWARD_NGN:,}</b> once the admin approves it.\n\n"
            f"🔗 <b>Your link:</b>\n<code>{link}</code>\n\n"
            f"👥 Total referred: <b>{len(rows)}</b>\n"
            f"💎 Upgraded to Pro: <b>{upgraded_count}</b>\n"
            f"💰 Available balance: <b>₦{bal['balance']:,}</b>\n"
            f"📈 Total earned (lifetime): <b>₦{bal['total_earned']:,}</b>\n\n"
            f"<b>Your invites:</b>\n{invite_block}\n\n"
            f"⏳ pending upgrade · 💵 commission pending · ✅ paid to balance\n\n"
            f"Minimum withdrawal: ₦{MIN_WITHDRAWAL_NGN:,}",
            InlineKeyboardMarkup(keyboard)
        )

    # ── 💸 Withdraw — start flow (collects bank details, then amount) ──
    elif data == "withdraw_start":
        uid = query.from_user.id
        bal = db.get_referral_balance(uid)

        if bal["balance"] < MIN_WITHDRAWAL_NGN:
            await edit_menu(query,
                f"💸 <b>Withdraw</b>\n\n"
                f"❌ Insufficient balance.\n\n"
                f"💰 Available balance: ₦{bal['balance']:,}\n"
                f"Minimum withdrawal: ₦{MIN_WITHDRAWAL_NGN:,}\n\n"
                f"Keep referring — once your balance reaches the minimum you can withdraw here.",
                InlineKeyboardMarkup(back_main())
            )
        else:
            _btn_state["action"] = "withdraw_acct_number"
            _btn_state["withdraw_temp"] = {}
            await edit_menu(query,
                f"💸 <b>Withdraw — Bank Details</b>\n\n"
                f"💰 Available balance: ₦{bal['balance']:,}\n\n"
                f"Step 1 of 4 — send your <b>bank account number</b>.",
                InlineKeyboardMarkup(back_main())
            )

    # ── 📜 Withdrawal history ──
    elif data == "withdraw_history":
        uid  = query.from_user.id
        rows = db.get_withdrawals_for(uid)
        status_icon = {"pending": "⏳ Pending", "completed": "✅ Completed", "rejected": "❌ Rejected"}
        if not rows:
            body = "No withdrawal requests yet."
        else:
            lines = []
            for w in rows[:15]:
                icon = status_icon.get(w.get("status"), "?")
                line = f"{icon} — ₦{w['amount']:,} — <code>{w['withdrawal_id']}</code> ({_esc(w.get('requested_at',''))})"
                if w.get("status") == "rejected" and w.get("reject_reason"):
                    line += f"\n   Reason: {_esc(w['reject_reason'])}"
                lines.append(line)
            body = "\n".join(lines)
            if len(rows) > 15:
                body += f"\n…and {len(rows) - 15} more"

        await edit_menu(query,
            f"📜 <b>Your Withdrawal History</b>\n\n{body}",
            InlineKeyboardMarkup(back_main())
        )

    # ── 🟢/🔴 Toggle Price Update ──
    elif data == "toggle_refresh":
        sess     = _s(tuser.id)
        slot_idx = sess.editing_slot
        s        = _ad_settings(sess, slot_idx)
        label    = _ad_slot_label(slot_idx)
        if _ad_running(sess, slot_idx):
            ad_data_now = _ad_data_of(sess, slot_idx)
            _is_usdt_triad_slot = (
                slot_idx in (-2, -3) or
                (s.get("mode") == "ad_copy"
                 and ad_data_now.get("tokenId","").upper() == "USDT"
                 and ad_data_now.get("currencyId","").upper() == "USD")
            )
            _set_ad_running(sess, slot_idx, False)
            _set_ad_task(sess, slot_idx, None)
            _set_ad_current_price(sess, slot_idx, Decimal("0"))
            if _is_usdt_triad_slot:
                # Recompute the participant set now that this one dropped
                # out — stops the shared coordinator if fewer than 2 are
                # left running, or hands the sole survivor (if any) back
                # to the plain solo Ad Copy loop.
                await _usdt_triad_reconcile(context.bot, chat_id, sess)
            _maybe_snapshot_resume_state(tuser.id)
            await edit_menu(query,
                f"🔴 <b>{label} price update stopped.</b>\n\n" + ads_section_text(tuser.id),
                ads_section_keyboard(tuser.id)
            )
        else:
            ad_data = _ad_data_of(sess, slot_idx)
            if not ad_data or not s.get("ad_id"):
                hint_text = next_setup_hint(tuser.id) if slot_idx == -1 else "Set this ad's Ad ID and fetch its details first."
                await edit_menu(query,
                    f"❌ Not ready:\n\n_{hint_text}_",
                    InlineKeyboardMarkup(back_section("section_ads"))
                )
                return
            # ── Interval floor — defense in depth (already enforced when the
            # value was entered, but re-checked here in case of stale state) ──
            # USDT/USD runs on a seconds-level floor (5s) rather than the
            # 2-minute one, so it must be checked against its own rule —
            # otherwise its synced-down minutes value would fail the
            # minutes floor and block the ad from ever starting.
            _floor = _interval_floor_secs(s, ad_data)
            if _floor is not None:
                ok, err = validate_interval_seconds(_ad_interval_seconds(s, ad_data), floor=_floor)
            else:
                ok, err = validate_interval(s.get("interval", 2))
            if not ok:
                await edit_menu(query, err, InlineKeyboardMarkup(back_section("section_ads")))
                return
            # ── Float % range check — defense in depth (already enforced
            # when the value was entered, re-checked here in case of stale
            # state). Matching another active ad's % is allowed — the bot
            # keeps the actual posted PRICES apart live, in the loop
            # itself, not by restricting the % at this stage. ──
            if s.get("mode") == "floating":
                fok, ferr = validate_float_pct(
                    ad_data.get("currencyId","NGN"), ad_data.get("tokenId","USDT"),
                    s.get("float_pct", 0)
                )
                if not fok:
                    await edit_menu(query, ferr, InlineKeyboardMarkup(back_section("section_ads")))
                    return
            # ── Conflict guard: block auto-update while order/chat monitor is running ──
            # Running both simultaneously saturates the shared thread pool and event loop,
            # causing Telegram timeouts for ALL users. Users must choose one or the other.
            active = _active_monitor_names(sess)
            if active:
                await edit_menu(query,
                    "⚠️ <b>Cannot start Auto-Update</b>\n\n"
                    f"<b>{' and '.join(active)}</b> is currently active.\n\n"
                    "Running Ad Auto-Update together with Order Monitor, Chat Monitor or Auto-Pay "
                    "overloads the bot and causes delays for all users.\n\n"
                    "Please turn those off first, then start Auto-Update.",
                    InlineKeyboardMarkup(back_section("section_ads"))
                )
                return
            # ── BTC/NGN Ad Copy exclusivity — defense in depth ──
            # The real gate is at mode-switch time (set_mode_ad_copy), but
            # that only catches it if the ad's pair was already known AT
            # THAT moment. A slot switched to ad_copy BEFORE its ad_id was
            # ever fetched (ad_data empty, so the pair check couldn't run
            # yet) could slip through and only turn out to be BTC/NGN
            # later, after a fetch. So re-check here too, right before
            # actually starting — two BTC/NGN ad_copy loops running
            # together would both chase the same market list and, worse,
            # each other's freshly-posted prices, fighting for the same
            # band.
            if s.get("mode") == "ad_copy" and _is_btc_ngn_ad(ad_data):
                _existing_btc_copy = _find_btc_ngn_ad_copy_slot(sess, exclude_slot=slot_idx)
                if _existing_btc_copy is not None:
                    await edit_menu(query,
                        f"⚠️ <b>Cannot start {label}</b>\n\n"
                        f"<b>{_ad_slot_label(_existing_btc_copy)}</b> is already running Ad Copy for BTC/NGN.\n\n"
                        f"Only one BTC/NGN Ad Copy ad is allowed at a time — switch "
                        f"{_ad_slot_label(_existing_btc_copy)} to a different mode first.",
                        InlineKeyboardMarkup(back_section("section_ads"))
                    )
                    return
            mode     = s.get("mode","fixed")
            interval = s.get("interval",2)
            if _ad_running(sess, slot_idx):
                # A concurrent press already won the race and started this
                # ad while we were validating above — don't spin up a
                # second task for the same slot. Two tasks both polling and
                # editing the same ad_id independently is exactly what
                # caused near-simultaneous MODIFY calls with drifting
                # internal price state and repeated 90043 rejections.
                await edit_menu(query,
                    f"⚠️ <b>{label} is already running.</b>\n\n" + ads_section_text(tuser.id),
                    ads_section_keyboard(tuser.id)
                )
                return
            # ── Ad 4/5/6: pair rule + access (trial / approval) ──
            if _is_ad456(slot_idx):
                _pe = _ad456_pair_error(slot_idx, ad_data)
                if _pe:
                    await edit_menu(query, _pe, InlineKeyboardMarkup(back_section("section_ads")))
                    return
                if _ad456_st(tuser.id)["state"] not in ("available", "trial", "approved"):
                    await edit_menu(query, _ad456_block_text(tuser.id), _ad456_request_keyboard(tuser.id))
                    return
            # ── Same-pair rules (USDT/USD single-ad with Ad 6, BTC/USD max 4) ──
            _conf = _ad_pair_conflict(sess, slot_idx, ad_data)
            if _conf:
                await edit_menu(query, _conf, InlineKeyboardMarkup(back_section("section_ads")))
                return
            _trial_just_started = False
            if _is_ad456(slot_idx) and not is_admin(tuser.id) and _ad456_st(tuser.id)["state"] == "available":
                _trial_just_started = db.start_ad456_trial(tuser.id)
            _reset_ad_failures(sess, slot_idx)
            _set_ad_running(sess, slot_idx, True)   # set BEFORE create_task, no await in between — closes the race
            _is_usdt_triad_slot = (
                slot_idx in (-2, -3) or
                (mode == "ad_copy"
                 and ad_data.get("tokenId","").upper() == "USDT"
                 and ad_data.get("currencyId","").upper() == "USD")
            )
            if _is_usdt_triad_slot:
                # _usdt_triad_reconcile creates whichever task is actually
                # appropriate itself: the plain solo Ad Copy loop if this
                # is the only active participant right now, or the shared
                # rank-rotation coordinator if 2+ of {USDT AD1, AD2, AD3}
                # are now active together. Nothing more to do here either way.
                await _usdt_triad_reconcile(context.bot, chat_id, sess)
            else:
                task = asyncio.create_task(auto_update_loop(context.bot, chat_id, slot_idx))
                _set_ad_task(sess, slot_idx, task)
            _maybe_snapshot_resume_state(tuser.id)
            if _trial_just_started:
                _nm = _esc(tuser.first_name or tuser.username or "there")
                await _safe_send(context.bot, chat_id=chat_id, parse_mode="HTML", text=(
                    f"🎉🥳 <b>Congratulations, {_nm}!</b> 🎊\n\n"
                    f"You've unlocked a <b>1-day free trial</b> of <b>Ad 4, Ad 5 and Ad 6</b>! 🚀🔥\n"
                    f"⏳ Your trial ends: <code>{_ad456_st(tuser.id)['trial_ends']}</code>\n\n"
                    f"After that you can request access from the admin to keep using them — "
                    f"if approved, they stay active until your Pro plan expires. 💎"))
            await edit_menu(query,
                f"🟢 <b>{label} price update started!</b>\n🔀 <code>{_mode_display_label(mode)}</code> | ⏱ every <code>{_ad_interval_label(s, ad_data)}</code>\n\n"
                + ads_section_text(tuser.id),
                ads_section_keyboard(tuser.id)
            )

    # ── 🔀 Multi-ad: switch which ad the menu is editing ──
    elif data in ("edit_ad_1", "edit_ad_2", "edit_ad_3", "edit_ad_4", "edit_ad_5", "edit_ad_6"):
        sess = _s(tuser.id)
        target = int(data[-1]) - 2   # "edit_ad_1" -> -1, "edit_ad_2" -> 0 ... "edit_ad_6" -> 4
        if _is_ad456(target):
            # Pro-only. Expired trial / free / pending → pop-up with the request button.
            if _ad456_st(tuser.id)["state"] not in ("available", "trial", "approved"):
                if sess.editing_slot in AD456_SLOTS:
                    sess.editing_slot = -1
                await edit_menu(query, _ad456_block_text(tuser.id), _ad456_request_keyboard(tuser.id))
                return
            # Positions are fixed (Ad 4 = extra index 2), so create any missing
            # earlier slots as empty placeholders.
            while len(sess.extra_ad_slots) <= target:
                sess.add_ad_slot()
            _save_settings(tuser.id)
            sess.editing_slot = target
        elif target == -1 or target < len(sess.extra_ad_slots):
            sess.editing_slot = target
        await edit_menu(query, ads_section_text(tuser.id), ads_section_keyboard(tuser.id))

    # ── 📨 Request Ad 4/5/6 access (after the trial) ──
    elif data == "request_ad456":
        st = _ad456_st(tuser.id)["state"]
        if st == "pending":
            await edit_menu(query, _ad456_block_text(tuser.id), _ad456_request_keyboard(tuser.id))
            return
        if st not in ("trial_expired", "rejected"):
            await edit_menu(query, "ℹ️ You don't need to request access right now.", InlineKeyboardMarkup(back_section("section_ads")))
            return
        db.request_ad456_access(tuser.id)
        uname = f"@{tuser.username}" if tuser.username else "(no username)"
        admin_text = (
            f"📨 <b>Ad 4 / Ad 5 / Ad 6 access requested</b>\n\n"
            f"User: <code>{tuser.id}</code> {uname} — {_esc(tuser.first_name or '')}\n"
            f"Plan: {sub.plan_badge(tuser.id)}\n\n"
            f"✅ Approve: <code>/approvead456 {tuser.id}</code>\n"
            f"❌ Reject: <code>/rejectad456 {tuser.id}</code>"
        )
        _kb = InlineKeyboardMarkup([[
            InlineKeyboardButton("✅ Approve", callback_data=f"ad456_ok_{tuser.id}"),
            InlineKeyboardButton("❌ Reject",  callback_data=f"ad456_no_{tuser.id}"),
        ]])
        for admin_id in list(_admin_chat_ids):
            try:
                await context.bot.send_message(chat_id=admin_id, text=admin_text, parse_mode="HTML", reply_markup=_kb)
            except Exception as e:
                logger.warning(f"[Ad456] Failed to notify admin {admin_id}: {e}")
        await edit_menu(query,
            "📨 <b>Request sent</b>\n\nYour Ad 4 / Ad 5 / Ad 6 access request has been sent to the admin — "
            "you'll be notified here once it's reviewed.",
            InlineKeyboardMarkup(back_section("section_ads")))

    # ── Admin: inline Approve / Reject on a request ──
    elif data.startswith("ad456_ok_") or data.startswith("ad456_no_"):
        if not is_admin(tuser.id):
            await query.answer("Admin only.", show_alert=True)
            return
        _ok = data.startswith("ad456_ok_")
        try:
            _target = int(data.rsplit("_", 1)[1])
        except ValueError:
            return
        _msg = await _ad456_decide(context.bot, _target, _ok)
        try:
            await query.edit_message_text(_msg, parse_mode="HTML")
        except Exception:
            pass

    # ── ➕ Add another ad slot (up to MAX_ADS_PER_USER) ──
    elif data == "add_ad_slot":
        sess = _s(tuser.id)
        if sess.total_ad_slots() >= MAX_ADS_PER_USER:
            await edit_menu(query, f"❌ Maximum {MAX_ADS_PER_USER} ads per account.", InlineKeyboardMarkup(back_section("section_ads")))
            return
        sess.add_ad_slot()
        sess.editing_slot = len(sess.extra_ad_slots) - 1   # jump straight to editing the new one
        _save_settings(tuser.id)
        await edit_menu(query,
            f"✅ <b>{_ad_slot_label(sess.editing_slot)} added!</b>\n\n"
            "Set its Ad ID, fetch its details, then choose a mode — "
            "it shares this account's Bybit API key and UID with your other ads.\n\n"
            + ads_section_text(tuser.id),
            ads_section_keyboard(tuser.id)
        )

    # ── 🗑 Remove the ad slot currently being edited ──
    elif data == "remove_ad_slot":
        sess = _s(tuser.id)
        slot_idx = sess.editing_slot
        if slot_idx == -1:
            await edit_menu(query, "❌ Ad 1 can't be removed — stop it instead.", InlineKeyboardMarkup(back_section("section_ads")))
            return
        label = _ad_slot_label(slot_idx)
        sess.remove_ad_slot(slot_idx)
        sess.editing_slot = -1   # back to Ad 1
        _save_settings(tuser.id)
        await edit_menu(query,
            f"🗑 <b>{label} removed.</b>\n\n" + ads_section_text(tuser.id),
            ads_section_keyboard(tuser.id)
        )

    # ── 🗂 All-ads dashboard ──
    elif data == "ads_dashboard":
        await edit_menu(query, ads_dashboard_text(tuser.id), ads_dashboard_keyboard(tuser.id))

    # ── ⏹ Stop one specific ad from the dashboard ──
    elif data in ("stop_ad_1", "stop_ad_2", "stop_ad_3"):
        sess = _s(tuser.id)
        target = int(data[-1]) - 2
        sess.stop_ad_slot(target)
        _set_ad_current_price(sess, target, Decimal("0"))
        await edit_menu(query,
            f"🔴 <b>{_ad_slot_label(target)} stopped.</b>\n\n" + ads_dashboard_text(tuser.id),
            ads_dashboard_keyboard(tuser.id)
        )

    # ── ⏹ Stop all ads in one tap ──
    elif data == "stop_all_ads":
        sess = _s(tuser.id)
        for i in range(-1, len(sess.extra_ad_slots)):
            sess.stop_ad_slot(i)
            _set_ad_current_price(sess, i, Decimal("0"))
        await edit_menu(query,
            "🔴 <b>All ads stopped.</b>\n\n" + ads_dashboard_text(tuser.id),
            ads_dashboard_keyboard(tuser.id)
        )

    # ── ✅ Mark as Paid ──
    elif data.startswith("pay_") and not data.startswith("paywarn_"):
        order_id = data[4:]
        # ── Duplicate action guard ──
        if _is_order_finalized(chat_id, order_id):
            await query.answer("✅ Already processed — no action needed.", show_alert=True)
            return
        async with _get_order_lock(chat_id, order_id):
            if _is_order_finalized(chat_id, order_id):
                await query.answer("✅ Already processed.", show_alert=True)
                return
            await context.bot.send_message(chat_id=chat_id,
                text=f"⏳ Marking order <code>{_esc(order_id)}</code> as paid...", parse_mode="HTML")
            det = await asyncio.get_event_loop().run_in_executor(None, partial(get_order_detail, order_id, creds=get_user_creds(tuser.id)))
            if det.get("retCode",-1) != 0:
                await context.bot.send_message(chat_id=chat_id,
                    text=f"❌ Could not fetch order\n<code>{_esc(det.get('retMsg',''))}</code>", parse_mode="HTML")
                return
            order_detail = det.get("result",{})
            pay_term     = order_detail.get("confirmedPayTerm",{}) or {}
            if not pay_term:
                terms    = order_detail.get("paymentTermList",[])
                pay_term = terms[0] if terms else {}
            payment_type = str(pay_term.get("paymentType",""))
            payment_id   = str(pay_term.get("id",""))
            if not payment_type or not payment_id:
                await context.bot.send_message(chat_id=chat_id,
                    text="❌ No payment info found. Buyer may not have selected payment yet.", parse_mode="HTML")
                return
            result = await asyncio.get_event_loop().run_in_executor(
                None, partial(mark_order_paid, order_id, payment_type, payment_id, creds=get_user_creds(chat_id))
            )
            if result.get("retCode", result.get("ret_code",-1)) == 0:
                _s(tuser.id).paid_order_ids.add(order_id)
                _track_buy_volume(tuser.id, order_id, order_detail)
                # ── Edit original message: remove buttons, show status badge ──
                await _update_order_message_final(context.bot, chat_id, order_id, "Completed", "completed")
                await context.bot.send_message(chat_id=chat_id,
                    text=f"✅ <b>Order marked as paid!</b>\n<code>{_esc(order_id)}</code>", parse_mode="HTML")
            else:
                await context.bot.send_message(chat_id=chat_id,
                    text=f"❌ Failed\n<code>{_esc(result.get('retMsg',''))}</code>", parse_mode="HTML")

    # ── ⚠️ Mark Paid + Warn ──
    elif data.startswith("paywarn_"):
        order_id = data[8:]
        # ── Duplicate action guard ──
        if _is_order_finalized(chat_id, order_id):
            await query.answer("✅ Already processed — no action needed.", show_alert=True)
            return
        async with _get_order_lock(chat_id, order_id):
            if _is_order_finalized(chat_id, order_id):
                await query.answer("✅ Already processed.", show_alert=True)
                return
            await context.bot.send_message(chat_id=chat_id,
                text=f"⏳ Marking paid + sending warning for <code>{_esc(order_id)}</code>...", parse_mode="HTML")
            det = await asyncio.get_event_loop().run_in_executor(None, partial(get_order_detail, order_id, creds=get_user_creds(tuser.id)))
            if det.get("retCode",-1) != 0:
                await context.bot.send_message(chat_id=chat_id,
                    text=f"❌ <code>{_esc(det.get('retMsg',''))}</code>", parse_mode="HTML")
                return
            order_detail = det.get("result",{})
            pay_term     = order_detail.get("confirmedPayTerm",{}) or {}
            if not pay_term:
                terms    = order_detail.get("paymentTermList",[])
                pay_term = terms[0] if terms else {}
            payment_type = str(pay_term.get("paymentType",""))
            payment_id   = str(pay_term.get("id",""))
            if not payment_type or not payment_id:
                await context.bot.send_message(chat_id=chat_id,
                    text="❌ No payment info found.", parse_mode="HTML")
                return
            pr = await asyncio.get_event_loop().run_in_executor(
                None, partial(mark_order_paid, order_id, payment_type, payment_id, creds=get_user_creds(chat_id))
            )
            if pr.get("retCode", pr.get("ret_code",-1)) == 0:
                _s(tuser.id).paid_order_ids.add(order_id)
                _track_buy_volume(tuser.id, order_id, order_detail)
                mr = await asyncio.get_event_loop().run_in_executor(
                    None, partial(send_chat_message, order_id, SELLER_WARN_MSG,
                                      creds=get_user_creds(chat_id))
                )
                warn_ok = mr.get("retCode", mr.get("ret_code",-1)) == 0
                warn_label = "✅ Warning sent to seller" if warn_ok else f"⚠️ Warning failed: <code>{_esc(mr.get('retMsg',''))}</code>"
                # ── Edit original message: remove buttons, show status badge ──
                final_state = "warned" if warn_ok else "completed"
                await _update_order_message_final(context.bot, chat_id, order_id, "Warning Sent", final_state)
                await context.bot.send_message(chat_id=chat_id,
                    text=f"✅ <b>Order paid!</b> <code>{_esc(order_id)}</code>\n{warn_label}", parse_mode="HTML")
            else:
                await context.bot.send_message(chat_id=chat_id,
                    text=f"❌ Failed\n<code>{_esc(pr.get('retMsg',''))}</code>", parse_mode="HTML")

    # ── 🚫 Seller Cancel Review — Accept ──
    elif data.startswith("sc_accept_"):
        order_id = data[len("sc_accept_"):]
        if order_id not in _s(tuser.id).pending_cancel_reviews:
            await query.answer("This cancel request has already been handled.", show_alert=True)
            return
        await query.answer("Processing...")
        # Remove buttons from the notification message
        try:
            await query.edit_message_reply_markup(reply_markup=InlineKeyboardMarkup([]))
        except Exception:
            pass
        await _handle_cancel_review(context.bot, chat_id, order_id, "PASS")

    # ── 🚫 Seller Cancel Review — Reject (show reason buttons) ──
    elif data.startswith("sc_reject_"):
        order_id = data[len("sc_reject_"):]
        if order_id not in _s(tuser.id).pending_cancel_reviews:
            await query.answer("This cancel request has already been handled.", show_alert=True)
            return
        await query.answer()
        # Replace the Accept/Reject buttons with reason selection buttons
        try:
            await query.edit_message_reply_markup(
                reply_markup=_cancel_reject_reason_buttons(order_id)
            )
        except Exception:
            await context.bot.send_message(
                chat_id=chat_id,
                text=(
                    f"Select your reason for rejecting the cancellation of order "
                    f"<code>{_esc(order_id)}</code>:"
                ),
                reply_markup=_cancel_reject_reason_buttons(order_id),
                parse_mode="HTML"
            )

    # ── 🚫 Seller Cancel Review — Reason chosen ──
    elif data.startswith("sc_reason_"):
        # Format: sc_reason_{order_id}_{reason_key}
        rest     = data[len("sc_reason_"):]
        # reason_key is always one of the 3 fixed strings — split from the right
        parts    = rest.rsplit("_", 1)
        if len(parts) != 2:
            await query.answer("Invalid selection.", show_alert=True)
            return
        order_id, reason_key = parts[0], parts[1]
        if order_id not in _s(tuser.id).pending_cancel_reviews:
            await query.answer("This cancel request has already been handled.", show_alert=True)
            return
        await query.answer("Submitting rejection...")
        # Remove reason buttons
        try:
            await query.edit_message_reply_markup(reply_markup=InlineKeyboardMarkup([]))
        except Exception:
            pass
        await _handle_cancel_review(context.bot, chat_id, order_id, "REJECT", reason_key)

    # ── 🔕 Order Status Badge (noop — already finalized) ──
    elif data.startswith("order_status_noop_"):
        await query.answer("This order has already been processed.", show_alert=False)
        return

    # ── 🪙 Release Coin ──
    elif data.startswith("release_"):
        order_id = data[8:]
        await context.bot.send_message(chat_id=chat_id,
            text=f"⏳ Releasing coins for order <code>{_esc(order_id)}</code>...", parse_mode="HTML")
        result   = await asyncio.get_event_loop().run_in_executor(None, partial(release_assets, order_id, creds=get_user_creds(tuser.id)))
        ret_code = result.get("retCode", result.get("ret_code", -1))
        ret_msg  = result.get("retMsg",  result.get("ret_msg",  ""))
        if ret_code == 0:
            _s(tuser.id).released_ids.add(order_id)
            # Remove the release button from the original message
            try:
                await query.edit_message_reply_markup(reply_markup=InlineKeyboardMarkup([]))
            except Exception:
                pass
            await context.bot.send_message(chat_id=chat_id,
                text=f"🪙 <b>Coins released!</b>\n\nOrder: <code>{order_id}</code>\nBuyer has received their coins. ✅",
                parse_mode="HTML")
        else:
            await context.bot.send_message(chat_id=chat_id,
                text=f"❌ <b>Release failed</b>\nCode: <code>{ret_code}</code>\nMessage: <code>{ret_msg}</code>",
                parse_mode="HTML")


# ─────────────────────────────────────────
# 📝 TEXT INPUT HANDLER
# ─────────────────────────────────────────
async def message_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):

    tuser = update.effective_user
    uid   = tuser.id
    _get_or_register_user(tuser)  # ensure user exists in DB

    text = update.message.text.strip()

    # ── Per-user isolated state ──
    # Admin uses the global user_state dict.
    # Non-admin users get their own state via context.user_data so their
    # API key inputs are isolated and don't collide with the admin's state.
    if is_admin(uid):
        _state = user_state
    else:
        if "state" not in context.user_data:
            context.user_data["state"] = {}
        _state = context.user_data["state"]

    action = _state.get("action")
    prev   = _state.get("prev_section", "main_menu")

    async def reply_with_back(msg: str):
        """Reply with success message + back-to-previous button."""
        await update.message.reply_text(msg, parse_mode="HTML", reply_markup=back_prev(prev))

    # ── Bybit API — slot-aware (Account 1 or Account 2) ──
    if action in ("api_bybit_key", "api_bybit_key_1", "api_bybit_key_2"):
        slot = "2" if action == "api_bybit_key_2" else "1"
        val  = text.strip()
        next_action = f"api_bybit_secret_{slot}"
        _state["action"]              = next_action
        _state["prev_section"]        = "section_apis"
        _state["_api_bybit_key_temp"] = val
        _state["_api_bybit_slot"]     = slot
        await update.message.reply_text(
            f"✅ Account {slot} API Key received.\n\n"
            f"Step 2 of 2: Send your Bybit Account {slot} <b>API Secret</b>.",
            parse_mode="HTML"
        )
        return

    elif action in ("api_bybit_secret", "api_bybit_secret_1", "api_bybit_secret_2"):
        uid      = update.effective_user.id
        slot     = _state.pop("_api_bybit_slot", "1")
        key_temp = _state.pop("_api_bybit_key_temp", "")
        db.save_api(uid, f"bybit_key_{slot}",    key_temp)
        db.save_api(uid, f"bybit_secret_{slot}", text.strip())
        # Credentials are loaded per-call via get_user_creds() — no global mutation needed.
        _state["action"] = None
        _save_settings(uid)
        await update.message.reply_text(
            f"✅ <b>Bybit Account {slot} API saved!</b>\n\n"
            f"Key and Secret stored securely.\n"
            f"The bot uses Account {slot} keys when Account {slot} is active.",
            parse_mode="HTML",
            reply_markup=back_prev("section_apis")
        )
        return

    # ── Flutterwave 3-step credential input ──
    # Only FLW_PUBLIC_KEY, FLW_SECRET_HASH, FLW_SECRET_KEY are required.
    # FLW_CLIENT_ID and FLW_CLIENT_SECRET are NOT used by the transfer/webhook system.

    elif action == "api_flw_public_key":
        val = text.strip()
        if not val:
            await update.message.reply_text(
                "❌ FLW_PUBLIC_KEY cannot be empty. Please send the value.",
                parse_mode="HTML"
            )
            return
        _state["action"]                   = "api_flw_secret_hash"
        _state["_api_flw_public_key_temp"] = val
        await update.message.reply_text(
            "✅ <b>FLW_PUBLIC_KEY received.</b>\n\n"
            "<b>Step 2 of 3:</b> Send your <b>FLW_SECRET_HASH</b>\n"
            "<i>(Webhook secret hash — set on Flutterwave dashboard → Webhooks)</i>",
            parse_mode="HTML"
        )
        return

    elif action == "api_flw_secret_hash":
        val = text.strip()
        if not val:
            await update.message.reply_text(
                "❌ FLW_SECRET_HASH cannot be empty. Please send the value.",
                parse_mode="HTML"
            )
            return
        _state["action"]                    = "api_flw_secret_key"
        _state["_api_flw_secret_hash_temp"] = val
        await update.message.reply_text(
            "✅ <b>FLW_SECRET_HASH received.</b>\n\n"
            "<b>Step 3 of 3:</b> Send your <b>FLW_SECRET_KEY</b>\n"
            "<i>(Live secret key — starts with FLWSECK_ — used for transfers and payouts)</i>",
            parse_mode="HTML"
        )
        return

    elif action == "api_flw_secret_key":
        uid = update.effective_user.id
        val = text.strip()
        if not val:
            await update.message.reply_text(
                "❌ FLW_SECRET_KEY cannot be empty. Please send the value.",
                parse_mode="HTML"
            )
            return
        public_key  = _state.pop("_api_flw_public_key_temp",  "")
        secret_hash = _state.pop("_api_flw_secret_hash_temp", "")
        secret_key  = val  # primary key used for all API auth and transfers

        db.save_api(uid, "flw_public_key",  public_key)
        db.save_api(uid, "flw_secret_hash", secret_hash)
        db.save_api(uid, "flw_secret_key",  secret_key)

        _state["action"] = None
        _save_settings(uid)
        await update.message.reply_text(
            "✅ <b>Flutterwave API saved!</b>\n\n"
            "All 3 credentials stored securely per your account:\n"
            "  ✔ FLW_PUBLIC_KEY\n"
            "  ✔ FLW_SECRET_HASH\n"
            "  ✔ FLW_SECRET_KEY\n\n"
            "Use /pingflutterwave to test the connection.",
            parse_mode="HTML",
            reply_markup=back_prev("section_apis")
        )
        return

    elif action == "api_paga_api_key":
        val = text.strip()
        if not val:
            await update.message.reply_text(
                "❌ PAGA_API_KEY cannot be empty. Please send the value.",
                parse_mode="HTML"
            )
            return
        _state["action"]                 = "api_paga_credential"
        _state["_api_paga_api_key_temp"] = val
        await update.message.reply_text(
            "✅ <b>PAGA_API_KEY received.</b>\n\n"
            "<b>Step 2 of 3:</b> Send your <b>PAGA_CREDENTIAL</b>\n"
            "<i>(Live Primary Secret Key from Paga dashboard)</i>",
            parse_mode="HTML"
        )
        return

    elif action == "api_paga_credential":
        val = text.strip()
        if not val:
            await update.message.reply_text(
                "❌ PAGA_CREDENTIAL cannot be empty. Please send the value.",
                parse_mode="HTML"
            )
            return
        _state["action"]                     = "api_paga_principal"
        _state["_api_paga_credential_temp"]  = val
        await update.message.reply_text(
            "✅ <b>PAGA_CREDENTIAL received.</b>\n\n"
            "<b>Step 3 of 3:</b> Send your <b>PAGA_PRINCIPAL</b>\n"
            "<i>(Your Public Key / Principal from Paga dashboard)</i>",
            parse_mode="HTML"
        )
        return

    elif action == "api_paga_principal":
        val = text.strip()
        if not val:
            await update.message.reply_text(
                "❌ PAGA_PRINCIPAL cannot be empty. Please send the value.",
                parse_mode="HTML"
            )
            return
        uid = update.effective_user.id
        db.save_api(uid, "paga_api_key",    _state.pop("_api_paga_api_key_temp", ""))
        db.save_api(uid, "paga_credential", _state.pop("_api_paga_credential_temp", ""))
        db.save_api(uid, "paga_principal",  val)
        _state["action"] = None
        _save_settings(uid)
        await update.message.reply_text(
            "✅ <b>Paga API saved!</b>\n\n"
            "All 3 credentials stored securely per your account:\n"
            "  ✔ PAGA_API_KEY\n"
            "  ✔ PAGA_CREDENTIAL\n"
            "  ✔ PAGA_PRINCIPAL\n\n"
            "Use /pingpaga to test the connection.",
            parse_mode="HTML",
            reply_markup=back_prev("section_apis")
        )
        return

    if action == "manage_ad_id":
        _s(uid).settings["manage_ad_id"] = text.strip()
        _s(uid).settings.pop("manage_ad_data", None)   # clear old manage ad data
        _state["action"] = None
        auto_id = _s(uid).settings.get("ad_id", "not set")
        await reply_with_back(
            f"✅ <b>Manage Ad ID saved!</b>\n\n"
            f"Manage Ad ID: <code>{text.strip()}</code>\n"
            f"Auto-Update Ad ID: <code>{auto_id}</code> (unchanged)\n\n"
            f"Now tap <b>📢 Post/Remove Ad</b> → <b>📋 Fetch Manage Ad</b> to load its details."
        )
        return

    elif action == "chat_reply":
        state    = _s(uid).reply_state.pop(uid, {})
        order_id = state.get("order_id", "")
        nick     = state.get("nick", "counterparty")
        _state["action"] = None
        if not order_id:
            await update.message.reply_text("❌ No active reply state. Tap Reply on a message first.")
            return
        result = await asyncio.get_event_loop().run_in_executor(
            None, partial(send_chat_message, order_id, text, creds=get_user_creds(uid))
        )
        rc = result.get("retCode", result.get("ret_code", -1))
        if rc == 0:
            await update.message.reply_text(
                f"✅ <b>Message sent to {nick}</b>\n\nOrder: <code>{order_id}</code>\n💬 <i>{text[:200]}</i>",
                parse_mode="HTML"
            )
            logger.info(f"[ChatReply] Sent to order {order_id}: {text[:100]}")
        else:
            await update.message.reply_text(
                f"❌ Failed to send message\n<code>{result.get('retMsg', result.get('ret_msg',''))}</code>",
                parse_mode="HTML"
            )
        return

    elif action == "ad_id":
        sess = _s(uid)
        slot_idx = sess.editing_slot
        if slot_idx == -1:
            # Save under BOTH the slot-keyed key and the generic fallback key
            slot_str = _get_user_slot_str(uid)
            sess.settings[f"ad_id_{slot_str}"] = text.strip()
            sess.settings["ad_id"]              = text.strip()
            sess.ad_data.clear()
            _save_settings(uid)   # persisted — Ad 1 lives on disk per account slot
            logger.info(f"[AdID] Saved ad_id for user={uid} slot={slot_str} ad_id={text.strip()!r}")
            label = f"Account {slot_str}"
        else:
            # Ad 2/Ad 3's ad_id — now persisted too (see _save_settings),
            # not ephemeral in-memory-only as before.
            s = _ad_settings(sess, slot_idx)
            s["ad_id"] = text.strip()
            _ad_data_of(sess, slot_idx).clear()
            _save_settings(uid)
            logger.info(f"[AdID] Saved ad_id for user={uid} {_ad_slot_label(slot_idx)} ad_id={text.strip()!r}")
            label = _ad_slot_label(slot_idx)
        _state["action"] = None
        hint = next_setup_hint(uid) if slot_idx == -1 else "Now use Fetch Ad Details for this ad."
        await update.message.reply_text(
            f"✅ <b>Ad ID saved for {label}!</b>\n\n"
            f"<code>{_esc(text.strip())}</code>\n\n"
            f"<i>{_esc(hint)}</i>",
            parse_mode="HTML",
            reply_markup=back_prev("section_ads")
        )

    elif action == "bybit_uid":
        # Save under the slot-keyed key ONLY.
        # The generic "bybit_uid" key is synced from the ACTIVE slot's value so it
        # always reflects the current slot without leaking into other slots.
        slot_str = _get_user_slot_str(uid)
        _s(uid).settings[f"bybit_uid_{slot_str}"] = text.strip()
        # Keep generic key in sync with current slot (used by chat monitor etc.)
        _s(uid).settings["bybit_uid"] = text.strip()
        _state["action"] = None
        # Persist to disk immediately so it survives /start, restarts, slot switches
        _save_settings(uid)
        logger.info(f"[UID] Saved bybit_uid for user={uid} slot={slot_str} uid_value={text.strip()!r}")
        hint = next_setup_hint(uid)
        # Return to section_ads with back button pointing to the AD PRICE BOT menu
        try:
            await update.message.reply_text(
                f"✅ <b>UID saved for Account {slot_str}!</b>\n\n"
                f"<code>{_esc(text.strip())}</code>\n\n"
                f"<i>{_esc(hint)}</i>",
                parse_mode="HTML",
                reply_markup=back_prev("section_ads")
            )
        except Exception as _uid_reply_err:
            logger.warning(f"[UID] Reply failed: {_uid_reply_err}")
            await update.message.reply_text(
                f"✅ UID saved: <code>{_esc(text.strip())}</code>",
                parse_mode="HTML"
            )

    elif action == "increment":
        try:
            val = Decimal(text)
            if val <= 0: raise ValueError
            sess = _s(uid)
            slot_idx = sess.editing_slot
            s = _ad_settings(sess, slot_idx)
            s["increment"] = text
            if slot_idx == -1:
                slot_str = _get_user_slot_str(uid)
                sess.settings[f"increment_{slot_str}"] = text
            _save_settings(uid)
            _state["action"] = None
            hint = next_setup_hint(uid) if slot_idx == -1 else ""
            await reply_with_back(f"✅ <b>{_ad_slot_label(slot_idx)} increment saved!</b>\n\n<code>+{_esc(text)}</code> per cycle\n\n<i>{_esc(hint)}</i>")
        except Exception:
            await update.message.reply_text("❌ Send a positive number like `0.05`", parse_mode="HTML")

    elif action == "down_price":
        sess = _s(uid)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        if text.strip().lower() in ("0", "clear", "none", "off", "reset"):
            s["down_price"] = ""
            s["down_mon"] = {}
            _save_settings(uid)
            _state["action"] = None
            await reply_with_back(f"✅ <b>{_ad_slot_label(slot_idx)} Down Price turned off.</b>")
        else:
            _dp_cur = str(_ad_data_of(sess, slot_idx).get("currencyId", "USD")).upper()
            _dp_sym = "₦" if _dp_cur == "NGN" else "$"
            ok, err, val = bybit.validate_down_price(text, _dp_cur)
            if not ok:
                await update.message.reply_text(err, parse_mode="HTML")
            else:
                s["down_price"] = format(val.normalize(), "f")
                # A new threshold starts from a clean state — the next Fast
                # Update raise (re)starts monitoring from the live spot.
                s["down_mon"] = {}
                _save_settings(uid)
                _state["action"] = None
                await reply_with_back(
                    f"✅ <b>{_ad_slot_label(slot_idx)} Down Price saved!</b>\n\n"
                    f"<code>{_dp_sym}{_esc(s['down_price'])}</code> — after a Fast Update raise, the cycle countdown "
                    f"({_ad_interval_label(s, _ad_data_of(sess, slot_idx))}) only starts once the derived price is more than that below your ad's price."
                )

    elif action == "manual_nudge":
        sess = _s(uid)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        cleared = text.strip().lower() in ("0", "clear", "none", "reset")
        if cleared:
            s["manual_nudge"] = ""
            _save_settings(uid)
            _state["action"] = None
            await reply_with_back(
                f"✅ <b>{_ad_slot_label(slot_idx)} nudge override cleared</b> — back to the automatic amount."
            )
        else:
            try:
                val = Decimal(text)
                if val <= 0: raise ValueError
                s["manual_nudge"] = text.strip()
                _save_settings(uid)
                _state["action"] = None
                await reply_with_back(
                    f"✅ <b>{_ad_slot_label(slot_idx)} nudge amount saved!</b>\n\n"
                    f"<code>{_esc(text.strip())}</code> will be subtracted whenever {_ad_slot_label(slot_idx)}'s "
                    f"price would otherwise sit too close to a senior ad."
                )
            except Exception:
                await update.message.reply_text(
                    "❌ Send a positive number like `5` or `10` — or `0` to clear the override.",
                    parse_mode="HTML"
                )

    elif action == "float_pct":
        sess = _s(uid)
        slot_idx = sess.editing_slot
        ad_data = _ad_data_of(sess, slot_idx)
        token    = ad_data.get("tokenId","USDT").upper()
        currency = ad_data.get("currencyId","NGN").upper()
        ok, err = validate_float_pct(currency, token, text)
        if not ok:
            await update.message.reply_text(err, parse_mode="HTML")
            return
        s = _ad_settings(sess, slot_idx)
        s["float_pct"] = text
        if slot_idx == -1:
            slot_str = _get_user_slot_str(uid)
            sess.settings[f"float_pct_{slot_str}"] = text
        _save_settings(uid)
        _state["action"] = None
        hint = next_setup_hint(uid) if slot_idx == -1 else ""
        await reply_with_back(
            f"✅ <b>{_ad_slot_label(slot_idx)} float % saved!</b>\n\n<code>{text}%</code> for <code>{token}/{currency}</code>\n\n"
            f"_{hint}_"
        )

    elif action == "ngn_usdt_ref":
        try:
            val = float(text)
            if val <= 0: raise ValueError
            sess = _s(uid)
            sess.sync_shared_ref(text)   # applies to every ad slot at once
            if sess.editing_slot == -1:
                slot_str = _get_user_slot_str(uid)
                sess.settings[f"local_usdt_ref_{slot_str}"] = text
                _save_settings(uid)
            _scur = _ad_data_of(sess, sess.editing_slot).get("currencyId","NGN").upper()
            _state["action"] = None
            shared_note = " (applies to all your ads)" if sess.total_ad_slots() > 1 else ""
            await reply_with_back(f"✅ <b>{_esc(_scur)}/USDT ref saved!{shared_note}</b>\n\n<code>{_esc(text)}</code>\n\n<i>{_esc(next_setup_hint(uid) if sess.editing_slot == -1 else '')}</i>")
        except Exception:
            await update.message.reply_text("❌ Send a number like `1580`", parse_mode="HTML")

    elif action == "qm_add":
        sess = _s(uid)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        raw = text.strip().replace(",", "").lstrip("+")
        if raw.lower() in ("0", "off", "reset", "clear", "none"):
            s["qm_add_amount"] = ""
            _QM_ADD_STATE.pop((uid, slot_idx), None)
            _save_settings(uid)
            _state["action"] = None
            await reply_with_back(
                f"✅ <b>{_ad_slot_label(slot_idx)} Additional Amount turned off</b>\n\n"
                f"Quick Market now copies Bybit's Rank #1 price exactly."
            )
            return
        try:
            val = Decimal(raw)
            if val <= 0 or val > _QM_ADD_MAX or val != val.quantize(Decimal("0.01")):
                raise ValueError
        except (InvalidOperation, ValueError):
            await update.message.reply_text(
                "❌ Send a positive amount with up to 2 decimals (max 1,000,000), e.g. <code>0.20</code>.\n"
                "Send <code>0</code> to turn it off.",
                parse_mode="HTML"
            )
            return
        s["qm_add_amount"] = format(val.quantize(Decimal("0.01")), "f")
        _QM_ADD_STATE.pop((uid, slot_idx), None)   # fresh start with the new amount
        _save_settings(uid)   # persists to DB, so it survives redeploy + Auto Resume Agent
        _state["action"] = None
        await reply_with_back(
            f"✅ <b>{_ad_slot_label(slot_idx)} Additional Amount saved!</b>\n\n"
            f"Quick Market will now post <b>Rank #1 price + <code>{_esc(s['qm_add_amount'])}</code></b> "
            f"each time Bybit shows a new Rank #1 price."
        )

    elif action == "top_range":
        try:
            val = int(text.strip())
            if val <= 0:
                raise ValueError
        except (TypeError, ValueError):
            await update.message.reply_text(
                "❌ Send a whole number, 1 or higher.\nExample: <code>2</code>",
                parse_mode="HTML"
            )
            return
        sess = _s(uid)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        s["top_range"] = val
        _save_settings(uid)   # persists to DB, so it survives redeploy + Auto Resume Agent
        _state["action"] = None
        _ordinal = {1: "leading (highest)", 2: "2nd-highest", 3: "3rd-highest"}.get(val, f"{val}th-highest")
        await reply_with_back(
            f"✅ <b>{_ad_slot_label(slot_idx)} Top Range saved!</b>\n\n"
            f"Now copying the <b>{_ordinal}</b> price within the Close Price Range band."
        )

    elif action == "merchant_watch":
        sess = _s(uid)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        cleared = text.strip().lower() in ("0", "clear", "none", "reset")
        if cleared:
            s["merchant_username"] = ""
            s["merchant_last_range"] = "1-300"
            _save_settings(uid)
            _state["action"] = None
            await reply_with_back(
                f"✅ <b>{_ad_slot_label(slot_idx)} Merchant Watch cleared</b> — "
                f"back to watching the whole market."
            )
        else:
            nick = text.strip()
            if not nick or len(nick) > 64:
                await update.message.reply_text(
                    "❌ Send a valid nickname (1-64 characters), or <code>clear</code> to remove it.",
                    parse_mode="HTML"
                )
                return
            s["merchant_username"] = nick
            s["merchant_last_range"] = "1-300"   # fresh merchant — don't carry over the old one's last-known range
            _save_settings(uid)   # persists to DB, so it survives redeploy + Auto Resume Agent
            _state["action"] = None
            await reply_with_back(
                f"✅ <b>{_ad_slot_label(slot_idx)} Merchant Watch saved!</b>\n\n"
                f"Now only tracking ad(s) from <code>{_esc(nick)}</code>, matched against your "
                f"Close Price Range and Top Range settings."
            )

    elif action == "close_price_range":
        digits = text.strip().replace(",", "").replace(".", "")
        if not digits.isdigit() or len(digits) < 3:
            await update.message.reply_text(
                "❌ Send digits only — at least 3 of them.\nExample: <code>1047435</code>",
                parse_mode="HTML"
            )
            return
        sess = _s(uid)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        s["close_price_range"] = digits
        _save_settings(uid)   # persists to DB, so it survives redeploy + Auto Resume Agent
        _state["action"] = None
        await reply_with_back(
            f"✅ <b>{_ad_slot_label(slot_idx)} close price range saved!</b>\n\n"
            f"Tracking prices starting with <code>{_esc(digits)}</code>\n\n"
            f"Each cycle the bot copies the highest BTC/NGN market ad in that band."
        )

    elif action == "interval":
        sess = _s(uid)
        slot_idx = sess.editing_slot
        s = _ad_settings(sess, slot_idx)
        ad_data = _ad_data_of(sess, slot_idx)

        _floor = _interval_floor_secs(s, ad_data)
        if _floor is not None:
            ok, err = validate_interval_seconds(text, floor=_floor)
            if not ok:
                await update.message.reply_text(err, parse_mode="HTML")
                return
            val = int(text)
            s["interval_secs"] = val
            # Keep the legacy minutes field roughly in sync so anything
            # still reading it (status text, older code paths) shows
            # something sane rather than a stale number.
            s["interval"] = max(1, round(val / 60))
            _save_settings(uid)
            _state["action"] = None
            await reply_with_back(
                f"✅ <b>{_ad_slot_label(slot_idx)} interval saved!</b>\n\n"
                f"Every <code>{_esc(_ad_interval_label(s, ad_data))}</code>"
            )
            return

        ok, err = validate_interval(text)
        if not ok:
            await update.message.reply_text(err, parse_mode="HTML")
            return
        val = int(text)
        s["interval"] = val
        s.pop("interval_secs", None)   # switching back to minutes clears any seconds override
        if slot_idx == -1:
            slot_str = _get_user_slot_str(uid)
            sess.settings[f"interval_{slot_str}"] = val
        _save_settings(uid)
        _state["action"] = None
        hint = next_setup_hint(uid) if slot_idx == -1 else ""
        await reply_with_back(f"✅ <b>{_ad_slot_label(slot_idx)} interval saved!</b>\n\nEvery <code>{_esc(str(val))}</code> min\n\n<i>{_esc(hint)}</i>")

    elif action == "sender_name":
        _s(uid).settings["sender_name"] = text.strip()
        _state["action"] = None
        await reply_with_back(
            f"✅ <b>Sender name saved!</b>\n\n<code>{text.strip()}</code>\n\n"
            f"FLW narration: <code>{text.strip()} payment to [receiver]</code>"
        )

    elif action in ("ad_msg_text_ngn", "ad_msg_text_usd"):
        _cur_code = action.rsplit("_", 1)[1].upper()
        val = text.strip()
        if not val:
            await update.message.reply_text("❌ The message can't be empty. Send the text you want.", parse_mode="HTML")
        elif len(val) > AD_MSG_MAX_LEN:
            await update.message.reply_text(
                f"❌ Too long ({len(val)} characters). Keep it under {AD_MSG_MAX_LEN}.", parse_mode="HTML")
        else:
            _s(uid).settings[_AD_MSG_KEYS[_cur_code]] = val
            _save_settings(uid)
            _state["action"] = None
            await reply_with_back(
                f"✅ <b>{_cur_code} message saved!</b>\n\n<i>{_esc(val)}</i>\n\n"
                + (f"It will go to the seller on every new {_cur_code} BUY order." if _s(uid).ad_sendmsg_enabled
                   else "Open ✉️ Send Message and turn it ON to start using it.")
            )

    elif action == "sell_custom_msg":
        _s(uid).sell_custom_msg = text
        _save_settings(uid)
        _state["action"] = None
        preview = text[:80] + "..." if len(text) > 80 else text
        await reply_with_back(
            f"✅ <b>Sell message saved!</b>\n\nPreview: <i>{preview}</i>\n\n"
            f"Will be sent <code>{_s(uid).sell_msg_count}x</code> per sell order."
        )

    elif action == "sell_msg_count":
        try:
            val = int(text)
            if val < 1 or val > 5: raise ValueError
            _s(uid).sell_msg_count = val
            _save_settings(uid)
            _state["action"] = None
            await reply_with_back(f"✅ <b>Message count saved!</b>\n\nWill send <code>{_esc(str(val))}x</code> per sell order.")
        except Exception:
            await update.message.reply_text("❌ Send a number between `1` and `5`", parse_mode="HTML")

    elif action == "post_ad_qty":
        try:
            val = Decimal(text)
            if val <= 0: raise ValueError
            _s(uid).settings["post_ad_qty"] = text
            _state["action"] = None
            await reply_with_back(
                f"✅ <b>Custom quantity set:</b> <code>{text}</code>\n\n"
                "Now tap *📢 Post Ad (clone)* → *Confirm Post* to post the ad."
            )
        except Exception:
            await update.message.reply_text("❌ Send a positive number like `5000`", parse_mode="HTML")

    elif action == "bp_custom_threshold":
        try:
            val = int(text)
            if val < 1: raise ValueError
            _s(uid).buyer_protection_mins = val
            _state["action"] = None
            await reply_with_back(
                f"✅ <b>Buyer Protection threshold set!</b>\n\n"
                f"Threshold: <code>{val} min</code>\n\n"
                f"Status: {'✅ ON' if _s(uid).buyer_protection_on else '❌ OFF (tap toggle to enable)'}"
            )
        except Exception:
            await update.message.reply_text("❌ Send a whole number like `25`", parse_mode="HTML")

    # ── 💸 Withdraw flow — Step 1/4: bank account number ──
    elif action == "withdraw_acct_number":
        if not text:
            await update.message.reply_text("❌ Please send your bank account number.")
        else:
            _state.setdefault("withdraw_temp", {})["account_number"] = text
            _state["action"] = "withdraw_acct_name"
            await update.message.reply_text(
                "Step 2 of 4 — send the <b>account name</b> (the name on the bank account).",
                parse_mode="HTML"
            )

    # ── 💸 Withdraw flow — Step 2/4: account name ──
    elif action == "withdraw_acct_name":
        if not text:
            await update.message.reply_text("❌ Please send the account name.")
        else:
            _state.setdefault("withdraw_temp", {})["account_name"] = text
            _state["action"] = "withdraw_bank_name"
            await update.message.reply_text(
                "Step 3 of 4 — send the <b>bank name</b> (e.g. GTBank, Access Bank, OPay).",
                parse_mode="HTML"
            )

    # ── 💸 Withdraw flow — Step 3/4: bank name ──
    elif action == "withdraw_bank_name":
        if not text:
            await update.message.reply_text("❌ Please send the bank name.")
        else:
            _state.setdefault("withdraw_temp", {})["bank_name"] = text
            _state["action"] = "withdraw_amount"
            bal = db.get_referral_balance(uid)
            await update.message.reply_text(
                f"Step 4 of 4 — send the <b>amount</b> you want to withdraw (numbers only).\n\n"
                f"💰 Available balance: ₦{bal['balance']:,}\n"
                f"Minimum withdrawal: ₦{MIN_WITHDRAWAL_NGN:,}",
                parse_mode="HTML"
            )

    # ── 💸 Withdraw flow — Step 4/4: amount + submit ──
    elif action == "withdraw_amount":
        try:
            amount = int(text.replace(",", "").strip())
            if amount <= 0:
                raise ValueError
        except ValueError:
            await update.message.reply_text("❌ Send a whole number, e.g. `5000`", parse_mode="HTML")
        else:
            bank = _state.get("withdraw_temp", {})
            result = db.create_withdrawal_request(uid, amount, bank, min_amount=MIN_WITHDRAWAL_NGN)

            if not result["ok"]:
                if result["reason"] == "below_minimum":
                    await update.message.reply_text(
                        f"❌ Minimum withdrawal is ₦{MIN_WITHDRAWAL_NGN:,}. You sent ₦{amount:,}.\n\n"
                        f"Send a new amount, or tap 🏠 Main Menu to cancel.",
                        parse_mode="HTML"
                    )
                elif result["reason"] == "insufficient":
                    await update.message.reply_text(
                        f"❌ <b>Insufficient balance.</b>\n\n"
                        f"💰 Available balance: ₦{result['balance']:,}\n"
                        f"You requested: ₦{amount:,}\n\n"
                        f"Send a smaller amount, or tap 🏠 Main Menu to cancel.",
                        parse_mode="HTML"
                    )
                else:
                    await update.message.reply_text("❌ Could not process withdrawal. Please try again.")
                # Stay in the same step so the user can retry with a different amount
            else:
                _state["action"] = None
                _state.pop("withdraw_temp", None)
                wid = result["withdrawal_id"]

                await update.message.reply_text(
                    f"✅ <b>Withdrawal request submitted!</b>\n\n"
                    f"🆔 Reference: <code>{wid}</code>\n"
                    f"💵 Amount: ₦{amount:,}\n"
                    f"🏦 {_esc(bank.get('bank_name',''))} — {_esc(bank.get('account_number',''))} ({_esc(bank.get('account_name',''))})\n\n"
                    f"Status: ⏳ <b>Pending processing</b>\n"
                    f"💰 New balance: ₦{result['new_balance']:,}\n\n"
                    f"You'll be notified once the admin approves or rejects it. "
                    f"Check 🎁 Referrals -> 📜 Withdrawal History any time.",
                    parse_mode="HTML"
                )

                # Notify admins immediately with full details
                for admin_chat_id in _get_admin_chat_ids():
                    try:
                        await context.bot.send_message(
                            chat_id=admin_chat_id,
                            text=(
                                f"💸 <b>New Withdrawal Request!</b>\n\n"
                                f"🆔 Reference: <code>{wid}</code>\n"
                                f"👤 User: @{_esc(tuser.username or '?')} (<code>{uid}</code>)\n"
                                f"💵 Amount: ₦{amount:,}\n"
                                f"🏦 Bank: {_esc(bank.get('bank_name',''))}\n"
                                f"🔢 Account Number: {_esc(bank.get('account_number',''))}\n"
                                f"🧾 Account Name: {_esc(bank.get('account_name',''))}\n\n"
                                f"✅ Approve: <code>/approvewithdraw {wid}</code>\n"
                                f"❌ Reject: <code>/rejectwithdraw {wid} reason</code>"
                            ),
                            parse_mode="HTML"
                        )
                    except Exception as _notify_err:
                        logger.error(f"[Withdraw] Could not notify admin {admin_chat_id}: {_notify_err}")

    # ── 💬 Contact Support — user's message received ──
    elif action == "support_message":
        _state["action"] = None
        uname_label = tuser.username or tuser.full_name or str(uid)
        keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("↩️ Reply to this user", callback_data=f"support_reply_{uid}")]])
        admin_msg = (
            f"📩 <b>New Support Message</b>\n\n"
            f"👤 User: @{_esc(uname_label)}\n"
            f"ID: <code>{uid}</code>\n\n"
            f"💬 Message:\n{_esc(text)}"
        )
        sent_to_any = False
        for admin_id in list(_admin_chat_ids):
            try:
                await context.bot.send_message(chat_id=admin_id, text=admin_msg, parse_mode="HTML", reply_markup=keyboard)
                sent_to_any = True
            except Exception as e:
                logger.error(f"[Support] Could not reach admin {admin_id}: {e}")
        if sent_to_any:
            await update.message.reply_text("✅ Your message has been sent to support. They'll get back to you here soon.")
        else:
            await update.message.reply_text("❌ Could not reach support right now — please try again shortly.")

    # ── 💬 Admin's typed reply to a support message ──
    elif action == "support_reply_awaiting":
        target_uid = _state.get("support_reply_target")
        _state["action"] = None
        _state["support_reply_target"] = None
        if not target_uid:
            await update.message.reply_text("❌ No pending reply target — tap Reply on a support message first.")
            return
        try:
            await context.bot.send_message(
                chat_id=target_uid,
                text=f"💬 <b>Reply from Support:</b>\n\n{_esc(text)}",
                parse_mode="HTML"
            )
            await update.message.reply_text(f"✅ Reply sent to user <code>{target_uid}</code>.", parse_mode="HTML")
        except Exception as e:
            logger.error(f"[Support] Could not deliver reply to {target_uid}: {e}")
            await update.message.reply_text(f"❌ Could not deliver reply — the user may have blocked the bot.")

    # ── ⬆️ Upgrade request — contact details ──
    elif action == "upgrade_contact":
        ok, contact, err = validate_contact(text)
        if not ok:
            await update.message.reply_text(err, parse_mode="HTML")
            return
        _state["action"] = None
        await update.message.reply_text(
            "⏳ <b>Upgrade Request Sent!</b>\n\n"
            "The admin has been notified and will review shortly.\n"
            "You will receive a message once approved.",
            parse_mode="HTML"
        )
        await _submit_upgrade_request(context.bot, uid, tuser.username or "", tuser.full_name or "", contact)

    # ── 📢 Broadcast — text content received ──
    elif action == "broadcast_awaiting_content":
        if text.strip().lower() == "cancel":
            _state["action"] = None
            await update.message.reply_text("❌ Broadcast cancelled.")
            return
        _state["broadcast_draft"] = {"type": "text", "file_id": None, "text": text}
        _state["action"] = None
        await _show_broadcast_preview(update, context)

    # ── 🎬 Video Downloader — link received ──
    elif action == "video_link":
        if not mediadl.looks_like_url(text):
            await update.message.reply_text(
                "❌ That doesn't look like a link. Send a direct video link starting with http:// or https://"
            )
            return
        _state["action"] = None

        status_msg = await update.message.reply_text("🔎 Checking link...")
        probe = await asyncio.get_event_loop().run_in_executor(None, mediadl.probe_video, text)
        if not probe["ok"]:
            await status_msg.edit_text(f"❌ {probe['reason']}")
            return

        await status_msg.edit_text(f"⬇️ Downloading \"{_esc(probe['title'])}\"...")
        result = await asyncio.get_event_loop().run_in_executor(None, mediadl.download_video, text, uid)
        if not result["ok"]:
            await status_msg.edit_text(f"❌ {result['reason']}")
            return

        download_id = result["download_id"]
        # Per-user dict on this user's own session — user A's download_id
        # can never resolve against user B's session, since each user has
        # their own separate SessionState and their own separate dict.
        _s(uid).video_downloads[download_id] = {"file_path": result["file_path"], "dir": result["dir"]}

        if result.get("oversized"):
            # Too big for Telegram's ~50MB bot-upload cap — offer a plain
            # browser download link instead (served by the /download route
            # in app.py, reusing this exact same per-user file). No
            # Convert-to-Audio here since it's not sent through Telegram at all.
            if not PUBLIC_BASE_URL:
                await status_msg.edit_text(
                    "❌ This video is too large for Telegram, and no download link could be generated "
                    "(server URL not configured). Contact the admin."
                )
                mediadl.cleanup_dir(result["dir"])
                _s(uid).video_downloads.pop(download_id, None)
                return

            link = f"{PUBLIC_BASE_URL}/download/{uid}/{download_id}"
            ttl_min = mediadl.WEB_DOWNLOAD_TTL_SECONDS // 60
            await status_msg.edit_text(
                f"🎬 <b>{_esc(result['title'])}</b>\n\n"
                f"This video is too large to send directly in Telegram, so here's a direct download link instead:\n"
                f"{link}\n\n"
                f"⏱ Link works for {ttl_min} minutes — tap it to download the video to your device.",
                parse_mode="HTML"
            )

            async def _cleanup_web_download_later(_uid=uid, _download_id=download_id, _dir_path=result["dir"]):
                await asyncio.sleep(mediadl.WEB_DOWNLOAD_TTL_SECONDS)
                mediadl.cleanup_dir(_dir_path)
                _s(_uid).video_downloads.pop(_download_id, None)
            asyncio.create_task(_cleanup_web_download_later())
            return

        if result.get("has_audio", True):
            keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("🎵 Convert to Audio", callback_data=f"conv_audio_{download_id}")]])
            caption  = f"🎬 {_esc(result['title'])}\n\n⏱ Available for {mediadl.FILE_TTL_SECONDS}s — convert to audio now if you want it."
        else:
            keyboard = None
            caption  = f"🎬 {_esc(result['title'])}\n\n⚠️ This video has no audio track (Convert to Audio isn't available for it)."
        try:
            with open(result["file_path"], "rb") as f:
                await update.message.reply_video(
                    video=f,
                    caption=caption,
                    reply_markup=keyboard
                )
        except Exception as e:
            logger.error(f"[MediaDL] send_video failed: {type(e).__name__}")
            await update.message.reply_text("❌ Downloaded, but couldn't send the video (it may be too large for Telegram).")
            mediadl.cleanup_dir(result["dir"])
            _s(uid).video_downloads.pop(download_id, None)
            await status_msg.delete()
            return

        await status_msg.delete()

        # Auto-delete this download's files ~60s from now no matter what —
        # runs regardless of whether the user converts to audio in time.
        async def _cleanup_video_later(_uid=uid, _download_id=download_id, _dir_path=result["dir"]):
            await asyncio.sleep(mediadl.FILE_TTL_SECONDS)
            mediadl.cleanup_dir(_dir_path)
            _s(_uid).video_downloads.pop(_download_id, None)
        asyncio.create_task(_cleanup_video_later())

    else:
        # ── No active input flow — this is free-text chat, not a bot setting.
        # Route it to the local help agent (no external AI API — see
        # help_agent.py). Typing indicator + a short human-feeling delay
        # apply ONLY here (real chat with the agent) — every other bot
        # feature (buttons, settings input, commands) stays instant.
        # Never uses inline buttons here — unmatched questions get a plain
        # list of things the agent can help with instead.
        await _typing(context, update.effective_chat.id)

        last_topic = _state.get("last_help_topic")
        reply_text, matched_topic = help_agent.answer_question(text, last_topic=last_topic)
        _state["last_help_topic"] = matched_topic  # None clears it — next message starts fresh

        await asyncio.sleep(min(2.0, len(reply_text) / 500))

        try:
            await update.message.reply_text(reply_text, parse_mode="HTML", disable_web_page_preview=True)
        except Exception:
            # Fall back to plain text if HTML somehow fails to parse
            await update.message.reply_text(reply_text, disable_web_page_preview=True)


# ─────────────────────────────────────────
# 🔔 UPGRADE NOTIFIER — background polling
# ─────────────────────────────────────────
# Sends admin notifications for pending upgrade requests every 30 s.
# Completely decoupled from the webhook so it can never crash the bot.
_notified_upgrade_ids: set = set()   # track which requests we already notified about

async def _upgrade_notifier_loop(bot):
    """Poll DB every 30 s for new upgrade requests and notify admins."""
    global _notified_upgrade_ids
    logger.info("[UpgradeNotifier] Background notifier started")
    while True:
        try:
            await asyncio.sleep(30)
            pending = db.get_pending_requests()
            for req in pending:
                uid_r  = req.get("user_id")
                if uid_r in _notified_upgrade_ids:
                    continue   # already notified
                uname_r = req.get("username", "")
                dname_r = req.get("display_name", "")
                contact_r = req.get("contact", "") or "— not provided —"
                msg = (
                    f"🔔 <b>New Upgrade Request!</b>\n\n"
                    f"👤 User ID: <code>{uid_r}</code>\n"
                    f"Username: @{uname_r}\n"
                    f"Name: {dname_r}\n"
                    f"📞 Contact: {contact_r}\n\n"
                    f"Approve: <code>/upgrade {uid_r} 30</code>"
                )
                notified = False
                for admin_id in list(_admin_chat_ids):
                    try:
                        await bot.send_message(
                            chat_id=admin_id, text=msg, parse_mode="HTML"
                        )
                        notified = True
                        logger.info(f"[UpgradeNotifier] Notified admin {admin_id} about uid={uid_r}")
                    except Exception as _e:
                        logger.warning(f"[UpgradeNotifier] Could not reach admin {admin_id}: {_e}")
                if notified:
                    _notified_upgrade_ids.add(uid_r)
                    # Clean up approved IDs no longer pending so re-requests work
                    current_pending_ids = {r.get("user_id") for r in pending}
                    _notified_upgrade_ids &= current_pending_ids
        except Exception as _loop_err:
            logger.error(f"[UpgradeNotifier] Loop error: {_loop_err}")


def _reset_user_session(sess) -> bool:
    """
    Fully deactivate all active features for one user — identical to the
    'Reset Session' button.  Returns True if anything was actually active.
    API keys and saved disk settings are NOT touched.
    """
    was_active = (
        sess.order_monitor_running or sess.refresh_running or
        sess.chat_monitor_enabled  or sess.auto_pay_enabled or
        sess.flw_pay_enabled       or sess.paga_pay_enabled or
        sess.buyer_protection_on   or sess.name_match_enabled or
        sess.sell_msg_enabled      or
        sess.ad_autopay_enabled    or sess.ad_sendmsg_enabled or
        any(slot["running"] for slot in sess.extra_ad_slots) or  # Ad 2 / Ad 3
        sess.usdt_triad_running or
        (sess.usdt_ad2 is not None and sess.usdt_ad2["running"]) or
        (sess.usdt_ad3 is not None and sess.usdt_ad3["running"])
    )
    if not was_active:
        # Idle user: still drop the in-memory dedupe caches so they don't
        # accumulate stale ids between resets.
        sess.seen_order_ids = set()
        sess.paid_order_ids = set()
        sess.seen_sell_ids  = set()
        sess.released_ids   = set()
        return False

    # Stop all background tasks
    sess.refresh_running       = False
    sess.order_monitor_running = False
    sess.chat_monitor_enabled  = False
    if sess.refresh_task and not sess.refresh_task.done():
        sess.refresh_task.cancel()
    sess.refresh_task = None
    if sess.order_monitor_task and not sess.order_monitor_task.done():
        sess.order_monitor_task.cancel()
    sess.order_monitor_task = None
    if sess.chat_monitor_task and not sess.chat_monitor_task.done():
        sess.chat_monitor_task.cancel()
    sess.chat_monitor_task = None

    # Stop Ad 2 / Ad 3's background tasks ONLY — their configuration (ad_id,
    # mode, float_pct/increment, fetched ad_data) and the slots themselves
    # are intentionally KEPT. This used to wipe sess.extra_ad_slots to []
    # entirely, which deleted Ad 2/Ad 3 outright: the user would find them
    # gone after the hourly reset and have to re-add each slot, re-fetch
    # its ad details, and re-enter its settings from scratch before it
    # could be started again. The hourly reset's job is to stop anything
    # running in the background, not to erase what the user configured.
    for _slot in sess.extra_ad_slots:
        _task = _slot.get("task")
        if _task and not _task.done():
            _task.cancel()
        _slot["running"] = False
        _slot["task"]    = None
        _slot["consecutive_failures"] = 0

    # Same treatment for USDT AD2/AD3 (their ad_id/settings are kept, only
    # the running task is stopped) and their shared triad coordinator.
    if sess.usdt_triad_task and not sess.usdt_triad_task.done():
        sess.usdt_triad_task.cancel()
    sess.usdt_triad_task    = None
    sess.usdt_triad_running = False
    for _slot in (sess.usdt_ad2, sess.usdt_ad3):
        if _slot is None:
            continue
        _task = _slot.get("task")
        if _task and not _task.done():
            _task.cancel()
        _slot["running"] = False
        _slot["task"]    = None
        _slot["consecutive_failures"] = 0

    # Ad Price Bot order engine (Auto Pay / Send Message) — stop the task and
    # clear the toggles like every other feature. The saved MESSAGE TEXT lives
    # in settings and is kept; the Auto Resume Agent restores the toggles.
    sess.ad_autopay_enabled = False
    sess.ad_sendmsg_enabled = False
    sess.ad_order_running   = False
    if sess.ad_order_task and not sess.ad_order_task.done():
        sess.ad_order_task.cancel()
    sess.ad_order_task = None

    # Deactivate all feature flags
    sess.auto_pay_enabled    = False
    sess.flw_pay_enabled     = False
    sess.paga_pay_enabled    = False
    sess.buyer_protection_on = False
    sess.name_match_enabled  = False
    sess.sell_msg_enabled    = False   # message text + count are saved settings — kept

    # Clear volatile order / chat runtime state (dedupe caches, not settings)
    sess.seen_chat_msgs.clear()
    sess.reply_state.clear()
    sess.order_msg_ids.clear()
    sess.my_account_id = ""
    sess.my_nick       = ""
    sess.seen_order_ids = set()
    sess.paid_order_ids = set()
    sess.seen_sell_ids  = set()
    sess.released_ids   = set()
    sess.unpaid_log     = []
    sess.pending_cancel_reviews = {}   # clear pending seller cancel requests
    sess.expecting_cancel_ids  = set()  # clear orders no longer being tracked for cancel review

    # NOTE: sess.ad_data (Ad 1's fetched details), sess.settings (ad_id,
    # mode, increment, float_pct, local_usdt_ref, interval, manage_ad_id,
    # etc.), sess.shared_local_usdt_ref, sess.consecutive_failures, and
    # sess.editing_slot are intentionally left untouched now — this reset
    # only stops what's actively running, it doesn't erase configuration.
    # current_price is left alone too: it's reinitialized from ad_data on
    # the next auto-loop start anyway (see auto_update_loop), so clearing
    # it here bought nothing and only made the "was this cached?" story
    # more confusing.

    logger.info(f"[AutoReset] Background tasks stopped for user {sess.user_id} (settings/ads preserved)")
    return True


# ─────────────────────────────────────────
# 🤖 Auto Resume Agent
# ─────────────────────────────────────────
# Admin-approved (see db.request/approve/reject_auto_resume_agent — same
# gated pattern as Permanent IP, expiring with the user's Pro plan), then
# user-toggled on/off. While ON, whatever engines the user had running
# get transparently restarted after the 2-hour scheduled reset (and after
# a full redeploy, which wipes the in-memory session dict completely) —
# without the user needing to open the bot at all.
def _maybe_snapshot_resume_state(uid: int):
    """Call after any engine on/off change. Cheap no-op for the vast
    majority of users (this is opt-in and admin-approved) — only writes
    to disk for users who actually have Auto Resume Agent enabled, so
    it's safe to call after every toggle handler regardless."""
    try:
        if db.get_auto_resume_agent_enabled(uid):
            snap = _snapshot_with_account(_s(uid))
            if snap:
                db.save_resume_snapshot(uid, snap)
    except Exception as e:
        logger.debug(f"[AutoResume] snapshot failed for user {uid}: {e}")


_last_resume_reason: dict = {}      # (uid, slot_idx) -> last failure text
_resume_verify_tasks: dict = {}     # uid -> asyncio.Task

def _snapshot_with_account(sess) -> dict:
    """snapshot_active_engines() plus which Bybit ACCOUNT slot (1/2) the user was
    on — selected_slot isn't persisted anywhere, so after a redeploy a user on
    account 2 would otherwise resume against account 1's keys and fail."""
    snap = sess.snapshot_active_engines()
    if snap:
        snap["account_slot"] = int(getattr(sess, "selected_slot", 0) or 0)
    return snap


def _ad_slot_alive(sess, slot_idx: int) -> bool:
    """Running flag set AND its task (if it has one) hasn't finished/crashed."""
    if not _ad_running(sess, slot_idx):
        return False
    if slot_idx in (-2, -3):
        return True
    # USDT/USD ads coordinated by the shared rank-rotation task have no task of their own.
    if getattr(sess, "usdt_triad_running", False) and slot_idx in _usdt_triad_participants(sess):
        return True
    try:
        t = sess.refresh_task if slot_idx == -1 else sess.extra_ad_slots[slot_idx].get("task")
    except Exception:
        return True
    return t is None or not t.done()


async def _resume_one_ad_slot(bot, uid: int, sess, creds, slot_idx: int, ad_id: str):
    """Try to bring ONE ad slot back. Returns (status, reason):
         "ok"    — started (or already running)
         "retry" — failed for a transient reason (rate limit, timeout…); try again
         "skip"  — can't/shouldn't be resumed (slot removed, ad changed, no access)"""
    if slot_idx != -1 and slot_idx >= len(sess.extra_ad_slots) and slot_idx not in (-2, -3):
        logger.warning(f"[AutoResume] user {uid} — slot {slot_idx} no longer exists, skipping")
        return "skip", "slot removed"
    if _is_ad456(slot_idx) and not is_admin(uid) and _ad456_st(uid)["state"] not in ("available", "trial", "approved"):
        logger.info(f"[AutoResume] user {uid} — {_ad_slot_label(slot_idx)} skipped: Ad 4-6 access ended")
        if uid not in _ad456_notified_expired:
            _ad456_notified_expired.add(uid)
            await _safe_send(bot, chat_id=uid, parse_mode="HTML",
                text="⏰ <b>" + _ad_slot_label(slot_idx) + " was not resumed</b>\n\n" + _ad456_block_text(uid),
                reply_markup=_ad456_request_keyboard(uid))
        return "skip", "Ad 4-6 access ended"
    s = _ad_settings(sess, slot_idx)
    if s.get("ad_id") != ad_id:
        logger.warning(f"[AutoResume] user {uid} — {_ad_slot_label(slot_idx)}'s ad_id changed since snapshot, skipping")
        return "skip", "ad id changed"
    if _ad_slot_alive(sess, slot_idx):
        return "ok", ""
    if _ad_running(sess, slot_idx):
        # flagged running but its task died — clear so it can be started cleanly
        _set_ad_running(sess, slot_idx, False)
    try:
        result = await _fetch_ad_with_retry(ad_id, creds, attempts=6, tag=f"[AutoResume u={uid}]")
    except Exception as e:
        logger.warning(f"[AutoResume] user {uid} — {_ad_slot_label(slot_idx)} fetch raised {e}")
        return "retry", f"fetch error: {e}"
    ret_code = result.get("retCode", result.get("ret_code", -1))
    if ret_code != 0:
        msg = str(result.get("retMsg", result.get("ret_msg", "")))
        logger.warning(f"[AutoResume] user {uid} — {_ad_slot_label(slot_idx)} fetch failed ({ret_code}: {msg})")
        return ("retry" if _is_transient_bybit_error(result) else "skip"), f"{ret_code}: {msg}"
    if _ad_slot_alive(sess, slot_idx):
        return "ok", ""            # user started it manually while we were fetching
    ad_data = _ad_data_of(sess, slot_idx)
    ad_data.clear()
    ad_data.update(result.get("result", {}))
    _reset_ad_failures(sess, slot_idx)
    _set_ad_running(sess, slot_idx, True)
    _down_flag_resume(sess, slot_idx)   # keep a saved Down Price monitoring state (see _down_init_on_start)
    task = asyncio.create_task(auto_update_loop(bot, uid, slot_idx))
    _set_ad_task(sess, slot_idx, task)
    logger.info(f"[AutoResume] user {uid} — {_ad_slot_label(slot_idx)} resumed (ad {ad_id})")
    return "ok", ""


_RESUME_VERIFY_DELAYS = (45, 60, 90, 120, 180, 240)   # seconds between checks (~12 min total)

def _start_resume_verify(bot, uid: int, pending: list):
    old = _resume_verify_tasks.get(uid)
    if old is not None and not old.done():
        old.cancel()
    _resume_verify_tasks[uid] = asyncio.create_task(_resume_verify_task(bot, uid, list(pending)))


async def _resume_verify_task(bot, uid: int, pending: list):
    """After a resume pass, confirm every revived ad is still really running and
    keep retrying the ones that failed to start (rate limit on fetch, first
    cycle dying, auto-stop…). Ads confirmed alive are left alone from then on,
    so a later manual Stop by the user is never undone."""
    confirmed, failed_reason = set(), {}
    try:
        sess = get_session(uid)
        waiting = list(pending)
        for rnd, delay in enumerate(_RESUME_VERIFY_DELAYS):
            await asyncio.sleep(delay + random.uniform(0, 3))
            creds = get_user_creds(uid, slot=_get_user_slot(uid))
            still = []
            for slot_idx, ad_id in waiting:
                if _ad_slot_alive(sess, slot_idx):
                    confirmed.add(slot_idx)
                    continue
                status, reason = await _resume_one_ad_slot(bot, uid, sess, creds, slot_idx, ad_id)
                if status == "ok":
                    logger.info(f"[AutoResume] user {uid} — {_ad_slot_label(slot_idx)} recovered on verify round {rnd + 1}")
                    confirmed.add(slot_idx)
                elif status == "retry":
                    failed_reason[slot_idx] = reason
                    still.append((slot_idx, ad_id))
                else:
                    failed_reason[slot_idx] = reason
            waiting = still
            # Late-recovered USDT/USD ads must join the shared rank-rotation task
            # (same as the first pass) instead of running as independent loops.
            try:
                if len(_usdt_triad_participants(sess)) >= 2 and not getattr(sess, "usdt_triad_running", False):
                    await _usdt_triad_reconcile(bot, uid, sess)
            except Exception as _te:
                logger.debug(f"[AutoResume] triad reconcile after verify failed: {_te}")
            if not waiting:
                break
        # Everything we could bring back is back → now it's safe to refresh the snapshot.
        try:
            if not waiting:
                _cur = _snapshot_with_account(sess)
                if _cur:
                    db.save_resume_snapshot(uid, _cur)
        except Exception:
            pass
        if waiting:
            lines = "\n".join(f"• {_ad_slot_label(i)} — {_esc(failed_reason.get(i, 'unknown'))}" for i, _ in waiting)
            logger.warning(f"[AutoResume] user {uid} — could not restart after retries: {[i for i, _ in waiting]}")
            await _safe_send(bot, chat_id=uid, parse_mode="HTML", text=(
                "⚠️ <b>Auto Resume couldn't restart these ads</b>\n\n" + lines +
                "\n\nBybit is rate-limiting requests right now. Open 📊 AD Price Bot and tap "
                "<b>Start Auto-Update</b> on them. Your saved resume list is kept, so the next reset will try again."))
        elif any(r for r in failed_reason.values()):
            await _safe_send(bot, chat_id=uid, parse_mode="HTML",
                text="✅ <b>Auto Resume</b> — the ads that were delayed by Bybit's rate limit are now running.")
    except asyncio.CancelledError:
        raise
    except Exception as e:
        logger.error(f"[AutoResume] verify task error for user {uid}: {e}", exc_info=True)
    finally:
        if _resume_verify_tasks.get(uid) is asyncio.current_task():
            _resume_verify_tasks.pop(uid, None)


async def _resume_user_engines(bot, uid: int, snapshot: dict) -> list:
    """Replay a saved engine snapshot for one user — the actual work
    behind Auto Resume Agent. Returns a list of short human-readable
    labels for whatever it actually managed to bring back (for the
    notification message); anything that fails along the way is logged
    and simply skipped rather than blocking the rest.

    Ad slots are the one case that needs real network I/O first: fetch
    that ad's live details from Bybit BEFORE starting its auto-update
    loop, exactly as the manual "📋 Fetch Ad Details" button would, so a
    stale/missing ad_data cache can never make the freshly-started loop
    fail on its very first cycle.
    """
    if not snapshot:
        return []
    # CRITICAL on redeploy: get_session() alone returns a BLANK session —
    # it does not read anything back off disk. Persisted settings (Ad 1's
    # fields, the extra Ad 2/Ad 3 slots, AND the dedicated USDT AD2/AD3
    # slots) are only rehydrated by _load_settings_from_disk, which until
    # now only ever ran when a user actively interacted with the bot.
    # Without this call every slot's ad_id reads back as "" here, fails
    # the ad_id-match guard below, and gets skipped as "changed since
    # snapshot" — which is exactly why USDT AD2/AD3 were never resumed
    # after a redeploy.
    sess = get_session(uid)
    # Restore the Bybit account (1/2) the user was on BEFORE loading per-account
    # settings and keys; it isn't persisted anywhere else (see _snapshot_with_account).
    try:
        _acc = snapshot.get("account_slot")
        if _acc in (0, 1):
            sess.selected_slot = _acc
    except Exception:
        pass
    _load_settings_from_disk(uid)
    resumed = []

    creds = get_user_creds(uid, slot=_get_user_slot(uid))

    ad_slots = snapshot.get("ad_slots") or []
    any_ad_resumed = False
    pending_ads = []        # (slot_idx, ad_id) that must be retried / verified
    for entry in ad_slots:
        slot_idx = entry.get("slot_idx")
        ad_id    = entry.get("ad_id")
        if slot_idx is None or not ad_id:
            continue
        status, reason = await _resume_one_ad_slot(bot, uid, sess, creds, slot_idx, ad_id)
        if status == "ok":
            resumed.append(f"{_ad_slot_label(slot_idx)} auto-update")
            any_ad_resumed = True
            pending_ads.append((slot_idx, ad_id))      # still verified below
        elif status == "retry":
            pending_ads.append((slot_idx, ad_id))
            _last_resume_reason[(uid, slot_idx)] = reason
        # "skip" = permanently not resumable (slot gone, ad changed, no access)

    # If 2+ of {USDT AD1, USDT AD2, USDT AD3} just got individually
    # resumed above, hand them over to the shared rank-rotation
    # coordinator instead of leaving them as independent tasks that would
    # otherwise post prices in an uncoordinated race with each other.
    if len(_usdt_triad_participants(sess)) >= 2:
        await _usdt_triad_reconcile(bot, uid, sess)

    # Order/chat monitor and ad auto-update are mutually exclusive on this
    # bot (same guard the manual toggles enforce) — a snapshot should
    # never contain both, but this is a hard safety check regardless of
    # how the snapshot was produced.
    if not any_ad_resumed:
        if snapshot.get("order_monitor") and not sess.order_monitor_running:
            sess.order_monitor_running = True
            sess.order_monitor_task = asyncio.create_task(order_monitor_loop(bot, uid))
            resumed.append("Order Monitor")
            logger.info(f"[AutoResume] user {uid} — Order Monitor resumed")
        if snapshot.get("chat_monitor") and not sess.chat_monitor_enabled:
            sess.chat_monitor_enabled = True
            sess.chat_monitor_task = asyncio.create_task(chat_monitor_loop(bot, uid))
            resumed.append("Chat Monitor")
            logger.info(f"[AutoResume] user {uid} — Chat Monitor resumed")
    elif snapshot.get("order_monitor") or snapshot.get("chat_monitor"):
        logger.warning(
            f"[AutoResume] user {uid} — snapshot had both ad auto-update and a monitor active "
            f"(shouldn't be possible) — ad auto-update wins, monitor skipped"
        )

    # Plain flags — no background task of their own, they only matter
    # while Order Monitor is actually running, but replay them exactly as
    # captured either way (harmless if inert).
    flag_map = {
        "buyer_protection": ("buyer_protection_on", "Buyer Protection"),
        "name_match":       ("name_match_enabled",  "Name Match"),
        "sell_msg":         ("sell_msg_enabled",     "Sell Message"),
        "auto_pay_bybit":   ("auto_pay_enabled",     "Auto-Pay (Bybit)"),
        "auto_pay_flw":     ("flw_pay_enabled",      "Auto-Pay (Flutterwave)"),
        "auto_pay_paga":    ("paga_pay_enabled",     "Auto-Pay (Paga)"),
    }
    for snap_key, (attr, label) in flag_map.items():
        if any_ad_resumed and attr in ("auto_pay_enabled", "flw_pay_enabled", "paga_pay_enabled"):
            continue   # ad price bot and Auto-Pay are mutually exclusive — ad bot wins
        if snapshot.get(snap_key) and not getattr(sess, attr):
            setattr(sess, attr, True)
            resumed.append(label)

    # Ad Price Bot order engine (Auto Pay / Send Message). Independent of the
    # ad slots above — they run alongside the ad price bot by design — but
    # never alongside the main-menu Order Monitor / Auto-Pay. The message
    # text itself was already restored from the DB by _load_settings_from_disk.
    if snapshot.get("ad_autopay") or snapshot.get("ad_sendmsg"):
        if _main_order_flow_on(sess):
            logger.warning(
                f"[AutoResume] user {uid} — snapshot had Ad Auto Pay/Send Message together with "
                f"Order Monitor/Auto-Pay (shouldn't be possible) — Ad engine skipped"
            )
        else:
            if snapshot.get("ad_autopay") and not sess.ad_autopay_enabled:
                sess.ad_autopay_enabled = True
                resumed.append("Ad Auto Pay (1 min)")
            if snapshot.get("ad_sendmsg") and not sess.ad_sendmsg_enabled:
                if _ad_any_msg(sess):
                    sess.ad_sendmsg_enabled = True
                    resumed.append("Ad Send Message")
                else:
                    logger.warning(f"[AutoResume] user {uid} — Send Message was on but no message is saved, skipped")
            if _ad_engines_on(sess):
                _ensure_ad_order_engine(bot, uid)
                logger.info(f"[AutoResume] user {uid} — Ad order engine resumed")

    # Refresh the on-disk snapshot — but NEVER with an empty/partial one while any
    # ad is still waiting to be retried. This used to overwrite the saved
    # snapshot with whatever came back in this pass, so a single rate-limited
    # fetch (nothing started) wrote an EMPTY snapshot and Auto Resume had nothing
    # left to bring back at the next reset — the "auto resume never came back"
    # bug. The snapshot is only refreshed once every ad is confirmed running.
    try:
        _cur = _snapshot_with_account(sess)
        if _cur and not pending_ads:
            db.save_resume_snapshot(uid, _cur)
    except Exception:
        pass

    # Cross-check every ad that was (or should have been) revived: confirm it is
    # really running, and retry the ones that aren't — see _resume_verify_task.
    if pending_ads:
        _start_resume_verify(bot, uid, pending_ads)

    return resumed


async def _auto_resume_agent_run_for_all(bot, context_label: str = "scheduled"):
    """Resume every eligible user's saved engines in one pass — used both
    right after the 2-hour scheduled reset and once at bot startup (to
    cover a full redeploy, which wipes _sessions entirely). Users are processed
    a few at a time (a user waiting out a Bybit rate limit must not hold up
    everyone behind them), and every skip is logged with its reason."""
    sem = asyncio.Semaphore(4)
    results = {"resumed": 0}

    async def _one(user):
        uid = user.get("user_id")
        if not uid:
            return
        if not user.get("auto_resume_enabled") and not user.get("auto_resume_snapshot"):
            return                                  # never opted in — nothing to say
        if not db.get_auto_resume_agent_enabled(uid):
            # Explain WHY, so "it's on but didn't resume" is diagnosable from the log.
            _st = db.auto_resume_agent_status(uid)["status"]
            why = ("plan not active" if not db.is_pro(uid) else
                   f"approval {_st}" if _st != "approved" else "switched OFF by the user")
            if user.get("auto_resume_snapshot"):
                logger.info(f"[AutoResume] user {uid} — skipped ({why})")
            return
        snapshot = db.get_resume_snapshot(uid)
        if not snapshot:
            logger.info(f"[AutoResume] user {uid} — skipped (no saved snapshot — nothing was running at the last reset)")
            return
        async with sem:
            try:
                resumed = await _resume_user_engines(bot, uid, snapshot)
            except Exception as e:
                logger.error(f"[AutoResume] user {uid} — resume failed ({context_label}): {e}", exc_info=True)
                return
        if resumed and bot:
            results["resumed"] += 1
            try:
                await bot.send_message(
                    chat_id=uid,
                    text=(
                        f"🤖 <b>Auto Resume Agent</b>\n\n"
                        f"Automatically restarted after the {context_label} reset:\n"
                        + "\n".join(f"• {r}" for r in resumed) +
                        f"\n\nTurn Auto Resume Agent off from the main menu any time you don't want this."
                    ),
                    parse_mode="HTML"
                )
            except Exception as e:
                logger.debug(f"[AutoResume] Could not notify user {uid}: {e}")

    await asyncio.gather(*[_one(u) for u in db.get_all_users()], return_exceptions=True)
    if results["resumed"]:
        logger.info(f"[AutoResume] {context_label} pass — resumed engines for {results['resumed']} user(s)")


def _user_has_active_engines(sess) -> bool:
    """Any background engine running or any paid toggle switched on."""
    return bool(
        sess.refresh_running        or
        sess.order_monitor_running  or
        sess.chat_monitor_enabled   or
        sess.auto_pay_enabled       or
        sess.flw_pay_enabled        or
        sess.paga_pay_enabled       or
        sess.buyer_protection_on    or
        sess.name_match_enabled     or
        sess.sell_msg_enabled       or
        sess.ad_autopay_enabled     or sess.ad_sendmsg_enabled or
        sess.usdt_triad_running     or
        any(slot["running"] for slot in sess.extra_ad_slots) or
        (sess.usdt_ad2 is not None and sess.usdt_ad2["running"]) or
        (sess.usdt_ad3 is not None and sess.usdt_ad3["running"])
    )


def _force_stop_user_engines(uid: int) -> bool:
    """Stop EVERYTHING running for one user (Ad Price Bot Ad 1-6, USDT AD2/AD3,
    Auto Pay, Order Monitor, Chat Monitor, Send Message, Buyer Protection…) and
    make sure the Auto Resume Agent cannot bring any of it back. Settings and
    API keys are kept. Returns True if anything was running.
    Used by /downgrade, the expiry watchdog and the button-press expiry check —
    the plan flag alone never stopped a running engine."""
    had = False
    try:
        for _sess in get_all_sessions():
            if _sess.user_id == uid:
                had = _user_has_active_engines(_sess)
                _reset_user_session(_sess)
                break
    except Exception as e:
        logger.error(f"[ForceStop] reset failed for user {uid}: {e}")
    try:
        _t = _resume_verify_tasks.pop(uid, None)      # a pending resume-verify retry must not restart ads
        if _t and not _t.done():
            _t.cancel()
    except Exception:
        pass
    try:
        db.save_resume_snapshot(uid, {})
    except Exception:
        pass
    return had


def _downgrade_check_and_stop(uid: int) -> bool:
    """db.check_and_auto_downgrade + stop engines when it actually downgraded.
    (The bare db call only flipped the plan, leaving everything running.)"""
    if db.check_and_auto_downgrade(uid):
        _force_stop_user_engines(uid)
        return True
    return False


async def _plan_expiry_watchdog_loop(bot=None):
    """Enforce plan expiry WITHOUT waiting for the user to touch the bot.

    The problem this solves: is_pro() was always correct the instant a
    plan lapsed, but nothing ever asked it. Plan gating lived entirely on
    the button-press path, so a user whose plan expired at 19:10 kept
    editing ads, monitoring orders and auto-paying indefinitely — until
    they happened to tap something (or the process was redeployed). The
    Auto Resume Agent made that worse: it re-starts engines on its own
    schedule with no interaction at all, so an expired user's engines
    could be resurrected forever.

    So this runs on its own short cycle and, for every user whose Pro
    plan has lapsed, actively tears everything down and downgrades them.
    Checking every 60s means enforcement lands within a minute of expiry
    rather than whenever the user next shows up.
    """
    while True:
        await asyncio.sleep(60)
        try:
            for _sess in list(get_all_sessions()):
                uid = _sess.user_id
                try:
                    user = db.get_user(uid)
                    if not user or is_admin(uid):
                        continue
                    if db.is_pro(uid):
                        continue          # still within the paid window

                    if user.get("plan") != "pro":
                        # Already Free (admin /downgrade, or a button press flipped the
                        # plan first) — but if anything is STILL running, stop it.
                        if _user_has_active_engines(_sess):
                            _force_stop_user_engines(uid)
                            logger.info(f"[PlanWatchdog] Free-plan user {uid} still had engines running — stopped")
                            if bot:
                                try:
                                    await bot.send_message(
                                        chat_id=uid,
                                        text=("⚠️ <b>Your account is on the Free plan</b>\n\n"
                                              "Everything that was still running has been stopped.\n"
                                              "Tap <b>⬆️ Upgrade Plan</b> to turn Pro features back on."),
                                        parse_mode="HTML")
                                except Exception as e:
                                    logger.debug(f"[PlanWatchdog] Could not notify user {uid}: {e}")
                        continue

                    had_engines = _user_has_active_engines(_sess)

                    # Stop everything first, THEN downgrade — so there's no
                    # window where the plan says "free" but loops are still
                    # mid-cycle submitting edits on Bybit.
                    _force_stop_user_engines(uid)
                    db.downgrade_user(uid)

                    logger.info(
                        f"[PlanWatchdog] User {uid} Pro plan expired — engines stopped "
                        f"(had_active={had_engines}) and account downgraded to free"
                    )

                    if bot:
                        try:
                            msg = (
                                "⏰ <b>Your Pro plan has expired</b>\n\n"
                                "Your account has been moved to the Free plan."
                            )
                            if had_engines:
                                msg += (
                                    "\n\nEverything that was running has been stopped:\n"
                                    "• Ad Price Bot / auto-update\n"
                                    "• Order Monitor, Chat Monitor, Sell Message\n"
                                    "• Auto-Pay and Buyer Protection\n"
                                )
                            msg += "\n\nTap <b>⬆️ Upgrade Plan</b> to renew and turn them back on."
                            await bot.send_message(chat_id=uid, text=msg, parse_mode="HTML")
                        except Exception as e:
                            logger.debug(f"[PlanWatchdog] Could not notify user {uid}: {e}")
                except Exception as e:
                    logger.error(f"[PlanWatchdog] Failed processing user {uid}: {e}")
        except Exception as e:
            logger.error(f"[PlanWatchdog] Loop error: {e}")


async def _session_auto_reset_loop(bot=None):
    """
    Runs every 120 minutes (2 hours).
    For every user with ANY active feature (order monitor, chat monitor,
    auto-pay, sell msg, buyer protection, name match) it:
      1. Fully resets their session — same as pressing the Reset Session button.
      2. Sends a Telegram notification so they can re-enable if still trading.
    Also trims global dicts to prevent unbounded memory growth.
    """
    global _next_session_reset_ts
    while True:
        _next_session_reset_ts = datetime.now().timestamp() + 7200
        await asyncio.sleep(7200)   # every 120 minutes
        try:
            MAX_IDS  = 500
            notified = 0

            for _sess in get_all_sessions():
                try:
                    # Always trim memory sets regardless of active state
                    if len(_sess.seen_order_ids) > MAX_IDS:
                        _sess.seen_order_ids = set(list(_sess.seen_order_ids)[-MAX_IDS:])
                    if len(_sess.paid_order_ids) > MAX_IDS:
                        _sess.paid_order_ids = set(list(_sess.paid_order_ids)[-MAX_IDS:])
                    if len(_sess.seen_sell_ids) > MAX_IDS:
                        _sess.seen_sell_ids = set(list(_sess.seen_sell_ids)[-MAX_IDS:])
                    if len(_sess.released_ids) > MAX_IDS:
                        _sess.released_ids = set(list(_sess.released_ids)[-MAX_IDS:])
                    if len(_sess.seen_chat_msgs) > 30:
                        _keep_keys = list(_sess.seen_chat_msgs.keys())[-30:]
                        _sess.seen_chat_msgs = {k: _sess.seen_chat_msgs[k] for k in _keep_keys}
                    if len(_sess.unpaid_log) > 100:
                        _sess.unpaid_log = _sess.unpaid_log[-100:]
                    if hasattr(_sess, "order_msg_ids") and len(_sess.order_msg_ids) > 200:
                        _keep = list(_sess.order_msg_ids.items())[-200:]
                        _sess.order_msg_ids = dict(_keep)

                    # Snapshot what's active BEFORE resetting wipes it — this is
                    # the ONLY moment the "true" pre-reset state is still known
                    # for a user who has Auto Resume Agent enabled. Cheap no-op
                    # for everyone else (see _maybe_snapshot_resume_state).
                    _maybe_snapshot_resume_state(_sess.user_id)

                    # Reset any user who has at least one active feature, then notify
                    was_reset = _reset_user_session(_sess)
                    if was_reset and bot:
                        try:
                            await bot.send_message(
                                chat_id=_sess.user_id,
                                text=(
                                    "🔄 Scheduled System Reset\n\n"
                                    "The bot performs an automatic reset every 2 hours to maintain "
                                    "optimal performance and prevent API rate-limit issues.\n\n"
                                    "Your running features have been stopped. This includes:\n"
                                    "• AD Price Bot (all active ads)\n"
                                    "• Order Monitor\n"
                                    "• Chat Monitor\n"
                                    "• Auto-Pay (Bybit / Flutterwave / Paga)\n"
                                    "• Sell Message\n"
                                    "• Ad Price Bot Auto Pay & Send Message\n"
                                    "• Buyer Protection & Name Match\n\n"
                                    "If you are currently trading, please tap /menu and "
                                    "re-enable the features you need.\n\n"
                                    "✅ Your ad settings — including Ad 2/Ad 3 and fetched ad "
                                    "details — API keys, and account settings are all kept "
                                    "exactly as you left them. You won't need to set anything "
                                    "up again, just restart the features above."
                                )
                            )
                            notified += 1
                        except Exception as _notify_err:
                            logger.debug(f"[AutoReset] Could not notify user {_sess.user_id}: {_notify_err}")
                except Exception as _sess_err:
                    # One user's bad state must never abort the cleanup/resume pass for everyone else.
                    logger.error(f"[AutoReset] user {getattr(_sess, 'user_id', '?')} reset failed: {_sess_err}", exc_info=True)

            # Global dict trimming
            global _order_final_states, _order_action_locks, _flw_transfer_registry
            if len(_order_final_states) > 2000:
                _keep_n = list(_order_final_states.items())[-1000:]
                _order_final_states = dict(_keep_n)
            _active_lock_keys = {
                k for k in list(_order_action_locks.keys())
                if k not in _order_final_states
            }
            if len(_order_action_locks) > 500:
                _order_action_locks = {
                    k: v for k, v in _order_action_locks.items()
                    if k in _active_lock_keys
                }
            if len(_flw_transfer_registry) > 200:
                _keep_flw = list(_flw_transfer_registry.items())[-100:]
                _flw_transfer_registry = dict(_keep_flw)
            logger.info(
                f"[AutoReset] Cleanup done | notified={notified} active users | "
                f"final_states={len(_order_final_states)} "
                f"locks={len(_order_action_locks)} "
                f"flw_registry={len(_flw_transfer_registry)}"
            )

            # Auto Resume Agent — bring back whatever eligible users had
            # running, right after the reset above stopped it. Runs after
            # the full reset pass (not interleaved with it) so every
            # snapshot is captured before anything starts getting resumed.
        except Exception as e:
            logger.error(f"[AutoReset] Error: {e}", exc_info=True)
        # Auto Resume Agent — bring back whatever eligible users had running,
        # right after the reset above stopped it. Deliberately OUTSIDE the cleanup
        # try-block: an error anywhere in the cleanup used to skip this call and
        # no user got anything resumed that cycle.
        try:
            await _auto_resume_agent_run_for_all(bot, "scheduled 2-hour")
        except Exception as e:
            logger.error(f"[AutoResume] scheduled pass failed: {e}", exc_info=True)
async def _db_session_cleanup_loop():
    """Clear old disk session files every 12 hours."""
    while True:
        await asyncio.sleep(12 * 3600)
        try:
            count = db.clear_all_old_sessions()
            logger.info(f"[DBCleanup] Cleared {count} stale disk sessions")
        except Exception as e:
            logger.error(f"[DBCleanup] Error: {e}")


# ─────────────────────────────────────────
# 📢 BROADCAST — admin sends a promo to every user (text, photo, or video)
# ─────────────────────────────────────────
def _parse_broadcast_targets(args: list):
    """Turn the words after /broadcast into a target spec.
      /broadcast                          → everyone
      /broadcast 123456                   → just that user
      /broadcast 123456 789012 555,666    → those users (spaces / commas / newlines)
      /broadcast all except 123456 789012 → everyone EXCEPT those users
    Returns (target_dict, error_text_or_None)."""
    import re as _re
    raw = " ".join(args or []).strip()
    if not raw:
        return {"mode": "all", "ids": []}, None
    mode = "ids"
    low = raw.lower()
    if low.startswith("all"):
        rest = raw[3:].strip()
        if rest.lower().startswith("except"):
            mode, raw = "except", rest[6:].strip()
        elif not rest:
            return {"mode": "all", "ids": []}, None
        else:
            return None, "❌ Use <code>/broadcast all except 123 456</code> to exclude users."
    tokens = [x for x in _re.split(r"[\s,;]+", raw) if x]
    bad = [x for x in tokens if not x.isdigit()]
    if bad:
        return None, ("❌ These aren't valid Telegram IDs: "
                      + ", ".join(f"<code>{_esc(b)}</code>" for b in bad[:5])
                      + "\nIDs are numbers only, e.g. <code>/broadcast 8341141005 6846285954</code>")
    ids = []
    for x in tokens:
        v = int(x)
        if v not in ids:
            ids.append(v)
    if not ids:
        return None, "❌ Give at least one Telegram ID."
    return {"mode": mode, "ids": ids}, None


def _resolve_broadcast_targets(target: dict):
    """Resolve a target spec against the users on file.
    Returns (user_ids_to_send, unknown_ids). Unknown IDs (never used the bot,
    so Telegram wouldn't let us message them anyway) are reported, not sent."""
    users = db.get_all_users() or []
    known = [u.get("user_id") for u in users if u.get("user_id")]
    known_set = set(known)
    mode = (target or {}).get("mode", "all")
    ids = (target or {}).get("ids", [])
    if mode == "ids":
        return [i for i in ids if i in known_set], [i for i in ids if i not in known_set]
    if mode == "except":
        skip = set(ids)
        return [i for i in known if i not in skip], [i for i in ids if i not in known_set]
    return known, []


async def broadcast_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/broadcast — admin-only. Two-step flow: send the content you want
    broadcast (plain text, or a photo/video with caption), review a
    preview, then confirm before it actually goes out.

    Targets (all optional — plain /broadcast still means everyone):
      /broadcast 123456                    one user
      /broadcast 123456 789012             several users
      /broadcast all except 123456 789012  everyone but these users"""
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    target, err = _parse_broadcast_targets(getattr(context, "args", None) or [])
    if err:
        await update.message.reply_text(err, parse_mode="HTML")
        return
    user_state["broadcast_draft"] = None
    user_state["broadcast_target"] = target
    user_state["action"] = "broadcast_awaiting_content"
    ids_now, unknown = _resolve_broadcast_targets(target)
    if target["mode"] == "ids":
        who = f"<b>{len(ids_now)} selected user(s)</b>"
    elif target["mode"] == "except":
        who = f"<b>ALL users except {len(target['ids'])}</b> ({len(ids_now)} will receive it)"
    else:
        who = "<b>ALL users</b>"
    note = ""
    if unknown:
        note = ("\n⚠️ Not found in the database (will be skipped): "
                + ", ".join(f"<code>{i}</code>" for i in unknown[:10]))
    await update.message.reply_text(
        "📢 <b>Broadcast — Step 1/2</b>\n\n"
        f"Sending to: {who}{note}\n\n"
        "Send the message you want to broadcast. You can send:\n"
        "• Plain text\n"
        "• A photo with caption\n"
        "• A video with caption\n\n"
        "<i>Target specific users: <code>/broadcast 123456 789012</code> · "
        "skip users: <code>/broadcast all except 123456</code></i>\n\n"
        "Type <code>cancel</code> to cancel.",
        parse_mode="HTML"
    )


async def broadcast_media_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Handles photo/video messages ONLY for the admin broadcast flow.
    Deliberately narrow — every other feature in this bot that reads
    messages (API keys, ad settings, etc.) is plain text, so this quietly
    ignores anything that isn't an admin actively mid-broadcast, with zero
    effect on any other part of the bot.
    """
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    if user_state.get("action") != "broadcast_awaiting_content":
        return

    if update.message.photo:
        file_id, media_type = update.message.photo[-1].file_id, "photo"
    elif update.message.video:
        file_id, media_type = update.message.video.file_id, "video"
    else:
        return

    user_state["broadcast_draft"] = {"type": media_type, "file_id": file_id, "text": update.message.caption or ""}
    user_state["action"] = None
    await _show_broadcast_preview(update, context)


async def _show_broadcast_preview(update: Update, context: ContextTypes.DEFAULT_TYPE):
    draft = user_state.get("broadcast_draft")
    if not draft:
        return
    _tgt = user_state.get("broadcast_target") or {"mode": "all", "ids": []}
    _recipients, _unknown = _resolve_broadcast_targets(_tgt)
    total_users = len(_recipients)
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"✅ Send to {total_users} user{'s' if total_users != 1 else ''}", callback_data="broadcast_confirm")],
        [InlineKeyboardButton("❌ Cancel", callback_data="broadcast_cancel")],
    ])
    _who = ""
    if _tgt["mode"] == "ids":
        _who = " (" + ", ".join(f"<code>{i}</code>" for i in _recipients[:10]) + (" …" if len(_recipients) > 10 else "") + ")"
    elif _tgt["mode"] == "except":
        _who = f" (everyone except {len(_tgt['ids'])} user(s))"
    _unk = (f"\n⚠️ Skipped — not in database: " + ", ".join(f"<code>{i}</code>" for i in _unknown[:10])) if _unknown else ""
    note = f"\n\n📊 <b>Step 2/2</b> — this will be sent to {total_users} user(s){_who}.{_unk}\nConfirm?"

    if draft["type"] == "text":
        await update.message.reply_text(f"📢 <b>Preview:</b>\n\n{draft['text']}{note}", parse_mode="HTML", reply_markup=keyboard)
    elif draft["type"] == "photo":
        await update.message.reply_photo(photo=draft["file_id"], caption=f"{_esc(draft['text'])}{note}", parse_mode="HTML", reply_markup=keyboard)
    elif draft["type"] == "video":
        await update.message.reply_video(video=draft["file_id"], caption=f"{_esc(draft['text'])}{note}", parse_mode="HTML", reply_markup=keyboard)


async def _run_broadcast(bot, admin_chat_id: int, draft: dict, target: dict = None):
    """
    Sends the confirmed broadcast to every user on file, one at a time
    with a small delay to stay comfortably under Telegram's rate limits.
    Blocked/deactivated users and any other per-user send failure are
    counted and skipped — one bad chat_id never stops the rest. On a real
    flood-control response, waits exactly as long as Telegram asks, then
    retries that one user once before moving on.
    """
    recipients, _unknown = _resolve_broadcast_targets(target or {"mode": "all", "ids": []})
    users = recipients
    sent = failed = 0

    for target_id in recipients:
        if not target_id:
            continue
        try:
            await _send_broadcast_item(bot, target_id, draft)
            sent += 1
        except RetryAfter as e:
            await asyncio.sleep(e.retry_after)
            try:
                await _send_broadcast_item(bot, target_id, draft)
                sent += 1
            except Exception:
                failed += 1
        except Forbidden:
            failed += 1   # user blocked the bot / deactivated — skip, not fatal
        except Exception as e:
            failed += 1
            logger.debug(f"[Broadcast] failed for {target_id}: {e}")
        await asyncio.sleep(0.05)   # ~20 msg/sec — safely under Telegram's flood limits

    await bot.send_message(
        chat_id=admin_chat_id,
        text=(f"📢 <b>Broadcast complete!</b>\n\n✅ Sent: {sent}\n❌ Failed/blocked: {failed}\n👥 Recipients: {len(users)}"
              + (f"\n⚠️ Skipped (not in database): {len(_unknown)}" if _unknown else "")),
        parse_mode="HTML"
    )


async def _send_broadcast_item(bot, chat_id: int, draft: dict):
    if draft["type"] == "text":
        await bot.send_message(chat_id=chat_id, text=draft["text"], parse_mode="HTML")
    elif draft["type"] == "photo":
        await bot.send_photo(chat_id=chat_id, photo=draft["file_id"], caption=draft["text"], parse_mode="HTML")
    elif draft["type"] == "video":
        await bot.send_video(chat_id=chat_id, video=draft["file_id"], caption=draft["text"], parse_mode="HTML")


async def refresh_scammers_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    _get_or_register_user(update.effective_user)
    uid = update.effective_user.id
    if not is_admin(uid) and not sub.is_pro(uid):
        await update.message.reply_text(
            "🔒 <b>Pro Plan Required</b>\n\n"
            "The /refreshscammers command is available on the Pro plan only.\n\n"
            "Tap <b>⬆️ Upgrade Plan</b> in /menu to request access from the admin.",
            parse_mode="HTML"
        )
        return
    await update.message.reply_text("⏳ Refreshing scammer list from GitHub...")
    count = await asyncio.get_event_loop().run_in_executor(None, load_scammers)
    updated = get_last_updated()
    if count > 0:
        await update.message.reply_text(
            f"✅ <b>Scammer list refreshed!</b>\n\n"
            f"📋 <code>{count}</code> names loaded\n"
            f"🕐 Updated: <code>{updated}</code>",
            parse_mode="HTML"
        )
    else:
        await update.message.reply_text(
            "❌ *Failed to load scammer list.*\n\n"
            "Check that `scammers.txt` exists in your GitHub repo\n"
            "and `SCAMMERS_FILE_URL` is set correctly.",
            parse_mode="HTML"
        )


async def check_name_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Manually check a name against the scammer list. Usage: /checkname John Doe"""
    _get_or_register_user(update.effective_user)
    uid = update.effective_user.id
    if not is_admin(uid) and not sub.is_pro(uid):
        await update.message.reply_text(
            "🔒 <b>Pro Plan Required</b>\n\n"
            "The /checkname command is available on the Pro plan only.\n\n"
            "Tap <b>⬆️ Upgrade Plan</b> in /menu to request access from the admin.",
            parse_mode="HTML"
        )
        return
    name = " ".join(context.args).strip() if context.args else ""
    if not name:
        await update.message.reply_text(
            "Usage: `/checkname John Doe`\n\nChecks a name against your scammer list.",
            parse_mode="HTML"
        )
        return
    fraud = await asyncio.get_event_loop().run_in_executor(None, check_buyer_name, name)
    count = get_scammer_count()
    if fraud["flagged"]:
        match_label = {
            "exact":   "🔴 Exact match",
            "partial": "🟠 Partial match",
            "fuzzy":   "🟡 Similar name",
        }.get(fraud["match_type"], "⚠️ Match")
        await update.message.reply_text(
            f"🚨 <b>FLAGGED!</b>\n\n"
            f"Name: <code>{name}</code>\n"
            f"{match_label}: <code>{fraud['matched_name']}</code>\n"
            f"Similarity: <code>{fraud['similarity']:.0%}</code>\n\n"
            f"<i>(Checked against {count} names)</i>",
            parse_mode="HTML"
        )
    else:
        await update.message.reply_text(
            f"✅ <b>Not found</b> — <code>{name}</code> is not in your scammer list.\n\n"
            f"<i>(Checked against {count} names)</i>",
            parse_mode="HTML"
        )

# ─────────────────────────────────────────
# 🔒 /approveip, /rejectip — Admin approval for Permanent IP requests
# ─────────────────────────────────────────
async def cmd_approveip(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("❌ Admin only.")
        return
    if not context.args:
        await update.message.reply_text("Usage: /approveip <user_id>")
        return
    try:
        target_uid = int(context.args[0])
    except ValueError:
        await update.message.reply_text("❌ Invalid user ID.")
        return
    if not sub.is_pro(target_uid):
        await update.message.reply_text(
            f"❌ User <code>{target_uid}</code> isn't currently on an active Pro plan — "
            f"nothing to tie the Permanent IP expiry to. Approval NOT applied.",
            parse_mode="HTML"
        )
        return
    updated = db.approve_permanent_ip(target_uid)
    if not updated:
        await update.message.reply_text(f"❌ Could not approve user <code>{target_uid}</code>.", parse_mode="HTML")
        return
    exp = updated.get("permanent_ip_expires")
    exp_str = f"until {exp}" if exp else "for the lifetime of their Pro plan"
    await update.message.reply_text(
        f"✅ Permanent IP approved for user <code>{target_uid}</code>, active {exp_str}.",
        parse_mode="HTML"
    )
    try:
        await context.bot.send_message(
            chat_id=target_uid,
            text=(
                f"✅ <b>Permanent IP Approved</b>\n\n"
                f"Your Permanent IP access is now active {exp_str}.\n\n"
                f"Check ⬆️ Get My IP in the main menu for the address to whitelist on Bybit."
            ),
            parse_mode="HTML"
        )
    except Exception as e:
        logger.warning(f"[PermanentIP] Failed to notify user {target_uid} of approval: {e}")

async def cmd_rejectip(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("❌ Admin only.")
        return
    if not context.args:
        await update.message.reply_text("Usage: /rejectip <user_id>")
        return
    try:
        target_uid = int(context.args[0])
    except ValueError:
        await update.message.reply_text("❌ Invalid user ID.")
        return
    db.reject_permanent_ip(target_uid)
    await update.message.reply_text(f"❌ Permanent IP request rejected for user <code>{target_uid}</code>.", parse_mode="HTML")
    try:
        await context.bot.send_message(
            chat_id=target_uid,
            text="❌ <b>Permanent IP Request Declined</b>\n\nContact the admin for details.",
            parse_mode="HTML"
        )
    except Exception as e:
        logger.warning(f"[PermanentIP] Failed to notify user {target_uid} of rejection: {e}")


# ─────────────────────────────────────────
# 📨 Ad 4 / Ad 5 / Ad 6 access — admin approval + trial-expiry enforcement
# ─────────────────────────────────────────
async def _ad456_decide(bot, target_uid: int, approve: bool) -> str:
    """Apply an admin decision, notify the user, return text for the admin."""
    if approve:
        if not sub.is_pro(target_uid):
            return (f"❌ User <code>{target_uid}</code> isn't on an active Pro plan — nothing to tie "
                    f"the access expiry to. Approval NOT applied.")
        upd = db.approve_ad456_access(target_uid)
        if not upd:
            return f"❌ Could not approve user <code>{target_uid}</code>."
        exp = upd.get("ad456_expires")
        exp_s = f"until {exp}" if exp else "for the lifetime of their Pro plan"
        try:
            await bot.send_message(chat_id=target_uid, parse_mode="HTML", text=(
                f"✅ <b>Ad 4 / Ad 5 / Ad 6 access approved</b> 🎉\n\n"
                f"You can use them {exp_s} (same day your Pro plan ends).\n"
                f"Open 📊 AD Price Bot → Ad 4 / Ad 5 / Ad 6 to start them again."))
        except Exception as e:
            logger.warning(f"[Ad456] notify approve failed for {target_uid}: {e}")
        return f"✅ Ad 4-6 access approved for <code>{target_uid}</code>, active {exp_s}."
    db.reject_ad456_access(target_uid)
    try:
        await bot.send_message(chat_id=target_uid, parse_mode="HTML",
            text="❌ <b>Ad 4 / Ad 5 / Ad 6 access request declined</b>\n\nContact the admin for details.")
    except Exception as e:
        logger.warning(f"[Ad456] notify reject failed for {target_uid}: {e}")
    return f"❌ Ad 4-6 access rejected for <code>{target_uid}</code>."

async def cmd_approvead456(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("❌ Admin only.")
        return
    try:
        uid = int(context.args[0])
    except Exception:
        await update.message.reply_text("Usage: /approvead456 <user_id>")
        return
    await update.message.reply_text(await _ad456_decide(context.bot, uid, True), parse_mode="HTML")

async def cmd_rejectad456(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("❌ Admin only.")
        return
    try:
        uid = int(context.args[0])
    except Exception:
        await update.message.reply_text("Usage: /rejectad456 <user_id>")
        return
    await update.message.reply_text(await _ad456_decide(context.bot, uid, False), parse_mode="HTML")


# ── Daily upgrade reminder for lapsed Pro users ──
_UPGRADE_NUDGES = [
    "👋 Hi {n}! It's been a few days and I'm still here, ready to handle your Bybit P2P ads. "
    "Your Pro plan has ended, so I've stopped managing them. Upgrade and I'll pick up exactly where we left off. 🚀",
    "{n}, I miss managing your ads! 📈 While your Pro plan is off, your prices aren't being chased and "
    "every missed move is a missed sale. Upgrade and let me get back to work for you. 💪",
    "Hey {n} 👋 Your ads are sitting still without me. Fast Update, Auto Pay and your Ad 4/5/6 are all "
    "waiting for you — reactivate Pro and I'll continue managing your P2P ads right away. ✨",
    "{n}, good news: everything you set up is still saved. 🔐 One upgrade and I'm back managing your "
    "Bybit P2P ads — no setup needed. Ready when you are! 🙌",
    "Hi {n}! 💼 Other merchants' bots are catching the top rank while yours is idle. "
    "Upgrade to Pro and I'll start defending your position again. 🏆",
]

async def _net_stats_loop():
    """Every NET_STATS_MINS (default 10) log how much this bot sent/received per host, so the
    'Service-initiated' bandwidth on Render can be traced to its real source."""
    mins = max(1, int(os.getenv("NET_STATS_MINS", "10") or 10))
    try:
        from bybit import net_stats_pop
    except Exception:
        return
    net_stats_pop()
    while True:
        await asyncio.sleep(mins * 60)
        try:
            st = net_stats_pop()
            if not st:
                continue
            per_month = (30 * 24 * 60) / mins
            parts, tot = [], 0
            for host, (n, s, r) in sorted(st.items(), key=lambda kv: -(kv[1][1] + kv[1][2])):
                tot += s + r
                parts.append(f"{host}: {n} calls, out {s/1e6:.2f}MB, in {r/1e6:.2f}MB "
                             f"(~{(s+r)*per_month/1e9:.1f}GB/mo)")
            logger.info(f"[NetStats {mins}m] " + " | ".join(parts)
                        + f" | total ~{tot*per_month/1e9:.1f}GB/mo (HTTP payload only; TLS handshakes + Telegram not counted)")
        except Exception as e:
            logger.warning(f"[NetStats] {e}")


async def _upgrade_nudge_loop(bot):
    """Hourly check; sends each lapsed Pro user one reminder per day (weekly
    after the first 7), only between 09:00 and 20:00 Lagos time."""
    import random
    await asyncio.sleep(120)
    while True:
        try:
            hour = (datetime.utcnow().hour + 1) % 24          # Africa/Lagos = UTC+1
            if 9 <= hour < 20:
                targets = await asyncio.get_event_loop().run_in_executor(
                    None, lambda: db.get_upgrade_nudge_targets(tuple(ADMIN_IDS)))
                sent = 0
                for uid, name, count in targets:
                    text = _UPGRADE_NUDGES[count % len(_UPGRADE_NUDGES)].format(n=_esc(name))
                    kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬆️ Upgrade to Pro", callback_data="upgrade_plan")]])
                    try:
                        await bot.send_message(chat_id=uid, text=text, parse_mode="HTML", reply_markup=kb)
                        db.mark_upgrade_nudged(uid)
                        sent += 1
                    except Forbidden:
                        db.mark_upgrade_nudged(uid, blocked=True)     # blocked the bot — never retry
                    except RetryAfter as e:
                        await asyncio.sleep(float(getattr(e, "retry_after", 5)) + 1)
                        break                                          # resume next hour
                    except Exception as e:
                        logger.debug(f"[UpgradeNudge] {uid}: {e}")
                    await asyncio.sleep(0.1)
                if sent:
                    logger.info(f"[UpgradeNudge] sent {sent} reminder(s)")
        except Exception as e:
            logger.error(f"[UpgradeNudge] loop error: {e}")
        await asyncio.sleep(3600)


_ad456_notified_expired: set = set()

async def _enforce_ad456_access(bot, sess) -> bool:
    """Stop any running Ad 4/5/6 for a user without access. Returns True if
    anything was stopped. Used by the watchdog and the Auto Resume path."""
    uid = sess.user_id
    if is_admin(uid) or _ad456_st(uid)["state"] in ("available", "trial", "approved"):
        _ad456_notified_expired.discard(uid)
        return False
    stopped = []
    if sess.editing_slot in AD456_SLOTS:
        sess.editing_slot = -1          # don't leave a locked ad's menu open
    for i in AD456_SLOTS:
        if i < len(sess.extra_ad_slots) and _ad_running(sess, i):
            _stop_ad_slot_runtime(sess, i)
            stopped.append(_ad_slot_label(i))
    if not stopped:
        return False
    _maybe_snapshot_resume_state(uid)
    logger.info(f"[Ad456] user {uid} access ended — stopped {stopped}")
    if uid not in _ad456_notified_expired:
        _ad456_notified_expired.add(uid)
        await _safe_send(bot, chat_id=uid, parse_mode="HTML",
            text=("⏰ <b>" + ", ".join(stopped) + " stopped</b>\n\n" + _ad456_block_text(uid)),
            reply_markup=_ad456_request_keyboard(uid))
    return True

async def _ad456_watchdog_loop(bot):
    """Every 60s: stop Ad 4/5/6 for anyone whose trial ended / approval lapsed."""
    while True:
        await asyncio.sleep(60)
        try:
            for _sess in list(get_all_sessions()):
                if any(i < len(_sess.extra_ad_slots) and _ad_running(_sess, i) for i in AD456_SLOTS):
                    await _enforce_ad456_access(bot, _sess)
                    # 1-hour heads-up before the trial ends (sent once).
                    if not is_admin(_sess.user_id) and db.ad456_warn_due(_sess.user_id):
                        _u = db.get_user(_sess.user_id) or {}
                        _nm = _esc((_u.get("display_name") or "").split(" ")[0] or "there")
                        await _safe_send(bot, chat_id=_sess.user_id, parse_mode="HTML", text=(
                            f"⏳ <b>{_nm}, your Ad 4 / 5 / 6 trial ends in about 1 hour.</b>\n\n"
                            f"They'll stop automatically when it ends. Tap <b>📨 Request Access</b> in "
                            f"Ad 4 / 5 / 6 now so the admin can approve it before then."))
        except Exception as e:
            logger.error(f"[Ad456] watchdog error: {e}")


# ─────────────────────────────────────────
# 🤖 /approveresume, /rejectresume — Admin approval for Auto Resume Agent
# ─────────────────────────────────────────
async def cmd_approveresume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("❌ Admin only.")
        return
    if not context.args:
        await update.message.reply_text("Usage: /approveresume <user_id>")
        return
    try:
        target_uid = int(context.args[0])
    except ValueError:
        await update.message.reply_text("❌ Invalid user ID.")
        return
    if not sub.is_pro(target_uid):
        await update.message.reply_text(
            f"❌ User <code>{target_uid}</code> isn't currently on an active Pro plan — "
            f"nothing to tie the Auto Resume Agent expiry to. Approval NOT applied.",
            parse_mode="HTML"
        )
        return
    updated = db.approve_auto_resume_agent(target_uid)
    if not updated:
        await update.message.reply_text(f"❌ Could not approve user <code>{target_uid}</code>.", parse_mode="HTML")
        return
    exp = updated.get("auto_resume_expires")
    exp_str = f"until {exp}" if exp else "for the lifetime of their Pro plan"
    await update.message.reply_text(
        f"✅ Auto Resume Agent approved for user <code>{target_uid}</code>, active {exp_str}.",
        parse_mode="HTML"
    )
    try:
        await context.bot.send_message(
            chat_id=target_uid,
            text=(
                f"✅ <b>Auto Resume Agent Approved</b>\n\n"
                f"You can now turn it on {exp_str} from 🤖 Auto Resume Agent in the main menu.\n\n"
                f"Once you turn it on, it'll automatically restart whatever you had running "
                f"(Ad Price Bot, Order Monitor, Auto-Pay, etc.) after every scheduled 2-hour reset — "
                f"until you turn it back off."
            ),
            parse_mode="HTML"
        )
    except Exception as e:
        logger.warning(f"[AutoResume] Failed to notify user {target_uid} of approval: {e}")

async def cmd_rejectresume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("❌ Admin only.")
        return
    if not context.args:
        await update.message.reply_text("Usage: /rejectresume <user_id>")
        return
    try:
        target_uid = int(context.args[0])
    except ValueError:
        await update.message.reply_text("❌ Invalid user ID.")
        return
    db.reject_auto_resume_agent(target_uid)
    await update.message.reply_text(f"❌ Auto Resume Agent request rejected for user <code>{target_uid}</code>.", parse_mode="HTML")
    try:
        await context.bot.send_message(
            chat_id=target_uid,
            text="❌ <b>Auto Resume Agent Request Declined</b>\n\nContact the admin for details.",
            parse_mode="HTML"
        )
    except Exception as e:
        logger.warning(f"[AutoResume] Failed to notify user {target_uid} of rejection: {e}")


# ─────────────────────────────────────────
# ⬇️ /downgrade <user_id> — overrides the admin_commands import
# ─────────────────────────────────────────
# The original only flipped the plan to Free; Ad Price Bot, Auto Pay, Order
# Monitor etc. kept running until the next 2-hour reset. This stops them first.
async def cmd_downgrade(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        return
    if not context.args:
        await update.message.reply_text("Usage: <code>/downgrade &lt;user_id&gt;</code>", parse_mode="HTML")
        return
    try:
        target_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("❌ Invalid user ID.")
        return
    user = db.get_user(target_id)
    if not user:
        await update.message.reply_text(f"❌ User <code>{target_id}</code> not found.", parse_mode="HTML")
        return

    had = _force_stop_user_engines(target_id)     # stop everything BEFORE the plan flips
    db.downgrade_user(target_id)

    msg = ("⚠️ <b>Your Pro plan has ended.</b>\n\nYou have been moved to the Free plan.\n")
    if had:
        msg += ("\nEverything that was running has been stopped:\n"
                "• Ad Price Bot / auto-update\n"
                "• Order Monitor, Chat Monitor, Sell Message\n"
                "• Auto-Pay and Buyer Protection\n")
    msg += "\nContact the admin to renew your subscription."
    try:
        await context.bot.send_message(chat_id=target_id, text=msg, parse_mode="HTML")
    except Exception:
        pass
    await update.message.reply_text(
        f"✅ User <code>{target_id}</code> (@{_esc(user.get('username','?'))}) downgraded to Free.\n"
        f"{'🛑 Active features were stopped.' if had else 'ℹ️ Nothing was running.'}",
        parse_mode="HTML")
    logger.info(f"[Admin] Downgraded user {target_id} (engines running: {had}) by admin {update.effective_user.id}")


# ─────────────────────────────────────────
# 📋 /listusers — Admin user list with inline buttons (overrides admin_commands import)
# ─────────────────────────────────────────
# The old version cut one big HTML message at 4000 chars, which could slice a
# <code> tag in half ("can't find end tag") once the list grew. This one escapes
# every field, packs whole lines into pages (<=3500 chars) and navigates with
# buttons:  ◀ Prev | 1/3 | Next ▶   and   All · Pro · Free · Expired · New
# Callback data is "lu:<filter>:<page>" (stateless — recomputed on every tap).
_LU_FILTERS = (("all", "All"), ("pro", "💎 Pro"), ("free", "Free"), ("expired", "⌛ Expired"), ("new", "🆕 New"))
_LU_PAGE_CHARS = 3500


def _lu_build(flt: str, page: int):
    """Return (text, InlineKeyboardMarkup) for one page of the user list."""
    if flt not in dict(_LU_FILTERS):
        flt = "all"
    all_users = db.get_all_users() or []

    def _is_pro(u):
        try:
            return db.is_pro(int(u.get("user_id") or 0))
        except Exception:
            return False

    def _created(u):
        return str(u.get("created_at") or "")

    pro_flags = {id(u): _is_pro(u) for u in all_users}
    week_ago = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
    if flt == "pro":
        users = [u for u in all_users if pro_flags[id(u)]]
    elif flt == "free":
        users = [u for u in all_users if not pro_flags[id(u)]]
    elif flt == "expired":
        users = [u for u in all_users if not pro_flags[id(u)]
                 and (u.get("ever_pro") or u.get("pro_expired_at") or u.get("plan") == "pro")]
    elif flt == "new":
        users = [u for u in all_users if _created(u) >= week_ago]
    else:
        users = list(all_users)
    users.sort(key=_created, reverse=True)       # newest first

    pro_n = sum(1 for v in pro_flags.values() if v)
    label = dict(_LU_FILTERS)[flt]
    head = (f"👥 <b>Users — {_esc(label)}</b> ({len(users)})\n"
            f"Total {len(all_users)} · 💎 Pro {pro_n} · Free {len(all_users) - pro_n}\n")

    lines = []
    for n, u in enumerate(users, 1):
        uid   = u.get("user_id")
        name  = _esc((u.get("display_name") or u.get("full_name") or "").strip()[:30]) or "—"
        uname = f"@{_esc(str(u.get('username')))}" if u.get("username") else "no username"
        if pro_flags[id(u)]:
            exp = u.get("plan_expires")
            plan = f"💎 Pro · {_esc(str(exp)[:10])}" if exp else "💎 Pro · lifetime"
        else:
            plan = "Free"
        lines.append(f"{n}. <code>{uid}</code> {name} ({uname}) — {plan}")

    pages, cur, size = [], [], 0
    for ln in lines:
        if size + len(ln) + 1 > _LU_PAGE_CHARS and cur:
            pages.append(cur); cur, size = [], 0
        cur.append(ln); size += len(ln) + 1
    if cur:
        pages.append(cur)
    total_pages = max(1, len(pages))
    page = max(0, min(page, total_pages - 1))

    body = "\n".join(pages[page]) if pages else "No users match."
    text = f"{head}\n{body}"

    rows = []
    if total_pages > 1:
        nav = []
        if page > 0:
            nav.append(InlineKeyboardButton("◀ Prev", callback_data=f"lu:{flt}:{page-1}"))
        nav.append(InlineKeyboardButton(f"📄 {page+1}/{total_pages}", callback_data=f"lu:{flt}:{page}"))
        if page < total_pages - 1:
            nav.append(InlineKeyboardButton("Next ▶", callback_data=f"lu:{flt}:{page+1}"))
        rows.append(nav)
    fb = [InlineKeyboardButton(("✓ " if k == flt else "") + lbl, callback_data=f"lu:{k}:0")
          for k, lbl in _LU_FILTERS]
    rows.append(fb[:3])
    rows.append(fb[3:])
    return text, InlineKeyboardMarkup(rows)


async def cmd_listusers(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("❌ Admin only.")
        return
    flt = (context.args[0].lower() if getattr(context, "args", None) else "all")
    text, kb = _lu_build(flt, 0)
    try:
        await update.message.reply_text(text, parse_mode="HTML", reply_markup=kb)
    except Exception as e:
        logger.warning(f"[ListUsers] HTML send failed ({e}) — resending as plain text")
        import re as _re
        await update.message.reply_text(_re.sub(r"<[^>]+>", "", text), reply_markup=kb)


async def listusers_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if q.from_user.id not in ADMIN_IDS:
        await q.answer("Admin only.", show_alert=True)
        return
    try:
        _, flt, pg = q.data.split(":")
        pg = int(pg)
    except Exception:
        await q.answer()
        return
    text, kb = _lu_build(flt, pg)
    try:
        await q.edit_message_text(text, parse_mode="HTML", reply_markup=kb)
    except Exception as e:
        if "not modified" not in str(e).lower():
            logger.warning(f"[ListUsers] edit failed ({e}) — retrying as plain text")
            try:
                import re as _re
                await q.edit_message_text(_re.sub(r"<[^>]+>", "", text), reply_markup=kb)
            except Exception as e2:
                if "not modified" not in str(e2).lower():
                    logger.warning(f"[ListUsers] plain edit failed: {e2}")
    await q.answer()


# ─────────────────────────────────────────
# 📊 /userdata — Admin export (overrides admin_commands import)
# Includes total_buy_orders + total_sell_orders from DB and live session.
# ─────────────────────────────────────────
async def cmd_userdata(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Download all user data as Excel. Admin only.

    Buy/sell totals:
      • DB value  — persisted by order monitor each time a new order is seen
      • Live session — get_session(uid).seen_order_ids / seen_sell_ids set sizes
      • Whichever is HIGHER wins, so totals are never under-reported.
    Totals reset naturally when a session clears — no permanent analytics added.
    """
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("❌ Admin only.")
        return

    try:
        import io
        import openpyxl
        from openpyxl.styles import Font, PatternFill, Alignment
    except ImportError:
        await update.message.reply_text(
            "❌ <b>openpyxl not installed.</b>\n\nRun: <code>pip install openpyxl</code>",
            parse_mode="HTML"
        )
        return

    await update.message.reply_text("⏳ Building user data export...")

    try:
        users = db.get_all_users() or []

        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "Users"

        headers = [
            "User ID", "Username", "Display Name", "Plan", "Plan Expires",
            "Upgrade Pending", "Created At", "Last Active",
            "Total BUY Orders", "Total SELL Orders",
        ]
        header_font = Font(bold=True, color="FFFFFF")
        header_fill = PatternFill("solid", fgColor="1F4E79")

        for col, h in enumerate(headers, 1):
            cell = ws.cell(row=1, column=col, value=h)
            cell.font      = header_font
            cell.fill      = header_fill
            cell.alignment = Alignment(horizontal="center")

        for row_idx, user in enumerate(users, 2):
            uid = int(user.get("user_id") or user.get("id") or 0)

            # ── DB totals (persisted cumulatively by order monitor) ──
            _st = user.get("stats") or {}
            db_buy  = max(int(_st.get("total_buy_orders", 0) or 0),
                          int(user.get("total_buy_orders", 0) or 0))
            db_sell = max(int(_st.get("total_sell_orders", 0) or 0),
                          int(user.get("total_sell_orders", 0) or 0))

            # DB is the single source of truth. The in-memory seen-id sets are
            # NOT used: they double-count sells (each paid sell stores two
            # keys), include orders merely polled, and only clear while a
            # feature is active — which inflated counts for idle users.
            total_buy  = db_buy
            total_sell = db_sell

            row_data = [
                uid,
                user.get("username",        ""),
                user.get("display_name",    "") or user.get("full_name", ""),
                user.get("plan",            "free"),
                user.get("plan_expires",    "") or user.get("plan_expiry", ""),
                user.get("upgrade_pending", False),
                user.get("created_at",      ""),
                user.get("stats", {}).get("last_active", "") or user.get("last_active", "") or user.get("last_seen", ""),
                total_buy,
                total_sell,
            ]
            for col, val in enumerate(row_data, 1):
                ws.cell(row=row_idx, column=col, value=val)

        # Auto-width columns
        for col in ws.columns:
            max_len = max((len(str(c.value or "")) for c in col), default=10)
            ws.column_dimensions[col[0].column_letter].width = min(max_len + 4, 40)

        buf = io.BytesIO()
        wb.save(buf)
        buf.seek(0)

        from datetime import datetime as _dt
        fname = f"userdata_{_dt.now().strftime('%Y%m%d_%H%M%S')}.xlsx"
        await update.message.reply_document(
            document=buf,
            filename=fname,
            caption=(
                f"📊 <b>User Data Export</b>\n\n"
                f"👥 {len(users)} users\n"
                f"🕐 Generated: <code>{_dt.now().strftime('%Y-%m-%d %H:%M:%S')}</code>\n\n"
                f"BUY/SELL totals: DB cumulative + live session (max of both)."
            ),
            parse_mode="HTML"
        )

    except Exception as _ude:
        import traceback
        logger.error(f"[userdata] Export error: {_ude}\n{traceback.format_exc()}")
        await update.message.reply_text(
            f"❌ <b>Export failed</b>\n\n<code>{_esc(str(_ude)[:300])}</code>",
            parse_mode="HTML"
        )


def start_bot():
    global _paga_queue, _paga_worker_task

    application = (
        ApplicationBuilder()
        .token(TELEGRAM_TOKEN)
        .updater(None)
        .build()
    )
    # ── User commands ──
    application.add_handler(CommandHandler("start",            start))
    application.add_handler(CommandHandler("menu",             menu_command))
    application.add_handler(CommandHandler("pingbybit",        ping_bybit_command))
    application.add_handler(CommandHandler("pingflutterwave",  ping_flutterwave_command))
    application.add_handler(CommandHandler("pingpaga",         ping_paga_command))
    application.add_handler(CommandHandler("refreshscammers",  refresh_scammers_command))
    application.add_handler(CommandHandler("checkname",        check_name_command))

    # ── Admin-only commands ──
    application.add_handler(CommandHandler("upgrade",       cmd_upgrade))
    application.add_handler(CommandHandler("downgrade",     cmd_downgrade))
    application.add_handler(CommandHandler("requests",      cmd_requests))
    application.add_handler(CommandHandler("listusers",     cmd_listusers))
    application.add_handler(CommandHandler("userdata",      cmd_userdata))
    application.add_handler(CommandHandler("awardref",      cmd_awardref))
    application.add_handler(CommandHandler("addbalance",    cmd_addbalance))
    application.add_handler(CommandHandler("deductbalance", cmd_deductbalance))
    application.add_handler(CommandHandler("referrals",     cmd_referrals))
    application.add_handler(CommandHandler("withdrawals",      cmd_withdrawals))
    application.add_handler(CommandHandler("approvewithdraw",  cmd_approvewithdraw))
    application.add_handler(CommandHandler("approveip", cmd_approveip))
    application.add_handler(CommandHandler("rejectip",  cmd_rejectip))
    application.add_handler(CommandHandler("approvead456", cmd_approvead456))
    application.add_handler(CommandHandler("rejectad456",  cmd_rejectad456))
    application.add_handler(CommandHandler("approveresume", cmd_approveresume))
    application.add_handler(CommandHandler("rejectresume",  cmd_rejectresume))
    application.add_handler(CommandHandler("rejectwithdraw",   cmd_rejectwithdraw))
    application.add_handler(CommandHandler("broadcast",        broadcast_command))

    application.add_handler(CallbackQueryHandler(listusers_callback, pattern=r"^lu:"))
    application.add_handler(CallbackQueryHandler(button_handler))
    application.add_handler(MessageHandler(filters.PHOTO | filters.VIDEO, broadcast_media_handler))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, message_handler))

    # ── Global error handler — logs ALL unhandled exceptions with full traceback ──
    async def _global_error_handler(update, context):
        import traceback
        tb = "".join(traceback.format_exception(type(context.error), context.error, context.error.__traceback__))
        logger.error(
            f"[GlobalError] Unhandled exception\n"
            f"  update={update}\n"
            f"  error={context.error}\n"
            f"{tb}"
        )
        # Optionally notify the user something went wrong
        try:
            if update and update.effective_message:
                await update.effective_message.reply_text(
                    "⚠️ An unexpected error occurred. Please try again or use /menu to restart."
                )
        except Exception:
            pass

    application.add_error_handler(_global_error_handler)

    async def _post_init(app):
        global _paga_queue, _paga_worker_task
        _paga_queue       = asyncio.Queue()
        _paga_worker_task = asyncio.create_task(_paga_queue_worker())

        # Pre-load scammer list — run_in_executor returns a Future not a coroutine,
        # so wrap it in an async helper before passing to create_task.
        async def _preload_scammers():
            await asyncio.get_event_loop().run_in_executor(None, load_scammers)
        asyncio.create_task(_preload_scammers())

        # Auto-reset stale sessions every 2 hours + notify active users
        asyncio.create_task(_session_auto_reset_loop(app.bot))

        # Enforce plan expiry every 60s, independently of user interaction
        # (and independently of the Auto Resume Agent, which would
        # otherwise keep an expired user's engines alive indefinitely).
        asyncio.create_task(_plan_expiry_watchdog_loop(app.bot))
        asyncio.create_task(_ad456_watchdog_loop(app.bot))
        asyncio.create_task(_upgrade_nudge_loop(app.bot))
        asyncio.create_task(_net_stats_loop())

        # Auto Resume Agent — startup pass. A redeploy restarts this whole
        # process, wiping every in-memory session — this is what actually
        # recovers eligible users' engines after THAT (as opposed to the
        # scheduled 2h reset, which is handled inside
        # _session_auto_reset_loop itself). Small delay so DB/network
        # dependencies are fully up before it starts hitting Bybit.
        async def _startup_auto_resume():
            await asyncio.sleep(15)
            try:
                await _auto_resume_agent_run_for_all(app.bot, "startup/redeploy")
            except Exception as e:
                logger.error(f"[AutoResume] startup pass failed: {e}")
        asyncio.create_task(_startup_auto_resume())

        # Auto-clear old DB sessions every 12h
        asyncio.create_task(_db_session_cleanup_loop())

        # Background upgrade request notifier (polls DB, notifies admins)
        asyncio.create_task(_upgrade_notifier_loop(app.bot))

        # Shared Browserbase market-price collector (BTC/NGN + USDT/USD
        # Rank #1 price). ONE shared background task, independent of how
        # many users/ads exist or what interval each one runs on — the
        # per-user auto_update_loop scheduler just reads the cached result
        # via get_market_snapshot() when a user's ad is in
        # "browserbase_market" mode. Never creates a session per user.
        asyncio.create_task(start_market_collector())

        # Shared "Quick Market" price collector (direct_market.py) —
        # BTC/NGN + USDT/USD Rank #1 price via plain HTTP requests through
        # a proxy instead of a browser session. Demand-driven exactly like
        # the Browserbase collector above: makes ZERO requests until an ad
        # actually switches into "decodo_market" mode, and goes back to
        # idle ~60s after the last one stops (see direct_market.py's
        # module docstring for the full idle/wake behavior).
        set_rotation_persistence(db.load_market_rotation, db.save_market_rotation)
        asyncio.create_task(start_direct_market_collector())

        # ── Set admin-scoped bot commands so only current ADMIN_IDS see admin cmds ──
        # This re-syncs on every deploy, so removed admin IDs lose the menu immediately.
        from telegram import BotCommand, BotCommandScopeChat
        admin_commands = [
            BotCommand("upgrade",   "Upgrade a user to Pro"),
            BotCommand("downgrade", "Downgrade a user"),
            BotCommand("requests",  "List upgrade requests"),
            BotCommand("listusers", "List all users"),
            BotCommand("userdata",  "Download user data Excel"),
        ]
        user_commands = [
            BotCommand("start",           "Start the bot"),
            BotCommand("menu",            "Open main menu"),
            BotCommand("pingbybit",       "Test Bybit API"),
            BotCommand("pingflutterwave", "Test Flutterwave API"),
            BotCommand("pingpaga",        "Test Paga API"),
            BotCommand("refreshscammers", "Refresh scammer list"),
            BotCommand("checkname",       "Check a name against scammer list"),
        ]
        # Set user-level commands for everyone (default scope)
        try:
            await app.bot.set_my_commands(user_commands)
        except Exception as _e:
            logger.warning(f"[Init] Could not set default commands: {_e}")
        # Set combined commands for each active admin individually
        for _admin_id in list(ADMIN_IDS):
            try:
                await app.bot.set_my_commands(
                    user_commands + admin_commands,
                    scope=BotCommandScopeChat(chat_id=_admin_id)
                )
                logger.info(f"[Init] Admin commands set for {_admin_id}")
            except Exception as _e:
                logger.warning(f"[Init] Could not set admin commands for {_admin_id}: {_e}")

        logger.info("🟡 Paga queue + session manager + upgrade notifier started")

    application.post_init = _post_init
    logger.info("🤖 Bot handlers registered")
    return application

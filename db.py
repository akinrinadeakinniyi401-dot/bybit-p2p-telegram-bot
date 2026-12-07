"""
db.py — Persistent disk storage for the subscription bot.

All data lives under DISK_PATH (Render persistent disk mount).
Structure:
  /data/
    users/
      {user_id}.json        ← one file per user (profile + APIs + stats)
    sessions/
      {user_id}.json        ← volatile P2P session state (reset every 12h)
    upgrade_requests.json   ← pending upgrade requests
    stats.json              ← global stats

User JSON schema:
  {
    "user_id":       int,
    "username":      str,
    "display_name":  str,
    "plan":          "free" | "pro",
    "plan_expires":  null | "YYYY-MM-DD HH:MM:SS",
    "created_at":    "YYYY-MM-DD HH:MM:SS",
    "upgrade_pending": bool,
    "apis": {
      "bybit_key":    "",
      "bybit_secret": "",
      "flw_key":      "",
      "flw_secret":   "",
      "flw_hash":     "",
      "paga_principal":  "",
      "paga_credential": "",
      "paga_api_key":    ""
    },
    "stats": {
      "total_buy_orders":  0,
      "total_sell_orders": 0,
      "last_active":       ""
    }
  }
"""

import json
import os
import logging
from datetime import datetime, timedelta
from pathlib import Path
from threading import Lock

logger = logging.getLogger(__name__)

# ─────────────────────────────────────────
# Disk path — Render persistent disk mounts at /data by default
# Override with DISK_PATH env var if needed
# ─────────────────────────────────────────
DISK_PATH      = Path(os.getenv("DISK_PATH", "/data"))
USERS_DIR      = DISK_PATH / "users"
SESSION_DIR    = DISK_PATH / "sessions"
UPGRADE_REQ    = DISK_PATH / "upgrade_requests.json"
STATS_FILE     = DISK_PATH / "stats.json"
REFERRALS_FILE   = DISK_PATH / "referrals.json"
WITHDRAWALS_FILE = DISK_PATH / "withdrawals.json"

_lock = Lock()


def _init_dirs():
    for d in [USERS_DIR, SESSION_DIR]:
        d.mkdir(parents=True, exist_ok=True)
    if not UPGRADE_REQ.exists():
        _write_json(UPGRADE_REQ, {})
    if not STATS_FILE.exists():
        _write_json(STATS_FILE, {"total_users": 0})
    if not REFERRALS_FILE.exists():
        _write_json(REFERRALS_FILE, {})
    if not WITHDRAWALS_FILE.exists():
        _write_json(WITHDRAWALS_FILE, {})

def _read_json(path: Path, default=None):
    """
    Safe JSON read with corruption recovery.
    - Returns default on missing file, empty file, or corrupted JSON.
    - On corruption: logs the error and renames the bad file for inspection.
    """
    _default = default if default is not None else {}
    try:
        if not path.exists():
            return _default
        content = path.read_text(encoding="utf-8").strip()
        if not content:
            logger.warning(f"[DB] Empty file: {path} — returning default")
            return _default
        return json.loads(content)
    except json.JSONDecodeError as e:
        logger.error(f"[DB] JSON corruption in {path}: {e} — backing up and returning default")
        try:
            backup = path.with_suffix(".corrupt")
            path.rename(backup)
            logger.warning(f"[DB] Corrupt file moved to {backup}")
        except Exception:
            pass
        return _default
    except Exception as e:
        logger.error(f"[DB] Read error {path}: {e}")
        return _default

def _json_fallback(obj):
    """Safety net for json.dump: a single non-JSON value (e.g. a datetime that
    leaked into a settings dict) used to make the WHOLE write fail, silently
    discarding every other change in that save. Serialize it as text instead
    and log loudly so the leak still gets found and fixed at its source."""
    logger.warning(f"[DB] Non-JSON value of type {type(obj).__name__} coerced to string while saving — find who stored it")
    if isinstance(obj, (datetime,)):
        return obj.strftime("%Y-%m-%d %H:%M:%S")
    return str(obj)

def _write_json(path: Path, data):
    tmp = path.with_suffix(".tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False, default=_json_fallback)
        tmp.replace(path)
    except Exception as e:
        logger.error(f"[DB] Write failed {path}: {e}")
        try:
            tmp.unlink(missing_ok=True)   # don't leave a half-written temp file behind
        except Exception:
            pass

def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


# ─────────────────────────────────────────
# User CRUD
# ─────────────────────────────────────────
def _user_path(user_id: int) -> Path:
    return USERS_DIR / f"{user_id}.json"

def _default_user(user_id: int, username: str, display_name: str) -> dict:
    return {
        "user_id":          user_id,
        "username":         username or "",
        "display_name":     display_name or "",
        "plan":             "free",
        "plan_expires":     None,
        "created_at":       _now(),
        "upgrade_pending":  False,
        "apis": {
            "bybit_key":       "",
            "bybit_secret":    "",
            "flw_key":         "",
            "flw_secret":      "",
            "flw_hash":        "",
            "paga_principal":  "",
            "paga_credential": "",
            "paga_api_key":    "",
        },
        "stats": {
            "total_buy_orders":  0,
            "total_sell_orders": 0,
            "last_active":       _now(),
        },
        "referral": {
            "code":                "",     # generated lazily on first access
            "referred_by":         None,   # user_id of referrer, set once, immutable
            "balance":             0,      # NGN available balance (admin can adjust)
            "pending_commission":  0,      # informational only — live value comes from referrals.json
            "total_earned":        0,      # lifetime NGN approved into balance
            "bank": {                      # last-used withdrawal bank details, for reference only
                "account_number": "",
                "account_name":   "",
                "bank_name":      "",
            },
        }
    }

def get_user(user_id: int) -> dict | None:
    path = _user_path(user_id)
    if not path.exists():
        return None
    return _read_json(path)

def get_or_create_user(user_id: int, username: str, display_name: str) -> tuple[dict, bool]:
    """Returns (user_dict, is_new)."""
    with _lock:
        path = _user_path(user_id)
        if path.exists():
            user = _read_json(path)
            # Update username/display_name in case they changed
            user["username"]     = username or user.get("username", "")
            user["display_name"] = display_name or user.get("display_name", "")
            user["stats"]["last_active"] = _now()
            _write_json(path, user)
            return user, False
        user = _default_user(user_id, username, display_name)
        _write_json(path, user)
        logger.info(f"[DB] New user created: {user_id} @{username}")
        return user, True

def save_user(user: dict):
    with _lock:
        _write_json(_user_path(user["user_id"]), user)

def get_all_users() -> list:
    users = []
    for f in USERS_DIR.glob("*.json"):
        u = _read_json(f)
        if u:
            users.append(u)
    return users


# ─────────────────────────────────────────
# P2P Settings persistence
# Each user's P2P settings (ad_id, mode, interval, UIDs, etc.) are stored
# inside their user JSON file under the "p2p_settings" key.
# This lets settings survive bot restarts and be fully isolated per user.
# ─────────────────────────────────────────
MARKET_ROTATION_FILE = DISK_PATH / "market_rotation.json"


def load_market_rotation(pair_key: str) -> list:
    """Saved Bybit price-rotation events for one pair (see direct_market.py)."""
    with _lock:
        data = _read_json(MARKET_ROTATION_FILE, {}) or {}
    ev = data.get(pair_key) or []
    return ev if isinstance(ev, list) else []


def save_market_rotation(pair_key: str, events: list):
    with _lock:
        data = _read_json(MARKET_ROTATION_FILE, {}) or {}
        data[pair_key] = events
        _write_json(MARKET_ROTATION_FILE, data)


def save_settings(user_id: int, settings: dict):
    """Persist a user's P2P settings dict to disk."""
    with _lock:
        user = _read_json(_user_path(user_id))
        if not user:
            return
        user["p2p_settings"] = settings
        _write_json(_user_path(user_id), user)

def load_settings(user_id: int) -> dict:
    """Load a user's P2P settings from disk. Returns empty dict if none saved."""
    user = get_user(user_id)
    if not user:
        return {}
    return user.get("p2p_settings", {})


# ─────────────────────────────────────────
# Extra ad slot persistence (Ad 2 / Ad 3)
# Mirrors save_settings()/load_settings() above, which only ever covered
# the original single-ad (Ad 1) fields. Multi-ad slots had NO persistence
# at all before this — they lived only in the in-memory SessionState, so
# every redeploy silently deleted Ad 2/Ad 3's configuration outright
# (float %, interval, mode, ad_id — everything), with no way to recover
# it. Stored as a plain list of each slot's settings dict, in order,
# under "p2p_extra_slots" in the same user JSON file.
# ─────────────────────────────────────────
def save_extra_slots(user_id: int, slots_settings: list):
    """Persist Ad 2/Ad 3's settings (ad_id, mode, float_pct, interval,
    local_usdt_ref, etc.) — one dict per extra slot, in list order."""
    with _lock:
        user = _read_json(_user_path(user_id))
        if not user:
            return
        user["p2p_extra_slots"] = slots_settings
        _write_json(_user_path(user_id), user)

def load_extra_slots(user_id: int) -> list:
    """Load Ad 2/Ad 3's persisted settings. Returns [] if none saved."""
    user = get_user(user_id)
    if not user:
        return []
    return user.get("p2p_extra_slots", [])


# ─────────────────────────────────────────
# USDT AD2 / USDT AD3 — dedicated hidden slots (see _usdt_dedicated_slot in
# bot.py). Same rationale as save/load_extra_slots above: without this,
# a redeploy would silently wipe these two slots' ad_id/settings, exactly
# the bug that save_extra_slots was added to fix for the normal Ad 2/Ad 3
# slots. Stored separately from p2p_extra_slots since these are NOT part
# of the normal Ad 2/Ad 3/Add-Ad-Slot list — they're the 2nd/3rd
# participants in the USDT/USD ad_copy rank-rotation engine specifically.
# ─────────────────────────────────────────
def save_usdt_ad_slot(user_id: int, which: str, settings: dict):
    """which = '2' or '3'."""
    with _lock:
        user = _read_json(_user_path(user_id))
        if not user:
            return
        user[f"usdt_ad{which}_settings"] = settings
        _write_json(_user_path(user_id), user)

def load_usdt_ad_slot(user_id: int, which: str) -> dict:
    """which = '2' or '3'. Returns {} if none saved."""
    user = get_user(user_id)
    if not user:
        return {}
    return user.get(f"usdt_ad{which}_settings", {}) or {}


# ─────────────────────────────────────────
# API key management
# ─────────────────────────────────────────
def save_api(user_id: int, key: str, value: str):
    """Save a single API key for a user. key = 'bybit_key', 'flw_key', etc."""
    with _lock:
        user = get_user(user_id)
        if not user:
            return
        user["apis"][key] = value
        _write_json(_user_path(user_id), user)

def get_api(user_id: int, key: str) -> str:
    user = get_user(user_id)
    if not user:
        return ""
    return user.get("apis", {}).get(key, "")

def delete_all_apis(user_id: int):
    with _lock:
        user = get_user(user_id)
        if not user:
            return
        # Clear all API entries — covers both old single-key and new slot-based keys
        user["apis"] = {}
        _write_json(_user_path(user_id), user)
        logger.info(f"[DB] APIs deleted for user {user_id}")


# ─────────────────────────────────────────
# Subscription management
# ─────────────────────────────────────────
def is_pro(user_id: int) -> bool:
    user = get_user(user_id)
    if not user:
        return False
    if user.get("plan") != "pro":
        return False
    expires = user.get("plan_expires")
    if not expires:
        return True   # no expiry set = lifetime
    try:
        return datetime.strptime(expires, "%Y-%m-%d %H:%M:%S") > datetime.now()
    except Exception:
        return False

def upgrade_user(user_id: int, days: int) -> dict:
    """Set user to pro plan for `days` days. Returns updated user."""
    with _lock:
        user = get_user(user_id)
        if not user:
            return {}
        now    = datetime.now()
        # Extend from current expiry if still active
        current_exp = user.get("plan_expires")
        if current_exp:
            try:
                base = datetime.strptime(current_exp, "%Y-%m-%d %H:%M:%S")
                if base > now:
                    expires = base + timedelta(days=days)
                else:
                    expires = now + timedelta(days=days)
            except Exception:
                expires = now + timedelta(days=days)
        else:
            expires = now + timedelta(days=days)
        user["plan"]             = "pro"
        user["plan_expires"]     = expires.strftime("%Y-%m-%d %H:%M:%S")
        user["upgrade_pending"]  = False
        user["ever_pro"]         = True
        user["nudge_count"]      = 0          # renewed — restart the reminder cycle
        user["last_upgrade_nudge"] = None
        _write_json(_user_path(user_id), user)
        logger.info(f"[DB] Upgraded user {user_id} → pro until {user['plan_expires']}")
        return user

def downgrade_user(user_id: int) -> dict:
    with _lock:
        user = get_user(user_id)
        if not user:
            return {}
        if user.get("plan") == "pro":
            user["ever_pro"]       = True
            user["pro_expired_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        user["plan"]         = "free"
        user["plan_expires"] = None
        _write_json(_user_path(user_id), user)
        logger.info(f"[DB] Downgraded user {user_id} → free")
        return user

def get_plan_expiry_str(user_id: int) -> str:
    user = get_user(user_id)
    if not user or user.get("plan") != "pro":
        return "Free plan"
    exp = user.get("plan_expires")
    if not exp:
        return "Pro (lifetime)"
    try:
        dt   = datetime.strptime(exp, "%Y-%m-%d %H:%M:%S")
        days = (dt - datetime.now()).days
        return f"Pro — expires {exp} ({days}d left)"
    except Exception:
        return f"Pro — expires {exp}"

def check_and_auto_downgrade(user_id: int) -> bool:
    """Returns True if user was auto-downgraded (plan expired)."""
    user = get_user(user_id)
    if not user or user.get("plan") != "pro":
        return False
    exp = user.get("plan_expires")
    if not exp:
        return False
    try:
        if datetime.strptime(exp, "%Y-%m-%d %H:%M:%S") <= datetime.now():
            downgrade_user(user_id)
            logger.info(f"[DB] Auto-downgraded expired user {user_id}")
            return True
    except Exception:
        pass
    return False


# ─────────────────────────────────────────
# Permanent IP approval
# ─────────────────────────────────────────
# Tracks per-user, admin-gated approval to route that user's Bybit traffic
# through the fixed-IP relay instead of Render's shared, rotating IP (see
# bybit.py's _resolve_proxies — this is a strict per-user opt-in, never a
# blanket default). Deliberately tied to the user's Pro plan expiry AT THE
# MOMENT OF APPROVAL, never re-synced afterward — so a user who let their
# plan lapse and quietly stopped paying can't keep working through it
# indefinitely just because they whitelisted it on Bybit once. If they
# later renew without requesting fresh approval, access stays expired.
def request_permanent_ip(user_id: int) -> dict:
    """Mark a pending Permanent IP request. Safe to call again while
    already pending/expired/rejected — just resets to pending."""
    with _lock:
        user = get_user(user_id)
        if not user:
            return {}
        user["permanent_ip_status"]       = "pending"
        user["permanent_ip_requested_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _write_json(_user_path(user_id), user)
        logger.info(f"[DB] Permanent IP requested by user {user_id}")
        return user

def approve_permanent_ip(user_id: int) -> dict | None:
    """Approve a pending Permanent IP request. Expiry is set to EXACTLY
    match this user's CURRENT plan_expires — None (no expiry) if they're
    on a lifetime Pro plan, matching it exactly either way. Returns None
    and changes nothing if the user isn't currently an active Pro — there
    is no valid plan expiry to peg this to."""
    with _lock:
        user = get_user(user_id)
        if not user or not is_pro(user_id):
            return None
        user["permanent_ip_status"]  = "approved"
        user["permanent_ip_expires"] = user.get("plan_expires")
        _write_json(_user_path(user_id), user)
        logger.info(
            f"[DB] Permanent IP approved for user {user_id}, "
            f"expires {user['permanent_ip_expires'] or 'lifetime (matches Pro plan)'}"
        )
        return user

def reject_permanent_ip(user_id: int) -> dict:
    with _lock:
        user = get_user(user_id)
        if not user:
            return {}
        user["permanent_ip_status"]  = "rejected"
        user["permanent_ip_expires"] = None
        _write_json(_user_path(user_id), user)
        logger.info(f"[DB] Permanent IP request rejected for user {user_id}")
        return user

def permanent_ip_status(user_id: int) -> dict:
    """Returns {"status": "none"|"pending"|"approved"|"rejected"|"expired",
    "expires": str|None}. "expired" is computed live here — approved but
    past its own expiry — WITHOUT touching the user's actual Pro plan
    status, since this is a separate, narrower access flag layered on
    top of it, not the plan itself."""
    user = get_user(user_id)
    if not user:
        return {"status": "none", "expires": None}
    status  = user.get("permanent_ip_status", "none")
    expires = user.get("permanent_ip_expires")
    if status == "approved" and expires:
        try:
            if datetime.strptime(expires, "%Y-%m-%d %H:%M:%S") <= datetime.now():
                return {"status": "expired", "expires": expires}
        except Exception:
            pass
    return {"status": status, "expires": expires}

def is_permanent_ip_active(user_id: int) -> bool:
    """True only while approved AND (lifetime or not yet expired)."""
    return permanent_ip_status(user_id)["status"] == "approved"


# ─────────────────────────────────────────
# Auto Resume Agent approval
# ─────────────────────────────────────────
# Same admin-gated, per-user opt-in pattern as Permanent IP above, and for
# the same reason: this is a real access grant (it lets the bot start
# trading engines on a user's behalf without them tapping anything), not
# something to hand out by default. Tied to the user's Pro plan expiry AT
# THE MOMENT OF APPROVAL, never re-synced afterward — same rationale as
# Permanent IP: a user whose plan later lapses can't keep benefiting from
# an approval granted while they were still paying.
#
# Deliberately a TWO-LAYER design:
#   1. "approval" (this section) — admin-gated, expires with Pro plan.
#      Just makes the feature available at all.
#   2. "enabled" (see set/get_auto_resume_agent_enabled below) — the
#      user's OWN on/off switch once approved. Approval alone does
#      nothing; the user still has to turn it on, and can turn it back
#      off any time without losing the underlying approval.
def request_auto_resume_agent(user_id: int) -> dict:
    """Mark a pending Auto Resume Agent request. Safe to call again while
    already pending/expired/rejected — just resets to pending."""
    with _lock:
        user = get_user(user_id)
        if not user:
            return {}
        user["auto_resume_status"]       = "pending"
        user["auto_resume_requested_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _write_json(_user_path(user_id), user)
        logger.info(f"[DB] Auto Resume Agent requested by user {user_id}")
        return user

def approve_auto_resume_agent(user_id: int) -> dict | None:
    """Approve a pending Auto Resume Agent request. Expiry pegged to this
    user's CURRENT plan_expires exactly like Permanent IP. Returns None
    and changes nothing if the user isn't currently an active Pro."""
    with _lock:
        user = get_user(user_id)
        if not user or not is_pro(user_id):
            return None
        user["auto_resume_status"]  = "approved"
        user["auto_resume_expires"] = user.get("plan_expires")
        _write_json(_user_path(user_id), user)
        logger.info(
            f"[DB] Auto Resume Agent approved for user {user_id}, "
            f"expires {user['auto_resume_expires'] or 'lifetime (matches Pro plan)'}"
        )
        return user

def reject_auto_resume_agent(user_id: int) -> dict:
    with _lock:
        user = get_user(user_id)
        if not user:
            return {}
        user["auto_resume_status"]  = "rejected"
        user["auto_resume_expires"] = None
        _write_json(_user_path(user_id), user)
        logger.info(f"[DB] Auto Resume Agent request rejected for user {user_id}")
        return user

def auto_resume_agent_status(user_id: int) -> dict:
    """Returns {"status": "none"|"pending"|"approved"|"rejected"|"expired",
    "expires": str|None} — "expired" computed live, same as permanent_ip_status."""
    user = get_user(user_id)
    if not user:
        return {"status": "none", "expires": None}
    status  = user.get("auto_resume_status", "none")
    expires = user.get("auto_resume_expires")
    if status == "approved" and expires:
        try:
            if datetime.strptime(expires, "%Y-%m-%d %H:%M:%S") <= datetime.now():
                return {"status": "expired", "expires": expires}
        except Exception:
            pass
    return {"status": status, "expires": expires}

def is_auto_resume_agent_active(user_id: int) -> bool:
    """True only while approved AND (lifetime or not yet expired) —
    mirrors is_permanent_ip_active. Doesn't check the user's own on/off
    toggle — see get_auto_resume_agent_enabled for that."""
    return auto_resume_agent_status(user_id)["status"] == "approved"

def set_auto_resume_agent_enabled(user_id: int, enabled: bool) -> dict:
    """The user's own on/off switch, independent of admin approval.
    No-op (returns {}) if the user isn't currently approved — the menu
    should never expose this toggle to a user who isn't, but this is a
    defense-in-depth check at the data layer too."""
    with _lock:
        user = get_user(user_id)
        if not user or not is_auto_resume_agent_active(user_id):
            return {}
        user["auto_resume_enabled"] = bool(enabled)
        _write_json(_user_path(user_id), user)
        logger.info(f"[DB] Auto Resume Agent {'enabled' if enabled else 'disabled'} by user {user_id}")
        return user

def get_auto_resume_agent_enabled(user_id: int) -> bool:
    # is_pro() is re-checked here (not just the approval's own expiry)
    # because the Auto Resume Agent runs with NO user interaction — if it
    # only trusted the approval record, an expired user's engines would
    # keep being resurrected every 2 hours forever. See also
    # _plan_expiry_watchdog_loop in bot.py, which actively tears engines
    # down the moment a plan lapses.
    if not is_pro(user_id):
        return False
    user = get_user(user_id)
    if not user:
        return False
    return bool(user.get("auto_resume_enabled", False)) and is_auto_resume_agent_active(user_id)


# ─────────────────────────────────────────
# Upgrade reminders for lapsed Pro users
# ─────────────────────────────────────────
# Who gets them: users who are NOT on an active Pro plan but used to be —
# flagged ever_pro / pro_expired_at, still marked "pro" with a past expiry, or
# (for accounts downgraded before those flags existed) who had saved an ad
# setup. Never-engaged free users and active Pro users are skipped.
# Cadence: once a day for the first 7 reminders, then once a week.
def _had_setup(user: dict) -> bool:
    ps = user.get("p2p_settings") or {}
    return bool(ps.get("ad_id") or ps.get("ad_id_1") or user.get("p2p_extra_slots"))

def get_upgrade_nudge_targets(admin_ids=()) -> list:
    """[(user_id, first_name)] who are due a reminder right now."""
    now = datetime.now()
    out = []
    for u in get_all_users():
        uid = u.get("user_id")
        if not uid or uid in admin_ids or u.get("nudge_blocked"):
            continue
        if is_pro(uid):
            continue
        if not (u.get("ever_pro") or u.get("pro_expired_at") or u.get("plan") == "pro" or _had_setup(u)):
            continue
        count = int(u.get("nudge_count") or 0)
        gap_h = 24 if count < 7 else 24 * 7
        last = _parse_ts(u.get("last_upgrade_nudge") or "")
        if last and (now - last) < timedelta(hours=gap_h - 1):
            continue
        name = (u.get("display_name") or "").strip().split(" ")[0] or (u.get("username") or "").strip() or "there"
        out.append((uid, name, count))
    return out

def mark_upgrade_nudged(user_id: int, blocked: bool = False):
    with _lock:
        user = get_user(user_id)
        if not user:
            return
        if blocked:
            user["nudge_blocked"] = True
        else:
            user["nudge_count"]        = int(user.get("nudge_count") or 0) + 1
            user["last_upgrade_nudge"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _write_json(_user_path(user_id), user)

def ad456_warn_due(user_id: int) -> bool:
    """True once, when the trial has <=1h left and the warning wasn't sent yet."""
    with _lock:
        user = get_user(user_id)
        if not user:
            return False
        st = ad456_status(user_id)
        if st["state"] != "trial":
            return False
        ends = _parse_ts(st["trial_ends"])
        if not ends or (ends - datetime.now()) > timedelta(hours=1):
            return False
        if user.get("ad456_warned_for") == user.get("ad456_trial_started"):
            return False
        user["ad456_warned_for"] = user.get("ad456_trial_started")
        _write_json(_user_path(user_id), user)
        return True


# ─────────────────────────────────────────
# Ad 4 / Ad 5 / Ad 6 access (Pro only: 1-day trial, then admin approval)
# ─────────────────────────────────────────
# One access record covers all three extra ads. Lifecycle:
#   free plan            → locked
#   Pro, never used      → "available" (trial begins on the first start)
#   trial running        → "trial" (24h from the first start)
#   trial over           → "trial_expired" → user may request access
#   admin approved       → "approved" until THIS Pro plan's expiry (pegged
#                          at approval time, like Auto Resume / Permanent IP)
AD456_TRIAL_HOURS = 24

def _parse_ts(v):
    try:
        return datetime.strptime(v, "%Y-%m-%d %H:%M:%S")
    except Exception:
        return None

def ad456_status(user_id: int) -> dict:
    """{"state": locked|available|trial|trial_expired|pending|rejected|approved,
        "trial_ends": str|None, "expires": str|None}"""
    user = get_user(user_id)
    if not user or not is_pro(user_id):
        return {"state": "locked", "trial_ends": None, "expires": None}
    now = datetime.now()
    req = user.get("ad456_request_status", "none")
    exp = user.get("ad456_expires")
    if req == "approved":
        exp_dt = _parse_ts(exp) if exp else None
        if exp is None or (exp_dt and exp_dt > now):
            return {"state": "approved", "trial_ends": None, "expires": exp}
    started = _parse_ts(user.get("ad456_trial_started") or "")
    ends = None
    if started:
        ends_dt = started + timedelta(hours=AD456_TRIAL_HOURS)
        ends = ends_dt.strftime("%Y-%m-%d %H:%M:%S")
        if now < ends_dt:
            return {"state": "trial", "trial_ends": ends, "expires": None}
        if req == "pending":
            return {"state": "pending", "trial_ends": ends, "expires": None}
        if req == "rejected":
            return {"state": "rejected", "trial_ends": ends, "expires": None}
        return {"state": "trial_expired", "trial_ends": ends, "expires": None}
    return {"state": "available", "trial_ends": None, "expires": None}

def ad456_has_access(user_id: int) -> bool:
    """True while the trial is running or admin approval is active
    (or the user has not started their trial yet — see ad456_status)."""
    return ad456_status(user_id)["state"] in ("available", "trial", "approved")

def start_ad456_trial(user_id: int) -> bool:
    """Begin the 1-day trial. Returns True only the first time."""
    with _lock:
        user = get_user(user_id)
        if not user or not is_pro(user_id) or user.get("ad456_trial_started"):
            return False
        user["ad456_trial_started"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _write_json(_user_path(user_id), user)
        logger.info(f"[DB] Ad 4-6 trial started for user {user_id}")
        return True

def request_ad456_access(user_id: int) -> bool:
    with _lock:
        user = get_user(user_id)
        if not user:
            return False
        user["ad456_request_status"] = "pending"
        user["ad456_requested_at"]   = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _write_json(_user_path(user_id), user)
        return True

def approve_ad456_access(user_id: int):
    """Approve; expiry = this user's current plan_expires. None if not Pro."""
    with _lock:
        user = get_user(user_id)
        if not user or not is_pro(user_id):
            return None
        user["ad456_request_status"] = "approved"
        user["ad456_expires"]        = user.get("plan_expires")
        _write_json(_user_path(user_id), user)
        logger.info(f"[DB] Ad 4-6 access approved for user {user_id}, expires {user['ad456_expires'] or 'lifetime'}")
        return user

def reject_ad456_access(user_id: int) -> dict:
    with _lock:
        user = get_user(user_id)
        if not user:
            return {}
        user["ad456_request_status"] = "rejected"
        user["ad456_expires"]        = None
        _write_json(_user_path(user_id), user)
        return user


# ─────────────────────────────────────────
# Auto Resume Agent — engine snapshot
# ─────────────────────────────────────────
# What the user had actively running, captured continuously so it
# survives BOTH the 2-hour scheduled session reset AND a full process
# redeploy (which wipes the in-memory session dict entirely). See
# SessionState.snapshot_active_engines() in user_session.py for the exact
# shape, and _resume_user_engines() in bot.py for how it's replayed.
def save_resume_snapshot(user_id: int, snapshot: dict):
    with _lock:
        user = _read_json(_user_path(user_id))
        if not user:
            return
        user["auto_resume_snapshot"] = snapshot
        _write_json(_user_path(user_id), user)

def get_resume_snapshot(user_id: int) -> dict:
    user = get_user(user_id)
    if not user:
        return {}
    return user.get("auto_resume_snapshot", {}) or {}


# ─────────────────────────────────────────
# Upgrade requests
# ─────────────────────────────────────────
def request_upgrade(user_id: int, username: str, display_name: str, contact: str = ""):
    with _lock:
        reqs = _read_json(UPGRADE_REQ, {})
        reqs[str(user_id)] = {
            "user_id":      user_id,
            "username":     username,
            "display_name": display_name,
            "contact":      contact,   # Telegram username or WhatsApp number the admin can reach them on
            "requested_at": _now(),
        }
        _write_json(UPGRADE_REQ, reqs)
        # Mark on user profile — use _write_json directly (we already hold _lock,
        # calling save_user() would try to re-acquire it and deadlock)
        user = _read_json(_user_path(user_id))
        if user:
            user["upgrade_pending"] = True
            _write_json(_user_path(user_id), user)
        logger.info(f"[DB] Upgrade request saved for user {user_id}")

def get_pending_requests() -> list:
    reqs = _read_json(UPGRADE_REQ, {})
    return list(reqs.values())

def remove_upgrade_request(user_id: int):
    with _lock:
        reqs = _read_json(UPGRADE_REQ, {})
        reqs.pop(str(user_id), None)
        _write_json(UPGRADE_REQ, reqs)


# ─────────────────────────────────────────
# Stats
# ─────────────────────────────────────────
def increment_stat(user_id: int, stat: str, amount: int = 1):
    """stat = 'total_buy_orders' | 'total_sell_orders'"""
    with _lock:
        user = get_user(user_id)
        if not user:
            return
        user["stats"][stat] = user["stats"].get(stat, 0) + amount
        user["stats"]["last_active"] = _now()
        _write_json(_user_path(user_id), user)


def count_order_once(user_id: int, stat: str, order_id) -> bool:
    """Increment a lifetime order counter ONCE per order id.
    Remembers the last 300 counted ids per stat so a restart / re-poll of the
    same order can never be counted twice. Returns True if it was counted."""
    with _lock:
        user = get_user(user_id)
        if not user:
            return False
        st = user.setdefault("stats", {})
        key = "_counted_" + stat
        seen = st.get(key) or []
        oid = str(order_id)
        if oid in seen:
            return False
        seen.append(oid)
        st[key] = seen[-300:]
        st[stat] = int(st.get(stat, 0) or 0) + 1
        st["last_active"] = _now()
        _write_json(_user_path(user_id), user)
        return True


def update_user_stats(user_id: int, **kwargs):
    """
    Update one or more stats fields for a user.
    Accepts any keyword argument that maps to a field in user['stats'].
    Common usage:
        update_user_stats(uid, last_active="2025-01-01 12:00:00")
        update_user_stats(uid, total_buy_orders=5)
    Always safe to call — silently returns if user not found.
    """
    with _lock:
        user = get_user(user_id)
        if not user:
            return
        if "stats" not in user or not isinstance(user["stats"], dict):
            user["stats"] = {
                "total_buy_orders":  0,
                "total_sell_orders": 0,
                "last_active":       "",
            }
        for key, value in kwargs.items():
            user["stats"][key] = value
        _write_json(_user_path(user_id), user)


# ─────────────────────────────────────────
# Session state (volatile P2P data — reset every 12h)
# ─────────────────────────────────────────
def _session_path(user_id: int) -> Path:
    return SESSION_DIR / f"{user_id}.json"

def load_session(user_id: int) -> dict:
    path = _session_path(user_id)
    if not path.exists():
        return {}
    data = _read_json(path, {})
    # Check if session is older than 12 hours — auto-reset
    ts = data.get("_saved_at", "")
    if ts:
        try:
            age = (datetime.now() - datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")).total_seconds()
            if age > 12 * 3600:
                logger.info(f"[DB] Session for {user_id} is {age/3600:.1f}h old — auto-resetting")
                clear_session(user_id)
                return {}
        except Exception:
            pass
    return data

def save_session(user_id: int, data: dict):
    data["_saved_at"] = _now()
    with _lock:
        _write_json(_session_path(user_id), data)

def clear_session(user_id: int):
    path = _session_path(user_id)
    try:
        if path.exists():
            path.unlink()
    except Exception as e:
        logger.error(f"[DB] clear_session {user_id}: {e}")

def clear_all_old_sessions():
    """Call periodically — clears sessions older than 12 hours."""
    count = 0
    for f in SESSION_DIR.glob("*.json"):
        data = _read_json(f, {})
        ts   = data.get("_saved_at", "")
        if ts:
            try:
                age = (datetime.now() - datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")).total_seconds()
                if age > 12 * 3600:
                    f.unlink()
                    count += 1
            except Exception:
                pass
    if count:
        logger.info(f"[DB] Cleared {count} stale sessions")
    return count


# ─────────────────────────────────────────
# Referral system
# ─────────────────────────────────────────
# Every user gets a referral code that's a deterministic, reversible
# encoding of their own Telegram user_id — so there's no separate code
# index to keep in sync, and codes can never collide.
#
# referrals.json holds one record per REFERRED user (keyed by their
# user_id), tracking who referred them and the state of their reward:
#   "none"     → joined via link, not upgraded to Pro yet — no reward owed
#   "pending"  → upgraded to Pro — commission owed, admin hasn't approved yet
#   "approved" → admin approved — amount has been moved into referrer's balance
# ─────────────────────────────────────────
_B36_ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"

def _b36_encode(n: int) -> str:
    if n == 0:
        return "0"
    n = abs(n)
    digits = []
    while n:
        n, r = divmod(n, 36)
        digits.append(_B36_ALPHABET[r])
    return "".join(reversed(digits))

def _b36_decode(s: str):
    try:
        return int(s, 36)
    except Exception:
        return None

def _ensure_referral_block(user: dict):
    """Backfill the 'referral' block on user dicts created before this feature existed."""
    ref = user.get("referral")
    if not isinstance(ref, dict):
        user["referral"] = {
            "code": "", "referred_by": None,
            "balance": 0, "pending_commission": 0, "total_earned": 0,
            "bank": {"account_number": "", "account_name": "", "bank_name": ""},
        }
    else:
        ref.setdefault("code", "")
        ref.setdefault("referred_by", None)
        ref.setdefault("balance", 0)
        ref.setdefault("pending_commission", 0)
        ref.setdefault("total_earned", 0)
        ref.setdefault("bank", {"account_number": "", "account_name": "", "bank_name": ""})

def get_or_create_referral_code(user_id: int) -> str:
    """Return this user's referral code, generating it on first call."""
    with _lock:
        user = _read_json(_user_path(user_id))
        if not user:
            return ""
        _ensure_referral_block(user)
        code = user["referral"]["code"]
        if not code:
            code = "R" + _b36_encode(user_id)
            user["referral"]["code"] = code
            _write_json(_user_path(user_id), user)
        return code

def resolve_referral_code(code: str):
    """Decode a referral code back into a user_id. Returns None if invalid
    or the encoded user doesn't actually exist in the DB."""
    if not code or not code.upper().startswith("R"):
        return None
    uid = _b36_decode(code[1:].upper())
    if uid is None or not _user_path(uid).exists():
        return None
    return uid

def _read_referrals() -> dict:
    return _read_json(REFERRALS_FILE, {})

def _write_referrals(data: dict):
    _write_json(REFERRALS_FILE, data)

def record_referral_join(new_user_id: int, referrer_id: int, username: str, display_name: str) -> bool:
    """
    Link a brand-new user to whoever referred them. Anti-cheat rules:
      - Only fires for accounts that don't already have a referrer (immutable, one-time).
      - Self-referral (referrer_id == new_user_id) is rejected.
      - The referrer must be a real, existing user.
    Returns True if the link was recorded.
    """
    if not referrer_id or referrer_id == new_user_id:
        return False
    with _lock:
        user = _read_json(_user_path(new_user_id))
        if not user:
            return False
        _ensure_referral_block(user)
        if user["referral"]["referred_by"]:
            return False
        if not _user_path(referrer_id).exists():
            return False

        user["referral"]["referred_by"] = referrer_id
        _write_json(_user_path(new_user_id), user)

        refs = _read_referrals()
        refs[str(new_user_id)] = {
            "referred_user_id":      new_user_id,
            "referrer_id":           referrer_id,
            "referred_username":     username or "",
            "referred_display_name": display_name or "",
            "joined_at":             _now(),
            "reward_status":         "none",
            "reward_amount":         0,
            "approved_at":           None,
        }
        _write_referrals(refs)
        logger.info(f"[Referral] user {new_user_id} joined via referrer {referrer_id}")
        return True

def get_referrer(user_id: int):
    user = get_user(user_id)
    if not user:
        return None
    _ensure_referral_block(user)
    return user["referral"]["referred_by"]

def get_referral_record(referred_user_id: int):
    return _read_referrals().get(str(referred_user_id))

def get_referrals_for(referrer_id: int) -> list:
    """All referral records where this user is the referrer, newest first."""
    refs = _read_referrals()
    rows = [r for r in refs.values() if r.get("referrer_id") == referrer_id]
    rows.sort(key=lambda r: r.get("joined_at", ""), reverse=True)
    return rows

def get_pending_referrals_for_referrer(referrer_id: int) -> list:
    """Pending (uncommissioned) referrals where this user is the REFERRER —
    used so /awardref can accept the referrer's own ID, not just the
    referred user's ID, and still find the right record(s) to approve."""
    refs = _read_referrals()
    rows = [
        {**r, "referred_user_id": r.get("referred_user_id") or int(k)}
        for k, r in refs.items()
        if r.get("referrer_id") == referrer_id and r.get("reward_status") == "pending"
    ]
    rows.sort(key=lambda r: r.get("joined_at", ""))
    return rows

def mark_reward_pending(referred_user_id: int, reward_amount: int):
    """
    Call right after a referred user's FIRST Pro upgrade is approved.
    Flips 'none' -> 'pending' exactly once — later renewal upgrades for the
    same user do not re-trigger a reward. Returns the updated record, or
    None if there's no referral for this user or it was already handled.
    """
    with _lock:
        refs = _read_referrals()
        rec  = refs.get(str(referred_user_id))
        if not rec or rec.get("reward_status") != "none":
            return None
        rec["reward_status"] = "pending"
        rec["reward_amount"] = reward_amount
        refs[str(referred_user_id)] = rec
        _write_referrals(refs)
        logger.info(f"[Referral] reward pending: referrer={rec['referrer_id']} referred={referred_user_id} amount={reward_amount}")
        return rec

def approve_referral_reward(referred_user_id: int) -> dict:
    """
    Admin approves the commission for a referral: moves reward_amount from
    'pending' into the referrer's available balance (idempotent — can't be
    approved twice). Returns {"ok", "reason", "referrer_id", "amount"}.
    """
    with _lock:
        refs = _read_referrals()
        rec  = refs.get(str(referred_user_id))
        if not rec:
            return {"ok": False, "reason": "no_referral", "referrer_id": None, "amount": 0}
        if rec.get("reward_status") == "approved":
            return {"ok": False, "reason": "already_approved", "referrer_id": rec["referrer_id"], "amount": rec.get("reward_amount", 0)}
        if rec.get("reward_status") != "pending":
            return {"ok": False, "reason": "not_pending", "referrer_id": rec["referrer_id"], "amount": 0}

        referrer_id = rec["referrer_id"]
        amount      = rec.get("reward_amount", 0)
        referrer    = _read_json(_user_path(referrer_id))
        if not referrer:
            return {"ok": False, "reason": "referrer_missing", "referrer_id": referrer_id, "amount": amount}

        _ensure_referral_block(referrer)
        referrer["referral"]["balance"]      += amount
        referrer["referral"]["total_earned"] += amount
        _write_json(_user_path(referrer_id), referrer)

        rec["reward_status"] = "approved"
        rec["approved_at"]   = _now()
        refs[str(referred_user_id)] = rec
        _write_referrals(refs)

        logger.info(f"[Referral] approved ₦{amount} to referrer {referrer_id} (referred {referred_user_id})")
        return {"ok": True, "reason": "", "referrer_id": referrer_id, "amount": amount}

def get_referral_balance(user_id: int) -> dict:
    user = get_user(user_id)
    if not user:
        return {"balance": 0, "total_earned": 0}
    _ensure_referral_block(user)
    return {
        "balance":      user["referral"]["balance"],
        "total_earned": user["referral"]["total_earned"],
    }

def adjust_balance(user_id: int, delta: int):
    """
    Admin manually adds (positive delta) or deducts (negative delta) NGN
    from a user's referral balance — used after an off-bot bank payout, or
    to correct mistakes. Floored at 0. Returns the updated referral block,
    or None if the user doesn't exist.

    A positive delta also adds to total_earned (lifetime) — from the
    user's point of view, money the admin credits to their balance is
    "earned" regardless of whether it came through /awardref or a manual
    top-up, so both paths keep that figure consistent. Deductions (e.g.
    correcting a mistake) do NOT reduce total_earned — it's a lifetime
    total, not a running balance.
    """
    with _lock:
        user = _read_json(_user_path(user_id))
        if not user:
            return None
        _ensure_referral_block(user)
        user["referral"]["balance"] = max(0, user["referral"]["balance"] + delta)
        if delta > 0:
            user["referral"]["total_earned"] += delta
        _write_json(_user_path(user_id), user)
        logger.info(f"[Referral] balance for {user_id} adjusted by {delta:+d} -> ₦{user['referral']['balance']}")
        return user["referral"]

def get_referral_leaderboard(limit: int = 10) -> list:
    """Top referrers by total lifetime earnings, for admin analytics."""
    rows = []
    for u in get_all_users():
        _ensure_referral_block(u)
        count = len(get_referrals_for(u["user_id"]))
        if count == 0 and not u["referral"]["total_earned"]:
            continue
        rows.append({
            "user_id":      u["user_id"],
            "username":     u.get("username", ""),
            "referrals":    count,
            "balance":      u["referral"]["balance"],
            "total_earned": u["referral"]["total_earned"],
        })
    rows.sort(key=lambda r: r["total_earned"], reverse=True)
    return rows[:limit]

def get_referral_summary() -> dict:
    """Global referral stats for the admin /referrals overview."""
    refs = _read_referrals()
    pending  = [r for r in refs.values() if r.get("reward_status") == "pending"]
    approved = [r for r in refs.values() if r.get("reward_status") == "approved"]
    total_balance_owed = sum(u.get("referral", {}).get("balance", 0) for u in get_all_users())
    return {
        "total_referred":      len(refs),
        "pending_count":       len(pending),
        "pending_amount":      sum(r.get("reward_amount", 0) for r in pending),
        "approved_count":      len(approved),
        "approved_amount":     sum(r.get("reward_amount", 0) for r in approved),
        "outstanding_balance": total_balance_owed,
    }


# ─────────────────────────────────────────
# Withdrawals
# ─────────────────────────────────────────
# One record per withdrawal request, keyed by a short withdrawal_id (W000001,
# W000002, ...). Status lifecycle:
#   "pending"   → submitted, amount already deducted from the user's balance
#   "completed" → admin approved — balance stays deducted, nothing more happens
#   "rejected"  → admin rejected — amount is refunded back to the user's balance
def set_bank_details(user_id: int, account_number: str, account_name: str, bank_name: str):
    """Save the user's most recently used withdrawal bank details (for reference/history)."""
    with _lock:
        user = _read_json(_user_path(user_id))
        if not user:
            return False
        _ensure_referral_block(user)
        user["referral"]["bank"] = {
            "account_number": account_number.strip(),
            "account_name":   account_name.strip(),
            "bank_name":      bank_name.strip(),
        }
        _write_json(_user_path(user_id), user)
        return True

def get_bank_details(user_id: int) -> dict:
    user = get_user(user_id)
    if not user:
        return {"account_number": "", "account_name": "", "bank_name": ""}
    _ensure_referral_block(user)
    return user["referral"]["bank"]

def _read_withdrawals() -> dict:
    return _read_json(WITHDRAWALS_FILE, {})

def _write_withdrawals(data: dict):
    _write_json(WITHDRAWALS_FILE, data)

def _next_withdrawal_id(existing: dict) -> str:
    n = len(existing) + 1
    wid = f"W{n:06d}"
    while wid in existing:   # extremely unlikely, but guard against gaps/races
        n += 1
        wid = f"W{n:06d}"
    return wid

def create_withdrawal_request(user_id: int, amount: int, bank: dict, min_amount: int) -> dict:
    """
    Validate and submit a withdrawal request. On success, the amount is
    deducted from the user's available balance IMMEDIATELY (status starts
    as "pending") — it's only refunded if the admin later rejects it.
    Returns:
        {"ok": True,  "withdrawal_id": str, "new_balance": int}
        {"ok": False, "reason": "below_minimum" | "insufficient", "balance": int}
        {"ok": False, "reason": "user_missing"}
    """
    with _lock:
        user = _read_json(_user_path(user_id))
        if not user:
            return {"ok": False, "reason": "user_missing", "balance": 0}
        _ensure_referral_block(user)
        balance = user["referral"]["balance"]

        if amount < min_amount:
            return {"ok": False, "reason": "below_minimum", "balance": balance}
        if amount > balance:
            return {"ok": False, "reason": "insufficient", "balance": balance}

        user["referral"]["balance"] = balance - amount
        user["referral"]["bank"] = {
            "account_number": bank.get("account_number", "").strip(),
            "account_name":   bank.get("account_name", "").strip(),
            "bank_name":      bank.get("bank_name", "").strip(),
        }
        _write_json(_user_path(user_id), user)

        withdrawals = _read_withdrawals()
        wid = _next_withdrawal_id(withdrawals)
        withdrawals[wid] = {
            "withdrawal_id":  wid,
            "user_id":        user_id,
            "username":       user.get("username", ""),
            "display_name":   user.get("display_name", ""),
            "amount":         amount,
            "bank":           user["referral"]["bank"],
            "status":         "pending",
            "requested_at":   _now(),
            "resolved_at":    None,
            "reject_reason":  "",
        }
        _write_withdrawals(withdrawals)
        logger.info(f"[Withdraw] {wid}: user {user_id} requested ₦{amount} — balance now ₦{user['referral']['balance']}")
        return {"ok": True, "withdrawal_id": wid, "new_balance": user["referral"]["balance"]}

def get_withdrawal(withdrawal_id: str):
    return _read_withdrawals().get(withdrawal_id)

def get_withdrawals_for(user_id: int) -> list:
    """This user's full withdrawal history, most recent first."""
    rows = [w for w in _read_withdrawals().values() if w.get("user_id") == user_id]
    rows.sort(key=lambda w: w.get("requested_at", ""), reverse=True)
    return rows

def get_pending_withdrawals() -> list:
    """All withdrawals awaiting admin action, oldest first (fair queue order)."""
    rows = [w for w in _read_withdrawals().values() if w.get("status") == "pending"]
    rows.sort(key=lambda w: w.get("requested_at", ""))
    return rows

def approve_withdrawal(withdrawal_id: str) -> dict:
    """Mark a pending withdrawal completed. Balance was already deducted at
    request time, so nothing more moves — this just confirms it was paid."""
    with _lock:
        withdrawals = _read_withdrawals()
        w = withdrawals.get(withdrawal_id)
        if not w:
            return {"ok": False, "reason": "not_found"}
        if w.get("status") != "pending":
            return {"ok": False, "reason": "not_pending", "status": w.get("status")}
        w["status"]      = "completed"
        w["resolved_at"] = _now()
        withdrawals[withdrawal_id] = w
        _write_withdrawals(withdrawals)
        logger.info(f"[Withdraw] {withdrawal_id} approved/completed")
        return {"ok": True, "withdrawal": w}

def reject_withdrawal(withdrawal_id: str, reason: str = "") -> dict:
    """Reject a pending withdrawal and refund the amount back to the user's balance."""
    with _lock:
        withdrawals = _read_withdrawals()
        w = withdrawals.get(withdrawal_id)
        if not w:
            return {"ok": False, "reason": "not_found"}
        if w.get("status") != "pending":
            return {"ok": False, "reason": "not_pending", "status": w.get("status")}

        user = _read_json(_user_path(w["user_id"]))
        if user:
            _ensure_referral_block(user)
            user["referral"]["balance"] += w.get("amount", 0)
            _write_json(_user_path(w["user_id"]), user)

        w["status"]         = "rejected"
        w["resolved_at"]    = _now()
        w["reject_reason"]  = reason
        withdrawals[withdrawal_id] = w
        _write_withdrawals(withdrawals)
        logger.info(f"[Withdraw] {withdrawal_id} rejected — ₦{w.get('amount',0)} refunded to user {w['user_id']}")
        return {"ok": True, "withdrawal": w}


# ─────────────────────────────────────────
# Export for admin
# ─────────────────────────────────────────
def export_users_to_excel() -> bytes:
    """Return Excel file bytes with user stats table."""
    try:
        import io
        import openpyxl
        from openpyxl.styles import Font, PatternFill, Alignment

        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "Users"

        headers = [
            "User ID", "Username", "Display Name", "Plan",
            "Plan Expires", "Upgrade Pending", "Created At",
            "Total Buy Orders", "Total Sell Orders", "Last Active",
            "Referred By", "Total Referrals", "Referral Balance (NGN)", "Referral Total Earned (NGN)"
        ]
        header_fill = PatternFill("solid", fgColor="1E3A5F")
        header_font = Font(color="FFFFFF", bold=True)

        for col, h in enumerate(headers, 1):
            cell = ws.cell(row=1, column=col, value=h)
            cell.fill  = header_fill
            cell.font  = header_font
            cell.alignment = Alignment(horizontal="center")
            ws.column_dimensions[cell.column_letter].width = max(15, len(h) + 4)

        for row, user in enumerate(get_all_users(), 2):
            stats = user.get("stats", {})
            _ensure_referral_block(user)
            ref = user["referral"]
            ws.cell(row=row, column=1,  value=user.get("user_id", ""))
            ws.cell(row=row, column=2,  value=user.get("username", ""))
            ws.cell(row=row, column=3,  value=user.get("display_name", ""))
            ws.cell(row=row, column=4,  value=user.get("plan", "free").upper())
            ws.cell(row=row, column=5,  value=user.get("plan_expires") or "—")
            ws.cell(row=row, column=6,  value="Yes" if user.get("upgrade_pending") else "No")
            ws.cell(row=row, column=7,  value=user.get("created_at", ""))
            ws.cell(row=row, column=8,  value=stats.get("total_buy_orders", 0))
            ws.cell(row=row, column=9,  value=stats.get("total_sell_orders", 0))
            ws.cell(row=row, column=10, value=stats.get("last_active", ""))
            ws.cell(row=row, column=11, value=ref.get("referred_by") or "—")
            ws.cell(row=row, column=12, value=len(get_referrals_for(user.get("user_id"))))
            ws.cell(row=row, column=13, value=ref.get("balance", 0))
            ws.cell(row=row, column=14, value=ref.get("total_earned", 0))

        buf = io.BytesIO()
        wb.save(buf)
        buf.seek(0)
        return buf.read()
    except Exception as e:
        logger.error(f"[DB] export_users_to_excel error: {e}")
        return b""


# Initialise on import
_init_dirs()

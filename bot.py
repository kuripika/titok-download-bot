#!/usr/bin/env python3
"""Telegram TikTok downloader bot.

Features:
- Private chat: /start welcome, /help, /stats, /ping, TikTok link download.
- Groups: link-only. The bot stays silent unless a message contains a
  TikTok link, then it replies with the downloaded video.
- Owner: /users lists who is using the bot. The owner claims the bot once
  with `/owner <code>` in a private chat (code generated with
  `bot.py --make-owner-code` and given to the owner out of band).
- Stats: total users, new users today (Asia/Yangon), downloads, groups.

The bot token never lives in this file or on disk. It is held in Muse's
Secure Vault as the custom.telegram-bot connection and applied to
api.telegram.org requests as a surrogate via dynamic_credentials.
"""

from __future__ import annotations

import hashlib
import json
import logging
import mimetypes
import os
import re
import secrets
import sqlite3
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid; import ph_helpers as _ph
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
try:
    from dynamic_credentials import dynamic_credential_entry  # noqa: E402
except ImportError:  # external hosting (e.g. Render): token from env
    dynamic_credential_entry = None  # type: ignore[assignment]

CREDENTIAL_NAME = "custom.telegram-bot"
TELEGRAM_HOST = "api.telegram.org"
BASE_DIR = Path(__file__).resolve().parent
STATE_FILE = BASE_DIR / "state.json"
DB_FILE = BASE_DIR / "bot.db"
MAX_TELEGRAM_UPLOAD = 49 * 1024 * 1024  # Bot API upload limit is 50 MB.
LOCAL_TZ = ZoneInfo("Asia/Yangon")
VIRAL_CAPTION = "📥 @Titok_dowload_bot ဖြင့် အခမဲ့ download လုပ်ထားသည်"
SHARE_URL = "https://t.me/share/url?url=https://t.me/Titok_dowload_bot&text=TikTok%20video%20watermark%20မပါဘဲ%20အခမဲ့%20download%20လုပ်လို့ရတဲ့%20bot"
SHARE_KEYBOARD = {"inline_keyboard": [[{"text": "📤 သူငယ်ချင်းတွေကို မျှဝေမယ်", "url": SHARE_URL}]]}


def viral_caption(caption):
    base = (caption or "").strip()
    if base.endswith(VIRAL_CAPTION):
        return base[:1024]
    if not base:
        return VIRAL_CAPTION
    suffix = chr(10) + chr(10) + VIRAL_CAPTION
    return base[: 1024 - len(suffix)].rstrip() + suffix
STARTED_AT = time.time()

URL_RE = re.compile(r"https?://[^\s<>()\[\]\"']+", re.IGNORECASE)
TIKTOK_HOSTS = {
    "tiktok.com",
    "www.tiktok.com",
    "m.tiktok.com",
    "vm.tiktok.com",
    "vt.tiktok.com",
    "www.tiktokv.com",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("tiktok-bot")


# --------------------------------------------------------------------------
# Database
# --------------------------------------------------------------------------

_db_lock = threading.Lock()


def db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_FILE, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with _db_lock, db() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                first_name TEXT,
                last_name TEXT,
                first_seen TEXT NOT NULL,
                last_seen TEXT NOT NULL,
                messages INTEGER NOT NULL DEFAULT 0,
                downloads INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS chats (
                chat_id INTEGER PRIMARY KEY,
                type TEXT,
                title TEXT,
                first_seen TEXT NOT NULL,
                last_seen TEXT NOT NULL,
                downloads INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT NOT NULL,
                user_id INTEGER,
                chat_id INTEGER,
                kind TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT
            );
            CREATE TABLE IF NOT EXISTS file_cache (
                link_key TEXT PRIMARY KEY,
                file_id TEXT NOT NULL,
                caption TEXT,
                ts TEXT NOT NULL
            );
            """
        )


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def record_activity(user: dict | None, chat: dict | None) -> bool:
    """Upsert user/chat; return True if this is a brand-new user."""
    ts = now_utc().isoformat()
    is_new = False
    with _db_lock, db() as conn:
        if user and user.get("id") and not user.get("is_bot"):
            row = conn.execute(
                "SELECT user_id FROM users WHERE user_id = ?", (user["id"],)
            ).fetchone()
            is_new = row is None
            conn.execute(
                """
                INSERT INTO users (user_id, username, first_name, last_name,
                                   first_seen, last_seen, messages)
                VALUES (?, ?, ?, ?, ?, ?, 1)
                ON CONFLICT(user_id) DO UPDATE SET
                    username = excluded.username,
                    first_name = excluded.first_name,
                    last_name = excluded.last_name,
                    last_seen = excluded.last_seen,
                    messages = messages + 1
                """,
                (
                    user["id"],
                    user.get("username"),
                    user.get("first_name"),
                    user.get("last_name"),
                    ts,
                    ts,
                ),
            )
        if chat and chat.get("id") is not None:
            conn.execute(
                """
                INSERT INTO chats (chat_id, type, title, first_seen, last_seen)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    type = excluded.type,
                    title = excluded.title,
                    last_seen = excluded.last_seen
                """,
                (chat["id"], chat.get("type"), chat.get("title"), ts, ts),
            )
    return is_new


def record_event(kind: str, user_id: int | None, chat_id: int | None) -> None:
    with _db_lock, db() as conn:
        conn.execute(
            "INSERT INTO events (ts, user_id, chat_id, kind) VALUES (?, ?, ?, ?)",
            (now_utc().isoformat(), user_id, chat_id, kind),
        )
        if kind == "download_ok":
            if user_id:
                conn.execute(
                    "UPDATE users SET downloads = downloads + 1 WHERE user_id = ?",
                    (user_id,),
                )
            if chat_id is not None:
                conn.execute(
                    "UPDATE chats SET downloads = downloads + 1 WHERE chat_id = ?",
                    (chat_id,),
                )


def meta_get(key: str) -> str | None:
    with _db_lock, db() as conn:
        row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else None


def meta_set(key: str, value: str | None) -> None:
    with _db_lock, db() as conn:
        if value is None:
            conn.execute("DELETE FROM meta WHERE key = ?", (key,))
        else:
            conn.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )


def owner_id() -> int | None:
    value = meta_get("owner_id")
    return int(value) if value else None


def make_owner_code() -> str:
    init_db()
    if owner_id() is not None:
        raise SystemExit("Owner already claimed; refusing to make a new code.")
    code = f"{secrets.randbelow(900000) + 100000}"
    meta_set("owner_code_hash", hashlib.sha256(code.encode()).hexdigest())
    return code


def today_start_utc_iso() -> str:
    local_now = datetime.now(LOCAL_TZ)
    local_start = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    return local_start.astimezone(timezone.utc).isoformat()


def stats_text() -> str:
    today = today_start_utc_iso()
    with _db_lock, db() as conn:
        total_users = conn.execute("SELECT COUNT(*) c FROM users").fetchone()["c"]
        new_today = conn.execute(
            "SELECT COUNT(*) c FROM users WHERE first_seen >= ?", (today,)
        ).fetchone()["c"]
        downloads = conn.execute(
            "SELECT COUNT(*) c FROM events WHERE kind = 'download_ok'"
        ).fetchone()["c"]
        downloads_today = conn.execute(
            "SELECT COUNT(*) c FROM events WHERE kind = 'download_ok' AND ts >= ?",
            (today,),
        ).fetchone()["c"]
        groups = conn.execute(
            "SELECT COUNT(*) c FROM chats WHERE type IN ('group', 'supergroup')"
        ).fetchone()["c"]
    return (
        "📊 Bot Stats\n"
        "━━━━━━━━━━━━━━\n"
        f"👥 User စုစုပေါင်း: {total_users} ယောက်\n"
        f"🆕 ဒီနေ့ user အသစ်: {new_today} ယောက်\n"
        f"⬇️ Download စုစုပေါင်း: {downloads} ခု\n"
        f"📅 ဒီနေ့ download: {downloads_today} ခု\n"
        f"👨‍👩‍👧 Group: {groups} ခု"
    )


def users_messages(limit: int = 100000) -> list[str]:
    with _db_lock, db() as conn:
        rows = conn.execute(
            "SELECT * FROM users ORDER BY last_seen DESC LIMIT ?", (limit,)
        ).fetchall()
        total = conn.execute("SELECT COUNT(*) c FROM users").fetchone()["c"]
    if not rows:
        return ["👥 User မရှိသေးပါဘူး။"]
    lines = [f"👥 သုံးနေတဲ့ user များ (စုစုပေါင်း {total} ယောက်)", "━━━━━━━━━━━━━━"]
    for i, row in enumerate(rows, 1):
        name = " ".join(
            p for p in (row["first_name"], row["last_name"]) if p
        ) or "?"
        handle = f"@{row['username']}" if row["username"] else f"id:{row['user_id']}"
        joined = (
            datetime.fromisoformat(row["first_seen"])
            .astimezone(LOCAL_TZ)
            .strftime("%Y-%m-%d")
        )
        lines.append(
            f"{i}. {name} ({handle}) · id:{row['user_id']}\n"
            f"    ⬇️ {row['downloads']} ခု · စသုံးတာ {joined} · နောက်ဆုံး {row['last_seen'][:10]}"
        )
    return [chr(10).join(lines[i:i + 30]) for i in range(0, len(lines), 30)]


# --------------------------------------------------------------------------
# Telegram API
# --------------------------------------------------------------------------


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):  # noqa: D102
        raise RuntimeError("redirect refused on authenticated request")


_opener = urllib.request.build_opener(NoRedirect())


def telegram_url(method: str) -> str:
    # NOTE: url_with_surrogate_path_segment() percent-quotes the surrogate's
    # colon (hsurr%3A...), and the egress swap then does not recognise it,
    # so Telegram answers 404. Inserting the surrogate verbatim works:
    # a colon is valid in a URL path segment, and the real token is swapped
    # in only on the approved request to api.telegram.org. Verified live
    # with getMe on 2026-12-25.
    env_token = os.environ.get("BOT_TOKEN", "").strip()
    if env_token:
        return f"https://{TELEGRAM_HOST}/bot{env_token}/{method}"
    entry = dynamic_credential_entry(CREDENTIAL_NAME)
    placement = entry.get("placement")
    if not (isinstance(placement, dict) and "url_path_segment" in placement):
        raise RuntimeError(f"unexpected credential placement: {placement!r}")
    surrogate = str(entry["surrogate"]).strip()
    return f"https://{TELEGRAM_HOST}/bot{surrogate}/{method}"


def _parse_telegram_response(raw: bytes, method: str):
    payload = json.loads(raw.decode("utf-8"))
    if not payload.get("ok"):
        raise RuntimeError(
            f"Telegram {method} failed: "
            f"{payload.get('error_code')} {payload.get('description')}"
        )
    return payload.get("result")


def _open_telegram(request: urllib.request.Request, method: str, timeout: float):
    try:
        with _opener.open(request, timeout=timeout) as response:
            return _parse_telegram_response(response.read(), method)
    except urllib.error.HTTPError as exc:
        # Parse Telegram's JSON error; never surface the request URL.
        try:
            return _parse_telegram_response(exc.read(), method)
        except Exception:
            raise RuntimeError(f"Telegram {method} failed: HTTP {exc.code}") from None


def telegram_api(method: str, params: dict | None = None, timeout: float = 60):
    params = dict(params or {}); skip_viral = params.pop("_skip_viral_caption", False)
    if method in ("sendVideo", "sendDocument", "sendPhoto"):
        params["caption"] = params.get("caption") if skip_viral else viral_caption(params.get("caption"))
        params.setdefault("reply_markup", SHARE_KEYBOARD) if not skip_viral else None
    elif method == "sendMediaGroup" and params.get("media"):
        params["media"] = [dict(m) for m in params["media"]]
        params["media"][0]["caption"] = params["media"][0].get("caption") if skip_viral else viral_caption(params["media"][0].get("caption"))
    body = json.dumps(params).encode("utf-8")
    request = urllib.request.Request(
        telegram_url(method),
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    return _open_telegram(request, method, timeout)


def telegram_upload(
    method: str,
    fields: dict,
    file_field: str,
    file_path: Path,
    timeout: float = 300,
):
    fields = dict(fields or {}); skip_viral = fields.pop("_skip_viral_caption", False)
    if method in ("sendVideo", "sendDocument", "sendPhoto"):
        fields["caption"] = fields.get("caption") if skip_viral else viral_caption(fields.get("caption"))
        fields.setdefault("reply_markup", json.dumps(SHARE_KEYBOARD)) if not skip_viral else None
    boundary = f"----muse{uuid.uuid4().hex}"
    chunks: list[bytes] = []
    for name, value in fields.items():
        chunks.append(f"--{boundary}\r\n".encode())
        chunks.append(
            f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode()
        )
        chunks.append((json.dumps(value) if isinstance(value, (dict, list)) else str(value)).encode("utf-8"))
        chunks.append(b"\r\n")
    content_type = mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
    chunks.append(f"--{boundary}\r\n".encode())
    chunks.append(
        (
            f'Content-Disposition: form-data; name="{file_field}"; '
            f'filename="{file_path.name}"\r\n'
        ).encode()
    )
    chunks.append(f"Content-Type: {content_type}\r\n\r\n".encode())
    chunks.append(file_path.read_bytes())
    chunks.append(b"\r\n")
    chunks.append(f"--{boundary}--\r\n".encode())
    body = b"".join(chunks)
    request = urllib.request.Request(
        telegram_url(method),
        data=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    return _open_telegram(request, method, timeout)


def send_message(
    chat_id: int,
    text: str,
    reply_to: int | None = None,
    reply_markup: dict | None = None,
) -> dict | None:
    params: dict = {"chat_id": chat_id, "text": text}
    if reply_to:
        params["reply_parameters"] = {"message_id": reply_to}
    if reply_markup:
        params["reply_markup"] = reply_markup
    try:
        return telegram_api("sendMessage", params)
    except Exception:
        log.exception("sendMessage failed")
        return None


# --------------------------------------------------------------------------
# TikTok download
# --------------------------------------------------------------------------


def extract_tiktok_urls(text: str) -> list[str]:
    urls = []
    for raw in URL_RE.findall(text or ""):
        url = raw.rstrip(".,!?;:)]}>\"'")
        host = (urllib.parse.urlparse(url).hostname or "").lower()
        if host in TIKTOK_HOSTS or host.endswith(".tiktok.com"):
            urls.append(url)
    return urls


def cache_get(link_key: str) -> tuple[str, str] | None:
    with _db_lock, db() as conn:
        row = conn.execute(
            "SELECT file_id, caption FROM file_cache WHERE link_key = ?",
            (link_key,),
        ).fetchone()
    return (row["file_id"], row["caption"] or "") if row else None


def cache_put(link_key: str, file_id: str, caption: str) -> None:
    if not file_id:
        return
    with _db_lock, db() as conn:
        conn.execute(
            "INSERT INTO file_cache (link_key, file_id, caption, ts) "
            "VALUES (?, ?, ?, ?) ON CONFLICT(link_key) DO UPDATE SET "
            "file_id = excluded.file_id, caption = excluded.caption, "
            "ts = excluded.ts",
            (link_key, file_id, caption, now_utc().isoformat()),
        )


ERROR_LOG = BASE_DIR / "errors.log"


def log_error(stage: str, exc: BaseException) -> None:
    """Persist errors across VM replacements (journal is lost). No URLs."""
    try:
        msg = repr(exc)
        msg = re.sub(r"https?://[^\s'\"]+", "<url>", msg)[:400]
        with open(ERROR_LOG, "a", encoding="utf-8") as fh:
            fh.write(f"{now_utc().isoformat()} {stage}: {msg}\n")
    except Exception:
        pass


_tikwm_lock = threading.Lock()
_tikwm_last_call = 0.0


def _get_json(api_url: str, timeout: float = 10, extra_headers: dict | None = None) -> dict:
    # This server's egress truncates responses often; retry a few times.
    last_exc: Exception | None = None
    for attempt in range(3):
        try:
            headers = {
                "User-Agent": "Mozilla/5.0",
                "Accept": "application/json",
                "Accept-Encoding": "gzip",
            }
            if extra_headers:
                headers.update(extra_headers)
            request = urllib.request.Request(api_url, headers=headers)
            with urllib.request.urlopen(request, timeout=timeout) as response:
                raw = response.read()
                if response.headers.get("Content-Encoding") == "gzip":
                    import gzip

                    raw = gzip.decompress(raw)
                return json.loads(raw.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            time.sleep(1 + attempt)
    raise RuntimeError(f"API request failed after retries: {last_exc}")


def resolve_tiktok_url(url: str) -> str:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            final = resp.geturl()
        if "/photo/" in final or "/video/" in final:
            return final.split("?")[0]
    except Exception:
        log.exception("resolve_tiktok_url failed for %s", url)
    return url


def tikwm_fetch(url: str) -> dict:
    """Free TikWM API. Normalised: id/title/author/images/play/size/alternates.

    Note: its free limit is per egress IP and is hit often from this
    server (verified 2026-12-25), so it is one of several providers.
    """
    global _tikwm_last_call
    with _tikwm_lock:
        wait = 1.1 - (time.time() - _tikwm_last_call)
        if wait > 0:
            time.sleep(wait)
        _tikwm_last_call = time.time()
    api = "https://www.tikwm.com/api/?hd=1&url=" + urllib.parse.quote(url, safe="")
    payload = _get_json(api)
    if payload.get("code") != 0 or not payload.get("data"):
        raise RuntimeError(f"TikWM API error: {payload.get('msg')}")
    data = payload["data"]

    def fix(value):
        if value and value.startswith("/"):
            return "https://www.tikwm.com" + value
        return value

    play = fix(data.get("play") or data.get("hdplay") or data.get("wmplay"))
    alternates = [
        fix(data.get(k)) for k in ("hdplay", "wmplay") if fix(data.get(k)) != play
    ]
    return {
        "id": str(data.get("id") or ""),
        "title": (data.get("title") or "").strip(),
        "author": ((data.get("author") or {}).get("unique_id") or "").strip(),
        "images": [fix(str(i)) for i in (data.get("images") or []) if i],
        "play": play,
        "size": int(data.get("size") or 0),
            "width": int(data.get("width") or 0) or None,
            "height": int(data.get("height") or 0) or None,
            "duration": int(data.get("duration") or 0) or None,
        "alternates": [a for a in alternates if a],
        "provider": "tikwm",
    }


_drummer_key: str | None = None


def mint_drummer_key() -> None:
    """Mint a free drummerduck API key (300/hour, 2000/day, no signup).

    The key lives only in memory, never in a file or log; a fresh one is
    minted on each start. Their docs explicitly allow agents to do this.
    """
    global _drummer_key
    try:
        request = urllib.request.Request(
            "https://download-tktk-video.drummerduck.com/api/keys",
            data=b"{}",
            headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=20) as response:
            payload = json.loads(response.read().decode("utf-8"))
        data = payload.get("data") or {}
        key = (
            data.get("apiKey")
            or payload.get("api_key")
            or payload.get("key")
            or payload.get("apiKey")
        )
        if key:
            _drummer_key = key
            log.info("Drummerduck free key active (2000/day)")
        else:
            log.warning("Drummerduck key mint: no key in response")
    except Exception as exc:  # noqa: BLE001
        log.warning("Drummerduck key mint failed, using anonymous: %s", exc)


def drummerduck_fetch(url: str) -> dict:
    """Free extract API with sized quality variants (verified 2026-12-25).

    Request format checked 2026-12-27: GET /api/extract?url=<quoted url>
    with a Bearer key is correct; it still answers HTTP 400 for some
    /photo/ posts, so fetch_photo_images falls through to TTGet.
    """
    api = (
        "https://download-tktk-video.drummerduck.com/api/extract?url="
        + urllib.parse.quote(url, safe="")
    )
    auth = {"Authorization": f"Bearer {_drummer_key}"} if _drummer_key else None
    payload = _get_json(api, extra_headers=auth)
    if not payload.get("ok") or not payload.get("data"):
        raise RuntimeError(f"extract API error: {str(payload)[:200]}")
    data = payload["data"]
    images = []
    variants = []
    for media in data.get("media") or []:
        if media.get("type") in ("photo", "image") and media.get("url"):
            images.append(media["url"])
        for variant in ([] if media.get("type") in ("photo", "image") else media.get("variants") or []):
            if variant.get("url"):
                variants.append(variant)
    # Best quality that Telegram can fetch by URL (<=20 MB), else smallest.
    sized = [v for v in variants if v.get("size")]
    decent = [v for v in sized if (v.get("width") or 0) >= 540]
    if decent:
        # Smallest decent-quality variant: fastest to send and receive.
        chosen = min(decent, key=lambda v: v["size"])
    elif sized:
        chosen = min(sized, key=lambda v: v["size"])
    elif variants:
        chosen = variants[0]
    else:
        chosen = {}
    alternates = [v["url"] for v in variants if v["url"] != chosen.get("url")]
    author = data.get("author") or {}
    return {
        "id": str(data.get("id") or ""),
        "title": (data.get("text") or "").strip(),
        "author": (author.get("name") or "").strip(),
        "images": images,
        "play": chosen.get("url"),
        "size": int(chosen.get("size") or 0),
            "width": int(chosen.get("width") or 0) or None,
            "height": int(chosen.get("height") or 0) or None,
            "duration": int(data.get("duration") or chosen.get("duration") or 0) or None,
        "alternates": alternates[:4],
        "provider": "drummerduck",
    }


def rfbuilder_fetch(url: str) -> dict:
    """Free RFBuilder downloader: no daily limit (10 req/min per IP).

    Their server downloads the file and hosts it for 30 minutes, which
    bypasses TikTok CDN 403s. Slower than the other APIs, so it races
    as a fallback. Verified live 2026-12-25.
    """
    request = urllib.request.Request(
        "https://rfweb2apk.rfdevv.com/api/download/video",
        data=json.dumps({"url": url, "quality": "tiktok"}).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"},
        method="POST",
    )
    last_exc: Exception | None = None
    for attempt in range(2):
        try:
            with urllib.request.urlopen(request, timeout=45) as response:
                payload = json.loads(response.read().decode("utf-8"))
            break
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            time.sleep(1 + attempt)
    else:
        raise RuntimeError(f"RFBuilder API failed: {last_exc}")
    if not payload.get("success") or not payload.get("downloadUrl"):
        raise RuntimeError(f"RFBuilder API error: {str(payload)[:200]}")
    download_url = payload["downloadUrl"]
    if download_url.startswith("/"):
        download_url = "https://rfweb2apk.rfdevv.com" + download_url
    id_match = re.search(r"/(?:video|photo)/(\d+)", url)
    return {
        "id": id_match.group(1) if id_match else "",
        "title": "",
        "author": "",
        "images": [],
        "play": download_url,
        "size": int(payload.get("size") or 0),
        "alternates": [],
        "provider": "rfbuilder",
    }


def ttget_fetch(url: str) -> dict:
    """TTGet free API (5 req/day/IP): photo posts only, last resort.

    Verified 2026-12-27: data.images[].url_list[0] are the full photos
    and data.desc is the caption. Single attempt only: the retries in
    _get_json would burn the tiny daily quota on a failure.
    """
    api = "https://api.ttget.com/free/tiktok?url=" + urllib.parse.quote(url, safe="")
    request = urllib.request.Request(
        api,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            raw = response.read()
            if response.headers.get("Content-Encoding") == "gzip":
                import gzip

                raw = gzip.decompress(raw)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"TTGet API error: HTTP {exc.code}") from None
    payload = json.loads(raw.decode("utf-8"))
    data = payload.get("data") or {}
    if not isinstance(data, dict):
        raise RuntimeError(f"TTGet API error: {str(payload)[:200]}")
    images = []
    for image in data.get("images") or []:
        if isinstance(image, dict):
            url_list = image.get("url_list") or []
            candidate = url_list[0] if url_list else image.get("url")
        else:
            candidate = image
        candidate = str(candidate or "").strip()
        if candidate.startswith("//"):
            candidate = "https:" + candidate
        if candidate.startswith("http") and candidate not in images:
            images.append(candidate)
    if not images:
        raise RuntimeError(f"TTGet API error: no images in {str(payload)[:200]}")
    author = data.get("author") or {}
    if isinstance(author, dict):
        author = author.get("unique_id") or author.get("nickname") or ""
    id_match = re.search(r"/(?:video|photo)/([0-9]+)", url)
    return {
        "id": str(data.get("id") or data.get("aweme_id") or (id_match.group(1) if id_match else "")),
        "title": (data.get("desc") or "").strip(),
        "author": str(author or "").strip(),
        "images": images,
        "play": None,
        "size": 0,
        "alternates": [],
        "provider": "ttget",
    }


def fetch_all_media(url: str) -> list[dict]:
    """Race the free APIs in parallel; return every provider that answered.

    Both are kept because their CDN URLs behave differently: TikWM URLs
    download fine from this server, drummerduck URLs often 403 here but
    Telegram may still fetch them by URL.
    """
    from concurrent.futures import as_completed

    errors = []
    for round_no in range(2):
        if round_no:
            time.sleep(4)
        results = []
        pool = ThreadPoolExecutor(max_workers=3)
        futures = {
            pool.submit(provider, url): provider.__name__
            for provider in (drummerduck_fetch, tikwm_fetch, rfbuilder_fetch)
        }
        try:
            for future in as_completed(futures, timeout=25):
                name = futures[future]
                try:
                    data = future.result()
                    if data.get("play") or data.get("images"):
                        results.append(data)
                        # Fast enough to send by URL: do not wait for the
                        # slower provider.
                        if data.get("images") or ("/video/" in url and
                            data.get("play")
                            and int(data.get("size") or 0) <= 20 * 1024 * 1024
                        ):
                            pool.shutdown(wait=False, cancel_futures=True)
                            return results
                    else:
                        errors.append(f"{name}: no media")
                except Exception as exc:  # noqa: BLE001
                    log_error(name, exc)
                    errors.append(f"{name}: {exc}")
        except TimeoutError:
            errors.append("provider deadline exceeded")
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
        if results:
            results.sort(key=lambda d: 0 if d.get("images") else 1)
            return results
    raise RuntimeError("; ".join(errors))


def _download_range(url: str, dest: Path, start: int, end: int) -> None:
    """Download bytes [start, end] inclusive with resume retries."""
    expected = end - start + 1
    last_exc: Exception | None = None
    for attempt in range(8):
        have = dest.stat().st_size if dest.exists() else 0
        if have >= expected:
            return
        headers = {
            "User-Agent": "Mozilla/5.0",
            "Range": f"bytes={start + have}-{end}",
        }
        request = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                if response.status != 206:
                    raise RuntimeError(f"range not supported: HTTP {response.status}")
                with open(dest, "ab") as out:
                    while True:
                        chunk = response.read(1024 * 256)
                        if not chunk:
                            break
                        out.write(chunk)
            if dest.stat().st_size >= expected:
                return
            last_exc = RuntimeError(
                f"incomplete segment: {dest.stat().st_size}/{expected}"
            )
        except urllib.error.HTTPError as exc:
            if exc.code in (403, 404, 410):
                raise RuntimeError(f"HTTP {exc.code} from CDN") from None
            last_exc = exc
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if "range not supported" in str(exc):
                raise
        time.sleep(min(1 + attempt, 6))
    raise RuntimeError(f"segment download failed: {last_exc}")


def download_file(url: str, dest: Path, expected_size: int = 0) -> Path:
    """Parallel segmented download when size is known; resume-capable.

    This server's egress truncates single connections often, so segments
    with Range-resume are both faster and far more reliable.
    """
    if expected_size >= 4 * 1024 * 1024:
        segments = 8
        part_size = (expected_size + segments - 1) // segments
        parts = []
        try:
            with ThreadPoolExecutor(max_workers=segments) as pool:
                futures = []
                for i in range(segments):
                    start = i * part_size
                    end = min(start + part_size, expected_size) - 1
                    if start > end:
                        continue
                    part = dest.with_suffix(f".part{i}")
                    parts.append(part)
                    futures.append(pool.submit(_download_range, url, part, start, end))
                for future in futures:
                    future.result()
            with open(dest, "wb") as out:
                for part in parts:
                    out.write(part.read_bytes())
                    part.unlink()
            if dest.stat().st_size >= expected_size:
                return dest
            raise RuntimeError("assembled file smaller than expected")
        except Exception as exc:
            log_error("parallel_download", exc)
            for part in parts:
                part.unlink(missing_ok=True)
            dest.unlink(missing_ok=True)
            # fall through to single-connection download

    last_exc: Exception | None = None
    for attempt in range(8):
        have = dest.stat().st_size if dest.exists() else 0
        if expected_size and have >= expected_size:
            return dest
        headers = {"User-Agent": "Mozilla/5.0"}
        if have:
            headers["Range"] = f"bytes={have}-"
        request = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                mode = "ab" if have and response.status == 206 else "wb"
                with open(dest, mode) as out:
                    while True:
                        chunk = response.read(1024 * 256)
                        if not chunk:
                            break
                        out.write(chunk)
            size = dest.stat().st_size
            if not expected_size or size >= expected_size:
                return dest
            last_exc = RuntimeError(
                f"incomplete download: {size}/{expected_size} bytes"
            )
        except urllib.error.HTTPError as exc:
            if exc.code in (403, 404, 410):
                raise RuntimeError(f"HTTP {exc.code} from CDN") from None
            last_exc = exc
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
        time.sleep(min(1 + attempt, 6))
    raise RuntimeError(f"download failed after retries: {last_exc}")


# Photo-post helpers
def _download_image(url, dest):
    last_error = None
    for attempt in range(3):
        try:
            headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)", "Referer": "https://www.tiktok.com/"}
            request = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(request, timeout=30) as response:
                content_type = response.headers.get_content_type()
                body = response.read()
            if len(body) < 100 or content_type == "text/html":
                raise RuntimeError(f"bad image response {content_type} {len(body)} bytes")
            dest.write_bytes(body)
            return dest
        except Exception as exc:
            last_error = exc
            time.sleep(1 + attempt)
    raise RuntimeError(f"image download failed: {last_error}")


def telegram_upload_media_group(chat_id, files, caption, message_id, first):
    media = []
    for index, path in enumerate(files):
        item = {"type": "photo", "media": f"attach://photo{index}"}
        if index == 0:
            item["caption"] = viral_caption(caption) if first else (caption or "")
        media.append(item)
    fields = {"chat_id": chat_id, "media": json.dumps(media)}
    if message_id:
        fields["reply_parameters"] = json.dumps({"message_id": message_id})
    boundary = "----roro" + uuid.uuid4().hex
    crlf = chr(13) + chr(10)
    parts = []
    for name, value in fields.items():
        parts.append(f"--{boundary}{crlf}Content-Disposition: form-data; name=\"{name}\"{crlf}{crlf}{value}{crlf}".encode())
    for index, path in enumerate(files):
        mime = mimetypes.guess_type(path.name)[0] or "image/jpeg"
        head = f"--{boundary}{crlf}Content-Disposition: form-data; name=\"photo{index}\"; filename=\"{path.name}\"{crlf}Content-Type: {mime}{crlf}{crlf}"
        parts.append(head.encode() + path.read_bytes() + crlf.encode())
    parts.append(f"--{boundary}--{crlf}".encode())
    request = urllib.request.Request(telegram_url("sendMediaGroup"), data=b"".join(parts), headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
    return _open_telegram(request, "sendMediaGroup", 120)


def send_photos(chat_id, message_id, image_urls, caption):
    urls = []
    for url in image_urls or []:
        url = str(url).strip()
        if url.startswith("//"):
            url = "https:" + url
        if url.startswith("/"):
            url = "https://www.tikwm.com" + url
        if url.startswith("http") and url not in urls:
            urls.append(url)
    if not urls:
        raise RuntimeError("no image urls")
    sent = 0
    last_error = None
    for start in range(0, len(urls), 10):
        chunk = urls[start:start + 10]
        first = start == 0
        chunk_caption = caption if first else ""
        try:
            if len(chunk) == 1:
                telegram_api("sendPhoto", {"chat_id": chat_id, "photo": chunk[0], "caption": chunk_caption, "reply_parameters": {"message_id": message_id}, "_skip_viral_caption": not first})
            else:
                media = [{"type": "photo", "media": url} for url in chunk]
                media[0]["caption"] = chunk_caption
                telegram_api("sendMediaGroup", {"chat_id": chat_id, "media": media, "reply_parameters": {"message_id": message_id}, "_skip_viral_caption": not first})
            sent += len(chunk)
            continue
        except Exception as exc:
            last_error = exc
            log_error("photo_url_send", exc)
        with tempfile.TemporaryDirectory() as tmp:
            files = []
            for index, url in enumerate(chunk):
                suffix = Path(urllib.parse.urlparse(url).path).suffix.lower()
                if suffix not in (".jpg", ".jpeg", ".png", ".webp"):
                    suffix = ".jpg"
                try:
                    files.append(_download_image(url, Path(tmp) / f"photo{index}{suffix}"))
                except Exception as exc:
                    last_error = exc
                    log_error("photo_image_download", exc)
            if not files:
                continue
            try:
                if len(files) == 1:
                    telegram_upload(method="sendPhoto", file_path=files[0], file_field="photo", fields={"chat_id": chat_id, "caption": chunk_caption, "reply_parameters": {"message_id": message_id}, "_skip_viral_caption": not first})
                else:
                    telegram_upload_media_group(chat_id, files, chunk_caption, message_id, first)
                sent += len(files)
            except Exception as exc:
                last_error = exc
                log_error("photo_upload_group", exc)
                for index, path in enumerate(files):
                    try:
                        fields = {"chat_id": chat_id, "caption": chunk_caption if index == 0 else "", "reply_parameters": {"message_id": message_id}, "_skip_viral_caption": not (first and index == 0)}
                        telegram_upload(method="sendPhoto", file_path=path, file_field="photo", fields=fields)
                        sent += 1
                    except Exception as exc2:
                        last_error = exc2
                        try:
                            telegram_upload(method="sendDocument", file_path=path, file_field="document", fields=fields)
                            sent += 1
                        except Exception as exc3:
                            last_error = exc3
                            log_error("photo_single_upload", exc3)
    if sent == 0:
        raise RuntimeError(f"all photo sends failed: {last_error}")
    return sent


def fetch_photo_images(url):
    # Order: TikWM -> drummerduck -> TTGet (5/day, so last). All three
    # can return image lists; RFBuilder never does, so it is not tried.
    # TTGet quota is tiny: only spend it on known photo posts.
    providers = (tikwm_fetch, drummerduck_fetch, ttget_fetch) if "/photo/" in url else (tikwm_fetch, drummerduck_fetch)
    for fetch in providers:
        try:
            data = fetch(url)
        except Exception as exc:
            log_error("photo_provider_" + fetch.__name__, exc)
            continue
        if data and data.get("images"):
            return data
    return None

def download_tiktok(url: str, workdir: Path) -> tuple[Path, str]:
    """Download with yt-dlp; return (file, caption)."""
    import yt_dlp

    options = {
        "outtmpl": str(workdir / "%(id)s.%(ext)s"),
        # Prefer a single mp4 Telegram can fetch/upload; smaller is faster
        # and survives this server's truncating egress path better.
        "format": (
            "b[ext=mp4][width<=720][filesize<20M]/"
            "b[ext=mp4][filesize<48M]/b[filesize<48M]/"
            "bv*[ext=mp4]+ba[ext=m4a]/b[ext=mp4]/b"
        ),
        "merge_output_format": "mp4",
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "socket_timeout": 60,
        "retries": 10,
        "extractor_retries": 5,
        "fragment_retries": 10,
        "http_chunk_size": 1024 * 1024,
        "continuedl": True,
        "noprogress": True,
    }
    with yt_dlp.YoutubeDL(options) as ydl:
        info = ydl.extract_info(url, download=True)
        if info is None:
            raise RuntimeError("No media found for that link.")
        if "entries" in info:  # photo slideshow etc.: take first entry
            entries = [e for e in info["entries"] if e]
            if not entries:
                raise RuntimeError("No media found for that link.")
            info = entries[0]
        file_path = Path(ydl.prepare_filename(info))
        if not file_path.exists():
            candidates = sorted(workdir.iterdir(), key=lambda p: p.stat().st_size)
            if not candidates:
                raise RuntimeError("Download finished but no file was produced.")
            file_path = candidates[-1]

    title = (info.get("title") or info.get("description") or "").strip()
    uploader = (info.get("uploader") or "").strip()
    caption_parts = [p for p in (title, f"@{uploader}" if uploader else "") if p]
    caption = "\n".join(caption_parts)[:1000]
    return file_path, caption


def _send_video_and_cache(chat_id, message_id, video, caption, cache_keys, width=None, height=None, duration=None):
    params = {
        "chat_id": chat_id,
        "video": video,
        "supports_streaming": True,
        **({"width": width} if width else {}),
        **({"height": height} if height else {}),
        **({"duration": duration} if duration else {}),
    }
    if message_id:
        params["reply_parameters"] = {"message_id": message_id}
    if caption:
        params["caption"] = caption[:1000]
    result = telegram_api("sendVideo", params, timeout=120)
    if isinstance(result, dict) and result.get("document") and not result.get("video"):
        try:
            telegram_api("deleteMessage", {"chat_id": chat_id, "message_id": result.get("message_id")})
        except Exception:
            pass
        raise RuntimeError("sendVideo returned a document, not a video")
    file_id = ((result or {}).get("video") or {}).get("file_id")
    for key in cache_keys:
        if key:
            cache_put(key, file_id, caption)
    return result


def handle_tiktok_link(
    chat_id: int, message_id: int, url: str, user_id: int | None
) -> None:
    # 1) Instant path: same video sent before -> resend by Telegram file_id.
    url = resolve_tiktok_url(url)
    cache_keys_to_try = [url]
    id_match = re.search(r"/(?:video|photo)/(\d+)", url)
    if id_match:
        cache_keys_to_try.append(f"video:{id_match.group(1)}")
    for key in cache_keys_to_try:
        cached = None if "/photo/" in url else cache_get(key)
        if cached:
            file_id, caption = cached
            try:
                _send_video_and_cache(chat_id, message_id, file_id, caption, [])
                record_event("download_ok", user_id, chat_id)
                return
            except Exception:
                log.exception("cached file_id send failed; refetching")
            break

    # Only show a "downloading" note if it takes more than a few seconds,
    # so fast sends are not slowed by extra messages.
    done = threading.Event()
    status_holder: dict = {}

    def delayed_status() -> None:
        if not done.wait(4):
            status = send_message(
                chat_id, "⏳ Download လုပ်နေပါတယ်…", reply_to=message_id
            )
            if isinstance(status, dict):
                status_holder["id"] = status.get("message_id")

    threading.Thread(target=delayed_status, daemon=True).start()
    try:
        # Photo post: try every image provider (TikWM -> drummerduck ->
        # TTGet) and send the photos before any slideshow mp4/document
        # fallback below can run.
        if "/photo/" in url:
            photo_data = fetch_photo_images(url)
            if photo_data and photo_data.get("images"):
                title = (photo_data.get("title") or "").strip()
                author = (photo_data.get("author") or "").strip()
                photo_caption = chr(10).join(
                    p for p in (title, f"@{author}" if author else "") if p
                )[:1000]
                try:
                    send_photos(chat_id, message_id, photo_data["images"], photo_caption)
                    record_event("download_ok", user_id, chat_id)
                except Exception as exc:  # noqa: BLE001
                    log_error("photo_send", exc)
                    send_message(chat_id, "ပုံတွေ download လုပ်လို့ မရခဲ့ပါဘူး။ Link ကို စစ်ပြီး ထပ်ပို့ကြည့်ပါ။", reply_to=message_id)
                return
        # 2) Fast path: free APIs give direct video URLs.
        try:
            datas = fetch_all_media(url)
        except Exception as exc:
            log.exception("all APIs failed; falling back to yt-dlp")
            log_error("fetch_all_media", exc)
            datas = []

        if datas:
            first = datas[0]
            title = (first.get("title") or "").strip()
            author = (first.get("author") or "").strip()
            caption = "\n".join(
                p for p in (title, f"@{author}" if author else "") if p
            )[:1000]
            video_id = str(first.get("id") or "")
            cache_keys = [url, f"video:{video_id}" if video_id else ""]

            images = next((d["images"] for d in datas if d.get("images")), [])
            if images:
                try:
                    send_photos(chat_id, message_id, images, caption)
                    record_event("download_ok", user_id, chat_id)
                    return
                except Exception as exc:
                    log_error("photo_send", exc)
                photo_data = fetch_photo_images(url)
                if photo_data and photo_data.get("images") and photo_data.get("images") != images:
                    try:
                        send_photos(chat_id, message_id, photo_data["images"], caption)
                        record_event("download_ok", user_id, chat_id)
                        return
                    except Exception as exc:
                        log_error("photo_send_retry", exc)
                send_message(chat_id, "ပုံတွေ download လုပ်လို့ မရခဲ့ပါဘူး။ Link ကို စစ်ပြီး ထပ်ပို့ကြည့်ပါ။", reply_to=message_id)
                return
            candidates = []
            for d in datas:
                if d.get("play"):
                    candidates.append((d.get("provider"), d["play"], int(d.get("size") or 0), d.get("width"), d.get("height"), d.get("duration")))
                for alt in d.get("alternates") or []:
                    candidates.append((d.get("provider"), alt, 0, d.get("width"), d.get("height"), d.get("duration")))
            for provider, candidate, size, width, height, duration in candidates:
                if size and size > 20 * 1024 * 1024:
                    continue
                try:
                    _send_video_and_cache(chat_id, message_id, candidate, caption, cache_keys, width, height, duration)
                    record_event("download_ok", user_id, chat_id)
                    return
                except Exception as exc:
                    log.exception("sendVideo by URL failed; trying next")
                    log_error("sendVideo_url", exc)

            # 4) Download from TikTok CDN (parallel, resume-capable), upload.
            #    TikWM URLs download fine here; drummerduck URLs often 403.
            download_candidates = [c for c in candidates if c[0] in ("tikwm", "rfbuilder")]
            for _provider, candidate, size, width, height, duration in download_candidates[:4]:
                if size > MAX_TELEGRAM_UPLOAD:
                    continue
                try:
                    with tempfile.TemporaryDirectory(prefix="tiktok-bot-") as tmp:
                        file_path = download_file(
                            candidate, Path(tmp) / "video.mp4", expected_size=size
                        )
                        if file_path.stat().st_size > MAX_TELEGRAM_UPLOAD:
                            continue
                        fields = {"chat_id": chat_id, "supports_streaming": "true", "reply_parameters": {"message_id": message_id}}; fields.update({k: str(v) for k, v in (("width", locals().get("width")), ("height", locals().get("height")), ("duration", locals().get("duration"))) if v})
                        if caption:
                            fields["caption"] = caption
                        result = telegram_upload(
                            "sendVideo", fields, "video", file_path
                        )
                        if isinstance(result, dict) and result.get("document") and not result.get("video"):
                            try:
                                telegram_api("deleteMessage", {"chat_id": chat_id, "message_id": result.get("message_id")})
                            except Exception:
                                pass
                            raise RuntimeError("uploaded sendVideo returned a document")
                        file_id = ((result or {}).get("video") or {}).get("file_id")
                        for key in cache_keys:
                            if key:
                                cache_put(key, file_id, caption)
                        record_event("download_ok", user_id, chat_id)
                        return
                except Exception as exc:
                    log.exception("CDN download/upload failed; trying next")
                    log_error("cdn_download", exc)
            # API paths exhausted: yt-dlp can pick a smaller format.

        # Photo posts can reach here when the parallel race returned a
        # video candidate first (short links hide /photo/); ask the
        # image-capable providers directly, in order, before yt-dlp.
        # Known /photo/ posts already tried every image provider above;
        # do not spend TTGet quota again here.
        photo_data = fetch_photo_images(url) if "/photo/" not in url else None
        if photo_data and photo_data.get("images"):
            try:
                send_photos(chat_id, message_id, photo_data["images"], caption if "caption" in locals() else "")
                record_event("download_ok", user_id, chat_id)
                return
            except Exception as exc:
                log_error("photo_send_fallback", exc)
                send_message(chat_id, "ပုံတွေ download လုပ်လို့ မရခဲ့ပါဘူး။ Link ကို စစ်ပြီး ထပ်ပို့ကြည့်ပါ။", reply_to=message_id)
                return
        # 5) Fallback: yt-dlp.
        with tempfile.TemporaryDirectory(prefix="tiktok-bot-") as tmp:
            file_path, caption = download_tiktok(url, Path(tmp))
            if file_path.stat().st_size > MAX_TELEGRAM_UPLOAD:
                send_message(
                    chat_id,
                    "Video က 50 MB ထက် ကြီးနေလို့ Telegram ကနေ တိုက်ရိုက် "
                    "ပို့လို့ မရပါဘူး။",
                    reply_to=message_id,
                )
                record_event("download_fail", user_id, chat_id)
                return
            is_video = file_path.suffix.lower() in {".mp4", ".mov", ".webm", ".mkv"}
            method = "sendPhoto" if file_path.suffix.lower() in {".jpg", ".jpeg", ".png", ".webp"} else "sendVideo"
            field = "photo" if method == "sendPhoto" else "video"
            fields = {"chat_id": chat_id, "supports_streaming": "true", "reply_parameters": {"message_id": message_id}}; fields.update({k: str(v) for k, v in (("width", locals().get("width")), ("height", locals().get("height")), ("duration", locals().get("duration"))) if v})
            if caption:
                fields["caption"] = caption
            try:
                result = telegram_upload(method, fields, field, file_path)
                if method == "sendVideo" and isinstance(result, dict) and result.get("document") and not result.get("video"):
                    try:
                        telegram_api("deleteMessage", {"chat_id": chat_id, "message_id": result.get("message_id")})
                    except Exception:
                        pass
                    raise RuntimeError("sendVideo returned a document")
            except Exception:
                if method != "sendVideo":
                    raise
                log.exception("sendVideo upload failed; last-resort sendDocument")
                result = telegram_upload("sendDocument", fields, "document", file_path)
            if is_video:
                file_id = ((result or {}).get("video") or {}).get("file_id")
                cache_put(url, file_id, caption)
            record_event("download_ok", user_id, chat_id)
    except Exception as exc:  # noqa: BLE001 - report a friendly error to the user
        log.exception("download failed")
        log_error("handle_tiktok_link", exc)
        record_event("download_fail", user_id, chat_id)
        send_message(
            chat_id,
            "Download လုပ်လို့ မရခဲ့ပါဘူး။ Link မှန်မမှန်နဲ့ video က "
            "public ဖြစ်မဖြစ် စစ်ပြီး ထပ်ပို့ကြည့်ပါ။\n"
            f"({type(exc).__name__})",
            reply_to=message_id,
        )
    finally:
        done.set()
        status_id = status_holder.get("id")
        if status_id:
            try:
                telegram_api(
                    "deleteMessage", {"chat_id": chat_id, "message_id": status_id}
                )
            except Exception:
                pass


# --------------------------------------------------------------------------
# Messages
# --------------------------------------------------------------------------

START_KEYBOARD = {
    "inline_keyboard": [
        [
            {"text": "📖 ဘယ်လိုသုံးရမလဲ", "callback_data": "help"},
            {"text": "📊 Stats", "callback_data": "stats"},
        ],
        SHARE_KEYBOARD["inline_keyboard"][0],
    ]
}


def start_text(name: str, is_new: bool) -> str:
    greeting = f"👋 မင်္ဂလာပါ {name}!" if is_new else f"👋 ပြန်လာတာ ကြိုဆိုပါတယ် {name}!"
    return (
        f"{greeting}\n\n"
        "🎬 TikTok Downloader Bot မှ ကြိုဆိုပါတယ်။\n\n"
        "TikTok link ပို့လိုက်ရုံနဲ့ video ကို auto download လုပ်ပြီး "
        "ဒီမှာပဲ ပြန်ပို့ပေးပါမယ်။\n\n"
        "📌 သုံးနည်း\n"
        "TikTok app → Share → Copy link → ဒီ bot ဆီ paste ပို့ပါ။\n\n"
        "👨‍👩‍👧 Group ထဲ ထည့်ထားရင်လည်း link ပို့တာနဲ့ "
        "download လုပ်ပေးပါမယ်။ ကျန်တဲ့စာတွေကို မနှောင့်ယှက်ပါဘူး။" + chr(10) + chr(10) + "👥 Bot ကို group ထဲ ထည့်ပြီး သူငယ်ချင်းတွေကိုလည်း မျှဝေပေးပါနော်!"
    )


HELP_TEXT = (
    "📖 အသုံးပြုနည်း\n"
    "━━━━━━━━━━━━━━\n"
    "1️⃣ TikTok video ရဲ့ link ကို copy ကူးပါ။\n"
    "2️⃣ ဒီ bot ဆီ ပို့လိုက်ပါ။\n"
    "3️⃣ Video ပြန်ရပါမယ်။ ဒါပဲ!\n\n"
    "👨‍👩‍👧 Group ထဲမှာဆို link ပို့မှသာ ပြန်ဖြေပါမယ်။\n\n"
    "⌨️ Commands\n"
    "/start — စတင်ရန်\n"
    "/help — အသုံးပြုနည်း\n"
    "/stats — bot stats ကြည့်ရန်\n"
    "/ping — bot အလုပ်လုပ်မလုပ် စစ်ရန်"
)


def parse_command(text: str) -> tuple[str, str] | None:
    stripped = text.strip()
    if not stripped.startswith("/"):
        return None
    first, _, rest = stripped.partition(" ")
    command = first[1:].split("@", 1)[0].lower()
    return command, rest.strip()


OWNER_INBOX = Path(__file__).parent / "owner_inbox.jsonl"


def queue_owner_message(text: str) -> None:
    """Queue an owner instruction for Muse; a hook wakes Muse to act."""
    entry = {"ts": int(time.time()), "text": text}
    with OWNER_INBOX.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry, ensure_ascii=False) + "\n")


def handle_private_command(
    command: str, arg: str, chat_id: int, message_id: int, user: dict, is_new: bool
) -> None:
    user_id = user.get("id")
    name = user.get("first_name") or "မိတ်ဆွေ"
    if command == "start":
        record_event("start", user_id, chat_id)
        send_message(
            chat_id,
            start_text(name, is_new),
            reply_to=message_id,
            reply_markup=START_KEYBOARD,
        )
    elif command == "help":
        send_message(chat_id, HELP_TEXT, reply_to=message_id)
    elif command == "stats":
        send_message(chat_id, stats_text(), reply_to=message_id)
    elif command == "ping":
        uptime = timedelta(seconds=int(time.time() - STARTED_AT))
        send_message(
            chat_id, f"🏓 Pong! Bot အလုပ်လုပ်နေပါတယ်။\n⏱ Uptime: {uptime}",
            reply_to=message_id,
        )
    elif command == "muse":
        if owner_id() is not None and user_id == owner_id() and arg:
            queue_owner_message(arg)
            send_message(
                chat_id,
                "📩 Muse ဆီ ပို့လိုက်ပြီ။ အဖြေရဖို့ ၁–၃ မိနစ်လောက် စောင့်ပေးပါ။",
                reply_to=message_id,
            )
        else:
            send_message(
                chat_id, "🔒 ဒီ command က bot owner အတွက်ပဲ ဖြစ်ပါတယ်။",
                reply_to=message_id,
            )
    elif command == "users":
        if user_id == 9089749759:  # Roro (@eilu_4), owner only
            for chunk in users_messages(): send_message(chat_id, chunk, reply_to=message_id)
        else:
            send_message(
                chat_id, "🔒 ဒီ command က bot owner အတွက်ပဲ ဖြစ်ပါတယ်။",
                reply_to=message_id,
            )
    elif command == "owner":
        if owner_id() is not None:
            send_message(chat_id, "👑 Owner သတ်မှတ်ပြီးသားပါ။", reply_to=message_id)
            return
        code_hash = meta_get("owner_code_hash")
        if code_hash and arg and hashlib.sha256(arg.encode()).hexdigest() == code_hash:
            meta_set("owner_id", str(user_id))
            meta_set("owner_code_hash", None)
            send_message(
                chat_id,
                "👑 Owner အဖြစ် သတ်မှတ်ပြီးပါပြီ။\n"
                "အခု /users နဲ့ သုံးနေတဲ့ user တွေကို ကြည့်လို့ရပါပြီ။",
                reply_to=message_id,
            )
        else:
            send_message(chat_id, "❌ Code မှားနေပါတယ်။", reply_to=message_id)
    else:
        send_message(
            chat_id,
            "🤔 အဲဒီ command ကို မသိပါဘူး။ /help ကို ကြည့်ပါ။",
            reply_to=message_id,
        )


def handle_update(update: dict) -> None:
    # Bot added to / removed from a chat: record silently, never message.
    if "my_chat_member" in update:
        record_activity(None, update["my_chat_member"].get("chat"))
        return

    if "callback_query" in update:
        query = update["callback_query"]
        message = query.get("message") or {}
        chat = message.get("chat") or {}
        user = query.get("from") or {}
        record_activity(user, chat)
        try:
            telegram_api("answerCallbackQuery", {"callback_query_id": query["id"]})
        except Exception:
            pass
        if chat.get("type") != "private":
            return
        data = query.get("data")
        if data == "help":
            send_message(chat["id"], HELP_TEXT)
        elif data == "stats":
            send_message(chat["id"], stats_text())
        return

    message = update.get("message") or update.get("channel_post") or {}
    chat = message.get("chat") or {}
    chat_id = chat.get("id")
    if chat_id is None:
        return
    user = message.get("from") or {}
    is_new = record_activity(user, chat)
    message_id = message.get("message_id")
    text = message.get("text") or message.get("caption") or ""
    chat_type = chat.get("type")

    urls = extract_tiktok_urls(text)
    if urls:
        for url in urls[:3]:
            handle_tiktok_link(chat_id, message_id, url, user.get("id"))
        return

    # Groups and channels: link-only. Stay silent for everything else.
    if chat_type != "private":
        return

    parsed = parse_command(text)
    if parsed:
        command, arg = parsed
        handle_private_command(command, arg, chat_id, message_id, user, is_new)
    elif text.strip():
        if owner_id() is not None and user.get("id") == owner_id():
            queue_owner_message(text.strip())
            send_message(
                chat_id,
                "📩 Muse ဆီ ပို့လိုက်ပြီ။ အဖြေရဖို့ ၁–၃ မိနစ်လောက် စောင့်ပေးပါ။",
                reply_to=message_id,
            )
        else:
            send_message(
                chat_id,
                "🎬 TikTok link ပို့ပေးပါ၊ video download လုပ်ပေးပါမယ်။\n"
                "အသုံးပြုနည်း သိချင်ရင် /help ကို နှိပ်ပါ။",
                reply_to=message_id,
            )


# --------------------------------------------------------------------------
# Main loop
# --------------------------------------------------------------------------

_state_lock = threading.Lock()


def load_offset() -> int:
    try:
        return int(json.loads(STATE_FILE.read_text()).get("offset", 0))
    except Exception:
        return 0


def save_offset(offset: int) -> None:
    with _state_lock:
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps({"offset": offset}))
        os.replace(tmp, STATE_FILE)


def setup_bot_profile() -> None:
    commands = [
        {"command": "start", "description": "စတင်ရန်"},
        {"command": "help", "description": "အသုံးပြုနည်း"},
        {"command": "stats", "description": "Bot stats"},
        {"command": "ping", "description": "Bot အလုပ်လုပ်မလုပ် စစ်ရန်"},
    ]
    for method, params in (
        ("setMyCommands", {"commands": commands}),
        # Name/description carry the search keywords (English + Burmese)
        # people actually type when looking for a TikTok downloader bot.
        ("setMyName", {"name": "TikTok Downloader | No Watermark 🇲🇲"}),
        (
            "setMyDescription",
            {
                "description": (
                    "TikTok Downloader Bot 🇲🇲\n\n"
                    "TikTok link ပို့လိုက်ရုံနဲ့ video ကို watermark မပါဘဲ "
                    "MP4 download လုပ်ပြီး ပြန်ပို့ပေးပါတယ်။ Photo post "
                    "တွေလည်း ရပါတယ်။ ကြော်ငြာမရှိ၊ channel join "
                    "ခိုင်းတာမရှိဘဲ မြန်မြန်ရပါတယ်။ Group ထဲမှာဆို "
                    "TikTok link ပို့မှသာ ပြန်ဖြေပါတယ်။\n\n"
                    "Send any TikTok link to save and download the video "
                    "without watermark — fast and free. Works in groups too."
                )
            },
        ),
        (
            "setMyShortDescription",
            {
                "short_description": (
                    "TikTok Video Downloader — No Watermark MP4 🎬 မြန်မာ"
                )
            },
        ),
    ):
        try:
            telegram_api(method, params)
        except Exception:
            log.exception("%s failed", method)


def main() -> None:
    init_db()
    me = telegram_api("getMe")
    log.info("Bot started: @%s (%s)", me.get("username"), me.get("id"))
    threading.Thread(target=mint_drummer_key, daemon=True).start()
    port = os.environ.get("PORT", "").strip()
    if port.isdigit():
        from http.server import BaseHTTPRequestHandler, HTTPServer

        class _Health(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *args):  # silence
                pass

        threading.Thread(
            target=HTTPServer(("0.0.0.0", int(port)), _Health).serve_forever,
            daemon=True,
        ).start()
    # Start polling immediately; profile/webhook setup runs in background
    # so a restart answers queued messages as fast as possible.
    def _background_setup() -> None:
        try:
            telegram_api("deleteWebhook", {"drop_pending_updates": False})
        except Exception:
            log.exception("deleteWebhook failed")
        setup_bot_profile()

    threading.Thread(target=_background_setup, daemon=True).start()

    offset = load_offset()
    executor = ThreadPoolExecutor(max_workers=4)
    backoff = 2
    while True:
        try:
            updates = telegram_api(
                "getUpdates",
                {
                    "offset": offset,
                    "timeout": 25,
                    "allowed_updates": [
                        "message",
                        "channel_post",
                        "callback_query",
                        "my_chat_member",
                    ],
                },
                timeout=40,
            )
            backoff = 2
            for update in updates or []:
                offset = max(offset, int(update["update_id"]) + 1)
                executor.submit(handle_update, update)
            if updates:
                save_offset(offset)
        except RuntimeError as exc:
            message = str(exc)
            if " 409 " in message:
                log.error(
                    "409 Conflict: another instance is polling this bot. "
                    "Waiting before retry."
                )
                time.sleep(15)
            elif any(f" {code} " in message for code in (401, 403, 404)):
                log.error("Telegram rejected the token: %s. Exiting.", message)
                raise SystemExit(1)
            else:
                log.exception("getUpdates failed; retrying in %ss", backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, 60)
        except Exception:
            log.exception("getUpdates failed; retrying in %ss", backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)




# --- Owner-only PornHub downloader ---
import secrets as _secrets

PH_OWNER_ID = 9089749759
_ph_pending = {}
_ph_lock = threading.Lock()


def _ph_urls(text):
    urls = []
    for match in URL_RE.finditer(text or ""):
        url = match.group(0).rstrip(').,!?')
        host_match = re.match(r'https?://([^/@:]+)', url, re.I)
        if not host_match:
            continue
        host = host_match.group(1).lower()
        if host == 'pornhub.com' or host.endswith('.pornhub.com'):
            urls.append(url)
    return urls


def _ph_store(url):
    token = _secrets.token_hex(6)
    now = time.time()
    with _ph_lock:
        for key in [k for k, v in _ph_pending.items() if v[1] < now]:
            _ph_pending.pop(key, None)
        _ph_pending[token] = (url, now + 600)
    return token


def _ph_prompt(chat_id, message_id, url):
    token = _ph_store(url)
    markup = {"inline_keyboard": [[
        {"text": "480p", "callback_data": f"ph:480:{token}"},
        {"text": "1080p", "callback_data": f"ph:1080:{token}"},
    ]]}
    send_message(chat_id, "🎬 Quality ရွေးပါ:", reply_to=message_id, reply_markup=markup)


def _ph_download(chat_id, message_id, url, height):
    status_id = None
    try:
        try:
            status = send_message(chat_id, "⏳ Download လုပ်နေပါတယ်...", reply_to=message_id)
            if isinstance(status, dict):
                status_id = status.get("message_id")
        except Exception:
            pass
        import tempfile
        import yt_dlp
        with tempfile.TemporaryDirectory() as tmp:
            options = {
                "format": f"best[height<={height}][ext=mp4]/best[height<={height}]",
                "outtmpl": str(Path(tmp) / "%(id)s.%(ext)s"),
                "noplaylist": True,
                "quiet": True,
                "no_warnings": True,
                "socket_timeout": 60,
                "retries": 3,
                "fragment_retries": 3,
                "concurrent_fragment_downloads": 1,
                "noprogress": True,
            }
            with yt_dlp.YoutubeDL(options) as ydl:
                info = ydl.extract_info(url, download=True)
            if not info:
                raise RuntimeError("No media found for that link.")
            files = [p for p in Path(tmp).rglob("*") if p.is_file() and not p.name.endswith((".part", ".ytdl"))]
            if not files:
                raise RuntimeError("Download produced no file.")
            path = max(files, key=lambda p: p.stat().st_size)
            if path.stat().st_size > MAX_UPLOAD_BYTES:
                if height > 480:
                    token = _ph_store(url)
                    markup = {"inline_keyboard": [[{"text": "480p", "callback_data": f"ph:480:{token}"}]]}
                    send_message(chat_id, "⚠️ ဖိုင်က 50MB ထက် ကြီးနေလို့ ပို့လို့မရပါ။ 480p နဲ့ စမ်းကြည့်ပါ။", reply_to=message_id, reply_markup=markup)
                else:
                    send_message(chat_id, "⚠️ ဖိုင်က 50MB ထက် ကြီးနေလို့ ပို့လို့မရပါ။", reply_to=message_id)
                return
            title = str(info.get("title") or "Video")[:1000]
            fields = {"chat_id": chat_id, "caption": title, "supports_streaming": True, "_skip_viral_caption": True}
            if message_id:
                fields["reply_parameters"] = {"message_id": message_id}
            for key in ("width", "height", "duration"):
                if info.get(key):
                    fields[key] = int(info[key])
            telegram_upload(method="sendVideo", file_path=path, file_field="video", fields=fields, timeout=600)
    except Exception:
        log.exception("PornHub download failed")
        try:
            send_message(chat_id, "❌ Download မအောင်မြင်ပါ။ Link ကို စစ်ပြီး ထပ်စမ်းကြည့်ပါ။", reply_to=message_id)
        except Exception:
            pass
    finally:
        if status_id:
            try:
                telegram_api("deleteMessage", {"chat_id": chat_id, "message_id": status_id})
            except Exception:
                pass


_orig_handle_update = handle_update


def handle_update(update):
    chat_id = None
    user_id = None
    try:
        query = update.get("callback_query") or {}
        data = str(query.get("data") or "")
        if data.startswith("ph:"):
            user = query.get("from") or {}
            user_id = user.get("id")
            message = query.get("message") or {}
            chat = message.get("chat") or {}
            chat_id = chat.get("id")
            if user_id != PH_OWNER_ID:
                try:
                    telegram_api("answerCallbackQuery", {"callback_query_id": query.get("id"), "text": "🔒 ဒီ link က bot owner အတွက်ပဲ ဖြစ်ပါတယ်။", "show_alert": True})
                except Exception:
                    pass
                return
            try:
                telegram_api("answerCallbackQuery", {"callback_query_id": query.get("id")})
            except Exception:
                pass
            parts = data.split(":")
            if len(parts) != 3 or parts[1] not in ("480", "1080"):
                send_message(chat_id, "❌ Link မမှန်ပါ။ ထပ်ပို့ကြည့်ပါ။")
                return
            with _ph_lock:
                entry = _ph_pending.pop(parts[2], None)
            if not entry or entry[1] < time.time():
                send_message(chat_id, "❌ Link သက်တမ်းကုန်သွားပါပြီ။ ထပ်ပို့ကြည့်ပါ။")
                return
            _ph_download(chat_id, message.get("message_id"), entry[0], int(parts[1]))
            return
        message = update.get("message") or update.get("channel_post") or {}
        text = message.get("text") or message.get("caption") or ""
        urls = _ph_urls(text)
        if urls:
            user = message.get("from") or {}
            user_id = user.get("id")
            chat = message.get("chat") or {}
            chat_id = chat.get("id")
            if user_id != PH_OWNER_ID:
                if chat.get("type") == "private":
                    send_message(chat_id, "🔒 ဒီ link က bot owner အတွက်ပဲ ဖြစ်ပါတယ်။", reply_to=message.get("message_id"))
                return
            _ph_prompt(chat_id, message.get("message_id"), urls[0])
            return
    except Exception:
        log.exception("PornHub handler failed")
        if user_id == PH_OWNER_ID and chat_id:
            try:
                send_message(chat_id, "❌ တစ်ခုခု မှားသွားပါတယ်။ ထပ်စမ်းကြည့်ပါ။")
            except Exception:
                pass
        return
    return _orig_handle_update(update)


if False:
    
    if "--make-owner-code" in sys.argv:
        print(make_owner_code())
    else:
        main()


# Split long PornHub videos into parts (overrides _ph_download above,
# which referenced undefined MAX_UPLOAD_BYTES and failed on oversize).
import math as _math
import shutil as _shutil


def _ph_ffmpeg():
    found = _shutil.which("ffmpeg")
    if found:
        return found
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return None


def _ph_opts(fmt, outtmpl, section=None):
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "format": fmt,
        "outtmpl": outtmpl,
        "merge_output_format": "mp4",
        "retries": 3,
        "fragment_retries": 10,
        "concurrent_fragment_downloads": 1,
        "socket_timeout": 30,
        "http_headers": _ph.headers(PH_UA), **({"impersonate": _t} if (_t := _ph.impersonate_target(log)) is not None else {}),
    }
    ffmpeg = _ph_ffmpeg()
    if ffmpeg:
        opts["ffmpeg_location"] = ffmpeg
    if section is not None:
        from yt_dlp.utils import download_range_func
        opts["download_ranges"] = download_range_func(None, [section])
        opts["overwrites"] = True
        opts["continuedl"] = False
        opts["force_keyframes_at_cuts"] = False  # stream copy: re-encoding OOM-killed ffmpeg (exit -9) on the small host
    return opts


def _ph_fetch(url, fmt, outtmpl, section=None):
    with _ph.RetryingYoutubeDL(yt_dlp, log, _ph_opts(fmt, outtmpl, section)) as ydl:
        info = ydl.extract_info(url, download=True)
    for item in (info or {}).get("requested_downloads") or []:
        path = item.get("filepath")
        if path and os.path.isfile(path) and os.path.getsize(path) > 0:
            return path
    base = outtmpl.replace(".%(ext)s", "")
    for ext in ("mp4", "mkv", "webm", "mov"):
        path = base + "." + ext
        if os.path.isfile(path):
            return path
    raise RuntimeError("downloaded file not found")


def _ph_send_file(chat_id, path, caption):
    fields = {
        "chat_id": chat_id,
        "caption": caption[:1024],
        "supports_streaming": "true",
    }
    result = telegram_upload(
        method="sendVideo",
        file_path=path,
        file_field="video",
        fields=fields,
        timeout=600,
    )
    if (os.remove(path) if os.path.exists(path) else None, isinstance(result, dict) and result.get("ok") is False)[1]:  # delete immediately after send; no file_id cache
        raise RuntimeError(str(result)[:300])
    return result


def _ph_download(chat_id, message_id, url, height):
    tmp = tempfile.mkdtemp(prefix="ph_")
    try:
        try:
            send_message(chat_id, "⏳ Video info စစ်နေပါတယ်...", reply_to=message_id)
        except Exception:
            pass
        try:
            probe = {"quiet": True, "no_warnings": True, "noplaylist": True, "skip_download": True, "socket_timeout": 30, "http_headers": _ph.headers(PH_UA), **({"impersonate": _t} if (_t := _ph.impersonate_target(log)) is not None else {})}
            with _ph.RetryingYoutubeDL(yt_dlp, log, probe) as ydl:
                info = ydl.extract_info(url, download=False)
        except Exception:
            log.error("PornHub extraction failed: %s", _ph.last_error()); log.exception("PornHub extraction failed")
            send_message(chat_id, f"❌ Video info ယူလို့ မရပါ။ Link ကို စစ်ပြီး ထပ်စမ်းကြည့်ပါ။ ({_ph.last_reason()})")
            return
        title = (info or {}).get("title") or "Video"
        duration = float((info or {}).get("duration") or 0)
        formats = []
        for fmt in (info or {}).get("formats") or []:
            h = fmt.get("height") or 0
            if fmt.get("url") and h and h <= height and fmt.get("vcodec") not in (None, "none"):
                formats.append(fmt)
        if not formats:
            send_message(chat_id, "❌ ရွေးထားတဲ့ quality format မတွေ့ပါ။ တခြား quality စမ်းကြည့်ပါ။")
            return
        def _score(fmt):
            proto = fmt.get("protocol") or ""
            fid = str(fmt.get("format_id") or "")
            is_hls = "m3u8" in proto or fid.startswith("hls")
            has_audio = fmt.get("acodec") not in (None, "none")
            return (fmt.get("height") == height, is_hls, has_audio, fmt.get("height") or 0, fmt.get("tbr") or 0)
        chosen = max(formats, key=_score)
        fmt_id = str(chosen.get("format_id"))
        fallback = "best[height<=" + str(height) + "][ext=mp4]/best[height<=" + str(height) + "]"
        size = chosen.get("filesize") or chosen.get("filesize_approx")
        if not size:
            tbr = chosen.get("tbr") or ((chosen.get("vbr") or 0) + (chosen.get("abr") or 0))
            if tbr and duration:
                size = tbr * 1000 / 8 * duration
        if not size:
            kbps = 6000 if height > 480 else 1800
            size = kbps * 1000 / 8 * max(duration, 1)
        size = float(size)
        def _fetch(outtmpl, section=None):
            try:
                return _ph_fetch(url, fmt_id, outtmpl, section)
            except Exception:
                log.exception("PornHub format %s failed, trying fallback", fmt_id)
                return _ph_fetch(url, fallback, outtmpl, section)
        if size <= MAX_TELEGRAM_UPLOAD:
            try:
                path = _fetch(os.path.join(tmp, "video.%(ext)s"))
            except Exception:
                log.exception("PornHub download failed")
                send_message(chat_id, "❌ Download မအောင်မြင်ပါ။ ခဏနေမှ ထပ်စမ်းကြည့်ပါ။")
                return
            if os.path.getsize(path) <= MAX_TELEGRAM_UPLOAD:
                try:
                    _ph_send_file(chat_id, path, title)
                    send_message(chat_id, "✅ ပြီးပါပြီ။")
                except Exception:
                    log.exception("PornHub upload failed")
                    send_message(chat_id, "❌ Telegram ကို ပို့လို့ မရပါ။ ထပ်စမ်းကြည့်ပါ။")
                return
            try:
                os.remove(path)
            except OSError:
                pass
        if not duration:
            send_message(chat_id, "❌ Video က 50MB ထက် ကြီးပြီး အရှည်လည်း မသိရလို့ ခွဲပို့လို့ မရပါ။")
            return
        bytes_per_sec = size / duration
        chunk = int(32 * 1024 * 1024 / bytes_per_sec) if bytes_per_sec else 180
        chunk = max(60, min(240, chunk))
        total = int(_math.ceil(duration / chunk))
        if total > 80:
            send_message(chat_id, "❌ Video က အရမ်းကြီးပါတယ်။ အပိုင်းတွေ အရမ်းများလို့ မပို့နိုင်ပါ။")
            return
        send_message(chat_id, "📦 Video ကြီးလို့ " + str(total) + " ပိုင်း ခွဲပို့ပါမယ်။ ခဏစောင့်ပါ။")
        def _send_segment(start, end, label, depth=0):
            if end - start < 1:
                log.warning("PornHub part %s skipped empty range start=%.3f end=%.3f", label, start, end)
                return 0
            name = "seg_" + str(int(start * 1000)) + "_" + str(int(end * 1000)) + "_" + str(depth) + "_" + uuid.uuid4().hex[:12] + ".%(ext)s"
            path = _fetch(os.path.join(tmp, name), (start, end))
            try:
                if os.path.getsize(path) > MAX_TELEGRAM_UPLOAD and depth < 2 and end - start > 40:
                    mid = (start + end) / 2
                    try:
                        os.remove(path)
                    except OSError:
                        pass
                    path = None
                    sent = _send_segment(start, mid, label + " (1/2)", depth + 1)
                    sent += _send_segment(mid, end, label + " (2/2)", depth + 1)
                    return sent
                if os.path.getsize(path) > MAX_TELEGRAM_UPLOAD:
                    raise RuntimeError("part still too large")
                signature = (os.path.getsize(path), hashlib.sha256(open(path, "rb").read()).hexdigest())
                log.info("PornHub part %s range start=%.3f end=%.3f size=%d sha256=%s", label, start, end, signature[0], signature[1][:16])
                if signature in sent_signatures:
                    log.warning("PornHub part %s duplicate of an earlier part range start=%.3f end=%.3f size=%d sha256=%s", label, start, end, signature[0], signature[1][:16])
                    if not label.endswith(" [retry]"):
                        return _send_segment(start, end, label + " [retry]", depth)
                    return 0
                sent_signatures.add(signature)
                _ph_send_file(chat_id, path, label + "\n" + title)
                return 1
            finally:
                if path:
                    try:
                        os.remove(path)
                    except OSError:
                        pass
        sent_signatures = set()
        sent_parts = 0
        failed = []
        ranges = []
        range_start = 0.0
        while range_start < duration - 1:
            range_end = min(duration, range_start + chunk)
            if range_end - range_start < 1:
                break
            ranges.append((range_start, range_end))
            range_start = range_end
        total = len(ranges)
        log.info("PornHub split duration=%.3f chunk=%.3f ranges=%s", duration, chunk, [(round(a, 3), round(b, 3)) for a, b in ranges])
        for index, (start, end) in enumerate(ranges):
            label = "Part " + str(index + 1) + "/" + str(total)
            try:
                _send_segment(start, end, label)
                sent_parts += 1
            except Exception:
                log.exception("PornHub part %s failed", label)
                failed.append(str(index + 1))
                try:
                    send_message(chat_id, "❌ " + label + " ပို့လို့ မရပါ။ ကျန်အပိုင်းတွေ ဆက်ပို့ပါမယ်။")
                except Exception:
                    pass
        if failed:
            send_message(chat_id, "⚠️ " + str(sent_parts) + "/" + str(total) + " ပိုင်း ပို့ပြီးပါပြီ။ မရတဲ့အပိုင်း: " + ", ".join(failed))
        else:
            send_message(chat_id, "✅ အပိုင်း " + str(total) + " ပိုင်းလုံး ပို့ပြီးပါပြီ။")
    except Exception:
        log.exception("PornHub split download failed")
        try:
            send_message(chat_id, "❌ တစ်ခုခု မှားသွားပါတယ်။ ထပ်စမ်းကြည့်ပါ။")
        except Exception:
            pass
    finally:
        _shutil.rmtree(tmp, ignore_errors=True)


if False:
    if "--make-owner-code" in sys.argv:
        print(make_owner_code())
    else:
        main()


# Fixes for split download: yt_dlp/PH_UA were not global, and
# telegram_upload expects a Path and the viral-caption skip flag.
import yt_dlp

PH_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"


def _ph_send_file(chat_id, path, caption):
    fields = {
        "chat_id": chat_id,
        "caption": caption[:1024],
        "supports_streaming": True,
        "_skip_viral_caption": True,
    }
    result = telegram_upload(
        method="sendVideo",
        file_path=Path(path),
        file_field="video",
        fields=fields,
        timeout=600,
    )
    if (os.remove(path) if os.path.exists(path) else None, isinstance(result, dict) and result.get("ok") is False)[1]:  # delete immediately after send; no file_id cache
        raise RuntimeError(str(result)[:300])
    return result


if __name__ == "__main__":
    if "--make-owner-code" in sys.argv:
        print(make_owner_code())
    else:
        main()

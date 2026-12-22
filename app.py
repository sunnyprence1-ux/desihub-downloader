#!/usr/bin/env python3
"""
app.py — Desihub & MMSTown Downloader + Telegram Uploader
- Crawls desihub.sh / mmstown.com pages automatically
- Uploads downloaded media to a Telegram group as forum topics
- Uses real Telegram user account (Telethon) — no bot limits
Run: python3 app.py  →  open http://localhost:5001
"""

import asyncio
import hashlib
import json
from importlib import util as import_util
from urllib.parse import urljoin, urlsplit
import os
import queue
import re
import shutil
import subprocess
import tempfile
import threading
import time
import unicodedata
from pathlib import Path

import requests
from flask import Flask, Response, jsonify, render_template_string, request

# ─── Paths ────────────────────────────────────────────────────────────────────

app      = Flask(__name__)
BASE_DIR = Path(__file__).parent
DEFAULT_OUT = str(BASE_DIR / "downloads")
SEEN_FILE   = BASE_DIR / "seen_urls.json"
# Keep Telegram credentials/session outside the checkout so rebuilds, pulls, or
# replacing the project directory do not remove the authenticated account.
_data_dir_value = os.environ.get(
    "DESIHUB_DATA_DIR",
    str(Path.home() / ".local" / "share" / "desihub-downloader"),
)
TG_DATA_DIR = Path(_data_dir_value).expanduser()
try:
    TG_DATA_DIR.mkdir(parents=True, exist_ok=True)
except OSError:
    TG_DATA_DIR = BASE_DIR
TG_CFG_FILE = TG_DATA_DIR / "tg_config.json"
SESSION_FILE = str(TG_DATA_DIR / "tg_session")

# Migrate the old in-project files once for existing installations.
for _name in ("tg_config.json", "tg_session.session", "tg_session.session-journal"):
    _legacy = BASE_DIR / _name
    _target = TG_DATA_DIR / _name
    if _legacy.exists() and not _target.exists() and _legacy != _target:
        try:
            shutil.copy2(_legacy, _target)
        except OSError:
            pass

# Telegram upload tuning
TG_ALBUM_MAX     = 10     # Telegram media-group limit
TG_PART_KB       = 512    # maximum part size → fewer upload requests
TG_MSG_INTERVAL  = 1.0    # min seconds between media messages (anti-flood)

# ─── Seen-URL store ───────────────────────────────────────────────────────────

def load_seen() -> set:
    if SEEN_FILE.exists():
        try: return set(json.loads(SEEN_FILE.read_text()))
        except: pass
    return set()

def save_seen(seen: set):
    SEEN_FILE.write_text(json.dumps(sorted(seen), indent=2))

TOPIC_TITLE_LIMIT = 128
TOPIC_NUMBER = re.compile(r"^([0-9]{3,})\. ")
TOPIC_NUMBER_SUFFIX = re.compile(r" · ([0-9]{3,})$")
TOPIC_DECORATIONS = re.compile(
    r"[#*0-9]\ufe0f?\u20e3|"
    r"[\U0001f1e6-\U0001f1ff\U0001f300-\U0001faff"
    r"\u2194-\u2199\u21a9\u21aa\u231a\u231b\u2328\u23cf\u23e9-\u23fa"
    r"\u24c2\u25aa\u25ab\u25b6\u25c0\u25fb-\u25fe\u2600-\u27bf"
    r"\u2934\u2935\u2b05-\u2b07\u2b1b\u2b1c\u2b50\u2b55"
    r"\u3030\u303d\u3297\u3299\u00a9\u00ae\u203c\u2049\u2122\u2139]"
    r"[\ufe0e\ufe0f\U000e0020-\U000e007f]*\u200d?|#"
)


def telegram_topic_title(title: str, album_id: str = "", limit: int = TOPIC_TITLE_LIMIT) -> str:
    clean = " ".join(TOPIC_DECORATIONS.sub(" ", title).split())
    if not album_id:
        return clean[:limit].rstrip()
    suffix = f" [{album_id}]"
    return (clean or "HotPic")[:limit - len(suffix)].rstrip() + suffix

def load_tg_cfg() -> dict:
    if TG_CFG_FILE.exists():
        try: return json.loads(TG_CFG_FILE.read_text())
        except: pass
    return {}

def save_tg_cfg(cfg: dict):
    TG_CFG_FILE.write_text(json.dumps(cfg, indent=2))

# ─── Global state ─────────────────────────────────────────────────────────────

state = {
    "seen": load_seen(),
    # Telegram
    "tg_group_id": None,
    "tg_group_name": "",
    "tg_site_groups": {},        # site key -> group id
    "tg_site_group_names": {},   # site key -> group name
    "tg_logged_in": False,
    "tg_phone": "",
    "tg_phone_hash": None,   # for sign_in step
    "tg_groups": [],         # [{id, name, username}]
    "tg_uploading": False,
}
state_lock = threading.Lock()
jobs = {}
group_locks = {}
last_topic_number = {}
next_job_id = 1

# ─── SSE helpers (multi-subscriber + history) ─────────────────────────────────

log_history = []          # last 500 log payloads
subscribers = []          # list of queue.Queue
sub_lock = threading.Lock()

def _broadcast(payload_str: str):
    with sub_lock:
        for q in list(subscribers):
            try:
                q.put_nowait(payload_str)
            except Exception:
                pass

def push_log(msg, level="info"):
    ts = time.strftime("%H:%M:%S")
    entry = {"msg": msg, "level": level, "ts": ts}
    raw = json.dumps(entry)
    with sub_lock:
        log_history.append(raw)
        if len(log_history) > 500:
            del log_history[:len(log_history) - 500]
    _broadcast(raw)

def push_progress(label: str, pct: int, detail: str = ""):
    _broadcast(json.dumps({
        "progress": {"label": label, "pct": pct, "detail": detail}
    }))

def scraper_status():
    active = [job for job in jobs.values() if job["running"]]
    return {
        "running": bool(active),
        "current": next((job["current"] for job in active if job["current"]), None),
        "queue_len": sum(len(job["queue"]) for job in active),
        "done": [item for job in jobs.values() for item in job["done"][-100:]][-100:],
        "seen_count": len(state["seen"]),
        "fetched_count": sum(len(job["fetched_urls"]) for job in jobs.values()),
        "tg_logged_in": state["tg_logged_in"],
        "tg_group_name": state["tg_group_name"],
        "tg_enabled": any(job["tg_enabled"] for job in active),
        "jobs": [{
            "id": job["id"],
            "sites": job["sites"],
            "groups": sorted(set(job["group_names"].values())),
            "running": job["running"],
            "stopping": job["stop_flag"],
            "queue_len": len(job["queue"]),
        } for job in active],
    }


def push_status():
    with state_lock:
        payload = scraper_status()
    _broadcast(json.dumps({"status": payload}))

# ─── Telethon async loop (runs in background thread) ─────────────────────────

tg_loop   = asyncio.new_event_loop()
tg_thread = threading.Thread(target=tg_loop.run_forever, daemon=True)
tg_thread.start()

tg_client = None   # set after login
_tg_rate_lock = asyncio.Lock()
_tg_media_lock = asyncio.Lock()
_tg_next_request = 0.0


async def _tg_scraper_call(factory, label, *, publish=False, attempts=4):
    """Coordinate scraper requests and honor flood waits across all workers."""
    from telethon.errors import FloodPremiumWaitError, FloodWaitError, SlowModeWaitError

    global _tg_next_request
    async with _tg_rate_lock:
        for attempt in range(attempts):
            delay = _tg_next_request - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            try:
                return await factory()
            except (FloodWaitError, FloodPremiumWaitError, SlowModeWaitError) as error:
                seconds = max(1, int(error.seconds)) + 1
                _tg_next_request = time.monotonic() + seconds
                push_log(f"  ⏳ Telegram wait for {label}: {seconds}s", "warn")
                if attempt == attempts - 1:
                    raise
            finally:
                if publish:
                    _tg_next_request = max(_tg_next_request, time.monotonic() + TG_MSG_INTERVAL)


def tg_run(coro, timeout=120):
    """Run an async coroutine in the Telegram event loop synchronously."""
    fut = asyncio.run_coroutine_threadsafe(coro, tg_loop)
    try:
        return fut.result(timeout=timeout)
    except TimeoutError:
        fut.cancel()
        raise

def get_client():
    from telethon import TelegramClient
    global tg_client
    cfg = load_tg_cfg()
    api_id   = cfg.get("api_id")
    api_hash = cfg.get("api_hash")
    if not api_id or not api_hash:
        return None, "API credentials not configured"
    if tg_client is None:
        tg_client = TelegramClient(SESSION_FILE, int(api_id), api_hash,
                                   loop=tg_loop, flood_sleep_threshold=60)
    return tg_client, None

# ─── Telegram helpers ─────────────────────────────────────────────────────────

async def _tg_send_code(phone):
    global tg_client
    client, err = get_client()
    if err: return None, err
    # Always disconnect and reconnect cleanly to avoid stale state
    try:
        if client.is_connected():
            await client.disconnect()
    except Exception:
        pass
    tg_client = None
    client, _ = get_client()   # fresh instance
    await client.connect()
    result = await client.send_code_request(phone)
    return result.phone_code_hash, None

async def _tg_sign_in(phone, code, phone_hash):
    from telethon.errors import (SessionPasswordNeededError,
                                  PhoneCodeInvalidError, PhoneCodeExpiredError)
    client, err = get_client()
    if err: return False, err
    if not client.is_connected():
        await client.connect()
    try:
        await client.sign_in(phone, code, phone_code_hash=phone_hash)
        return True, None
    except SessionPasswordNeededError:
        return False, "2FA_REQUIRED"
    except PhoneCodeInvalidError:
        return False, "Invalid code — please check and try again"
    except PhoneCodeExpiredError:
        return False, "Code expired — request a new one"
    except Exception as e:
        return False, str(e)

async def _tg_sign_in_2fa(password):
    from telethon.errors import PasswordHashInvalidError
    client, err = get_client()
    if err: return False, err
    if not client.is_connected():
        await client.connect()
    try:
        await client.sign_in(password=password)
        return True, None
    except PasswordHashInvalidError:
        return False, "Wrong 2FA password"
    except Exception as e:
        return False, str(e)

async def _tg_get_groups():
    client, err = get_client()
    if err: return [], err
    groups = []
    async for dialog in client.iter_dialogs():
        e = dialog.entity
        # Only supergroups (megagroups) with forum topics support
        from telethon.tl.types import Channel
        if isinstance(e, Channel) and e.megagroup:
            groups.append({
                "id":       e.id,
                "name":     dialog.name,
                "username": getattr(e, "username", "") or "",
                "forum":    getattr(e, "forum", False),
            })
    return groups, None

async def _tg_check_login():
    client, err = get_client()
    if err: return False
    if not client.is_connected():
        await client.connect()
    return await client.is_user_authorized()

async def _forum_peer(group_id):
    from telethon.tl.types import PeerChannel

    client, error = get_client()
    if error:
        raise RuntimeError(error)
    if not client.is_connected():
        await client.connect()
    peer = await _tg_scraper_call(
        lambda: client.get_input_entity(PeerChannel(group_id)), "group lookup",
    )
    return client, peer


async def _forum_topics(client, peer, query=None):
    from telethon.tl.functions.messages import GetForumTopicsRequest

    offset_date = None
    offset_id = offset_topic = 0
    seen = set()
    while True:
        request = GetForumTopicsRequest(
            peer=peer, q=query, offset_date=offset_date,
            offset_id=offset_id, offset_topic=offset_topic, limit=100,
        )
        result = await _tg_scraper_call(lambda: client(request), "topic lookup")
        topics = [topic for topic in result.topics if hasattr(topic, "title")]
        for topic in topics:
            if topic.id not in seen:
                yield topic
        seen.update(topic.id for topic in result.topics)
        if not result.topics or len(seen) >= result.count:
            return
        if not topics:
            raise RuntimeError("Telegram returned no topic pagination cursor")
        last = topics[-1]
        if last.id == offset_topic:
            raise RuntimeError("Telegram topic search did not advance")
        messages = {message.id: message for message in result.messages}
        offset_id, offset_topic = last.top_message, last.id
        if getattr(result, "order_by_create_date", False):
            offset_date = last.date
        else:
            offset_date = messages[offset_id].date if offset_id in messages else last.date


async def _telegram_topic_exists(group_id: int, title: str, album_id: str = "") -> bool:
    client, peer = await _forum_peer(group_id)
    title = telegram_topic_title(title)
    async for topic in _forum_topics(client, peer, album_id or title[:64].rstrip()):
        original = topic.title
        number = TOPIC_NUMBER_SUFFIX.search(original) or TOPIC_NUMBER.match(original)
        topic_title = original
        if number:
            topic_title = original[:number.start()] + original[number.end():]
        if album_id:
            if topic_title.endswith(f" [{album_id}]"):
                return True
            continue
        existing = telegram_topic_title(topic_title).casefold()
        expected = telegram_topic_title(title, limit=TOPIC_TITLE_LIMIT - (len(original) - len(topic_title))).casefold()
        if existing == expected or telegram_topic_title(original).casefold() == title.casefold():
            return True
    return False


async def _create_forum_topic(group_id: int, title: str, album_id: str = "") -> int | None:
    """Create a topic without an artificial numeric prefix or suffix."""
    from telethon.tl.functions.messages import CreateForumTopicRequest

    client, peer = await _forum_peer(group_id)
    topic_title = telegram_topic_title(title, album_id)
    request = CreateForumTopicRequest(peer=peer, title=topic_title, icon_color=0x6FB9F0)
    result = await _tg_scraper_call(lambda: client(request), "topic creation", publish=True)
    # The topic ID is the message ID of the first message in the topic
    for update in getattr(result, "updates", []):
        if hasattr(update, "id"):
            return update.id
        if hasattr(update, "message") and hasattr(update.message, "id"):
            return update.message.id
    return None

VIDEO_EXTS = {".mp4", ".webm", ".mov", ".mkv", ".m4v", ".avi", ".ts"}


async def _upload_big_file_resilient(client, path: Path, part_size_kb: int, progress, file_name: str):
    """Upload a large file while retrying the exact part after Telegram flood waits.

    Telethon's convenience uploader restarts the entire file when its request is
    wrapped in a retry loop.  For non-Premium accounts that can repeatedly hit
    SaveBigFilePart flood limits.  This keeps the file id and resumes the failed
    part instead.
    """
    from telethon import helpers
    from telethon.tl import functions, types

    async with helpers._FileStream(str(path)) as stream:
        file_size = stream.file_size
        part_size = int(part_size_kb * 1024)
        part_count = (file_size + part_size - 1) // part_size
        file_id = helpers.generate_random_long()
        for part_index in range(part_count):
            part = await helpers._maybe_await(stream.read(part_size))
            if not isinstance(part, bytes):
                raise TypeError("file stream returned non-bytes data")
            request = functions.upload.SaveBigFilePartRequest(
                file_id, part_index, part_count, part
            )
            ok = await _tg_scraper_call(
                lambda: client(request),
                f"{file_name} part {part_index + 1}/{part_count}",
                publish=True,
                attempts=10,
            )
            if not ok:
                raise RuntimeError(f"Failed to upload file part {part_index + 1}")
            if progress:
                await helpers._maybe_await(progress(min(file_size, (part_index + 1) * part_size), file_size))
    return types.InputFileBig(file_id, part_count, file_name)


def _probe_video(path: Path):
    """Return {duration, w, h} via ffprobe, or None if metadata is unavailable."""
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0",
             "-show_streams", "-show_format",
             "-of", "json", str(path)],
            capture_output=True, text=True, timeout=30,
        )
        if r.returncode != 0:
            return None
        data = json.loads(r.stdout or "{}")
        streams = data.get("streams") or []
        if not streams:
            return None
        st = streams[0]
        dur_raw = st.get("duration") or (data.get("format") or {}).get("duration")
        try:
            duration = max(0, int(round(float(dur_raw))))
        except (TypeError, ValueError):
            duration = 0
        w = int(st.get("width") or 1)
        h = int(st.get("height") or 1)
        rotation = 0.0
        for sd in st.get("side_data_list") or []:
            if "rotation" in sd:
                try:
                    rotation = float(sd["rotation"])
                except (TypeError, ValueError):
                    pass
        tags = st.get("tags") or {}
        if not rotation and tags.get("rotate"):
            try:
                rotation = float(tags["rotate"])
            except (TypeError, ValueError):
                pass
        if abs(rotation) % 180 == 90:
            w, h = h, w
        if duration <= 0 and w <= 1 and h <= 1:
            return None
        return {"duration": duration, "w": w, "h": h}
    except Exception:
        return None


def _make_video_thumb(path: Path, thumb: Path) -> bool:
    """Extract a small JPEG thumbnail (Telegram limit: 320px side)."""
    try:
        r = subprocess.run(
            ["ffmpeg", "-y", "-v", "error", "-ss", "1", "-i", str(path),
             "-frames:v", "1",
             "-vf", "scale=320:320:force_original_aspect_ratio=decrease",
             "-q:v", "6", str(thumb)],
            capture_output=True, text=True, timeout=90,
        )
        return r.returncode == 0 and thumb.exists() and thumb.stat().st_size > 0
    except Exception:
        return False


PHOTO_EXTS = {".jpg", ".jpeg", ".png", ".gif", ".webp", ".avif", ".bmp"}


def _prepare_telegram_photo(source: Path, destination: Path):
    from PIL import Image, ImageOps, UnidentifiedImageError

    try:
        image = Image.open(source)
    except UnidentifiedImageError:
        # Older Pillow builds may need FFmpeg to read formats such as AVIF.
        result = subprocess.run(
            ["ffmpeg", "-y", "-v", "error", "-i", str(source), "-frames:v", "1",
             str(destination)],
            capture_output=True, timeout=60,
        )
        if result.returncode:
            raise ValueError(f"Could not decode photo {source.name}")
        image = Image.open(destination)
    with image:
        photo = ImageOps.exif_transpose(image).convert("RGBA")
        photo.thumbnail((2560, 2560), Image.Resampling.LANCZOS)
        width, height = photo.size
        canvas = Image.new("RGB", (max(width, (height + 18) // 19),
                                   max(height, (width + 18) // 19)), "white")
        canvas.paste(photo, ((canvas.width - width) // 2, (canvas.height - height) // 2),
                     photo.getchannel("A"))
    canvas.save(destination, "JPEG", quality=90, optimize=True)


async def _upload_files_to_topic(group_id: int, topic_msg_id: int,
                                  files: list, caption: str = ""):
    with tempfile.TemporaryDirectory(prefix="tgphotos-") as directory:
        async with _tg_media_lock:
            await _upload_topic_media(group_id, topic_msg_id, files, caption, Path(directory))


async def _upload_topic_media(group_id, topic_msg_id, files, caption, photo_dir):
    from telethon.tl.types import DocumentAttributeVideo, InputMediaUploadedPhoto

    client, error = get_client()
    if error:
        raise RuntimeError(error)
    if not client.is_connected():
        await client.connect()
    entity = await _tg_scraper_call(lambda: client.get_entity(group_id), "group lookup")

    items = []
    for fpath in files:
        p = Path(fpath)
        if not p.is_file() or not p.stat().st_size:
            raise ValueError(f"Missing or empty Telegram media: {p.name}")
        is_photo = p.suffix.lower() in PHOTO_EXTS
        upload_path = p
        if is_photo:
            upload_path = photo_dir / f"{len(items):03d}-{p.stem}.jpg"
            await asyncio.to_thread(_prepare_telegram_photo, p, upload_path)

        # Real video metadata (duration/size) + thumbnail so Telegram treats it
        # as a native streamable video instead of a file needing full download.
        attributes = None
        thumb = None
        is_video = not is_photo and upload_path.suffix.lower() in VIDEO_EXTS
        if is_video:
            meta = _probe_video(upload_path)
            if meta:
                attributes = [DocumentAttributeVideo(
                    duration=meta["duration"], w=meta["w"], h=meta["h"],
                    supports_streaming=True,
                )]
                thumb = photo_dir / f"video-thumb-{len(items):03d}.jpg"
                if _make_video_thumb(upload_path, thumb):
                    push_log(f"  🎞 Video meta: {meta['w']}x{meta['h']}, {meta['duration']}s (streamable)", "info")
                else:
                    thumb.unlink(missing_ok=True)
                    thumb = None
            else:
                push_log("  ⚠ Could not read video metadata (ffprobe missing/bad file)", "warn")

        items.append({
            "path": upload_path, "video": is_video, "photo": is_photo,
            "attributes": attributes, "thumb": thumb,
        })

    total = len(items)
    if not total:
        return

    def _progress_cb(name):
        last = [0.0, -1]
        def cb(sent, total_bytes):
            now = time.time()
            pct = int(sent * 100 / total_bytes) if total_bytes else 0
            if now - last[0] >= 0.8 or pct == 100:
                last[0] = now
                s_mb = sent / (1024 * 1024)
                t_mb = total_bytes / (1024 * 1024)
                push_progress(f"📤 Telegram: {name}", pct, f"{s_mb:.1f} / {t_mb:.1f} MB")
                if pct // 25 > last[1] // 25 and pct < 100:
                    last[1] = pct
                    push_log(f"     ⏳ {name}: {pct}% ({s_mb:.1f}/{t_mb:.1f} MB)", "download")
        return cb

    async def _upload(it):
        path = it["path"]
        progress = _progress_cb(path.name)
        if path.stat().st_size > 10 * 1024 * 1024:
            return await _upload_big_file_resilient(client, path, TG_PART_KB, progress, path.name)
        return await _tg_scraper_call(
            lambda: client.upload_file(
                str(path), part_size_kb=TG_PART_KB,
                progress_callback=progress),
            path.name,
        )

    async def _send_single(it, index):
        name = it["path"].name
        push_log(f"  📤 [{index}/{total}] {name}", "download")
        handle = await _upload(it)
        media = InputMediaUploadedPhoto(file=handle) if it["photo"] else handle
        kwargs = dict(caption=caption or "", reply_to=topic_msg_id)
        if it["video"]:
            kwargs.update(
                attributes=it["attributes"],
                thumb=str(it["thumb"]) if it["thumb"] else None,
                supports_streaming=True,
            )
        await _tg_scraper_call(lambda: client.send_file(entity, media, **kwargs), name, publish=True)
        push_log(f"  ✅ Uploaded: {name}", "ok")

    async def _send_album(batch, start):
        end = start + len(batch) - 1
        label = f"photo album {start}-{end}"
        push_log(f"  📤 Album [{start}-{end}/{total}]: {len(batch)} photos", "download")
        photos = [InputMediaUploadedPhoto(file=await _upload(it)) for it in batch]
        await _tg_scraper_call(
            lambda: client.send_file(entity, photos, reply_to=topic_msg_id),
            label, publish=True,
        )
        push_log(f"  ✅ Album uploaded: {len(batch)} photos", "ok")

    try:
        i = 0
        while i < total:
            it = items[i]
            if it["photo"]:
                batch = [it]
                j = i + 1
                while j < total and items[j]["photo"] and len(batch) < TG_ALBUM_MAX:
                    batch.append(items[j])
                    j += 1
                if len(batch) > 1:
                    await _send_album(batch, i + 1)
                    i = j
                else:
                    await _send_single(it, i + 1)
                    i += 1
            else:
                await _send_single(it, i + 1)
                i += 1
    finally:
        for it in items:
            if it["thumb"]:
                it["thumb"].unlink(missing_ok=True)
        push_progress("", 0, "")

# ─── Upload a downloaded post folder to Telegram ──────────────────────────────

def tg_upload_post(post_dir: Path, title: str, group_id=None, album_id: str = ""):
    """Create topic + upload all media files from a post folder. Returns (topic_created, upload_ok)."""
    if group_id is None:
        group_id = state.get("tg_group_id")
    if not group_id or not state.get("tg_logged_in"):
        return False, False

    push_log(f"📡 Creating Telegram topic: {title}", "info")
    topic_created = False
    try:
        topic_id = tg_run(_create_forum_topic(group_id, title, album_id), timeout=None)
        if not topic_id:
            push_log("  ⚠ Could not create topic", "warn")
            return False, False
        topic_created = True
        push_log(f"  ✅ Topic created (id={topic_id})", "ok")

        # Collect all media files (skip .webp if converted .jpg already exists)
        exts = PHOTO_EXTS | VIDEO_EXTS
        files = sorted([
            f for f in post_dir.iterdir()
            if f.is_file() and f.suffix.lower() in exts
            and not (f.suffix.lower() == ".webp" and f.with_suffix(".jpg").exists())
        ])
        if not files:
            push_log("  ℹ No media files to upload", "info")
            return True, True

        push_log(f"  📤 Uploading {len(files)} file(s)…", "info")
        # No timeout: large videos can take a long time and must not be aborted
        tg_run(_upload_files_to_topic(group_id, topic_id, [str(f) for f in files]),
               timeout=None)
        push_log(f"  ✅ All files uploaded to topic", "ok")
        return True, True
    except Exception as e:
        push_log(f"  ❌ Telegram upload error: {e}", "error")
        # If the topic was created, treat as handled so we don't create duplicates.
        return topic_created, False


def tg_upload_post_streaming(post_dir: Path, title: str, download_fn, group_id=None, album_id: str = ""):
    """Download a post while a background worker uploads completed files.

    Downloaders write ``.part`` files and atomically rename them when complete,
    so the uploader never reads a partially downloaded media file.
    """
    if group_id is None:
        group_id = state.get("tg_group_id")
    if not group_id or not state.get("tg_logged_in"):
        return False, False
    topic_created = False
    upload_errors = []
    downloaded_error = []
    file_queue = queue.Queue()
    media_exts = PHOTO_EXTS | VIDEO_EXTS
    queued = set()

    try:
        push_log(f"📡 Creating Telegram topic: {title}", "info")
        topic_id = tg_run(_create_forum_topic(group_id, title, album_id), timeout=None)
        if not topic_id:
            return False, False
        topic_created = True
        push_log(f"  ✅ Topic created (id={topic_id})", "ok")

        def upload_worker():
            while True:
                item = file_queue.get()
                if item is None:
                    return
                try:
                    push_log(f"  📤 Uploading completed file: {item.name}", "download")
                    tg_run(_upload_files_to_topic(group_id, topic_id, [str(item)]), timeout=None)
                    push_log(f"  ✅ Uploaded: {item.name}", "ok")
                except Exception as exc:
                    upload_errors.append((item, exc))
                    push_log(f"  ❌ Upload failed for {item.name}: {exc}", "error")

        uploader = threading.Thread(target=upload_worker, name="telegram-uploader", daemon=True)
        uploader.start()

        def run_download():
            try:
                download_fn()
            except Exception as exc:
                downloaded_error.append(exc)

        downloader = threading.Thread(target=run_download, name="media-downloader", daemon=True)
        downloader.start()
        stable = {}
        last_activity = time.monotonic()
        finished_seen = False
        while True:
            alive = downloader.is_alive()
            if not alive and not finished_seen:
                # Give the final atomic renames a grace window after the
                # downloader thread exits, then enqueue their stable files.
                finished_seen = True
                last_activity = time.monotonic()
            if not alive and time.monotonic() - last_activity >= 1.5:
                break
            found = False
            if post_dir.exists():
                for path in post_dir.rglob("*"):
                    if not path.is_file() or path.suffix.lower() not in media_exts:
                        continue
                    key = str(path)
                    if key in queued:
                        continue
                    size = path.stat().st_size
                    previous = stable.get(key)
                    now = time.monotonic()
                    if previous and previous[0] == size and now - previous[1] >= 0.8 and size:
                        queued.add(key)
                        file_queue.put(path)
                        last_activity = now
                        found = True
                    else:
                        stable[key] = (size, now if not previous or previous[0] != size else previous[1])
            if found:
                stable = {key: value for key, value in stable.items() if key in queued or Path(key).exists()}
            time.sleep(0.35)
        downloader.join()
        file_queue.put(None)
        uploader.join()

        if downloaded_error:
            raise downloaded_error[0]
        if upload_errors:
            raise RuntimeError(f"Telegram upload failed for {upload_errors[0][0].name}")
        if not queued:
            raise RuntimeError("No downloaded media to upload")
        push_log("  ✅ Download/upload pipeline completed", "ok")
        return True, True
    except Exception as exc:
        push_log(f"  ❌ Telegram streaming error: {exc}", "error")
        return topic_created, False

# ─── Page crawlers ────────────────────────────────────────────────────────────

# Listing pages are third-party sites, several of which sit behind Cloudflare.
# A transient 5xx/timeout must not abort a whole crawl or expose Requests'
# unhelpful "Server Error: <none>" text in the browser.  Keep the retry policy
# here (rather than in every individual crawler) and temporarily cool down a
# failed host so a multi-page crawl does not hammer an unavailable origin.
_LISTING_RETRYABLE_STATUS = frozenset({
    408, 425, 429,
    500, 502, 503, 504,
    520, 521, 522, 523, 524, 525, 526, 527,
})
_LISTING_RETRY_ATTEMPTS = 2
_LISTING_FAILURE_COOLDOWN = 300  # seconds


def _fetch_listing_response(session, url: str, *, label: str, timeout: int = 15,
                            **kwargs):
    """Fetch one listing page, retrying transient upstream failures safely.

    Returns a successful response or ``None`` after logging one concise,
    actionable warning.  Cooldown is per host and stored on the worker's
    requests session, so subsequent pages/cycles skip a known-down site until
    it is worth trying again.
    """
    host = (urlsplit(url).hostname or label).lower()
    failures = getattr(session, "_desihub_listing_failures", None)
    if failures is None:
        failures = {}
        setattr(session, "_desihub_listing_failures", failures)

    now = time.monotonic()
    if failures.get(host, 0.0) > now:
        return None

    last_error = None
    last_status = None
    for attempt in range(_LISTING_RETRY_ATTEMPTS):
        try:
            response = session.get(url, timeout=timeout, **kwargs)
            status = int(response.status_code)
            if status in _LISTING_RETRYABLE_STATUS or status >= 500:
                last_status = status
                if attempt + 1 < _LISTING_RETRY_ATTEMPTS:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                break
            response.raise_for_status()
            failures.pop(host, None)
            return response
        except requests.RequestException as exc:
            last_error = exc
            response = getattr(exc, "response", None)
            last_status = getattr(response, "status_code", None)
            retryable = (
                last_status in _LISTING_RETRYABLE_STATUS
                or (last_status is not None and last_status >= 500)
                or isinstance(exc, (requests.Timeout, requests.ConnectionError))
            )
            if not retryable or attempt + 1 >= _LISTING_RETRY_ATTEMPTS:
                break
            time.sleep(1.5 * (attempt + 1))
        except (ValueError, OSError) as exc:
            last_error = exc
            if attempt + 1 < _LISTING_RETRY_ATTEMPTS:
                time.sleep(1.5 * (attempt + 1))
                continue
            break

    failures[host] = now + _LISTING_FAILURE_COOLDOWN
    if last_status in {520, 521, 522, 523, 524, 525, 526, 527}:
        reason = f"HTTP {last_status} (Cloudflare/origin unavailable)"
    elif last_status:
        reason = f"HTTP {last_status}"
    elif isinstance(last_error, requests.Timeout):
        reason = "request timed out"
    elif isinstance(last_error, requests.ConnectionError):
        reason = "connection failed"
    else:
        reason = "network request failed"
    push_log(
        f"  ⚠ {label}: {reason}; skipped for "
        f"{_LISTING_FAILURE_COOLDOWN // 60} minutes",
        "warn",
    )
    return None

def fetch_desihub_page(page, session) -> list:
    url = "https://desihub.sh/" if page == 1 else f"https://desihub.sh/page/{page}"
    response = _fetch_listing_response(session, url, label=f"desihub.sh page {page}")
    if response is None:
        return []
    try:
        slugs = list(dict.fromkeys(re.findall(r'href="(/post/[^"]+)"', response.text)))
        return [f"https://desihub.sh{s}" for s in slugs]
    except Exception as e:
        push_log(f"  ⚠ desihub.sh page {page}: could not parse listing", "warn")
        return []

def fetch_mmstown_page(page, session, forum_url: str = "") -> list:
    from bs4 import BeautifulSoup
    base = (forum_url or "").strip()
    if base:
        if not base.endswith("/"):
            base += "/"
        url = base if page == 1 else f"{base}page/{page}/"
    else:
        url = "https://mmstown.com/" if page == 1 else f"https://mmstown.com/?page={page}"
    response = _fetch_listing_response(session, url, label=f"mmstown.com page {page}")
    if response is None:
        return []
    try:
        soup = BeautifulSoup(response.text, "html.parser")
        topics = []
        for a in soup.find_all("a", href=True):
            h = a["href"].split("?")[0].split("#")[0]
            if "/topic/" in h and h.startswith("https://mmstown.com/") and h not in topics:
                topics.append(h)
        return topics
    except Exception:
        push_log(f"  ⚠ mmstown.com page {page}: could not parse listing", "warn")
        return []

def fetch_mmsbee_page(page, session) -> list:
    from bs4 import BeautifulSoup
    host = "mmsbee42.run"
    base = f"https://{host}"
    url = f"{base}/" if page == 1 else f"{base}/page/{page}/"
    response = _fetch_listing_response(session, url, label=f"{host} page {page}")
    if response is None:
        return []
    try:
        soup = BeautifulSoup(response.text, "html.parser")
        topics = []
        for art in soup.find_all("article"):
            a = art.find("a", href=True)
            if not a:
                continue
            target = urlsplit(urljoin(response.url, a["href"]))
            if target.hostname in {host, f"www.{host}"} and target.path not in {"", "/"}:
                h = target._replace(query="", fragment="").geturl().rstrip("/")
                if h not in topics:
                    topics.append(h)
        return topics
    except Exception as e:
        push_log(f"  \u26a0 {host} page {page}: could not parse listing", "warn")
        return []


def fetch_dropmms_page(page, session, forum_url: str = "") -> list:
    from bs4 import BeautifulSoup
    base = (forum_url or "").strip()
    if base:
        if not base.endswith("/"):
            base += "/"
        url = base if page == 1 else f"{base}page/{page}/"
    else:
        url = "https://dropmms.com/" if page == 1 else f"https://dropmms.com/?page={page}"
    response = _fetch_listing_response(session, url, label=f"dropmms.com page {page}")
    if response is None:
        return []
    try:
        soup = BeautifulSoup(response.text, "html.parser")
        topics = []
        for a in soup.find_all("a", href=True):
            h = a["href"].split("?")[0].split("#")[0]
            if "/topic/" in h and h.startswith("https://dropmms.com/") and h not in topics:
                topics.append(h)
        return topics
    except Exception:
        push_log(f"  \u26a0 dropmms.com page {page}: could not parse listing", "warn")
        return []


def fetch_desibabe_page(page, session) -> list:
    url = "https://desibabe.co/" if page == 1 else f"https://desibabe.co/page/{page}"
    response = _fetch_listing_response(session, url, label=f"desibabe.co page {page}")
    if response is None:
        return []
    try:
        slugs = list(dict.fromkeys(re.findall(r'href="(/post/[^"]+)"', response.text)))
        return [f"https://desibabe.co{s}" for s in slugs]
    except Exception as e:
        push_log(f"  \u26a0 desibabe.co page {page}: could not parse listing", "warn")
        return []


def fetch_hotpic_page(page, session) -> list:
    from bs4 import BeautifulSoup
    from desihub_downloader import is_hotpic_album

    # HotPic's Albums navigation points to this public feed.
    url = "https://hotpic3.cc/nsfw/"
    if page > 1:
        url += str(page)
    response = _fetch_listing_response(session, url, label=f"HotPic page {page}")
    if response is None:
        return []
    try:
        soup = BeautifulSoup(response.text, "html.parser")
        albums = {}
        for link in soup.select("a.fd-card__title[href]"):
            album = urljoin(response.url, link["href"]).split("#", 1)[0].split("?", 1)[0]
            if is_hotpic_album(album):
                albums[album.rstrip("/")] = None
        if not albums:
            push_log(f"  ⚠ HotPic page {page}: no album links found", "warn")
        return list(albums)
    except Exception as exc:
        push_log(f"  ⚠ HotPic page {page}: could not parse listing", "warn")
        return []


SHARED_POST_SITES = {
    "desiprime": ("desiprime.com", "post"),
}

XMAAL_SITE = "xmaal"


def fetch_xmaal_page(page, session) -> list:
    """Return Xmaal video post URLs from its WordPress card listing."""
    from bs4 import BeautifulSoup

    base = "https://xmaal.in"
    url = f"{base}/" if page == 1 else f"{base}/page/{page}/"
    response = _fetch_listing_response(session, url, label=f"xmaal.in page {page}")
    if response is None:
        return []
    try:
        soup = BeautifulSoup(response.text, "html.parser")
        posts = {}
        for link in soup.select("main article.vidvelo-card a.vidvelo-thumbnail-link[href]"):
            target = urlsplit(urljoin(response.url, link["href"]))
            if target.hostname in {"xmaal.in", "www.xmaal.in"} and target.path not in {"/", ""}:
                # Episode cards belong to their series landing page; the
                # landing-page scraper downloads all episodes into one topic.
                if re.search(r"(?:-|/)(?:episode|ep)[-_]?\d+/?$", target.path, re.IGNORECASE):
                    continue
                posts[f"{base}{target.path.rstrip('/')}"] = None
        return list(posts)
    except (ValueError, OSError):
        push_log(f"  ⚠ xmaal.in page {page}: could not parse listing", "warn")
        return []


def fetch_shared_post_page(site, page, session) -> list:
    from bs4 import BeautifulSoup

    host, section = SHARED_POST_SITES[site]
    base = f"https://{host}"
    url = f"{base}/" if page == 1 else f"{base}/page/{page}"
    response = _fetch_listing_response(session, url, label=f"{host} page {page}")
    if response is None:
        return []
    try:
        soup = BeautifulSoup(response.text, "html.parser")
        posts = {}
        for link in soup.select("main a[href]"):
            target = urlsplit(urljoin(response.url, link["href"]))
            if (
                target.hostname in {host, f"www.{host}"}
                and re.fullmatch(rf"/{section}/[^/]+/?", target.path)
            ):
                posts[f"{base}{target.path.rstrip('/')}"] = None
        return list(posts)
    except (ValueError, OSError):
        push_log(f"  ⚠ {host} page {page}: could not parse listing", "warn")
        return []


def fetch_erome_page(page, session) -> list:
    from bs4 import BeautifulSoup

    response = _fetch_listing_response(
        session,
        "https://www.erome.com/explore",
        label=f"Erome page {page}",
        params={"page": page} if page > 1 else None,
    )
    if response is None:
        return []
    try:
        soup = BeautifulSoup(response.text, "html.parser")
        albums = {}
        for link in soup.select("a.album-link[href]"):
            album = urlsplit(urljoin(response.url, link["href"]))
            if album.hostname in {"erome.com", "www.erome.com"} and re.fullmatch(r"/a/[A-Za-z0-9]+/?", album.path):
                albums[f"https://www.erome.com{album.path.rstrip('/')}"] = None
        return list(albums)
    except (ValueError, OSError):
        push_log(f"  ⚠ Erome page {page}: could not parse listing", "warn")
        return []


def fetch_lovexhub_page(page, session) -> list:
    from bs4 import BeautifulSoup

    url = "https://lovexhub.in/exclusive-videos/"
    response = _fetch_listing_response(
        session,
        url,
        label=f"LoveXHub page {page}",
        params={"page": page} if page > 1 else None,
    )
    if response is None:
        return []
    try:
        soup = BeautifulSoup(response.text, "html.parser")
        posts = {}
        for link in soup.select("main .card-title a[href]"):
            target = urlsplit(urljoin(response.url, link["href"]))
            if (
                target.hostname in {"lovexhub.in", "www.lovexhub.in"}
                and target.path.rstrip("/").startswith("/exclusive-videos/")
            ):
                posts[target._replace(query="", fragment="").geturl()] = None
        if not posts:
            push_log(f"  ⚠ LoveXHub page {page}: no posts found", "warn")
        return list(posts)
    except Exception as exc:
        push_log(f"  ⚠ LoveXHub page {page}: could not parse listing", "warn")
        return []


PORNPICS_HOME = "https://www.pornpics.com/"
PORNPICS_TOPIC = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")


def fetch_pornpics_page(page, session, topic) -> list:
    from bs4 import BeautifulSoup
    from desihub_downloader import HEADERS

    url = urljoin(PORNPICS_HOME, f"{topic}/")
    params = {"offset": (page - 1) * 20, "limit": 20} if page > 1 else None
    response = _fetch_listing_response(
        session,
        url,
        label=f"PornPics page {page}",
        params=params,
        headers=HEADERS,
    )
    if response is None:
        return []
    try:
        if page == 1:
            soup = BeautifulSoup(response.text, "html.parser")
            links = [link["href"] for link in soup.select("#tiles a[data-gid][href]")]
        else:
            links = [row.get("g_url") for row in response.json()]
        posts = {}
        for href in filter(None, links):
            target = urlsplit(urljoin(url, href))
            if target.hostname in {"www.pornpics.com", "pornpics.com"} and target.path.startswith("/galleries/"):
                posts[target._replace(query="", fragment="").geturl()] = None
        return list(posts)
    except (ValueError, AttributeError, TypeError, OSError):
        push_log(f"  ⚠ PornPics page {page}: could not parse listing", "warn")
        return []


@app.route("/api/pornpics/topics")
def api_pornpics_topics():
    import requests
    from bs4 import BeautifulSoup
    from desihub_downloader import HEADERS

    try:
        response = requests.get(PORNPICS_HOME, headers=HEADERS, timeout=15)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "html.parser")
        topics = {}
        for link in soup.select("#tiles a.rel-link[href]"):
            slug = link["href"].strip("/")
            if PORNPICS_TOPIC.fullmatch(slug):
                topics[slug] = link.get_text(" ", strip=True) or slug
        if not topics:
            return jsonify(error="PornPics topic list is empty"), 502
        return jsonify(topics=[{"slug": slug, "name": name} for slug, name in topics.items()])
    except requests.RequestException:
        return jsonify(error="Could not load PornPics topics. Try again."), 502


def crawl_pages(job, session) -> list:
    sites, from_page, to_page = job["sites"], job["from_page"], job["to_page"]
    all_urls = []
    mm_forum = job.get("mmstown_forum", "")
    drop_forum = job.get("dropmms_forum", "")
    for page in range(from_page, to_page + 1):
        if job["stop_flag"]: break
        push_log(f"📄 Page {page}/{to_page}…", "info")
        if "desihub" in sites:
            u = fetch_desihub_page(page, session)
            push_log(f"  desihub.sh page {page}: {len(u)} posts", "info")
            all_urls.extend(u); time.sleep(0.5)
        if "desibabe" in sites:
            u = fetch_desibabe_page(page, session)
            push_log(f"  desibabe.co page {page}: {len(u)} posts", "info")
            all_urls.extend(u); time.sleep(0.5)
        if "mmstown" in sites:
            u = fetch_mmstown_page(page, session, mm_forum)
            push_log(f"  mmstown.com page {page}: {len(u)} posts", "info")
            all_urls.extend(u); time.sleep(1.5)
        if "mmsbee" in sites:
            u = fetch_mmsbee_page(page, session)
            push_log(f"  mmsbee42.run page {page}: {len(u)} posts", "info")
            all_urls.extend(u); time.sleep(1.0)
        for site in sites:
            if site in SHARED_POST_SITES:
                u = fetch_shared_post_page(site, page, session)
                push_log(f"  {SHARED_POST_SITES[site][0]} page {page}: {len(u)} posts", "info")
                all_urls.extend(u)
        if XMAAL_SITE in sites:
            u = fetch_xmaal_page(page, session)
            push_log(f"  xmaal.in page {page}: {len(u)} posts", "info")
            all_urls.extend(u)
        if "erome" in sites:
            u = fetch_erome_page(page, session)
            push_log(f"  Erome page {page}: {len(u)} albums", "info")
            all_urls.extend(u)
        if "pornpics" in sites:
            u = fetch_pornpics_page(page, session, job["pornpics_topic"])
            push_log(f"  PornPics page {page}: {len(u)} galleries", "info")
            all_urls.extend(u)
        if "lovexhub" in sites:
            u = fetch_lovexhub_page(page, session)
            push_log(f"  LoveXHub page {page}: {len(u)} posts", "info")
            all_urls.extend(u)
        if "hotpic" in sites:
            u = fetch_hotpic_page(page, session)
            push_log(f"  HotPic page {page}: {len(u)} albums", "info")
            all_urls.extend(u)
        if "dropmms" in sites:
            u = fetch_dropmms_page(page, session, drop_forum)
            push_log(f"  dropmms.com page {page}: {len(u)} posts", "info")
            all_urls.extend(u); time.sleep(1.5)
    all_urls = list(dict.fromkeys(all_urls))
    with state_lock:
        seen = job["seen"]
        new_urls = [u for u in all_urls if u not in seen]
        job["fetched_urls"] = all_urls
    skipped = len(all_urls) - len(new_urls)
    push_log(f"✅ {len(all_urls)} found → {len(new_urls)} new, {skipped} skipped", "ok")
    return new_urls

# ─── Main scraper worker ──────────────────────────────────────────────────────

def routing_words(text):
    clean = TOPIC_DECORATIONS.sub(" ", unicodedata.normalize("NFKC", text).casefold())
    return tuple("".join(
        char if char.isalnum() or unicodedata.category(char).startswith("M") else " "
        for char in clean
    ).split())


def title_destination(title, group_names, post_key):
    words = routing_words(title)
    keywords = set(words)
    best_score = (False, 0)
    matches = []
    for group_id, name in group_names.items():
        phrase = routing_words(name)
        length = len(phrase)
        shared = len(keywords.intersection(phrase))
        if not shared:
            continue
        full_match = any(words[i:i + length] == phrase for i in range(len(words) - length + 1))
        score = (full_match, shared)
        if score >= best_score:
            if score > best_score:
                matches.clear()
                best_score = score
            matches.append(group_id)
    # Distribute fallbacks and ties while keeping each post's destination stable across runs.
    selected = max(
        matches or group_names,
        key=lambda group_id: hashlib.sha256(f"{group_id}:{post_key}".encode()).digest(),
    )
    return selected, bool(matches)


def run_scraper(job):
    auto = job["auto_mode"]
    # Each worker instruments its own downloader module for progress and cancellation.
    spec = import_util.spec_from_file_location("desihub_worker", BASE_DIR / "desihub_downloader.py")
    dl = import_util.module_from_spec(spec)
    spec.loader.exec_module(dl)
    import requests as rq

    session = rq.Session(); session.headers.update(dl.HEADERS)
    out_dir = Path(job["output_dir"])
    out_dir.mkdir(parents=True, exist_ok=True)
    if job["tg_enabled"]:
        out_dir = Path(tempfile.mkdtemp(prefix=f"scraper-{job['id']}-", dir=out_dir))
    push_log(f"📁 Output: {out_dir}", "info")

    # Patch dl helpers to emit real-time SSE logs & progress
    orig_dl = dl.download_file
    def patched_dl(url, dest, session, timeout, referer=""):
        if dest.exists():
            push_log(f"  ⏭ Skip (exists): {dest.name}", "info")
            return True
        push_log(f"  ⬇ Downloading {dest.name}…", "download")
        try:
            hdrs = dict(dl.HEADERS)
            if "/_next/image" in url:
                hdrs["Accept"] = "image/jpeg,image/png,*/*"
            if referer:
                hdrs["Referer"] = referer
            resp = session.get(url, stream=True, timeout=timeout, headers=hdrs)
            resp.raise_for_status()
            ct = resp.headers.get("content-type", "")
            if "text/html" in ct:
                push_log(f"  ⚠ Got HTML instead of media for {dest.name} — skipping", "warn")
                return False
            dest.parent.mkdir(parents=True, exist_ok=True)
            total = int(resp.headers.get("content-length", 0))
            downloaded = 0
            start_t = time.time()
            last_t = 0.0
            last_pct_milestone = -1
            partial = dest.with_name(dest.name + ".part")
            with open(partial, "wb") as f:
                for chunk in resp.iter_content(chunk_size=1024 * 64):
                    if job["stop_flag"]:
                        raise InterruptedError("Stopped by user")
                    f.write(chunk)
                    downloaded += len(chunk)
                    now = time.time()
                    if total and (now - last_t >= 0.6 or downloaded == total):
                        last_t = now
                        pct = downloaded * 100 // total
                        d_mb = downloaded / (1024 * 1024)
                        t_mb = total / (1024 * 1024)
                        spd = d_mb / max(0.1, now - start_t)
                        push_progress(f"⬇ {dest.name}", pct, f"{d_mb:.1f} / {t_mb:.1f} MB ({spd:.1f} MB/s)")
                        if pct // 25 > last_pct_milestone // 25 and pct < 100:
                            last_pct_milestone = pct
                            push_log(f"     ⏳ {dest.name}: {pct}% ({d_mb:.1f}/{t_mb:.1f} MB @ {spd:.1f} MB/s)", "download")
            os.replace(partial, dest)
            push_progress("", 0, "")
            size_mb = dest.stat().st_size / (1024 * 1024)
            push_log(f"  ✅ Saved {dest.name} ({size_mb:.2f} MB)", "ok")
            return True
        except InterruptedError:
            push_progress("", 0, "")
            dest.with_name(dest.name + ".part").unlink(missing_ok=True)
            if dest.exists():
                dest.unlink()
            raise
        except Exception as exc:
            push_progress("", 0, "")
            push_log(f"  ❌ Failed {dest.name}: {exc}", "error")
            dest.with_name(dest.name + ".part").unlink(missing_ok=True)
            if dest.exists():
                dest.unlink()
            return False
    dl.download_file = patched_dl

    orig_res = dl.resolve_imagetwist
    def patched_res(it_url, session, timeout):
        push_log(f"  🔍 Resolving {it_url}", "info")
        res = orig_res(it_url, session, timeout)
        if res:
            push_log(f"     → {res}", "info")
        else:
            push_log(f"     ⚠ Could not resolve full-res, will try thumbnail", "warn")
        return res
    dl.resolve_imagetwist = patched_res

    if hasattr(dl, "resolve_imagenimage"):
        orig_img = dl.resolve_imagenimage
        def patched_img(it_url, session, timeout):
            push_log(f"  🔍 Resolving {it_url}", "info")
            res = orig_img(it_url, session, timeout)
            if res:
                push_log(f"     → {res}", "info")
            else:
                push_log(f"     ⚠ Could not resolve full-res, will try thumbnail", "warn")
            return res
        dl.resolve_imagenimage = patched_img

    orig_ytdlp = dl.ytdlp_download
    def patched_ytdlp(vid_url, post_dir, label, referer=""):
        push_log(f"  🎬 yt-dlp: {vid_url}", "download")
        try:
            cmd = [
                "yt-dlp", "--newline", "--no-playlist", "--restrict-filenames",
                "--user-agent", dl.HEADERS["User-Agent"],
                "-o", str(post_dir / f"{label}_%(autonumber)02d.%(ext)s"),
            ]
            if referer:
                cmd.extend(["--add-header", f"Referer:{referer}"])
            cmd.append(vid_url)
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
            )
            for line in proc.stdout:
                line = line.strip()
                if not line:
                    continue
                if "[download]" in line and "%" in line:
                    m = re.search(r'(\d+(?:\.\d+)?)%', line)
                    if m:
                        push_progress(f"🎬 yt-dlp ({label})", int(float(m.group(1))), line)
                else:
                    push_log(f"     {line}", "info")
            proc.wait(timeout=300)
            push_progress("", 0, "")
            return proc.returncode == 0
        except Exception as exc:
            push_progress("", 0, "")
            push_log(f"  ⚠ yt-dlp error: {exc}", "warn")
            return False
    dl.ytdlp_download = patched_ytdlp

    def _process_one(url):
        with state_lock:
            job["current"] = url
        push_log(f"▶ Scraper {job['id']} processing: {url}", "info")
        push_status()
        status = "done"
        gid = job["groups"].get(post_site(url))
        group_lock = None
        try:
            site = post_site(url)
            if site == "hotpic":
                info = dl.scrape_hotpic_album(url, session, 30)
            elif site in {"desihub", "desibabe"} or site in SHARED_POST_SITES or site == XMAAL_SITE:
                info = dl.scrape_desihub(url, session, 30)
            elif site == "erome":
                info = dl.scrape_erome(url, session, 30)
            elif site == "pornpics":
                info = dl.scrape_pornpics(url, session, 30)
            elif site == "lovexhub":
                info = dl.scrape_lovexhub(url, session, 30)
            elif site == "mmsbee":
                info = dl.scrape_mmsbee(url, session, 30)
            else:
                info = dl.scrape_mmstown(url, session, 30)
            title = info.get("title")
            if not title or title.strip().casefold() == "unknown":
                raise RuntimeError("Could not read the post title")
            album_id = urlsplit(url).path.strip("/").split("/")[-1] if site == "hotpic" else ""
            topic_title = telegram_topic_title(title, album_id)
            push_log(f"  📝 Title: {title}", "info")
            if job["title_routing"]:
                post_key = f"hotpic:{album_id}" if album_id else url
                gid, matched = title_destination(title, job["group_names"], post_key)
                reason = "title match" if matched else "random fallback"
                push_log(f"  ✈ Telegram destination: {job['group_names'][gid]} ({reason})", "info")
            if gid:
                if not topic_title:
                    raise RuntimeError("Post title has no text after removing emoji and hashtags")
                with state_lock:
                    lock = group_locks.setdefault(gid, threading.Lock())
                while not job["stop_flag"]:
                    if lock.acquire(timeout=0.5):
                        group_lock = lock
                        break
                if job["stop_flag"]:
                    return
                if not state["tg_logged_in"]:
                    raise RuntimeError("Telegram session is unavailable")
                if tg_run(_telegram_topic_exists(gid, topic_title, album_id), timeout=None):
                    status = "skipped"
                    push_log(f"  ⏭ Telegram topic already exists in {job['group_names'][gid]}: {topic_title}", "info")
            if job["stop_flag"]:
                return
            if status != "skipped":
                post_root = out_dir / f"post-{len(job['done']) + 1}" if gid else out_dir
                post_dir = post_root / dl.sanitize_filename(topic_title if album_id else title)
                flags = job["want_image"], job["want_video"]
                def download_post():
                    if site == "hotpic":
                        dl.download_hotpic_album(info, post_dir, "hotpic", session, 30, *flags)
                    elif site in {"desihub", "desibabe"} or site in SHARED_POST_SITES or site == XMAAL_SITE:
                        dl.process_desihub(url, post_root, session, 30, *flags, info=info)
                    elif site == "erome":
                        dl.process_erome(url, post_root, session, 30, *flags, info=info)
                    elif site == "pornpics":
                        dl.process_pornpics(url, post_root, session, 30, info=info)
                    elif site == "lovexhub":
                        dl.process_lovexhub(url, post_root, session, 30, *flags, info=info)
                    elif site == "mmsbee":
                        dl.process_mmsbee(url, post_root, session, 30, *flags, info=info)
                    else:
                        dl.process_mmstown(url, post_root, session, 30, *flags, info=info)
                if gid:
                    _, upload_ok = tg_upload_post_streaming(
                        post_dir, title, download_post, group_id=gid, album_id=album_id,
                    )
                    if not upload_ok:
                        raise RuntimeError("Telegram upload did not complete")
                else:
                    download_post()
                if job["stop_flag"]:
                    return
                if gid:
                    shutil.rmtree(post_root, ignore_errors=True)
        except Exception as exc:
            push_log(f"  ❌ Scraper {job['id']}: {exc}", "error")
            status = "error"
        finally:
            if group_lock:
                group_lock.release()

        with state_lock:
            job["seen"].add(url)
            job["done"].append({"url": url, "status": status})
            if not job["tg_enabled"] and status == "done":
                state["seen"].add(url)
                save_seen(state["seen"])
        push_status()

    try:
        if auto:
            push_log("🤖 Auto mode started (one new post per selected site per cycle)", "ok")
            cycle = 0
            while not job["stop_flag"]:
                cycle += 1
                push_log(f"🔄 Auto cycle {cycle}…", "info")
                urls_this_cycle = []
                for site in list(job["sites"]):
                    if job["stop_flag"]:
                        break
                    if site == "hotpic":
                        fetched = fetch_hotpic_page(1, session)
                    elif site == XMAAL_SITE:
                        fetched = fetch_xmaal_page(1, session)
                    elif site in SHARED_POST_SITES:
                        fetched = fetch_shared_post_page(site, 1, session)
                    elif site == "erome":
                        fetched = fetch_erome_page(1, session)
                    elif site == "pornpics":
                        fetched = fetch_pornpics_page(1, session, job["pornpics_topic"])
                    elif site == "lovexhub":
                        fetched = fetch_lovexhub_page(1, session)
                    elif site == "desihub":
                        fetched = fetch_desihub_page(1, session)
                    elif site == "desibabe":
                        fetched = fetch_desibabe_page(1, session)
                    elif site == "mmsbee":
                        fetched = fetch_mmsbee_page(1, session)
                    elif site == "dropmms":
                        fetched = fetch_dropmms_page(1, session, job.get("dropmms_forum", ""))
                    else:
                        fetched = fetch_mmstown_page(1, session, job.get("mmstown_forum", ""))
                    with state_lock:
                        seen = job["seen"]
                    new = [u for u in fetched if u not in seen]
                    if new:
                        urls_this_cycle.append(new[0])
                        push_log(f"  {site}: {new[0]}", "info")
                    else:
                        push_log(f"  {site}: no new posts", "info")
                urls_this_cycle = list(dict.fromkeys(urls_this_cycle))
                if not urls_this_cycle:
                    push_log("⏳ No new posts this cycle; waiting 30s…", "info")
                    for _ in range(30):
                        if job["stop_flag"]:
                            break
                        time.sleep(1)
                    continue
                with state_lock:
                    job["queue"] = list(urls_this_cycle)
                push_status()
                for url in urls_this_cycle:
                    with state_lock:
                        if job["stop_flag"]:
                            break
                        job["queue"].pop(0)
                    _process_one(url)
                    if not job["stop_flag"]:
                        time.sleep(1.0)
                if job["stop_flag"]:
                    break
                push_log("⏳ Waiting 10s before next cycle…", "info")
                for _ in range(10):
                    if job["stop_flag"]:
                        break
                    time.sleep(1)
        else:
            push_log(f"🔍 Crawling pages {job['from_page']}–{job['to_page']}…", "ok")
            new_urls = crawl_pages(job, session)
            if not new_urls:
                push_log("🎉 Nothing new to download!", "ok")
                return
            with state_lock:
                job["queue"] = new_urls
            push_log(f"🚀 Downloading {len(new_urls)} post(s)…", "ok")
            push_status()
            while True:
                with state_lock:
                    if job["stop_flag"] or not job["queue"]:
                        break
                    url = job["queue"].pop(0)
                if job["stop_flag"]:
                    break
                _process_one(url)
                if job["stop_flag"]:
                    break
                time.sleep(1.0)
    finally:
        dl.download_file = orig_dl
        dl.resolve_imagetwist = orig_res
        if hasattr(dl, "resolve_imagenimage"):
            dl.resolve_imagenimage = orig_img
        dl.ytdlp_download = orig_ytdlp
        with state_lock:
            job["running"] = False
            job["current"] = None
            job["queue"].clear()
            job["stop_flag"] = False
            job["auto_mode"] = False
        session.close()
        if job["tg_enabled"] and not any(out_dir.iterdir()):
            out_dir.rmdir()
        push_log(f"🛑 Scraper {job['id']} finished.", "ok")
        push_status()

# ─── Flask API ────────────────────────────────────────────────────────────────

SITE_DOMAINS = {
    "desihub": "desihub.sh", "desibabe": "desibabe.co", "mmsbee": "mmsbee42.run",
    "dropmms": "dropmms.com", "mmstown": "mmstown.com", "pornpics": "pornpics.com", "erome": "erome.com",
    "xmaal": "xmaal.in",
    **{site: host for site, (host, _) in SHARED_POST_SITES.items()},
}


def post_site(url):
    host = urlsplit(url).hostname or ""
    for site, domain in SITE_DOMAINS.items():
        if host == domain or host.endswith("." + domain):
            return site
    return "hotpic"


def run_job(job):
    try:
        if job["title_routing"]:
            groups, error = tg_run(
                _tg_scraper_call(_tg_get_groups, "group discovery"), timeout=None,
            )
            if error:
                raise RuntimeError(error)
            selected = job["routing_group_ids"]
            names = {group["id"]: group["name"] for group in groups
                     if group["forum"] and group["id"] in selected}
            if names.keys() != selected:
                raise RuntimeError("A selected Telegram forum group is unavailable. Reload groups and select again.")
            with state_lock:
                job["group_names"] = names
            push_log(f"✈ Scraper {job['id']} loaded {len(names)} Telegram forum group names", "info")
            push_status()
        if not job["stop_flag"]:
            run_scraper(job)
    except Exception as exc:
        push_log(f"❌ Scraper {job['id']}: {exc}", "error")
    finally:
        with state_lock:
            job.update(running=False, current=None, queue=[], stop_flag=False)
        push_status()


@app.route("/api/start", methods=["POST"])
def api_start():
    global next_job_id
    data = request.json or {}
    sites = list(dict.fromkeys(data.get("sites", [site for site in SITE_DOMAINS if site not in {"lovexhub", "pornpics", "erome", XMAAL_SITE} and site not in SHARED_POST_SITES])))
    if not sites or set(sites) - (set(SITE_DOMAINS) | {"hotpic"}):
        return jsonify(error="Select valid scraper sites"), 400
    pornpics_topic = str(data.get("pornpics_topic", "")).strip().strip("/").lower()
    if "pornpics" in sites:
        if not PORNPICS_TOPIC.fullmatch(pornpics_topic):
            return jsonify(error="Choose a PornPics topic"), 400
        if not data.get("images", True):
            return jsonify(error="Enable Images to scrape PornPics photos"), 400
    tg_enabled = bool(data.get("tg_enabled"))
    auto_mode = bool(data.get("auto"))
    workers = data.get("workers", 1) if auto_mode else 1
    if type(workers) is not int or not 1 <= workers <= 4:
        return jsonify(error="Choose between 1 and 4 Auto workers"), 400
    workers = min(workers, len(sites))
    title_routing = bool(data.get("title_routing"))
    if title_routing and not (auto_mode and tg_enabled):
        return jsonify(error="Title routing requires Auto mode and Telegram uploads"), 400
    routing_group_ids = set()
    if title_routing:
        selected = data.get("routing_group_ids")
        if not isinstance(selected, list) or not selected or any(type(gid) is not int or gid <= 0 for gid in selected):
            return jsonify(error="Select at least one Telegram group for keyword routing"), 400
        routing_group_ids = set(selected)
    output_dir = str(Path(data.get("output", "").strip() or DEFAULT_OUT).resolve())
    from_page = max(1, int(data.get("from_page", 1)))
    to_page = min(50, int(data.get("to_page", 20)))
    override_gid = int(data.get("group_id") or 0)
    with state_lock:
        groups, group_names = {}, {}
        if tg_enabled and not state["tg_logged_in"]:
            return jsonify(error="Sign in to Telegram first"), 400
        if title_routing:
            group_names = {group["id"]: group["name"] for group in state["tg_groups"]
                           if group["forum"] and group["id"] in routing_group_ids}
            if group_names.keys() != routing_group_ids:
                return jsonify(error="Reload Telegram groups and select available forum groups"), 400
        if tg_enabled and not title_routing:
            override = next((group for group in state["tg_groups"] if group["id"] == override_gid and group["forum"]), None)
            if override_gid and not override:
                return jsonify(error="Select a Telegram forum group from the list"), 400
            for site in sites:
                if override:
                    groups[site], group_names[override_gid] = override_gid, override["name"]
                    continue
                gid = state["tg_site_groups"].get(site)
                name = state["tg_site_group_names"].get(site)
                if not gid:
                    gid, name = state["tg_group_id"], state["tg_group_name"]
                if not gid:
                    return jsonify(error=f"Select a Telegram group for {site}"), 400
                groups[site], group_names[gid] = gid, name or str(gid)
        elif not tg_enabled and any(
            job["running"] and not job["tg_enabled"] and job["output_root"] == output_dir
            for job in jobs.values()
        ):
            return jsonify(error="Choose a different output folder for another local scraper"), 400
        settings = {
            "pornpics_topic": pornpics_topic,
            "mmstown_forum": data.get("mmstown_forum", ""),
            "dropmms_forum": data.get("dropmms_forum", ""),
            "output_root": output_dir, "from_page": from_page, "to_page": to_page,
            "want_image": data.get("images", True), "want_video": data.get("videos", True),
            "tg_enabled": tg_enabled, "auto_mode": auto_mode, "title_routing": title_routing,
            "routing_group_ids": routing_group_ids,
        }
        completed = [job_id for job_id, saved in jobs.items() if not saved["running"]]
        for job_id in completed[:-19]:
            del jobs[job_id]
        new_jobs = []
        for index in range(workers):
            assigned = sites[index::workers]
            destinations = {site: groups[site] for site in assigned if site in groups}
            names = group_names.copy() if title_routing else {
                gid: group_names[gid] for gid in destinations.values()
            }
            worker_output = output_dir
            if workers > 1 and not tg_enabled:
                worker_output = str(Path(output_dir, "auto-" + "-".join(assigned)))
            job = {
                **settings, "id": next_job_id, "sites": assigned, "groups": destinations,
                "group_names": names, "output_dir": worker_output,
                "seen": set() if tg_enabled else set(state["seen"]),
                "running": True, "stop_flag": False, "done": [], "queue": [],
                "fetched_urls": [], "current": None,
            }
            jobs[next_job_id] = job
            new_jobs.append(job)
            next_job_id += 1
    for job in new_jobs:
        threading.Thread(target=run_job, args=(job,), daemon=True).start()
        push_log(f"🚀 Started scraper {job['id']}", "ok")
    push_status()
    job_ids = [job["id"] for job in new_jobs]
    return jsonify(ok=True, job_id=job_ids[0], job_ids=job_ids)


@app.route("/api/stop", methods=["POST"])
def api_stop():
    job_id = (request.get_json(silent=True) or {}).get("job_id")
    with state_lock:
        active = [job for job in jobs.values() if job["running"] and (job_id is None or job["id"] == job_id)]
        if not active:
            return jsonify(error="No matching scraper is running"), 400
        for job in active:
            job["stop_flag"] = True
    push_status()
    return jsonify(ok=True)


@app.route("/api/reset_seen", methods=["POST"])
def api_reset_seen():
    with state_lock:
        if any(job["running"] for job in jobs.values()):
            return jsonify(error="Cannot reset while running"), 400
        state["seen"].clear()
        save_seen(state["seen"])
    push_log("🗑 Seen-URL history cleared", "warn")
    push_status()
    return jsonify(ok=True)


@app.route("/api/status")
def api_status():
    with state_lock:
        return jsonify(scraper_status())

@app.route("/api/stream")
def api_stream():
    def gen():
        q = queue.Queue(maxsize=1000)
        with sub_lock:
            history_copy = list(log_history)
            subscribers.append(q)
        try:
            yield 'data: {"msg":"🔗 Live stream connected","level":"ok"}\n\n'
            for item in history_copy:
                yield f"data: {item}\n\n"
            while True:
                try:
                    yield f"data: {q.get(timeout=20)}\n\n"
                except queue.Empty:
                    yield 'data: {"ping":1}\n\n'
        finally:
            with sub_lock:
                if q in subscribers:
                    subscribers.remove(q)
    return Response(gen(), mimetype="text/event-stream",
                    headers={"Cache-Control":"no-cache","X-Accel-Buffering":"no"})

@app.route("/api/clear_log", methods=["POST"])
def api_clear_log():
    with sub_lock:
        log_history.clear()
    return jsonify({"ok": True})

# ── Telegram API ──────────────────────────────────────────────────────────────

@app.route("/api/tg/save_credentials", methods=["POST"])
def api_tg_save_creds():
    data = request.json or {}
    api_id   = str(data.get("api_id", "")).strip()
    api_hash = str(data.get("api_hash", "")).strip()
    if not api_id or not api_hash:
        return jsonify({"error": "api_id and api_hash required"}), 400
    save_tg_cfg({"api_id": api_id, "api_hash": api_hash})
    global tg_client; tg_client = None   # force re-init with new creds
    return jsonify({"ok": True})

@app.route("/api/tg/send_code", methods=["POST"])
def api_tg_send_code():
    data = request.json or {}
    phone = str(data.get("phone", "")).strip()
    if not phone: return jsonify({"error": "Phone required"}), 400
    cfg = load_tg_cfg()
    if not cfg.get("api_id"): return jsonify({"error": "Save API credentials first"}), 400
    try:
        phone_hash, err = tg_run(_tg_send_code(phone), timeout=30)
        if err: return jsonify({"error": err}), 400
        with state_lock:
            state["tg_phone"] = phone
            state["tg_phone_hash"] = phone_hash
        push_log(f"📱 Code sent to {phone}", "ok")
        return jsonify({"ok": True})
    except TimeoutError:
        msg = "Telegram connection timed out from this server. Check its outbound connection to Telegram before requesting another code."
        push_log(f"❌ Send code error: {msg}", "error")
        return jsonify(error=msg), 504
    except Exception as e:
        msg = str(e)
        # Friendly messages for common errors
        if "ApiIdInvalid" in msg or "api_id" in msg.lower():
            msg = "Invalid API ID — check my.telegram.org"
        elif "PhoneNumberInvalid" in msg:
            msg = "Invalid phone number format (use +countrycode)"
        elif "FloodWait" in msg:
            import re as _re
            secs = _re.search(r'(\d+)', msg)
            msg = f"Too many attempts — wait {secs.group(1)}s and retry"
        push_log(f"❌ Send code error: {msg}", "error")
        return jsonify({"error": msg}), 400

@app.route("/api/tg/verify_code", methods=["POST"])
def api_tg_verify_code():
    data = request.json or {}
    code = str(data.get("code", "")).strip()
    with state_lock:
        phone      = state["tg_phone"]
        phone_hash = state["tg_phone_hash"]
    if not phone or not phone_hash:
        return jsonify({"error": "Send code first"}), 400
    try:
        ok, err = tg_run(_tg_sign_in(phone, code, phone_hash))
        if err == "2FA_REQUIRED":
            return jsonify({"ok": False, "need_2fa": True})
        if err: return jsonify({"error": err}), 400
        with state_lock: state["tg_logged_in"] = True
        push_log("✅ Telegram login successful!", "ok")
        push_status()
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/tg/verify_2fa", methods=["POST"])
def api_tg_verify_2fa():
    data = request.json or {}
    password = data.get("password", "")
    try:
        ok, err = tg_run(_tg_sign_in_2fa(password))
        if err: return jsonify({"error": err}), 400
        with state_lock: state["tg_logged_in"] = True
        push_log("✅ Telegram 2FA login successful!", "ok")
        push_status()
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/tg/logout", methods=["POST"])
def api_tg_logout():
    global tg_client
    try:
        if tg_client:
            tg_run(tg_client.log_out())
        tg_client = None
        # Remove session file
        for f in Path(".").glob("tg_session*"):
            f.unlink(missing_ok=True)
    except: pass
    with state_lock:
        state["tg_logged_in"] = False
        state["tg_group_id"] = None
        state["tg_group_name"] = ""
        state["tg_groups"] = []
        state["tg_site_groups"] = {}
        state["tg_site_group_names"] = {}
    push_log("👋 Logged out of Telegram", "warn"); push_status()
    return jsonify({"ok": True})

@app.route("/api/tg/get_groups")
def api_tg_get_groups():
    if not state["tg_logged_in"]:
        return jsonify({"error": "Not logged in"}), 401
    try:
        groups, err = tg_run(_tg_get_groups())
        if err: return jsonify({"error": err}), 500
        with state_lock: state["tg_groups"] = groups
        return jsonify({"ok": True, "groups": groups})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/tg/set_group", methods=["POST"])
def api_tg_set_group():
    data = request.json or {}
    gid  = int(data.get("id", 0))
    name = str(data.get("name", ""))
    with state_lock:
        state["tg_group_id"]   = gid
        state["tg_group_name"] = name
    push_log(f"📌 Telegram group set: {name} (id={gid})", "ok"); push_status()
    return jsonify({"ok": True})

@app.route("/api/tg/set_site_group", methods=["POST"])
def api_tg_set_site_group():
    data = request.json or {}
    site = str(data.get("site", "")).strip()
    gid  = int(data.get("id", 0))
    name = str(data.get("name", ""))
    if not site:
        return jsonify({"error": "site required"}), 400
    with state_lock:
        state.setdefault("tg_site_groups", {})[site] = gid
        state.setdefault("tg_site_group_names", {})[site] = name
    push_log(f"📌 {site} → Telegram group: {name} (id={gid})", "ok")
    return jsonify({"ok": True})

@app.route("/api/tg/get_site_groups")
def api_tg_get_site_groups():
    with state_lock:
        return jsonify({"groups": state.get("tg_site_groups", {}),
                        "names": state.get("tg_site_group_names", {})})

@app.route("/api/tg/check_session")
def api_tg_check_session():
    """Check if saved session is still valid."""
    cfg = load_tg_cfg()
    if not cfg.get("api_id"): return jsonify({"logged_in": False, "has_creds": False})
    try:
        logged_in = tg_run(_tg_check_login())
        with state_lock: state["tg_logged_in"] = logged_in
        push_status()
        return jsonify({"logged_in": logged_in, "has_creds": True,
                        "api_id": cfg.get("api_id", "")})
    except Exception as e:
        return jsonify({"logged_in": False, "has_creds": True, "error": str(e)})

# ─── Main page ────────────────────────────────────────────────────────────────

HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Desihub Downloader</title>
<style>
:root{--bg:#0f1117;--sur:#1a1d27;--card:#21253a;--acc:#7c6af7;--acc2:#e94d7b;--grn:#22c55e;--yel:#facc15;--red:#ef4444;--txt:#e2e8f0;--mut:#a7b1c7;--bdr:#2d3353;--r:12px}
*{box-sizing:border-box;margin:0;padding:0}
body{background:var(--bg);color:var(--txt);font-family:'Segoe UI',system-ui,sans-serif}
header{background:var(--sur);border-bottom:1px solid var(--bdr);padding:16px max(16px,calc((100% - 952px)/2))}
header h1{font-size:1.2rem;letter-spacing:-.02em}
.wrap{max-width:980px;margin:0 auto;padding:16px 14px;display:grid;gap:14px}
/* tabs */
.tabs{display:flex;gap:4px;border-bottom:1px solid var(--bdr);margin-bottom:14px}
.tab{padding:8px 18px;border:none;background:none;color:var(--mut);cursor:pointer;font-size:.88rem;font-weight:600;border-bottom:2px solid transparent;margin-bottom:-1px;border-radius:6px 6px 0 0;transition:color .15s}
.tab.active{color:var(--acc);border-bottom-color:var(--acc)}
.tab-pane{display:none}.tab-pane.active{display:block}
/* cards */
.card{background:var(--sur);border:1px solid var(--bdr);border-radius:var(--r);padding:16px}
.card h2{font-size:.78rem;font-weight:600;color:var(--mut);text-transform:uppercase;letter-spacing:.06em;margin-bottom:14px}
/* inputs */
input[type=text],input[type=number],input[type=password],input[type=tel],select{
  background:var(--card);border:1px solid var(--bdr);border-radius:8px;color:var(--txt);
  padding:9px 12px;font-size:.87rem;font-family:inherit;width:100%;transition:border-color .2s}
input:focus,select:focus{outline:none;border-color:var(--acc)}
select option{background:var(--card)}
label{display:block;font-size:.76rem;color:var(--mut);margin-bottom:4px}
.row{display:flex;gap:10px;flex-wrap:wrap}.row>*{flex:1;min-width:140px}
/* site checkboxes */
.site-checks{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:14px}
.scb{display:flex;align-items:center;gap:7px;background:var(--card);border:1px solid var(--bdr);border-radius:8px;padding:8px 14px;cursor:pointer;user-select:none;font-size:.87rem;transition:border-color .2s}
.scb:has(input:checked){border-color:var(--acc);background:#1e1b3a}
.scb input{accent-color:var(--acc);width:14px;height:14px}
/* toggles */
.toggles{display:flex;gap:12px;flex-wrap:wrap;align-items:center}
.tog{display:flex;align-items:center;gap:6px;cursor:pointer;user-select:none;font-size:.87rem}
.tog input{accent-color:var(--acc);width:14px;height:14px}
/* buttons */
.btn-row{display:flex;gap:8px;flex-wrap:wrap;margin-top:14px}
button{padding:9px 20px;border-radius:8px;border:none;font-weight:600;font-size:.87rem;cursor:pointer;transition:opacity .15s,transform .1s}
button:active{transform:scale(.97)}
button:disabled{opacity:.4;cursor:not-allowed}
.btn-pri{background:linear-gradient(135deg,var(--acc),#9d8dfa);color:#fff}
.btn-red{background:linear-gradient(135deg,var(--acc2),#f97316);color:#fff}
.btn-sec{background:var(--card);color:var(--mut);border:1px solid var(--bdr)}
.btn-danger{background:var(--card);color:var(--red);border:1px solid var(--red)}
.btn-grn{background:var(--card);color:var(--grn);border:1px solid var(--grn)}
/* status bar */
.sbar{display:flex;align-items:center;gap:10px;flex-wrap:wrap;background:var(--card);border-radius:8px;padding:10px 14px;font-size:.83rem}
.dot{width:9px;height:9px;border-radius:50%;flex-shrink:0}
.dot.idle{background:var(--mut)}.dot.run{background:var(--grn);animation:pulse 1s infinite}.dot.stop{background:var(--yel)}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.4}}
.stt{font-weight:600}.st-url{color:var(--mut);font-size:.77rem;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;flex:1;min-width:0}
.chip{background:var(--sur);border:1px solid var(--bdr);border-radius:999px;padding:2px 10px;font-size:.72rem;color:var(--mut);white-space:nowrap}
.chip.g{border-color:var(--grn);color:var(--grn)}.chip.b{border-color:#38bdf8;color:#38bdf8}
/* log */
#logbox{background:#0a0c14;border:1px solid var(--bdr);border-radius:8px;height:300px;overflow-y:auto;padding:10px;font-family:monospace;font-size:.75rem;line-height:1.65;white-space:pre-wrap;word-break:break-word}
.li{color:#94a3b8}.lo{color:var(--grn)}.le{color:var(--red)}.lw{color:var(--yel)}.ld{color:#60a5fa}
.prog-wrap{display:none;background:var(--card);border:1px solid var(--bdr);border-radius:8px;padding:10px 12px;margin-bottom:10px}
.prog-wrap.show{display:block}
.prog-top{display:flex;justify-content:space-between;font-size:.78rem;margin-bottom:6px;gap:8px}
.prog-lbl{font-weight:600;color:var(--txt);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.prog-det{color:#60a5fa;white-space:nowrap}
.prog-bar-bg{background:#0a0c14;border-radius:999px;height:8px;overflow:hidden}
.prog-bar-fill{background:linear-gradient(90deg,var(--acc),#38bdf8);height:100%;width:0%;transition:width .25s ease}
.log-hdr{display:flex;align-items:center;justify-content:space-between;gap:10px;margin-bottom:10px;flex-wrap:wrap}
.log-hdr h2{margin-bottom:0}
.log-ctrls{display:flex;align-items:center;gap:10px;font-size:.78rem;color:var(--mut)}
.btn-xs{padding:4px 10px;font-size:.74rem;border-radius:6px;background:var(--card);color:var(--mut);border:1px solid var(--bdr)}
/* done list */
.done-list{display:flex;flex-direction:column;gap:7px;max-height:280px;overflow-y:auto}
.di{display:flex;align-items:center;gap:9px;background:var(--card);border-radius:8px;padding:9px 12px;font-size:.79rem}
.di-url{color:var(--mut);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;flex:1}
.di-site{font-size:.69rem;background:var(--sur);border:1px solid var(--bdr);border-radius:999px;padding:1px 8px;flex-shrink:0}
.di.ok{border-left:3px solid var(--grn)}.di.error{border-left:3px solid var(--red)}
.empty{color:var(--mut);font-size:.82rem;text-align:center;padding:16px}
/* tg login steps */
.step{display:none}.step.show{display:block}
.tg-status{display:flex;align-items:center;gap:10px;background:var(--card);border-radius:8px;padding:10px 14px;font-size:.87rem;margin-bottom:12px}
.tg-logged{color:var(--grn);font-weight:600}.tg-out{color:var(--mut)}
.alert{border-radius:8px;padding:10px 14px;font-size:.82rem;margin-bottom:10px}
.alert-info{background:#1e293b;border:1px solid #334155;color:#94a3b8}
.alert-warn{background:#1f1a0a;border:1px solid #713f12;color:var(--yel)}
.group-list{display:flex;flex-direction:column;gap:6px;max-height:260px;overflow-y:auto;margin-top:10px}
.group-item{display:flex;align-items:center;gap:10px;background:var(--card);border:1px solid var(--bdr);border-radius:8px;padding:10px 14px;cursor:pointer;transition:border-color .2s;font-size:.85rem}
.group-item:hover{border-color:var(--acc)}.group-item.selected{border-color:var(--grn);background:#0f201a}
.group-item .gname{flex:1;font-weight:600}.group-item .gbadge{font-size:.7rem;background:var(--sur);border:1px solid var(--bdr);padding:1px 7px;border-radius:999px;color:var(--mut)}
.group-item .gforum{font-size:.7rem;background:#1e3a1e;border:1px solid var(--grn);padding:1px 7px;border-radius:999px;color:var(--grn)}
/* divider */
hr{border:none;border-top:1px solid var(--bdr);margin:14px 0}
[hidden]{display:none!important}
:focus-visible{outline:2px solid #b7aaff;outline-offset:3px}
button,.tab,select,input[type=text],input[type=number],input[type=password],input[type=tel]{min-height:44px}
.wrap{gap:12px}
.tabs{margin-bottom:0}
.tab-pane.active{display:grid;gap:12px;min-width:0}
.card{min-width:0}
.card h2{font-size:1rem;color:var(--txt);text-transform:none;letter-spacing:0}
fieldset{border:0;min-width:0}
legend,.run-form label:not(.scb){font-size:.87rem;font-weight:600;color:var(--txt);margin-bottom:6px}
.run-form,.extra-settings{display:grid;gap:16px}
.run-form h2{margin:0;font-size:1.3rem}
.site-checks,.mode-picker,.page-grid{display:grid;gap:8px}
.site-checks{grid-template-columns:repeat(3,minmax(0,1fr));margin:0}
.mode-picker,.page-grid{grid-template-columns:repeat(2,minmax(0,1fr))}
.page-grid,.destination-row{margin-top:10px}
.page-grid>*,.destination-row>*{min-width:0}
.scb{min-height:44px;padding:8px 10px;margin:0;color:var(--txt);overflow-wrap:anywhere}
.scb input{flex:none;width:16px;height:16px}
.scb:has(input:disabled){opacity:.5;cursor:default}
.destination-row{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:8px;align-items:end}
.routing-groups{display:grid;gap:6px;max-height:220px;overflow-y:auto;padding:4px}
.routing-settings{margin-top:12px}
.text-button{padding:0;background:none;color:#c5b9ff;text-decoration:underline;font:inherit}
.field-hint{font-size:.84rem;color:var(--mut)}
summary{min-height:44px;padding:10px 0;font-weight:600;cursor:pointer}
.settings-details{border-top:1px solid var(--bdr)}
.extra-settings{padding:4px 0}
.extra-settings .btn-danger{justify-self:start}
.activity-card{padding-block:4px}
.activity-card[open]{padding-bottom:16px}
.activity-card summary{min-height:44px;align-content:center}
.start-button{justify-self:start;min-width:12rem;min-height:48px;background:#bdadff;color:#17132b}
.run-feedback{padding:8px 10px;border-radius:8px;background:var(--card);overflow-wrap:anywhere;font-size:.87rem}
.run-feedback[data-error=true]{color:#ffacb5}
.section-heading{display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:8px}
.section-heading h2{margin:0}
.sbar{gap:7px;padding:9px}
.st-url:not(:empty){flex-basis:100%}
#scraperJobs:not(:empty){margin-top:10px;display:grid;gap:8px}
.job-row{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:center;padding:9px;background:var(--card);border-radius:8px}
.job-row small{display:block;color:var(--mut);overflow-wrap:anywhere;margin-top:4px}
.job-row button{padding-inline:12px}
.di.skipped{border-left:3px solid var(--yel)}
.prog-det{white-space:normal;overflow-wrap:anywhere}
@media(max-width:520px){
  .row{flex-direction:column}
  .row>*{width:100%;min-width:0}
  .wrap{padding:10px}
  .card{padding-inline:12px}
  .tabs>.tab{flex:1}
  .site-checks{grid-template-columns:repeat(2,minmax(0,1fr))}
  .destination-row{grid-template-columns:minmax(0,1fr)}
  .start-button{width:100%}
  input[type=text],input[type=number],input[type=password],input[type=tel],select{font-size:16px}
}
@media(prefers-reduced-motion:reduce){*,*::before,*::after{animation:none!important;transition:none!important}}
</style>
</head>
<body>
<header>
  <h1>Desihub Downloader</h1>
</header>

<div class="wrap">
  <div class="tabs">
    <button class="tab active" id="scraperTab" onclick="showTab('scraper',this)">Scraper</button>
    <button class="tab" id="telegramTab" onclick="showTab('telegram',this)">Telegram</button>
  </div>

  <!-- ══════ SCRAPER TAB ══════ -->
  <div class="tab-pane active" id="tab-scraper">

    <form class="card run-form" id="runForm">
      <h2>New scrape</h2>
      <fieldset>
        <legend>Sources</legend>
        <div class="site-checks">
        <label class="scb"><input type="checkbox" id="chkD" checked> DesiHub</label>
        <label class="scb"><input type="checkbox" id="chkM" checked> MMSTown</label>
        <label class="scb"><input type="checkbox" id="chkB" checked> MMSBee</label>
        <label class="scb"><input type="checkbox" id="chkR" checked> DropMMS</label>
        <label class="scb"><input type="checkbox" id="chkE" checked> DesiBabe</label>
        <label class="scb"><input type="checkbox" id="chkH"> HotPic albums</label>
        <label class="scb"><input type="checkbox" id="chkP"> PornPics photos</label>
        <label class="scb"><input type="checkbox" id="chkErome"> Erome Explore</label>
        <label class="scb"><input type="checkbox" id="chkPrime"> DesiPrime</label>
        <label class="scb"><input type="checkbox" id="chkXmaal"> Xmaal</label>
        </div>
        <div id="pornpicsSettings" class="destination-row" hidden>
          <div>
            <label for="pornpicsTopic">PornPics topic</label>
            <select id="pornpicsTopic"><option value="">Choose a topic</option></select>
          </div>
          <button type="button" class="btn-sec" id="btnPornpicsTopics" onclick="loadPornpicsTopics()">Load topics</button>
        </div>
      </fieldset>

      <fieldset>
        <legend>Run mode</legend>
        <div class="mode-picker">
          <label class="scb"><input type="radio" name="runMode" id="chkManual" checked> One run</label>
          <label class="scb"><input type="radio" name="runMode" id="chkAuto"> Auto continuous</label>
        </div>
        <div class="page-grid" id="pageSettings">
          <div><label for="fromP">From page</label><input type="number" id="fromP" value="1" min="1" max="50"></div>
          <div><label for="toP">To page</label><input type="number" id="toP" value="20" min="1" max="50"></div>
        </div>
        <div id="workerSettings" class="page-grid" hidden>
          <div>
            <label for="autoWorkers">Parallel scrapers</label>
            <select id="autoWorkers" aria-describedby="workerHint">
              <option value="1">1 scraper</option>
              <option value="2">2 scrapers</option>
              <option value="3">3 scrapers</option>
              <option value="4">4 scrapers</option>
            </select>
            <p id="workerHint" class="field-hint">Each scraper gets different sources.</p>
          </div>
        </div>
      </fieldset>

      <fieldset>
        <legend>Destination</legend>
        <div class="mode-picker">
          <label class="scb"><input type="radio" name="delivery" id="chkLocal" checked> Save to device</label>
          <label class="scb"><input type="radio" name="delivery" id="chkTg" disabled> Telegram</label>
        </div>
        <p class="field-hint" id="telegramHint">
          <button type="button" class="text-button" onclick="showTab('telegram',$('telegramTab'))">Sign in to Telegram</button> to upload.
        </p>
        <div id="telegramSettings" class="destination-row" hidden>
          <div>
            <label for="jobGroup">Telegram group</label>
            <select id="jobGroup">
              <option value="">Use Telegram routing settings</option>
            </select>
          </div>
          <button type="button" id="btnLoadGroups" class="btn-sec" onclick="loadGroups()">Load groups</button>
        </div>
        <fieldset id="routingSettings" class="routing-settings" hidden>
          <legend>Match titles using these groups</legend>
          <div id="routingGroups" class="routing-groups">
            <p class="field-hint">Tap Load groups to choose destinations.</p>
          </div>
        </fieldset>
      </fieldset>

      <details class="settings-details">
        <summary>More settings</summary>
        <div class="extra-settings">
        <div id="mmstownSettings">
          <label for="mmstownForum">MMSTown forum</label>
          <select id="mmstownForum">
            <option value="">🏠 Homepage (Latest across all forums)</option>
            <option value="https://mmstown.com/forum/7-desi-new-videos-hd-sd/">🎬 Desi new videos hd / sd</option>
            <option value="https://mmstown.com/forum/8-desi-old-videos-hdsd/">📼 Desi Old Videos HD/SD</option>
            <option value="https://mmstown.com/forum/9-desi-new-pictures-hdsd/">🖼 Desi new pictures hd/sd</option>
            <option value="https://mmstown.com/forum/10-desi-old-pictures-hdsd/">🖼 Desi Old Pictures HD/SD</option>
            <option value="https://mmstown.com/forum/11-desi-new-semi-nude-masked-no-face-videospics/">🎭 Desi new (semi-nude | masked | no face)</option>
            <option value="https://mmstown.com/forum/12-overseas-desi-videospics/">✈️ Overseas desi videos/pics</option>
            <option value="https://mmstown.com/forum/13-desi-models-webcam-girls-lust-webmovies/">💃 Desi Models / Webcam-girls</option>
            <option value="https://mmstown.com/forum/14-live-streams-tango/">📱 Live Streams / Tango</option>
            <option value="https://mmstown.com/forum/15-world-porn-videos/">🌍 World Porn Videos</option>
            <option value="https://mmstown.com/forum/16-arab-porn-videos/">🎬 Arab Porn Videos</option>
            <option value="https://mmstown.com/forum/17-arab-porn-nude-photos/">🖼 Arab Porn Nude Photos</option>
          </select>
        </div>
        <div id="dropmmsSettings">
          <label for="dropmmsForum">DropMMS forum</label>
          <select id="dropmmsForum">
            <option value="">🏠 Homepage (Latest across all forums)</option>
            <option value="https://dropmms.com/forum/2-desi-new-videoz-hd-sd/">🎬 Desi new videos hd / sd</option>
            <option value="https://dropmms.com/forum/3-desi-new-pictures-hd-sd-%F0%9F%93%B8/">🖼 Desi new pictures hd / sd</option>
            <option value="https://dropmms.com/forum/31-desi-old-videoz-hd-sd/">📼 Desi old videos hd / sd</option>
            <option value="https://dropmms.com/forum/32-desi-old-picture-hd-sd-%F0%9F%93%B8/">🖼 Desi old pictures hd / sd</option>
            <option value="https://dropmms.com/forum/4-desi-new-semi-nude-masked-no-face-videos-pics/">🎭 Desi new (semi-nude | masked | no face)</option>
            <option value="https://dropmms.com/forum/5-overseas-desi-videoss-pics/">✈️ Overseas desi videos / pics</option>
            <option value="https://dropmms.com/forum/6-desi-models-webcam-girls-lust-web-moviess-here/">💃 Desi Models / Webcam-girls</option>
            <option value="https://dropmms.com/forum/21-live-streams-tango-instagram-onlyfans/">📱 Live Streams / Tango / OnlyFans</option>
            <option value="https://dropmms.com/forum/20-onlyfans-exclusive-leaks-%F0%9F%92%8E/">💎 OnlyFans Exclusive Leaks</option>
            <option value="https://dropmms.com/forum/27-lesbian-gay-porn-video-photo-collection/">👩‍❤️‍👩 Lesbian / Gay collection</option>
          </select>
        </div>
          <div>
            <label for="outDir">Output folder</label>
            <input type="text" id="outDir" value="{{ out }}">
          </div>
          <fieldset>
            <legend>Media</legend>
            <div class="mode-picker">
              <label class="scb"><input type="checkbox" id="chkImg" checked> Images</label>
              <label class="scb"><input type="checkbox" id="chkVid" checked> Videos</label>
            </div>
          </fieldset>
          <button type="button" class="btn-danger" onclick="resetSeen()" id="btnReset">Reset local history</button>
        </div>
      </details>
      <p id="runFeedback" class="run-feedback" role="status" hidden></p>
      <button type="submit" class="btn-pri start-button" id="btnStart">Start scraper</button>
    </form>

    <div class="card">
      <div class="section-heading">
        <h2>Scraper status</h2>
        <button type="button" class="btn-danger" id="btnStop" onclick="stopScraper()" hidden>Stop all</button>
      </div>
      <div class="sbar">
        <div class="dot idle" id="dot"></div>
        <span class="stt" id="stTxt">Idle</span>
        <span class="chip" id="cQ">Queue: 0</span>
        <span class="chip g" id="cSeen">Seen: 0</span>
        <span class="chip b" id="cFetch">Fetched: 0</span>
        <span class="chip" id="cTg">TG: —</span>
        <span class="st-url" id="stUrl"></span>
      </div>
      <div id="scraperJobs"></div>
    </div>

    <details class="card activity-card">
      <summary>Post history</summary>
      <div class="done-list" id="doneList"><div class="empty">Nothing yet.</div></div>
    </details>
  </div>

  <!-- ══════ TELEGRAM TAB ══════ -->
  <div class="tab-pane" id="tab-telegram">

    <!-- Current status -->
    <div class="card">
      <h2>🔑 Account</h2>
      <div class="tg-status" id="tgStatusBar">
        <span>⏳ Checking session…</span>
      </div>

      <!-- Step 0: API Credentials -->
      <div class="step show" id="stepCreds">
        <div class="alert alert-info">
          Get your <strong>API ID</strong> and <strong>API Hash</strong> from
          <a href="https://my.telegram.org" target="_blank" style="color:var(--acc)">my.telegram.org</a>
          → App configuration. This is required to use a real user account.
        </div>
        <div class="row">
          <div><label>API ID</label><input type="text" id="apiId" placeholder="12345678"></div>
          <div><label>API Hash</label><input type="text" id="apiHash" placeholder="0abc123def…"></div>
        </div>
        <div class="btn-row">
          <button class="btn-pri" onclick="saveCreds()">💾 Save Credentials</button>
        </div>
      </div>

      <hr>

      <!-- Step 1: Phone -->
      <div class="step show" id="stepPhone">
        <div class="row">
          <div><label>Phone number (with country code)</label><input type="tel" id="phone" placeholder="+919876543210"></div>
        </div>
        <div class="btn-row">
          <button class="btn-pri" id="btnSendCode" onclick="sendCode()">📱 Send Code</button>
        </div>
      </div>

      <!-- Step 2: OTP -->
      <div class="step" id="stepOtp">
        <div class="alert alert-warn">📲 Enter the code sent to your Telegram app</div>
        <div class="row">
          <div><label>Verification Code</label><input type="text" id="otp" placeholder="12345" maxlength="8"></div>
        </div>
        <div class="btn-row">
          <button class="btn-pri" onclick="verifyCode(this)">✅ Verify Code</button>
          <button class="btn-sec" onclick="backToPhone()">← Back</button>
        </div>
      </div>

      <!-- Step 3: 2FA -->
      <div class="step" id="step2fa">
        <div class="alert alert-warn">🔐 Two-factor authentication is enabled on this account</div>
        <div class="row">
          <div><label>2FA Password</label><input type="password" id="pass2fa" placeholder="Your cloud password"></div>
        </div>
        <div class="btn-row">
          <button class="btn-pri" onclick="verify2fa(this)">🔓 Confirm Password</button>
        </div>
      </div>

      <!-- Logged in actions -->
      <div class="step" id="stepLoggedIn">
        <div class="btn-row">
          <button class="btn-grn" onclick="loadGroups()">🔄 Load Groups</button>
          <button class="btn-danger" onclick="logout()">🚪 Logout</button>
        </div>
      </div>
    </div>

    <!-- Group selector -->
    <div class="card" id="groupCard" style="display:none">
      <h2>📌 Select Target Group (must have Topics/Forum enabled)</h2>
      <div class="alert alert-info">Only supergroups with <strong>Topics</strong> feature enabled are shown. Enable it in group Settings → Topics.</div>
      <div id="groupList" class="group-list"><div class="empty">Click "Load Groups" to fetch your groups.</div></div>
      <div style="margin-top:14px">
        <h3 style="margin-bottom:6px">Per-site groups (optional)</h3>
        <div class="alert alert-info">Leave a site on the default group, or assign a different target group per scraper.</div>
        <div id="siteGroupList"></div>
      </div>
    </div>

  </div>

  <!-- ══════ ALWAYS-VISIBLE LIVE LOG ══════ -->
  <details class="card activity-card">
    <summary>Live log</summary>
    <div class="log-hdr">
      <div class="log-ctrls">
        <label class="tog" style="margin:0;font-size:.76rem"><input type="checkbox" id="chkAutoScroll" checked> Auto-scroll</label>
        <button class="btn-xs" onclick="clearLog()">🗑 Clear Log</button>
      </div>
    </div>
    <div class="prog-wrap" id="progWrap">
      <div class="prog-top">
        <span class="prog-lbl" id="progLbl">Working…</span>
        <span class="prog-det" id="progDet">0%</span>
      </div>
      <div class="prog-bar-bg"><div class="prog-bar-fill" id="progFill"></div></div>
    </div>
    <div id="logbox"></div>
  </details>

</div>

<script>
const $ = id => document.getElementById(id);
let selectedGroupId = null, selectedGroupName = '', renderedJobs = '';

// ── Tabs ───────────────────────────────────────────────────────────────────
function showTab(name, el) {
  document.querySelectorAll('.tab-pane').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
  $('tab-'+name).classList.add('active');
  if (el) el.classList.add('active');
}

// ── SSE ────────────────────────────────────────────────────────────────────
function connectSSE() {
  const es = new EventSource('/api/stream');
  es.onmessage = e => {
    const d = JSON.parse(e.data);
    if (d.ping) return;
    if (d.msg) appendLog(d.msg, d.level||'info', d.ts);
    if (d.progress) applyProgress(d.progress);
    if (d.status) applyStatus(d.status);
  };
  es.onerror = () => { es.close(); setTimeout(connectSSE, 3000); };
}
connectSSE();

// ── Progress & Log ─────────────────────────────────────────────────────────
function applyProgress(p) {
  const wrap = $('progWrap');
  if (!p || !p.label) {
    wrap.classList.remove('show');
    return;
  }
  wrap.classList.add('show');
  $('progLbl').textContent = p.label;
  $('progDet').textContent = (p.pct||0) + '%' + (p.detail ? ' · ' + p.detail : '');
  $('progFill').style.width = Math.min(100, Math.max(0, p.pct||0)) + '%';
}

function appendLog(msg, level, ts) {
  const b = $('logbox'), d = document.createElement('div');
  d.className = {info:'li',ok:'lo',error:'le',warn:'lw',download:'ld'}[level]||'li';
  const timeStr = ts || new Date().toLocaleTimeString();
  d.textContent = '[' + timeStr + '] ' + msg;
  b.appendChild(d);
  while (b.children.length > 800) b.removeChild(b.firstChild);
  if ($('chkAutoScroll').checked) b.scrollTop = b.scrollHeight;
}

async function clearLog() {
  $('logbox').innerHTML = '';
  await api('/api/clear_log');
}

// ── Status ─────────────────────────────────────────────────────────────────
function applyStatus(s) {
  $('dot').className = 'dot '+(s.running?'run':'idle');
  $('stTxt').textContent = s.running ? 'Running…' : 'Idle';
  $('stUrl').textContent = s.current || '';
  $('cQ').textContent    = 'Queue: '+s.queue_len;
  $('cSeen').textContent  = 'Seen: '+(s.seen_count||0);
  $('cFetch').textContent = 'Fetched: '+(s.fetched_count||0);
  $('cTg').textContent    = s.tg_enabled ? 'Telegram enabled' : 'Telegram off';
  const jobs = s.jobs || [];
  const snapshot = JSON.stringify(jobs);
  if (snapshot !== renderedJobs) {
    renderedJobs = snapshot;
    const rows = $('scraperJobs');
    rows.replaceChildren();
    for (const job of jobs) {
      const row = document.createElement('div');
      row.className = 'job-row';
      const details = document.createElement('div');
      const heading = document.createElement('strong');
      heading.textContent = `Scraper ${job.id} · ${job.queue_len} queued`;
      const desc = document.createElement('small');
      const sources = job.sites.map(site => SITE_LABELS[site] || site).join(', ');
      desc.textContent = job.groups.length ? `${sources} · ${job.groups.join(', ')}` : sources;
      details.append(heading, desc);
      const stop = document.createElement('button');
      stop.className = 'btn-danger';
      stop.textContent = job.stopping ? 'Stopping…' : 'Stop';
      stop.disabled = job.stopping;
      stop.onclick = () => stopScraper(job.id);
      row.append(details, stop);
      rows.appendChild(row);
    }
  }
  $('btnStop').hidden = !s.running;
  $('btnReset').disabled  = s.running;
  // Don't reset login UI while user is mid-flow
  if (s.tg_logged_in) showLoggedIn(); else showLoggedOut();
  renderDone(s.done||[]);
}

function renderDone(items) {
  const list = $('doneList');
  if (!items.length) { list.innerHTML='<div class="empty">Nothing yet.</div>'; return; }
  list.innerHTML = '';
  [...items].reverse().forEach(item => {
    const icon = item.status==='done'?'✅':item.status==='skipped'?'⏭':'❌';
    const d = document.createElement('div');
    d.className = 'di ' + (item.status === 'done' ? 'ok' : item.status);
    const state = document.createElement('span');
    state.textContent = icon;
    const url = document.createElement('span');
    url.className = 'di-url';
    url.title = item.url;
    url.textContent = item.url;
    const site = document.createElement('span');
    site.className = 'di-site';
    try { site.textContent = new URL(item.url).hostname; } catch { site.textContent = 'Source'; }
    d.append(state, url, site);
    list.appendChild(d);
  });
}

// ── Scraper actions ────────────────────────────────────────────────────────
async function api(path, body) {
  const r = await fetch(path,{method:'POST',headers:{'Content-Type':'application/json'},body:body?JSON.stringify(body):null});
  return r.json();
}

function syncScraperFields() {
  const auto = $('chkAuto').checked;
  $('pageSettings').hidden = auto;
  $('workerSettings').hidden = !auto;
  for (const id of ['fromP', 'toP']) $(id).disabled = auto;
  $('mmstownSettings').hidden = !$('chkM').checked;
  $('dropmmsSettings').hidden = !$('chkR').checked;
  $('telegramHint').hidden = !$('chkTg').disabled;
  $('telegramSettings').hidden = !$('chkTg').checked;
  $('pornpicsSettings').hidden = !$('chkP').checked;
  const useTelegram = $('chkTg').checked;
  $('routingSettings').hidden = !useTelegram || !auto;
  $('jobGroup').disabled = useTelegram && auto && selectedRoutingGroups().length > 0;
}

async function loadPornpicsTopics() {
  const button = $('btnPornpicsTopics');
  if (button.disabled) return;
  button.disabled = true;
  button.textContent = 'Loading…';
  try {
    const data = await fetch('/api/pornpics/topics').then(r => r.json());
    if (data.error) { showRunFeedback(data.error, true); return; }
    const select = $('pornpicsTopic');
    const previous = select.value;
    select.replaceChildren(new Option('Choose a topic', ''));
    for (const topic of data.topics) select.add(new Option(topic.name, topic.slug));
    if ([...select.options].some(option => option.value === previous)) select.value = previous;
  } catch {
    showRunFeedback('Could not load PornPics topics. Try again.', true);
  } finally {
    button.disabled = false;
    button.textContent = 'Load topics';
  }
}

$('chkP').addEventListener('change', () => {
  if ($('chkP').checked && $('pornpicsTopic').options.length === 1) loadPornpicsTopics();
});

function selectedRoutingGroups() {
  return [...$('routingGroups').querySelectorAll('input')]
    .filter(input => input.checked).map(input => Number(input.value));
}

function showRunFeedback(message, error = false) {
  const feedback = $('runFeedback');
  feedback.textContent = message;
  feedback.dataset.error = String(error);
  feedback.hidden = !message;
}

$('runForm').addEventListener('change', syncScraperFields);
$('runForm').addEventListener('submit', event => {
  event.preventDefault();
  startScraper();
});
syncScraperFields();

async function startScraper() {
  const sources = {chkD:'desihub', chkM:'mmstown', chkB:'mmsbee', chkR:'dropmms', chkE:'desibabe', chkH:'hotpic', chkP:'pornpics', chkErome:'erome', chkPrime:'desiprime', chkXmaal:'xmaal'};
  const sites = Object.keys(sources).filter(id => $(id).checked).map(id => sources[id]);
  const auto = $('chkAuto').checked;
  const from = +$('fromP').value;
  const to = +$('toP').value;
  if (!sites.length) { showRunFeedback('Select at least one source.', true); return; }
  if (!$('chkImg').checked && !$('chkVid').checked) {
    showRunFeedback('Select images or videos under More settings.', true);
    return;
  }
  if (!auto && (from < 1 || to < from)) {
    showRunFeedback('Enter a page range with the last page at or after the first.', true);
    return;
  }
  const tgOn = $('chkTg').checked;
  const destination = tgOn ? $('jobGroup').value : '';
  const routingGroupIds = auto && tgOn ? selectedRoutingGroups() : [];
  const titleRouting = routingGroupIds.length > 0;
  const button = $('btnStart');
  button.disabled = true;
  button.textContent = 'Starting…';
  showRunFeedback('');
  try {
    const d = await api('/api/start', {
      auto, sites, workers: +$('autoWorkers').value,
      pornpics_topic: $('pornpicsTopic').value, mmstown_forum: $('mmstownForum').value,
      dropmms_forum: $('dropmmsForum').value, from_page: from, to_page: to,
      output: $('outDir').value.trim(), images: $('chkImg').checked,
      videos: $('chkVid').checked, tg_enabled: tgOn,
      group_id: titleRouting ? 0 : +destination, title_routing: titleRouting,
      routing_group_ids: titleRouting ? routingGroupIds : [],
    });
    if (d.error) showRunFeedback(d.error, true);
    else if (d.job_ids.length > 1) showRunFeedback(`Started ${d.job_ids.length} scrapers.`);
    else showRunFeedback(`Scraper ${d.job_id} started.`);
  } catch {
    showRunFeedback('Could not reach the scraper. Try again.', true);
  } finally {
    button.disabled = false;
    button.textContent = 'Start scraper';
  }
}
async function stopScraper(jobId){ await api('/api/stop', jobId ? {job_id: jobId} : {}); }
async function resetSeen(){
  if(!confirm('Reset seen-URL history?')) return;
  await api('/api/reset_seen');
}

// ── Telegram ───────────────────────────────────────────────────────────────
function showStep(id) {
  ['stepCreds','stepPhone','stepOtp','step2fa','stepLoggedIn'].forEach(s=>{
    const el=$('tab-telegram').querySelector('#'+s);
    if(el) el.classList.remove('show');
  });
  const el = $(id); if(el) el.classList.add('show');
}

// loginStep: 'phone' | 'otp' | 'twofa' | 'done'
let loginStep = 'phone';

function showLoggedIn() {
  loginStep = 'done';
  $('tgStatusBar').innerHTML = '<span class="tg-logged">✅ Logged in</span>';
  showStep('stepLoggedIn');
  $('groupCard').style.display = 'block';
  $('stepCreds').classList.add('show');
  $('chkTg').disabled = false;
  syncScraperFields();
}
function showLoggedOut() {
  // Don't reset UI if user is mid-flow entering OTP or 2FA
  if (loginStep === 'otp' || loginStep === 'twofa') return;
  loginStep = 'phone';
  $('tgStatusBar').innerHTML = '<span class="tg-out">Not logged in</span>';
  showStep('stepPhone');
  $('stepCreds').classList.add('show');
  $('chkTg').disabled = true;
  $('chkLocal').checked = true;
  syncScraperFields();
}
function backToPhone(){
  loginStep = 'phone';
  $('otp').value = '';
  showStep('stepPhone');
  $('stepCreds').classList.add('show');
}

function showInlineError(msg) {
  let err = document.getElementById('inlineErr');
  if (!err) {
    err = document.createElement('div');
    err.id = 'inlineErr';
    err.style.cssText = 'background:#2a1010;border:1px solid #ef4444;border-radius:8px;padding:9px 14px;color:#ef4444;font-size:.83rem;margin-bottom:10px';
    $('stepOtp').prepend(err);
  }
  err.textContent = '❌ ' + msg;
  err.style.display = 'block';
}
function clearInlineError() {
  const err = document.getElementById('inlineErr');
  if (err) err.style.display = 'none';
}

async function saveCreds() {
  const d = await api('/api/tg/save_credentials',{api_id:$('apiId').value, api_hash:$('apiHash').value});
  if(d.ok) appendLog('💾 Credentials saved','ok');
  else appendLog('❌ '+d.error,'error');
}

async function sendCode() {
  const phone = $('phone').value.trim();
  if (!phone) return;
  $('btnSendCode').disabled = true; $('btnSendCode').textContent = 'Sending…';
  const d = await api('/api/tg/send_code',{phone});
  $('btnSendCode').disabled = false; $('btnSendCode').textContent = '📱 Send Code';
  if (d.ok) {
    loginStep = 'otp';   // lock step tracker BEFORE any status poll fires
    appendLog('📱 Code sent to '+phone,'ok');
    clearInlineError();
    $('otp').value = '';
    $('stepCreds').classList.add('show');
    showStep('stepOtp');
  } else {
    appendLog('❌ '+d.error,'error');
  }
}

async function verifyCode(btn) {
  btn.disabled = true; btn.textContent = 'Verifying…';
  const d = await api('/api/tg/verify_code',{code:$('otp').value.trim()});
  btn.disabled = false; btn.textContent = '✅ Verify Code';
  clearInlineError();
  if (d.need_2fa) {
    loginStep = 'twofa';
    showStep('step2fa');
    $('stepCreds').classList.add('show');
  } else if (d.ok) {
    showLoggedIn();
  } else {
    showInlineError(d.error || 'Wrong code, please try again');
    $('otp').select();
  }
}

async function verify2fa(btn) {
  btn.disabled = true; btn.textContent = 'Verifying…';
  const d = await api('/api/tg/verify_2fa',{password:$('pass2fa').value});
  btn.disabled = false; btn.textContent = '🔓 Confirm Password';
  if (d.ok) showLoggedIn();
  else appendLog('❌ '+d.error,'error');
}

async function logout() {
  if (!confirm('Logout from Telegram?')) return;
  await api('/api/tg/logout'); showLoggedOut();
  renderRunGroups([]);
  $('groupCard').style.display='none'; $('groupList').innerHTML='<div class="empty">Click "Load Groups" after login.</div>';
  selectedGroupId=null; selectedGroupName='';
}

function renderRunGroups(groups) {
  const list = $('routingGroups');
  const checked = new Set(selectedRoutingGroups());
  const picker = $('jobGroup');
  const value = picker.value;
  picker.replaceChildren(new Option('Use Telegram routing settings', ''));
  list.replaceChildren();
  for (const group of groups.filter(group => group.forum)) {
    picker.add(new Option(group.name, group.id));
    const label = document.createElement('label');
    label.className = 'scb';
    const checkbox = document.createElement('input');
    checkbox.type = 'checkbox';
    checkbox.value = String(group.id);
    checkbox.checked = checked.has(group.id);
    label.append(checkbox, document.createTextNode(group.name));
    list.appendChild(label);
  }
  if (!list.children.length) {
    const hint = document.createElement('p');
    hint.className = 'field-hint';
    hint.textContent = 'Tap Load groups to choose destinations.';
    list.appendChild(hint);
  }
  if ([...picker.options].some(option => option.value === value)) picker.value = value;
  syncScraperFields();
}

async function loadGroups() {
  $('groupList').innerHTML='<div class="empty">⏳ Loading groups…</div>';
  const d = await fetch('/api/tg/get_groups').then(r=>r.json()).catch(()=>({error:'Could not load Telegram groups. Try again.'}));
  if (d.error) {
    appendLog('❌ '+d.error,'error');
    if ($('tab-scraper').classList.contains('active')) showRunFeedback(d.error, true);
    return;
  }
  const groups = d.groups || [];
  renderRunGroups(groups);
  if (!groups.length) { $('groupList').innerHTML='<div class="empty">No supergroups found.</div>'; return; }
  $('groupList').innerHTML='';
  groups.forEach(g => {
    const div = document.createElement('div');
    div.className = 'group-item'+(selectedGroupId===g.id?' selected':'');
    const name = document.createElement('span');
    name.className = 'gname';
    name.textContent = g.name;
    const badge = document.createElement('span');
    badge.className = g.forum ? 'gforum' : 'gbadge';
    badge.textContent = g.forum ? '✅ Topics' : 'No topics';
    div.append(name, badge);
    div.onclick = () => selectGroup(g.id, g.name, div);
    $('groupList').appendChild(div);
  });

  // Per-site group selectors
  const sg = await fetch('/api/tg/get_site_groups').then(r=>r.json()).catch(()=>({groups:{},names:{}}));
  renderSiteGroups(groups, sg.groups||{});
}

const SITE_LABELS = {desihub:'desihub.sh', mmstown:'mmstown.com', mmsbee:'mmsbee42.run', dropmms:'dropmms.com', desibabe:'desibabe.co', hotpic:'HotPic albums', pornpics:'PornPics', erome:'Erome', desiprime:'DesiPrime', xmaal:'Xmaal'};
function renderSiteGroups(groups, saved) {
  const box = $('siteGroupList');
  if (!box) return;
  box.innerHTML = '';
  Object.keys(SITE_LABELS).forEach(site => {
    const row = document.createElement('div');
    row.className = 'row';
    row.style.alignItems = 'center';
    row.style.marginTop = '6px';
    const lab = document.createElement('div');
    lab.textContent = SITE_LABELS[site];
    lab.style.minWidth = '120px';
    const sel = document.createElement('select');
    sel.style.flex = '1';
    const defOpt = document.createElement('option');
    defOpt.value = '';
    defOpt.textContent = 'Default group';
    sel.appendChild(defOpt);
    groups.forEach(g => {
      const opt = document.createElement('option');
      opt.value = g.id;
      opt.textContent = g.name;
      sel.appendChild(opt);
    });
    if (saved && saved[site]) sel.value = saved[site];
    sel.onchange = async () => {
      const id = sel.value ? parseInt(sel.value) : 0;
      const g = groups.find(x => String(x.id) === String(sel.value));
      const name = g ? g.name : '';
      await api('/api/tg/set_site_group', {site, id, name});
    };
    row.appendChild(lab);
    row.appendChild(sel);
    box.appendChild(row);
  });
}

async function selectGroup(id, name, el) {
  document.querySelectorAll('.group-item').forEach(e=>e.classList.remove('selected'));
  el.classList.add('selected');
  selectedGroupId = id; selectedGroupName = name;
  await api('/api/tg/set_group',{id, name});
  appendLog(`📌 Group selected: ${name}`,'ok');
}

// ── Init: check session ────────────────────────────────────────────────────
(async()=>{
  const d = await fetch('/api/tg/check_session').then(r=>r.json());
  if (d.has_creds) $('apiId').value = d.api_id||'';
  if (d.logged_in) showLoggedIn();
  else showLoggedOut();
  const s = await fetch('/api/status').then(r=>r.json());
  applyStatus(s);
})();

// Fallback poll
setInterval(async()=>{
  try{ applyStatus(await fetch('/api/status').then(r=>r.json())); }catch{}
},6000);
</script>
</body>
</html>
"""

@app.route("/")
def index():
    return render_template_string(HTML, out=DEFAULT_OUT)

if __name__ == "__main__":
    print("=" * 56)
    print("  Desihub & MMSTown → Telegram Uploader  v4")
    print("  Open: http://localhost:5001")
    print("=" * 56)
    app.run(host="0.0.0.0", port=5001, debug=False, threaded=True)

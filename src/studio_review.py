"""Studio review: Ather's approval loop for the content studio, over Telegram.

Every draft (a song take or a video) goes through the same three buttons:

    ✅ Approve   🔁 Redo   ❌ Reject

Flow
- Claude drops a JSON ticket into content_studio\\outbox\\<job_id>.json:
    {"job_id": "der_se_sahi_take1", "stage": "song" | "video", "song_id": "der_se_sahi",
     "kind": "audio" | "video" | "document", "file": "D:\\...\\der_se_sahi_take1_00001.mp3",
     "title": "...", "performer": "Ather khan", "caption": "...",
     "publish": {...}}            # video tickets only, see below
  Every 30 s each ticket is sent to ADMIN_CHAT_ID and moved to outbox\\sent\\.

- Reject -> asks "delete permanently?" -> Yes deletes the media file and moves the ticket to
  rejected\\. No keeps everything.
- Redo   -> the bot asks what to fix; Ather's next text (or a reply to the draft) is saved to
  feedback\\<job_id>.json as {"decision": "redo", "note": ...}. Claude re-renders from it.
- Approve (song)  -> audio copied to approved\\songs\\<song_id>\\, other pending takes of the same
  song are marked superseded, and a video job is queued in queue\\<song_id>_video.json.
- Approve (video) -> video moved to ready\\<job_id>\\video.mp4 with meta.json (from "publish"),
  plus a DistroKid pack for the song in ready\\distrokid\\<song_id>\\ (manual upload).

Publisher (background thread, every 5 min)
- Uploads each ready item to YouTube, one per posting window (YOUTUBE_POSTING_WINDOWS, default
  11,15,19), as a scheduled private video that goes public at its slot. The channel's token
  comes from config\\studio_channels.json, e.g. {"markaz": "token.json", "ai_with_ather": "token_ai.json"}.
  Without a mapping, or with a token that needs a browser login, nothing is uploaded and Ather
  is told why. Uploaded items move to published\\.
- "publish" block for video tickets:
    {"channel": "markaz", "title": "...", "description": "...", "tags": ["..."],
     "category_id": "10", "platforms": ["youtube"]}

Commands: /studio (status), /studio_channels (which token is which YouTube channel).
"""

import asyncio
import glob
import json
import logging
import os
import re
import shutil
import threading
import time
from datetime import datetime, timedelta
from types import SimpleNamespace

from telegram import Bot, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import ApplicationHandlerStop, CallbackQueryHandler, CommandHandler, ContextTypes

try:
    from src import studio_registry as registry
except ImportError:  # running from inside src/
    import studio_registry as registry

VIDEO_FORMATS = {
    "v": ("9:16 full song", ["9x16"]),
    "h": ("16:9 full song", ["16x9"]),
    "b": ("both 9:16 and 16:9", ["9x16", "16x9"]),
    "s": ("Shorts only", ["shorts"]),
}

STUDIO_DIR = os.getenv("STUDIO_DIR", r"E:\AI\content_studio")
OUTBOX = os.path.join(STUDIO_DIR, "outbox")
SENT = os.path.join(OUTBOX, "sent")
FEEDBACK = os.path.join(STUDIO_DIR, "feedback")
REJECTED = os.path.join(STUDIO_DIR, "rejected")
APPROVED_SONGS = os.path.join(STUDIO_DIR, "approved", "songs")
QUEUE = os.path.join(STUDIO_DIR, "queue")
READY = os.path.join(STUDIO_DIR, "ready")
DISTROKID = os.path.join(READY, "distrokid")
PUBLISHED = os.path.join(STUDIO_DIR, "published")
LYRICS_DIRS = [os.path.join(STUDIO_DIR, "assets", "lyrics"), os.path.join(STUDIO_DIR, "inbox", "songs")]

BOT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHANNELS_FILE = os.path.join(BOT_ROOT, "config", "studio_channels.json")

POLL_SECONDS = 30
PUBLISH_POLL_SECONDS = 300
MAX_UPLOAD_ATTEMPTS = 3


def _int_env(name, default):
    try:
        return int(os.getenv(name, str(default)).strip())
    except ValueError:
        return default


POSTING_WINDOWS = sorted(
    h for h in (int(x) for x in re.findall(r"\d+", os.getenv("YOUTUBE_POSTING_WINDOWS", "11,15,19")))
    if 0 <= h <= 23
) or [11, 15, 19]
MIN_LEAD_MINUTES = _int_env("YOUTUBE_MIN_PUBLISH_LEAD_MINUTES", 60)

_publish_lock = threading.Lock()
REDO_NOTE_HOOK = None  # set by src/studio_remote.py: hands typed redo notes to the Studio engine (Claude task)


# ---------------------------------------------------------------- helpers

def _admin_chat_id():
    raw = os.getenv("ADMIN_CHAT_ID", "").strip()
    return int(raw) if raw.lstrip("-").isdigit() else None


def _ensure_dirs():
    for folder in (OUTBOX, SENT, FEEDBACK, REJECTED, APPROVED_SONGS, QUEUE, READY, DISTROKID, PUBLISHED):
        os.makedirs(folder, exist_ok=True)


def _now():
    return datetime.now().astimezone()


def _now_iso():
    return _now().isoformat(timespec="seconds")


def _read_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def _write_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def _song_id(item):
    if item.get("song_id"):
        return item["song_id"]
    return re.sub(r"(_take\d+.*|_v\d+.*|_video.*)$", "", item.get("job_id", ""))


def _uid(item):
    """The song's unique ID (MZ0004 ...). Falls back to a registry lookup by slug/job_id."""
    if item.get("song_uid"):
        return item["song_uid"]
    uid, _ = registry.find(_song_id(item))
    if not uid:
        uid, _ = registry.find(item.get("job_id", ""))
    if uid:
        item["song_uid"] = uid
    return uid or ""


def _reg_event(item, what, note="", **kw):
    try:
        registry.event(_uid(item) or _song_id(item), what, item.get("job_id", ""), note, **kw)
    except Exception as error:
        logging.error(f"[Studio] registry update failed: {error}")


def _tag(item):
    uid = _uid(item)
    return f"[{uid}] " if uid else ""


def _stage(item):
    if item.get("stage") in ("song", "video", "pick"):
        return item["stage"]
    return "video" if item.get("kind") == "video" else "song"


def _write_feedback(job_id, decision, note=""):
    path = os.path.join(FEEDBACK, f"{job_id}.json")
    entries = _read_json(path, []) or []
    entries.append({"ts": _now_iso(), "decision": decision, "note": note, "handled": False})
    _write_json(path, entries)


def _sent_path(job_id):
    return os.path.join(SENT, f"{job_id}.json")


def _load_sent(job_id):
    return _read_json(_sent_path(job_id))


def _save_sent(item):
    _write_json(_sent_path(item["job_id"]), item)


def _job_for_message(message_id):
    for path in glob.glob(os.path.join(SENT, "*.json")):
        item = _read_json(path, {}) or {}
        if item.get("message_id") == message_id:
            return item.get("job_id")
    return None


def _is_admin(update: Update) -> bool:
    admin = _admin_chat_id()
    return bool(admin and update.effective_chat and update.effective_chat.id == admin)


def _keyboard(job_id):
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("✅ Approve", callback_data=f"studio_approve:{job_id}"),
        InlineKeyboardButton("🔁 Redo", callback_data=f"studio_redo:{job_id}"),
        InlineKeyboardButton("❌ Reject", callback_data=f"studio_reject:{job_id}"),
    ]])


async def _drop_buttons(query):
    try:
        await query.edit_message_reply_markup(reply_markup=None)
    except Exception:
        pass


# ---------------------------------------------------------------- outbox -> Telegram

async def outbox_job(context):
    chat_id = _admin_chat_id()
    if not chat_id:
        return
    _ensure_dirs()
    for path in sorted(glob.glob(os.path.join(OUTBOX, "*.json"))):
        try:
            item = _read_json(path)
            if not item:
                raise ValueError("ticket is not valid JSON")
            job_id = item["job_id"]
            media = item["file"]
            kind = item.get("kind", "audio")
            caption = (_tag(item) + (item.get("caption") or ""))[:1000]
            with open(media, "rb") as fh:
                if kind == "audio":
                    msg = await context.bot.send_audio(
                        chat_id=chat_id, audio=fh, caption=caption,
                        title=item.get("title"), performer=item.get("performer", "Ather khan"),
                        reply_markup=_keyboard(job_id), read_timeout=300, write_timeout=300,
                    )
                elif kind == "video":
                    msg = await context.bot.send_video(
                        chat_id=chat_id, video=fh, caption=caption, supports_streaming=True,
                        reply_markup=_keyboard(job_id), read_timeout=600, write_timeout=600,
                    )
                else:
                    msg = await context.bot.send_document(
                        chat_id=chat_id, document=fh, caption=caption,
                        reply_markup=_keyboard(job_id), read_timeout=300, write_timeout=300,
                    )
            item["message_id"] = msg.message_id
            item["sent_at"] = _now_iso()
            item["stage"] = _stage(item)
            item["song_id"] = _song_id(item)
            item["status"] = "in_review"
            _save_sent(item)
            os.remove(path)
            if item["stage"] == "pick":
                _reg_event(item, "option sent for pick")
            elif item["stage"] == "song":
                _reg_event(item, "sent for review", stage="song_review", takes=job_id)
            else:
                _reg_event(item, "video sent for review", stage="video_review", videos=job_id)
            logging.info(f"[Studio] Sent {kind} for review: {job_id}")
        except Exception as error:
            logging.error(f"[Studio] Could not send {path}: {error}", exc_info=True)
            try:
                os.replace(path, path + ".failed")
            except Exception:
                pass


# ---------------------------------------------------------------- decisions

def _approve_song(item):
    song_id = _song_id(item)
    dest_dir = os.path.join(APPROVED_SONGS, song_id)
    os.makedirs(dest_dir, exist_ok=True)
    src = item["file"]
    ext = os.path.splitext(src)[1] or ".mp3"
    audio = os.path.join(dest_dir, f"{item['job_id']}{ext}")
    shutil.copy2(src, audio)
    if item.get("flac") and os.path.exists(item["flac"]):  # lossless copy for DistroKid (19 Nov)
        shutil.copy2(item["flac"], os.path.join(dest_dir, f"{item['job_id']}.flac"))
    item.update(status="approved", decided_at=_now_iso(), approved_file=audio)
    _write_json(os.path.join(dest_dir, f"{item['job_id']}.json"), item)

    superseded = []
    for path in glob.glob(os.path.join(SENT, "*.json")):
        other = _read_json(path, {}) or {}
        if (other.get("job_id") != item["job_id"] and _song_id(other) == song_id
                and _stage(other) == "song" and other.get("status", "in_review") == "in_review"):
            other["status"] = "superseded"
            other["superseded_by"] = item["job_id"]
            _write_json(path, other)
            superseded.append(other["job_id"])

    uid = _uid(item)
    lyrics = next((p for d in LYRICS_DIRS for p in glob.glob(os.path.join(d, f"{song_id}*"))
                   if p.endswith((".txt", ".md"))), "")
    video_job = _video_job_path(item)
    job = _read_json(video_job)
    if not job or job.get("status") in ("awaiting_format", "queued"):
        job = job or {}
        job.update({
            "job_id": os.path.splitext(os.path.basename(video_job))[0], "song_uid": uid,
            "channel": item.get("channel", "markaz"), "type": "music_video", "song_id": song_id,
            "song": re.sub(r"\s*\(take.*\)$", "", item.get("title", song_id)),
            "audio": audio, "lyrics": lyrics, "from_take": item["job_id"],
            "status": "awaiting_format", "format": None, "created_at": job.get("created_at", _now_iso()),
            "comfy_prompt_ids": [], "outputs": [],
            "notes": "Created by Telegram approval. Waits for Ather's format choice, then Claude renders it in the GPU window.",
        })
        _write_json(video_job, job)
    _reg_event(item, "song approved", stage="video_format", approved_take=item["job_id"], approved_audio=audio)
    for other in superseded:
        try:
            registry.event(uid or song_id, "take set aside", other)
        except Exception:
            pass
    return audio, superseded, job.get("status") == "awaiting_format"


def _video_job_path(item):
    uid = _uid(item)
    base = f"{uid}_video" if uid else f"{_song_id(item)}_video"
    return os.path.join(QUEUE, base + ".json")


def _format_keyboard(key):
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📱 9:16 full song", callback_data=f"studio_fmt:v:{key}"),
         InlineKeyboardButton("🖥 16:9 full song", callback_data=f"studio_fmt:h:{key}")],
        [InlineKeyboardButton("📱+🖥 Both", callback_data=f"studio_fmt:b:{key}"),
         InlineKeyboardButton("✂️ Shorts only", callback_data=f"studio_fmt:s:{key}")],
    ])


def _set_format(key, code):
    """key = song uid or song_id. Returns (job, label) or (None, reason)."""
    label, formats = VIDEO_FORMATS[code]
    candidates = [os.path.join(QUEUE, f"{key}_video.json")]
    uid, rec = registry.find(key)
    if uid:
        candidates.insert(0, os.path.join(QUEUE, f"{uid}_video.json"))
    if rec and rec.get("slug"):
        candidates.append(os.path.join(QUEUE, f"{rec['slug']}_video.json"))
    for path in candidates:
        job = _read_json(path)
        if job:
            if job.get("status") not in ("awaiting_format", "queued"):
                return None, f"its video is already {job.get('status')}"
            job.update(format=formats, format_label=label, status="queued", format_chosen_at=_now_iso())
            _write_json(path, job)
            try:
                registry.event(uid or key, f"video format: {label}", job.get("job_id", ""), stage="video_render",
                               video_format=label)
            except Exception:
                pass
            return job, label
    return None, "no video job found"


def _approve_video(item):
    song_id = _song_id(item)
    dest_dir = os.path.join(READY, item["job_id"])
    os.makedirs(dest_dir, exist_ok=True)
    # a ticket may carry a smaller review copy in "file" (Telegram bots can send at most 50 MB)
    # and the full-quality video in "master": the master is what gets uploaded
    src = item.get("master") or item["file"]
    video = os.path.join(dest_dir, "video" + (os.path.splitext(src)[1] or ".mp4"))
    shutil.copy2(src, video)
    publish = dict(item.get("publish") or {})
    publish.setdefault("channel", item.get("channel", "markaz"))
    publish.setdefault("title", item.get("title", song_id))
    publish.setdefault("description", "")
    publish.setdefault("tags", [])
    publish.setdefault("category_id", "10" if publish["channel"] == "markaz" else "22")
    publish.setdefault("platforms", ["youtube"])
    meta = {"job_id": item["job_id"], "song_id": song_id, "video": video, "publish": publish,
            "status": "ready", "approved_at": _now_iso(), "attempts": 0}
    _write_json(os.path.join(dest_dir, "meta.json"), meta)
    meta["song_uid"] = _uid(item)
    if item.get("thumbnail"):
        meta["thumbnail"] = item["thumbnail"]  # set on YouTube by apply_thumbnails() after upload
    _write_json(os.path.join(dest_dir, "meta.json"), meta)
    item.update(status="approved", decided_at=_now_iso(), ready_dir=dest_dir)
    _save_sent(item)
    _reg_event(item, "video approved", stage="video_approved")

    # DistroKid has no upload API: prepare a pack for Ather to upload by hand.
    pack = os.path.join(DISTROKID, song_id)
    if not os.path.exists(pack) and os.path.isdir(os.path.join(APPROVED_SONGS, song_id)):
        os.makedirs(pack, exist_ok=True)
        for f in glob.glob(os.path.join(APPROVED_SONGS, song_id, "*")):
            if f.lower().endswith((".mp3", ".wav", ".flac")):
                shutil.copy2(f, pack)
        for d in LYRICS_DIRS:
            for f in glob.glob(os.path.join(d, f"{song_id}*")):
                if f.endswith((".txt", ".md")):
                    shutil.copy2(f, pack)
        with open(os.path.join(pack, "README.txt"), "w", encoding="utf-8") as fh:
            fh.write(f"DistroKid pack for {publish['title']}\n"
                     "Upload by hand at distrokid.com (no API). Use the audio and lyrics here.\n"
                     "Disclose AI-generated vocals/music where DistroKid asks.\n")
    return dest_dir


def _reject(item):
    deleted = False
    try:
        if item.get("file") and os.path.exists(item["file"]):
            os.remove(item["file"])
            deleted = True
    except Exception as error:
        logging.error(f"[Studio] Could not delete {item.get('file')}: {error}")
    item.update(status="rejected", decided_at=_now_iso(), file_deleted=deleted)
    _write_json(os.path.join(REJECTED, f"{item['job_id']}.json"), item)
    try:
        os.remove(_sent_path(item["job_id"]))
    except OSError:
        pass
    return deleted


async def review_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    if not _is_admin(update):
        return
    action, job_id = query.data.split(":", 1)
    if action == "studio_fmt":
        code, key = job_id.split(":", 1)
        job, label = await asyncio.to_thread(_set_format, key, code)
        await _drop_buttons(query)
        if job:
            await query.message.reply_text(
                f"🎬 [{job.get('song_uid') or key}] {job.get('song')}: video format set to {label}. "
                "Claude renders it in the next GPU window (11:00–14:00 weekdays) and sends it here for review.")
        else:
            await query.message.reply_text(f"⚠️ Could not set the format for {key}: {label}.")
        return
    item = _load_sent(job_id)
    if not item:
        await query.message.reply_text(f"⚠️ {job_id} is no longer in review (already decided?).")
        return
    if item.get("status") not in (None, "in_review", "superseded", "redo_requested") and action != "studio_rejno":
        await query.message.reply_text(f"ℹ️ {job_id} is already {item.get('status')}.")
        return

    try:
        if action == "studio_approve":
            context.user_data.pop("studio_redo_job", None)
            _write_feedback(job_id, "approve")
            await _drop_buttons(query)
            if _stage(item) == "pick":
                # "pick" tickets (Ather, 15 Nov: AI with Ather voice/style choices): approve = this option wins.
                item.update(status="approved", decided_at=_now_iso())
                _save_sent(item)
                others = []
                for path in glob.glob(os.path.join(SENT, "*.json")):
                    other = _read_json(path, {}) or {}
                    if (other.get("job_id") != job_id and other.get("pick_group") and other.get("pick_group") == item.get("pick_group")
                            and other.get("status", "in_review") == "in_review"):
                        other["status"] = "superseded"; other["superseded_by"] = job_id
                        _write_json(path, other); others.append(other["job_id"])
                _reg_event(item, "option picked", item.get("pick_group", ""))
                nxt = item.get("on_pick_ticket")  # next review ticket to send once this option wins
                if nxt and os.path.exists(nxt):
                    shutil.copy2(nxt, os.path.join(OUTBOX, os.path.basename(nxt)))
                await query.message.reply_text(f"✅ {_tag(item)}Picked {job_id}." + (f" Others set aside: {', '.join(others)}." if others else "")
                                               + " Claude uses it for the next step.")
                return
            if _stage(item) == "song":
                _, superseded, ask_format = await asyncio.to_thread(_approve_song, item)
                _save_sent(item)
                text = f"✅ {_tag(item)}Approved {job_id}. Saved to approved songs."
                if superseded:
                    text += f"\nOther takes set aside: {', '.join(superseded)}."
                await query.message.reply_text(text)
                if ask_format:
                    key = _uid(item) or _song_id(item)
                    await query.message.reply_text(
                        f"🎬 {_tag(item)}Which video format should Claude make for this song?",
                        reply_markup=_format_keyboard(key))
                return
            await asyncio.to_thread(_approve_video, item)
            await query.message.reply_text(
                f"✅ {_tag(item)}Approved {job_id}. Moved to ready-to-upload; it goes to YouTube "
                "in the next free posting window."
                + ("" if (item.get("publish") or {}).get("channel") == "ai_with_ather" else " DistroKid pack prepared for you."))

        elif action == "studio_redo":
            context.user_data["studio_redo_job"] = job_id
            await query.message.reply_text(
                f"🔁 What should change in {job_id}? Reply in one message "
                "(e.g. pronunciation of a word, voice, tempo, key, music, a line)."
            )

        elif action == "studio_reject":
            await query.message.reply_text(
                f"❌ Delete {job_id} permanently? This removes the file.",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("🗑 Yes, delete", callback_data=f"studio_rejyes:{job_id}"),
                    InlineKeyboardButton("Keep it", callback_data=f"studio_rejno:{job_id}"),
                ]]),
            )

        elif action == "studio_rejyes":
            await _drop_buttons(query)
            _write_feedback(job_id, "reject")
            deleted = await asyncio.to_thread(_reject, item)
            _reg_event(item, "rejected" + (" (file deleted)" if deleted else ""))
            await query.message.reply_text(
                f"🗑 {_tag(item)}Rejected {job_id}." + (" File deleted." if deleted else " (File was already gone.)"))

        elif action == "studio_rejno":
            await _drop_buttons(query)
            await query.message.reply_text(f"👍 Kept {job_id}. It is still waiting for your decision.")
    except Exception as error:
        logging.error(f"[Studio] {action} failed for {job_id}: {error}", exc_info=True)
        await query.message.reply_text(f"⚠️ Could not {action.split('_')[1]} {job_id}: {error}")


async def handle_review_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """Call first in handle_text. Returns True if the message was studio feedback."""
    if not update.message or not update.message.text or not _is_admin(update):
        return False
    job_id = context.user_data.get("studio_redo_job")
    replied = update.message.reply_to_message
    if not job_id and replied:
        job_id = _job_for_message(replied.message_id)
    if not job_id:
        return False
    note = update.message.text.strip()
    _write_feedback(job_id, "redo", note)
    item = _load_sent(job_id)
    if item:
        item.update(status="redo_requested", redo_note=note, decided_at=_now_iso())
        _save_sent(item)
        if _stage(item) == "pick":
            _reg_event(item, "redo requested", note=note)
        else:
            _reg_event(item, "redo requested", note=note,
                       stage="song_render" if _stage(item) == "song" else "video_render")
        if REDO_NOTE_HOOK and _stage(item) != "pick":
            try:
                REDO_NOTE_HOOK(item, note)
            except Exception as error:
                logging.error(f"[Studio] redo note hook failed: {error}")
    context.user_data.pop("studio_redo_job", None)
    await update.message.reply_text(
        f"📝 Noted for {job_id}: \"{note}\". Claude will redo it and send the new take here.")
    return True


# ---------------------------------------------------------------- publisher

def _channels():
    return _read_json(CHANNELS_FILE, {}) or {}


def _token_path(channel):
    name = _channels().get(channel)
    if not name:
        return None
    return name if os.path.isabs(name) else os.path.join(BOT_ROOT, name)


def _safe_youtube(token_path):
    """YouTube client from a saved token, never opening a browser login. None if unusable."""
    from google.oauth2.credentials import Credentials
    from google.auth.transport.requests import Request
    import googleapiclient.discovery
    if not token_path or not os.path.exists(token_path):
        return None
    creds = Credentials.from_authorized_user_file(token_path)
    if not creds.valid:
        if not (creds.expired and creds.refresh_token):
            return None
        creds.refresh(Request())
        with open(token_path, "w") as fh:
            fh.write(creds.to_json())
    return googleapiclient.discovery.build("youtube", "v3", credentials=creds, cache_discovery=False)


# Release rule (Ather, 14 Nov): ONE song per week per channel, Friday or Saturday.
# Slots are IST clock times; default Fri 17:00 then Sat 17:00 (before the India 6-11 PM peak,
# and Gulf afternoon/evening on its Fri-Sat weekend). Several cuts of the SAME song may share a week.
WEEKLY_SLOTS = []
for _d, _h, _m in re.findall(r"(MON|TUE|WED|THU|FRI|SAT|SUN)\s*(\d{1,2}):(\d{2})",
                             os.getenv("YOUTUBE_WEEKLY_SLOTS", "FRI 17:00,SAT 17:00").upper()):
    WEEKLY_SLOTS.append((["MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"].index(_d), int(_h), int(_m)))
WEEKLY_SLOTS = WEEKLY_SLOTS or [(4, 17, 0), (5, 17, 0)]


def _published_metas():
    for path in glob.glob(os.path.join(PUBLISHED, "*.json")):
        meta = _read_json(path, {}) or {}
        if meta.get("publish_at"):
            yield path, meta


def _taken_slots():
    return {m["publish_at"] for _, m in _published_metas()}


def _week_key(dt):
    iso = dt.isocalendar()
    return (iso[0], iso[1])


def _song_key(meta):
    return meta.get("song_uid") or meta.get("song_id") or meta.get("job_id")


# AI with Ather (Ather, 15 Nov): one Short per day at AW_SHORT_SLOT, long video weekly at AW_LONG_SLOT.
AW_SHORT_SLOT = os.getenv("AW_SHORT_SLOT", "18:30")
AW_LONG_SLOT = os.getenv("AW_LONG_SLOT", "SUN 11:00").upper()


def _aw_next_slot(meta):
    publish = meta.get("publish") or {}
    is_long = publish.get("format") == "long"
    taken = set()
    for _, m in _published_metas():
        if m.get("job_id") == meta.get("job_id"):
            continue
        p = m.get("publish") or {}
        if p.get("channel") != "ai_with_ather" or (p.get("format") == "long") != is_long:
            continue
        if p.get("timing") == "asap":  # trend Shorts (29 Nov) don't take the daily 18:30 slot
            continue
        try:
            taken.add(datetime.fromisoformat(m["publish_at"]).date())
        except (KeyError, ValueError):
            pass
    now = _now()
    earliest = now + timedelta(minutes=MIN_LEAD_MINUTES)
    if not is_long and publish.get("timing") == "asap":
        # Ather 29 Nov: trend Shorts go public right after Approve (trends die in a day).
        return earliest.replace(second=0, microsecond=0)
    if is_long:
        found = re.findall(r"(MON|TUE|WED|THU|FRI|SAT|SUN)\s*(\d{1,2}):(\d{2})", AW_LONG_SLOT)
        dow, hour, minute = found[0] if found else ("SUN", "11", "00")
        dow = ["MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"].index(dow)
    else:
        hour, minute = (AW_SHORT_SLOT.split(":") + ["0"])[:2]
        dow = None
    for day in range(0, 200):
        slot = (now + timedelta(days=day)).replace(hour=int(hour), minute=int(minute), second=0, microsecond=0)
        if dow is not None and slot.weekday() != dow:
            continue
        if slot < earliest or slot.date() in taken:
            continue
        return slot
    return earliest.replace(second=0, microsecond=0)


# Shorts (Ather, 30 Nov - approved schedule fix): a Short never takes a Fri/Sat song slot.
# It goes out Mon-Thu at the song-slot time, after its own song is public, one item per day.
SHORT_SLOT_DAYS = (0, 1, 2, 3)


def _is_short(meta):
    return "_short" in str((meta or {}).get("job_id", ""))


def _short_next_slot(meta):
    channel = (meta.get("publish") or {}).get("channel")
    song = _song_key(meta)
    taken, song_live = set(), None
    for _, m in _published_metas():
        if m.get("job_id") == meta.get("job_id"):
            continue
        if channel and (m.get("publish") or {}).get("channel", channel) != channel:
            continue
        try:
            when = datetime.fromisoformat(m["publish_at"])
        except (KeyError, ValueError):
            continue
        taken.add(when.date())
        if not _is_short(m) and _song_key(m) == song:
            song_live = when if song_live is None else max(song_live, when)
    now = _now()
    earliest = now + timedelta(minutes=MIN_LEAD_MINUTES)
    if song_live is not None and song_live > earliest:
        earliest = song_live
    hour, minute = WEEKLY_SLOTS[0][1], WEEKLY_SLOTS[0][2]
    for day in range(0, 400):
        slot = (earliest + timedelta(days=day)).replace(hour=hour, minute=minute, second=0, microsecond=0)
        if slot.weekday() not in SHORT_SLOT_DAYS or slot <= earliest or slot.date() in taken:
            continue
        return slot
    return earliest.replace(second=0, microsecond=0)


def _next_slot(meta=None):
    """Next free weekly release slot; a week already holding a different song is skipped."""
    meta = meta or {}
    channel = (meta.get("publish") or {}).get("channel")
    if channel == "ai_with_ather":
        return _aw_next_slot(meta)
    if _is_short(meta):
        return _short_next_slot(meta)
    song = _song_key(meta)
    weeks = {}
    for _, m in _published_metas():
        if m.get("job_id") == meta.get("job_id"):
            continue
        if _is_short(m):
            continue
        if channel and (m.get("publish") or {}).get("channel", channel) != channel:
            continue
        try:
            when = datetime.fromisoformat(m["publish_at"])
        except ValueError:
            continue
        weeks.setdefault(_week_key(when), set()).add(_song_key(m))
    taken = {m["publish_at"] for _, m in _published_metas()
             if m.get("job_id") != meta.get("job_id") and not _is_short(m)}
    now = _now()
    earliest = now + timedelta(minutes=MIN_LEAD_MINUTES)
    monday = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    for week in range(0, 26):
        for dow, hour, minute in WEEKLY_SLOTS:
            slot = (monday + timedelta(days=7 * week + dow)).replace(hour=hour, minute=minute)
            if slot < earliest or slot.isoformat() in taken:
                continue
            if weeks.get(_week_key(slot), set()) - {song}:
                continue
            return slot
    return earliest.replace(second=0, microsecond=0)


def apply_thumbnails():
    """published/<job>.json with "thumbnail": <jpg path> and no "thumbnail_set" -> set the custom thumbnail."""
    messages = []
    for path, meta in list(_published_metas()):
        thumb = meta.get("thumbnail")
        if not thumb or meta.get("thumbnail_set") or not meta.get("youtube_url") or not os.path.exists(thumb):
            continue
        token = _token_path((meta.get("publish") or {}).get("channel", ""))
        youtube = _safe_youtube(token) if token else None
        if not youtube:
            continue
        from googleapiclient.http import MediaFileUpload
        video_id = meta["youtube_url"].rsplit("v=", 1)[-1]
        try:
            youtube.thumbnails().set(videoId=video_id, media_body=MediaFileUpload(thumb, mimetype="image/jpeg")).execute()
        except Exception as error:
            if meta.get("thumbnail_error") != str(error)[:300]:
                meta["thumbnail_error"] = str(error)[:300]
                _write_json(path, meta)
                messages.append(f"⚠️ Thumbnail for {meta.get('job_id')} failed: {str(error)[:200]}")
            continue
        meta["thumbnail_set"] = _now_iso()
        meta.pop("thumbnail_error", None)
        _write_json(path, meta)
        messages.append(f"🖼 Custom thumbnail set for {meta.get('job_id')}.\n{meta['youtube_url']}")
    return messages


def apply_reschedules():
    """published/<job>.json with "reschedule_to" (ISO time, or "next") -> move publishAt on YouTube."""
    from datetime import timezone as _tz
    messages = []
    for path, meta in list(_published_metas()):
        target = meta.get("reschedule_to")
        if not target or not meta.get("youtube_url"):
            continue
        token = _token_path((meta.get("publish") or {}).get("channel", ""))
        youtube = _safe_youtube(token) if token else None
        if not youtube:
            continue
        slot = _next_slot(meta) if target == "next" else datetime.fromisoformat(target)
        video_id = meta["youtube_url"].rsplit("v=", 1)[-1]
        body = {"id": video_id, "status": {"privacyStatus": "private",
                "publishAt": slot.astimezone(_tz.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")}}
        try:
            youtube.videos().update(part="status", body=body).execute()
        except Exception as error:
            meta["reschedule_error"] = str(error)[:300]
            _write_json(path, meta)
            logging.error(f"[Studio] Reschedule failed for {meta.get('job_id')}: {error}")
            continue
        old = meta.get("publish_at", "")
        meta["publish_at"] = slot.isoformat()
        meta.pop("reschedule_to", None)
        meta.pop("reschedule_error", None)
        meta.setdefault("history", []).append({"at": _now_iso(), "rescheduled": f"{old} -> {slot.isoformat()}"})
        _write_json(path, meta)
        messages.append(f"🗓 {meta.get('job_id')} moved: now goes public {slot:%a %d %b %H:%M}.\n{meta['youtube_url']}")
    return messages


def crosspost_due():
    """Instagram / Facebook Reels (Ather, 15 Nov): neither API can schedule, so when a published item's
    YouTube publish_at has passed, post the same video to every platform in publish.platforms.
    Results go to meta["crosspost"][platform] = {"status": "done"|"error", "url"|"error", "tries"}."""
    messages = []
    try:
        from src import meta_uploader
    except Exception as error:
        logging.error(f"[Studio] meta_uploader unavailable: {error}")
        return messages
    now = _now()
    # Social-only items (Ather, 15 Nov): approved tickets whose publish.platforms has no "youtube"
    # sit in READY and are posted to Instagram/Facebook right away.
    social_only = []
    for mp in glob.glob(os.path.join(READY, "*", "meta.json")):
        m = _read_json(mp, {}) or {}
        if "youtube" not in (m.get("publish") or {}).get("platforms", ["youtube"]) and m.get("status") == "ready":
            social_only.append((mp, m))
    for path, meta in list(_published_metas()) + social_only:
        publish = meta.get("publish") or {}
        wanted = sorted([p for p in publish.get("platforms", []) if p in ("instagram", "facebook")])  # facebook first
        if publish.get("format") == "long":
            wanted = []  # long videos are YouTube-only; their teaser Short carries IG/FB (Reels max 90 s)
        is_social_only = "youtube" not in publish.get("platforms", ["youtube"])
        if not wanted or (not meta.get("youtube_url") and not is_social_only):
            continue
        if not is_social_only:
            try:
                if datetime.fromisoformat(meta["publish_at"]) > now:
                    continue
            except (KeyError, ValueError):
                continue
        video = os.path.join(PUBLISHED, meta["job_id"], os.path.basename(meta.get("video", "video.mp4")))
        if not os.path.exists(video):
            video = meta.get("video", "")
        cp = meta.setdefault("crosspost", {})
        for platform in wanted:
            state = cp.get(platform) or {}
            if state.get("status") == "done" or state.get("tries", 0) >= 6:
                continue
            caption = (publish.get("social_caption") or
                       (publish.get("title", "") + "\n\n" + publish.get("description", "")).strip())
            try:
                if platform == "instagram":
                    fb_url = None
                    fb = cp.get("facebook") or {}
                    if fb.get("status") == "done" and "/reel/" in fb.get("url", ""):
                        try:
                            fb_url = meta_uploader.facebook_video_source(publish["channel"], fb["url"].rstrip("/").rsplit("/", 1)[-1])
                        except Exception:
                            fb_url = None
                    _, url = meta_uploader.publish_instagram_reel(publish["channel"], video, caption, file_url=fb_url)
                else:
                    _, url = meta_uploader.publish_facebook_reel(publish["channel"], video, caption,
                                                                 title=publish.get("title", ""))
                cp[platform] = {"status": "done", "url": url, "at": _now_iso(), "tries": state.get("tries", 0) + 1}
                messages.append(f"📲 {publish.get('title', meta['job_id'])} posted to {platform.title()}.\n{url}")
            except Exception as error:
                tries = state.get("tries", 0) + 1
                cp[platform] = {"status": "error", "error": str(error)[:300], "tries": tries}
                logging.error(f"[Studio] {platform} post failed for {meta['job_id']}: {error}")
                if tries >= 6:
                    messages.append(f"⚠️ {publish.get('title', meta['job_id'])}: {platform.title()} post failed 6 times: {str(error)[:200]}")
            if is_social_only and all((cp.get(x) or {}).get("status") == "done" or (cp.get(x) or {}).get("tries", 0) >= 6
                                      for x in wanted):
                meta["status"] = "crossposted"
            _write_json(path, meta)
    return messages


def _upload_one(meta_path, meta):
    publish = meta["publish"]
    token = _token_path(publish["channel"])
    if not token:
        return "needs_channel", f"No token mapped for channel '{publish['channel']}' in config\\studio_channels.json."
    try:
        youtube = _safe_youtube(token)
    except Exception as error:
        youtube = None
        logging.error(f"[Studio] Token refresh failed for {token}: {error}")
    if not youtube:
        return "needs_login", f"YouTube token {os.path.basename(token)} needs a fresh login on the PC."
    from src.social_media_uploader import upload_to_youtube
    slot = _next_slot(meta)
    url = upload_to_youtube(
        meta["video"], publish["title"], publish.get("description", ""), publish.get("tags", []),
        privacy="private", scheduled_publish_at=slot, youtube_client=youtube,
        category_id=publish.get("category_id", "22"),
        synthetic=bool(publish.get("synthetic", publish["channel"] == "ai_with_ather")),
    )
    if not url:
        return "upload_failed", "YouTube upload returned no URL (see bot log)."
    meta.update(status="scheduled", youtube_url=url, publish_at=slot.isoformat(), uploaded_at=_now_iso())
    try:
        registry.event(meta.get("song_uid") or meta.get("song_id", ""), f"uploaded to YouTube, public {slot:%d %b %H:%M}",
                       meta["job_id"], url, stage="scheduled", youtube=url)
    except Exception:
        pass
    _write_json(os.path.join(PUBLISHED, f"{meta['job_id']}.json"), meta)
    shutil.move(os.path.dirname(meta_path), os.path.join(PUBLISHED, meta["job_id"]))
    tag = f"[{meta['song_uid']}] " if meta.get("song_uid") else ""
    return "scheduled", f"📤 {tag}{publish['title']} uploaded to YouTube ({publish['channel']}), goes public {slot:%a %d %b %H:%M}.\n{url}"


def publish_ready_items():
    """Upload ready items one at a time. Returns messages for Ather."""
    messages = []
    if not _publish_lock.acquire(blocking=False):
        return messages
    try:
        for meta_path in sorted(glob.glob(os.path.join(READY, "*", "meta.json"))):
            meta = _read_json(meta_path) or {}
            if "youtube" not in (meta.get("publish") or {}).get("platforms", ["youtube"]):
                continue
            if meta.get("status") not in ("ready", "upload_failed", "needs_channel", "needs_login"):
                continue
            if meta.get("status") == "upload_failed" and meta.get("attempts", 0) >= MAX_UPLOAD_ATTEMPTS:
                continue
            previous = meta.get("status")
            meta["attempts"] = meta.get("attempts", 0) + (1 if previous in ("ready", "upload_failed") else 0)
            status, text = _upload_one(meta_path, meta)
            if status != "scheduled":
                meta["status"] = status
                meta["last_error"] = text
                _write_json(meta_path, meta)
                if previous != status:  # tell Ather once per new problem
                    messages.append(f"⚠️ {meta.get('job_id')}: {text}")
            else:
                messages.append(text)
            break  # one upload per cycle keeps the uploads one by one
    finally:
        _publish_lock.release()
    return messages


# ---------------------------------------------------------------- commands

def _count(pattern):
    return len(glob.glob(pattern))


async def studio_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_admin(update):
        return
    sent = [_read_json(p, {}) or {} for p in glob.glob(os.path.join(SENT, "*.json"))]
    in_review = [_tag(s) + s["job_id"] for s in sent if s.get("status", "in_review") == "in_review"]
    redo = [_tag(s) + s["job_id"] for s in sent if s.get("status") == "redo_requested"]
    videos = [(_read_json(p, {}) or {}) for p in glob.glob(os.path.join(QUEUE, "*_video.json"))]
    ready = [(_read_json(p, {}) or {}) for p in glob.glob(os.path.join(READY, "*", "meta.json"))]
    sched = sorted(((_read_json(p, {}) or {}) for p in glob.glob(os.path.join(PUBLISHED, "*.json"))),
                   key=lambda m: m.get("publish_at", ""))
    upcoming = [m for m in sched if m.get("publish_at", "") > _now().isoformat()]
    lines = [
        "🎛 Studio status",
        f"Waiting for you: {len(in_review)}" + (f" ({', '.join(in_review[:6])})" if in_review else ""),
        f"Redo requested: {len(redo)}" + (f" ({', '.join(redo[:6])})" if redo else ""),
        f"Video jobs: " + (", ".join(f"{v.get('job_id')}={v.get('status')}" + (f" ({v.get('format_label')})" if v.get('format_label') else "") for v in videos) or "none"),
        f"Ready to upload: " + (", ".join(f"{m.get('job_id')}={m.get('status')}" for m in ready) or "none"),
        f"Scheduled on YouTube: " + (", ".join(f"{m.get('job_id')} @ {m.get('publish_at', '')[:16]}" for m in upcoming) or "none"),
        f"Approved songs: {_count(os.path.join(APPROVED_SONGS, '*'))} · Rejected: {_count(os.path.join(REJECTED, '*.json'))}",
    ]
    await update.message.reply_text("\n".join(lines))
    raise ApplicationHandlerStop


async def studio_channels(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_admin(update):
        return

    def _probe():
        out = []
        mapping = _channels()
        for path in sorted(glob.glob(os.path.join(BOT_ROOT, "token*.json"))):
            name = os.path.basename(path)
            try:
                yt = _safe_youtube(path)
                if not yt:
                    out.append(f"{name}: needs login")
                    continue
                res = yt.channels().list(part="snippet", mine=True).execute()
                titles = [c["snippet"]["title"] for c in res.get("items", [])]
                out.append(f"{name}: {', '.join(titles) or 'no YouTube channel'}")
            except Exception as error:
                out.append(f"{name}: not a YouTube token ({str(error)[:60]})")
        out.append("Current mapping (config\\studio_channels.json): " + (json.dumps(mapping) if mapping else "not set"))
        return out

    lines = await asyncio.to_thread(_probe)
    await update.message.reply_text("📺 Token → channel\n" + "\n".join(lines))
    raise ApplicationHandlerStop


async def song_trace(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/song            -> every song with its ID and stage
       /song MZ0004     -> one song's full trail (or use its slug)"""
    if not _is_admin(update):
        return
    if not context.args:
        songs = registry.load()["songs"]
        lines = [f"{uid} · {r.get('stage')} · {r.get('title')}" for uid, r in sorted(songs.items())]
        await update.message.reply_text("🎵 Songs\n" + ("\n".join(lines) or "none yet") + "\n\n/song <ID> for one song's trail")
        raise ApplicationHandlerStop
    uid, rec = registry.find(context.args[0])
    if not rec:
        await update.message.reply_text(f"No song {context.args[0]}. /song lists them.")
        raise ApplicationHandlerStop
    lines = [f"🎵 {uid} · {rec.get('title')} ({rec.get('slug')})",
             f"Stage: {rec.get('stage')} · channel {rec.get('channel')}",
             f"Takes: {', '.join(rec.get('takes', [])) or '—'}",
             f"Approved take: {rec.get('approved_take') or '—'} · video format: {rec.get('video_format') or '—'}",
             f"Videos: {', '.join(rec.get('videos', [])) or '—'}",
             f"YouTube: {', '.join(rec.get('youtube', [])) or '—'}", "", "History:"]
    for h in rec.get("history", [])[-15:]:
        lines.append(f"{h['ts'][5:16].replace('T', ' ')} {h['event']}" + (f" · {h['job_id']}" if h.get('job_id') else "")
                     + (f" · {h['note'][:80]}" if h.get('note') else ""))
    await update.message.reply_text("\n".join(lines)[:4000])
    raise ApplicationHandlerStop


# ---------------------------------------------------------------- AI with Ather analytics (29 Nov)
# Ather: Claude's runs can't reach the Analytics API (sandbox egress), so the bot saves a daily
# snapshot to ai_with_ather_studio/analytics/yt/YYYY-MM-DD.json for the Monday report.
AW_ANALYTICS_DIR = os.getenv("AW_ANALYTICS_DIR") or os.path.normpath(
    os.path.join(BOT_ROOT, "..", "..", "ai_with_ather_studio", "analytics", "yt"))


def aw_analytics_pull():
    """Once a day (after 06:00): per-video stats for AI with Ather. Never raises, never messages."""
    try:
        now = _now()
        out = os.path.join(AW_ANALYTICS_DIR, f"{now:%Y-%m-%d}.json")
        if now.hour < 6 or os.path.exists(out):
            return []
        token = _token_path("ai_with_ather")
        youtube = _safe_youtube(token) if token else None
        if not youtube:
            return []
        from google.oauth2.credentials import Credentials
        import googleapiclient.discovery
        creds = Credentials.from_authorized_user_file(token)
        yta = googleapiclient.discovery.build("youtubeAnalytics", "v2", credentials=creds, cache_discovery=False)
        start, end = "2026-11-01", f"{now:%Y-%m-%d}"
        metrics = ("views,estimatedMinutesWatched,averageViewDuration,averageViewPercentage,"
                   "likes,comments,shares,subscribersGained")
        rep = yta.reports().query(ids="channel==MINE", startDate=start, endDate=end, metrics=metrics,
                                  dimensions="video", sort="-views", maxResults=200).execute()
        cols = [h["name"] for h in rep.get("columnHeaders", [])]
        rows = [dict(zip(cols, r)) for r in rep.get("rows", [])]
        ids = [r["video"] for r in rows]
        titles = {}
        for i in range(0, len(ids), 50):
            res = youtube.videos().list(part="snippet,statistics,contentDetails", id=",".join(ids[i:i + 50])).execute()
            for it in res.get("items", []):
                titles[it["id"]] = {"title": it["snippet"]["title"], "published": it["snippet"]["publishedAt"],
                                    "duration": it["contentDetails"]["duration"],
                                    "public_views": int(it.get("statistics", {}).get("viewCount", 0))}
        for r in rows:
            r.update(titles.get(r["video"], {}))
        daily = yta.reports().query(ids="channel==MINE", startDate=start, endDate=end,
                                    metrics="views,estimatedMinutesWatched,subscribersGained",
                                    dimensions="day").execute()
        os.makedirs(AW_ANALYTICS_DIR, exist_ok=True)
        _write_json(out, {"pulled_at": _now_iso(), "range": [start, end], "videos": rows,
                          "daily": [dict(zip([h["name"] for h in daily.get("columnHeaders", [])], d))
                                    for d in daily.get("rows", [])],
                          "note": "Analytics data lags ~1-2 days; 'viewed vs swiped away' is not in the API."})
        logging.info(f"[Studio] AW analytics saved: {out} ({len(rows)} videos)")
    except Exception as error:
        logging.error(f"[Studio] AW analytics pull failed: {error}")
    return []


# ---------------------------------------------------------------- wiring

def _start_threads(token):
    def _run(coro_factory):
        async def _go():
            async with Bot(token) as bot:
                await coro_factory(bot)
        asyncio.run(_go())

    def _outbox_loop():
        time.sleep(15)
        while True:
            try:
                if glob.glob(os.path.join(OUTBOX, "*.json")):
                    _run(lambda bot: outbox_job(SimpleNamespace(bot=bot)))
            except Exception as error:
                logging.error(f"[Studio] Outbox thread error: {error}", exc_info=True)
            time.sleep(POLL_SECONDS)

    def _publish_loop():
        time.sleep(60)
        while True:
            try:
                messages = apply_reschedules() + apply_thumbnails() + publish_ready_items() + crosspost_due() + aw_analytics_pull()
                chat_id = _admin_chat_id()
                if messages and chat_id:
                    async def _send(bot):
                        for m in messages:
                            await bot.send_message(chat_id=chat_id, text=m[:4000])
                    _run(_send)
            except Exception as error:
                logging.error(f"[Studio] Publisher thread error: {error}", exc_info=True)
            time.sleep(PUBLISH_POLL_SECONDS)

    threading.Thread(target=_outbox_loop, name="studio_outbox", daemon=True).start()
    threading.Thread(target=_publish_loop, name="studio_publisher", daemon=True).start()


def register(app, force=False):
    """force=True from src/studio_bot.py (the studio's own bot). The gate bot calls it without
    force and stands aside when STUDIO_BOT_TOKEN is set, so only one bot runs the studio."""
    if not force and (os.getenv("STUDIO_BOT_TOKEN") or "").strip():
        logging.info("[Studio] STUDIO_BOT_TOKEN set: the studio runs in its own bot (src/studio_bot.py)")
        return
    _ensure_dirs()
    # group -1 so these run before the bot's catch-all unknown_command handler
    app.add_handler(CommandHandler("studio", studio_status), group=-1)
    app.add_handler(CommandHandler("studio_channels", studio_channels), group=-1)
    app.add_handler(CommandHandler("song", song_trace), group=-1)
    app.add_handler(CallbackQueryHandler(
        review_callback, pattern=r"^studio_(approve|redo|reject|rejyes|rejno|fmt):"))
    _start_threads(app.bot.token)
    logging.info(f"[Studio] Review loop active: {OUTBOX} (reject/redo/approve, publisher every "
                 f"{PUBLISH_POLL_SECONDS}s, weekly slots {WEEKLY_SLOTS} = one song/week)")

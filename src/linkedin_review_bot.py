"""LinkedIn review bot: a separate, small Telegram bot for the LinkedIn learning track.

Runs as its own process with its own token (LINKEDIN_BOT_TOKEN), so it never touches
telegram_gate.py, the trading chat or the main studio outbox.

Tickets (dropped by Claude into E:\\AI\\content_studio\\linkedin\\outbox\\<job_id>.json):
  {"job_id": "2026-11-13-ai_po-01", "kind": "lesson", "text": "..."}
  {"job_id": "2026-11-17-ai_po-02-v1", "kind": "post", "text": "...", "file": "E:\\...\\diagram.png"}
- lesson: sent as plain text. Ather's reply to it is saved as his "take".
- post:   sent with [Approve] [Redo] [Skip]. Redo asks for notes.
Feedback is appended to linkedin\\feedback\\<job_id>.json for Claude to read.
"""

import asyncio
import glob
import json
import logging
import os
import urllib.request
from datetime import datetime, timedelta

from dotenv import load_dotenv
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (ApplicationBuilder, CallbackQueryHandler, CommandHandler,
                          ContextTypes, MessageHandler, filters)

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(PROJECT_DIR, ".env"))

BASE = os.getenv("LINKEDIN_DIR", r"E:\AI\content_studio\linkedin")
OUTBOX = os.path.join(BASE, "outbox")
SENT = os.path.join(OUTBOX, "sent")
FEEDBACK = os.path.join(BASE, "feedback")
POLL_SECONDS = 30

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)


def _chat_id():
    raw = (os.getenv("LINKEDIN_CHAT_ID") or os.getenv("ADMIN_CHAT_ID") or "").strip()
    return int(raw) if raw.lstrip("-").isdigit() else None


def _now():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def _is_admin(update: Update) -> bool:
    chat = _chat_id()
    return bool(chat and update.effective_chat and update.effective_chat.id == chat)


def _write_feedback(job_id, decision, note=""):
    os.makedirs(FEEDBACK, exist_ok=True)
    path = os.path.join(FEEDBACK, f"{job_id}.json")
    entries = []
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as fh:
                entries = json.load(fh)
        except Exception:
            entries = []
    entries.append({"ts": _now(), "decision": decision, "note": note, "handled": False})
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(entries, fh, ensure_ascii=False, indent=1)


_last_wake = {"at": None}


def wake_claude(reason):
    """Start the LinkedIn Claude task now (Redo / topic request) instead of waiting for the
    next scheduled run. Needs LINKEDIN_ROUTINE_URL + LINKEDIN_ROUTINE_TOKEN in .env."""
    url = os.getenv("LINKEDIN_ROUTINE_URL", "").strip()
    token = os.getenv("LINKEDIN_ROUTINE_TOKEN", "").strip()
    if not (url and token):
        return False
    last = _last_wake["at"]
    if last and datetime.now() - last < timedelta(minutes=5):
        return True  # a run started moments ago will pick this feedback up too
    text = (f"On-demand wake-up from the LinkedIn review bot ({_now()}): {reason}. "
            "Process the unhandled entries in E:\\AI\\content_studio\\linkedin\\feedback now and send the new draft.")
    req = urllib.request.Request(url, data=json.dumps({"text": text}).encode(), method="POST", headers={
        "Authorization": f"Bearer {token}", "Content-Type": "application/json",
        "anthropic-version": "2023-06-01", "anthropic-beta": "experimental-cc-routine-2026-04-01"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            r.read()
        _last_wake["at"] = datetime.now()
        logging.info(f"[LinkedIn] Claude woken: {reason}")
        return True
    except Exception as error:
        logging.error(f"[LinkedIn] Claude wake failed: {error}")
        return False


def _eta(woken):
    return "Claude is on it now; the new draft usually comes in 10-20 minutes." if woken else \
        "It will be picked up at the next run (08:33 or 13:33 IST, Mon-Fri)."


def _ticket_for_message(message_id):
    for path in glob.glob(os.path.join(SENT, "*.json")):
        try:
            with open(path, encoding="utf-8") as fh:
                item = json.load(fh)
            if message_id in item.get("message_ids", []):
                return item
        except Exception:
            continue
    return None


async def _send_ticket(bot, chat_id, item):
    job_id, kind, text = item["job_id"], item.get("kind", "post"), item.get("text", "")
    ids = []
    image = item.get("image")
    if image:
        with open(image, "rb") as fh:
            msg = await bot.send_photo(chat_id=chat_id, photo=fh, caption=f"Diagram for {job_id}",
                                       read_timeout=300, write_timeout=300)
        ids.append(msg.message_id)
    video = item.get("video")  # avatar video for the post (Ather, 15 Nov)
    if video:
        with open(video, "rb") as fh:
            msg = await bot.send_video(chat_id=chat_id, video=fh, caption=f"Video for {job_id}",
                                       supports_streaming=True, read_timeout=600, write_timeout=600)
        ids.append(msg.message_id)
    media = item.get("file")
    if media:
        with open(media, "rb") as fh:
            msg = await bot.send_document(chat_id=chat_id, document=fh, caption=f"Attachment for {job_id}",
                                          read_timeout=300, write_timeout=300)
        ids.append(msg.message_id)
    keyboard = None
    if kind == "post":
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("✅ Approve", callback_data=f"li_approve:{job_id}"),
            InlineKeyboardButton("🔁 Redo", callback_data=f"li_redo:{job_id}"),
            InlineKeyboardButton("⏭ Skip", callback_data=f"li_skip:{job_id}"),
        ]])
    from src import linkedin_api
    text = linkedin_api.render_marks(text)  # show **bold** exactly as LinkedIn will
    chunks = [text[i:i + 3900] for i in range(0, len(text), 3900)] or ["(empty)"]
    for n, chunk in enumerate(chunks):
        last = n == len(chunks) - 1
        msg = await bot.send_message(chat_id=chat_id, text=chunk, reply_markup=keyboard if last else None,
                                     disable_web_page_preview=True)
        ids.append(msg.message_id)
    return ids


async def _outbox_loop(app):
    await asyncio.sleep(5)
    while True:
        chat_id = _chat_id()
        for path in sorted(glob.glob(os.path.join(OUTBOX, "*.json"))) if chat_id else []:
            try:
                with open(path, encoding="utf-8") as fh:
                    item = json.load(fh)
                item["message_ids"] = await _send_ticket(app.bot, chat_id, item)
                item["sent_at"] = _now()
                with open(os.path.join(SENT, os.path.basename(path)), "w", encoding="utf-8") as fh:
                    json.dump(item, fh, ensure_ascii=False, indent=1)
                os.remove(path)
                logging.info(f"[LinkedIn] Sent {item.get('kind')} {item['job_id']}")
            except Exception as error:
                logging.error(f"[LinkedIn] Could not send {path}: {error}", exc_info=True)
                try:
                    os.replace(path, path + ".failed")
                except Exception:
                    pass
        await asyncio.sleep(POLL_SECONDS)


PUBLISHED = os.path.join(os.path.dirname(BASE), "published")


def _ticket_for_job(job_id):
    for path in glob.glob(os.path.join(SENT, "*.json")):
        try:
            with open(path, encoding="utf-8") as fh:
                item = json.load(fh)
            if item.get("job_id") == job_id:
                return item
        except Exception:
            continue
    return None


def _lint_hits(text):
    import importlib.util
    spec = importlib.util.spec_from_file_location("lint_post", os.path.join(BASE, "lint_post.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.check(text)


async def _approve(query, job_id):
    """Approve = publish the ticket's post_text to LinkedIn right away (if it has one)."""
    from src import linkedin_api
    ticket = _ticket_for_job(job_id) or {}
    if ticket.get("withdrawn"):
        await query.message.reply_text(f"{job_id} was withdrawn (replaced by a newer draft). Nothing published.")
        return
    post_text = (ticket.get("post_text") or "").strip()
    record = os.path.join(PUBLISHED, f"linkedin_{job_id}.json")
    if os.path.exists(record):
        await query.message.reply_text(f"{job_id} was already published. Nothing done.")
        return
    if not post_text:
        _write_feedback(job_id, "approve", "no post_text in ticket; not published")
        await query.message.reply_text(f"✅ Approved {job_id} (test or text-only ticket, nothing to publish).")
        return
    try:
        hits = _lint_hits(post_text)
        if hits:
            raise RuntimeError("blocked by content rules: " + ", ".join(hits))
        urn, url = await asyncio.to_thread(linkedin_api.publish_text, post_text,
                                           ticket.get("image"), ticket.get("image_alt", "") or ticket.get("video_title", ""),
                                           ticket.get("video"))
    except Exception as error:
        logging.error(f"[LinkedIn] Publish failed for {job_id}: {error}")
        _write_feedback(job_id, "approve", f"publish_failed: {error}")
        await query.message.reply_text(f"⚠️ Approved, but NOT published: {error}")
        return
    os.makedirs(PUBLISHED, exist_ok=True)
    with open(record, "w", encoding="utf-8") as fh:
        json.dump({"job_id": job_id, "topic": ticket.get("topic"), "urn": urn, "url": url,
                   "published_at": _now(), "text": linkedin_api.render_marks(post_text), "image": ticket.get("image")}, fh, ensure_ascii=False, indent=1)
    _write_feedback(job_id, "approve", f"published: {url}")
    logging.info(f"[LinkedIn] Published {job_id}: {url}")
    left = linkedin_api.days_left()
    warn = f"\n⏳ LinkedIn login expires in {left} days. Run scripts\\linkedin_login.bat soon." if left is not None and left <= 7 else ""
    await query.message.reply_text(f"✅ Published on LinkedIn:\n{url}{warn}")


async def on_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    if not _is_admin(update):
        return
    action, job_id = query.data.split(":", 1)
    if action == "li_approve":
        context.user_data.pop("redo_job", None)
        await _approve(query, job_id)
    elif action == "li_skip":
        _write_feedback(job_id, "skip")
        context.user_data.pop("redo_job", None)
        await query.message.reply_text(f"⏭ Skipped {job_id}. Nothing will be posted.")
    else:
        context.user_data["redo_job"] = job_id
        await query.message.reply_text(f"🔁 What should change in {job_id}? Reply with your notes.")


async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not _is_admin(update):
        return
    note = update.message.text.strip()
    job_id = context.user_data.pop("redo_job", None)
    if job_id:
        _write_feedback(job_id, "redo", note)
        woken = wake_claude(f"redo note on {job_id}")
        await update.message.reply_text(f"📝 Noted for {job_id}. {_eta(woken)}")
        return
    replied = update.message.reply_to_message
    ticket = _ticket_for_message(replied.message_id) if replied else None
    if not ticket:
        await update.message.reply_text("Reply to a lesson (your take) or to a draft (changes) so I know which one this is for.")
        return
    if ticket.get("kind") == "lesson":
        _write_feedback(ticket["job_id"], "take", note)
        await update.message.reply_text("💡 Saved as your take for this topic.")
    else:
        _write_feedback(ticket["job_id"], "redo", note)
        woken = wake_claude(f"redo note on {ticket['job_id']}")
        await update.message.reply_text(f"📝 Noted for {ticket['job_id']}. {_eta(woken)}")


async def on_topic(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/topic <idea>  -> the next post is written on this idea. /topic alone shows how to use it."""
    if not _is_admin(update):
        return
    idea = " ".join(context.args).strip()
    if not idea:
        await update.message.reply_text("Send /topic followed by your idea, e.g.\n/topic why banks chase net new money\n"
                                        "Add 'now' at the end to get the draft right away instead of at the next post day.")
        return
    now = idea.lower().endswith(" now") or idea.lower() == "now"
    if now:
        idea = idea[:-4].strip()
    job_id = "topic-" + datetime.now().strftime("%Y%m%d-%H%M%S")
    _write_feedback(job_id, "topic_now" if now else "topic", idea)
    if now:
        woken = wake_claude(f"topic request '{idea}' (draft wanted now)")
        await update.message.reply_text(f"💡 Topic saved: {idea}\n{_eta(woken)}")
    else:
        await update.message.reply_text(f"💡 Topic saved: {idea}\nThe next post will be on this.")


async def on_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if _is_admin(update):
        waiting = len(glob.glob(os.path.join(OUTBOX, "*.json")))
        from src import linkedin_api
        left = linkedin_api.days_left()
        login = "LinkedIn: not logged in (run scripts\\linkedin_login.bat)." if left is None else f"LinkedIn login: {left} days left."
        wake = "on" if os.getenv("LINKEDIN_ROUTINE_URL") and os.getenv("LINKEDIN_ROUTINE_TOKEN") else "off (Redo waits for the next run)"
        await update.message.reply_text(f"LinkedIn review bot is running. {waiting} item(s) waiting to be sent.\n{login}\n"
                                        f"Instant redo: {wake}\nSuggest a topic: /topic <idea> (add 'now' for a draft right away)")
    else:
        await update.message.reply_text(f"This chat is not authorised. Chat id: {update.effective_chat.id}")


async def _post_init(app):
    asyncio.get_running_loop().create_task(_outbox_loop(app))


def main():
    token = (os.getenv("LINKEDIN_BOT_TOKEN") or "").strip()
    if not token:
        raise SystemExit("LINKEDIN_BOT_TOKEN is empty in .env")
    if not _chat_id():
        raise SystemExit("LINKEDIN_CHAT_ID / ADMIN_CHAT_ID missing in .env")
    for folder in (OUTBOX, SENT, FEEDBACK):
        os.makedirs(folder, exist_ok=True)
    # (14 Nov) .hold files are parked drafts: never send them automatically.
    app = ApplicationBuilder().token(token).post_init(_post_init).build()
    app.add_handler(CommandHandler("start", on_start))
    app.add_handler(CommandHandler("topic", on_topic))
    app.add_handler(CallbackQueryHandler(on_button, pattern=r"^li_(approve|redo|skip):"))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    logging.info(f"[LinkedIn] Review bot polling; outbox {OUTBOX}")
    app.run_polling()


if __name__ == "__main__":
    main()

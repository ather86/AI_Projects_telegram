"""Remote-control handlers for the Markaz Studio bot (phone side of the Studio engine).

- A message (or .md/.txt file) holding a studio .song.md -> song registered, card with
  ✏️ Edit · ⏸ Hold · 🗑 Discard; it renders by itself outside the trading blocks.
- 🔁 Redo on a song take -> quick fixes (⏩ ⏪ 🎹 🎤 🎲) re-rendered by the engine, or
  ✍️ Write a note -> a Claude task (the engine wakes Claude when the routine is set up).
- /queue · /pause · /resume · /inbox
"""

import asyncio
import json
import logging
import os

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import ApplicationHandlerStop, CallbackQueryHandler, CommandHandler, ContextTypes, MessageHandler, filters

from src import studio_engine as engine
from src import studio_review as review


def _kb(rows):
    if not rows:
        return None
    return InlineKeyboardMarkup([[InlineKeyboardButton(t, callback_data=d) for t, d in row] for row in rows])


def _looks_like_song(text):
    t = text or ""
    return ("title:" in t.lower()) and ("LYRICS" in t or "[verse]" in t.lower() or "[chorus]" in t.lower())


async def intake(update: Update, text: str, source: str):
    uid, song, problems = await asyncio.to_thread(engine.intake_text, text, source)
    if uid and not problems:
        await update.effective_message.reply_text(engine.song_card(uid), reply_markup=_kb(engine.card_buttons(uid)))
    else:
        await update.effective_message.reply_text(
            "⚠️ I couldn't take this song: " + "; ".join(problems) +
            "\nIt needs the studio format: title/bpm/key lines, then LYRICS with [verse]/[chorus] tags.")


async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """Returns True when the message was a song."""
    msg = update.effective_message
    if not review._is_admin(update) or not msg or not msg.text:
        return False
    if _looks_like_song(msg.text):
        await intake(update, msg.text, "telegram")
        return True
    return False


async def on_document(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not review._is_admin(update):
        return
    doc = update.effective_message.document
    if not doc or not (doc.file_name or "").lower().endswith((".md", ".txt")):
        await update.effective_message.reply_text("Send songs as text, or as a .md / .txt file.")
        return
    f = await doc.get_file()
    data = await f.download_as_bytearray()
    await intake(update, bytes(data).decode("utf-8", "replace"), f"telegram file {doc.file_name}")


async def on_edit(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not review._is_admin(update):
        return
    _, uid, action = q.data.split(":", 2)
    text, rows = await asyncio.to_thread(engine.edit_song, uid, action)
    try:
        await q.edit_message_text(text, reply_markup=_kb(rows))
    except Exception:
        await q.message.reply_text(text, reply_markup=_kb(rows))


def _fix_rows(job_id):
    return [[("⏩ Faster", f"studio_fix:{job_id}:f"), ("⏪ Slower", f"studio_fix:{job_id}:s")],
            [("🎹 Key ↑", f"studio_fix:{job_id}:u"), ("🎹 Key ↓", f"studio_fix:{job_id}:d")],
            [("🎤 Other voice", f"studio_fix:{job_id}:v"), ("🎲 New seed", f"studio_fix:{job_id}:r")],
            [("✍️ Write a note", f"studio_fix:{job_id}:n")]]


async def on_redo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Runs before the review handler: song takes get the quick-fix menu; videos fall through."""
    q = update.callback_query
    _, job_id = q.data.split(":", 1)
    item = review._load_sent(job_id) or {}
    if review._stage(item) != "song" or not review._is_admin(update):
        return  # the review handler (video redo) takes it
    await q.answer()
    await q.message.reply_text(f"🔁 {review._tag(item)}What should change in {job_id}?", reply_markup=_kb(_fix_rows(job_id)))
    raise ApplicationHandlerStop


async def on_fix(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not review._is_admin(update):
        return
    _, job_id, code = q.data.split(":", 2)
    item = review._load_sent(job_id)
    if code == "n":
        context.user_data["studio_redo_job"] = job_id
        await q.message.reply_text(f"✍️ Send one message saying what to fix in {job_id} "
                                   "(a word that's mispronounced, a line to change, the music, the voice…).")
        return
    text = await asyncio.to_thread(engine.quick_fix, job_id, code)
    if item:
        review._write_feedback(job_id, "redo", f"quick fix: {code}")
        # quick fixes are handled by the engine itself, so the scheduled Claude runs skip them
        path = os.path.join(review.FEEDBACK, f"{job_id}.json")
        entries = review._read_json(path, []) or []
        if entries:
            entries[-1].update(handled=True, handled_note="engine quick fix")
            review._write_json(path, entries)
        item.update(status="redo_requested", redo_note=f"quick fix: {code}")
        review._save_sent(item)
    try:
        await q.edit_message_reply_markup(reply_markup=None)
    except Exception:
        pass
    await q.message.reply_text(text)


def redo_note_hook(item, note):
    """Called by studio_review when Ather types a redo note: hand it to Claude."""
    kind = "redo_note" if review._stage(item) == "song" else "video_redo"
    engine.claude_task(kind, uid=review._uid(item), job_id=item.get("job_id", ""), note=note)


async def cmd_queue(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if review._is_admin(update):
        await update.message.reply_text(await asyncio.to_thread(engine.queue_summary))
    raise ApplicationHandlerStop


async def cmd_pause(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if review._is_admin(update):
        engine.set_state(paused=True)
        await update.message.reply_text("⏸ Studio paused: no new renders start (a running one finishes). /resume to continue.")
    raise ApplicationHandlerStop


async def cmd_resume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if review._is_admin(update):
        engine.set_state(paused=False)
        await update.message.reply_text("▶️ Studio resumed.\n\n" + await asyncio.to_thread(engine.queue_summary))
    raise ApplicationHandlerStop


async def cmd_inbox(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if review._is_admin(update):
        names = [n for n in sorted(os.listdir(engine.INBOX)) if not n.startswith(("_", ".")) and n not in ("README.txt", "done")]
        tasks = [t for t in engine.open_tasks() if t["kind"] == "gdoc_convert"]
        lines = ["📥 Inbox (E:\\AI\\content_studio\\inbox\\songs)"]
        lines += [f"• {n}" for n in names] or ["Empty — new songs render as soon as they land."]
        if tasks:
            lines.append(f"Google Docs waiting for Claude to convert: {len(tasks)}")
        await update.message.reply_text("\n".join(lines))
    raise ApplicationHandlerStop


def register(app):
    app.add_handler(CommandHandler("queue", cmd_queue), group=-1)
    app.add_handler(CommandHandler("pause", cmd_pause), group=-1)
    app.add_handler(CommandHandler("resume", cmd_resume), group=-1)
    app.add_handler(CommandHandler("inbox", cmd_inbox), group=-1)
    app.add_handler(CallbackQueryHandler(on_redo, pattern=r"^studio_redo:"), group=-1)
    app.add_handler(CallbackQueryHandler(on_edit, pattern=r"^studio_ed:"))
    app.add_handler(CallbackQueryHandler(on_fix, pattern=r"^studio_fix:"))
    app.add_handler(MessageHandler(filters.Document.ALL, on_document))
    review.REDO_NOTE_HOOK = redo_note_hook
    logging.info("[StudioRemote] song intake, edit/hold/discard, quick-fix redo, /queue /pause /resume /inbox")

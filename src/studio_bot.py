"""Markaz Studio review bot: its own Telegram bot, only for the content studio.

Runs as a separate process with STUDIO_BOT_TOKEN from .env, so studio reviews never share a
token with the gate bot or the camera feed. All logic lives in src/studio_review.py; this file
only wires it to its own bot.

Start: scripts\\start_studio_bot.bat (also started by start_telegram_bot.bat, i.e. /start_service
and /restart_service in the manager bot). Log: studio_bot_log.txt.
"""

import asyncio
import glob
import logging
import os
import socket
import subprocess
import sys
import threading
import time

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOCK_PORT = 47811  # one studio bot per PC: a second copy cannot bind this port


def _load_env(path):
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key, value = key.strip(), value.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = value


_load_env(os.path.join(ROOT_DIR, ".env"))
os.chdir(ROOT_DIR)
logging.basicConfig(format="%(asctime)s - %(levelname)s - %(message)s", level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)  # keep the bot token out of the log

from telegram import Update  # noqa: E402
from telegram.ext import Application, CommandHandler, ContextTypes, MessageHandler, filters  # noqa: E402

from src import studio_engine, studio_remote, studio_review  # noqa: E402
from telegram import Bot, InlineKeyboardButton, InlineKeyboardMarkup  # noqa: E402

HELP = (
    "🎛 Markaz Studio bot\n"
    "Send or share a song from Gemini (studio .song.md text or a .md file): it gets an ID and renders by itself "
    "outside the trading blocks (09:15–10:30, 14:30–15:30 weekdays).\n"
    "Songs and videos arrive here with ✅ Approve · 🔁 Redo · ❌ Reject. Redo offers quick fixes or a note.\n"
    "/queue — what's rendering · /pause · /resume · /inbox\n"
    "/studio — what's waiting · /song — all songs · /song MZ0005 — one song's trail\n"
    "/studio_channels — which YouTube login is which channel\n"
    "/reload — restart this bot (it also restarts by itself when its code changes)"
)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(HELP + f"\n\n(your chat id: {update.effective_chat.id})")


async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if await studio_review.handle_review_text(update, context):
        return
    if await studio_remote.on_text(update, context):
        return
    if studio_review._is_admin(update):
        await update.message.reply_text("Tap 🔁 Redo on a draft first, or reply to the draft with your note.\n\n" + HELP)


async def on_error(update, context: ContextTypes.DEFAULT_TYPE):
    logging.error(f"[StudioBot] {context.error}")


def _make_notify(token):
    """Engine messages to Ather, sent from the engine's own thread."""
    def notify(text, buttons=None):
        chat_id = studio_review._admin_chat_id()
        if not chat_id:
            return
        markup = InlineKeyboardMarkup([[InlineKeyboardButton(t, callback_data=d) for t, d in row] for row in buttons]) if buttons else None

        async def _send():
            async with Bot(token) as bot:
                await bot.send_message(chat_id=chat_id, text=text[:4000], reply_markup=markup)
        asyncio.run(_send())
    return notify


# ---------------------------------------------------------------- self-reload (14 Nov)
# When Claude (or anyone) changes the studio code, the bot restarts itself so Ather never has to.
# It only reloads if every changed file compiles, and never in the middle of a YouTube upload.
WATCH_GLOBS = ["src/studio_*.py", "src/social_media_uploader.py"]
START_BAT = os.path.join(ROOT_DIR, "scripts", "start_studio_bot.bat")


def _code_snapshot():
    snap = {}
    for pattern in WATCH_GLOBS:
        for path in glob.glob(os.path.join(ROOT_DIR, pattern)):
            try:
                snap[path] = os.path.getmtime(path)
            except OSError:
                pass
    return snap


def _restart_self(notify, reason):
    logging.info(f"[StudioBot] restarting itself: {reason}")
    try:
        notify(f"🔄 Studio bot restarting by itself ({reason}). Back in about 30 s.")
    except Exception:
        pass
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    subprocess.Popen(["cmd", "/c", START_BAT], cwd=ROOT_DIR, creationflags=flags)
    time.sleep(2)
    os._exit(0)


def _start_code_watcher(notify):
    def loop():
        base = _code_snapshot()
        warned = set()
        while True:
            time.sleep(30)
            now = _code_snapshot()
            changed = sorted(p for p in now if base.get(p) != now[p]) + sorted(p for p in base if p not in now)
            if not changed:
                continue
            time.sleep(10)  # let a multi-file edit finish
            now = _code_snapshot()
            broken = []
            for path in now:
                try:
                    with open(path, encoding="utf-8") as fh:
                        compile(fh.read(), path, "exec")
                except Exception as error:
                    broken.append(f"{os.path.basename(path)}: {str(error)[:150]}")
            if broken:
                key = tuple(broken)
                if key not in warned:
                    warned.add(key)
                    logging.error(f"[StudioBot] new code does not compile, staying on the old code: {broken}")
                    try:
                        notify("⚠️ New studio code has an error, so the bot keeps running the old code:\n" + "\n".join(broken))
                    except Exception:
                        pass
                continue
            if studio_review._publish_lock.locked():
                continue  # a YouTube upload is running; try again next round
            names = ", ".join(sorted({os.path.basename(p) for p in changed}))
            _restart_self(notify, f"new code: {names}")
    threading.Thread(target=loop, name="studio_code_watcher", daemon=True).start()


async def reload_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not studio_review._is_admin(update):
        return
    await update.message.reply_text("🔄 Restarting the studio bot…")
    threading.Thread(target=_restart_self, args=(context.bot_data.get("notify", lambda *_: None), "/reload"), daemon=True).start()


def main():
    token = (os.getenv("STUDIO_BOT_TOKEN") or "").strip()
    if not token:
        raise SystemExit("STUDIO_BOT_TOKEN is empty in .env")
    lock = None
    for _ in range(30):  # a self-restart waits here until the old copy has exited
        try:
            lock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            lock.bind(("127.0.0.1", LOCK_PORT))
            break
        except OSError:
            lock.close()
            lock = None
            time.sleep(2)
    if lock is None:
        raise SystemExit("Another studio bot is already running on this PC.")

    app = Application.builder().token(token).build()
    app.add_handler(CommandHandler(["start", "help"], start))
    studio_review.register(app, force=True)
    studio_remote.register(app)
    notify = _make_notify(token)
    app.bot_data["notify"] = notify
    app.add_handler(CommandHandler("reload", reload_cmd))
    studio_engine.start(notify)
    _start_code_watcher(notify)
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    app.add_error_handler(on_error)
    logging.info("[StudioBot] live")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()

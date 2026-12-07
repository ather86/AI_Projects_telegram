"""
Watchdog for the Telegram manager bot.

- Runs manager_bot.py and restarts it whenever it exits or crashes.
- Backs off (5s -> 10s -> ... max 5 min) if it keeps crashing quickly.
- Only one watchdog runs at a time.
- Started hidden at Windows login by the Startup-folder launcher.
"""
import os
import subprocess
import sys
import time
from datetime import datetime

import psutil

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PYTHON = os.path.join(ROOT, "venv", "Scripts", "python.exe")
BOT = os.path.join(ROOT, "src", "manager_bot.py")
BOT_LOG = os.path.join(ROOT, "manager_bot_log.txt")
WATCHDOG_LOG = os.path.join(ROOT, "watchdog_log.txt")
MAX_LOG_BYTES = 5 * 1024 * 1024
CREATE_NO_WINDOW = 0x08000000


def log(msg: str) -> None:
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S} [watchdog] {msg}\n"
    try:
        with open(WATCHDOG_LOG, "a", encoding="utf-8") as f:
            f.write(line)
    except Exception:
        pass


def trim(path: str) -> None:
    """Keep a log file from growing forever: keep its last ~1 MB."""
    try:
        if os.path.getsize(path) > MAX_LOG_BYTES:
            with open(path, "rb") as f:
                f.seek(-1024 * 1024, os.SEEK_END)
                tail = f.read()
            with open(path, "wb") as f:
                f.write(b"[log trimmed by watchdog]\n" + tail)
    except FileNotFoundError:
        pass
    except Exception as e:
        log(f"could not trim {path}: {e}")


def another_watchdog_running() -> bool:
    me = os.getpid()
    skip = {me}
    try:
        skip.update(p.pid for p in psutil.Process(me).parents())
    except Exception:
        pass
    for proc in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            if proc.info["pid"] in skip:
                continue
            if "manager_watchdog" in " ".join(proc.info["cmdline"] or []).lower():
                return True
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return False


STUDIO_START = os.path.join(ROOT, "scripts", "start_studio_bot.bat")
LINKEDIN_START = os.path.join(ROOT, "scripts", "start_linkedin_bot.bat")


def running(marker: str) -> bool:
    for proc in psutil.process_iter(["name", "cmdline"]):
        try:
            if marker in " ".join(proc.info["cmdline"] or []).lower():
                return True
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return False


def studio_bot_running() -> bool:
    return running("studio_bot")


def studio_keeper() -> None:
    """Keep the Markaz Studio bot (and its render engine) and the LinkedIn review bot running, also after a PC restart.
    Added 13 Nov 2026: after a reboot only the manager bot came back."""
    import threading

    def loop():
        time.sleep(90)  # let Windows and Drive settle after login
        while True:
            try:
                env = open(os.path.join(ROOT, ".env"), encoding="utf-8").read()
                if "STUDIO_BOT_TOKEN=" in env and os.path.exists(STUDIO_START) and not studio_bot_running():
                    subprocess.Popen(["cmd", "/c", STUDIO_START], cwd=ROOT, creationflags=CREATE_NO_WINDOW)
                    log("studio bot was not running; started it")
                    time.sleep(60)
                # (14 Nov) keep the LinkedIn review bot up too, so Ather never starts it by hand
                if "LINKEDIN_BOT_TOKEN=" in env and os.path.exists(LINKEDIN_START) and not running("src.linkedin_review_bot"):
                    subprocess.Popen(["cmd", "/c", LINKEDIN_START], cwd=ROOT, creationflags=CREATE_NO_WINDOW)
                    log("linkedin review bot was not running; started it")
                    time.sleep(60)
            except Exception as e:
                log(f"studio keeper: {e}")
            time.sleep(120)

    threading.Thread(target=loop, name="studio_keeper", daemon=True).start()


COMFY_START = os.path.join(ROOT, "scripts", "start_comfyui.bat")
COMFY_OFF_FLAG = r"E:\AI\content_studio\engine\comfy_keeper_off"


def comfy_up() -> bool:
    import socket
    try:
        with socket.create_connection(("127.0.0.1", 8188), timeout=3):
            return True
    except OSError:
        return False


def comfy_keeper() -> None:
    """(17 Nov 2026, Ather) Keep ComfyUI running so the Markaz studio runs never stall on a closed ComfyUI.
    Starts scripts/start_comfyui.bat when port 8188 has been closed for ~1 min and no ComfyUI main.py is alive.
    To keep ComfyUI off on purpose, create the file E:\\AI\\content_studio\\engine\\comfy_keeper_off."""
    import threading

    def comfy_process_alive() -> bool:
        for proc in psutil.process_iter(["cmdline"]):
            try:
                cmd = " ".join(proc.info["cmdline"] or []).lower()
                if "main.py" in cmd and ("--lowvram" in cmd or "comfyui" in cmd):
                    return True
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        return False

    def loop():
        time.sleep(120)  # let Windows settle after login
        while True:
            try:
                if not os.path.exists(COMFY_OFF_FLAG) and os.path.exists(COMFY_START) and not comfy_up():
                    time.sleep(60)
                    if not comfy_up() and not comfy_process_alive():
                        subprocess.Popen(["cmd", "/c", COMFY_START], cwd=ROOT)
                        log("ComfyUI was not running; started it")
                        time.sleep(300)  # give it time to load before checking again
            except Exception as e:
                log(f"comfy keeper: {e}")
            time.sleep(120)

    threading.Thread(target=loop, name="comfy_keeper", daemon=True).start()


def main() -> None:
    if another_watchdog_running():
        log("another watchdog is already running; exiting")
        return
    log(f"watchdog started (pid={os.getpid()})")
    studio_keeper()
    comfy_keeper()
    delay = 5
    while True:
        trim(BOT_LOG)
        trim(WATCHDOG_LOG)
        started = time.time()
        try:
            with open(BOT_LOG, "a", encoding="utf-8") as out:
                proc = subprocess.Popen(
                    [PYTHON, "-B", "-u", BOT],
                    cwd=ROOT, stdout=out, stderr=subprocess.STDOUT,
                    creationflags=CREATE_NO_WINDOW,
                )
                log(f"bot started (pid={proc.pid})")
                code = proc.wait()
        except Exception as e:
            code = -1
            log(f"failed to launch bot: {e}")
        ran = time.time() - started

        if code == 3:
            log("bot says another copy is already running; checking again in 15s")
            time.sleep(15)
            continue
        if ran > 120:
            delay = 5  # it ran fine for a while, so restart quickly
        log(f"bot exited with code {code} after {int(ran)}s; restarting in {delay}s")
        time.sleep(delay)
        delay = min(delay * 2, 300)


if __name__ == "__main__":
    main()

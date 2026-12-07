"""Studio engine: the worker behind the Markaz Studio bot.

Runs inside the studio bot process (src/studio_bot.py starts it). It does every step that
follows fixed rules, so a song sent from the phone renders without any Claude session:

  intake   a .song.md text (shared/pasted in Telegram, or dropped in inbox/songs) -> song ID,
           content_studio/songs/<ID>/song.md + song.json -> song jobs queued automatically
  render   one ComfyUI job at a time (ACE-Step 1.5 XL, tiled decode) -> review ticket in outbox
  redo     quick fixes (tempo, key, voice, seed) re-render here; typed notes become Claude tasks
  blocks   no GPU job starts inside the trading blocks (weekdays 09:15-10:30, 14:30-15:30)
  resume   jobs live in content_studio/engine/jobs/*.json; after a crash or restart the engine
           picks up where it was (re-checks ComfyUI history, re-submits lost jobs)
  claude   judgement work goes to content_studio/engine/claude_tasks/*.json; if
           STUDIO_ROUTINE_URL + STUDIO_ROUTINE_TOKEN are in .env the engine wakes the
           on-demand Claude routine; Claude writes results to engine/claude_results/<task>.json

Settings (.env, all optional): COMFY_URL, COMFY_OUTPUT_DIR, STUDIO_GPU_BLOCKS
("09:15-10:30,14:30-15:30"), STUDIO_DEFAULT_TAKES (1), STUDIO_ROUTINE_URL, STUDIO_ROUTINE_TOKEN.
"""

import glob
import json
import logging
import os
import random
import re
import shutil
import threading
import time
import urllib.request
from datetime import datetime, timedelta

try:
    from src import studio_registry as registry
except ImportError:
    import studio_registry as registry

STUDIO_DIR = os.getenv("STUDIO_DIR", r"E:\AI\content_studio")
SONGS = os.path.join(STUDIO_DIR, "songs")
INBOX = os.path.join(STUDIO_DIR, "inbox", "songs")
INBOX_DONE = os.path.join(INBOX, "done")
OUTBOX = os.path.join(STUDIO_DIR, "outbox")
QUEUE = os.path.join(STUDIO_DIR, "queue")
ENGINE = os.path.join(STUDIO_DIR, "engine")
JOBS = os.path.join(ENGINE, "jobs")
CLAUDE_TASKS = os.path.join(ENGINE, "claude_tasks")
CLAUDE_RESULTS = os.path.join(ENGINE, "claude_results")
STATE_FILE = os.path.join(ENGINE, "state.json")

COMFY = os.getenv("COMFY_URL", "http://127.0.0.1:8188").rstrip("/")
COMFY_OUT = os.getenv("COMFY_OUTPUT_DIR", r"D:\StabilityMatrix-win-x64\Data\Images\Text2Img")
DEFAULT_TAKES = int(os.getenv("STUDIO_DEFAULT_TAKES", "1") or 1)
TICK = 10

KEYS = ["C", "C#", "D", "D#", "E", "F", "F#", "G", "G#", "A", "A#", "B"]
FLATS = {"Db": "C#", "Eb": "D#", "Gb": "F#", "Ab": "G#", "Bb": "A#"}
LANGS = {"ar", "bn", "en", "fa", "hi", "ne", "pa", "sa", "ta", "te", "ur"}
FIELDS = ["song_uid", "title", "slug", "channel", "language", "bpm", "key", "time_signature", "duration_s",
          "takes", "voice", "style_tags", "reference_song", "source"]
SINGERS = ["arijit", "kk ", "k.k.", "atif", "sonu nigam", "shreya", "jubin", "rahat", "nusrat", "lata",
           "kishore", "rafi", "mohit chauhan", "shaan", "sunidhi", "neha kakkar", "badshah", "diljit",
           "armaan malik", "papon", "sidhu", "honey singh", "udit narayan", "kumar sanu", "ali sethi"]
VOICES = ["warm baritone", "bright tenor", "raw husky voice", "soft breathy voice"]

_lock = threading.RLock()
_notify = None  # set by start(): function(text, buttons=None)


# ------------------------------------------------------------------ small helpers

def _now():
    return datetime.now().astimezone()


def _iso():
    return _now().isoformat(timespec="seconds")


def _read(path, default=None):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def _write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def _say(text, buttons=None):
    logging.info(f"[Engine] {text.splitlines()[0][:160]}")
    if _notify:
        try:
            _notify(text, buttons)
        except Exception as error:
            logging.error(f"[Engine] notify failed: {error}")


def _event(uid, what, job_id="", note="", **kw):
    try:
        registry.event(uid, what, job_id, note, **kw)
    except Exception as error:
        logging.error(f"[Engine] registry: {error}")


def state():
    return _read(STATE_FILE, {}) or {}


def set_state(**kw):
    with _lock:
        st = state()
        st.update(kw)
        _write(STATE_FILE, st)
        return st


# ------------------------------------------------------------------ GPU blocks

def _blocks():
    out = []
    for part in os.getenv("STUDIO_GPU_BLOCKS", "09:15-10:30,14:30-15:30").split(","):
        m = re.match(r"\s*(\d{1,2}):(\d{2})\s*-\s*(\d{1,2}):(\d{2})", part)
        if m:
            a, b, c, d = map(int, m.groups())
            out.append((a * 60 + b, c * 60 + d))
    return out


def blocked_until(start=None, minutes=0):
    """None if a job of `minutes` can run from `start` without touching a block (weekdays only),
    else the datetime the current/next block ends."""
    start = start or _now()
    if start.weekday() >= 5:
        return None
    s = start.hour * 60 + start.minute
    e = s + max(minutes, 0)
    for a, b in _blocks():
        if s < b and e > a:  # overlaps
            return start.replace(hour=b // 60, minute=b % 60, second=0, microsecond=0)
    return None


def _est_minutes(job):
    return int(job.get("params", {}).get("duration_s", 180) * 1.6 / 60) + 2


# ------------------------------------------------------------------ parsing a song

def _marker(text, name):
    """Where a section heading (## LYRICS / LYRICS) is: a line of its own, else the upper-case word."""
    m = re.search(rf"(?m)^[ \t]*#*[ \t]*{name}[ \t]*:?[ \t]*$", text)
    return m or re.search(rf"(?<![A-Za-z]){name}(?![A-Za-z])", text)


def _section(text, name, stops):
    m = _marker(text, name)
    if not m:
        return ""
    rest = text[m.end():]
    cut = len(rest)
    for s in stops:
        n = _marker(rest, s)
        if n:
            cut = min(cut, n.start())
    return rest[:cut].strip()


def _sections(block):
    """'[verse] a b c\n[chorus] ...' -> [(tag, [lines])]"""
    parts = re.split(r"\[([a-z\- ]+)\]", block, flags=re.I)
    out = []
    for i in range(1, len(parts), 2):
        body = parts[i + 1].strip()
        lines = [l.strip() for l in body.splitlines() if l.strip()]
        out.append((parts[i].strip().lower(), lines))
    return out


def _restore_lines(lyr, roman):
    """A Google Doc export flattens each section to one line. Split the Devanagari words the way
    the Roman lines split (Roman lines start with a capital letter)."""
    rs = dict()
    for i, (tag, lines) in enumerate(roman):
        rs[i] = lines
    fixed = []
    for i, (tag, lines) in enumerate(lyr):
        if len(lines) == 1 and len(lines[0].split()) > 9:
            words = lines[0].split()
            rlines = rs.get(i) or []
            if len(rlines) == 1:
                rlines = re.split(r"(?<=[a-z,'\.!?])\s+(?=[A-Z])", rlines[0])
                # a capitalised name inside a line ("Kaali Thar") must not start a new line:
                # fold pieces of 1-2 words into the next piece (the last one into the previous)
                merged = []
                for piece in rlines:
                    if merged and len(merged[-1].split()) < 3:
                        merged[-1] += " " + piece
                    else:
                        merged.append(piece)
                if len(merged) > 1 and len(merged[-1].split()) < 3:
                    merged[-2] += " " + merged.pop()
                rlines = merged
            counts = [len(r.split()) for r in rlines]
            if counts and sum(counts) == len(words):
                new, k = [], 0
                for c in counts:
                    new.append(" ".join(words[k:k + c]))
                    k += c
                lines = new
            else:
                lines = [" ".join(words[j:j + 6]) for j in range(0, len(words), 6)]
        fixed.append((tag, lines))
    return fixed


def parse_song(text):
    """Parse a studio .song.md (normal or flattened). Returns (song dict, problems list)."""
    text = text.replace("\r\n", "\n").strip()
    lm = _marker(text, "LYRICS")
    head = text[:lm.start()] if lm else text
    meta = {}
    keys = "|".join(FIELDS)
    for m in re.finditer(rf"(?i)\b({keys})\s*:\s*(.*?)(?=\s+\b(?:{keys})\s*:|\n---|$)", head, flags=re.S):
        meta[m.group(1).lower()] = m.group(2).strip().strip("-").strip()
    lyrics_raw = _section(text, "LYRICS", ["ROMAN", "NOTES"])
    roman_raw = _section(text, "ROMAN", ["NOTES"])
    notes = _section(text, "NOTES", [])
    lyr, rom = _sections(lyrics_raw), _sections(roman_raw)
    lyr = _restore_lines(lyr, rom)

    problems = []
    title = meta.get("title", "").strip()
    if not title:
        problems.append("no title")
    if not lyr:
        problems.append("no lyrics with [verse]/[chorus] tags")
    slug = re.sub(r"[^a-z0-9]+", "_", (meta.get("slug") or title).lower()).strip("_")[:30] or "song"
    try:
        bpm = max(50, min(180, int(re.findall(r"\d+", meta.get("bpm", "80"))[0])))
    except Exception:
        bpm = 80
    key = normalise_key(meta.get("key", "")) or "D minor"
    lang = (meta.get("language") or "hi").lower()[:2]
    if lang not in LANGS:
        lang = "hi"
    try:
        dur = max(60, min(240, int(re.findall(r"\d+", meta.get("duration_s", "180"))[0])))
    except Exception:
        dur = 180
    try:
        takes = max(1, min(3, int(re.findall(r"\d+", meta.get("takes", str(DEFAULT_TAKES)))[0])))
    except Exception:
        takes = DEFAULT_TAKES
    takes = DEFAULT_TAKES  # Ather, 12 Nov: 1 take by default whatever the file says; Edit can change it
    voice = meta.get("voice", "")
    style = meta.get("style_tags", "")
    tags_low = f" {voice} {style} ".lower()
    named = [s.strip() for s in SINGERS if s in tags_low]
    if named:
        problems.append("style tags name a real singer (" + ", ".join(named) + "); describe the sound instead")
    channel = meta.get("channel", "markaz").lower()
    channel = "ai_with_ather" if "ai" in channel and "ather" in channel else "markaz"
    lyrics_text = "\n\n".join(f"[{tag}]\n" + "\n".join(lines) for tag, lines in lyr)
    song = {"title": title, "slug": slug, "channel": channel, "language": lang, "bpm": bpm, "key": key,
            "duration_s": dur, "takes": takes, "voice": voice, "style_tags": style,
            "reference_song": meta.get("reference_song", ""), "lyrics": lyrics_text,
            "roman": "\n\n".join(f"[{t}]\n" + "\n".join(l) for t, l in rom), "notes": notes,
            "source": meta.get("source", "")}
    return song, problems


def normalise_key(raw):
    m = re.match(r"\s*([A-Ga-g])([#b]?)\s*(major|minor|maj|min|m)?", raw or "")
    if not m:
        return ""
    note = m.group(1).upper() + (m.group(2) or "")
    note = FLATS.get(note, note)
    if note not in KEYS:
        return ""
    mode = "minor" if (m.group(3) or "").lower() in ("minor", "min", "m") else "major"
    return f"{note} {mode}"


def shift_key(key, step):
    note, mode = (normalise_key(key) or "D minor").split()
    return f"{KEYS[(KEYS.index(note) + step) % 12]} {mode}"


def tags_for(song):
    parts = [p for p in [song.get("style_tags", ""), song.get("voice", "")] if p]
    base = ", ".join(parts)
    extra = f", {song['key']}, {song['bpm']} bpm, clear diction, vocal-forward mix"
    return (base + extra).strip(", ")


# ------------------------------------------------------------------ intake

def intake_text(text, source="telegram"):
    """Register a song from its .song.md text and queue its takes. Returns (uid, song, problems)."""
    song, problems = parse_song(text)
    if problems:
        return None, song, problems
    with _lock:
        uid = registry.new(song["slug"], song["title"], song["channel"])
        folder = os.path.join(SONGS, uid)
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, "song.md"), "w", encoding="utf-8") as fh:
            fh.write(text)
        song.update(uid=uid, received=_iso(), received_from=source)
        old = _read(os.path.join(folder, "song.json"))
        if old and old.get("jobs_created"):
            return uid, old, ["already registered as " + uid + " (no new render)"]
        _write(os.path.join(folder, "song.json"), song)
        _event(uid, f"lyrics received ({source})", stage="song_render", lyrics=os.path.join(folder, "song.md"))
        for n in range(1, song["takes"] + 1):
            queue_song_job(uid, song, take=n)
        song["jobs_created"] = True
        _write(os.path.join(folder, "song.json"), song)
    return uid, song, []


def queue_song_job(uid, song, take, version=1, change="", seed=None):
    job_id = f"{uid}_{song['slug']}_t{take}" + (f"_v{version}" if version > 1 else "")
    job = {"job_id": job_id, "kind": "song", "uid": uid, "slug": song["slug"], "take": take,
           "version": version, "change": change, "status": "queued", "created": _now().isoformat(),
           "attempts": 0, "prompt_id": None,
           "params": {"title": song["title"], "tags": tags_for(song), "lyrics": song["lyrics"],
                      "bpm": song["bpm"], "key": song["key"], "language": song["language"],
                      "duration_s": song["duration_s"], "seed": seed or random.randint(10**7, 10**9)}}
    _write(os.path.join(JOBS, job_id + ".json"), job)
    _event(uid, "song take queued" + (f" ({change})" if change else ""), job_id)
    return job


BOT_ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _gdoc_text(doc_id):
    """Export a Google Doc as plain text with token_drive.json (scripts\\drive_login.bat). None if not possible."""
    token = os.path.join(BOT_ROOT_DIR, "token_drive.json")
    if not doc_id or not os.path.exists(token):
        return None
    try:
        from google.oauth2.credentials import Credentials
        from google.auth.transport.requests import Request
        import googleapiclient.discovery
        creds = Credentials.from_authorized_user_file(token)
        if not creds.valid and creds.expired and creds.refresh_token:
            creds.refresh(Request())
            with open(token, "w") as fh:
                fh.write(creds.to_json())
        drive = googleapiclient.discovery.build("drive", "v3", credentials=creds, cache_discovery=False)
        data = drive.files().export(fileId=doc_id, mimeType="text/plain").execute()
        text = data.decode("utf-8-sig") if isinstance(data, bytes) else str(data)
        return text.replace("\r\n", "\n").replace("\u000b", "\n")
    except Exception as error:
        logging.error(f"[Engine] Drive export failed for {doc_id}: {error}")
        return None


def scan_inbox():
    """Plain .song.md/.txt files are taken in; Google Docs (.gdoc) become a Claude task."""
    os.makedirs(INBOX_DONE, exist_ok=True)
    st = state()
    seen = set(st.get("gdocs_seen", []))
    for path in sorted(glob.glob(os.path.join(INBOX, "*"))):
        name = os.path.basename(path)
        if os.path.isdir(path) or name.startswith(("_", ".")) or name == "README.txt":
            continue
        if name.endswith(".gdoc"):
            if name not in seen:
                doc = _read(path, {}) or {}
                text = _gdoc_text(doc.get("doc_id"))
                if text:
                    uid, song, problems = intake_text(text, source=f"gdoc/{name}")
                    if uid and not problems:
                        shutil.move(path, os.path.join(INBOX_DONE, name))
                        _say(song_card(uid), card_buttons(uid))
                        continue
                    _say(f"⚠️ Google Doc {name} read, but not taken: " + "; ".join(problems) + ". Claude will fix it.")
                claude_task("gdoc_convert", note=f"Google Doc {name} (doc_id {doc.get('doc_id')}) in inbox/songs: "
                            "read it at https://docs.google.com/document/d/<doc_id>/mobilebasic, restore line breaks, "
                            "save the text as inbox/songs/<slug>.song.md, then move the .gdoc to inbox/songs/done/.",
                            ref=name)
                seen.add(name)
                set_state(gdocs_seen=sorted(seen))
                _say(f"📄 Found a Google Doc in the inbox: {name}. Claude will convert it, then it renders by itself.")
            continue
        if not name.endswith((".song.md", ".md", ".txt")):
            continue
        try:
            with open(path, encoding="utf-8") as fh:
                text = fh.read()
            uid, song, problems = intake_text(text, source=f"inbox/{name}")
            shutil.move(path, os.path.join(INBOX_DONE, name))
            if uid and not problems:
                _say(song_card(uid), card_buttons(uid))
            else:
                _say(f"⚠️ Inbox file {name} not taken: " + "; ".join(problems))
        except Exception as error:
            logging.error(f"[Engine] inbox {name}: {error}", exc_info=True)


# ------------------------------------------------------------------ cards and controls

def song_jobs(uid):
    return [j for j in (_read(p) for p in sorted(glob.glob(os.path.join(JOBS, f"{uid}_*.json")))) if j]


def song_card(uid):
    song = _read(os.path.join(SONGS, uid, "song.json"), {}) or {}
    jobs = [j for j in song_jobs(uid) if j["status"] in ("queued", "held", "submitted")]
    when = ""
    if any(j["status"] == "held" for j in jobs):
        when = "⏸ On hold."
    elif jobs:
        until = blocked_until(minutes=_est_minutes(jobs[0]))
        when = (f"⏳ Starts {until:%H:%M} (GPU reserved for trading until then)." if until
                else "🎵 Rendering starts now (about 5 min per take).")
    return (f"🎼 [{uid}] {song.get('title')}\n{song.get('bpm')} BPM · {song.get('key')} · {song.get('language')} · "
            f"~{song.get('duration_s')} s · {song.get('takes')} take(s)\n"
            f"{(song.get('voice') or '')[:120]}\n{when}")


def card_buttons(uid):
    held = any(j["status"] == "held" for j in song_jobs(uid))
    return [[("✏️ Edit", f"studio_ed:{uid}:menu"),
             ("▶️ Resume" if held else "⏸ Hold", f"studio_ed:{uid}:{'resume' if held else 'hold'}"),
             ("🗑 Discard", f"studio_ed:{uid}:discard")]]


def edit_buttons(uid):
    return [[("BPM −6", f"studio_ed:{uid}:bpm-"), ("BPM +6", f"studio_ed:{uid}:bpm+")],
            [("Key ↓", f"studio_ed:{uid}:key-"), ("Key ↑", f"studio_ed:{uid}:key+")],
            [("−15 s", f"studio_ed:{uid}:len-"), ("+15 s", f"studio_ed:{uid}:len+")],
            [("1 take", f"studio_ed:{uid}:takes1"), ("2 takes", f"studio_ed:{uid}:takes2")],
            [("✅ Done", f"studio_ed:{uid}:done")]]


def edit_song(uid, action):
    """Apply a card button. Returns (text, buttons)."""
    with _lock:
        path = os.path.join(SONGS, uid, "song.json")
        song = _read(path)
        if not song:
            return f"No song {uid}.", None
        waiting = [j for j in song_jobs(uid) if j["status"] in ("queued", "held")]
        if action == "menu":
            return song_card(uid) + "\n\nChange before it renders:", edit_buttons(uid)
        if action == "done":
            return song_card(uid), card_buttons(uid)
        if action in ("hold", "resume"):
            for j in waiting:
                j["status"] = "held" if action == "hold" else "queued"
                _write(os.path.join(JOBS, j["job_id"] + ".json"), j)
            _event(uid, "on hold" if action == "hold" else "resumed")
            return song_card(uid), card_buttons(uid)
        if action == "discard":
            return f"🗑 Discard [{uid}] {song['title']}? Queued takes are cancelled; nothing is deleted.", \
                [[("🗑 Yes, discard", f"studio_ed:{uid}:discardyes"), ("Keep", f"studio_ed:{uid}:done")]]
        if action == "discardyes":
            for j in waiting:
                j["status"] = "cancelled"
                _write(os.path.join(JOBS, j["job_id"] + ".json"), j)
            _event(uid, "discarded from Telegram", stage="rejected")
            return f"🗑 [{uid}] discarded.", None
        if not waiting:
            return "It is already rendering or done; use 🔁 Redo on the take instead.", None
        if action in ("bpm-", "bpm+"):
            song["bpm"] = max(50, min(180, song["bpm"] + (6 if action == "bpm+" else -6)))
        elif action in ("key-", "key+"):
            song["key"] = shift_key(song["key"], 1 if action == "key+" else -1)
        elif action in ("len-", "len+"):
            song["duration_s"] = max(60, min(240, song["duration_s"] + (15 if action == "len+" else -15)))
        elif action in ("takes1", "takes2"):
            want = 1 if action == "takes1" else 2
            have = [j for j in song_jobs(uid) if j["status"] != "cancelled"]
            if want > len(have):
                queue_song_job(uid, song, take=len(have) + 1)
            elif want < len(have):
                for j in [j for j in waiting if j["take"] > want]:
                    j["status"] = "cancelled"
                    _write(os.path.join(JOBS, j["job_id"] + ".json"), j)
            song["takes"] = want
        _write(path, song)
        for j in [j for j in song_jobs(uid) if j["status"] in ("queued", "held")]:
            j["params"].update(bpm=song["bpm"], key=song["key"], duration_s=song["duration_s"], tags=tags_for(song))
            _write(os.path.join(JOBS, j["job_id"] + ".json"), j)
        _event(uid, f"edited before render: {action}")
        return song_card(uid) + "\n\nChange before it renders:", edit_buttons(uid)


def quick_fix(job_id, code):
    """Redo with a fixed change: f faster, s slower, u key up, d key down, v other voice, r new seed."""
    with _lock:
        src = _read(os.path.join(JOBS, job_id + ".json"))
        if not src:
            return f"I can't find the job {job_id}. Use ✍️ Write a note instead."
        uid = src["uid"]
        song = _read(os.path.join(SONGS, uid, "song.json")) or {}
        p = dict(src["params"])
        change = {"f": "faster", "s": "slower", "u": "key up", "d": "key down", "v": "other voice", "r": "new seed"}[code]
        if code in "fs":
            p["bpm"] = max(50, min(180, p["bpm"] + (6 if code == "f" else -6)))
        if code in "ud":
            p["key"] = shift_key(p["key"], 1 if code == "u" else -1)
        tags = p["tags"]
        tags = re.sub(r"\b[A-G][#b]? (major|minor)\b", p["key"], tags)
        tags = re.sub(r"\b\d{2,3} bpm\b", f"{p['bpm']} bpm", tags)
        if code == "v":
            cur = next((v for v in VOICES if v in tags), None)
            nxt = VOICES[(VOICES.index(cur) + 1) % len(VOICES)] if cur else VOICES[0]
            tags = tags.replace(cur, nxt) if cur else f"{nxt}, {tags}"
            change = f"voice: {nxt}"
        p["tags"] = tags
        versions = [j.get("version", 1) for j in song_jobs(uid) if j.get("take") == src["take"]]
        song_like = dict(song or {}, slug=src["slug"], title=p["title"], lyrics=p["lyrics"], bpm=p["bpm"],
                         key=p["key"], language=p["language"], duration_s=p["duration_s"])
        job = queue_song_job(uid, song_like, take=src["take"], version=max(versions + [1]) + 1, change=change)
        job["params"] = dict(p, seed=random.randint(10**7, 10**9))
        job["from_job"] = job_id
        _write(os.path.join(JOBS, job["job_id"] + ".json"), job)
        until = blocked_until(minutes=_est_minutes(job))
        when = f"starts {until:%H:%M} (trading block)" if until else "rendering now, about 5 min"
        return f"🔁 [{uid}] New take {job['job_id']} ({change}): {when}."


# ------------------------------------------------------------------ ComfyUI

def _http(method, path, body=None, timeout=15):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(COMFY + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"} if data else {})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode() or "{}")


def comfy_up():
    try:
        _http("GET", "/system_stats", timeout=5)
        return True
    except Exception:
        return False


def comfy_busy():
    q = _http("GET", "/queue")
    return len(q.get("queue_running", [])) + len(q.get("queue_pending", []))


def song_graph(job):
    p = job["params"]
    seed = int(p["seed"])
    return {
        "104": {"class_type": "UNETLoader", "inputs": {"unet_name": "acestep_v1.5_xl_base_bf16.safetensors", "weight_dtype": "fp8_e4m3fn"}},
        "106": {"class_type": "VAELoader", "inputs": {"vae_name": "ace_1.5_vae.safetensors"}},
        "105": {"class_type": "DualCLIPLoader", "inputs": {"clip_name1": "qwen_0.6b_ace15.safetensors", "clip_name2": "qwen_4b_ace15.safetensors", "type": "ace", "device": "default"}},
        "78": {"class_type": "ModelSamplingAuraFlow", "inputs": {"model": ["104", 0], "shift": 2}},
        "98": {"class_type": "EmptyAceStep1.5LatentAudio", "inputs": {"seconds": p["duration_s"], "batch_size": 1}},
        "94": {"class_type": "TextEncodeAceStepAudio1.5", "inputs": {
            "clip": ["105", 0], "tags": p["tags"], "lyrics": p["lyrics"], "seed": seed, "bpm": int(p["bpm"]),
            "duration": float(p["duration_s"]), "timesignature": "4", "language": p["language"],
            "keyscale": p["key"], "generate_audio_codes": True, "cfg_scale": 2,
            "temperature": 0.85, "top_p": 0.9, "top_k": 0, "min_p": 0}},
        "47": {"class_type": "ConditioningZeroOut", "inputs": {"conditioning": ["94", 0]}},
        "3": {"class_type": "KSampler", "inputs": {"model": ["78", 0], "positive": ["94", 0], "negative": ["47", 0], "latent_image": ["98", 0], "seed": seed, "steps": 50, "cfg": 4, "sampler_name": "euler", "scheduler": "normal", "denoise": 0.96}},
        "18": {"class_type": "VAEDecodeAudioTiled", "inputs": {"samples": ["3", 0], "vae": ["106", 0], "tile_size": 512, "overlap": 64}},
        "107": {"class_type": "SaveAudioMP3", "inputs": {"audio": ["18", 0], "filename_prefix": f"audio/{job['job_id']}", "quality": "320k"}},
        "108": {"class_type": "SaveAudio", "inputs": {"audio": ["18", 0], "filename_prefix": f"audio/flac/{job['job_id']}"}},  # lossless copy for DistroKid (19 Nov)
    }


def _save_job(job):
    _write(os.path.join(JOBS, job["job_id"] + ".json"), job)


def _finish_song(job, outputs):
    files = [f for node in outputs.values() for f in node.get("audio", [])]
    if not files:
        raise RuntimeError("ComfyUI finished without an audio file")
    f = next((x for x in files if x["filename"].lower().endswith(".mp3")), files[0])
    path = os.path.join(COMFY_OUT, f.get("subfolder", ""), f["filename"])
    lossless = next((x for x in files if x["filename"].lower().endswith(".flac")), None)
    flac_path = os.path.join(COMFY_OUT, lossless.get("subfolder", ""), lossless["filename"]) if lossless else ""
    p = job["params"]
    change = f" · change: {job['change']}" if job.get("change") else ""
    song = _read(os.path.join(SONGS, job["uid"], "song.json"), {}) or {}
    ticket = {"job_id": job["job_id"], "song_uid": job["uid"], "song_id": job["slug"], "stage": "song",
              "channel": song.get("channel", "markaz"), "kind": "audio", "file": path, "flac": flac_path,
              "title": f"{p['title']} (take {job['take']}" + (f" v{job['version']})" if job.get("version", 1) > 1 else ")"),
              "performer": "Ather khan",
              "caption": f"{p['title']} — take {job['take']}{change}. {p['bpm']} BPM, {p['key']}, ~{p['duration_s']} s, "
                         f"seed {p['seed']}.\nApprove = goes to video. Redo = quick fix or a note. Reject = delete."}
    _write(os.path.join(OUTBOX, job["job_id"] + ".json"), ticket)
    job.update(status="done", output=path, finished=_iso())
    _save_job(job)
    _event(job["uid"], "take rendered, sent for review", job["job_id"])


def _tick_jobs():
    jobs = sorted((j for j in (_read(p) for p in glob.glob(os.path.join(JOBS, "*.json"))) if j),
                  key=lambda j: j.get("created", ""))
    running = [j for j in jobs if j["status"] == "submitted"]
    if (running or [j for j in jobs if j["status"] == "queued"]) and not comfy_up():
        if not state().get("comfy_down_told"):
            set_state(comfy_down_told=_iso())
            _say("⚠️ ComfyUI isn't answering, so renders are waiting. Start it (StabilityMatrix or "
                 "/restart_service in the manager bot) and they resume by themselves.")
        return
    if state().get("comfy_down_told"):
        set_state(comfy_down_told=None)
        _say("✅ ComfyUI is back; renders resume.")
    for job in running:
        hist = _http("GET", f"/history/{job['prompt_id']}").get(job["prompt_id"])
        if hist:
            status = (hist.get("status") or {}).get("status_str")
            if status == "success":
                try:
                    _finish_song(job, hist.get("outputs", {}))
                except Exception as error:
                    job.update(status="failed", error=str(error))
                    _save_job(job)
                    _say(f"⚠️ [{job['uid']}] {job['job_id']} finished without audio: {error}")
            elif status == "error":
                msgs = [m for m in (hist.get("status") or {}).get("messages", []) if m[0] == "execution_error"]
                err = (msgs[0][1].get("exception_message", "") if msgs else "")[:200]
                job["attempts"] = job.get("attempts", 0) + 1
                job.update(status="queued" if job["attempts"] < 2 else "failed", error=err, prompt_id=None)
                _save_job(job)
                if job["status"] == "failed":
                    _say(f"⚠️ [{job['uid']}] {job['job_id']} failed twice in ComfyUI: {err}")
            return  # one job at a time
        q = _http("GET", "/queue")
        ids = [x[1] for x in q.get("queue_running", []) + q.get("queue_pending", [])]
        if job["prompt_id"] in ids:
            return  # still rendering
        # ComfyUI restarted and lost it: submit again
        job.update(status="queued", prompt_id=None, attempts=job.get("attempts", 0) + 1)
        _save_job(job)
        logging.info(f"[Engine] {job['job_id']} lost by ComfyUI, re-queued")
        return
    if state().get("paused"):
        return
    queued = [j for j in jobs if j["status"] == "queued"]
    if not queued:
        return
    job = queued[0]
    if blocked_until(minutes=_est_minutes(job)):
        return
    if comfy_busy():
        return  # someone else (a Claude session) is rendering
    res = _http("POST", "/prompt", {"prompt": song_graph(job), "client_id": "studio-engine"})
    if res.get("node_errors"):
        job.update(status="failed", error=json.dumps(res["node_errors"])[:300])
        _save_job(job)
        _say(f"⚠️ [{job['uid']}] {job['job_id']} was refused by ComfyUI: {job['error'][:200]}")
        return
    job.update(status="submitted", prompt_id=res["prompt_id"], submitted=_iso())
    _save_job(job)
    _event(job["uid"], "take rendering", job["job_id"])


# ------------------------------------------------------------------ Claude tasks (Phase 3)

def claude_task(kind, uid="", job_id="", note="", ref=""):
    task_id = f"{datetime.now():%Y%m%d-%H%M%S}-{kind}" + (f"-{uid}" if uid else "")
    task = {"task_id": task_id, "kind": kind, "uid": uid, "job_id": job_id, "note": note, "ref": ref,
            "status": "open", "created": _iso()}
    _write(os.path.join(CLAUDE_TASKS, task_id + ".json"), task)
    if uid:
        _event(uid, f"Claude task: {kind}", job_id, note)
    wake_claude(f"{kind}: {note[:200]}")
    return task


def open_tasks():
    return [t for t in (_read(p) for p in sorted(glob.glob(os.path.join(CLAUDE_TASKS, "*.json")))) if t
            and t.get("status") in ("open", "claimed")]


def wake_claude(reason):
    url = os.getenv("STUDIO_ROUTINE_URL", "").strip()
    token = os.getenv("STUDIO_ROUTINE_TOKEN", "").strip()
    if not (url and token):
        return False
    st = state()
    last = st.get("claude_fired_at")
    if last and _now() - datetime.fromisoformat(last) < timedelta(minutes=10):
        set_state(claude_wake_pending=True)
        return False
    text = (f"Studio engine wake-up ({_iso()}): {reason}. Process every open task in "
            "E:\\AI\\content_studio\\engine\\claude_tasks.")
    req = urllib.request.Request(url, data=json.dumps({"text": text}).encode(), method="POST", headers={
        "Authorization": f"Bearer {token}", "Content-Type": "application/json",
        "anthropic-version": "2023-06-01", "anthropic-beta": "experimental-cc-routine-2026-04-01"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            body = json.loads(r.read().decode() or "{}")
        set_state(claude_fired_at=_iso(), claude_wake_pending=False, claude_last_session=body.get("claude_code_session_url"))
        logging.info(f"[Engine] Claude routine fired: {body.get('claude_code_session_url')}")
        return True
    except Exception as error:
        logging.error(f"[Engine] Claude routine fire failed: {error}")
        return False


def _tick_claude():
    """Apply results Claude wrote; re-fire if work is waiting and the last wake is old."""
    for path in sorted(glob.glob(os.path.join(CLAUDE_RESULTS, "*.json"))):
        res = _read(path)
        if not res:
            continue
        try:
            if res.get("action") == "rerender_song":
                # {"action":"rerender_song","job_id":..., "lyrics"?:..., "tags"?:..., "bpm"?:..., "key"?:..., "change": "..."}
                src = _read(os.path.join(JOBS, res["job_id"] + ".json"))
                if src:
                    uid = src["uid"]
                    p = dict(src["params"])
                    for k in ("lyrics", "tags", "bpm", "key", "language", "duration_s"):
                        if res.get(k):
                            p[k] = res[k]
                    versions = [j.get("version", 1) for j in song_jobs(uid) if j.get("take") == src["take"]]
                    song_like = {"slug": src["slug"], "title": p["title"], "lyrics": p["lyrics"], "bpm": p["bpm"],
                                 "key": p["key"], "language": p["language"], "duration_s": p["duration_s"],
                                 "style_tags": p["tags"], "voice": ""}
                    job = queue_song_job(uid, song_like, take=src["take"], version=max(versions + [1]) + 1,
                                         change=res.get("change", "Claude's fix of your note"))
                    job["params"]["tags"] = p["tags"]
                    job["from_job"] = res["job_id"]
                    _save_job(job)
                    _say(f"🛠 [{uid}] Claude applied your note ({job['change']}); new take {job['job_id']} queued.")
            os.makedirs(os.path.join(CLAUDE_RESULTS, "done"), exist_ok=True)
            shutil.move(path, os.path.join(CLAUDE_RESULTS, "done", os.path.basename(path)))
        except Exception as error:
            logging.error(f"[Engine] claude result {path}: {error}", exc_info=True)
            os.replace(path, path + ".failed")
    st = state()
    if open_tasks() and (st.get("claude_wake_pending") or (
            st.get("claude_fired_at") and _now() - datetime.fromisoformat(st["claude_fired_at"]) > timedelta(minutes=45))):
        wake_claude("open tasks still waiting")


def _tick_video_jobs():
    """A video job whose format Ather picked needs a shot plan from Claude (Claude also renders it until Phase 2)."""
    for path in glob.glob(os.path.join(QUEUE, "*_video.json")):
        job = _read(path) or {}
        if job.get("status") == "queued" and job.get("format") and not job.get("claude_task"):
            task = claude_task("video", uid=job.get("song_uid", ""), job_id=job.get("job_id", ""),
                               note=f"Write the shot plan and render the {job.get('format_label')} video for "
                                    f"{job.get('song')} from {job.get('audio')}, outside the GPU blocks.")
            job["claude_task"] = task["task_id"]
            _write(path, job)


# ------------------------------------------------------------------ main loop

def queue_summary():
    jobs = sorted((j for j in (_read(p) for p in glob.glob(os.path.join(JOBS, "*.json"))) if j),
                  key=lambda j: j.get("created", ""))
    live = [j for j in jobs if j["status"] in ("submitted", "queued", "held")]
    lines = ["🎛 Render queue" + (" (⏸ paused)" if state().get("paused") else "")]
    t = _now()
    for j in live:
        if j["status"] == "submitted":
            lines.append(f"▶️ {j['job_id']} rendering since {j.get('submitted', '')[11:16]}")
        elif j["status"] == "held":
            lines.append(f"⏸ {j['job_id']} on hold")
        else:
            until = blocked_until(t, _est_minutes(j))
            t = until or t
            lines.append(f"⏳ {j['job_id']} starts ~{t:%H:%M}")
            t = t + timedelta(minutes=_est_minutes(j))
    if len(lines) == 1:
        lines.append("Nothing waiting.")
    blk = blocked_until()
    lines.append(f"GPU: reserved for trading until {blk:%H:%M}" if blk else "GPU: free for the studio now")
    tasks = open_tasks()
    if tasks:
        lines.append(f"Claude tasks waiting: {len(tasks)} (" + ", ".join(t['kind'] for t in tasks[:5]) + ")")
    return "\n".join(lines)


def _loop():
    for d in (SONGS, INBOX_DONE, JOBS, CLAUDE_TASKS, CLAUDE_RESULTS, OUTBOX):
        os.makedirs(d, exist_ok=True)
    n = 0
    while True:
        try:
            _tick_jobs()
            if n % 6 == 0:
                scan_inbox()
                _tick_claude()
                _tick_video_jobs()
        except Exception as error:
            logging.error(f"[Engine] tick failed: {error}", exc_info=True)
        n += 1
        time.sleep(TICK)


def start(notify):
    global _notify
    _notify = notify
    threading.Thread(target=_loop, name="studio_engine", daemon=True).start()
    logging.info(f"[Engine] started (blocks {os.getenv('STUDIO_GPU_BLOCKS', '09:15-10:30,14:30-15:30')}, "
                 f"default takes {DEFAULT_TAKES}, Claude wake {'on' if os.getenv('STUDIO_ROUTINE_URL') else 'off'})")

# touch 2026-11-17 21:15 to trigger self-reload

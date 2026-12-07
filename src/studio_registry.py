"""Song registry: one unique ID per song, from lyrics to published video.

IDs look like MZ0004 (Markaz) or AW0001 (AI with Ather). Every file, ticket and job for a song
carries its ID ("song_uid"), and every step is appended to the song's history in
content_studio\\registry.json, so any draft can be traced back to its lyrics and forward to its
YouTube link.

Used by the Telegram review bot (src/studio_review.py) and by Claude through the CLI
content_studio\\scripts\\studio_id.py:
    python studio_id.py new <slug> "<title>" [markaz|ai_with_ather]   -> prints the new ID
    python studio_id.py event <ID> <event> [job_id] [note]
    python studio_id.py stage <ID> <stage>
    python studio_id.py show <ID|slug>
    python studio_id.py list
"""

import json
import os
import re
import sys
import time
from datetime import datetime

STUDIO_DIR = os.getenv("STUDIO_DIR", r"E:\AI\content_studio")
REGISTRY = os.path.join(STUDIO_DIR, "registry.json")
PREFIX = {"markaz": "MZ", "ai_with_ather": "AW"}
STAGES = ["lyrics", "song_render", "song_review", "song_approved", "video_format", "video_render",
          "video_review", "video_approved", "scheduled", "published", "rejected", "on_hold"]
UID_RE = re.compile(r"^(MZ|AW)\d{4}$")


def _now():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def _lock():
    path = REGISTRY + ".lock"
    for _ in range(100):
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.close(fd)
            return path
        except FileExistsError:
            try:
                if time.time() - os.path.getmtime(path) > 30:  # stale lock
                    os.remove(path)
                    continue
            except OSError:
                pass
            time.sleep(0.1)
    return None


def _unlock(path):
    if path:
        try:
            os.remove(path)
        except OSError:
            pass


def load():
    try:
        with open(REGISTRY, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return {"next": {"MZ": 1, "AW": 1}, "songs": {}}


def _save(reg):
    tmp = REGISTRY + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(reg, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, REGISTRY)


def _update(fn):
    lock = _lock()
    try:
        reg = load()
        result = fn(reg)
        _save(reg)
        return result
    finally:
        _unlock(lock)


def find(key):
    """Return (uid, record) for an ID, a slug, or a job_id that contains either."""
    if not key:
        return None, None
    songs = load()["songs"]
    if key in songs:
        return key, songs[key]
    for uid, rec in songs.items():
        if key == rec.get("slug") or key.startswith(uid + "_") or key.startswith(rec.get("slug", "\0") + "_"):
            return uid, rec
    return None, None


def new(slug, title, channel="markaz", lyrics=""):
    def _do(reg):
        for uid, rec in reg["songs"].items():
            if rec.get("slug") == slug:
                return uid  # never two IDs for one song
        pre = PREFIX.get(channel, "MZ")
        n = reg["next"].get(pre, 1)
        uid = f"{pre}{n:04d}"
        reg["next"][pre] = n + 1
        reg["songs"][uid] = {"uid": uid, "slug": slug, "title": title, "channel": channel,
                             "created": _now(), "lyrics": lyrics, "stage": "lyrics",
                             "takes": [], "approved_take": None, "video_format": None,
                             "videos": [], "youtube": [], "history": [{"ts": _now(), "event": "created"}]}
        return uid
    return _update(_do)


def event(key, what, job_id="", note="", stage=None, **fields):
    """Append a history entry (and optionally set stage / fields). Unknown key -> no-op."""
    def _do(reg):
        uid, _ = None, None
        if key in reg["songs"]:
            uid = key
        else:
            for u, rec in reg["songs"].items():
                if key == rec.get("slug") or key.startswith(u + "_") or key.startswith(rec.get("slug", "\0") + "_"):
                    uid = u
                    break
        if not uid:
            return None
        rec = reg["songs"][uid]
        entry = {"ts": _now(), "event": what}
        if job_id:
            entry["job_id"] = job_id
        if note:
            entry["note"] = note
        rec["history"].append(entry)
        if stage:
            rec["stage"] = stage
        for k, v in fields.items():
            if k in ("takes", "videos", "youtube"):
                if v not in rec.setdefault(k, []):
                    rec[k].append(v)
            else:
                rec[k] = v
        return uid
    return _update(_do)


def _main(argv):
    if len(argv) < 2:
        print(__doc__)
        return 1
    cmd, args = argv[1], argv[2:]
    if cmd == "new" and len(args) >= 2:
        print(new(args[0], args[1], args[2] if len(args) > 2 else "markaz", args[3] if len(args) > 3 else ""))
    elif cmd == "event" and len(args) >= 2:
        print(event(args[0], args[1], args[2] if len(args) > 2 else "", args[3] if len(args) > 3 else "") or "unknown song")
    elif cmd == "stage" and len(args) == 2:
        if args[1] not in STAGES:
            print("stage must be one of: " + ", ".join(STAGES))
            return 1
        print(event(args[0], f"stage -> {args[1]}", stage=args[1]) or "unknown song")
    elif cmd == "show" and args:
        uid, rec = find(args[0])
        print(json.dumps(rec, ensure_ascii=False, indent=1) if rec else "unknown song")
    elif cmd == "list":
        for uid, rec in sorted(load()["songs"].items()):
            print(f"{uid}  {rec.get('stage', ''):15} {rec.get('slug')}  ({rec.get('title')})")
    else:
        print(__doc__)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(_main(sys.argv))

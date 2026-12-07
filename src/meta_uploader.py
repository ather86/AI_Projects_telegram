"""Instagram Reels + Facebook Page Reels publishing (Meta Graph API, local-file resumable upload).

Config (git-ignored, secrets): Telegram_bot/config/meta_accounts.json
  {"ai_with_ather": {"page_id": "...", "page_token": "<long-lived PAGE token>", "ig_user_id": "..."},
   "markaz":        {...}}
The Page token must carry pages_manage_posts, pages_read_engagement, instagram_basic and
instagram_content_publish (Facebook Login for Business; an app in Development mode works for
accounts that have a role on the app). Neither Instagram nor Page Reels can be scheduled through
the API, so studio_review posts them itself when the YouTube publishAt time arrives.

  python -m src.meta_uploader check              -> which accounts/tokens work
"""
import json
import logging
import os
import sys
import time

import requests

BOT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONFIG = os.path.join(BOT_ROOT, "config", "meta_accounts.json")
GRAPH = "https://graph.facebook.com/" + os.getenv("META_GRAPH_VERSION", "v25.0")
RUPLOAD = "https://rupload.facebook.com"


def accounts():
    try:
        with open(CONFIG, encoding="utf-8") as fh:
            return json.load(fh)
    except FileNotFoundError:
        return {}


def _ok(resp, what):
    if resp.status_code not in (200, 201):
        raise RuntimeError(f"{what}: HTTP {resp.status_code} {resp.text[:300]}")
    return resp.json()


def publish_instagram_reel(channel, video_path, caption, share_to_feed=True, timeout=900, file_url=None):
    acc = accounts().get(channel) or {}
    ig, tok = acc.get("ig_user_id"), acc.get("ig_token") or acc.get("page_token")
    if not ig and tok and acc.get("page_id"):  # resolve the Instagram account linked to the Page
        r = requests.get(f"{GRAPH}/{acc['page_id']}", timeout=60, params={
            "fields": "instagram_business_account{id,username}", "access_token": tok})
        iga = (r.json() if r.ok else {}).get("instagram_business_account") or {}
        ig = iga.get("id")
        if ig:
            data = accounts(); data[channel]["ig_user_id"] = ig; data[channel]["ig_username"] = iga.get("username", "")
            with open(CONFIG, "w", encoding="utf-8") as fh:
                json.dump(data, fh, indent=1)
    if not ig or not tok:
        raise RuntimeError(f"No Instagram account configured for '{channel}' in config/meta_accounts.json")
    auth = {"Authorization": f"OAuth {tok}"}
    size = os.path.getsize(video_path)
    with open(video_path, "rb") as fh:
        body = fh.read()
    # Instagram's upload endpoint fails now and then with ProcessingFailedError for a file that posts fine
    # minutes later (18 Nov: AW0003 failed 3x at 18:35-18:47, same file posted at 20:32). So each attempt
    # gets a fresh container, with a pause before the upload and a growing wait between attempts.
    # (The old file_url fallback via the Facebook CDN copy never works: Meta's fetcher gets 403.)
    last = None
    for attempt, wait in enumerate((0, 45, 120, 240)):
        if wait:
            logging.warning(f"IG upload attempt {attempt} failed ({last}); retrying in {wait}s with a new container")
            time.sleep(wait)
        cont = _ok(requests.post(f"{GRAPH}/{ig}/media", headers=auth, timeout=120, data={
            "media_type": "REELS", "upload_type": "resumable", "caption": caption[:2200],
            "share_to_feed": "true" if share_to_feed else "false"}), "IG container")
        cid = cont["id"]
        time.sleep(5)
        r = requests.post(f"{RUPLOAD}/ig-api-upload/{GRAPH.rsplit('/', 1)[-1]}/{cid}", data=body, timeout=900,
                          headers={**auth, "offset": "0", "file_size": str(size),
                                   "Content-Type": "application/octet-stream"})
        if r.status_code in (200, 201):
            break
        last = f"{r.status_code} {r.text[:150]}"
    _ok(r, "IG upload")
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = _ok(requests.get(f"{GRAPH}/{cid}", headers=auth, timeout=60,
                              params={"fields": "status_code,status"}), "IG status")
        if st.get("status_code") == "FINISHED":
            break
        if st.get("status_code") in ("ERROR", "EXPIRED"):
            raise RuntimeError(f"Instagram could not process the video: {st}")
        time.sleep(15)
    else:
        raise RuntimeError("Instagram still processing after 15 min")
    pub = _ok(requests.post(f"{GRAPH}/{ig}/media_publish", headers=auth, timeout=120,
                            data={"creation_id": cid}), "IG publish")
    link = _ok(requests.get(f"{GRAPH}/{pub['id']}", headers=auth, timeout=60,
                            params={"fields": "permalink"}), "IG permalink").get("permalink", "")
    return pub["id"], link


def publish_facebook_reel(channel, video_path, description, title="", ai_generated=False):
    acc = accounts().get(channel) or {}
    page, tok = acc.get("page_id"), acc.get("page_token")
    if not page or not tok:
        raise RuntimeError(f"No Facebook Page configured for '{channel}' in config/meta_accounts.json")
    start = _ok(requests.post(f"{GRAPH}/{page}/video_reels", timeout=120,
                              data={"upload_phase": "start", "access_token": tok}), "FB start")
    vid = start["video_id"]
    size = os.path.getsize(video_path)
    with open(video_path, "rb") as fh:
        _ok(requests.post(start.get("upload_url") or f"{RUPLOAD}/video-upload/{GRAPH.rsplit('/', 1)[-1]}/{vid}",
                          data=fh, timeout=900,
                          headers={"Authorization": f"OAuth {tok}", "offset": "0", "file_size": str(size)}), "FB upload")
    data = {"upload_phase": "finish", "video_id": vid, "video_state": "PUBLISHED",
            "description": description[:5000], "access_token": tok}
    if title:
        data["title"] = title[:250]
    _ok(requests.post(f"{GRAPH}/{page}/video_reels", timeout=120, data=data), "FB publish")
    return vid, f"https://www.facebook.com/reel/{vid}"


def facebook_video_source(channel, video_id):
    """Public CDN URL of a published Page video (used as Instagram file_url fallback)."""
    acc = accounts().get(channel) or {}
    r = requests.get(f"{GRAPH}/{video_id}", timeout=60, params={"fields": "source", "access_token": acc.get("page_token")})
    return (r.json() if r.ok else {}).get("source")


def check():
    for ch, acc in accounts().items():
        tok = acc.get("page_token", "")
        r = requests.get(f"{GRAPH}/{acc.get('page_id')}", params={"fields": "name", "access_token": tok}, timeout=60)
        page = r.json().get("name") if r.ok else f"ERROR {r.status_code}"
        r = requests.get(f"{GRAPH}/{acc.get('page_id')}", params={
            "fields": "instagram_business_account{id,username}", "access_token": tok}, timeout=60)
        iga = (r.json() if r.ok else {}).get("instagram_business_account") or {}
        ig = iga.get("username", "-")
        print(f"{ch}: Facebook Page = {page}; Instagram = {ig}")
    if not accounts():
        print(f"No accounts yet: create {CONFIG}")


if __name__ == "__main__":
    check() if (sys.argv[1:] or ["check"])[0] == "check" else print(__doc__)

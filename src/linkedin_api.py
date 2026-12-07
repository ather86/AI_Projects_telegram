"""LinkedIn login + publishing for Ather's personal profile (self-serve "Share on LinkedIn" app).

  python -m src.linkedin_api auth     one-time browser login; repeat every ~60 days
  python -m src.linkedin_api status   who is logged in and days left on the token

Secrets: LINKEDIN_CLIENT_ID / LINKEDIN_CLIENT_SECRET in .env; token in linkedin_token.json (git-ignored).
A non-secret copy of the expiry goes to content_studio\\linkedin\\token_status.json for the scheduled runs.
"""

import json
import os
import re
import secrets
import sys
import time
import urllib.parse
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer

import requests
from dotenv import load_dotenv

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(PROJECT_DIR, ".env"))

TOKEN_PATH = os.path.join(PROJECT_DIR, "linkedin_token.json")
STATUS_PATH = os.path.join(os.getenv("LINKEDIN_DIR", r"E:\AI\content_studio\linkedin"), "token_status.json")
REDIRECT_URI = "http://localhost:8765/callback"
SCOPES = "openid profile w_member_social"
# LinkedIn retires API versions after about a year; the first one it accepts is used.
VERSIONS = [v for v in [os.getenv("LINKEDIN_API_VERSION", "").strip(), "202610", "202609", "202608"] if v]
RESERVED = set("|{}@[]()<>#\\*_~")


def _load_token():
    if not os.path.exists(TOKEN_PATH):
        return None
    with open(TOKEN_PATH, encoding="utf-8") as fh:
        return json.load(fh)


def days_left():
    tok = _load_token()
    return None if not tok else int((tok["expires_at"] - time.time()) // 86400)


def _bold(match):
    out = []
    for ch in match.group(1):
        if "A" <= ch <= "Z": out.append(chr(0x1D5D4 + ord(ch) - 65))
        elif "a" <= ch <= "z": out.append(chr(0x1D5EE + ord(ch) - 97))
        elif "0" <= ch <= "9": out.append(chr(0x1D7EC + ord(ch) - 48))
        else: out.append(ch)
    return "".join(out)


def render_marks(text: str) -> str:
    """LinkedIn has no bold. **phrase** becomes Unicode bold letters; used for the preview and the post."""
    return re.sub(r"\*\*(.+?)\*\*", _bold, text)


def to_little_text(text: str) -> str:
    """Escape LinkedIn 'little text' reserved characters; keep #Hashtags working."""
    out = []
    for part in re.split(r"(#\w+)", text):
        if re.fullmatch(r"#\w+", part):
            out.append("{hashtag|\\#|" + part[1:] + "}")
        else:
            out.append("".join("\\" + c if c in RESERVED else c for c in part))
    return "".join(out)


def _call(method, url, tok, **kwargs):
    """Call a versioned LinkedIn REST endpoint, falling back through VERSIONS if one is retired."""
    last = None
    for version in VERSIONS:
        resp = requests.request(method, url, timeout=120, headers={
            "Authorization": f"Bearer {tok['access_token']}", "Linkedin-Version": version,
            "X-Restli-Protocol-Version": "2.0.0"}, **kwargs)
        if resp.status_code in (200, 201):
            return resp
        last = f"HTTP {resp.status_code} (version {version}): {resp.text[:300]}"
        if resp.status_code != 426 and "version" not in resp.text.lower():
            break  # a real error, not an inactive API version
    raise RuntimeError(last)


def _upload_image(tok, image_path):
    init = _call("POST", "https://api.linkedin.com/rest/images?action=initializeUpload", tok,
                 json={"initializeUploadRequest": {"owner": tok["person_urn"]}}).json()["value"]
    with open(image_path, "rb") as fh:
        put = requests.put(init["uploadUrl"], data=fh.read(), timeout=300,
                           headers={"Authorization": f"Bearer {tok['access_token']}"})
    if put.status_code not in (200, 201):
        raise RuntimeError(f"Image upload failed: HTTP {put.status_code} {put.text[:200]}")
    return init["image"]


def _upload_video(tok, video_path, wait_seconds=600):
    """LinkedIn Videos API: initializeUpload -> PUT each part -> finalizeUpload -> wait until AVAILABLE."""
    size = os.path.getsize(video_path)
    init = _call("POST", "https://api.linkedin.com/rest/videos?action=initializeUpload", tok, json={
        "initializeUploadRequest": {"owner": tok["person_urn"], "fileSizeBytes": size,
                                    "uploadCaptions": False, "uploadThumbnail": False}}).json()["value"]
    etags = []
    with open(video_path, "rb") as fh:
        for part in init["uploadInstructions"]:
            fh.seek(part["firstByte"])
            chunk = fh.read(part["lastByte"] - part["firstByte"] + 1)
            put = requests.put(part["uploadUrl"], data=chunk, timeout=600,
                               headers={"Content-Type": "application/octet-stream"})
            if put.status_code not in (200, 201):
                raise RuntimeError(f"Video upload failed: HTTP {put.status_code} {put.text[:200]}")
            etags.append(put.headers.get("etag", "").strip('"'))
    _call("POST", "https://api.linkedin.com/rest/videos?action=finalizeUpload", tok, json={
        "finalizeUploadRequest": {"video": init["video"], "uploadToken": init.get("uploadToken", ""),
                                  "uploadedPartIds": etags}})
    urn_q = urllib.parse.quote(init["video"], safe="")
    deadline = time.time() + wait_seconds
    while time.time() < deadline:
        status = _call("GET", f"https://api.linkedin.com/rest/videos/{urn_q}", tok).json().get("status")
        if status == "AVAILABLE":
            return init["video"]
        if status in ("PROCESSING_FAILED",):
            raise RuntimeError("LinkedIn could not process the video")
        time.sleep(10)
    raise RuntimeError("LinkedIn video still processing after 10 minutes; try Approve again later")


def publish_text(text: str, image_path: str | None = None, alt_text: str = "", video_path: str | None = None):
    """Publish a post (optionally with one image OR one video) on the logged-in member's profile. Returns (urn, url)."""
    tok = _load_token()
    if not tok:
        raise RuntimeError("Not logged in to LinkedIn. Run scripts\\linkedin_login.bat")
    if tok["expires_at"] - time.time() < 60:
        raise RuntimeError("LinkedIn login has expired. Run scripts\\linkedin_login.bat")
    body = {
        "author": tok["person_urn"],
        "commentary": to_little_text(render_marks(text)),
        "visibility": "PUBLIC",
        "distribution": {"feedDistribution": "MAIN_FEED", "targetEntities": [], "thirdPartyDistributionChannels": []},
        "lifecycleState": "PUBLISHED",
        "isReshareDisabledByAuthor": False,
    }
    if video_path:
        if not os.path.exists(video_path):
            raise RuntimeError(f"Video not found: {video_path}")
        body["content"] = {"media": {"id": _upload_video(tok, video_path), "title": (alt_text or "Video")[:200]}}
    elif image_path:
        if not os.path.exists(image_path):
            raise RuntimeError(f"Image not found: {image_path}")
        body["content"] = {"media": {"id": _upload_image(tok, image_path), "altText": alt_text[:1000] or "Diagram"}}
        time.sleep(5)  # give LinkedIn a moment to process the image
    resp = _call("POST", "https://api.linkedin.com/rest/posts", tok, json=body)
    urn = resp.headers.get("x-restli-id", "")
    return urn, f"https://www.linkedin.com/feed/update/{urn}/"


def auth():
    client_id = (os.getenv("LINKEDIN_CLIENT_ID") or "").strip()
    client_secret = (os.getenv("LINKEDIN_CLIENT_SECRET") or "").strip()
    if not client_id or not client_secret:
        raise SystemExit("LINKEDIN_CLIENT_ID / LINKEDIN_CLIENT_SECRET missing in .env")
    state = secrets.token_urlsafe(16)
    result = {}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            if not self.path.startswith("/callback"):
                self.send_response(404); self.end_headers(); return
            result.update({k: v[0] for k, v in query.items()})
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            ok = "code" in result and result.get("state") == state
            self.wfile.write(("<h2>LinkedIn connected. You can close this tab.</h2>" if ok
                              else "<h2>Login failed. Check the black window for details.</h2>").encode())

        def log_message(self, *args):
            pass

    url = "https://www.linkedin.com/oauth/v2/authorization?" + urllib.parse.urlencode(
        {"response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT_URI, "state": state, "scope": SCOPES})
    server = HTTPServer(("127.0.0.1", 8765), Handler)
    server.timeout = 300
    print("Opening LinkedIn in your browser. Log in and click Allow.\nIf it does not open, paste this into the browser:\n" + url)
    webbrowser.open(url)
    while "code" not in result and "error" not in result:
        server.handle_request()
        if not result:
            raise SystemExit("Timed out waiting for the LinkedIn login (5 minutes).")
    server.server_close()
    if "error" in result or result.get("state") != state:
        raise SystemExit(f"LinkedIn returned an error: {result.get('error')} {result.get('error_description', '')}")
    resp = requests.post("https://www.linkedin.com/oauth/v2/accessToken", timeout=60, data={
        "grant_type": "authorization_code", "code": result["code"], "redirect_uri": REDIRECT_URI,
        "client_id": client_id, "client_secret": client_secret})
    if resp.status_code != 200:
        raise SystemExit(f"Token exchange failed: HTTP {resp.status_code} {resp.text[:300]}")
    data = resp.json()
    me = requests.get("https://api.linkedin.com/v2/userinfo", timeout=60,
                      headers={"Authorization": f"Bearer {data['access_token']}"})
    if me.status_code != 200:
        raise SystemExit(f"Could not read your profile id: HTTP {me.status_code} {me.text[:300]}")
    info = me.json()
    token = {"access_token": data["access_token"], "expires_at": int(time.time()) + int(data.get("expires_in", 5184000)),
             "person_urn": f"urn:li:person:{info['sub']}", "name": info.get("name", ""), "scope": data.get("scope", "")}
    with open(TOKEN_PATH, "w", encoding="utf-8") as fh:
        json.dump(token, fh)
    _write_status(token)
    print(f"\nConnected as {token['name']}. Posting permission: {'w_member_social' in token['scope']}. "
          f"Login valid for {days_left()} days.")


def _write_status(token):
    try:
        with open(STATUS_PATH, "w", encoding="utf-8") as fh:
            json.dump({"name": token.get("name", ""), "expires_at": token["expires_at"],
                       "expires_on": time.strftime("%Y-%m-%d", time.localtime(token["expires_at"]))}, fh)
    except Exception:
        pass


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    if cmd == "auth":
        auth()
    else:
        tok = _load_token()
        print("Not logged in." if not tok else f"Logged in as {tok.get('name')}; {days_left()} days left.")

"""Log in to a YouTube channel for the Markaz Studio uploader and save its token.

Usage (double-click scripts\\youtube_login_markaz.bat, or run):
    venv\\Scripts\\python.exe scripts\\youtube_login.py markaz
A browser opens: sign in with the Google account and pick the Markaz channel when Google asks
which channel/brand account to use. The token is saved as token_<channel>.json in the bot
folder and config\\studio_channels.json is updated, so the studio bot can upload by itself.
"""
import json
import os
import sys

import googleapiclient.discovery
from google_auth_oauthlib.flow import InstalledAppFlow

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCOPES = [
    "https://www.googleapis.com/auth/youtube.upload",
    "https://www.googleapis.com/auth/youtube.force-ssl",  # edit/reschedule videos (14 Nov)
    "https://www.googleapis.com/auth/youtube.readonly",
    "https://www.googleapis.com/auth/yt-analytics.readonly",
]
EXPECT = {"markaz": "ather khan", "ai_with_ather": "ai with ather"}  # Markaz (@Markaz-1986) is titled "Ather khan"


LOG = os.path.join(ROOT, "youtube_login_log.txt")


def say(*parts):
    line = " ".join(str(p) for p in parts)
    print(line)
    with open(LOG, "a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def main():
    channel = (sys.argv[1] if len(sys.argv) > 1 else "markaz").lower()
    secret = os.path.join(ROOT, "client_secret.json")
    if not os.path.exists(secret):
        say("client_secret.json is missing in", ROOT)
        input("Press Enter to close")
        return
    say(f"A browser will open. Sign in and choose the {channel} channel.")
    flow = InstalledAppFlow.from_client_secrets_file(secret, SCOPES)
    creds = flow.run_local_server(port=0, prompt="consent select_account", access_type="offline")
    yt = googleapiclient.discovery.build("youtube", "v3", credentials=creds, cache_discovery=False)
    items = yt.channels().list(part="snippet", mine=True).execute().get("items", [])
    title = items[0]["snippet"]["title"] if items else ""
    say("Logged in to channel:", title or "(none)")
    if EXPECT.get(channel, channel) not in title.lower():
        with open(os.path.join(ROOT, f"token_unmapped_{channel}.json"), "w") as fh:
            fh.write(creds.to_json())
        say(f"The channel name '{title}' does not contain '{channel}'. Saved as token_unmapped_{channel}.json, "
            "NOT mapped. Tell Claude the channel name above.")
        input("Press Enter to close")
        return
    token_file = f"token_{channel}.json"
    with open(os.path.join(ROOT, token_file), "w") as fh:
        fh.write(creds.to_json())
    cfg_path = os.path.join(ROOT, "config", "studio_channels.json")
    cfg = {}
    if os.path.exists(cfg_path):
        with open(cfg_path, encoding="utf-8") as fh:
            cfg = json.load(fh)
    cfg[channel] = token_file
    with open(cfg_path, "w", encoding="utf-8") as fh:
        json.dump(cfg, fh, indent=1)
    say(f"Saved {token_file} and mapped '{channel}' to it. The studio bot uploads within 5 minutes.")
    input("Press Enter to close")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        import traceback
        say("ERROR:", traceback.format_exc())
        input("Press Enter to close")

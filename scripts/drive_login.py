"""One-time Google Drive login so the Studio engine can read Gemini's Google Docs by itself.

Double-click scripts\\drive_login.bat, sign in with the Google account Gemini saves the songs to
(athekhan@...), allow "See and download your Google Drive files". Saves token_drive.json (read-only).
After this, a Google Doc dropped into inbox\\songs is converted and rendered with no Claude step.
"""
import os

from google_auth_oauthlib.flow import InstalledAppFlow

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCOPES = ["https://www.googleapis.com/auth/drive.readonly"]
LOG = os.path.join(ROOT, "youtube_login_log.txt")


def say(*parts):
    line = " ".join(str(p) for p in parts)
    print(line)
    with open(LOG, "a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def main():
    secret = os.path.join(ROOT, "client_secret.json")
    flow = InstalledAppFlow.from_client_secrets_file(secret, SCOPES)
    say("A browser will open. Sign in with the Google account where Gemini saves the songs.")
    creds = flow.run_local_server(port=0, prompt="consent select_account", access_type="offline")
    with open(os.path.join(ROOT, "token_drive.json"), "w") as fh:
        fh.write(creds.to_json())
    say("Saved token_drive.json. Google Docs in inbox\\songs are now converted automatically.")
    input("Press Enter to close")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        import traceback
        say("ERROR:", traceback.format_exc())
        input("Press Enter to close")

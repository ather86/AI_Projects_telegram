import os
import re
import sqlite3
from datetime import datetime, timezone
from collections import Counter
from urllib.parse import urlparse, parse_qs

from src.social_media_uploader import get_authenticated_service

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_DB_PATH = os.path.join(ROOT_DIR, "output", "performance.db")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def ensure_db(db_path: str = DEFAULT_DB_PATH) -> None:
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS uploaded_videos (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                platform TEXT NOT NULL,
                video_id TEXT,
                url TEXT,
                title TEXT,
                prompt TEXT,
                category TEXT,
                style TEXT,
                tags TEXT,
                views INTEGER,
                likes INTEGER,
                comments INTEGER,
                uploaded_at TEXT,
                metrics_updated_at TEXT
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_uploaded_videos_platform ON uploaded_videos(platform)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_uploaded_videos_video_id ON uploaded_videos(video_id)"
        )
        conn.commit()


def extract_youtube_video_id(url: str) -> str:
    if not url:
        return ""
    parsed = urlparse(url.strip())

    if parsed.hostname in {"youtu.be", "www.youtu.be"}:
        return parsed.path.lstrip("/")

    if parsed.hostname and "youtube.com" in parsed.hostname:
        qs = parse_qs(parsed.query)
        return (qs.get("v") or [""])[0]

    # fallback for plain IDs accidentally passed as URL
    if re.fullmatch(r"[A-Za-z0-9_-]{8,20}", url):
        return url

    return ""


def record_upload(
    platform: str,
    url: str,
    title: str,
    prompt: str = "",
    category: str = "",
    style: str = "",
    tags: str = "",
    db_path: str = DEFAULT_DB_PATH,
) -> None:
    ensure_db(db_path)
    video_id = extract_youtube_video_id(url) if platform == "youtube" else ""

    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO uploaded_videos (
                platform, video_id, url, title, prompt, category, style, tags,
                views, likes, comments, uploaded_at, metrics_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, NULL)
            """,
            (
                platform,
                video_id,
                url,
                title,
                prompt,
                category,
                style,
                tags,
                utc_now_iso(),
            ),
        )
        conn.commit()


def refresh_youtube_metrics(db_path: str = DEFAULT_DB_PATH) -> int:
    ensure_db(db_path)

    with sqlite3.connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT DISTINCT video_id
            FROM uploaded_videos
            WHERE platform = 'youtube' AND video_id IS NOT NULL AND video_id != ''
            """
        ).fetchall()

    video_ids = [row[0] for row in rows if row and row[0]]
    if not video_ids:
        return 0

    youtube = get_authenticated_service()
    if not youtube:
        return 0

    updated_count = 0
    now_iso = utc_now_iso()

    # YouTube API videos.list supports up to 50 IDs per request
    for i in range(0, len(video_ids), 50):
        chunk = video_ids[i:i + 50]
        response = youtube.videos().list(
            part="statistics",
            id=",".join(chunk),
        ).execute()

        items = response.get("items", [])
        with sqlite3.connect(db_path) as conn:
            for item in items:
                vid = item.get("id", "")
                stats = item.get("statistics", {})
                views = int(stats.get("viewCount", 0))
                likes = int(stats.get("likeCount", 0))
                comments = int(stats.get("commentCount", 0))

                conn.execute(
                    """
                    UPDATE uploaded_videos
                    SET views = ?, likes = ?, comments = ?, metrics_updated_at = ?
                    WHERE platform = 'youtube' AND video_id = ?
                    """,
                    (views, likes, comments, now_iso, vid),
                )
                updated_count += 1
            conn.commit()

    return updated_count


def _tokenize_prompt(prompt: str) -> list[str]:
    text = (prompt or "").lower()
    words = re.findall(r"[a-z0-9_]{4,}", text)
    stop = {
        "with", "that", "this", "from", "into", "over", "under", "through",
        "cinematic", "video", "scene", "ambient", "realistic", "motion", "high",
        "quality", "style", "visual", "lighting", "camera", "shot", "smooth",
    }
    return [w for w in words if w not in stop]


def get_top_insights(db_path: str = DEFAULT_DB_PATH, limit: int = 5) -> dict:
    ensure_db(db_path)

    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT *
            FROM uploaded_videos
            WHERE platform = 'youtube' AND views IS NOT NULL
            ORDER BY (views + (likes * 6) + (comments * 10)) DESC
            LIMIT ?
            """,
            (max(1, limit),),
        ).fetchall()

        total_rows = conn.execute(
            "SELECT COUNT(*) FROM uploaded_videos WHERE platform = 'youtube'"
        ).fetchone()[0]

        tracked_with_metrics = conn.execute(
            "SELECT COUNT(*) FROM uploaded_videos WHERE platform = 'youtube' AND views IS NOT NULL"
        ).fetchone()[0]

    keyword_counter = Counter()
    category_counter = Counter()
    style_counter = Counter()

    for row in rows:
        keyword_counter.update(_tokenize_prompt(row["prompt"]))
        if row["category"]:
            category_counter.update([row["category"]])
        if row["style"]:
            style_counter.update([row["style"]])

    return {
        "total_youtube_uploads": total_rows,
        "tracked_with_metrics": tracked_with_metrics,
        "top_videos": [dict(row) for row in rows],
        "top_keywords": keyword_counter.most_common(10),
        "top_categories": category_counter.most_common(5),
        "top_styles": style_counter.most_common(5),
    }

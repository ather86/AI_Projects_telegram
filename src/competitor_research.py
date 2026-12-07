import re
from collections import Counter
from datetime import datetime, timedelta, timezone

from src.social_media_uploader import get_authenticated_service


def _parse_iso8601_datetime(value: str) -> datetime:
    if not value:
        return datetime.now(timezone.utc)
    # Handles values like 2026-04-16T10:00:00Z
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _tokenize(text: str) -> list[str]:
    words = re.findall(r"[a-z0-9_]{4,}", (text or "").lower())
    stop_words = {
        "with", "that", "this", "from", "into", "over", "under", "through",
        "video", "videos", "ambient", "cinematic", "music", "sound", "sounds",
        "hour", "hours", "live", "official", "relax", "relaxing", "study",
        "sleep", "background", "loop", "loops", "ultra", "best", "most", "your",
        "http", "https", "www", "com", "watch", "shorts", "reels", "youtube",
        "tiktok", "instagram", "movie", "trailer", "channel", "subscribe",
    }
    return [word for word in words if word not in stop_words]


def _format_int(value: int) -> str:
    if value >= 1_000_000:
        return f"{value / 1_000_000:.1f}M"
    if value >= 1_000:
        return f"{value / 1_000:.1f}K"
    return str(value)


def _safe_int(value, default: int = 0) -> int:
    try:
        return int(value)
    except Exception:
        return default


def _score_video(views: int, likes: int, comments: int, age_days: float) -> float:
    denominator = max(age_days, 1.0)
    weighted = views + (likes * 6) + (comments * 10)
    return weighted / denominator


def analyze_competitor_topic(query: str, max_results: int = 15, days_back: int = 30) -> dict:
    try:
        youtube = get_authenticated_service()
        if not youtube:
            return {"error": "YouTube authentication failed"}

        published_after = (datetime.now(timezone.utc) - timedelta(days=max(1, days_back))).isoformat().replace("+00:00", "Z")

        search_response = youtube.search().list(
            part="snippet",
            q=query,
            type="video",
            maxResults=min(max_results, 25),
            publishedAfter=published_after,
            order="viewCount",
        ).execute()

        items = search_response.get("items", [])
        video_ids = [item.get("id", {}).get("videoId", "") for item in items]
        video_ids = [video_id for video_id in video_ids if video_id]

        if not video_ids:
            return {
                "query": query,
                "videos": [],
                "top_keywords": [],
                "prompt_ideas": [],
                "summary": "No matching videos found in selected time window.",
            }

        videos_response = youtube.videos().list(
            part="snippet,statistics",
            id=",".join(video_ids),
        ).execute()
    except Exception as error:
        return {"error": f"YouTube market research failed: {error}"}

    now = datetime.now(timezone.utc)
    videos = []
    keyword_counter = Counter()

    for item in videos_response.get("items", []):
        snippet = item.get("snippet", {})
        stats = item.get("statistics", {})

        title = snippet.get("title", "")
        description = snippet.get("description", "")
        channel = snippet.get("channelTitle", "")
        published_at = snippet.get("publishedAt", "")

        views = _safe_int(stats.get("viewCount"), 0)
        likes = _safe_int(stats.get("likeCount"), 0)
        comments = _safe_int(stats.get("commentCount"), 0)

        published_dt = _parse_iso8601_datetime(published_at)
        age_days = max((now - published_dt).total_seconds() / 86400.0, 0.1)
        score = _score_video(views, likes, comments, age_days)

        keyword_counter.update(_tokenize(title))
        keyword_counter.update(_tokenize(description)[:12])

        videos.append(
            {
                "video_id": item.get("id", ""),
                "title": title,
                "channel": channel,
                "published_at": published_at,
                "views": views,
                "likes": likes,
                "comments": comments,
                "score": score,
            }
        )

    videos.sort(key=lambda row: row["score"], reverse=True)
    top_keywords = keyword_counter.most_common(12)

    best_words = [word for word, _ in top_keywords[:6]]
    joined = ", ".join(best_words) if best_words else query

    prompt_ideas = [
        f"{query}, {joined}, cinematic atmosphere, immersive detail, high retention hook in first 2 seconds",
        f"{query}, dynamic camera movement, layered depth, {joined}, emotionally engaging progression",
        f"{query}, premium visual texture, strong mobile readability, {joined}, satisfying ending beat",
    ]

    top_videos = videos[:5]
    summary_lines = [
        f"Analyzed {len(videos)} videos for topic: {query}",
        "Top competitors by velocity score:",
    ]
    for index, row in enumerate(top_videos, start=1):
        summary_lines.append(
            f"{index}. {row['title']} | {_format_int(row['views'])} views | {_format_int(row['likes'])} likes"
        )

    return {
        "query": query,
        "videos": videos,
        "top_videos": top_videos,
        "top_keywords": top_keywords,
        "prompt_ideas": prompt_ideas,
        "summary": "\n".join(summary_lines),
    }

import logging
import os
from datetime import timedelta
from datetime import date, datetime
import requests
import google_auth_oauthlib.flow
import googleapiclient.discovery
import googleapiclient.errors
from googleapiclient.http import MediaFileUpload
from google.oauth2.credentials import Credentials
from google.auth.transport.requests import Request
from google.auth.exceptions import RefreshError

SCOPES = [
    "https://www.googleapis.com/auth/youtube.upload",
    "https://www.googleapis.com/auth/youtube.readonly",
    "https://www.googleapis.com/auth/yt-analytics.readonly",
]


def _escape_telegram_markdown(text: str) -> str:
    """Escape the small set of Markdown characters that commonly break Telegram messages."""
    return (
        str(text)
        .replace("\\", "\\\\")
        .replace("_", "\\_")
        .replace("*", "\\*")
        .replace("`", "\\`")
        .replace("[", "\\[")
        .replace("]", "\\]")
    )


def _resolve_youtube_channel_id(youtube_client, channel_ref: str | None) -> str | None:
    """Resolve a channel reference that may be a channel ID or a visible channel name."""
    if not channel_ref:
        return None

    ref = str(channel_ref).strip()
    if not ref:
        return None

    if ref.startswith("UC") and len(ref) >= 20:
        return ref

    try:
        search_response = youtube_client.search().list(
            part="snippet",
            q=ref,
            type="channel",
            maxResults=5,
        ).execute()

        items = search_response.get("items", [])
        if not items:
            return None

        normalized_ref = ref.casefold()
        for item in items:
            snippet = item.get("snippet", {})
            title = snippet.get("channelTitle") or snippet.get("title") or ""
            if title.casefold() == normalized_ref:
                return item.get("snippet", {}).get("channelId")

        first_item = items[0]
        return first_item.get("snippet", {}).get("channelId")
    except Exception as error:
        print(f"⚠️ [Analytics] Could not resolve channel reference '{ref}': {error}")
        return None


def _credentials_have_scopes(creds, required_scopes: list[str]) -> bool:
    token_scopes = set(getattr(creds, "scopes", []) or [])
    return set(required_scopes).issubset(token_scopes)


def _safe_int(value, default: int = 0) -> int:
    try:
        return int(value)
    except Exception:
        return default


def _safe_float(value, default: float = 0.0) -> float:
    try:
        return float(value)
    except Exception:
        return default


def _analytics_date_range(days_back: int = 28) -> tuple[str, str]:
    end_date = date.today()
    start_date = end_date - timedelta(days=days_back)
    return start_date.isoformat(), end_date.isoformat()


def _load_authenticated_credentials(token_path: str | None = None, required_scopes: list[str] | None = None):
    creds = None
    token_file = token_path or os.getenv("YOUTUBE_TOKEN_PATH", "token.json")
    client_secret_path = os.getenv("YOUTUBE_CLIENT_SECRET_PATH", "client_secret.json")
    required_scopes = required_scopes or SCOPES

    if os.path.exists(token_file):
        try:
            creds = Credentials.from_authorized_user_file(token_file, required_scopes)
            if required_scopes and not _credentials_have_scopes(creds, required_scopes):
                print("Token file is missing required YouTube scopes. Re-authentication is needed.")
                try:
                    os.remove(token_file)
                except OSError:
                    pass
                creds = None
        except Exception as error:
            print(f"Token file is invalid or incompatible with current scopes: {error}")
            try:
                os.remove(token_file)
            except OSError:
                pass
            creds = None

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            try:
                creds.refresh(Request())
            except RefreshError as error:
                print(f"YouTube token refresh failed due to scope mismatch: {error}")
                try:
                    os.remove(token_file)
                except OSError:
                    pass
                creds = None
        else:
            if not os.path.exists(client_secret_path):
                print("Error: client_secret.json not found.")
                print("Please download it from Google Cloud Console and place it in the project root.")
                return None
            flow = google_auth_oauthlib.flow.InstalledAppFlow.from_client_secrets_file(
                client_secret_path,
                required_scopes,
            )
            creds = flow.run_local_server(port=0)

        if not creds:
            if not os.path.exists(client_secret_path):
                print("Error: client_secret.json not found.")
                return None
            flow = google_auth_oauthlib.flow.InstalledAppFlow.from_client_secrets_file(
                client_secret_path,
                required_scopes,
            )
            creds = flow.run_local_server(port=0)

        with open(token_file, 'w') as token:
            token.write(creds.to_json())

    return creds

def get_authenticated_service(token_path: str | None = None):
    creds = _load_authenticated_credentials(token_path=token_path, required_scopes=SCOPES[:2])
    if not creds:
        return None
    return googleapiclient.discovery.build('youtube', 'v3', credentials=creds)


def get_youtube_analytics_service(token_path: str | None = None):
    creds = _load_authenticated_credentials(token_path=token_path, required_scopes=SCOPES)
    if not creds:
        return None
    return googleapiclient.discovery.build('youtubeAnalytics', 'v2', credentials=creds)


def collect_growth_audit_data(
    youtube_client,
    channel_id: str | None = None,
):
    """Collect structured channel/video analytics for the growth report."""
    configured_channel_ref = (
        channel_id
        or os.getenv("YOUTUBE_GROWTH_AUDIT_CHANNEL_ID", "").strip()
        or os.getenv("YOUTUBE_MONITORED_CHANNEL_ID", "").strip()
    )

    if not youtube_client:
        print("⚠️ [Analytics] Missing authenticated YouTube client for growth audit.")
        return None

    try:
        analytics_client = get_youtube_analytics_service(token_path=os.getenv("YOUTUBE_TOKEN_PATH", "token.json"))
        start_date, end_date = _analytics_date_range(28)

        resolved_channel_id = _resolve_youtube_channel_id(youtube_client, configured_channel_ref)
        if configured_channel_ref and not resolved_channel_id:
            print(f"⚠️ [Analytics] Channel reference '{configured_channel_ref}' could not be resolved.")
            return None

        channel_request = youtube_client.channels().list(
            part="statistics,snippet",
            id=resolved_channel_id,
            maxResults=1,
        ) if resolved_channel_id else youtube_client.channels().list(
            part="statistics,snippet",
            mine=True,
            maxResults=1,
        )

        channel_response = channel_request.execute()
        channel_items = channel_response.get("items", [])
        if not channel_items:
            print("⚠️ [Analytics] No channel was returned by the YouTube API.")
            return None

        channel = channel_items[0]
        current_channel_id = channel.get("id")
        channel_title = channel.get("snippet", {}).get("title", "My YouTube Channel")
        stats = channel.get("statistics", {})

        subscriber_count = stats.get("subscriberCount")
        subscriber_count = int(subscriber_count) if str(subscriber_count).isdigit() else None
        total_views = int(stats.get("viewCount", 0) or 0)

        analytics_summary = {}
        top_traffic_sources = []
        if analytics_client:
            try:
                summary_response = analytics_client.reports().query(
                    ids="channel==MINE",
                    startDate=start_date,
                    endDate=end_date,
                    metrics="views,estimatedMinutesWatched,averageViewDuration,averageViewPercentage,likes,comments,shares,subscribersGained,subscribersLost,cardClicks,cardClickRate",
                ).execute()
                if summary_response.get("rows"):
                    summary_row = summary_response["rows"][0]
                    analytics_summary = {
                        "views": _safe_int(summary_row[0]),
                        "watch_minutes": _safe_float(summary_row[1]),
                        "avg_view_duration": _safe_float(summary_row[2]),
                        "avg_view_percentage": _safe_float(summary_row[3]),
                        "likes": _safe_int(summary_row[4]),
                        "comments": _safe_int(summary_row[5]),
                        "shares": _safe_int(summary_row[6]),
                        "subscribers_gained": _safe_int(summary_row[7]),
                        "subscribers_lost": _safe_int(summary_row[8]),
                        "card_clicks": _safe_int(summary_row[9]),
                        "card_click_rate": _safe_float(summary_row[10]),
                    }
            except Exception as error:
                print(f"⚠️ [Analytics] Channel summary analytics unavailable: {error}")

            try:
                traffic_response = analytics_client.reports().query(
                    ids="channel==MINE",
                    startDate=start_date,
                    endDate=end_date,
                    metrics="views",
                    dimensions="insightTrafficSourceType",
                    sort="-views",
                    maxResults=5,
                ).execute()
                top_traffic_sources = traffic_response.get("rows", []) or []
            except Exception as error:
                print(f"⚠️ [Analytics] Traffic source analytics unavailable: {error}")

        video_ids: list[str] = []
        if current_channel_id:
            search_response = youtube_client.search().list(
                part="id,snippet",
                channelId=current_channel_id,
                maxResults=3,
                order="date",
                type="video",
            ).execute()
            video_ids = [item.get("id", {}).get("videoId") for item in search_response.get("items", []) if item.get("id", {}).get("videoId")]

        videos = []
        if video_ids:
            videos_response = youtube_client.videos().list(part="statistics,snippet", id=",".join(video_ids)).execute()
            video_map = {item.get("id"): item for item in videos_response.get("items", []) if item.get("id")}

            for video_id in video_ids:
                video = video_map.get(video_id)
                if not video:
                    continue

                snippet = video.get("snippet", {})
                video_stats = video.get("statistics", {})
                views = _safe_int(video_stats.get("viewCount", 0))
                likes = _safe_int(video_stats.get("likeCount", 0))
                like_rate = (likes / views * 100.0) if views else 0.0
                video_title = snippet.get("title", "Untitled video")
                video_title = _escape_telegram_markdown(video_title)

                video_analytics = {}
                retention_curve = []
                if analytics_client:
                    try:
                        video_summary_response = analytics_client.reports().query(
                            ids="channel==MINE",
                            startDate=start_date,
                            endDate=end_date,
                            metrics="views,estimatedMinutesWatched,averageViewDuration,averageViewPercentage,likes,comments,shares,subscribersGained,subscribersLost,cardClicks,cardClickRate",
                            filters=f"video=={video_id}",
                        ).execute()
                        if video_summary_response.get("rows"):
                            row = video_summary_response["rows"][0]
                            video_analytics = {
                                "views": _safe_int(row[0]),
                                "watch_minutes": _safe_float(row[1]),
                                "avg_view_duration": _safe_float(row[2]),
                                "avg_view_percentage": _safe_float(row[3]),
                                "likes": _safe_int(row[4]),
                                "comments": _safe_int(row[5]),
                                "shares": _safe_int(row[6]),
                                "subscribers_gained": _safe_int(row[7]),
                                "subscribers_lost": _safe_int(row[8]),
                                "card_clicks": _safe_int(row[9]),
                                "card_click_rate": _safe_float(row[10]),
                            }
                    except Exception:
                        try:
                            video_summary_response = analytics_client.reports().query(
                                ids="channel==MINE",
                                startDate=start_date,
                                endDate=end_date,
                                metrics="views,estimatedMinutesWatched,averageViewDuration,averageViewPercentage,likes,comments,shares,subscribersGained,subscribersLost,cardClicks,cardClickRate",
                                filters=f"video=={video_id}",
                            ).execute()
                            if video_summary_response.get("rows"):
                                row = video_summary_response["rows"][0]
                                video_analytics = {
                                    "views": _safe_int(row[0]),
                                    "watch_minutes": _safe_float(row[1]),
                                    "avg_view_duration": _safe_float(row[2]),
                                    "avg_view_percentage": _safe_float(row[3]),
                                    "likes": _safe_int(row[4]),
                                    "comments": _safe_int(row[5]),
                                    "shares": _safe_int(row[6]),
                                    "subscribers_gained": _safe_int(row[7]),
                                    "subscribers_lost": _safe_int(row[8]),
                                    "card_clicks": _safe_int(row[9]),
                                    "card_click_rate": _safe_float(row[10]),
                                }
                        except Exception as error:
                            print(f"⚠️ [Analytics] Video summary analytics unavailable for {video_id}: {error}")

                    try:
                        retention_response = analytics_client.reports().query(
                            ids="channel==MINE",
                            startDate=start_date,
                            endDate=end_date,
                            metrics="audienceWatchRatio",
                            dimensions="elapsedVideoTimeRatio",
                            filters=f"video=={video_id}",
                            sort="elapsedVideoTimeRatio",
                            maxResults=25,
                        ).execute()
                        retention_curve = retention_response.get("rows", []) or []
                    except Exception:
                        retention_curve = []

                retention_text = "n/a"
                if retention_curve:
                    midpoint = retention_curve[len(retention_curve) // 2][1] if len(retention_curve) > 2 else retention_curve[0][1]
                    retention_text = (
                        f"start `{_safe_float(retention_curve[0][1]):.1f}%` | mid `{_safe_float(midpoint):.1f}%` | end `{_safe_float(retention_curve[-1][1]):.1f}%`"
                    )

                videos.append({
                    "video_id": video_id,
                    "title": video.get("snippet", {}).get("title", "Untitled video"),
                    "views": _safe_int(video_analytics.get("views", views), views),
                    "likes": likes,
                    "like_rate": like_rate,
                    "watch_minutes": _safe_float(video_analytics.get("watch_minutes"), 0.0),
                    "avg_view_duration": _safe_float(video_analytics.get("avg_view_duration"), 0.0),
                    "avg_view_percentage": _safe_float(video_analytics.get("avg_view_percentage"), 0.0),
                    "card_clicks": _safe_int(video_analytics.get("card_clicks"), 0),
                    "card_click_rate": _safe_float(video_analytics.get("card_click_rate"), 0.0),
                    "comments": _safe_int(video_analytics.get("comments"), 0),
                    "shares": _safe_int(video_analytics.get("shares"), 0),
                    "subs_gained": _safe_int(video_analytics.get("subscribers_gained"), 0),
                    "subs_lost": _safe_int(video_analytics.get("subscribers_lost"), 0),
                    "retention_curve": retention_curve,
                    "retention_text": retention_text,
                })

        return {
            "channel_title": channel_title,
            "subscriber_count": subscriber_count,
            "total_views": total_views,
            "analytics_summary": analytics_summary,
            "top_traffic_sources": top_traffic_sources,
            "videos": videos,
            "generated_at": date.today(),
        }
    except googleapiclient.errors.HttpError as error:
        print(f"❌ [Analytics Error] YouTube API failure: {error}")
        return None
    except Exception as error:
        print(f"❌ [Analytics Error] Failed to gather channel analytics: {str(error)}")
        return None


def render_growth_audit_report(growth_data: dict) -> str:
    if not growth_data:
        return ""

    channel_title = _escape_telegram_markdown(growth_data.get("channel_title", "My YouTube Channel"))
    subscriber_count = growth_data.get("subscriber_count")
    total_views = _safe_int(growth_data.get("total_views", 0))
    analytics_summary = growth_data.get("analytics_summary", {}) or {}
    top_traffic_sources = growth_data.get("top_traffic_sources", []) or []
    videos = growth_data.get("videos", []) or []

    target_subscribers = 1_000
    if subscriber_count is None:
        subscriber_text = "_hidden_"
        progress_text = "_unavailable_"
        remaining_text = "_unavailable_"
    else:
        progress_percent = min((subscriber_count / target_subscribers) * 100.0, 100.0)
        remaining_subscribers = max(target_subscribers - subscriber_count, 0)
        subscriber_text = f"`{subscriber_count:,}`"
        progress_text = f"`{progress_percent:.1f}%`"
        remaining_text = f"`{remaining_subscribers:,}`"

    summary_lines = [
        f"📊 *YouTube Growth Audit: {channel_title}*",
        f"📅 Date: {growth_data.get('generated_at', date.today()).strftime('%B %d, %Y')}",
        "",
        "*Channel Overview*",
        f"• Subscribers: {subscriber_text} / `1,000`",
        f"• Progress to target: {progress_text}",
        f"• Remaining to 1,000: {remaining_text}",
        f"• Total channel views: `{total_views:,}`",
    ]

    if analytics_summary:
        summary_lines.extend([
            "",
            "*28-Day Growth Snapshot*",
            f"• Views: `{_safe_int(analytics_summary.get('views', 0)):,}`",
            f"• Watch time: `{_safe_float(analytics_summary.get('watch_minutes', 0.0)):.1f}m`",
            f"• Avg view duration: `{_safe_float(analytics_summary.get('avg_view_duration', 0.0)):.1f}s`",
            f"• Avg view percentage: `{_safe_float(analytics_summary.get('avg_view_percentage', 0.0)):.1f}%`",
            f"• Likes / comments / shares: `{_safe_int(analytics_summary.get('likes', 0)):,}` / `{_safe_int(analytics_summary.get('comments', 0)):,}` / `{_safe_int(analytics_summary.get('shares', 0)):,}`",
            f"• Subscribers gained / lost: `{_safe_int(analytics_summary.get('subscribers_gained', 0)):,}` / `{_safe_int(analytics_summary.get('subscribers_lost', 0)):,}`",
            f"• CTA clicks / rate: `{_safe_int(analytics_summary.get('card_clicks', 0)):,}` / `{_safe_float(analytics_summary.get('card_click_rate', 0.0)):.2f}%`",
        ])

    if top_traffic_sources:
        summary_lines.extend(["", "*Top Traffic Sources*"])
        for source_row in top_traffic_sources[:5]:
            source_name = str(source_row[0]).replace("_", " ").title()
            source_views = _safe_int(source_row[1])
            summary_lines.append(f"• {source_name}: `{source_views:,}` views")

    summary_lines.extend([
        "",
        "*Recent Video Velocity*",
    ])

    for index, video in enumerate(videos, start=1):
        summary_lines.append(
            f"{index}. *{_escape_telegram_markdown(video.get('title', 'Untitled video'))}*\n"
            f"   Views: `{_safe_int(video.get('views', 0)):,}` | Likes: `{_safe_int(video.get('likes', 0)):,}` | Like rate: `{_safe_float(video.get('like_rate', 0.0)):.1f}%`\n"
            f"   Watch: `{_safe_float(video.get('watch_minutes', 0.0)):.1f}m` | Avg view: `{_safe_float(video.get('avg_view_duration', 0.0)):.1f}s` | Retention: `{_safe_float(video.get('avg_view_percentage', 0.0)):.1f}%`\n"
            f"   CTA clicks: `{_safe_int(video.get('card_clicks', 0))}` | CTA rate: `{_safe_float(video.get('card_click_rate', 0.0)):.2f}%`\n"
            f"   Comments: `{_safe_int(video.get('comments', 0))}` | Shares: `{_safe_int(video.get('shares', 0))}` | Subs +/−: `{_safe_int(video.get('subs_gained', 0))}`/`{_safe_int(video.get('subs_lost', 0))}`\n"
            f"   Retention curve: {video.get('retention_text', 'n/a')}"
        )

    summary_lines.extend([
        "",
        "_This audit uses YouTube Analytics API metrics where available. Audience retention is represented by average view percentage plus retention curve samples._",
    ])

    report = "\n".join(summary_lines)
    if len(report) > 3900:
        report = report[:3900] + "\n\n_(truncated for Telegram message length)_"
    return report


def send_growth_audit_to_telegram(
    youtube_client,
    channel_id: str | None = None,
    telegram_bot_token: str | None = None,
    telegram_chat_id: str | int | None = None,
    post_to_telegram: bool = True,
):
    """Collect, render, and optionally send the growth audit to Telegram."""
    bot_token = (telegram_bot_token or os.getenv("YOUTUBE_GROWTH_AUDIT_BOT_TOKEN", os.getenv("BOT_TOKEN", ""))).strip()
    chat_id = str(telegram_chat_id or os.getenv("YOUTUBE_GROWTH_AUDIT_CHAT_ID", os.getenv("ADMIN_CHAT_ID", ""))).strip()

    if post_to_telegram and (not bot_token or not chat_id):
        print("⚠️ [Analytics] Missing Telegram bot token or chat ID for growth audit.")
        return None

    growth_data = collect_growth_audit_data(youtube_client, channel_id=channel_id)
    if not growth_data:
        return None

    report = render_growth_audit_report(growth_data)
    if not report:
        return None

    if not post_to_telegram:
        return report

    try:
        telegram_url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        payload = {
            "chat_id": chat_id,
            "text": report,
            "parse_mode": "Markdown",
            "disable_web_page_preview": True,
        }

        response = requests.post(telegram_url, json=payload, timeout=10)
        if response.status_code == 200:
            print("🚀 [Analytics] Growth audit sent to Telegram.")
            return report

        print(f"⚠️ [Analytics] Telegram delivery failed: {response.text}")
        return None

    except requests.RequestException as error:
        print(f"❌ [Analytics Error] Telegram request failed: {error}")
        return None


def upload_to_youtube(video_path, title, description, tags, privacy='private', thumbnail_path=None, scheduled_publish_at=None, youtube_client=None, token_path: str | None = None, category_id: str = '22', synthetic: bool = False):
    """
    Uploads a video to YouTube.

    Args:
        video_path: Path to the video file
        title: Video title
        description: Video description
        tags: Comma-separated tags or list of tags
        privacy: 'private', 'public', or 'unlisted' (default: 'private')
        thumbnail_path: Optional path to thumbnail image
        scheduled_publish_at: Optional datetime or ISO string for scheduled public release
    """
    # YouTube rejects '<' and '>' in titles/descriptions (invalidDescription, AW0005 18 Nov).
    title = (title or '').replace('<', '‹').replace('>', '›')
    description = (description or '').replace('<', '‹').replace('>', '›')
    print(f"Uploading to YouTube: {video_path}")
    if not os.path.exists(video_path):
        print(f"Error: Video file not found at {video_path}")
        return None

    youtube = youtube_client or get_authenticated_service(token_path=token_path)
    if not youtube:
        print("Failed to authenticate with YouTube.")
        return None

    try:
        # Convert tags to a list if it's a comma-separated string
        if isinstance(tags, str):
            tags = [tag.strip() for tag in tags.split(',') if tag.strip()]

        # Validate privacy setting
        if privacy not in ['private', 'public', 'unlisted']:
            print(f"Warning: Invalid privacy setting '{privacy}', using 'private'")
            privacy = 'private'

        request_body = {
            'snippet': {
                'title': title,
                'description': description,
                'tags': tags,
                'categoryId': str(category_id or '22')  # 22 People & Blogs, 10 Music
            },
            'status': {
                'privacyStatus': privacy,
                'selfDeclaredMadeForKids': False,
                'containsSyntheticMedia': bool(synthetic),  # YouTube 'altered or synthetic content' disclosure
            }
        }

        if scheduled_publish_at:
            if isinstance(scheduled_publish_at, datetime):
                publish_at = scheduled_publish_at.astimezone().replace(microsecond=0).isoformat()
            else:
                publish_at = str(scheduled_publish_at)

            # YouTube scheduled publishing requires private uploads until publish time.
            request_body['status']['privacyStatus'] = 'private'
            request_body['status']['publishAt'] = publish_at
            print(f"Scheduled public release at: {publish_at}")

        media_file = MediaFileUpload(video_path, chunksize=-1, resumable=True)

        request = youtube.videos().insert(
            part="snippet,status",
            body=request_body,
            media_body=media_file
        )

        print("Uploading... This may take a few minutes depending on the file size.")
        response = request.execute()
        
        video_id = response.get('id')

        if thumbnail_path and os.path.exists(thumbnail_path):
            print(f"Uploading thumbnail: {thumbnail_path}")
            youtube.thumbnails().set(
                videoId=video_id,
                media_body=MediaFileUpload(thumbnail_path)
            ).execute()

        url = f"https://www.youtube.com/watch?v={video_id}"
        print(f"Upload successful: {url}")
        return url
        
    except googleapiclient.errors.HttpError as e:
        print(f"An HTTP error occurred:\n{e}")
        logging.error(f"[YouTube] upload HTTP error for {video_path}: {str(e)[:600]}")
        return None
    except Exception as e:
        print(f"An error occurred during upload:\n{e}")
        logging.error(f"[YouTube] upload error for {video_path}: {type(e).__name__}: {str(e)[:600]}")
        return None

def upload_to_instagram(video_path, caption):
    """
    Uploads a video to Instagram.
    """
    # TODO: Implement Instagram API integration
    print(f"Uploading to Instagram: {video_path}")
    print(f"Caption: {caption}")
    return "https://www.instagram.com/p/Cq4n3Z_j-3g/"  # Placeholder URL

import os
import sys
import json
import time
import asyncio
import logging
logging.getLogger("httpx").setLevel(logging.WARNING)  # httpx logs URLs that contain the bot token
import threading
import re
import shutil
import glob
import unicodedata
import math
import random
import socket
import atexit
from io import BytesIO
from datetime import datetime, timedelta, time as dt_time

import requests
import psutil
import ollama
import websocket
import subprocess
try:
    import google.generativeai as genai
except Exception:
    genai = None
from pynvml import *
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, InputFile
from telegram.error import BadRequest, TimedOut, NetworkError
from telegram.ext import ApplicationBuilder, ContextTypes, MessageHandler, CommandHandler, filters, CallbackQueryHandler
from flask import Flask, request, jsonify
from src import video_processor
from src.social_media_uploader import get_authenticated_service, send_growth_audit_to_telegram, upload_to_youtube
from src.content_generator import generate_content
from src.performance_tracker import ensure_db, record_upload, refresh_youtube_metrics, get_top_insights
from src import studio_review

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load_local_env_file(env_path: str) -> None:
    """Load simple KEY=VALUE pairs from a local .env file into process env."""
    if not os.path.exists(env_path):
        return

    try:
        with open(env_path, "r", encoding="utf-8") as env_file:
            for raw_line in env_file:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = value
    except Exception as error:
        logging.warning(f"Failed to load env file {env_path}: {error}")


def _to_abs_path(path_value: str, fallback: str) -> str:
    raw = (path_value or "").strip()
    if not raw:
        return fallback
    return raw if os.path.isabs(raw) else os.path.join(ROOT_DIR, raw)


def _to_int(value: str, default: int) -> int:
    try:
        return int(str(value).strip())
    except Exception:
        return default


def _to_float(value: str, default: float) -> float:
    try:
        return float(str(value).strip())
    except Exception:
        return default


load_local_env_file(os.path.join(ROOT_DIR, ".env"))
gemini_env_file = os.getenv("GEMINI_ENV_FILE", "").strip()
if gemini_env_file:
    load_local_env_file(gemini_env_file)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
admin_chat_raw = os.getenv("ADMIN_CHAT_ID", "").strip()
ADMIN_CHAT_ID = int(admin_chat_raw) if admin_chat_raw.lstrip("-").isdigit() else None

COMFY_URL = os.getenv("COMFY_URL", "http://127.0.0.1:8188").strip().rstrip("/")
if "://" in COMFY_URL:
    COMFY_WS_URL = os.getenv("COMFY_WS_URL", f"ws://{COMFY_URL.split('://', 1)[1]}/ws").strip()
else:
    COMFY_WS_URL = os.getenv("COMFY_WS_URL", f"ws://{COMFY_URL}/ws").strip()

WORKFLOW_API_PATH = _to_abs_path(os.getenv("WORKFLOW_API_PATH", "workflow_api"), os.path.join(ROOT_DIR, "workflow_api"))
COMFY_INPUT_PATH = _to_abs_path(os.getenv("COMFY_INPUT_PATH", ""), os.path.join(ROOT_DIR, "archive", "media"))
COMFY_OUTPUT_PATH = _to_abs_path(os.getenv("COMFY_OUTPUT_PATH", ""), os.path.join(ROOT_DIR, "output", "generated"))
TOPICS_JSON_PATH = _to_abs_path(os.getenv("TOPICS_JSON_PATH", "config/topics.json"), os.path.join(ROOT_DIR, "config", "topics.json"))
PERFORMANCE_DB_PATH = _to_abs_path(os.getenv("PERFORMANCE_DB_PATH", "output/performance.db"), os.path.join(ROOT_DIR, "output", "performance.db"))

I2V_WORKFLOW_FILE = os.getenv("I2V_WORKFLOW_FILE", "video_ltx2_5_i2v.json").strip() or "video_ltx2_5_i2v.json"
BATCH_WORKFLOW_FILE = os.getenv("BATCH_WORKFLOW_FILE", "video_ltx2_5_t2v_batch.json").strip() or "video_ltx2_5_t2v_batch.json"
AMBIENT_NEUTRAL_SEED_NAME = os.getenv("AMBIENT_NEUTRAL_SEED_NAME", "ambient_neutral_seed.png").strip() or "ambient_neutral_seed.png"
BATCH_ALLOW_CUSTOM_SEED = os.getenv("BATCH_ALLOW_CUSTOM_SEED", "false").strip().lower() in {"1", "true", "yes", "on"}
BATCH_SEED_IMAGE = os.getenv("BATCH_SEED_IMAGE", "").strip()

OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3").strip() or "llama3"
OLLAMA_VISION_MODEL = os.getenv("OLLAMA_VISION_MODEL", "llava").strip() or "llava"
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.0-flash").strip() or "gemini-2.0-flash"
GEMINI_VISION_MODEL = os.getenv("GEMINI_VISION_MODEL", GEMINI_MODEL).strip() or GEMINI_MODEL
PROMPT_PROVIDERS = {"ollama", "gemini"}
PROMPT_PROVIDER_DEFAULT = os.getenv("PROMPT_PROVIDER", "ollama").strip().lower() or "ollama"
if PROMPT_PROVIDER_DEFAULT not in PROMPT_PROVIDERS:
    PROMPT_PROVIDER_DEFAULT = "ollama"

YOUTUBE_GROWTH_AUDIT_CHANNEL_ID = os.getenv("YOUTUBE_GROWTH_AUDIT_CHANNEL_ID", "").strip()
YOUTUBE_GROWTH_AUDIT_CHAT_ID = os.getenv("YOUTUBE_GROWTH_AUDIT_CHAT_ID", "").strip()
YOUTUBE_GROWTH_AUDIT_HOUR = _to_int(os.getenv("YOUTUBE_GROWTH_AUDIT_HOUR", "20"), 20)
YOUTUBE_GROWTH_AUDIT_MINUTE = _to_int(os.getenv("YOUTUBE_GROWTH_AUDIT_MINUTE", "0"), 0)
YOUTUBE_GROWTH_AUDIT_DAY = _to_int(os.getenv("YOUTUBE_GROWTH_AUDIT_DAY", "6"), 6)
YOUTUBE_MIN_PUBLISH_LEAD_MINUTES = _to_int(os.getenv("YOUTUBE_MIN_PUBLISH_LEAD_MINUTES", "60"), 60)
posting_windows_raw = os.getenv("YOUTUBE_POSTING_WINDOWS", "11,15,19")
YOUTUBE_POSTING_WINDOWS = [
    hour for hour in (_to_int(item, -1) for item in posting_windows_raw.split(",")) if 0 <= hour <= 23
]
if not YOUTUBE_POSTING_WINDOWS:
    YOUTUBE_POSTING_WINDOWS = [11, 15, 19]

ALERT_INTERVAL_SECONDS = _to_int(os.getenv("ALERT_INTERVAL_SECONDS", "180"), 180)
THRESHOLDS = {
    "gpu_temp": _to_float(os.getenv("THRESHOLD_GPU_TEMP", "85"), 85.0),
    "cpu_temp": _to_float(os.getenv("THRESHOLD_CPU_TEMP", "85"), 85.0),
    "cpu_usage": _to_float(os.getenv("THRESHOLD_CPU_USAGE", "95"), 95.0),
    "ram_usage": _to_float(os.getenv("THRESHOLD_RAM_USAGE", "95"), 95.0),
    "disk_usage_c": _to_float(os.getenv("THRESHOLD_DISK_USAGE_C", "95"), 95.0),
    "disk_usage_d": _to_float(os.getenv("THRESHOLD_DISK_USAGE_D", "95"), 95.0),
}
alert_state = {key: False for key in THRESHOLDS}

BOT_INSTANCE_LOCK_PORT = int(os.getenv("BOT_INSTANCE_LOCK_PORT", "41871"))
_BOT_INSTANCE_LOCK_SOCKET = None

BOT_COMMAND_SECTIONS = [
    (
        "QUICK START",
        [
            ("/start", "Open the main menu and choose a generation mode."),
            ("/help", "Show this help message."),
        ],
    ),
    (
        "VIDEO GENERATION COMMANDS",
        [
            ("/begin", "Start the interactive video generation wizard."),
            ("/format [shorts|landscape]", "Set the render aspect ratio."),
            ("/workflows", "List all available video generation workflows."),
            ("/mode [auto|manual|hybrid]", "Set prompt enhancement mode."),
            ("/provider [ollama|gemini]", "Set the AI provider used for prompt generation."),
            ("/style [industry|viral]", "Choose the prompt style profile."),
            ("/batchquality [2k|4k]", "Set batch/autopump upscale quality."),
            ("/subjectmode [nature|human|mixed]", "Set ambient/autopump subject mode."),
            ("/lookmode [hypercolor|dreamy|clean]", "Set ambient/autopump visual intensity."),
            ("/manualstrict [on|off]", "Toggle strict dialogue integrity guard."),
            ("/cancel", "Cancel the current video generation or upload wizard."),
            ("/story", "Open the story-generation shortcut."),
        ],
    ),
    (
        "YOUTUBE UPLOAD COMMANDS",
        [
            ("/upload", "Start the YouTube upload wizard."),
            ("/pipeline <pipeline_id>", "Resend a previously generated video."),
        ],
    ),
    (
        "STATUS & INFO COMMANDS",
        [
            ("/status", "Check the ComfyUI render queue status."),
            ("/insights", "Analyze YouTube performance and winning prompt patterns."),
            ("/growth", "Alias for /growthaudit (quick weekly growth snapshot)."),
            ("/growthaudit", "Send a growth audit to your Telegram chat."),
            ("/growthdetails", "Get an LLM-ready growth brief plus a .txt attachment."),
            ("/market <topic>", "Analyze public competitor videos in your niche."),
            ("/marketvideo [count]", "Generate and auto-upload videos from /market prompts."),
            ("/stats", "Display system vitals."),
        ],
    ),
    (
        "AUTOMATED GROWTH COMMANDS",
        [
            ("/autopump <topic>", "Run the closed-loop research, generation, and upload flow."),
            ("/topics [add|remove|list]", "Manage saved topics for quick autopump access."),
        ],
    ),
]


def build_help_text() -> str:
    lines = []
    for section_title, commands in BOT_COMMAND_SECTIONS:
        lines.append(f"<b>🚀 {section_title}</b>")
        lines.append("")
        for command, description in commands:
            lines.append(f"<b>{command}</b>")
            lines.append(description)
            lines.append("")
    return "\n".join(lines).rstrip()


def ensure_single_instance() -> bool:
    """Prevent multiple polling instances for the same bot token on one machine."""
    global _BOT_INSTANCE_LOCK_SOCKET

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind(("127.0.0.1", BOT_INSTANCE_LOCK_PORT))
        sock.listen(1)
        _BOT_INSTANCE_LOCK_SOCKET = sock

        def _release_lock() -> None:
            try:
                if _BOT_INSTANCE_LOCK_SOCKET:
                    _BOT_INSTANCE_LOCK_SOCKET.close()
            except Exception:
                pass

        atexit.register(_release_lock)
        return True
    except OSError:
        try:
            sock.close()
        except Exception:
            pass
        return False

# Prompts currently tracked for detailed ComfyUI terminal logs.
ACTIVE_PROMPT_IDS = set()
COMFY_PROGRESS_STATE = {}
LAST_QUEUE_REMAINING = None

WIZARD_STEPS = {
    "workflow": "workflow",
    "image": "image",
    "prompt": "prompt",
    "mode": "mode",
    "duration": "duration",
    "quality": "quality",
}

UPSCALE_PRESETS = {
    "no": None,
    "none": None,
    "off": None,
    "2k": 1440,
    "4k": 2160,
}

RENDER_FORMATS = {
    "landscape": {
        "label": "Landscape 16:9",
        "width": 1280,
        "height": 720,
        "target_scene_seconds": 18,
    },
    "shorts": {
        "label": "Shorts 9:16",
        "width": 720,
        "height": 1280,
        "target_scene_seconds": 18,
    },
}

CURRENT_RENDER_FORMAT = os.getenv("RENDER_FORMAT", "landscape").strip().lower()
if CURRENT_RENDER_FORMAT not in RENDER_FORMATS:
    CURRENT_RENDER_FORMAT = "landscape"

YOUTUBE_UPLOAD_TOKEN_PATH = os.getenv("YOUTUBE_UPLOAD_TOKEN_PATH", "token_ai.json").strip() or "token_ai.json"
BATCH_QUALITY_PRESETS = {
    "2k": 1440,
    "4k": 2160,
}
BATCH_DEFAULT_QUALITY = os.getenv("BATCH_QUALITY", "2k").strip().lower()
if BATCH_DEFAULT_QUALITY not in BATCH_QUALITY_PRESETS:
    BATCH_DEFAULT_QUALITY = "2k"

AMBIENT_SUBJECT_MODES = {"nature", "human", "mixed"}
CURRENT_AMBIENT_SUBJECT_MODE = os.getenv("AMBIENT_SUBJECT_MODE", "nature").strip().lower()
if CURRENT_AMBIENT_SUBJECT_MODE not in AMBIENT_SUBJECT_MODES:
    CURRENT_AMBIENT_SUBJECT_MODE = "nature"

AMBIENT_LOOK_MODES = {"hypercolor", "dreamy", "clean"}
CURRENT_AMBIENT_LOOK_MODE = os.getenv("AMBIENT_LOOK_MODE", "hypercolor").strip().lower()
if CURRENT_AMBIENT_LOOK_MODE not in AMBIENT_LOOK_MODES:
    CURRENT_AMBIENT_LOOK_MODE = "hypercolor"

# Cinematic Ambient Categories for Batch Generation
CINEMATIC_CATEGORIES = {
    "Rain": {
        "icon": "🌧️",
        "prompts": [
            "Serene rain falling on a peaceful forest with moss-covered rocks and flowing streams, soft focus, cinematic lighting",
            "Heavy downpour with thunder and lightning over a moody urban landscape at night, dramatic atmosphere",
            "Gentle rain on autumn leaves in a zen garden, golden light filtering through mist, peaceful ambiance",
            "Monsoon rains over tropical jungle with lush vegetation, dramatic clouds and distant lightning",
            "Rain on ancient temple steps with lanterns, misty atmosphere, ethereal beauty",
        ]
    },
    "Fire": {
        "icon": "🔥",
        "prompts": [
            "Cozy fireplace with crackling flames, warm amber glow illuminating rustic wooden interior",
            "Bonfire under starry night sky in desert landscape, flames dancing hypnotically, peaceful evening",
            "Wildfire in mountains with dramatic orange and red flames, thick smoke, cinematic scale",
            "Candles flickering in ancient stone chamber, warm golden light creating shadows, mystical atmosphere",
            "Lava flows from volcano at night, glowing red and orange, otherworldly landscape",
        ]
    },
    "Fog": {
        "icon": "🌫️",
        "prompts": [
            "Dense fog rolling through old forest with towering trees, mysterious and ethereal, soft light",
            "Fog in mountain valley at sunrise, golden light breaking through mist, serene landscape",
            "Heavy fog over abandoned mansion ruins, eerie yet beautiful, romantic gothic atmosphere",
            "Fog swirling around neon-lit cyberpunk city streets, futuristic noir aesthetic",
            "Morning fog over misty lakes with reflection, peaceful nature scene, calm water",
        ]
    },
    "Golden_Hour": {
        "icon": "🌅",
        "prompts": [
            "Golden hour sunset over vast plains with silhouettes of acacia trees, warm orange and pink sky, cinematic",
            "Evening light on Mediterranean coastal cliffs with waves below, golden glow, romantic atmosphere",
            "Sunset through forest trees creating god rays effect, magical golden light, peaceful woodland scene",
            "Golden hour over wheat field with gentle breeze, amber waves, nostalgic beauty",
            "Sunset reflecting on still ocean water, vibrant orange and purple hues, contemplative mood",
        ]
    },
    "Night_Sky": {
        "icon": "🌌",
        "prompts": [
            "Milky Way galaxy over desert landscape with tent and campfire, starry night sky, peaceful solitude",
            "Aurora borealis dancing over snow-covered mountains and frozen lake, magical northern lights display",
            "Starry night over ancient ruins with moonlight, mystical and ethereal, quiet contemplation",
            "Meteor shower streaking across night sky above sleeping city, cosmic event, beautiful darkness",
            "Moon rising over calm ocean with bioluminescent waves, magical night scene, serene beauty",
        ]
    },
}

# YouTube Upload States
(
    UPLOAD_AWAITING_VIDEO,
    UPLOAD_AWAITING_TITLE,
    UPLOAD_AWAITING_DESCRIPTION,
    UPLOAD_AWAITING_TAGS,
    UPLOAD_AWAITING_PRIVACY,
    UPLOAD_CONFIRMING,
) = range(20, 26)

# Integrated YouTube Upload States (videos generated via /begin)
(
    INTEGRATED_YOUTUBE_CONFIRM,
    INTEGRATED_YOUTUBE_TITLE,
    INTEGRATED_YOUTUBE_DESCRIPTION,
    INTEGRATED_YOUTUBE_TAGS,
    INTEGRATED_YOUTUBE_PRIVACY,
    INTEGRATED_YOUTUBE_CONFIRMING,
) = range(30, 36)

# Metadata review/editing states (auto-generated metadata)
(
    INTEGRATED_YOUTUBE_REVIEW_METADATA,
    INTEGRATED_YOUTUBE_EDITING_PRIVACY,
) = range(36, 38)

# Batch Generation States
(
    BATCH_AWAITING_CATEGORY,
    BATCH_AWAITING_COUNT,
    BATCH_GENERATING,
    BATCH_REVIEW_VIDEOS,
    BATCH_AWAITING_UPLOAD_CONFIRM,
) = range(40, 45)


# --- 2. TOPIC MANAGEMENT (Persistent JSON) ---

def load_topics() -> list[str]:
    """Load saved topics from JSON file."""
    try:
        if os.path.exists(TOPICS_JSON_PATH):
            with open(TOPICS_JSON_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
                return sorted(list(set(data.get("topics", []))))  # Deduplicate and sort
        return []
    except Exception as e:
        logging.warning(f"Failed to load topics: {e}")
        return []


def save_topics(topics: list[str]) -> None:
    """Save topics to JSON file."""
    try:
        os.makedirs(os.path.dirname(TOPICS_JSON_PATH), exist_ok=True)
        with open(TOPICS_JSON_PATH, "w", encoding="utf-8") as f:
            json.dump({"topics": sorted(list(set(topics)))}, f, indent=2)
    except Exception as e:
        logging.error(f"Failed to save topics: {e}")


def add_topic(topic: str) -> bool:
    """Add a topic to the saved list. Returns True if added, False if already exists."""
    topic = topic.strip().lower()
    if not topic or len(topic) < 2:
        return False
    
    topics = load_topics()
    if topic in topics:
        return False  # Already exists
    
    topics.append(topic)
    save_topics(topics)
    return True


def remove_topic(topic: str) -> bool:
    """Remove a topic from the saved list. Returns True if removed, False if not found."""
    topic = topic.strip().lower()
    topics = load_topics()
    
    if topic not in topics:
        return False
    
    topics.remove(topic)
    save_topics(topics)
    return True


def _local_now() -> datetime:
    return datetime.now().astimezone()


def get_next_youtube_publish_time(base_time: datetime | None = None) -> datetime:
    """Return the next recommended local publish window for YouTube."""
    now = (base_time or _local_now()).astimezone()
    earliest_allowed = now + timedelta(minutes=YOUTUBE_MIN_PUBLISH_LEAD_MINUTES)

    for day_offset in range(0, 8):
        day = (now + timedelta(days=day_offset)).astimezone()
        for hour in YOUTUBE_POSTING_WINDOWS:
            candidate = day.replace(hour=hour, minute=0, second=0, microsecond=0)
            if candidate >= earliest_allowed:
                return candidate

    return earliest_allowed.replace(second=0, microsecond=0)


def get_next_youtube_publish_schedule(count: int, base_time: datetime | None = None) -> list[datetime]:
    """Return sequential publish windows for a batch of uploads."""
    schedule = []
    cursor = base_time or _local_now()

    for _ in range(max(0, count)):
        next_slot = get_next_youtube_publish_time(cursor)
        schedule.append(next_slot)
        cursor = next_slot + timedelta(minutes=1)

    return schedule


def copy_generated_video_to_local_output(source_path: str, prefix: str | None = None) -> str:
    """Copy a finished render into the bot's local output folder and return the copied path."""
    local_output_dir = os.path.join(video_processor.APP_OUTPUT_DIR, "generated")
    os.makedirs(local_output_dir, exist_ok=True)

    base_name = os.path.basename(source_path)
    if prefix:
        base_name = f"{prefix}_{base_name}"

    destination_path = os.path.join(local_output_dir, base_name)
    shutil.copy2(source_path, destination_path)
    return destination_path


def ensure_ambient_neutral_seed_image() -> str | None:
    """Create a deterministic neutral seed image used only for ambient/autopump isolation."""
    try:
        os.makedirs(COMFY_INPUT_PATH, exist_ok=True)
        target_path = os.path.join(COMFY_INPUT_PATH, AMBIENT_NEUTRAL_SEED_NAME)
        if os.path.exists(target_path):
            return AMBIENT_NEUTRAL_SEED_NAME

        try:
            from PIL import Image

            width, height = 1280, 720
            image = Image.new("RGB", (width, height))
            pixels = image.load()
            for y in range(height):
                t = y / float(max(1, height - 1))
                r = int(18 + (62 - 18) * t)
                g = int(56 + (126 - 56) * t)
                b = int(98 + (182 - 98) * t)
                for x in range(width):
                    pixels[x, y] = (r, g, b)
            image.save(target_path, "PNG")
            logging.info(f"[AmbientSeed] Created neutral seed image with PIL: {target_path}")
            return AMBIENT_NEUTRAL_SEED_NAME
        except Exception:
            pass

        ffmpeg_result = subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "color=c=0x3E6CA8:s=1280x720",
                "-frames:v",
                "1",
                target_path,
            ],
            capture_output=True,
            text=True,
        )
        if ffmpeg_result.returncode == 0 and os.path.exists(target_path):
            logging.info(f"[AmbientSeed] Created neutral seed image with ffmpeg: {target_path}")
            return AMBIENT_NEUTRAL_SEED_NAME

        logging.error("[AmbientSeed] Failed to generate neutral seed image via PIL and ffmpeg")
        return None
    except Exception as error:
        logging.error(f"[AmbientSeed] Unexpected error creating neutral seed image: {error}")
        return None


# --- 3. COMFYUI TERMINAL STATUS (WebSocket) ---
def on_ws_message(ws, message):
    global LAST_QUEUE_REMAINING
    try:
        payload = json.loads(message)
        event_type = payload.get("type")
        data = payload.get("data", {})

        if event_type == "status":
            queue_remaining = data.get("status", {}).get("exec_info", {}).get("queue_remaining")
            if queue_remaining is not None and queue_remaining != LAST_QUEUE_REMAINING:
                logging.info(f"[ComfyUI] Queue remaining: {queue_remaining}")
                LAST_QUEUE_REMAINING = queue_remaining
            return

        prompt_id = data.get("prompt_id")
        tracked = prompt_id in ACTIVE_PROMPT_IDS if prompt_id else False

        if event_type == "execution_start" and prompt_id:
            COMFY_PROGRESS_STATE[prompt_id] = {"last_percent": -1, "last_node": None}
            logging.info(f"[ComfyUI] ▶ Execution started | prompt_id={prompt_id}")
            return

        if event_type == "progress" and tracked:
            value = data.get("value", 0)
            total = data.get("max", 1)
            percent = (value / total * 100.0) if total else 0.0
            node = data.get("node")

            state = COMFY_PROGRESS_STATE.setdefault(prompt_id, {"last_percent": -1, "last_node": None})
            last_percent = state["last_percent"]
            last_node = state["last_node"]

            should_log = (
                last_percent < 0
                or int(percent // 5) > int(last_percent // 5)
                or node != last_node
                or percent >= 99.9
            )

            if should_log:
                filled = int((percent / 100) * 20)
                bar = "█" * filled + "░" * (20 - filled)
                logging.info(
                    f"[ComfyUI] [{bar}] {percent:5.1f}% | node={node} | prompt_id={prompt_id[:8]}"
                )
                state["last_percent"] = percent
                state["last_node"] = node
            return

        if event_type == "executing" and tracked:
            node = data.get("node")
            if node is None:
                logging.info(f"[ComfyUI] ■ Execution stream ended | prompt_id={prompt_id}")
            else:
                state = COMFY_PROGRESS_STATE.setdefault(prompt_id, {"last_percent": -1, "last_node": None})
                if state.get("last_node") != node:
                    logging.info(f"[ComfyUI] ⏳ Node {node} | prompt_id={prompt_id[:8]}")
                    state["last_node"] = node
            return

        if event_type == "execution_success" and prompt_id:
            logging.info(f"[ComfyUI] ✅ Execution success | prompt_id={prompt_id}")
            ACTIVE_PROMPT_IDS.discard(prompt_id)
            COMFY_PROGRESS_STATE.pop(prompt_id, None)
            return

        if event_type == "execution_error" and prompt_id:
            logging.error(f"[ComfyUI] Execution error | prompt_id={prompt_id} | details={data}")
            ACTIVE_PROMPT_IDS.discard(prompt_id)
            COMFY_PROGRESS_STATE.pop(prompt_id, None)
            return

    except Exception as error:
        logging.error(f"[ComfyUI-WS] Failed to parse event: {error}")


def on_ws_open(ws):
    logging.info("[ComfyUI-WS] Connected")


def on_ws_close(ws, close_status_code, close_msg):
    logging.warning(f"[ComfyUI-WS] Disconnected | code={close_status_code} | reason={close_msg}")


def on_ws_error(ws, error):
    logging.error(f"[ComfyUI-WS] Error: {error}")


def listen_to_comfyui_websocket():
    while True:
        try:
            ws = websocket.WebSocketApp(
                COMFY_WS_URL,
                on_open=on_ws_open,
                on_message=on_ws_message,
                on_close=on_ws_close,
                on_error=on_ws_error,
            )
            ws.run_forever(ping_interval=30, ping_timeout=10)
        except Exception as error:
            logging.error(f"[ComfyUI-WS] Listener crashed: {error}")
        time.sleep(5)


# --- 3. PROMPT GENERATION ---
def sanitize_prompt(text):
    clean_text = re.sub(r"[^\u0900-\u097Fa-zA-Z0-9\s.,!?]", "", text)
    return clean_text[:250].strip()


def extract_spoken_text(caption: str) -> str:
    """Extract speech text from caption while keeping compatibility with old formats.

    Supported patterns:
    - "instruction: speech text"
    - "dialogue: speech text"
    - plain text (entire caption)
    """
    if not caption:
        return "Hello from Bengaluru."

    lowered = caption.lower()
    markers = ["dialogue:", "speech:", "say:", "says:"]
    for marker in markers:
        index = lowered.find(marker)
        if index != -1:
            candidate = caption[index + len(marker):].strip()
            if candidate:
                return candidate

    if ":" in caption:
        parts = caption.split(":", 1)
        candidate = parts[1].strip()
        if candidate:
            return candidate

    return caption.strip()


def parse_user_scene_and_dialogue(caption: str) -> tuple[str, str]:
    """Parse scene idea and dialogue from flexible user caption formats.

    Supported formats:
    - dialogue markers: "dialogue: ...", "speech: ...", "say: ..."
    - quoted dialogue: ... "this is spoken text"
    - separator format: "scene idea || spoken text"
    - fallback: whole caption is both scene idea and dialogue
    """
    raw = (caption or "").strip()
    if not raw:
        return "A person talking to camera", "Hello from Bengaluru."

    if "||" in raw:
        left, right = raw.split("||", 1)
        scene_text = left.strip() or "A person talking to camera"
        dialogue_text = right.strip()
        if dialogue_text:
            return scene_text, dialogue_text

    marker_dialogue = extract_spoken_text(raw)
    if marker_dialogue and marker_dialogue != raw:
        marker_pos = raw.lower().find("dialogue:")
        if marker_pos == -1:
            marker_pos = raw.lower().find("speech:")
        if marker_pos == -1:
            marker_pos = raw.lower().find("say:")
        scene_text = raw[:marker_pos].strip(" -|,") if marker_pos != -1 else ""
        if not scene_text:
            scene_text = raw
        return scene_text, marker_dialogue

    quote_match = re.search(r'"([^"]{3,})"', raw)
    if not quote_match:
        quote_match = re.search(r"“([^”]{3,})”", raw)
    if quote_match:
        dialogue_text = quote_match.group(1).strip()
        scene_text = (raw[:quote_match.start()] + " " + raw[quote_match.end():]).strip()
        if not scene_text:
            scene_text = dialogue_text
        return scene_text, dialogue_text

    return raw, raw


def _extract_structured_section(text: str, section_name: str) -> str:
    pattern = rf"\[{re.escape(section_name)}\]\s*:\s*(.*?)(?=\n\s*\[[A-Z]+\]\s*:|$)"
    match = re.search(pattern, text, flags=re.IGNORECASE | re.DOTALL)
    if not match:
        return ""
    return re.sub(r"\s+", " ", match.group(1).strip())


def _has_explicit_dialogue_signal(text: str) -> bool:
    if not text:
        return False
    lowered = text.lower()
    if "||" in text:
        return True
    if any(marker in lowered for marker in ("dialogue:", "speech:", "say:", "says:", "[speech]:")):
        return True
    if re.search(r'"[^"]{3,}"', text) or re.search(r"“[^”]{3,}”", text):
        return True
    return False


def ensure_comfy_structured_prompt(raw_prompt: str) -> str:
    """Normalize prompt into required ComfyUI structure: [VISUAL], [SPEECH], [SOUNDS]."""
    raw = (raw_prompt or "").strip()
    if not raw:
        return (
            "[VISUAL]: cinematic scene with stable composition and natural motion.\n\n"
            "[SPEECH]: none\n\n"
            "[SOUNDS]: Soft ambient background, calm and natural."
        )

    visual = _extract_structured_section(raw, "VISUAL")
    speech = _extract_structured_section(raw, "SPEECH")
    sounds = _extract_structured_section(raw, "SOUNDS")

    if not visual:
        if _has_explicit_dialogue_signal(raw):
            scene_text, dialogue_text = parse_user_scene_and_dialogue(raw)
            visual = re.sub(r"\s+", " ", (scene_text or "").strip())
            speech = sanitize_audio_dialogue(dialogue_text)
        else:
            visual = re.sub(r"\s+", " ", raw)

    if not visual:
        visual = "cinematic scene with stable composition and natural motion"

    if not speech:
        speech = "none"

    if not sounds:
        sounds = "Soft ambient background, calm and natural, voice clear and close to the microphone when speech is present."

    return f"[VISUAL]: {visual}\n\n[SPEECH]: {speech}\n\n[SOUNDS]: {sounds}"


def sanitize_audio_dialogue(text: str) -> str:
    """Sanitize dialogue for TTS while preserving natural language across scripts."""
    raw = (text or "").strip()
    if not raw:
        return "Hello from Bengaluru."

    # Drop control chars, keep letters/numbers/spacing/punctuation from any language.
    cleaned_chars = []
    for char in raw:
        category = unicodedata.category(char)
        if category.startswith("C") and char not in {"\n", "\t", "\r"}:
            continue
        cleaned_chars.append(char)

    safe = "".join(cleaned_chars)
    safe = re.sub(r"\s+", " ", safe).strip()
    safe = re.sub(r"[\"'`]{2,}", '"', safe)
    safe = safe.strip(" -|,.;")

    # Keep it reasonably bounded for stable speech generation.
    return safe[:260] if safe else "Hello from Bengaluru."


def ensure_audio_dialogue_suffix(scene_prompt: str, fallback_text: str, force_fallback_dialogue: bool = False) -> str:
    """Guarantee prompt contains Audio Dialogue line in a meaningful way."""
    base_prompt = (scene_prompt or "").strip()
    fallback = sanitize_audio_dialogue(fallback_text)

    if force_fallback_dialogue and fallback:
        visual = base_prompt.strip() if base_prompt.strip() else "cinematic talking-head shot"
        visual = re.sub(r"\s*Audio\s*Dialogue\s*:\s*.*$", "", visual, flags=re.IGNORECASE).strip()
        return f"{visual}. Audio Dialogue: {fallback}".strip()

    if "audio dialogue:" in base_prompt.lower():
        prefix, _, tail = base_prompt.partition("Audio Dialogue:") if "Audio Dialogue:" in base_prompt else (base_prompt, "", "")
        dialogue_tail = sanitize_audio_dialogue(tail if tail else fallback)
        return f"{prefix.strip()} Audio Dialogue: {dialogue_tail}".strip()

    scene_text, extracted_dialogue = parse_user_scene_and_dialogue(base_prompt)
    dialogue = sanitize_audio_dialogue(extracted_dialogue if extracted_dialogue else fallback)
    visual = scene_text.strip() if scene_text.strip() else "cinematic talking-head shot"
    return f"{visual}. Audio Dialogue: {dialogue}"


def expand_short_prompt_to_speech(dialogue: str) -> str:
    """If a dialogue prompt is very short, expand it to guide the model towards speech."""
    if len(dialogue.strip()) < 20:
        return f"A person is speaking the following words: {dialogue}"
    return dialogue


def build_manual_scene_prompt(scene_visual: str, scene_dialogue: str) -> str:
    """Build manual-mode prompt with dialogue first to avoid truncation losing speech text."""
    dialogue = sanitize_audio_dialogue(scene_dialogue)
    dialogue = expand_short_prompt_to_speech(dialogue)
    visual = re.sub(r"\s+", " ", (scene_visual or "").strip())
    visual = re.sub(r'"[^"]{3,}"', "", visual)
    visual = re.sub(r"“[^”]{3,}”", "", visual)
    visual = re.sub(r"\s+", " ", visual).strip(" .")
    if len(visual) > 260:
        visual = visual[:260].rsplit(" ", 1)[0].strip(" .")
    if not visual:
        visual = "cinematic talking-head framing with natural motion"

    # New format
    return (
        f"[VISUAL]: {visual}\n"
        f"[SPEECH]: {dialogue}\n"
        f"[SOUNDS]: Playful and upbeat tone, moderate volume, close to the microphone."
    )


def _split_script_into_dialogue_chunks(script_text: str, target_chunks: int) -> list[str]:
    """Split user script into contiguous scene-sized dialogue chunks preserving order."""
    cleaned = re.sub(r"\s+", " ", (script_text or "").strip())
    if not cleaned:
        return ["Hello from Bengaluru."] * max(1, target_chunks)

    sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", cleaned) if s.strip()]
    if not sentences:
        sentences = [cleaned]

    target_chunks = max(1, target_chunks)

    # If sentence count is lower than required chunks (e.g., one long sentence),
    # split by words to avoid repeating identical dialogue across scenes.
    if len(sentences) < target_chunks:
        words = cleaned.split()
        if not words:
            return ["Hello from Bengaluru."] * target_chunks

        chunks: list[str] = []
        total_words = len(words)
        for index in range(target_chunks):
            start = int(index * total_words / target_chunks)
            end = int((index + 1) * total_words / target_chunks)
            if start >= end:
                end = min(total_words, start + 1)

            chunk_words = words[start:end]
            if not chunk_words:
                chunk_words = [words[min(start, total_words - 1)]]

            chunk = " ".join(chunk_words).strip()
            chunks.append(sanitize_audio_dialogue(chunk))

        return chunks

    chunks: list[str] = []
    total = len(sentences)

    for index in range(target_chunks):
        start = int(index * total / target_chunks)
        end = int((index + 1) * total / target_chunks)
        if start >= end:
            end = min(total, start + 1)
        chunk = " ".join(sentences[start:end]).strip()
        if not chunk:
            chunk = sentences[min(start, total - 1)]
        chunks.append(sanitize_audio_dialogue(chunk))

    return chunks


def _ensure_scene_dialogue_from_script(scenes: list[dict], script_text: str) -> list[dict]:
    """Ensure every scene has dialogue_text by filling missing values from user script chunks."""
    if not scenes:
        return scenes

    dialogue_chunks = _split_script_into_dialogue_chunks(script_text, len(scenes))

    for index, scene in enumerate(scenes):
        if not isinstance(scene, dict):
            scenes[index] = {
                "type": "dialogue",
                "visual_prompt": str(scene),
                "dialogue_text": dialogue_chunks[index],
            }
            continue

        scene_dialogue = (scene.get("dialogue_text") or "").strip()
        if not scene_dialogue:
            scene["dialogue_text"] = dialogue_chunks[index]
            scene["type"] = "dialogue"

    return scenes


def _split_manual_scene_blocks(script_text: str, target_scenes: int) -> list[str]:
    """Split manual script into scene blocks without rewriting user text.

    Priority:
    1) Explicit scene separators (`\n\n`, `---`, `||` on separate lines).
    2) Sentence-based contiguous chunking when explicit separators are absent.
    """
    raw = (script_text or "").strip()
    if not raw:
        return ["A person talking to camera."] * max(1, target_scenes)

    target_scenes = max(1, target_scenes)

    # Normalize separators for explicit scene block mode.
    normalized = raw.replace("\r\n", "\n")
    normalized = re.sub(r"\n\|\|\n", "\n\n", normalized)
    normalized = re.sub(r"\n---+\n", "\n\n", normalized)

    explicit_blocks = [block.strip() for block in re.split(r"\n\s*\n", normalized) if block.strip()]
    if len(explicit_blocks) >= target_scenes:
        # Merge extras into the last requested scene to preserve all user text.
        if len(explicit_blocks) > target_scenes:
            head = explicit_blocks[: target_scenes - 1]
            tail = "\n\n".join(explicit_blocks[target_scenes - 1 :])
            return head + [tail]
        return explicit_blocks

    # Fallback: contiguous sentence chunking (preserve words/order, no rewriting).
    sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", raw) if s.strip()]
    if not sentences:
        sentences = [raw]

    chunks: list[str] = []
    total = len(sentences)
    for index in range(target_scenes):
        start = int(index * total / target_scenes)
        end = int((index + 1) * total / target_scenes)
        if start >= end:
            end = min(total, start + 1)
        chunk = " ".join(sentences[start:end]).strip()
        if not chunk:
            chunk = sentences[min(start, total - 1)]
        chunks.append(chunk)

    return chunks


def _extract_manual_dialogue_track(script_text: str) -> str:
    """Extract intended spoken dialogue from manual script without rewriting content."""
    raw = (script_text or "").strip()
    if not raw:
        return ""

    # 1) Prefer quoted dialogue blocks, including smart quotes.
    quoted = re.findall(r'"([^"]{3,})"', raw)
    if not quoted:
        quoted = re.findall(r"“([^”]{3,})”", raw)
    if quoted:
        merged = " ".join(segment.strip() for segment in quoted if segment.strip())
        return merged.strip(" \"'“”`")

    # 2) Fallback to narration markers (say/says/dialogue/speech) until sentence end.
    marker_match = re.search(r"(?:dialogue|speech|say|says)\s*:\s*(.+)$", raw, flags=re.IGNORECASE)
    if marker_match:
        return marker_match.group(1).strip().strip(" \"'“”`")

    return ""


def _parse_manual_script_with_ollama(script_text: str, num_scenes: int, model: str) -> list[dict]:
    """Manual mode parser: split logically into scenes while preserving exact quoted dialogue text."""
    dialogue_track = _extract_manual_dialogue_track(script_text)
    system_prompt = (
        "You are a strict video script segmenter for MANUAL MODE. "
        "Split the provided script into EXACTLY the requested number of scenes. "
        "DO NOT be creative. DO NOT invent new story details. "
        "Keep visual prompts short and derived only from source text. "
        "CRITICAL DIALOGUE RULE: If quoted dialogue is provided, dialogue_text chunks must use the EXACT original words from that quoted text. "
        "Do not paraphrase, translate, rewrite, embellish, or add words. "
        "Distribute dialogue logically across scenes in contiguous order. "
        "Return ONLY valid JSON in this schema: "
        "{\"scenes\": [{\"visual_prompt\": \"...\", \"dialogue_text\": \"...\"}]}."
    )

    user_payload = {
        "target_scenes": num_scenes,
        "script": script_text,
        "quoted_dialogue": dialogue_track,
    }

    response = ollama.chat(
        model=model,
        format="json",
        messages=[
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False)},
        ],
        options={"temperature": 0.0, "num_ctx": 4096, "num_predict": 2048},
    )

    content = response["message"]["content"]
    data = video_processor.safely_parse_json_with_control_chars(content)
    scenes = data.get("scenes", []) if isinstance(data, dict) else []
    if not isinstance(scenes, list) or not scenes:
        raise ValueError("Manual Ollama parser returned invalid scenes")

    if len(scenes) != num_scenes:
        if len(scenes) > num_scenes:
            scenes = scenes[:num_scenes]
        else:
            last_scene = scenes[-1] if scenes else {"visual_prompt": script_text, "dialogue_text": ""}
            while len(scenes) < num_scenes:
                scenes.append(dict(last_scene))

    normalized = []
    for scene in scenes:
        if not isinstance(scene, dict):
            normalized.append({"visual_prompt": str(scene), "dialogue_text": ""})
            continue
        normalized.append(
            {
                "visual_prompt": (scene.get("visual_prompt") or "").strip(),
                "dialogue_text": (scene.get("dialogue_text") or "").strip(),
            }
        )

    return normalized


def _normalize_for_dialogue_compare(text: str) -> str:
    value = (text or "").lower()
    value = re.sub(r"\s+", " ", value).strip()
    value = re.sub(r"[^\w\s]", "", value, flags=re.UNICODE)
    value = re.sub(r"\s+", " ", value).strip()
    return value


def _manual_dialogue_integrity_ok(source_dialogue: str, scene_dialogues: list[str]) -> bool:
    source_norm = _normalize_for_dialogue_compare(source_dialogue)
    if not source_norm:
        return True

    joined_norm = _normalize_for_dialogue_compare(" ".join(scene_dialogues))
    if not joined_norm:
        return False

    return joined_norm in source_norm or source_norm in joined_norm




def detect_dialogue_language(dialogue_text: str) -> str:
    """Detect if dialogue is Hindi/Hinglish or English. Returns 'hinglish' or 'english'."""
    if not dialogue_text:
        return "english"

    # Check for Devanagari script (Hindi characters)
    has_devanagari = any(0x0900 <= ord(char) <= 0x097F for char in dialogue_text)
    if has_devanagari:
        return "hinglish"

    # Hindi/Hinglish word markers
    hinglish_words = {'kya', 'hai', 'yaar', 'bhai', 'arre', 'accha', 'haan', 'nahi', 'tum',
        'mera', 'tera', 'humara', 'wo', 'ye', 'aur', 'par', 'tak', 'jo', 'ki',
        'na', 'eh', 'dekho', 'suno', 'bolo', 'karo', 'lao', 'do', 'jao',
        'aao', 'uthao', 'baithao', 'likho', 'padhao', 'dikh', 'sun', 'bol', 'kar', 'le', 'de', 'ja', 'aa'}

    lower_text = dialogue_text.lower()
    words = set(re.findall(r'\b\w+\b', lower_text))
    hinglish_count = len(words & hinglish_words)

    return "hinglish" if hinglish_count >= 2 else "english"


def get_language_aware_speech_guard(dialogue_text: str) -> str:
    """Return language-appropriate speech instructions with anti-singing protection."""
    language = detect_dialogue_language(dialogue_text)

    # Preserve user's language choice while explicitly preventing singing
    if language == "hinglish":
        return (
            "Narration in Indian English/Hinglish accent (not singing, pure speech only): "
        )
    else:
        return (
            "Narration (not singing, pure speech only): "
        )


def compress_thumbnail_for_youtube(image_path: str, max_size_mb: float = 2.0) -> str | None:
    """
    Compress image to YouTube thumbnail specs (<2MB, reasonable dimensions).
    Returns path to compressed thumbnail, or original if already small enough.
    YouTube recommends: 1280x720px (16:9 aspect ratio)
    """
    try:
        from PIL import Image
        import os

        if not os.path.exists(image_path):
            logging.warning(f"[Thumbnail] Image not found: {image_path}")
            return None

        file_size_mb = os.path.getsize(image_path) / (1024 * 1024)

        # If already under 2MB, use as-is
        if file_size_mb < max_size_mb:
            logging.info(f"[Thumbnail] Image is {file_size_mb:.2f}MB - within limits, using as-is")
            return image_path

        logging.info(f"[Thumbnail] Image is {file_size_mb:.2f}MB - compressing for YouTube...")

        # Open and resize image
        img = Image.open(image_path)
        original_size = img.size

        # Resize to YouTube recommended dimensions (1280x720)
        # Maintain aspect ratio using thumbnail
        img.thumbnail((1280, 720), Image.Resampling.LANCZOS)

        # Create compressed version
        compressed_path = image_path.replace('.png', '_thumb.jpg').replace('.jpg', '_thumb.jpg')

        # Save as JPEG with compression to ensure under 2MB
        quality = 95
        while quality > 10:
            img.save(compressed_path, 'JPEG', quality=quality, optimize=True)
            compressed_mb = os.path.getsize(compressed_path) / (1024 * 1024)

            if compressed_mb < max_size_mb:
                logging.info(
                    f"[Thumbnail] Compressed: {original_size} → {img.size} | "
                    f"{file_size_mb:.2f}MB → {compressed_mb:.2f}MB@quality{quality}"
                )
                return compressed_path

            quality -= 5

        logging.warning(f"[Thumbnail] Could not compress below 2MB even at quality 10")
        return compressed_path

    except ImportError:
        logging.warning("[Thumbnail] PIL/Pillow not installed - cannot compress images")
        return image_path
    except Exception as e:
        logging.error(f"[Thumbnail] Compression failed: {e}")
        return image_path

    """
    Expand very short prompts to prevent them from being interpreted as songs/lyrics.
    Short prompts (4-5 words) are treated as song lyrics by LTX.
    Solution: Add conversational/narrative context.
    """
    words = dialogue_text.split()
    word_count = len(words)

    # If prompt is very short (4-5 words or fewer), expand it
    if word_count <= 5:
        # Add narrative framing to make it clearly speech, not lyrics
        expanded = f"Speaking directly to the camera: {dialogue_text}"
        logging.info(f"[Prompt] Short prompt detected ({word_count} words) - expanded to prevent singing interpretation")
        logging.info(f"[Prompt] Original: {dialogue_text}")
        logging.info(f"[Prompt] Expanded: {expanded}")
        return expanded

    return dialogue_text


def get_anti_singing_negative_prompt() -> str:
    """Return a strong negative prompt to prevent singing in audio generation."""
    return (
        "singing, musical, melodic, songlike, harmony, "
        "pitched up, pitched down, musical intonation, warbling, yodeling, "
        "falsetto, vibrato, tremolo, music, tune, melody, lyrics, "
        "emotional singing, operatic, theatrical delivery, "
        "pitch variation, vocal runs, riffs, melismatic, "
        "auto-tune, processed vocals, background music, instrumental"
    )


def compose_negative_prompt(*parts: str) -> str:
    """Combine comma-separated negative prompt parts into a deduplicated single string."""
    seen: set[str] = set()
    output: list[str] = []

    for part in parts:
        if not part:
            continue
        for token in str(part).split(","):
            cleaned = re.sub(r"\s+", " ", token).strip(" .")
            if not cleaned:
                continue
            key = cleaned.lower()
            if key in seen:
                continue
            seen.add(key)
            output.append(cleaned)

    return ", ".join(output)


def normalize_ambient_seed_prompt(prompt_text: str) -> str:
    """Normalize ambient seed text to avoid keyword-soup repetition in positive prompts."""
    cleaned = re.sub(r"\s+", " ", (prompt_text or "").strip())
    if not cleaned:
        return cleaned

    # Preserve existing sentence-style prompts and only normalize keyword-style inputs.
    if cleaned.count(",") < 2:
        return cleaned

    seen: set[str] = set()
    normalized_parts: list[str] = []
    noise_tokens = {
        "http", "https", "www", "com", "watch", "shorts", "reels", "youtube",
        "tiktok", "instagram", "movie", "trailer", "channel", "subscribe",
    }
    for raw_part in cleaned.split(","):
        part = re.sub(r"\s+", " ", raw_part).strip(" .")
        if not part:
            continue
        key = part.lower()
        if key in noise_tokens:
            continue
        if key.startswith("http") or "/" in key:
            continue
        if key in seen:
            continue
        seen.add(key)
        normalized_parts.append(part)

    if not normalized_parts:
        return cleaned

    return ", ".join(normalized_parts)


def _prompt_identity(prompt_text: str) -> str:
    """Create a stable key for prompt de-duplication across minor punctuation/spacing variants."""
    normalized = re.sub(r"\s+", " ", (prompt_text or "").strip().lower())
    normalized = re.sub(r"[^a-z0-9 ]+", "", normalized)
    normalized = re.sub(r"\s+", " ", normalized).strip()
    return normalized


def build_distinct_ranked_prompts(primary_prompts: list[str], fallback_prompts: list[str] | None = None) -> list[str]:
    """Return ordered, de-duplicated prompt list; optionally backfill from fallback prompts."""
    ordered: list[str] = []
    seen: set[str] = set()

    def _consume(candidates: list[str] | None) -> None:
        for candidate in candidates or []:
            cleaned = normalize_ambient_seed_prompt(str(candidate))
            if not cleaned:
                continue
            key = _prompt_identity(cleaned)
            if not key or key in seen:
                continue
            seen.add(key)
            ordered.append(cleaned)

    _consume(primary_prompts)
    _consume(fallback_prompts)
    return ordered


def build_ambient_negative_prompt(subject_mode: str) -> str:
    """Build ambient negative prompt terms by subject mode without duplicating base anti-singing terms."""
    mode = (subject_mode or CURRENT_AMBIENT_SUBJECT_MODE).strip().lower()
    if mode not in AMBIENT_SUBJECT_MODES:
        mode = CURRENT_AMBIENT_SUBJECT_MODE

    style_terms = (
        "low contrast, dull colors, muted palette, flat lighting, muddy tones, washed out, "
        "blurry details, heavy noise, compression artifacts, unstable frame jitter"
    )

    if mode == "nature":
        subject_terms = (
            "human, person, people, man, woman, face, portrait, selfie, presenter, talking head, "
            "body, crowd, character, interview, vlog"
        )
    elif mode == "human":
        subject_terms = "crowded group, chaotic background crowd"
    else:
        subject_terms = ""

    return compose_negative_prompt(style_terms, subject_terms)


def apply_industry_cinematic_style(prompt_text: str, scene_index: int = 1) -> str:
    """Inject style directives to improve visual quality, range, and consistency."""
    cleaned = re.sub(r"\s+", " ", (prompt_text or "").strip())
    if not cleaned:
        return cleaned

    shot_presets = [
        "establishing wide shot with strong depth and foreground framing",
        "medium shot with subtle dolly-in and natural parallax",
        "close-up portrait shot with expressive micro-gestures and shallow depth of field",
        "over-the-shoulder composition with layered background depth",
        "tracking shot with smooth camera motion and stable horizon",
    ]
    grade_presets = [
        "natural skin tones, filmic highlight roll-off, high dynamic range lighting",
        "clean contrast curve, cinematic color separation, no neon oversaturation",
        "balanced exposure, rich midtones, controlled shadows, realistic texture",
    ]

    shot = shot_presets[(scene_index - 1) % len(shot_presets)]
    grade = grade_presets[(scene_index - 1) % len(grade_presets)]

    if CURRENT_QUALITY_STYLE == "viral":
        quality_suffix = (
            f"Visual direction: {shot}. {grade}. "
            "Hook-first pacing: strong visual event in first 1-2 seconds, "
            "clear motion escalation through the middle, emotionally satisfying final beat. "
            "High contrast subject separation, cinematic readability on mobile screens, "
            "artifact-free details, no flicker, no warped anatomy, no jitter."
        )
    else:
        quality_suffix = (
            f"Visual direction: {shot}. {grade}. "
            "High production value, coherent composition, realistic motion continuity, "
            "artifact-free details, no flicker, no warped anatomy, no jitter."
        )
    return f"{cleaned}. {quality_suffix}"


def apply_ambient_social_aesthetic_style(
    prompt_text: str,
    scene_index: int = 1,
    render_format: str = "shorts",
    subject_mode: str = "nature",
    look_mode: str = "hypercolor",
    variation_seed: int | None = None,
) -> str:
    """Build ambient positive prompt as a single affirmative paragraph for LTX social-first outputs."""
    cleaned = normalize_ambient_seed_prompt(prompt_text)
    if not cleaned:
        return cleaned

    camera_presets = [
        "stylized cinematic composition with smooth floating camera and gentle parallax",
        "dreamy low-angle composition with layered depth and soft motion",
        "wide scenic composition with subtle forward glide and natural environmental movement",
        "immersive landscape framing with slow reveal and soft drifting motion",
        "aerial-inspired scenic framing with graceful motion and layered depth",
    ]
    mode = (subject_mode or CURRENT_AMBIENT_SUBJECT_MODE).strip().lower()
    if mode not in AMBIENT_SUBJECT_MODES:
        mode = CURRENT_AMBIENT_SUBJECT_MODE

    look = (look_mode or CURRENT_AMBIENT_LOOK_MODE).strip().lower()
    if look not in AMBIENT_LOOK_MODES:
        look = CURRENT_AMBIENT_LOOK_MODE

    # Keep base prompt language aligned with selected look mode.
    if look == "hypercolor":
        cleaned = re.sub(r"(?i)\b(dreamy|pastel|soft\s*focus|misty|romantic\s*tones)\b", "", cleaned)
    elif look == "dreamy":
        cleaned = re.sub(r"(?i)\b(hypercolor|high\s*saturation|bold\s*vivid\s*tones|punchy\s*clean\s*contrast)\b", "", cleaned)
    else:
        cleaned = re.sub(r"(?i)\b(hypercolor|pastel|dreamy\s*glow)\b", "", cleaned)
    cleaned = re.sub(r"\s+,", ",", cleaned)
    cleaned = re.sub(r",\s*,", ", ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" ,.")

    if look == "hypercolor":
        color_presets = [
            "bright vibrant palette, high saturation, rich color separation, luminous highlights, soft bloom glow",
            "instagram reels hypercolor grade, saturated clean tones, warm-magenta and cyan accents, premium polish",
            "color-pop cinematic treatment, elevated contrast, glossy highlights, vivid atmospheric depth",
            "ultra-clean aesthetic grade, radiant blues and golds, glossy atmosphere, polished social-media finish",
        ]
        look_quality = "instagram reels hypercolor look, bold vivid tones, premium punch"
    elif look == "dreamy":
        color_presets = [
            "dreamy pastel-cinematic palette, luminous haze, gentle highlight bloom",
            "soft atmospheric grade, romantic tones, smooth pastel contrast and glow",
            "misty cinematic color blend, delicate saturation, elegant ambient depth",
            "soft-focus premium social grade with glowing skies and serene reflections",
        ]
        look_quality = "dreamy social aesthetic, soft cinematic glow, elegant atmospheric polish"
    else:
        color_presets = [
            "clean premium grade, balanced saturation, crisp detail separation",
            "modern cinematic neutral grade, polished highlights, clear texture definition",
            "refined social-media color grade, controlled contrast, premium clean finish",
            "high-clarity scenic grade with realistic but vibrant tonal balance",
        ]
        look_quality = "clean premium social look, crisp details, balanced cinematic color"
    motion_presets = [
        "flowing water, moving clouds, swaying foliage, drifting mist, sparkling light play",
        "gentle wave motion, shimmering reflections, subtle breeze, atmospheric depth changes",
        "slow scenic motion, cinematic reveal, light shimmer, fluid background movement",
    ]
    temporal_progression_presets = [
        "clear temporal progression: strong first-second hook, evolving mid-scene action, satisfying end beat",
        "time-evolving action: scene state changes every few seconds with visible cause-and-effect motion",
        "progressive motion arc: start with immediate movement, build dynamic activity, finish with a distinct visual payoff",
    ]

    if mode == "nature":
        subject_action_presets = [
            "active wildlife motion: birds flap and reposition, water ripples expand, foliage sways with gust rhythm",
            "environmental action arc: drifting elements accelerate and settle, reflections deform naturally, particles move through depth",
            "multi-layer movement: foreground elements move independently from midground and background for real parallax life",
        ]
    elif mode == "human":
        subject_action_presets = [
            "primary subject action: clear body movement, natural gesture transitions, shifting posture, expressive motion continuity",
            "human-environment interaction: subject affects surroundings with physically plausible contact and reaction",
            "continuous micro-actions: hands, clothing, hair, and facial expression evolve through the shot",
        ]
    else:
        subject_action_presets = [
            "primary subject performs visible motion while environment responds with layered secondary movement",
            "foreground, subject, and background all evolve over time with distinct motion patterns",
            "dynamic scene behavior: multiple elements animate concurrently with coherent physics and depth",
        ]

    chooser = random.Random((variation_seed or 0) + (scene_index * 1009))
    cam = chooser.choice(camera_presets)
    grade = chooser.choice(color_presets)
    motion = chooser.choice(motion_presets)
    action = chooser.choice(subject_action_presets)
    progression = chooser.choice(temporal_progression_presets)

    if mode == "nature":
        subject_focus = "environment-first scenic composition with landscape and atmosphere as the main subject"
    elif mode == "human":
        subject_focus = "human-presence composition with lifestyle framing integrated naturally into the environment"
    else:
        subject_focus = "balanced composition blending environment and the primary scene subject in an aesthetic social-media style"

    if (render_format or "").strip().lower() == "shorts":
        framing = "Vertical-first framing for shorts/reels, strong center focus, immediate visual hook in first second"
    else:
        framing = "Cinematic widescreen framing with social-friendly color pop and scroll-stopping key moments"

    aesthetic_suffix = (
        f"Aesthetic direction {cam}, {grade}, {framing}, {subject_focus}, scene motion {motion}, "
        f"subject action {action}, {progression}, "
        f"{look_quality}, cinematic glow, punchy clean contrast, polished premium finish, "
        "high-detail textures, stable temporal coherence, immersive atmospheric depth"
    )
    return f"{cleaned}. {aesthetic_suffix}"


def apply_market_topic_cinematic_style(
    prompt_text: str,
    scene_index: int = 1,
    render_format: str = "shorts",
    look_mode: str = "clean",
    variation_seed: int | None = None,
) -> str:
    """Keep market/autopump topic intent dominant while adding lightweight cinematic polish."""
    cleaned = normalize_ambient_seed_prompt(prompt_text)
    if not cleaned:
        return cleaned

    look = (look_mode or "clean").strip().lower()
    if look not in AMBIENT_LOOK_MODES:
        look = "clean"

    camera_presets = [
        "dynamic cinematic framing with coherent motion and stable subject readability",
        "high-energy composition with smooth camera travel and strong depth separation",
        "hero-shot composition with clear subject emphasis and controlled parallax",
    ]
    if look == "hypercolor":
        grade_presets = [
            "vivid social-first color grade, bold contrast, polished highlights",
            "high-saturation cinematic grade, clean edges, punchy mobile readability",
        ]
    elif look == "dreamy":
        grade_presets = [
            "soft cinematic bloom, elegant color transitions, atmospheric depth",
            "dreamy polished grade, gentle highlight glow, balanced contrast",
        ]
    else:
        grade_presets = [
            "clean premium grade, crisp detail separation, balanced contrast",
            "filmic neutral grade, controlled highlights, high clarity",
        ]

    motion_presets = [
        "clear motion progression from hook to payoff with no repetitive idle drift",
        "subject-led action continuity with visible state change over time",
        "temporal coherence with distinct beginning, middle, and ending beats",
    ]

    chooser = random.Random((variation_seed or 0) + (scene_index * 997))
    cam = chooser.choice(camera_presets)
    grade = chooser.choice(grade_presets)
    motion = chooser.choice(motion_presets)

    if (render_format or "").strip().lower() == "shorts":
        framing = "vertical-first composition, strong center subject lock, fast visual hook in first second"
    else:
        framing = "widescreen cinematic composition with clear focal hierarchy and readable action"

    suffix = (
        f"Visual direction {cam}, {grade}, {framing}, {motion}, "
        "topic-faithful imagery, avoid generic nature-only scenery unless topic explicitly asks for it, "
        "high-detail textures, stable temporal coherence, artifact-free motion"
    )
    return f"{cleaned}. {suffix}"


def _resolve_prompt_provider(context: ContextTypes.DEFAULT_TYPE | None = None) -> str:
    provider = PROMPT_PROVIDER_DEFAULT
    if context is not None:
        requested = str(context.user_data.get("prompt_provider", "")).strip().lower()
        if requested:
            provider = requested
    if provider not in PROMPT_PROVIDERS:
        provider = "ollama"
    return provider


def _generate_visual_prompt_with_provider(
    system_prompt: str,
    user_prompt: str,
    image_path: str | None,
    provider: str,
    temperature: float,
) -> str:
    selected = (provider or "ollama").strip().lower()
    if selected not in PROMPT_PROVIDERS:
        selected = "ollama"

    if selected == "gemini":
        if not GEMINI_API_KEY:
            raise RuntimeError("GEMINI_API_KEY not found in environment")
        if genai is None:
            raise RuntimeError("google-generativeai is not installed")

        genai.configure(api_key=GEMINI_API_KEY)
        model_name = GEMINI_VISION_MODEL if image_path and os.path.exists(image_path) else GEMINI_MODEL
        model = genai.GenerativeModel(model_name=model_name, system_instruction=system_prompt)

        payload = user_prompt
        if image_path and os.path.exists(image_path):
            try:
                from PIL import Image
                with Image.open(image_path) as img:
                    payload = [user_prompt, img.copy()]
            except Exception as image_error:
                logging.warning(f"[Prompt] Gemini image input unavailable, continuing text-only: {image_error}")

        response = model.generate_content(
            payload,
            generation_config=genai.GenerationConfig(temperature=temperature),
        )
        text = (getattr(response, "text", "") or "").strip()
        if not text:
            raise RuntimeError("Gemini returned empty response")
        return text

    if image_path and os.path.exists(image_path):
        response = ollama.chat(
            model=OLLAMA_VISION_MODEL,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt, "images": [image_path]},
            ],
            options={"temperature": temperature, "num_ctx": 4096, "num_predict": 512},
        )
    else:
        response = ollama.chat(
            model=OLLAMA_MODEL,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            options={"temperature": temperature, "num_ctx": 4096, "num_predict": 512},
        )

    return (response.get("message", {}).get("content", "") or "").strip()


def refine_market_prompt_ideas_with_provider(
    topic: str,
    prompt_ideas: list[str],
    provider: str,
) -> list[str]:
    """Refine ranked market prompt ideas through selected LLM for better LTX2.3-ready ambient seeds."""
    seeds = [str(item).strip() for item in (prompt_ideas or []) if str(item).strip()]
    if not seeds:
        return []

    selected = (provider or "ollama").strip().lower()
    if selected not in PROMPT_PROVIDERS:
        selected = "ollama"
    # Keep market/autopump stable by default on Ollama unless global default is explicitly Gemini.
    if selected == "gemini" and PROMPT_PROVIDER_DEFAULT == "ollama":
        logging.info("[MarketPromptLLM] Ignoring transient Gemini override; using Ollama default.")
        selected = "ollama"

    system_prompt = (
        "Rewrite ranked market prompts as concise cinematic JSON only. Keep the same count and order. "
        "Each prompt must be one affirmative visual sentence. Do not add URLs, hashtags, platform words, or markdown."
    )

    formatted = "\n".join([f"{idx}. {seed}" for idx, seed in enumerate(seeds, start=1)])
    user_prompt = (
        f"Topic: {topic}\n"
        f"Rewrite these ranked prompt ideas for LTX2.3 ambient video seeds:\n{formatted}\n"
        "Return JSON only."
    )

    def _parse_rewritten_prompts(raw_text: str) -> list[str]:
        start = raw_text.find("{")
        end = raw_text.rfind("}")
        payload_text = raw_text[start:end + 1] if start != -1 and end != -1 and end > start else raw_text
        payload = json.loads(payload_text)
        rewritten_local = payload.get("prompts", []) if isinstance(payload, dict) else []
        rewritten_local = [normalize_ambient_seed_prompt(str(item)) for item in rewritten_local if str(item).strip()]
        if len(rewritten_local) != len(seeds):
            raise ValueError(f"Provider returned {len(rewritten_local)} prompts, expected {len(seeds)}")
        return rewritten_local

    try:
        raw = _generate_visual_prompt_with_provider(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            image_path=None,
            provider=selected,
            temperature=0.4,
        )
        return _parse_rewritten_prompts(raw)
    except Exception as error:
        error_text = str(error).lower()
        if selected == "gemini":
            if "429" in error_text or "quota" in error_text or "rate" in error_text:
                logging.warning(f"[MarketPromptLLM] Gemini quota/rate limited: {error}. Falling back to Ollama rewrite.")
            else:
                logging.warning(f"[MarketPromptLLM] Gemini refinement failed: {error}. Falling back to Ollama rewrite.")
            try:
                raw_fallback = _generate_visual_prompt_with_provider(
                    system_prompt=system_prompt,
                    user_prompt=user_prompt,
                    image_path=None,
                    provider="ollama",
                    temperature=0.4,
                )
                rewritten_fallback = _parse_rewritten_prompts(raw_fallback)
                logging.info("[MarketPromptLLM] Ollama fallback rewrite succeeded.")
                return rewritten_fallback
            except Exception as fallback_error:
                logging.warning(f"[MarketPromptLLM] Ollama fallback failed: {fallback_error}. Using original seeds.")
                return [normalize_ambient_seed_prompt(seed) for seed in seeds]

        logging.warning(f"[MarketPromptLLM] Refinement failed ({selected}): {error}. Using original seeds.")
        return [normalize_ambient_seed_prompt(seed) for seed in seeds]


async def build_dynamic_prompt(
    caption: str,
    status_msg,
    image_path: str | None = None,
    prompt_provider: str | None = None,
) -> str:
    provider = (prompt_provider or PROMPT_PROVIDER_DEFAULT).strip().lower()
    if provider not in PROMPT_PROVIDERS:
        provider = "ollama"
    await status_msg.edit_text(f"🧠 Expanding prompt with {provider.title()}...")
    scene_seed, user_dialogue_raw = parse_user_scene_and_dialogue(caption)
    sanitized_caption = sanitize_prompt(scene_seed)
    spoken_text = sanitize_audio_dialogue(user_dialogue_raw)
    if len(spoken_text) < 4:
        spoken_text = sanitize_audio_dialogue(scene_seed)

    # Expand short prompts to prevent singing interpretation
    spoken_text = expand_short_prompt_to_speech(spoken_text)

    logging.info(f"[Prompt] User caption (raw): {caption}")
    logging.info(f"[Prompt] Scene seed parsed: {scene_seed}")
    logging.info(f"[Prompt] Dialogue parsed (raw): {user_dialogue_raw}")
    logging.info(f"[Prompt] User caption (sanitized): {sanitized_caption}")
    logging.info(f"[Prompt] Dialogue extracted/locked: {spoken_text}")

    system_prompt = (
        "Write one concise visual prompt for ComfyUI LTX2.3. Preserve identity and natural talking-head motion. "
        "Keep it visual only. Do not mention voice, accent, language, or markdown."
    )

    try:
        user_prompt = f"Scene: {sanitized_caption}. Dialogue: {spoken_text}. Visual prompt only."

        if provider == "gemini":
            logging.info(f"[Prompt] Using Gemini provider (image={bool(image_path and os.path.exists(image_path))})")
        else:
            logging.info(f"[Prompt] Using Ollama provider (image={bool(image_path and os.path.exists(image_path))})")

        temperature = 0.4 if image_path and os.path.exists(image_path) else 0.5
        generated_prompt = _generate_visual_prompt_with_provider(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            image_path=image_path,
            provider=provider,
            temperature=temperature,
        )
        logging.info(f"[Prompt] {provider.title()} expanded prompt (raw): {generated_prompt}")
        scene_only = generated_prompt.split("Audio Dialogue:", 1)[0].strip()
        scene_only = re.sub(r"\s+", " ", scene_only).strip()
        if not scene_only:
            scene_only = "cinematic video, natural talking to camera, expressive but realistic motion"

        speech_guard = get_language_aware_speech_guard(spoken_text)
        # New structure: Visual FIRST, then narration separately
        final_prompt = f"{scene_only}. {speech_guard}{spoken_text}"
        if CURRENT_QUALITY_STYLE in {"industry", "viral"}:
            final_prompt = apply_industry_cinematic_style(final_prompt, scene_index=1)
        logging.info(f"[Prompt] Final prompt to ComfyUI: {final_prompt}")
        return final_prompt
    except Exception as error:
        logging.error(f"{provider.title()} prompt generation failed: {error}")
        if provider == "gemini":
            try:
                generated_prompt = _generate_visual_prompt_with_provider(
                    system_prompt=system_prompt,
                    user_prompt=user_prompt,
                    image_path=image_path,
                    provider="ollama",
                    temperature=0.5,
                )
                scene_only = generated_prompt.split("Audio Dialogue:", 1)[0].strip()
                scene_only = re.sub(r"\s+", " ", scene_only).strip()
                if not scene_only:
                    scene_only = "cinematic video, natural talking to camera, expressive but realistic motion"
                speech_guard = get_language_aware_speech_guard(spoken_text)
                final_prompt = f"{scene_only}. {speech_guard}{spoken_text}"
                if CURRENT_QUALITY_STYLE in {"industry", "viral"}:
                    final_prompt = apply_industry_cinematic_style(final_prompt, scene_index=1)
                logging.info("[Prompt] Gemini failed; Ollama fallback succeeded")
                return final_prompt
            except Exception as ollama_fallback_error:
                logging.error(f"Gemini->Ollama fallback failed: {ollama_fallback_error}")

        await status_msg.edit_text("⚠️ Prompt provider unavailable, using fallback prompt.")
        speech_guard = get_language_aware_speech_guard(spoken_text)
        return (
            f"cinematic video, natural talking to camera, expressive but realistic motion. "
            f"{speech_guard}{spoken_text}"
        )


async def build_hybrid_prompt(
    caption: str,
    status_msg,
    image_path: str | None = None,
    prompt_provider: str | None = None,
) -> str:
    """Hybrid mode: provider generates scene from image+intent, dialogue stays user-locked."""
    provider = (prompt_provider or PROMPT_PROVIDER_DEFAULT).strip().lower()
    if provider not in PROMPT_PROVIDERS:
        provider = "ollama"
    await status_msg.edit_text(f"🧠 Hybrid mode: generating scene with {provider.title()}, locking your dialogue...")

    scene_seed, user_dialogue_raw = parse_user_scene_and_dialogue(caption)
    sanitized_scene_seed = sanitize_prompt(scene_seed)
    locked_dialogue = sanitize_audio_dialogue(user_dialogue_raw)
    if len(locked_dialogue) < 4:
        locked_dialogue = sanitize_audio_dialogue(scene_seed)

    # Expand short prompts to prevent singing interpretation
    locked_dialogue = expand_short_prompt_to_speech(locked_dialogue)

    logging.info(f"[Prompt] Hybrid scene seed: {scene_seed}")
    logging.info(f"[Prompt] Hybrid dialogue locked: {locked_dialogue}")

    system_prompt = (
        "Write one concise visual prompt for ComfyUI LTX2.3. Preserve exact identity and keep it visual only. "
        "Do not mention voice, accent, language, or markdown."
    )

    user_prompt = f"Scene: {sanitized_scene_seed}. Visual prompt only."

    try:
        generated_scene = _generate_visual_prompt_with_provider(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            image_path=image_path,
            provider=provider,
            temperature=0.4 if image_path and os.path.exists(image_path) else 0.5,
        )
        generated_scene = generated_scene.split("Audio Dialogue:", 1)[0].strip()
        generated_scene = re.sub(r"\s+", " ", generated_scene).strip()
        if not generated_scene:
            generated_scene = "cinematic video, natural talking to camera, expressive but realistic motion"

        speech_guard = get_language_aware_speech_guard(locked_dialogue)
        # Visual FIRST, then narration
        final_prompt = f"{generated_scene}. {speech_guard}{locked_dialogue}"
        if CURRENT_QUALITY_STYLE in {"industry", "viral"}:
            final_prompt = apply_industry_cinematic_style(final_prompt, scene_index=1)
        logging.info(f"[Prompt] Hybrid final prompt to ComfyUI: {final_prompt}")
        return final_prompt
    except Exception as error:
        logging.error(f"Hybrid prompt generation failed ({provider}): {error}")
        await status_msg.edit_text("⚠️ Hybrid generation fallback: using direct scene text + locked dialogue.")
        speech_guard = get_language_aware_speech_guard(locked_dialogue)
        return (
            f"{sanitized_scene_seed}. "
            f"{speech_guard}{locked_dialogue}"
        )


def reset_wizard_state(context: ContextTypes.DEFAULT_TYPE) -> None:
    context.user_data["wizard_active"] = False
    context.user_data.pop("wizard_step", None)
    context.user_data.pop("wizard_data", None)


def reset_batch_state(context: ContextTypes.DEFAULT_TYPE) -> None:
    """Clear transient batch generation state to avoid cross-run leakage."""
    context.user_data["batch_active"] = False
    context.user_data.pop("batch_state", None)
    context.user_data.pop("batch_data", None)


def reset_market_state(context: ContextTypes.DEFAULT_TYPE) -> None:
    """Clear cached /market analysis output used by /marketvideo."""
    context.user_data.pop("last_market", None)
    context.user_data.pop("last_market_query", None)
    context.user_data.pop("last_market_prompt_ideas", None)
    context.user_data.pop("last_market_keywords", None)
    context.user_data.pop("last_market_summary", None)


def get_workflow_path(context: ContextTypes.DEFAULT_TYPE) -> tuple[str, str]:
    workflow_filename = context.user_data.get("workflow_file", I2V_WORKFLOW_FILE)
    workflow_path = os.path.join(WORKFLOW_API_PATH, workflow_filename)
    return workflow_filename, workflow_path


def _find_first_node_id_by_class(workflow: dict, class_type: str) -> str | None:
    if not isinstance(workflow, dict):
        return None

    for node_id, node in workflow.items():
        if isinstance(node, dict) and node.get("class_type") == class_type:
            return str(node_id)
    return None


def _set_workflow_image_input(workflow: dict, image_name: str | None) -> None:
    """Set image input on the first LoadImage node when available."""
    if not image_name:
        return

    node_id = _find_first_node_id_by_class(workflow, "LoadImage")
    if not node_id:
        return

    node = workflow.get(node_id)
    if not isinstance(node, dict):
        return

    inputs = node.setdefault("inputs", {})
    inputs["image"] = image_name
    logging.info(f"[ComfyUI] Image node {node_id} set to: {image_name}")


def _set_workflow_primary_prompt(workflow: dict, prompt_text: str) -> None:
    """Set primary prompt on the canonical node if present, else first Prompt multiline node."""
    if "267:266" in workflow and isinstance(workflow["267:266"], dict):
        workflow["267:266"].setdefault("inputs", {})["value"] = prompt_text
        return

    for node_id, node in workflow.items():
        if not isinstance(node, dict):
            continue
        if node.get("class_type") != "PrimitiveStringMultiline":
            continue
        title = str(node.get("_meta", {}).get("title", "")).strip().lower()
        if title == "prompt":
            node.setdefault("inputs", {})["value"] = prompt_text
            logging.info(f"[ComfyUI] Prompt node {node_id} set from PrimitiveStringMultiline title=Prompt")
            return

    node_id = _find_first_node_id_by_class(workflow, "PrimitiveStringMultiline")
    if node_id and isinstance(workflow.get(node_id), dict):
        workflow[node_id].setdefault("inputs", {})["value"] = prompt_text
        logging.info(f"[ComfyUI] Prompt node {node_id} set from first PrimitiveStringMultiline")



def extract_last_frame_to_input(video_path: str, output_image_path: str) -> bool:
    try:
        probe = subprocess.run(
            [
                "ffprobe",
                "-v",
                "error",
                "-select_streams",
                "v:0",
                "-show_entries",
                "stream=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                video_path,
            ],
            capture_output=True,
            text=True,
            check=True,
        )

        duration_text = (probe.stdout or "").strip()
        duration = float(duration_text) if duration_text else 0.0
        if duration <= 0:
            return False

        seek_time = max(0.0, duration - 0.2)
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-ss",
                f"{seek_time}",
                "-i",
                video_path,
                "-frames:v",
                "1",
                output_image_path,
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        return os.path.exists(output_image_path)
    except Exception:
        return False


def _apply_scene_duration_to_workflow(workflow: dict, scene_duration_seconds: int) -> None:
    """Set workflow frame length to keep each generated scene close to target seconds."""
    if not isinstance(workflow, dict):
        return

    target_seconds = max(1, int(scene_duration_seconds))
    fps = 24

    # Preferred known fps node for current LTX workflow.
    if "267:260" in workflow:
        try:
            fps_candidate = workflow["267:260"].get("inputs", {}).get("value")
            if isinstance(fps_candidate, (int, float)) and fps_candidate > 0:
                fps = int(round(fps_candidate))
        except Exception:
            pass

    # Generic fallback: discover frame-rate primitive by title.
    if fps <= 0:
        for _, node in workflow.items():
            if not isinstance(node, dict):
                continue
            if node.get("class_type") != "PrimitiveInt":
                continue
            title = str(node.get("_meta", {}).get("title", "")).lower()
            if "frame rate" in title or title == "fps":
                value = node.get("inputs", {}).get("value")
                if isinstance(value, (int, float)) and value > 0:
                    fps = int(round(value))
                    break

    frames = max(1, int(round(fps * target_seconds)))

    # Preferred known duration node for current LTX workflow.
    if "267:225" in workflow and isinstance(workflow["267:225"], dict):
        workflow["267:225"].setdefault("inputs", {})["value"] = target_seconds

    # Generic mapping by node title:
    # - duration/seconds nodes expect seconds
    # - frame/length nodes expect frame count
    for _, node in workflow.items():
        if not isinstance(node, dict):
            continue
        if node.get("class_type") != "PrimitiveInt":
            continue
        title = str(node.get("_meta", {}).get("title", "")).lower()
        if "duration" in title or "second" in title:
            node.setdefault("inputs", {})["value"] = target_seconds
        elif title in {"length", "frames", "frame count", "frames number"}:
            node.setdefault("inputs", {})["value"] = frames


def _apply_render_format_to_workflow(workflow: dict, render_format: str) -> str:
    """Apply width/height for Shorts or landscape renders."""
    if not isinstance(workflow, dict):
        return "landscape"

    normalized = (render_format or "landscape").strip().lower()
    if normalized not in RENDER_FORMATS:
        normalized = "landscape"

    format_config = RENDER_FORMATS[normalized]
    width_value = format_config["width"]
    height_value = format_config["height"]

    for node in workflow.values():
        if not isinstance(node, dict):
            continue
        if node.get("class_type") != "PrimitiveInt":
            continue
        title = str(node.get("_meta", {}).get("title", "")).lower()
        inputs = node.setdefault("inputs", {})
        if title == "width":
            inputs["value"] = width_value
        elif title == "height":
            inputs["value"] = height_value

    if "267:257" in workflow and isinstance(workflow["267:257"], dict):
        workflow["267:257"].setdefault("inputs", {})["value"] = width_value
    if "267:258" in workflow and isinstance(workflow["267:258"], dict):
        workflow["267:258"].setdefault("inputs", {})["value"] = height_value

    return normalized


def _randomize_workflow_noise_seeds(workflow: dict) -> None:
    """Randomize RandomNoise seeds each render to reduce repeated visual patterns across runs."""
    if not isinstance(workflow, dict):
        return

    for node in workflow.values():
        if not isinstance(node, dict):
            continue
        if node.get("class_type") != "RandomNoise":
            continue
        node.setdefault("inputs", {})["noise_seed"] = random.randint(1, 2_147_483_647)


async def queue_and_wait_video(
    prompt_text: str,
    image_name: str,
    workflow_path: str,
    status_msg,
    progress_label: str,
    scene_duration_seconds: int = 18,
    render_format: str = "landscape",
    extra_negative_prompt: str = "",
    include_anti_singing_negative: bool = True,
    use_structured_prompt: bool = True,
    force_text_to_video: bool = False,
) -> str | None:
    try:
        final_prompt = ensure_comfy_structured_prompt(prompt_text) if use_structured_prompt else re.sub(r"\s+", " ", (prompt_text or "").strip())

        with open(workflow_path, "r", encoding="utf-8") as workflow_file:
            workflow = json.load(workflow_file)

        _randomize_workflow_noise_seeds(workflow)
        _apply_scene_duration_to_workflow(workflow, scene_duration_seconds)
        render_format = _apply_render_format_to_workflow(workflow, render_format)

        _set_workflow_image_input(workflow, image_name)
        _set_workflow_primary_prompt(workflow, final_prompt)

        if force_text_to_video:
            for _, node in workflow.items():
                if not isinstance(node, dict):
                    continue
                if node.get("class_type") != "PrimitiveBoolean":
                    continue
                title = str(node.get("_meta", {}).get("title", "")).strip().lower()
                if "text to video" in title or "switch to text to video" in title:
                    node.setdefault("inputs", {})["value"] = True

        # Compose negatives per flow. Ambient flow can disable anti-singing terms.
        if "267:247" in workflow and "inputs" in workflow["267:247"]:
            anti_singing_negative = get_anti_singing_negative_prompt() if include_anti_singing_negative else ""
            negative_prompt = compose_negative_prompt(anti_singing_negative, extra_negative_prompt)
            workflow["267:247"]["inputs"]["text"] = negative_prompt
            logging.info(f"[ComfyUI] Negative prompt (node 267:247): {negative_prompt}")

        if "267:240" in workflow and "inputs" in workflow["267:240"]:
            workflow["267:240"]["inputs"]["text"] = final_prompt
            logging.info(f"[ComfyUI] Positive prompt (node 267:240): {final_prompt}")

        if "267:274" in workflow and "inputs" in workflow["267:274"]:
            workflow["267:274"]["inputs"]["sampling_mode"] = "off"
            logging.info("[ComfyUI] TextGenerateLTX2Prompt sampling_mode=off (DISABLED rewriting)")

        response = requests.post(f"{COMFY_URL}/prompt", data=json.dumps({"prompt": workflow}), timeout=30)
        response.raise_for_status()
        payload = response.json()
        prompt_id = payload.get("prompt_id")
        if not prompt_id:
            return None

        ACTIVE_PROMPT_IDS.add(prompt_id)
        history_url = f"{COMFY_URL}/history/{prompt_id}"
        format_label = RENDER_FORMATS.get(render_format, RENDER_FORMATS["landscape"])["label"]
        await status_msg.edit_text(f"{progress_label}\n🚀 Scene queued: {prompt_id[:8]} | {format_label}")

        for _ in range(160):
            await asyncio.sleep(10)
            history_payload = requests.get(history_url, timeout=15).json()
            if prompt_id not in history_payload:
                continue

            outputs = history_payload[prompt_id].get("outputs", {})
            video_filename = None
            for _, output_data in outputs.items():
                key = "gifs" if "gifs" in output_data else "images" if "images" in output_data else None
                if key and output_data[key]:
                    video_filename = output_data[key][0].get("filename")
                    break

            if not video_filename:
                continue

            comfy_video_path = os.path.join(COMFY_OUTPUT_PATH, video_filename)
            if not os.path.exists(comfy_video_path):
                continue

            local_copy_path = copy_generated_video_to_local_output(comfy_video_path, prefix=prompt_id[:8])
            ACTIVE_PROMPT_IDS.discard(prompt_id)
            return local_copy_path

        ACTIVE_PROMPT_IDS.discard(prompt_id)
        return None
    except Exception as error:
        logging.error(f"[Wizard] Scene render failed: {error}", exc_info=True)
        return None


async def run_story_generation(update: Update, context: ContextTypes.DEFAULT_TYPE, status_msg):
    wizard_data = context.user_data.get("wizard_data", {})
    prompt_text = wizard_data.get("prompt", "").strip()
    mode = wizard_data.get("mode", "auto")
    manual_strict = bool(context.user_data.get("manual_strict", False))
    duration = int(wizard_data.get("duration", 18))
    quality = str(wizard_data.get("quality", "no")).lower().strip()
    upscale_resolution = UPSCALE_PRESETS.get(quality, None)
    base_image_name = wizard_data.get("image_name")
    pipeline_id = wizard_data.get("pipeline_id") or f"pl_{update.effective_user.id}_{int(time.time())}"
    wizard_data["pipeline_id"] = pipeline_id
    pipeline_dir = os.path.join(video_processor.APP_OUTPUT_DIR, "pipelines", pipeline_id)
    os.makedirs(pipeline_dir, exist_ok=True)

    workflow_filename, workflow_path = get_workflow_path(context)
    if not os.path.exists(workflow_path):
        await status_msg.edit_text(f"❌ Workflow not found: {workflow_filename}")
        return

    if not base_image_name:
        await status_msg.edit_text("❌ Missing image. Please restart with /begin")
        return

    render_format = context.user_data.get("render_format", CURRENT_RENDER_FORMAT)
    if render_format not in RENDER_FORMATS:
        render_format = CURRENT_RENDER_FORMAT

    target_scene_seconds = RENDER_FORMATS[render_format]["target_scene_seconds"]
    num_scenes = max(1, math.ceil(duration / target_scene_seconds))
    if mode == "manual":
        await status_msg.edit_text(f"🧩 Manual mode: using Ollama for strict scene split ({num_scenes} scene(s), no creativity)...")
        source_dialogue_track = _extract_manual_dialogue_track(prompt_text)
        if not source_dialogue_track:
            source_dialogue_track = prompt_text
        canonical_dialogue_chunks = _split_script_into_dialogue_chunks(source_dialogue_track, num_scenes)

        try:
            parsed_manual_scenes = _parse_manual_script_with_ollama(prompt_text, num_scenes, OLLAMA_MODEL)
            scenes = [
                {
                    "type": "manual",
                    "manual_text": (item.get("visual_prompt") or "").strip() or prompt_text,
                    "manual_dialogue": canonical_dialogue_chunks[index],
                }
                for index, item in enumerate(parsed_manual_scenes)
            ]

            generated_dialogues = [(scene.get("manual_dialogue") or "").strip() for scene in scenes]
            integrity_ok = _manual_dialogue_integrity_ok(source_dialogue_track, generated_dialogues)
            if not integrity_ok:
                if manual_strict:
                    await status_msg.edit_text(
                        "❌ Manual strict mode: Ollama altered dialogue. Please retry with clearer quoted dialogue."
                    )
                    return

                logging.warning("[ManualGuard] Dialogue mismatch detected. Applying deterministic exact-chunk fallback.")
                for idx, scene in enumerate(scenes):
                    scene["manual_dialogue"] = canonical_dialogue_chunks[idx]
        except Exception as manual_error:
            logging.warning(f"[ManualOllama] Strict split failed, using deterministic fallback: {manual_error}")
            manual_blocks = _split_manual_scene_blocks(prompt_text, num_scenes)
            manual_dialogue_chunks = _split_script_into_dialogue_chunks(source_dialogue_track, len(manual_blocks))

            scenes = [
                {
                    "type": "manual",
                    "manual_text": block,
                    "manual_dialogue": manual_dialogue_chunks[index],
                }
                for index, block in enumerate(manual_blocks)
            ]

        # Ensure every scene has dialogue in manual mode.
        if any(not (scene.get("manual_dialogue") or "").strip() for scene in scenes):
            refill = _split_script_into_dialogue_chunks(
                source_dialogue_track,
                len(scenes),
            )
            for index, scene in enumerate(scenes):
                if not (scene.get("manual_dialogue") or "").strip():
                    scene["manual_dialogue"] = refill[index]

        for idx, scene in enumerate(scenes, start=1):
            preview = (scene.get("manual_text") or "")[:140]
            logging.info(f"[ManualScene] scene={idx} text='{preview}'")
            dialogue_preview = (scene.get("manual_dialogue") or "")[:120]
            logging.info(f"[ManualDialogue] scene={idx} dialogue='{dialogue_preview}'")
    else:
        await status_msg.edit_text(f"🧠 Parsing script into {num_scenes} scene(s)...")

        try:
            parsed = video_processor.parse_detailed_script_with_ollama(
                detailed_script=prompt_text,
                model=OLLAMA_MODEL,
                num_scenes=num_scenes,
                force_dialogue=False,
            )
        except Exception as error:
            await status_msg.edit_text(f"❌ Failed to parse story: {error}")
            return

        scenes = parsed.get("scenes", []) if isinstance(parsed, dict) else []
        if not scenes:
            await status_msg.edit_text("❌ No scenes were generated from your script.")
            return

        scenes = _ensure_scene_dialogue_from_script(scenes, prompt_text)
        for idx, scene in enumerate(scenes, start=1):
            preview = (scene.get("dialogue_text") or "")[:120]
            logging.info(f"[SceneDialogue] scene={idx} dialogue='{preview}'")

    generated_videos = []
    current_image_name = base_image_name
    prompt_provider = _resolve_prompt_provider(context)

    for index, scene in enumerate(scenes, start=1):
        progress_label = f"🎬 Scene {index}/{len(scenes)} | Mode: {mode}"
        current_image_path = os.path.join(COMFY_INPUT_PATH, current_image_name)

        if mode == "manual":
            scene_prompt = (scene.get("manual_text") or "").strip()
            if not scene_prompt:
                scene_prompt = prompt_text
            manual_dialogue = (scene.get("manual_dialogue") or "").strip()
            scene_prompt = build_manual_scene_prompt(scene_prompt, manual_dialogue or scene_prompt)
        elif mode == "hybrid":
            scene_visual = (scene.get("visual_prompt") or scene.get("description") or prompt_text).strip()
            scene_dialogue = (scene.get("dialogue_text") or "").strip()
            scene_seed_text = f"{scene_visual} Dialogue: {scene_dialogue}" if scene_dialogue else scene_visual
            scene_prompt = await build_hybrid_prompt(
                scene_seed_text,
                status_msg,
                image_path=current_image_path,
                prompt_provider=prompt_provider,
            )
            scene_prompt = ensure_audio_dialogue_suffix(scene_prompt, scene_dialogue or scene_seed_text)
        else:
            scene_visual = (scene.get("visual_prompt") or scene.get("description") or prompt_text).strip()
            scene_dialogue = (scene.get("dialogue_text") or "").strip()
            scene_seed_text = f"{scene_visual} Dialogue: {scene_dialogue}" if scene_dialogue else scene_visual
            scene_prompt = await build_dynamic_prompt(
                scene_seed_text,
                status_msg,
                image_path=current_image_path,
                prompt_provider=prompt_provider,
            )
            scene_prompt = ensure_audio_dialogue_suffix(scene_prompt, scene_dialogue or scene_seed_text)

        if CURRENT_QUALITY_STYLE in {"industry", "viral"}:
            scene_prompt = apply_industry_cinematic_style(scene_prompt, scene_index=index)

        logging.info(f"[ScenePrompt] scene={index} prompt_preview='{scene_prompt[:180]}'")

        render_format = context.user_data.get("render_format", CURRENT_RENDER_FORMAT)
        if render_format not in RENDER_FORMATS:
            render_format = CURRENT_RENDER_FORMAT

        video_path = await queue_and_wait_video(
            prompt_text=scene_prompt,
            image_name=current_image_name,
            workflow_path=workflow_path,
            status_msg=status_msg,
            progress_label=progress_label,
            scene_duration_seconds=target_scene_seconds,
            render_format=render_format,
        )

        if not video_path or not os.path.exists(video_path):
            await status_msg.edit_text(f"❌ Scene {index} failed. Stopping story generation.")
            return

        scene_clip_name = f"{pipeline_id}_scene_{index:03d}.mp4"
        scene_clip_path = os.path.join(pipeline_dir, scene_clip_name)
        try:
            shutil.copy2(video_path, scene_clip_path)
        except Exception as copy_error:
            logging.error(f"[Pipeline] Failed to archive scene clip | pipeline_id={pipeline_id} | scene={index} | {copy_error}")
            await status_msg.edit_text(f"❌ Failed to save scene {index} clip for stitching.")
            return

        logging.info(
            f"[Pipeline] Scene archived | pipeline_id={pipeline_id} | scene={index} | src={video_path} | dst={scene_clip_path}"
        )
        generated_videos.append(scene_clip_path)

        if index < len(scenes):
            next_image_name = f"scene_{update.effective_user.id}_{int(time.time())}_{index}.png"
            next_image_path = os.path.join(COMFY_INPUT_PATH, next_image_name)
            frame_ok = extract_last_frame_to_input(video_path, next_image_path)
            if frame_ok:
                current_image_name = next_image_name

    quality_label = "No Upscale" if upscale_resolution is None else ("2K" if upscale_resolution == 1440 else "4K")
    await status_msg.edit_text(f"🧩 Stitching scene videos... ({quality_label})")
    final_output = os.path.join(pipeline_dir, f"{pipeline_id}_final.mp4")
    stitched = video_processor.stitch_videos(generated_videos, final_output, upscale_resolution=upscale_resolution)
    if not stitched or not os.path.exists(stitched):
        await status_msg.edit_text("❌ Stitching failed.")
        return

    await status_msg.edit_text("✅ Final video ready. Uploading...")
    with open(stitched, "rb") as video_file:
        await update.message.reply_video(
            video=video_file,
            caption=f"Done! Your long-form video is ready. Quality: {quality_label}\nPipeline ID: {pipeline_id}"
        )

    try:
        await status_msg.delete()
    except Exception:
        pass

    # Ask user if they want to upload to YouTube
    context.user_data["integrated_upload_active"] = True
    context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_CONFIRM
    context.user_data["integrated_upload_data"] = {
        "video_path": stitched,
        "prompt": prompt_text,
        "image_path": current_image_path,  # Store reference image as thumbnail
    }

    keyboard = [
        [
            InlineKeyboardButton("Yes, Upload to YouTube", callback_data="integrated_youtube_yes"),
            InlineKeyboardButton("No, Thanks", callback_data="integrated_youtube_no"),
        ]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await update.message.reply_text(
        "📤 Would you like to upload this video to YouTube?",
        reply_markup=reply_markup
    )


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    current_render_format = context.user_data.get("render_format", CURRENT_RENDER_FORMAT)
    if current_render_format not in RENDER_FORMATS:
        current_render_format = CURRENT_RENDER_FORMAT

    keyboard = [
        [InlineKeyboardButton("✨ Create Story (Original)", callback_data="workflow_original")],
        [InlineKeyboardButton("🎬 Generate Ambient Batch", callback_data="workflow_batch")],
        [InlineKeyboardButton("📱 Shorts Mode", callback_data="format_shorts")],
        [InlineKeyboardButton("🎞️ Landscape Mode", callback_data="format_landscape")],
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await update.message.reply_text(
        "👋 Welcome to Firelight LTX Bot!\n\n"
        f"Current format: *{RENDER_FORMATS[current_render_format]['label']}*\n\n"
        "Choose your generation mode:",
        reply_markup=reply_markup,
        parse_mode="Markdown"
    )


async def handle_workflow_choice(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle the workflow selection from the /start buttons."""
    query = update.callback_query
    await query.answer()
    
    choice = query.data.replace("workflow_", "")
    
    if choice == "original":
        await query.edit_message_text(text="✨ Starting Original Story mode...")
        await begin_command(update, context)
    elif choice == "batch":
        await query.edit_message_text(text="🎬 Starting Ambient Batch mode...")
        await batch_start_handler(update, context)


async def set_render_format(update: Update, context: ContextTypes.DEFAULT_TYPE, requested_format: str):
    requested_format = (requested_format or "").strip().lower()
    if requested_format not in RENDER_FORMATS:
        await update.effective_message.reply_text(
            "Usage: /format [shorts|landscape]\n"
            "Examples:\n"
            "  /format shorts\n"
            "  /format landscape"
        )
        return

    context.user_data["render_format"] = requested_format
    await update.effective_message.reply_text(
        f"✅ Render format set to *{RENDER_FORMATS[requested_format]['label']}*",
        parse_mode="Markdown"
    )


async def format_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        current_render_format = context.user_data.get("render_format", CURRENT_RENDER_FORMAT)
        if current_render_format not in RENDER_FORMATS:
            current_render_format = CURRENT_RENDER_FORMAT
        await update.message.reply_text(
            f"Current render format: *{RENDER_FORMATS[current_render_format]['label']}*\n\n"
            "Use /format shorts for vertical 9:16 videos.\n"
            "Use /format landscape for standard 16:9 videos.",
            parse_mode="Markdown"
        )
        return

    await set_render_format(update, context, context.args[0])


async def format_shorts_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await set_render_format(update, context, "shorts")


async def format_landscape_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await set_render_format(update, context, "landscape")


async def begin_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    pipeline_id = f"pl_{update.effective_user.id}_{int(time.time())}"
    context.user_data["wizard_active"] = True
    context.user_data["wizard_step"] = WIZARD_STEPS["workflow"]
    context.user_data["wizard_data"] = {"pipeline_id": pipeline_id}
    context.user_data["render_format"] = context.user_data.get("render_format", CURRENT_RENDER_FORMAT)

    try:
        files = sorted([name for name in os.listdir(WORKFLOW_API_PATH) if name.endswith(".json")])
        if not files:
            await update.message.reply_text("❌ No workflows found in workflow_api.")
            reset_wizard_state(context)
            return

        keyboard = [[InlineKeyboardButton(os.path.splitext(name)[0], callback_data=f"wizard_workflow_{name}")] for name in files]
        reply_markup = InlineKeyboardMarkup(keyboard)
        await update.message.reply_text(
            "🎬 Wizard started.\n"
            f"Pipeline ID: `{pipeline_id}`\n"
            "Step 1: Please select a workflow.",
            reply_markup=reply_markup,
            parse_mode="Markdown",
        )
    except Exception as error:
        await update.message.reply_text(f"❌ Error starting wizard: {error}")
        reset_wizard_state(context)


async def cancel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    reset_wizard_state(context)
    context.user_data.pop("upload_active", None)
    context.user_data.pop("upload_data", None)
    context.user_data.pop("upload_state", None)
    await update.message.reply_text("🛑 Wizard canceled. Use /begin to start again.")


async def batch_start_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Start the ambient batch generation wizard."""
    # Initialize batch state
    context.user_data["batch_active"] = True
    context.user_data["batch_state"] = BATCH_AWAITING_CATEGORY
    context.user_data["batch_data"] = {}
    
    # Show category selection
    keyboard = []
    for category_name, category_info in CINEMATIC_CATEGORIES.items():
        button = InlineKeyboardButton(
            f"{category_info['icon']} {category_name}",
            callback_data=f"batch_category_{category_name.lower()}"
        )
        keyboard.append([button])
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    await update.effective_chat.send_message(
        "🎬 **Ambient Batch Generation**\n\n"
        "Select a cinematic theme for your batch:\n\n"
        "Each theme has 5 unique ambient prompts that will be generated in sequence.",
        reply_markup=reply_markup,
        parse_mode="Markdown"
    )


async def batch_category_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle category selection for batch generation."""
    query = update.callback_query
    await query.answer()
    
    category = query.data.replace("batch_category_", "").title()
    
    # Validate category
    if category not in CINEMATIC_CATEGORIES:
        await query.edit_message_text("❌ Invalid category selected.")
        return
    
    context.user_data["batch_data"]["category"] = category
    context.user_data["batch_state"] = BATCH_AWAITING_COUNT
    
    await query.edit_message_text(
        f"✅ Selected: {CINEMATIC_CATEGORIES[category]['icon']} **{category}**\n\n"
        f"How many videos do you want to generate?\n"
        f"(1-5 recommended, or type a number up to 10)"
    )


async def batch_count_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle count input for batch generation."""
    if context.user_data.get("batch_state") != BATCH_AWAITING_COUNT:
        return
    
    try:
        count = int(update.message.text.strip())
        if count < 1 or count > 10:
            await update.message.reply_text("❌ Please enter a number between 1 and 10.")
            return
        
        context.user_data["batch_data"]["count"] = count
        context.user_data["batch_state"] = BATCH_GENERATING
        
        # Confirm and start generation
        category = context.user_data["batch_data"]["category"]
        render_format = context.user_data.get("render_format", CURRENT_RENDER_FORMAT)
        if render_format not in RENDER_FORMATS:
            render_format = CURRENT_RENDER_FORMAT
        context.user_data["batch_data"]["render_format"] = render_format
        batch_quality = context.user_data.get("batch_quality", BATCH_DEFAULT_QUALITY)
        if batch_quality not in BATCH_QUALITY_PRESETS:
            batch_quality = BATCH_DEFAULT_QUALITY
        subject_mode = context.user_data.get("ambient_subject_mode", CURRENT_AMBIENT_SUBJECT_MODE)
        if subject_mode not in AMBIENT_SUBJECT_MODES:
            subject_mode = CURRENT_AMBIENT_SUBJECT_MODE
        look_mode = context.user_data.get("ambient_look_mode", CURRENT_AMBIENT_LOOK_MODE)
        if look_mode not in AMBIENT_LOOK_MODES:
            look_mode = CURRENT_AMBIENT_LOOK_MODE
        context.user_data["batch_data"]["quality"] = batch_quality
        context.user_data["batch_data"]["subject_mode"] = subject_mode
        context.user_data["batch_data"]["look_mode"] = look_mode
        quality_label = batch_quality.upper()

        await update.message.reply_text(
            f"🎬 Starting batch generation...\n\n"
            f"Theme: {CINEMATIC_CATEGORIES[category]['icon']} **{category}**\n"
            f"Format: **{RENDER_FORMATS[render_format]['label']}**\n"
            f"Quality: **{quality_label}**\n"
            f"Subject Mode: **{subject_mode}**\n"
            f"Look Mode: **{look_mode}**\n"
            f"Videos: **{count}**\n\n"
            f"⏳ This will take approximately {count * 3}-{count * 5} minutes.\n"
            f"Each completed video will be sent to Telegram immediately."
        )
        
        # Start background batch generation
        asyncio.create_task(generate_batch_videos(update, context))
        
    except ValueError:
        await update.message.reply_text("❌ Please enter a valid number.")


async def generate_batch_videos(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Generate a real batch with ComfyUI and send each completed video to Telegram."""
    from datetime import datetime, timedelta

    def resolve_seed_image_name() -> str | None:
        if BATCH_ALLOW_CUSTOM_SEED and BATCH_SEED_IMAGE:
            configured = BATCH_SEED_IMAGE.strip()
            if os.path.isabs(configured) and os.path.exists(configured):
                target_name = os.path.basename(configured)
                target_path = os.path.join(COMFY_INPUT_PATH, target_name)
                if not os.path.exists(target_path):
                    shutil.copy2(configured, target_path)
                return target_name

            configured_path = os.path.join(COMFY_INPUT_PATH, configured)
            if os.path.exists(configured_path):
                return configured

        # Isolation rule: never reuse arbitrary latest input image from prior runs.
        return ensure_ambient_neutral_seed_image()

    batch_data = context.user_data.get("batch_data", {})
    category = batch_data.get("category", "Rain")
    if category not in CINEMATIC_CATEGORIES:
        category = "Golden_Hour"
    display_topic = batch_data.get("display_topic") or batch_data.get("autopump_topic") or category

    count = batch_data.get("count", 3)
    batch_quality = str(batch_data.get("quality", BATCH_DEFAULT_QUALITY)).strip().lower()
    if batch_quality not in BATCH_QUALITY_PRESETS:
        batch_quality = BATCH_DEFAULT_QUALITY
    upscale_resolution = BATCH_QUALITY_PRESETS.get(batch_quality, BATCH_QUALITY_PRESETS["2k"])
    quality_label = "2K" if upscale_resolution == 1440 else "4K"
    prompts = batch_data.get("custom_prompts") or CINEMATIC_CATEGORIES[category]["prompts"]
    if not isinstance(prompts, list) or not prompts:
        prompts = CINEMATIC_CATEGORIES[category]["prompts"]
    using_custom_prompts = bool(batch_data.get("custom_prompts"))
    generated_videos = []
    cooldown_seconds = 60
    render_format = batch_data.get("render_format", context.user_data.get("render_format", CURRENT_RENDER_FORMAT))
    if render_format not in RENDER_FORMATS:
        render_format = CURRENT_RENDER_FORMAT
    subject_mode = batch_data.get("subject_mode", context.user_data.get("ambient_subject_mode", CURRENT_AMBIENT_SUBJECT_MODE))
    if subject_mode not in AMBIENT_SUBJECT_MODES:
        subject_mode = CURRENT_AMBIENT_SUBJECT_MODE
    look_mode = batch_data.get("look_mode", context.user_data.get("ambient_look_mode", CURRENT_AMBIENT_LOOK_MODE))
    if look_mode not in AMBIENT_LOOK_MODES:
        look_mode = CURRENT_AMBIENT_LOOK_MODE
    style_variation_seed = int(batch_data.get("style_variation_seed") or random.randint(1, 2_147_483_647))
    scene_duration_seconds = RENDER_FORMATS[render_format]["target_scene_seconds"]
    ambient_negative_prompt = "" if using_custom_prompts else build_ambient_negative_prompt(subject_mode)

    workflow_path = os.path.join(WORKFLOW_API_PATH, BATCH_WORKFLOW_FILE)
    if not os.path.exists(workflow_path):
        await update.effective_chat.send_message(
            f"❌ Batch workflow not found: `{BATCH_WORKFLOW_FILE}`",
            parse_mode="Markdown",
        )
        reset_batch_state(context)
        return

    seed_image_name = resolve_seed_image_name()
    if not seed_image_name:
        await update.effective_chat.send_message(
            "❌ Could not prepare isolated ambient seed image for batch generation.\n"
            "Set AMBIENT_NEUTRAL_SEED_NAME or opt in to BATCH_SEED_IMAGE by setting BATCH_ALLOW_CUSTOM_SEED=true in .env."
        )
        reset_batch_state(context)
        return

    batch_id = f"pl_batch_{update.effective_user.id}_{int(time.time())}"
    batch_pipeline_dir = os.path.join(video_processor.APP_OUTPUT_DIR, "pipelines", batch_id)
    os.makedirs(batch_pipeline_dir, exist_ok=True)

    try:
        for i in range(count):
            if using_custom_prompts:
                if i >= len(prompts):
                    break
                source_prompt = prompts[i]
            else:
                source_prompt = prompts[i % len(prompts)]
            # Custom market/autopump prompts should stay topic-first, not be forced into generic ambient nature scenes.
            if using_custom_prompts:
                styled_prompt = apply_market_topic_cinematic_style(
                    source_prompt,
                    scene_index=i + 1,
                    render_format=render_format,
                    look_mode=look_mode,
                    variation_seed=style_variation_seed,
                )
            else:
                styled_prompt = apply_ambient_social_aesthetic_style(
                    source_prompt,
                    scene_index=i + 1,
                    render_format=render_format,
                    subject_mode=subject_mode,
                    look_mode=look_mode,
                    variation_seed=style_variation_seed,
                )
            if using_custom_prompts:
                logging.info(f"[BatchPrompt] idx={i+1} topic='{display_topic}' source='{source_prompt[:220]}'")
                logging.info(f"[BatchPrompt] idx={i+1} styled='{styled_prompt[:260]}'")
            progress_label = f"🎬 Batch {i+1}/{count} | {display_topic}"

            status_msg = await update.effective_chat.send_message(
                f"{progress_label}\n⏳ Queueing render..."
            )

            video_path = await queue_and_wait_video(
                prompt_text=styled_prompt,
                image_name=seed_image_name,
                workflow_path=workflow_path,
                status_msg=status_msg,
                progress_label=progress_label,
                scene_duration_seconds=scene_duration_seconds,
                render_format=render_format,
                extra_negative_prompt=ambient_negative_prompt,
                include_anti_singing_negative=False,
                use_structured_prompt=not using_custom_prompts,
                force_text_to_video=using_custom_prompts,
            )

            if not video_path or not os.path.exists(video_path):
                await update.effective_chat.send_message(
                    f"❌ Video {i+1}/{count} failed. Continuing with the next one."
                )
                continue

            if upscale_resolution:
                await status_msg.edit_text(
                    f"{progress_label}\n🎚️ Upscaling clip to {quality_label} delivery quality..."
                )
                pre_upscale_path = video_path
                upscale_output_path = os.path.join(
                    batch_pipeline_dir,
                    f"{batch_id}_clip_{i+1:03d}_{batch_quality}_delivery.mp4",
                )

                def _upscale_single_clip() -> str | None:
                    try:
                        return video_processor.stitch_videos(
                            [pre_upscale_path],
                            upscale_output_path,
                            upscale_resolution=upscale_resolution,
                        )
                    except Exception:
                        return None

                processed_path = await asyncio.get_event_loop().run_in_executor(None, _upscale_single_clip)
                if processed_path and os.path.exists(processed_path):
                    video_path = processed_path
                else:
                    await update.effective_chat.send_message(
                        f"⚠️ Upscale failed for clip {i+1}. Sending source-quality render instead."
                    )

            archived_name = f"{batch_id}_clip_{i+1:03d}.mp4"
            archived_path = os.path.join(batch_pipeline_dir, archived_name)
            shutil.copy2(video_path, archived_path)

            generated_videos.append(
                {
                    "index": i + 1,
                    "prompt": styled_prompt,
                    "source_prompt": source_prompt,
                    "video_path": archived_path,
                    "pipeline_id": batch_id,
                }
            )

            try:
                with open(archived_path, "rb") as video_file:
                    await update.effective_chat.send_video(
                        video=video_file,
                        caption=f"✅ Batch video {i+1}/{count} ready\nTopic: {display_topic}",
                        read_timeout=600,
                        write_timeout=600,
                        connect_timeout=120,
                    )
            except Exception as send_error:
                logging.error(f"[Batch] Telegram send failed for clip {i+1}: {send_error}", exc_info=True)
                await update.effective_chat.send_message(
                    f"⚠️ Video {i+1} generated but could not be sent in chat. Saved at: {archived_path}"
                )

            try:
                await status_msg.delete()
            except Exception:
                pass

            if i < count - 1:
                await update.effective_chat.send_message(
                    f"⏳ VRAM cooldown (60 seconds)...\n"
                    f"Next video starts at {(datetime.now() + timedelta(seconds=cooldown_seconds)).strftime('%H:%M:%S')}"
                )
                await asyncio.sleep(cooldown_seconds)

        context.user_data["batch_data"]["generated_videos"] = generated_videos
        context.user_data["batch_state"] = BATCH_REVIEW_VIDEOS

        if not generated_videos:
            await update.effective_chat.send_message(
                "❌ Batch finished but no videos were generated successfully."
            )
            reset_batch_state(context)
            return

        keyboard = [
            [InlineKeyboardButton("✅ Auto Upload to YouTube", callback_data="batch_upload_now")],
            [InlineKeyboardButton("❌ Cancel Batch", callback_data="batch_cancel")],
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)

        await update.effective_chat.send_message(
            f"✅ **Batch Complete**\n\n"
            f"Generated and sent {len(generated_videos)} video(s) in Telegram.\n"
            f"Topic: **{display_topic}**\n\n"
            f"Quality: **{quality_label}**\n\n"
            f"Do you want to auto-upload all generated videos to YouTube now?",
            reply_markup=reply_markup,
            parse_mode="Markdown",
        )

    except Exception as e:
        logging.error(f"Error in batch generation: {e}", exc_info=True)
        await update.effective_chat.send_message(
            f"❌ Error during batch generation: {str(e)}\n"
            f"Please try again with /start"
        )
        reset_batch_state(context)


async def batch_upload_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle one-click auto YouTube upload for batch videos."""
    query = update.callback_query
    await query.answer()

    if query.data == "batch_upload_now":
        videos = context.user_data.get("batch_data", {}).get("generated_videos", [])
        if not videos:
            await query.edit_message_text("❌ No generated videos found to upload.")
            reset_batch_state(context)
            return

        await query.edit_message_text(
            "📤 Starting automated YouTube upload for batch videos...\n"
            "I will send progress for each upload.\n"
            "Videos will be scheduled for the next best public release windows."
        )

        category = context.user_data.get("batch_data", {}).get("category", "Ambient")
        uploaded = 0
        scheduled_slots = get_next_youtube_publish_schedule(len(videos))

        for item_index, item in enumerate(videos):
            index = item.get("index", 0)
            prompt = item.get("prompt", "")
            video_path = item.get("video_path", "")
            scheduled_publish_at = scheduled_slots[item_index] if item_index < len(scheduled_slots) else None

            if not video_path or not os.path.exists(video_path):
                await context.bot.send_message(
                    chat_id=update.effective_chat.id,
                    text=f"⚠️ Skipping video {index}: file missing."
                )
                continue

            metadata = None
            try:
                metadata = generate_content(prompt)
            except Exception as metadata_error:
                logging.warning(f"[BatchUpload] Metadata generation failed for video {index}: {metadata_error}")

            title = (metadata or {}).get("title") or f"{category} Ambient Scene {index}"
            description = (metadata or {}).get("description") or prompt
            tags = (metadata or {}).get("hashtags") or f"{category}, ambient, cinematic"

            await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=f"📤 Uploading video {index}/{len(videos)}: {title}"
            )

            url = await upload_to_youtube_async(
                update.effective_chat.id,
                context,
                video_path,
                title,
                description,
                tags,
                "private",
                scheduled_publish_at=scheduled_publish_at,
                analytics_prompt=prompt,
                analytics_category=category,
                analytics_style=CURRENT_QUALITY_STYLE,
            )
            if url:
                uploaded += 1

        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text=f"✅ Batch upload finished. Scheduled {uploaded}/{len(videos)} videos for public release on YouTube."
        )

        reset_batch_state(context)

    elif query.data == "batch_cancel":
        reset_batch_state(context)
        await query.edit_message_text("❌ Batch generation canceled.")


async def batch_upload_premiere_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Deprecated: batch uploads are now one-click and automated."""
    await update.message.reply_text(
        "ℹ️ Batch upload is now automated. Use the 'Auto Upload to YouTube' button after generation completes."
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show comprehensive help for all commands."""
    await update.message.reply_text(build_help_text(), parse_mode="HTML")


async def unknown_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Reply when a command is not registered so users are not left without feedback."""
    if not update.message or not update.message.text:
        return

    raw_token = update.message.text.strip().split()[0]
    command_name = raw_token[1:] if raw_token.startswith("/") else raw_token
    command_name = command_name.split("@", 1)[0].lower()

    if command_name == "growth":
        await growth_audit_command(update, context)
        return

    await update.message.reply_text(
        "❓ Unknown command. Send /help to see all available commands."
    )


async def handle_story(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Use /begin for the interactive flow.\n"
        "I’ll collect image, prompt, mode, duration, and quality step by step."
    )


async def pipeline_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Usage: /pipeline <pipeline_id>")
        return

    pipeline_id = context.args[0].strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]+", pipeline_id):
        await update.message.reply_text("❌ Invalid pipeline ID format.")
        return

    pipeline_dir = os.path.join(video_processor.APP_OUTPUT_DIR, "pipelines", pipeline_id)
    if not os.path.isdir(pipeline_dir):
        await update.message.reply_text(f"❌ Pipeline not found: `{pipeline_id}`", parse_mode="Markdown")
        return

    exact_final = os.path.join(pipeline_dir, f"{pipeline_id}_final.mp4")
    candidates = []
    if os.path.exists(exact_final):
        candidates.append(exact_final)
    candidates.extend(glob.glob(os.path.join(pipeline_dir, f"{pipeline_id}_final_*.mp4")))

    if not candidates:
        await update.message.reply_text(
            f"❌ No final video file found for pipeline `{pipeline_id}`",
            parse_mode="Markdown",
        )
        return

    final_video_path = max(candidates, key=os.path.getmtime)
    await update.message.reply_text(f"📦 Resending pipeline `{pipeline_id}`...", parse_mode="Markdown")

    try:
        with open(final_video_path, "rb") as video_file:
            await update.message.reply_video(
                video=video_file,
                caption=f"Resent from pipeline: {pipeline_id}",
                read_timeout=600,
                write_timeout=600,
                connect_timeout=120,
            )
    except Exception as error:
        logging.error(f"[Pipeline] Resend failed | pipeline_id={pipeline_id} | {error}", exc_info=True)
        await update.message.reply_text("⚠️ Could not resend video right now.")


async def upload_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Initiate YouTube upload workflow."""
    # Check if user is already in wizard or upload mode
    if context.user_data.get("wizard_active") or context.user_data.get("upload_active"):
        await update.message.reply_text(
            "❌ Already in a workflow. Use /cancel to stop the current process."
        )
        return

    # Initialize upload state
    context.user_data["upload_active"] = True
    context.user_data["upload_state"] = UPLOAD_AWAITING_VIDEO
    context.user_data["upload_data"] = {}

    await update.message.reply_text(
        "📤 YouTube Upload\n\n"
        "Please send a video file (.mp4, .mov, .webm) to upload to YouTube.",
        parse_mode="Markdown"
    )


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.text:
        return

    text = update.message.text.strip()

    # Content studio review feedback (Approve/Redo notes)
    if await studio_review.handle_review_text(update, context):
        return

    # Handle topic input flow
    if context.user_data.get("awaiting_topic_input") == "add":
        await handle_topic_text_input(update, context)
        return

    # Handle batch generation flow
    if context.user_data.get("batch_active"):
        batch_state = context.user_data.get("batch_state")

        if batch_state == BATCH_AWAITING_COUNT:
            await batch_count_input(update, context)
            return

    # Handle integrated YouTube upload flow (after video generation)
    if context.user_data.get("integrated_upload_active"):
        integrated_state = context.user_data.get("integrated_upload_state")
        integrated_data = context.user_data.setdefault("integrated_upload_data", {})

        # Initial confirmation - "yes" or "no"
        if integrated_state == INTEGRATED_YOUTUBE_CONFIRM:
            if text.lower() in ["yes", "y"]:
                # User wants to upload - generate metadata with Ollama
                prompt = integrated_data.get("prompt", "")

                if not prompt:
                    await update.message.reply_text(
                        "❌ Cannot generate metadata - prompt missing. Please enter title manually:"
                    )
                    context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_TITLE
                    return

                # Try to generate metadata using Ollama (with retries)
                metadata = None
                for retry in range(2):
                    try:
                        await update.message.reply_text("🧠 Generating metadata with Ollama...")
                        metadata = generate_content(prompt)
                        if metadata:
                            break
                    except Exception as e:
                        logging.warning(f"[Metadata] Generation attempt {retry+1} failed: {e}")
                        if retry == 0:
                            await update.message.reply_text("⚠️ Retrying metadata generation...")

                if not metadata:
                    # Fallback to manual entry
                    await update.message.reply_text(
                        "⚠️ AI generation unavailable. Please enter metadata manually.\n\n"
                        "📌 Enter video title:"
                    )
                    context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_TITLE
                    return

                # Store generated metadata
                integrated_data["metadata"] = metadata
                context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_REVIEW_METADATA

                # Show preview of generated metadata
                title = metadata.get("title", "Untitled")
                description = metadata.get("description", "(no description)")
                tags = metadata.get("hashtags", "(no tags)")

                preview = (
                    "📋 *AI-Generated Metadata*\n\n"
                    f"📌 Title: {title}\n"
                    f"📝 Description: {description}\n"
                    f"🏷️ Tags: {tags}\n\n"
                    "Reply: `yes` to use, or edit:\n"
                    "  • `title: your new title`\n"
                    "  • `description: your description`\n"
                    "  • `tags: tag1, tag2, tag3`"
                )
                await update.message.reply_text(preview, parse_mode="Markdown")
                return

            elif text.lower() in ["no", "n"]:
                # User doesn't want to upload - clean up
                reset_wizard_state(context)
                context.user_data.pop("integrated_upload_active", None)
                context.user_data.pop("integrated_upload_data", None)
                context.user_data.pop("integrated_upload_state", None)
                await update.message.reply_text(
                    "✅ No problem! Your video has been saved. Generate another one anytime with /begin"
                )
                return
            else:
                await update.message.reply_text(
                    "Please reply: `yes` or `no`",
                    parse_mode="Markdown"
                )
                return

        # Metadata review and editing
        if integrated_state == INTEGRATED_YOUTUBE_REVIEW_METADATA:
            if text.lower() in ["yes", "y", "approve"]:
                # User approved metadata - move to privacy selection
                context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_EDITING_PRIVACY
                await update.message.reply_text(
                    "🔒 Privacy setting? Reply with:\n"
                    "• `private` - Only you can see it\n"
                    "• `public` - Anyone can find and watch\n"
                    "• `unlisted` - Only with link",
                    parse_mode="Markdown"
                )
                return
            elif text.lower() in ["cancel", "no", "n"]:
                # Cancel upload
                reset_wizard_state(context)
                context.user_data.pop("integrated_upload_active", None)
                context.user_data.pop("integrated_upload_data", None)
                context.user_data.pop("integrated_upload_state", None)
                await update.message.reply_text("❌ Upload cancelled. Your video is saved locally.")
                return
            else:
                # Check if user is editing a field
                lower_text = text.lower().strip()
                if lower_text.startswith("title:"):
                    new_title = text[6:].strip()
                    if new_title:
                        integrated_data["metadata"]["title"] = new_title
                        # Re-show preview
                        metadata = integrated_data.get("metadata", {})
                        title = metadata.get("title", "Untitled")
                        description = metadata.get("description", "(no description)")
                        tags = metadata.get("hashtags", "(no tags)")
                        preview = (
                            "📋 *Updated Metadata*\n\n"
                            f"📌 Title: {title}\n"
                            f"📝 Description: {description}\n"
                            f"🏷️ Tags: {tags}\n\n"
                            "Reply: `yes` to use, or edit more"
                        )
                        await update.message.reply_text(preview, parse_mode="Markdown")
                        return
                elif lower_text.startswith("description:"):
                    new_desc = text[12:].strip()
                    if new_desc:
                        integrated_data["metadata"]["description"] = new_desc
                        # Re-show preview
                        metadata = integrated_data.get("metadata", {})
                        title = metadata.get("title", "Untitled")
                        description = metadata.get("description", "(no description)")
                        tags = metadata.get("hashtags", "(no tags)")
                        preview = (
                            "📋 *Updated Metadata*\n\n"
                            f"📌 Title: {title}\n"
                            f"📝 Description: {description}\n"
                            f"🏷️ Tags: {tags}\n\n"
                            "Reply: `yes` to use, or edit more"
                        )
                        await update.message.reply_text(preview, parse_mode="Markdown")
                        return
                elif lower_text.startswith("tags:"):
                    new_tags = text[5:].strip()
                    if new_tags:
                        integrated_data["metadata"]["hashtags"] = new_tags
                        # Re-show preview
                        metadata = integrated_data.get("metadata", {})
                        title = metadata.get("title", "Untitled")
                        description = metadata.get("description", "(no description)")
                        tags = metadata.get("hashtags", "(no tags)")
                        preview = (
                            "📋 *Updated Metadata*\n\n"
                            f"📌 Title: {title}\n"
                            f"📝 Description: {description}\n"
                            f"🏷️ Tags: {tags}\n\n"
                            "Reply: `yes` to use, or edit more"
                        )
                        await update.message.reply_text(preview, parse_mode="Markdown")
                        return

                # Invalid edit or invalid command
                await update.message.reply_text(
                    "Please reply: `yes` or edit with `title:`, `description:`, or `tags:`",
                    parse_mode="Markdown"
                )
                return

        # Privacy selection (after metadata approved)
        if integrated_state == INTEGRATED_YOUTUBE_EDITING_PRIVACY:
            privacy = text.lower().strip()
            if privacy not in ["private", "public", "unlisted"]:
                await update.message.reply_text(
                    "❌ Invalid. Reply: `private` / `public` / `unlisted`",
                    parse_mode="Markdown"
                )
                return

            integrated_data["privacy"] = privacy
            context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_CONFIRMING

            # Show full preview before final confirmation
            metadata = integrated_data.get("metadata", {})
            title = metadata.get("title", "Untitled")
            description = metadata.get("description", "(no description)")
            tags = metadata.get("hashtags", "(no tags)")
            video_path = integrated_data.get("video_path", "")
            video_name = video_path.split(os.sep)[-1] if video_path else "video.mp4"

            preview = (
                f"📋 *Final Upload Preview*\n\n"
                f"📹 Video: `{video_name}`\n"
                f"📌 Title: {title}\n"
                f"📝 Description: {description}\n"
                f"🏷️ Tags: {tags}\n"
                f"🔒 Privacy: {privacy.upper()}\n\n"
                f"Ready? Reply: `yes` or `cancel`"
            )
            await update.message.reply_text(preview, parse_mode="Markdown")
            return

        # Final confirmation
        if integrated_state == INTEGRATED_YOUTUBE_CONFIRMING:
            if text.lower() in ["yes", "y"]:
                # Start upload
                video_path = integrated_data.get("video_path")
                metadata = integrated_data.get("metadata", {})
                title = metadata.get("title", "Untitled Video")
                description = metadata.get("description", "")
                tags = metadata.get("hashtags", "")
                privacy = integrated_data.get("privacy", "private")
                user_id = update.message.from_user.id

                if not video_path or not os.path.exists(video_path):
                    await update.message.reply_text("❌ Video file not found. Upload cancelled.")
                    reset_wizard_state(context)
                    context.user_data.pop("integrated_upload_active", None)
                    context.user_data.pop("integrated_upload_data", None)
                    context.user_data.pop("integrated_upload_state", None)
                    return

                try:
                    # Show processing message
                    await update.message.reply_text(
                        f"📤 *Uploading to YouTube...*\n\n"
                        f"Title: {title}\n"
                        f"Privacy: {privacy.upper()}\n\n"
                        f"This may take a few minutes.",
                        parse_mode="Markdown"
                    )

                    # Call async wrapper
                    url = await upload_to_youtube_async(
                        update.effective_chat.id,
                        context,
                        video_path,
                        title,
                        description,
                        tags,
                        privacy,
                        analytics_prompt=integrated_data.get("prompt", ""),
                        analytics_category="story",
                        analytics_style=CURRENT_QUALITY_STYLE,
                    )

                    if url:
                        logging.info(f"[Upload] Success | user={user_id} | url={url}")
                    else:
                        logging.warning(f"[Upload] Failed | user={user_id}")

                except Exception as e:
                    logging.error(f"[Upload] Error | user={user_id} | {e}", exc_info=True)
                    await update.message.reply_text(f"❌ Upload error: {str(e)}")

                # Reset upload state
                context.user_data.pop("upload_active", None)
                context.user_data.pop("upload_data", None)
                context.user_data.pop("upload_state", None)
                return

            elif text.lower() in ["cancel", "no", "n"]:
                # Cancel upload
                context.user_data.pop("upload_active", None)
                context.user_data.pop("upload_data", None)
                context.user_data.pop("upload_state", None)
                await update.message.reply_text("❌ Upload cancelled.")
                return
            else:
                await update.message.reply_text("Please reply: `yes` or `cancel`", parse_mode="Markdown")
                return
            return

        # Privacy input
        if integrated_state == INTEGRATED_YOUTUBE_PRIVACY:
            privacy = text.lower().strip()
            if privacy not in ["private", "public", "unlisted"]:
                await update.message.reply_text(
                    "❌ Invalid. Reply: `private` / `public` / `unlisted`",
                    parse_mode="Markdown"
                )
                return

            integrated_data["privacy"] = privacy
            context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_CONFIRMING

            # Show preview
            video_path = integrated_data.get("video_path", "")
            video_name = video_path.split(os.sep)[-1] if video_path else "video.mp4"
            title = integrated_data.get("title", "Untitled")
            description = integrated_data.get("description", "(no description)")
            tags = integrated_data.get("tags", "(no tags)")

            preview = (
                f"📋 *Upload Preview*\n\n"
                f"📹 File: `{video_name}`\n"
                f"📌 Title: {title}\n"
                f"📝 Description: {description if description else '(empty)'}\n"
                f"🏷️ Tags: {tags if tags else '(none)'}\n"
                f"🔒 Privacy: {privacy.upper()}\n\n"
                f"Ready to upload? Reply with `yes` to confirm or `cancel` to abort."
            )
            await update.message.reply_text(preview, parse_mode="Markdown")
            return

        # Final confirmation
        if integrated_state == INTEGRATED_YOUTUBE_CONFIRMING:
            if text.lower() in ["yes", "y"]:
                # Start upload
                video_path = integrated_data.get("video_path")
                title = integrated_data.get("title")
                description = integrated_data.get("description", "")
                tags = integrated_data.get("tags", "")
                privacy = integrated_data.get("privacy", "private")
                user_id = update.message.from_user.id

                if not video_path or not os.path.exists(video_path):
                    await update.message.reply_text("❌ Video file not found. Upload cancelled.")
                    reset_wizard_state(context)
                    context.user_data.pop("integrated_upload_active", None)
                    context.user_data.pop("integrated_upload_data", None)
                    context.user_data.pop("integrated_upload_state", None)
                    return

                try:
                    # Show processing message
                    await update.message.reply_text(
                        f"📤 *Uploading to YouTube...*\n\n"
                        f"Title: {title}\n"
                        f"Privacy: {privacy.upper()}\n\n"
                        f"This may take a few minutes.",
                        parse_mode="Markdown"
                    )

                    # Call async wrapper
                    url = await upload_to_youtube_async(
                        update.effective_chat.id,
                        context,
                        video_path,
                        title,
                        description,
                        tags,
                        privacy,
                        analytics_prompt=integrated_data.get("prompt", ""),
                        analytics_category="story",
                        analytics_style=CURRENT_QUALITY_STYLE,
                    )

                    if url:
                        logging.info(f"[Upload] Success | user={user_id} | url={url}")
                    else:
                        logging.warning(f"[Upload] Failed | user={user_id}")

                except Exception as e:
                    logging.error(f"[Upload] Error | user={user_id} | {e}", exc_info=True)
                    await update.message.reply_text(f"❌ Upload error: {str(e)}")

                # Reset upload state
                context.user_data.pop("upload_active", None)
                context.user_data.pop("upload_data", None)
                context.user_data.pop("upload_state", None)
                return

            elif text.lower() in ["cancel", "no", "n"]:
                # Cancel upload
                context.user_data.pop("upload_active", None)
                context.user_data.pop("upload_data", None)
                context.user_data.pop("upload_state", None)
                await update.message.reply_text("❌ Upload cancelled.")
                return
            else:
                await update.message.reply_text("Please reply: yes / cancel")
                return

    # Handle upload flow
    if context.user_data.get("upload_active"):
        upload_state = context.user_data.get("upload_state")
        upload_data = context.user_data.setdefault("upload_data", {})

        if upload_state == UPLOAD_AWAITING_TITLE:
            upload_data["title"] = text
            context.user_data["upload_state"] = UPLOAD_AWAITING_DESCRIPTION
            await update.message.reply_text(
                "📝 Description (optional, press Enter to skip or send a description):"
            )
            return

        if upload_state == UPLOAD_AWAITING_DESCRIPTION:
            upload_data["description"] = text if text.lower() not in ["skip", ""] else ""
            context.user_data["upload_state"] = UPLOAD_AWAITING_TAGS
            await update.message.reply_text(
                "🏷️ Tags (comma-separated, optional. Example: test, video, bot):"
            )
            return

        if upload_state == UPLOAD_AWAITING_TAGS:
            upload_data["tags"] = text if text.lower() not in ["skip", ""] else ""
            context.user_data["upload_state"] = UPLOAD_AWAITING_PRIVACY
            await update.message.reply_text(
                "🔒 Privacy setting? Reply with one of:\n"
                "• `private` - Only you can see it\n"
                "• `public` - Anyone can find and watch\n"
                "• `unlisted` - Only with link",
                parse_mode="Markdown"
            )
            return

        if upload_state == UPLOAD_AWAITING_PRIVACY:
            privacy = text.lower().strip()
            if privacy not in ["private", "public", "unlisted"]:
                await update.message.reply_text(
                    "❌ Invalid privacy setting. Please reply: private / public / unlisted"
                )
                return

            upload_data["privacy"] = privacy
            context.user_data["upload_state"] = UPLOAD_CONFIRMING

            # Show preview
            video_name = upload_data.get("video_name", "unknown")
            title = upload_data.get("title", "No title")
            description = upload_data.get("description", "No description")
            tags = upload_data.get("tags", "No tags")

            preview = (
                f"📋 *Upload Preview*\n\n"
                f"📹 File: `{video_name}`\n"
                f"📌 Title: {title}\n"
                f"📝 Description: {description if description else '(empty)'}\n"
                f"🏷️ Tags: {tags if tags else '(none)'}\n"
                f"🔒 Privacy: {privacy.upper()}\n\n"
                f"Ready to upload? Reply with `yes` to confirm or `cancel` to abort."
            )
            await update.message.reply_text(preview, parse_mode="Markdown")
            return

        if upload_state == UPLOAD_CONFIRMING:
            if text.lower() in ["yes", "confirm", "y"]:
                # Start upload
                video_path = upload_data.get("video_path")
                title = upload_data.get("title")
                description = upload_data.get("description", "")
                tags = upload_data.get("tags", "")
                privacy = upload_data.get("privacy", "private")
                user_id = update.message.from_user.id

                try:
                    # Show processing message
                    await update.message.reply_text(
                        f"📤 *Uploading to YouTube...*\n\n"
                        f"Title: {title}\n"
                        f"Privacy: {privacy.upper()}\n\n"
                        f"This may take a few minutes.",
                        parse_mode="Markdown"
                    )

                    # Call async wrapper
                    url = await upload_to_youtube_async(
                        update.effective_chat.id,
                        context,
                        video_path,
                        title,
                        description,
                        tags,
                        privacy,
                        analytics_prompt=upload_data.get("title", ""),
                        analytics_category="manual_upload",
                        analytics_style=CURRENT_QUALITY_STYLE,
                    )

                    if url:
                        logging.info(f"[Upload] Success | user={user_id} | url={url}")
                    else:
                        logging.warning(f"[Upload] Failed | user={user_id}")

                except Exception as e:
                    logging.error(f"[Upload] Error | user={user_id} | {e}", exc_info=True)
                    await update.message.reply_text(f"❌ Upload error: {str(e)}")

                # Reset upload state
                context.user_data.pop("upload_active", None)
                context.user_data.pop("upload_data", None)
                context.user_data.pop("upload_state", None)
                return

            elif text.lower() in ["cancel", "no", "n"]:
                # Cancel upload
                context.user_data.pop("upload_active", None)
                context.user_data.pop("upload_data", None)
                context.user_data.pop("upload_state", None)
                await update.message.reply_text("❌ Upload cancelled.")
                return
            else:
                await update.message.reply_text("Please reply: yes / cancel")
                return

    # Handle video generation wizard flow
    if not context.user_data.get("wizard_active"):
        await update.message.reply_text("Use /begin to start interactive generation or /upload to upload to YouTube.")
        return

    step = context.user_data.get("wizard_step")
    wizard_data = context.user_data.setdefault("wizard_data", {})
    text = update.message.text.strip()

    if step == WIZARD_STEPS["prompt"]:
        wizard_data["prompt"] = text
        context.user_data["wizard_step"] = WIZARD_STEPS["mode"]
        await update.message.reply_text(
            "Step 4/6: Choose mode by sending one word: `auto`, `manual`, or `hybrid`",
            parse_mode="Markdown",
        )
        return

    if step == WIZARD_STEPS["mode"]:
        selected_mode = text.lower()
        if selected_mode not in {"auto", "manual", "hybrid"}:
            await update.message.reply_text("Invalid mode. Please send: auto / manual / hybrid")
            return
        wizard_data["mode"] = selected_mode
        context.user_data["wizard_step"] = WIZARD_STEPS["duration"]
        await update.message.reply_text("Step 5/6: Enter video duration in seconds (e.g., 18, 36, 72).")
        return

    if step == WIZARD_STEPS["duration"]:
        if not text.isdigit():
            await update.message.reply_text("Please send duration as a number in seconds.")
            return
        duration = int(text)
        if duration < 18 or duration > 600:
            await update.message.reply_text("Please choose duration between 18 and 600 seconds.")
            return

        wizard_data["duration"] = duration
        context.user_data["wizard_step"] = WIZARD_STEPS["quality"]
        await update.message.reply_text(
            "Step 6/6: Choose output quality: `no` (no upscale), `2k`, or `4k`",
            parse_mode="Markdown",
        )
        return

    if step == WIZARD_STEPS["quality"]:
        selected_quality = text.lower()
        if selected_quality not in UPSCALE_PRESETS:
            await update.message.reply_text("Invalid quality. Please send: no / 2k / 4k")
            return

        wizard_data["quality"] = selected_quality
        status_msg = await update.message.reply_text("⚙️ Starting long-form generation...")
        await run_story_generation(update, context, status_msg)
        reset_wizard_state(context)
        return

    await update.message.reply_text("Step 3/6: Send your story/script prompt text.")


# --- 4. COMMAND HANDLERS ---
async def workflows_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        files = sorted([name for name in os.listdir(WORKFLOW_API_PATH) if name.endswith(".json")])
        if not files:
            await update.message.reply_text("No workflows found in workflow_api.")
            return

        keyboard = [[InlineKeyboardButton(os.path.splitext(name)[0], callback_data=f"workflow_{name}")] for name in files]
        reply_markup = InlineKeyboardMarkup(keyboard)
        current_workflow = context.user_data.get("workflow_file", I2V_WORKFLOW_FILE)
        await update.message.reply_text(
            f"🔀 Select a Workflow\nCurrent: `{current_workflow}`",
            reply_markup=reply_markup,
            parse_mode="Markdown",
        )
    except Exception as error:
        await update.message.reply_text(f"❌ Error listing workflows: {error}")


async def workflow_button_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    workflow_filename = query.data.split("workflow_", 1)[1]
    context.user_data["workflow_file"] = workflow_filename
    await query.edit_message_text(text=f"✅ Workflow selected: `{workflow_filename}`", parse_mode="Markdown")


async def wizard_workflow_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle workflow selection during wizard."""
    query = update.callback_query
    await query.answer()
    workflow_filename = query.data.split("wizard_workflow_", 1)[1]

    # Validate workflow file exists
    workflow_path = os.path.join(WORKFLOW_API_PATH, workflow_filename)
    if not os.path.exists(workflow_path):
        await query.edit_message_text(text=f"❌ Workflow file not found: `{workflow_filename}`", parse_mode="Markdown")
        reset_wizard_state(context)
        return

    # Store workflow info (always ask for image as all workflows require it)
    wizard_data = context.user_data.setdefault("wizard_data", {})
    wizard_data["workflow_file"] = workflow_filename
    context.user_data["workflow_file"] = workflow_filename  # Also store in context for get_workflow_path

    # Update message and proceed to image step (all workflows require an image)
    await query.edit_message_text(text=f"✅ Workflow selected: `{workflow_filename}`", parse_mode="Markdown")
    context.user_data["wizard_step"] = WIZARD_STEPS["image"]
    await query.message.reply_text(
        "Step 2/6: Please upload an image."
    )


async def status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        response = requests.get(f"{COMFY_URL}/queue", timeout=5).json()
        running = len(response.get("queue_running", []))
        pending = len(response.get("queue_pending", []))
        active_provider = _resolve_prompt_provider(context)
        msg = (
            f"🖥️ **ComfyUI Status**\n\n"
            f"⚡ **Currently Rendering:** {running}\n"
            f"📝 **Waiting in Queue:** {pending}\n\n"
            f"🤖 **Prompt Provider:** {active_provider} (default: {PROMPT_PROVIDER_DEFAULT})\n\n"
        )
        msg += "⏳ System Busy" if running > 0 else "✅ Ready"
        await update.message.reply_text(msg, parse_mode="Markdown")
    except Exception as error:
        await update.message.reply_text(f"❌ Error reaching ComfyUI: {error}")


async def mode_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Set or view prompt mode: auto (Ollama) or manual (caption as-is)."""
    current_mode = context.user_data.get("prompt_mode", "auto")

    if not context.args:
        await update.message.reply_text(
            f"⚙️ Current mode: *{current_mode}*\n"
            "Use `/mode auto` for AI prompt generation\n"
            "Use `/mode manual` to pass your caption as-is\n"
            "Use `/mode hybrid` for AI visual prompt + locked user dialogue",
            parse_mode="Markdown",
        )
        return

    requested_mode = context.args[0].strip().lower()
    if requested_mode not in {"auto", "manual", "hybrid"}:
        await update.message.reply_text(
            "❌ Invalid mode. Use `/mode auto`, `/mode manual`, or `/mode hybrid`",
            parse_mode="Markdown",
        )
        return

    context.user_data["prompt_mode"] = requested_mode
    await update.message.reply_text(f"✅ Prompt mode set to *{requested_mode}*", parse_mode="Markdown")


async def provider_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Set or view AI provider for auto/hybrid prompt generation."""
    current_provider = _resolve_prompt_provider(context)

    if not context.args:
        await update.message.reply_text(
            f"Current prompt provider: *{current_provider}*\n"
            f"Default provider: *{PROMPT_PROVIDER_DEFAULT}*\n\n"
            "Use /provider ollama | gemini\n"
            "Gemini API key is loaded from env (supports external env file path).",
            parse_mode="Markdown",
        )
        return

    requested = context.args[0].strip().lower()
    if requested not in PROMPT_PROVIDERS:
        await update.message.reply_text("Invalid provider. Use: /provider ollama | gemini")
        return

    if requested == "gemini" and not GEMINI_API_KEY:
        await update.message.reply_text(
            "Gemini selected but GEMINI_API_KEY was not found in environment. "
            "Add it to your env file and retry."
        )
        return

    if requested == "gemini" and genai is None:
        await update.message.reply_text(
            "Gemini library not installed. Install: pip install google-generativeai"
        )
        return

    context.user_data["prompt_provider"] = requested
    await update.message.reply_text(
        f"✅ Prompt provider set to *{requested}*",
        parse_mode="Markdown",
    )


async def style_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Set or view global quality style profile."""
    global CURRENT_QUALITY_STYLE

    if not context.args:
        keyboard = [
            [
                InlineKeyboardButton("🎬 Industry", callback_data="style_industry"),
                InlineKeyboardButton("⚡ Viral", callback_data="style_viral"),
            ]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        await update.message.reply_text(
            f"🎨 Current quality style: *{CURRENT_QUALITY_STYLE}*\n"
            "Tap a style button below, or use command form:\n"
            "`/style industry` or `/style viral`",
            reply_markup=reply_markup,
            parse_mode="Markdown",
        )
        return

    requested_style = context.args[0].strip().lower()
    if requested_style not in {"industry", "viral"}:
        await update.message.reply_text(
            "❌ Invalid style. Use `/style industry` or `/style viral`",
            parse_mode="Markdown",
        )
        return

    CURRENT_QUALITY_STYLE = requested_style
    await update.message.reply_text(
        f"✅ Quality style set to *{requested_style}*\n"
        "This applies immediately to new generations.",
        parse_mode="Markdown",
    )


async def style_button_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle style selection from inline buttons."""
    global CURRENT_QUALITY_STYLE

    query = update.callback_query
    await query.answer()

    requested_style = query.data.replace("style_", "").strip().lower()
    if requested_style not in {"industry", "viral"}:
        await query.edit_message_text("❌ Invalid style selection.")
        return

    CURRENT_QUALITY_STYLE = requested_style
    await query.edit_message_text(
        f"✅ Quality style set to *{requested_style}*\n"
        "This applies immediately to new generations.",
        parse_mode="Markdown",
    )


async def batch_quality_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Set or view batch/autopump output upscale quality."""
    if not context.args:
        current = context.user_data.get("batch_quality", BATCH_DEFAULT_QUALITY)
        if current not in BATCH_QUALITY_PRESETS:
            current = BATCH_DEFAULT_QUALITY
        label = current.upper()
        await update.message.reply_text(
            f"Current batch/autopump quality: *{label}*\n\n"
            "Use /batchquality 2k | 4k",
            parse_mode="Markdown",
        )
        return

    requested = context.args[0].strip().lower()
    if requested not in BATCH_QUALITY_PRESETS:
        await update.message.reply_text("Invalid quality. Use: /batchquality 2k | 4k")
        return

    context.user_data["batch_quality"] = requested
    label = requested.upper()
    await update.message.reply_text(
        f"✅ Batch/autopump quality set to *{label}*",
        parse_mode="Markdown",
    )


async def subjectmode_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Set or view ambient/autopump subject mode."""
    if not context.args:
        current = context.user_data.get("ambient_subject_mode", CURRENT_AMBIENT_SUBJECT_MODE)
        if current not in AMBIENT_SUBJECT_MODES:
            current = CURRENT_AMBIENT_SUBJECT_MODE
        await update.message.reply_text(
            f"Current ambient subject mode: *{current}*\n\n"
            "Use /subjectmode nature | human | mixed",
            parse_mode="Markdown",
        )
        return

    requested = context.args[0].strip().lower()
    if requested not in AMBIENT_SUBJECT_MODES:
        await update.message.reply_text("Invalid subject mode. Use: /subjectmode nature | human | mixed")
        return

    context.user_data["ambient_subject_mode"] = requested
    await update.message.reply_text(
        f"✅ Ambient subject mode set to *{requested}*",
        parse_mode="Markdown",
    )


async def lookmode_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Set or view ambient/autopump aesthetic intensity mode."""
    if not context.args:
        current = context.user_data.get("ambient_look_mode", CURRENT_AMBIENT_LOOK_MODE)
        if current not in AMBIENT_LOOK_MODES:
            current = CURRENT_AMBIENT_LOOK_MODE
        await update.message.reply_text(
            f"Current ambient look mode: *{current}*\n\n"
            "Use /lookmode hypercolor | dreamy | clean",
            parse_mode="Markdown",
        )
        return

    requested = context.args[0].strip().lower()
    if requested not in AMBIENT_LOOK_MODES:
        await update.message.reply_text("Invalid look mode. Use: /lookmode hypercolor | dreamy | clean")
        return

    context.user_data["ambient_look_mode"] = requested
    await update.message.reply_text(
        f"✅ Ambient look mode set to *{requested}*",
        parse_mode="Markdown",
    )


async def insights_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Refresh YouTube metrics and show top-performing prompt signals."""
    status_msg = await update.message.reply_text("Analyzing YouTube performance. This may take a few seconds...")

    def compute_insights_sync() -> tuple[int, dict]:
        ensure_db(PERFORMANCE_DB_PATH)
        refreshed = refresh_youtube_metrics(PERFORMANCE_DB_PATH)
        insights = get_top_insights(PERFORMANCE_DB_PATH, limit=5)
        return refreshed, insights

    try:
        refreshed, insights = await asyncio.get_event_loop().run_in_executor(None, compute_insights_sync)
    except Exception as error:
        logging.error(f"[Insights] Failed to refresh insights: {error}", exc_info=True)
        await status_msg.edit_text(f"Could not analyze performance: {error}")
        return

    top_videos = insights.get("top_videos", [])
    top_keywords = insights.get("top_keywords", [])
    top_categories = insights.get("top_categories", [])
    top_styles = insights.get("top_styles", [])

    if not top_videos:
        await status_msg.edit_text(
            "No YouTube metrics found yet. Upload a few videos first, then run /insights again."
        )
        return

    lines = []
    lines.append("YouTube Performance Insights")
    lines.append("")
    lines.append(f"Metrics refreshed for {refreshed} videos")
    lines.append(f"Tracked uploads: {insights.get('total_youtube_uploads', 0)}")
    lines.append(f"Uploads with metrics: {insights.get('tracked_with_metrics', 0)}")
    lines.append("")
    lines.append("Top videos")

    for idx, row in enumerate(top_videos, start=1):
        views = row.get("views") or 0
        likes = row.get("likes") or 0
        comments = row.get("comments") or 0
        title = row.get("title") or "Untitled"
        lines.append(f"{idx}. {title} | {views} views | {likes} likes | {comments} comments")

    if top_categories:
        lines.append("")
        lines.append("Winning categories")
        for category, count in top_categories:
            lines.append(f"- {category}: {count}")

    if top_styles:
        lines.append("")
        lines.append("Winning styles")
        for style, count in top_styles:
            lines.append(f"- {style}: {count}")

    if top_keywords:
        lines.append("")
        lines.append("Winning prompt keywords")
        lines.append(", ".join([word for word, _ in top_keywords[:10]]))

    lines.append("")
    lines.append("Recommendation: generate next batch using top category + top 5 keywords.")

    await status_msg.edit_text("\n".join(lines))


async def market_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Analyze competitor videos for a topic and suggest prompt ideas."""
    if not context.args:
        await update.message.reply_text(
            "Usage: /market <topic>\n"
            "Example: /market rainy ambience"
        )
        return

    query = " ".join(context.args).strip()
    # Always clear stale market cache before a fresh scan so failures cannot reuse old topics.
    reset_market_state(context)
    status_msg = await update.message.reply_text(
        f"Researching public competitor videos for: {query}"
    )

    def run_market_scan() -> dict:
        return analyze_competitor_topic(query=query, max_results=15, days_back=30)

    try:
        report = await asyncio.get_event_loop().run_in_executor(None, run_market_scan)
    except Exception as error:
        logging.error(f"[Market] Competitor scan failed: {error}", exc_info=True)
        await status_msg.edit_text(f"Market scan failed: {error}")
        return

    if report.get("error"):
        await status_msg.edit_text(f"Market scan failed: {report.get('error')}")
        return

    top_keywords = report.get("top_keywords", [])
    prompt_ideas = report.get("prompt_ideas", [])
    raw_prompt_ideas = [normalize_ambient_seed_prompt(item) for item in (prompt_ideas or []) if str(item).strip()]
    summary = report.get("summary", "No summary available.")
    provider = "ollama"

    if prompt_ideas:
        await status_msg.edit_text(
            f"Research complete. Refining ranked prompt ideas with {provider.title()}..."
        )
        prompt_ideas = refine_market_prompt_ideas_with_provider(query, prompt_ideas, provider)

    prompt_ideas = build_distinct_ranked_prompts(prompt_ideas, fallback_prompts=raw_prompt_ideas)

    # Save latest market output for one-step generation/upload via /marketvideo.
    market_snapshot = {
        "query": query,
        "prompt_ideas": list(prompt_ideas),
        "raw_prompt_ideas": list(raw_prompt_ideas),
        "top_keywords": list(top_keywords),
        "summary": summary,
        "updated_at": int(time.time()),
    }
    context.user_data["last_market"] = market_snapshot
    # Backward-compatible mirrors for any older helper paths.
    context.user_data["last_market_query"] = query
    context.user_data["last_market_prompt_ideas"] = list(prompt_ideas)
    context.user_data["last_market_keywords"] = list(top_keywords)
    context.user_data["last_market_summary"] = summary

    lines = [summary, ""]

    if top_keywords:
        lines.append("Winning public keywords:")
        lines.append(", ".join([word for word, _ in top_keywords[:10]]))
        lines.append("")

    if prompt_ideas:
        lines.append("Prompt ideas to test next:")
        for index, idea in enumerate(prompt_ideas, start=1):
            lines.append(f"{index}. {idea}")
        lines.append("")

    lines.append("Note: Use patterns for inspiration, do not copy exact competitor titles/prompts.")
    lines.append("Next: run /marketvideo [count] to generate and auto-upload from top market prompts.")

    await status_msg.edit_text("\n".join(lines))


async def marketvideo_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Generate + auto-upload videos using the latest prompts from /market."""
    if context.user_data.get("batch_active"):
        await update.message.reply_text(
            "⚠️ A batch is already running. Please wait for it to complete."
        )
        return

    market_snapshot = context.user_data.get("last_market") if isinstance(context.user_data.get("last_market"), dict) else {}
    prompt_ideas = market_snapshot.get("prompt_ideas") or context.user_data.get("last_market_prompt_ideas") or []
    raw_prompt_ideas = market_snapshot.get("raw_prompt_ideas") or []
    topic = (market_snapshot.get("query") or context.user_data.get("last_market_query") or "").strip()
    distinct_prompt_ideas = build_distinct_ranked_prompts(prompt_ideas, fallback_prompts=raw_prompt_ideas)
    if not distinct_prompt_ideas or not topic:
        await update.message.reply_text(
            "No recent market prompts found. Run /market <topic> first."
        )
        return

    target_count = 1
    if context.args and context.args[0].isdigit():
        target_count = int(context.args[0])
    if target_count < 1 or target_count > 10:
        await update.message.reply_text("❌ Invalid count. Use a number between 1 and 10.")
        return

    # Use ranked market prompts in order (top-1, top-2, ...), without repeating the first one.
    selected_prompts = list(distinct_prompt_ideas[:target_count])
    if not selected_prompts:
        await update.message.reply_text(
            "No usable market prompts found. Run /market <topic> again."
        )
        return

    if len(selected_prompts) < target_count:
        await update.message.reply_text(
            f"ℹ️ Only {len(selected_prompts)} distinct ranked market prompt(s) available right now. "
            f"Generating {len(selected_prompts)} video(s) from the latest list."
        )
    target_count = len(selected_prompts)

    render_format = context.user_data.get("render_format", CURRENT_RENDER_FORMAT)
    if render_format not in RENDER_FORMATS:
        render_format = CURRENT_RENDER_FORMAT
    batch_quality = context.user_data.get("batch_quality", BATCH_DEFAULT_QUALITY)
    if batch_quality not in BATCH_QUALITY_PRESETS:
        batch_quality = BATCH_DEFAULT_QUALITY
    quality_label = batch_quality.upper()
    subject_mode = context.user_data.get("ambient_subject_mode", CURRENT_AMBIENT_SUBJECT_MODE)
    if subject_mode not in AMBIENT_SUBJECT_MODES:
        subject_mode = CURRENT_AMBIENT_SUBJECT_MODE
    look_mode = context.user_data.get("ambient_look_mode", CURRENT_AMBIENT_LOOK_MODE)
    if look_mode not in AMBIENT_LOOK_MODES:
        look_mode = CURRENT_AMBIENT_LOOK_MODE

    status_msg = await update.message.reply_text(
        f"🚀 MarketPrompt pipeline for topic: *{topic}*\n\n"
        f"Step 1/2: Generating {target_count} video(s) from latest market prompts...\n"
        f"Format: *{RENDER_FORMATS[render_format]['label']}*\n"
        f"Quality: *{quality_label}*\n"
        f"Subject Mode: *{subject_mode}*\n"
        f"Look Mode: *{look_mode}*",
        parse_mode="Markdown",
    )

    prompt_preview_lines = ["🧪 Using distinct market prompts for this run:"]
    for idx, selected_prompt in enumerate(selected_prompts, start=1):
        prompt_preview_lines.append(f"{idx}. {selected_prompt[:180]}")
    await update.message.reply_text("\n".join(prompt_preview_lines))

    reset_batch_state(context)
    context.user_data["batch_active"] = True
    chat_id = update.effective_chat.id

    # Keep a valid ambient render category while driving prompts from market output.
    category = "Golden_Hour"
    context.user_data["batch_data"] = {
        "category": category,
        "display_topic": topic,
        "count": target_count,
        "quality": batch_quality,
        "subject_mode": subject_mode,
        "look_mode": look_mode,
        "style_variation_seed": random.randint(1, 2_147_483_647),
        "generated_videos": [],
        "autopump_mode": True,
        "autopump_topic": topic,
        "autopump_prompt": selected_prompts[0],
        "custom_prompts": selected_prompts,
        "render_format": render_format,
    }
    context.user_data["batch_state"] = "BATCH_SELECT_CATEGORY"

    try:
        await generate_batch_videos(update, context)
    except Exception as error:
        logging.error(f"[MarketVideo] Batch generation failed: {error}", exc_info=True)
        await context.bot.send_message(
            chat_id=chat_id,
            text=f"❌ Batch generation failed: {error}"
        )
        reset_batch_state(context)
        return

    await status_msg.edit_text(
        f"🚀 MarketPrompt pipeline for topic: *{topic}*\n\n"
        f"✅ Step 1/2: Batch videos generated\n"
        f"Step 2/2: Auto-uploading to YouTube...",
        parse_mode="Markdown"
    )

    videos = context.user_data.get("batch_data", {}).get("generated_videos", [])
    if not videos:
        await context.bot.send_message(
            chat_id=chat_id,
            text="❌ No videos were generated from market prompts."
        )
        reset_batch_state(context)
        return

    uploaded = 0
    scheduled_slots = get_next_youtube_publish_schedule(len(videos))
    batch_data = context.user_data.get("batch_data", {})
    display_topic = batch_data.get("display_topic") or batch_data.get("autopump_topic") or topic

    for item in videos:
        index = item.get("index", 0)
        prompt = item.get("prompt", "")
        source_prompt = item.get("source_prompt", prompt)
        video_path = item.get("video_path", "")
        scheduled_publish_at = scheduled_slots[uploaded] if uploaded < len(scheduled_slots) else None

        if not video_path or not os.path.exists(video_path):
            logging.warning(f"[MarketVideo] Video {index} file missing: {video_path}")
            continue

        metadata = None
        try:
            metadata = generate_content(source_prompt)
        except Exception as metadata_error:
            logging.warning(f"[MarketVideo] Metadata generation failed for video {index}: {metadata_error}")

        title = (metadata or {}).get("title") or f"{topic} - Market Prompt Scene {index}"
        description = (metadata or {}).get("description") or f"Topic: {topic}\nPrompt: {source_prompt}"
        tags = (metadata or {}).get("hashtags") or f"{topic}, ambient, cinematic"

        await context.bot.send_message(
            chat_id=chat_id,
            text=f"📤 Uploading video {index}/{len(videos)}: {title[:60]}..."
        )

        url = await upload_to_youtube_async(
            chat_id,
            context,
            video_path,
            title,
            description,
            tags,
            "private",
            scheduled_publish_at=scheduled_publish_at,
            analytics_prompt=source_prompt,
            analytics_category=display_topic,
            analytics_style=CURRENT_QUALITY_STYLE,
        )
        if url:
            uploaded += 1

    await context.bot.send_message(
        chat_id=chat_id,
        text=(
            f"✅ **MarketPrompt Complete!**\n\n"
            f"Topic: *{topic}*\n"
            f"Format: *{RENDER_FORMATS[render_format]['label']}*\n"
            f"Quality: *{quality_label}*\n"
            f"Generated & Scheduled: *{uploaded}/{target_count}* videos\n"
            f"Source: *latest /market prompts*"
        ),
        parse_mode="Markdown"
    )

    reset_batch_state(context)


async def autopump_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Fully automated closed-loop: market research → generate batch → upload to YouTube → track performance."""
    if not context.args:
        await update.message.reply_text(
            "Usage: /autopump <topic> [count]\n"
            "Examples:\n"
            "  /autopump rainy ambience\n"
            "  /autopump romantic couple 1\n\n"
            "This command will:\n"
            "1. Research winning videos on your topic\n"
            "2. Generate a batch of videos from top prompt ideas\n"
            "3. Auto-upload all videos to YouTube\n"
            "4. Track performance metrics\n\n"
            "Check /insights in 24h to see how they perform!"
        )
        return

    if context.user_data.get("batch_active"):
        await update.message.reply_text(
            "⚠️ A batch is already running. Please wait for it to complete."
        )
        return

    target_count = 1
    args = list(context.args)
    if args and args[-1].isdigit():
        target_count = int(args[-1])
        args = args[:-1]

    if target_count < 1 or target_count > 10:
        await update.message.reply_text("❌ Invalid count. Use a number between 1 and 10.")
        return

    topic = " ".join(args).strip()
    if not topic:
        await update.message.reply_text(
            "Usage: /autopump <topic> [count]\n"
            "Example: /autopump romantic couple 1"
        )
        return

    status_msg = await update.message.reply_text(
        f"🚀 Autopump starting for topic: *{topic}*\n\n"
        "Step 1/3: Analyzing competitor market data...",
        parse_mode="Markdown"
    )

    reset_batch_state(context)
    context.user_data["batch_active"] = True
    chat_id = update.effective_chat.id

    def run_market_scan() -> dict:
        return analyze_competitor_topic(query=topic, max_results=15, days_back=30)

    try:
        # Step 1: Market research
        report = await asyncio.get_event_loop().run_in_executor(None, run_market_scan)
    except Exception as error:
        logging.error(f"[Autopump] Market scan failed: {error}", exc_info=True)
        await status_msg.edit_text(f"❌ Market scan failed: {error}")
        reset_batch_state(context)
        return

    if report.get("error"):
        await status_msg.edit_text(f"❌ Market scan failed: {report.get('error')}")
        reset_batch_state(context)
        return

    prompt_ideas = report.get("prompt_ideas", [])
    top_keywords = report.get("top_keywords", [])
    summary = report.get("summary", "")
    provider = "ollama"

    if not prompt_ideas:
        # Fallback: keep autopump running even when market scan has no usable ideas.
        prompt_ideas = [
            f"{topic}, bright vibrant colors, dreamy glow, aesthetic ambient mood, smooth cinematic camera drift, social-first visual hook",
            f"{topic}, polished reels-style atmosphere, saturated color-rich grading, immersive depth, calming but visually striking progression",
            f"{topic}, premium ambient scene, luminous highlights, soft bloom, elegant motion, scroll-stopping aesthetic composition",
        ]
        await status_msg.edit_text(
            f"⚠️ Market scan returned no strong prompt ideas for *{topic}*.\n"
            "Using smart fallback prompts and continuing generation...",
            parse_mode="Markdown"
        )

    if prompt_ideas:
        await status_msg.edit_text(
            f"🚀 Autopump starting for topic: *{topic}*\n\n"
            "Step 1/3: ✅ Market analysis complete\n"
            f"Refining ranked prompts with *{provider}*...",
            parse_mode="Markdown"
        )
        prompt_ideas = refine_market_prompt_ideas_with_provider(topic, prompt_ideas, provider)

    # Use the best prompt idea (first one is highest quality)
    best_prompt = prompt_ideas[0]
    render_format = context.user_data.get("render_format", CURRENT_RENDER_FORMAT)
    if render_format not in RENDER_FORMATS:
        render_format = CURRENT_RENDER_FORMAT
    batch_quality = context.user_data.get("batch_quality", BATCH_DEFAULT_QUALITY)
    if batch_quality not in BATCH_QUALITY_PRESETS:
        batch_quality = BATCH_DEFAULT_QUALITY
    quality_label = batch_quality.upper()
    subject_mode = context.user_data.get("ambient_subject_mode", CURRENT_AMBIENT_SUBJECT_MODE)
    if subject_mode not in AMBIENT_SUBJECT_MODES:
        subject_mode = CURRENT_AMBIENT_SUBJECT_MODE
    look_mode = context.user_data.get("ambient_look_mode", CURRENT_AMBIENT_LOOK_MODE)
    if look_mode not in AMBIENT_LOOK_MODES:
        look_mode = CURRENT_AMBIENT_LOOK_MODE
    keywords_str = ", ".join([word for word, _ in top_keywords[:6]]) if top_keywords else topic

    await status_msg.edit_text(
        f"🚀 Autopump starting for topic: *{topic}*\n\n"
        f"Step 1/3: ✅ Market analysis complete\n"
        f"Top keywords: {keywords_str[:100]}\n\n"
        f"Step 2/3: Generating {target_count} batch video(s)...\n"
        f"Format: *{RENDER_FORMATS[render_format]['label']}*\n"
        f"Quality: *{quality_label}*\n"
        f"Subject Mode: *{subject_mode}*\n"
        f"Look Mode: *{look_mode}*",
        parse_mode="Markdown"
    )

    # Step 2: Set up batch data and trigger generation
    # Keep a valid ambient render category while letting the market research drive prompts.
    category = "Golden_Hour"
    context.user_data["batch_data"] = {
        "category": category,
        "display_topic": topic,
        "count": target_count,
        "quality": batch_quality,
        "subject_mode": subject_mode,
        "look_mode": look_mode,
        "style_variation_seed": random.randint(1, 2_147_483_647),
        "generated_videos": [],
        "autopump_mode": True,
        "autopump_topic": topic,
        "autopump_prompt": best_prompt,
        "custom_prompts": prompt_ideas,
        "render_format": render_format,
    }
    context.user_data["batch_state"] = "BATCH_SELECT_CATEGORY"

    # Create a temporary update object for batch generation
    try:
        await generate_batch_videos(update, context)
    except Exception as error:
        logging.error(f"[Autopump] Batch generation failed: {error}", exc_info=True)
        await context.bot.send_message(
            chat_id=chat_id,
            text=f"❌ Batch generation failed: {error}"
        )
        reset_batch_state(context)
        return

    # Step 3: Auto-upload (triggered by generate_batch_videos completion)
    await status_msg.edit_text(
        f"🚀 Autopump for topic: *{topic}*\n\n"
        f"✅ Step 1: Market analysis complete\n"
        f"✅ Step 2: Batch videos generated\n"
        f"Step 3/3: Auto-uploading to YouTube...",
        parse_mode="Markdown"
    )

    # Get generated videos and upload them
    videos = context.user_data.get("batch_data", {}).get("generated_videos", [])
    if not videos:
        await context.bot.send_message(
            chat_id=chat_id,
            text="❌ No videos were generated during batch process."
        )
        reset_batch_state(context)
        return

    uploaded = 0
    scheduled_slots = get_next_youtube_publish_schedule(len(videos))
    batch_data = context.user_data.get("batch_data", {})
    display_topic = batch_data.get("display_topic") or batch_data.get("autopump_topic") or topic
    for item in videos:
        index = item.get("index", 0)
        prompt = item.get("prompt", "")
        source_prompt = item.get("source_prompt", prompt)
        video_path = item.get("video_path", "")
        scheduled_publish_at = scheduled_slots[uploaded] if uploaded < len(scheduled_slots) else None

        if not video_path or not os.path.exists(video_path):
            logging.warning(f"[Autopump] Video {index} file missing: {video_path}")
            continue

        # Generate metadata
        metadata = None
        try:
            metadata = generate_content(source_prompt)
        except Exception as metadata_error:
            logging.warning(f"[Autopump] Metadata generation failed for video {index}: {metadata_error}")

        title = (metadata or {}).get("title") or f"{topic} - Ambient Scene {index}"
        description = (metadata or {}).get("description") or f"Topic: {topic}\nPrompt: {source_prompt}"
        tags = (metadata or {}).get("hashtags") or f"{topic}, ambient, cinematic"

        await context.bot.send_message(
            chat_id=chat_id,
            text=f"📤 Uploading video {index}/{len(videos)}: {title[:60]}..."
        )

        url = await upload_to_youtube_async(
            chat_id,
            context,
            video_path,
            title,
            description,
            tags,
            "private",
            scheduled_publish_at=scheduled_publish_at,
            analytics_prompt=source_prompt,
            analytics_category=display_topic,
            analytics_style=CURRENT_QUALITY_STYLE,
        )
        if url:
            uploaded += 1

    # Final summary
    final_summary = (
        f"✅ **Autopump Complete!**\n\n"
        f"Topic: *{topic}*\n"
        f"Format: *{RENDER_FORMATS[render_format]['label']}*\n"
        f"Quality: *{quality_label}*\n"
        f"Generated & Scheduled: *{uploaded}/{target_count}* videos\n"
        f"Quality Profile: *{CURRENT_QUALITY_STYLE}*\n\n"
        f"💡 Next steps:\n"
        f"• Check /insights in 24h to see initial metrics\n"
        f"• Use /market {topic} to refine prompts based on latest data\n"
        f"• Run /autopump again for continuous content growth"
    )

    await context.bot.send_message(
        chat_id=chat_id,
        text=final_summary,
        parse_mode="Markdown"
    )

    context.user_data["batch_active"] = False
    context.user_data.pop("batch_data", None)
    context.user_data.pop("batch_state", None)


async def topics_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Manage saved topics for quick autopump access."""
    topics = load_topics()
    
    if not context.args:
        # Show current topics with UI
        lines = ["📚 **Saved Topics**\n"]
        
        if topics:
            lines.append(f"You have {len(topics)} saved topic(s):\n")
            for idx, topic in enumerate(topics, 1):
                lines.append(f"{idx}. {topic}")
            lines.append("")
            lines.append("Use /topics add <topic> to add a new topic")
            lines.append("Use /topics remove <topic> to remove a topic")
            lines.append("Use /autopump <topic> to run autopump on any topic")
        else:
            lines.append("No topics saved yet.\n")
            lines.append("Use /topics add <topic> to create your first saved topic")
        
        # Build keyboard with quick-launch buttons
        keyboard = []
        for topic in topics[:4]:  # Show up to 4 quick buttons
            keyboard.append([InlineKeyboardButton(f"🚀 {topic}", callback_data=f"quickpump_{topic[:20]}")])
        
        keyboard.append([InlineKeyboardButton("➕ Add Topic", callback_data="topic_add_prompt")])
        if topics:
            keyboard.append([InlineKeyboardButton("➖ Manage Topics", callback_data="topic_manage")])
        
        reply_markup = InlineKeyboardMarkup(keyboard)
        await update.message.reply_text("\n".join(lines), reply_markup=reply_markup, parse_mode="Markdown")
        return
    
    action = context.args[0].strip().lower()
    
    if action == "add":
        if len(context.args) < 2:
            await update.message.reply_text("Usage: /topics add <topic>\nExample: /topics add rainy ambience")
            return
        
        new_topic = " ".join(context.args[1:]).strip().lower()
        if add_topic(new_topic):
            await update.message.reply_text(f"✅ Topic added: *{new_topic}*\n\nRun /autopump {new_topic} to start!", parse_mode="Markdown")
        else:
            await update.message.reply_text(f"⚠️ Topic already exists or is invalid: *{new_topic}*", parse_mode="Markdown")
        return
    
    elif action == "remove":
        if len(context.args) < 2:
            await update.message.reply_text("Usage: /topics remove <topic>\nExample: /topics remove rainy ambience")
            return
        
        topic_to_remove = " ".join(context.args[1:]).strip().lower()
        if remove_topic(topic_to_remove):
            await update.message.reply_text(f"✅ Topic removed: *{topic_to_remove}*", parse_mode="Markdown")
        else:
            await update.message.reply_text(f"⚠️ Topic not found: *{topic_to_remove}*", parse_mode="Markdown")
        return
    
    elif action == "list":
        if not topics:
            await update.message.reply_text("No topics saved yet.\nUse /topics add <topic> to add one")
            return
        
        lines = ["📚 **Your Saved Topics:**\n"]
        for idx, topic in enumerate(topics, 1):
            lines.append(f"{idx}. {topic}")
        await update.message.reply_text("\n".join(lines), parse_mode="Markdown")
        return
    
    else:
        await update.message.reply_text(
            "Usage: /topics [add|remove|list]\n"
            "Examples:\n"
            "  /topics add rainy ambience\n"
            "  /topics remove rainy ambience\n"
            "  /topics list"
        )


async def topic_add_prompt_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Prompt user to add a new topic via inline keyboard."""
    query = update.callback_query
    await query.answer()
    await query.edit_message_text(
        "📝 Reply with the topic you want to add.\nExample: rainy ambience, forest wildlife, ocean waves"
    )
    context.user_data["awaiting_topic_input"] = "add"


async def topic_manage_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show UI to manage (remove) existing topics."""
    query = update.callback_query
    await query.answer()
    
    topics = load_topics()
    if not topics:
        await query.edit_message_text("No topics to manage.")
        return
    
    keyboard = []
    for topic in topics:
        # Truncate long topic names for button display
        display_name = topic[:25] if len(topic) <= 25 else topic[:22] + "..."
        keyboard.append([InlineKeyboardButton(f"❌ {display_name}", callback_data=f"topic_remove_{topic[:30]}")])
    
    keyboard.append([InlineKeyboardButton("« Back", callback_data="topic_back")])
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    await query.edit_message_text(
        "Select a topic to remove:\n(Click the ❌ button next to it)",
        reply_markup=reply_markup
    )


async def topic_remove_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Remove a topic from the list."""
    query = update.callback_query
    await query.answer()
    
    # Extract topic from callback data: topic_remove_{topic}
    topic = query.data.replace("topic_remove_", "").strip().lower()
    
    if remove_topic(topic):
        await query.edit_message_text(
            f"✅ Topic removed: *{topic}*\n\nUse /topics to manage more.",
            parse_mode="Markdown"
        )
    else:
        await query.edit_message_text(f"⚠️ Could not remove topic: {topic}")


async def topic_back_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Go back to topics list."""
    query = update.callback_query
    await query.answer()
    
    topics = load_topics()
    lines = ["📚 **Saved Topics**\n"]
    
    if topics:
        lines.append(f"You have {len(topics)} saved topic(s):\n")
        for idx, topic in enumerate(topics, 1):
            lines.append(f"{idx}. {topic}")
    
    keyboard = []
    for topic in topics[:4]:
        keyboard.append([InlineKeyboardButton(f"🚀 {topic}", callback_data=f"quickpump_{topic[:20]}")])
    
    keyboard.append([InlineKeyboardButton("➕ Add Topic", callback_data="topic_add_prompt")])
    if topics:
        keyboard.append([InlineKeyboardButton("➖ Manage Topics", callback_data="topic_manage")])
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    await query.edit_message_text("\n".join(lines), reply_markup=reply_markup, parse_mode="Markdown")


async def quickpump_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Quick-launch autopump on a saved topic."""
    query = update.callback_query
    await query.answer()
    
    # Extract topic from callback data: quickpump_{topic}
    topic = query.data.replace("quickpump_", "").strip()
    
    # Close the message
    await query.edit_message_text(f"🚀 Starting autopump for: *{topic}*\n\nProcessing...", parse_mode="Markdown")
    
    # Temporarily inject args for callback-driven autopump and restore immediately after.
    original_args = list(getattr(context, "args", []) or [])
    try:
        context.args = topic.split()
        await autopump_command(update, context)
    finally:
        context.args = original_args


async def handle_topic_text_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle user text input when awaiting topic name."""
    if context.user_data.get("awaiting_topic_input") == "add":
        topic = update.message.text.strip().lower()
        context.user_data.pop("awaiting_topic_input", None)
        
        if add_topic(topic):
            await update.message.reply_text(
                f"✅ Topic added: *{topic}*\n\n"
                f"Run /autopump {topic} to start!",
                parse_mode="Markdown"
            )
        else:
            await update.message.reply_text(
                f"⚠️ Topic already exists or is invalid: *{topic}*",
                parse_mode="Markdown"
            )


async def manual_strict_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Toggle strict dialogue-integrity guard for manual mode."""
    current = bool(context.user_data.get("manual_strict", False))

    if not context.args:
        await update.message.reply_text(
            f"🔒 Manual strict mode is currently: *{'ON' if current else 'OFF'}*\n"
            "Use `/manualstrict on` to fail when Ollama alters dialogue.\n"
            "Use `/manualstrict off` for soft-guard auto-correction.",
            parse_mode="Markdown",
        )
        return

    value = context.args[0].strip().lower()
    if value not in {"on", "off"}:
        await update.message.reply_text("❌ Use `/manualstrict on` or `/manualstrict off`", parse_mode="Markdown")
        return

    context.user_data["manual_strict"] = value == "on"
    await update.message.reply_text(
        f"✅ Manual strict mode set to *{'ON' if value == 'on' else 'OFF'}*",
        parse_mode="Markdown",
    )


async def stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        nvmlInit()
        handle = nvmlDeviceGetHandleByIndex(0)
        gpu_name = nvmlDeviceGetName(handle)
        gpu_temp = nvmlDeviceGetTemperature(handle, NVML_TEMPERATURE_GPU)
        power_draw = nvmlDeviceGetPowerUsage(handle) / 1000
        util_rates = nvmlDeviceGetUtilizationRates(handle)
        mem_info = nvmlDeviceGetMemoryInfo(handle)
        nvmlShutdown()

        cpu_percent = psutil.cpu_percent(interval=1)
        cpu_freq = psutil.cpu_freq()
        cpu_cores = psutil.cpu_count(logical=True)
        ram = psutil.virtual_memory()
        disk_c = psutil.disk_usage("C:/")
        disk_d = psutil.disk_usage("D:/")

        msg = (
            f"💻 **System Vitals**\n\n"
            f"🔥 **GPU ({gpu_name})**\n"
            f"- Temp: {gpu_temp}°C\n"
            f"- Usage: {util_rates.gpu}%\n"
            f"- Power: {power_draw:.1f}W\n"
            f"- VRAM: {mem_info.used / 1024**3:.1f}GB / {mem_info.total / 1024**3:.1f}GB\n\n"
            f"🧠 **CPU ({cpu_cores} cores)**\n"
            f"- Usage: {cpu_percent}%\n"
            f"- Frequency: {cpu_freq.current:.0f} MHz\n\n"
            f"💾 **RAM**\n"
            f"- Usage: {ram.percent}%\n"
            f"- Used: {ram.used / 1024**3:.1f}GB / {ram.total / 1024**3:.1f}GB\n\n"
            f"💽 **Disk**\n"
            f"- C: {disk_c.percent}% used ({disk_c.free / 1024**3:.1f}GB free)\n"
            f"- D: {disk_d.percent}% used ({disk_d.free / 1024**3:.1f}GB free)"
        )
        await update.message.reply_text(msg, parse_mode="Markdown")
    except Exception as error:
        await update.message.reply_text(f"❌ Error fetching vitals: {error}")


async def growth_audit_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Run the YouTube growth audit on demand and send the report to Telegram."""
    if ADMIN_CHAT_ID and update.effective_chat and update.effective_chat.id != ADMIN_CHAT_ID:
        await update.message.reply_text("❌ This command is restricted to the configured admin chat.")
        return

    await update.message.reply_text("📊 Running the YouTube growth audit...")

    try:
        youtube_client = await asyncio.get_event_loop().run_in_executor(
            None,
            lambda: get_authenticated_service(token_path=YOUTUBE_UPLOAD_TOKEN_PATH),
        )
        if not youtube_client:
            await update.message.reply_text("❌ Could not authenticate with YouTube.")
            return

        result = await asyncio.get_event_loop().run_in_executor(
            None,
            lambda: send_growth_audit_to_telegram(
                youtube_client,
                channel_id=YOUTUBE_GROWTH_AUDIT_CHANNEL_ID or None,
                telegram_chat_id=update.effective_chat.id,
            ),
        )

        if result:
            await update.message.reply_text("✅ Growth audit sent.")
        else:
            await update.message.reply_text("⚠️ Growth audit failed. Check the bot logs.")
    except Exception as error:
        logging.warning(f"[Analytics] Manual growth audit failed: {error}")
        await update.message.reply_text("❌ Growth audit failed. Check the bot logs.")


async def growth_details_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Return the growth audit as an LLM-ready brief directly in Telegram."""
    if ADMIN_CHAT_ID and update.effective_chat and update.effective_chat.id != ADMIN_CHAT_ID:
        await update.message.reply_text("❌ This command is restricted to the configured admin chat.")
        return

    await update.message.reply_text("📄 Building your LLM-ready growth brief...")

    try:
        youtube_client = await asyncio.get_event_loop().run_in_executor(
            None,
            lambda: get_authenticated_service(token_path=YOUTUBE_UPLOAD_TOKEN_PATH),
        )
        if not youtube_client:
            await update.message.reply_text("❌ Could not authenticate with YouTube.")
            return

        report = await asyncio.get_event_loop().run_in_executor(
            None,
            lambda: send_growth_audit_to_telegram(
                youtube_client,
                channel_id=YOUTUBE_GROWTH_AUDIT_CHANNEL_ID or None,
                telegram_chat_id=update.effective_chat.id,
                post_to_telegram=False,
            ),
        )

        if not report:
            await update.message.reply_text("⚠️ Could not build the growth brief. Check the bot logs.")
            return

        lines = report.splitlines()
        summary_lines = []
        for line in lines[:14]:
            summary_lines.append(line.replace("*", "").replace("`", ""))
        summary_lines.append("")
        summary_lines.append("Full report attached as a .txt file for copy/paste into an LLM prompt.")

        await update.message.reply_text("\n".join(summary_lines))

        report_bytes = BytesIO(report.encode("utf-8"))
        report_name = f"growth_brief_{YOUTUBE_GROWTH_AUDIT_CHANNEL_ID or 'channel'}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
        report_bytes.name = report_name
        await context.bot.send_document(
            chat_id=update.effective_chat.id,
            document=InputFile(report_bytes, filename=report_name),
            caption="Full growth brief",
        )
    except Exception as error:
        logging.warning(f"[Analytics] Growth details failed: {error}")
        await update.message.reply_text("❌ Growth details failed. Check the bot logs.")


async def growth_audit_job(context: ContextTypes.DEFAULT_TYPE):
    """Weekly scheduled growth audit that sends the report to the configured Telegram chat."""
    try:
        youtube_client = await asyncio.get_event_loop().run_in_executor(
            None,
            lambda: get_authenticated_service(token_path=YOUTUBE_UPLOAD_TOKEN_PATH),
        )
        if not youtube_client:
            logging.warning("[Analytics] Weekly growth audit skipped because YouTube authentication failed.")
            return

        await asyncio.get_event_loop().run_in_executor(
            None,
            lambda: send_growth_audit_to_telegram(
                youtube_client,
                channel_id=YOUTUBE_GROWTH_AUDIT_CHANNEL_ID or None,
                telegram_chat_id=YOUTUBE_GROWTH_AUDIT_CHAT_ID or ADMIN_CHAT_ID,
            ),
        )
    except Exception as error:
        logging.warning(f"[Analytics] Weekly growth audit failed: {error}")


async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Handle video uploads for YouTube upload flow
    if context.user_data.get("upload_active"):
        upload_state = context.user_data.get("upload_state")

        if upload_state == UPLOAD_AWAITING_VIDEO:
            if not update.message.video and not update.message.document:
                await update.message.reply_text(
                    "❌ Please send a video file (.mp4, .mov, .webm)."
                )
                return

            try:
                # Get file from either video or document
                file_obj = None
                if update.message.video:
                    file_obj = await update.message.video.get_file()
                    video_name = f"upload_{update.message.from_user.id}_{int(time.time())}.mp4"
                elif update.message.document:
                    file_obj = await update.message.document.get_file()
                    video_name = update.message.document.file_name or f"upload_{update.message.from_user.id}_{int(time.time())}"

                if not file_obj:
                    await update.message.reply_text("❌ Could not download video file.")
                    return

                # Create uploads directory if needed
                uploads_dir = os.path.join(os.getcwd(), "uploads")
                os.makedirs(uploads_dir, exist_ok=True)
                video_path = os.path.join(uploads_dir, video_name)

                # Download the file
                await file_obj.download_to_drive(video_path)

                # Store in upload data
                upload_data = context.user_data.get("upload_data", {})
                upload_data["video_name"] = video_name
                upload_data["video_path"] = video_path
                context.user_data["upload_data"] = upload_data

                # Move to next step
                context.user_data["upload_state"] = UPLOAD_AWAITING_TITLE
                await update.message.reply_text(
                    f"✅ Video received: `{video_name}`\n\n"
                    f"📌 Title of your video?",
                    parse_mode="Markdown"
                )
                return

            except Exception as error:
                logging.error(f"[Upload] Video download error: {error}", exc_info=True)
                await update.message.reply_text(f"❌ Failed to download video: {error}")
                return
        else:
            await update.message.reply_text(
                "⏳ Currently waiting for text input. Please continue with the upload process."
            )
            return

    # Handle photos for video generation wizard
    if not update.message.photo:
        await update.message.reply_text("📸 Please send a photo with a caption.")
        return

    if context.user_data.get("wizard_active"):
        step = context.user_data.get("wizard_step")
        if step != WIZARD_STEPS["image"]:
            await update.message.reply_text("Image already received. Please continue with the next text step.")
            return

        user_id = update.message.from_user.id
        image_name = f"wizard_{user_id}_{int(time.time())}.png"
        image_path = os.path.join(COMFY_INPUT_PATH, image_name)
        try:
            photo_file = await update.message.photo[-1].get_file()
            await photo_file.download_to_drive(image_path)
            wizard_data = context.user_data.setdefault("wizard_data", {})
            wizard_data["image_name"] = image_name
            context.user_data["wizard_step"] = WIZARD_STEPS["prompt"]
            await update.message.reply_text(
                "✅ Image received.\n"
                "Step 3/6: Send your story prompt/dialogue text."
            )
        except Exception as error:
            await update.message.reply_text(f"❌ Failed to save image: {error}")
        return

    user_id = update.message.from_user.id
    workflow_filename = context.user_data.get("workflow_file", I2V_WORKFLOW_FILE)
    workflow_path = os.path.join(WORKFLOW_API_PATH, workflow_filename)

    if not os.path.exists(workflow_path):
        await update.message.reply_text(f"❌ Workflow file not found: `{workflow_filename}`", parse_mode="Markdown")
        return

    raw_caption = update.message.caption if update.message.caption else "A person talking to camera."
    status_msg = await update.message.reply_text(f"⏳ Using `{workflow_filename}`...", parse_mode="Markdown")
    prompt_mode = context.user_data.get("prompt_mode", "auto")

    try:
        photo_file = await update.message.photo[-1].get_file()
        image_name = f"tg_{user_id}.png"
        image_path = os.path.join(COMFY_INPUT_PATH, image_name)
        await photo_file.download_to_drive(image_path)
        logging.info(f"[Telegram] Image downloaded: {image_path}")
    except Exception as error:
        await status_msg.edit_text(f"❌ Download failed: {error}")
        return

    logging.info(f"[Telegram] Request received | user_id={user_id} | workflow={workflow_filename}")
    logging.info(f"[Telegram] Caption received: {raw_caption}")
    logging.info(f"[Prompt] Mode selected: {prompt_mode}")

    if prompt_mode == "manual":
        final_complex_prompt = raw_caption.strip() if raw_caption.strip() else "A person talking to camera."
        await status_msg.edit_text("📝 Manual mode: using your caption as-is")
        logging.info(f"[Prompt] Manual mode prompt (as-is): {final_complex_prompt}")
    elif prompt_mode == "hybrid":
        final_complex_prompt = await build_hybrid_prompt(raw_caption, status_msg, image_path=image_path)
    else:
        final_complex_prompt = await build_dynamic_prompt(raw_caption, status_msg, image_path=image_path)

    logging.info(f"[Prompt] Prompt selected for node 267:266: {final_complex_prompt}")

    structured_prompt = ensure_comfy_structured_prompt(final_complex_prompt)
    logging.info(f"[Prompt] Structured prompt selected for ComfyUI: {structured_prompt}")

    prompt_preview = structured_prompt
    if len(prompt_preview) > 1400:
        prompt_preview = prompt_preview[:1400] + " ...[truncated]"
    await status_msg.edit_text(
        f"📝 Final prompt ({prompt_mode} mode):\n\n{prompt_preview}\n\n⏳ Queuing render..."
    )

    try:
        with open(workflow_path, "r", encoding="utf-8") as workflow_file:
            workflow = json.load(workflow_file)

        _set_workflow_image_input(workflow, image_name)
        _set_workflow_primary_prompt(workflow, structured_prompt)

        # Apply anti-singing negative prompt to prevent singing audio
        if "267:247" in workflow and "inputs" in workflow["267:247"]:
            negative_prompt = get_anti_singing_negative_prompt()
            workflow["267:247"]["inputs"]["text"] = negative_prompt
            logging.info(f"[ComfyUI] Negative prompt (node 267:247): {negative_prompt}")

        # Critical: preserve exact dialogue by bypassing TextGenerateLTX2Prompt rewrite stage.
        # Feed final prompt directly to CLIP Text Encode so Audio Dialogue remains verbatim.
        if "267:240" in workflow and "inputs" in workflow["267:240"]:
            workflow["267:240"]["inputs"]["text"] = structured_prompt
            logging.info("[ComfyUI] Dialogue route: direct text injection to node 267:240 (rewrite bypass enabled)")
            logging.info(f"[ComfyUI] Positive prompt (node 267:240): {structured_prompt}")
        # Keep 267:266 updated for compatibility/preview nodes in the workflow.
        if "267:274" in workflow and "inputs" in workflow["267:274"]:
            workflow["267:274"]["inputs"]["sampling_mode"] = "off"
            logging.info("[ComfyUI] TextGenerateLTX2Prompt sampling_mode=off (DISABLED rewriting)")
        logging.info("[ComfyUI] Injected workflow inputs via dynamic node detection")

        response = requests.post(f"{COMFY_URL}/prompt", data=json.dumps({"prompt": workflow}), timeout=30)
        response.raise_for_status()
        payload = response.json()
        prompt_id = payload.get("prompt_id")

        if not prompt_id:
            await status_msg.edit_text(f"❌ Error queuing prompt: `{payload}`", parse_mode="Markdown")
            return

        ACTIVE_PROMPT_IDS.add(prompt_id)
        logging.info(f"[ComfyUI] Queued prompt | prompt_id={prompt_id}")
        await status_msg.edit_text(f"🚀 Render ID: `{prompt_id[:8]}` started...", parse_mode="Markdown")
        await poll_for_completion(prompt_id, update, status_msg, context)
    except Exception as error:
        logging.error(f"[ComfyUI] Queue/trigger failure: {error}", exc_info=True)
        await status_msg.edit_text(f"❌ System Error: `{error}`", parse_mode="Markdown")


async def poll_for_completion(prompt_id, update, status_msg, context):
    history_url = f"{COMFY_URL}/history/{prompt_id}"
    user_id = update.message.from_user.id
    logging.info(f"[ComfyUI] Polling started | prompt_id={prompt_id}")

    for attempt in range(120):
        await asyncio.sleep(15)
        try:
            response = requests.get(history_url, timeout=15).json()
            if prompt_id in response:
                outputs = response[prompt_id].get("outputs", {})
                video_filename = None

                for _, output_data in outputs.items():
                    key = "gifs" if "gifs" in output_data else "images" if "images" in output_data else None
                    if key and output_data[key]:
                        video_filename = output_data[key][0].get("filename")
                        break

                if not video_filename:
                    await status_msg.edit_text("⚠️ Render finished but no output file found.")
                    ACTIVE_PROMPT_IDS.discard(prompt_id)
                    return

                video_path = os.path.join(COMFY_OUTPUT_PATH, video_filename)
                logging.info(f"[ComfyUI] Output ready: {video_path}")
                ACTIVE_PROMPT_IDS.discard(prompt_id)
                try:
                    try:
                        await status_msg.edit_text("✅ Render finished. Uploading video...")
                    except BadRequest as edit_error:
                        if "Message is not modified" not in str(edit_error):
                            raise

                    with open(video_path, "rb") as video_file:
                        await update.message.reply_video(
                            video=video_file,
                            caption="Done! Your generation is ready.",
                            read_timeout=600,
                            write_timeout=600,
                            connect_timeout=120,
                        )

                    try:
                        await status_msg.delete()
                    except Exception:
                        pass

                    logging.info(f"[Telegram] Response delivered | user_id={user_id} | prompt_id={prompt_id}")

                    # Ask user if they want to upload to YouTube
                    wizard_prompt = context.user_data.get("wizard_data", {}).get("prompt", "")
                    context.user_data["integrated_upload_active"] = True
                    context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_CONFIRM
                    context.user_data["integrated_upload_data"] = {
                        "video_path": video_path,
                        "prompt": wizard_prompt,
                    }
                    await update.message.reply_text(
                        "📤 Would you like to upload this video to YouTube?\n"
                        "Reply: `yes` or `no`",
                        parse_mode="Markdown"
                    )
                except (TimedOut, NetworkError) as send_error:
                    logging.warning(f"[Telegram] Video upload timeout/network issue | prompt_id={prompt_id} | {send_error}")
                    await update.message.reply_text(
                        "⚠️ Render is finished, but upload timed out. Please try `/status` and request resend."
                    )
                except Exception as send_error:
                    logging.error(f"[Telegram] Video upload failed | prompt_id={prompt_id} | {send_error}", exc_info=True)
                    await update.message.reply_text(
                        "⚠️ Render completed, but I could not upload the video automatically."
                    )
                return

            logging.debug(f"[ComfyUI] Waiting... poll={attempt + 1}/120 | prompt_id={prompt_id}")
        except Exception as error:
            logging.warning(f"[ComfyUI] Poll error | prompt_id={prompt_id} | {error}")

    ACTIVE_PROMPT_IDS.discard(prompt_id)
    await status_msg.edit_text("⚠️ Timeout: Render taking too long.")
    logging.warning(f"[ComfyUI] Poll timeout | prompt_id={prompt_id}")


# --- 5. BACKGROUND ALERTS ---
def get_cpu_temperature():
    """Get CPU temperature from system. Returns None if unavailable."""
    try:
        temps = psutil.sensors_temperatures()
        if not temps:
            return None

        # Try common CPU temperature sensor names
        for sensor_name in ['coretemp', 'k10temp', 'zenpower', 'acpitz']:
            if sensor_name in temps:
                return temps[sensor_name][0].current

        # If no specific sensor found, try the first one
        first_sensor = next(iter(temps.values()), None)
        if first_sensor:
            return first_sensor[0].current
        return None
    except Exception as e:
        logging.debug(f"Could not get CPU temperature: {e}")
        return None


async def check_vitals_and_alert(context: ContextTypes.DEFAULT_TYPE):
    if not ADMIN_CHAT_ID:
        return

    try:
        nvmlInit()
        handle = nvmlDeviceGetHandleByIndex(0)
        gpu_temp = nvmlDeviceGetTemperature(handle, NVML_TEMPERATURE_GPU)
        nvmlShutdown()

        cpu_temp = get_cpu_temperature()

        vitals = {
            "gpu_temp": gpu_temp,
            "cpu_usage": psutil.cpu_percent(interval=1),
            "ram_usage": psutil.virtual_memory().percent,
            "disk_usage_c": psutil.disk_usage("C:/").percent,
            "disk_usage_d": psutil.disk_usage("D:/").percent,
        }

        if cpu_temp is not None:
            vitals["cpu_temp"] = cpu_temp

        for key, value in vitals.items():
            if value >= THRESHOLDS[key] and not alert_state[key]:
                unit = "°C" if "temp" in key else "%"
                await context.bot.send_message(
                    chat_id=ADMIN_CHAT_ID,
                    text=(
                        "🚨 **Temperature Alert**\n"
                        f"Metric: **{key.replace('_', ' ').title()}**\n"
                        f"Current: **{value}{unit}**\n"
                        f"Threshold: **{THRESHOLDS[key]}{unit}**"
                    ),
                    parse_mode="Markdown",
                )
                alert_state[key] = True
            elif value < THRESHOLDS[key] and alert_state[key]:
                await context.bot.send_message(
                    chat_id=ADMIN_CHAT_ID,
                    text=f"✅ **Alert Resolved**\n{key.replace('_', ' ').title()} back to normal.",
                    parse_mode="Markdown",
                )
                alert_state[key] = False
    except Exception as error:
        logging.warning(f"[Alerts] Check failed: {error}")


async def on_startup_main(app: ApplicationBuilder) -> None:
    me = await app.bot.get_me()
    logging.info(f"[Telegram] Main bot identity: @{me.username} (id={me.id})")
    logging.info(f"[Telegram] Admin chat id: {ADMIN_CHAT_ID}")


async def upload_to_youtube_async(
    chat_id,
    context,
    video_path,
    title,
    description,
    tags,
    privacy='private',
    thumbnail_path=None,
    scheduled_publish_at=None,
    analytics_prompt='',
    analytics_category='',
    analytics_style='',
    token_path=None,
):
    """Upload video to YouTube asynchronously in background."""
    try:
        youtube_client = await asyncio.get_event_loop().run_in_executor(
            None,
            lambda: get_authenticated_service(token_path=token_path or YOUTUBE_UPLOAD_TOKEN_PATH),
        )

        if not youtube_client:
            await context.bot.send_message(
                chat_id=chat_id,
                text="❌ YouTube authentication failed. Check your token and client secret files."
            )
            return None

        # Call sync function in executor to avoid blocking the bot
        url = await asyncio.get_event_loop().run_in_executor(
            None,
            lambda: upload_to_youtube(
                video_path,
                title,
                description,
                tags,
                privacy,
                thumbnail_path,
                youtube_client=youtube_client,
                scheduled_publish_at=scheduled_publish_at,
            )
        )

        if url:
            try:
                ensure_db(PERFORMANCE_DB_PATH)
                tag_text = tags if isinstance(tags, str) else ", ".join(tags or [])
                record_upload(
                    platform="youtube",
                    url=url,
                    title=title,
                    prompt=analytics_prompt,
                    category=analytics_category,
                    style=analytics_style,
                    tags=tag_text,
                    db_path=PERFORMANCE_DB_PATH,
                )
            except Exception as tracking_error:
                logging.warning(f"[Insights] Failed to record upload analytics: {tracking_error}")

            if scheduled_publish_at:
                publish_text = scheduled_publish_at.strftime("%Y-%m-%d %H:%M %Z") if isinstance(scheduled_publish_at, datetime) else str(scheduled_publish_at)
                result = (
                    f"✅ Upload Scheduled!\n\n"
                    f"URL: {url}\n"
                    f"Release: {publish_text}\n"
                    f"Mode: scheduled public release\n\n"
                    f"YouTube keeps scheduled uploads private until the release time.\n"
                    f"You can see them now in YouTube Studio > Content > Scheduled."
                )
            else:
                result = (
                    f"✅ Upload Successful!\n\n"
                    f"URL: {url}\n"
                    f"Privacy: {privacy.upper()}\n\n"
                    f"Video uploaded as {privacy}. "
                    f"You can change visibility in YouTube Studio."
                )
            await context.bot.send_message(chat_id=chat_id, text=result)

            try:
                await asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: send_growth_audit_to_telegram(
                        youtube_client,
                        channel_id=YOUTUBE_GROWTH_AUDIT_CHANNEL_ID or None,
                        telegram_chat_id=chat_id,
                    ),
                )
            except Exception as audit_error:
                logging.warning(f"[Analytics] Growth audit failed after upload: {audit_error}")

            return url
        else:
            await context.bot.send_message(
                chat_id=chat_id,
                text="❌ Upload failed. Check logs and try again."
            )
            return None
    except Exception as e:
        logging.error(f"[Upload] YouTube upload error: {e}", exc_info=True)
        await context.bot.send_message(
            chat_id=chat_id,
            text=f"❌ Upload failed: {str(e)}"
        )
        return None


# --- 6. MAIN ---
async def handle_integrated_youtube_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle the 'Yes' or 'No' response for the integrated YouTube upload."""
    query = update.callback_query
    await query.answer()

    if query.data == "integrated_youtube_yes":
        # Transition to the next state to start the upload process
        context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_TITLE
        
        # Acknowledge and ask for the title
        await query.edit_message_text(text="Great! Let's get this video on YouTube.")
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text="First, what should the video title be?"
        )

    elif query.data == "integrated_youtube_no":
        # User declined, so we clean up
        await query.edit_message_text(text="Okay, I won't upload it to YouTube. You can always use the /upload command later.")
        context.user_data.pop("integrated_upload_active", None)
        context.user_data.pop("integrated_upload_state", None)
        context.user_data.pop("integrated_upload_data", None)

async def handle_integrated_youtube_metadata_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handles the user's choice on using auto-generated metadata."""
    query = update.callback_query
    await query.answer()

    if query.data == "integrated_youtube_meta_accept":
        # User accepted metadata, ask for privacy settings
        context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_PRIVACY
        
        keyboard = [
            [InlineKeyboardButton("Public", callback_data="privacy_public")],
            [InlineKeyboardButton("Private", callback_data="privacy_private")],
            [InlineKeyboardButton("Unlisted", callback_data="privacy_unlisted")],
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)

        await query.edit_message_text(
            text="✅ Metadata confirmed.\n\n"
                 "Next, choose the privacy setting for your video.",
            reply_markup=reply_markup
        )

    elif query.data == "integrated_youtube_meta_reject":
        # User wants to enter metadata manually, start with the title
        context.user_data["integrated_upload_state"] = INTEGRATED_YOUTUBE_TITLE
        await query.edit_message_text(text="Okay, let's enter the details manually.")
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text="First, what should the video title be?"
        )


if __name__ == "__main__":
    logging.info("OpenClaw Bridge is starting...")
    if not ensure_single_instance():
        logging.error(
            f"Another bot instance is already running on this machine (lock port {BOT_INSTANCE_LOCK_PORT}). "
            "Stop the existing process before starting a new one."
        )
        sys.exit(1)

    websocket_thread = threading.Thread(target=listen_to_comfyui_websocket, daemon=True)
    websocket_thread.start()
    logging.info("[ComfyUI-WS] Listener thread started")

    ensure_db(PERFORMANCE_DB_PATH)

    # Set higher timeouts for uplaoding large files
    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .connect_timeout(30)
        .read_timeout(300)
        .write_timeout(300)
        .build()
    )

    command_handlers = {
        "start": start,
        "help": help_command,
        "begin": begin_command,
        "upload": upload_command,
        "cancel": cancel_command,
        "pipeline": pipeline_command,
        "workflows": workflows_command,
        "mode": mode_command,
        "provider": provider_command,
        "format": format_command,
        "style": style_command,
        "batchquality": batch_quality_command,
        "subjectmode": subjectmode_command,
        "lookmode": lookmode_command,
        "insights": insights_command,
        "market": market_command,
        "marketvideo": marketvideo_command,
        "autopump": autopump_command,
        "growth": growth_audit_command,
        "growthaudit": growth_audit_command,
        "growthdetails": growth_details_command,
        "topics": topics_command,
        "manualstrict": manual_strict_command,
        "stats": stats_command,
        "status": status_command,
        "story": handle_story,
    }

    for command_name, handler in command_handlers.items():
        app.add_handler(CommandHandler(command_name, handler))
    
    # Workflow choice handlers
    app.add_handler(CallbackQueryHandler(handle_workflow_choice, pattern="^workflow_(original|batch)$"))
    app.add_handler(CallbackQueryHandler(style_button_callback, pattern="^style_(industry|viral)$"))
    app.add_handler(CallbackQueryHandler(format_shorts_callback, pattern="^format_shorts$"))
    app.add_handler(CallbackQueryHandler(format_landscape_callback, pattern="^format_landscape$"))
    
    # Batch generation handlers
    app.add_handler(CallbackQueryHandler(batch_category_callback, pattern="^batch_category_"))
    app.add_handler(CallbackQueryHandler(batch_upload_callback, pattern="^batch_(upload_now|cancel)$"))
    
    # Topic management handlers
    app.add_handler(CallbackQueryHandler(topic_add_prompt_callback, pattern="^topic_add_prompt$"))
    app.add_handler(CallbackQueryHandler(topic_manage_callback, pattern="^topic_manage$"))
    app.add_handler(CallbackQueryHandler(topic_remove_callback, pattern="^topic_remove_"))
    app.add_handler(CallbackQueryHandler(topic_back_callback, pattern="^topic_back$"))
    app.add_handler(CallbackQueryHandler(quickpump_callback, pattern="^quickpump_"))
    
    # Original story wizard handlers
    app.add_handler(CallbackQueryHandler(wizard_workflow_callback, pattern="^wizard_workflow_"))
    app.add_handler(CallbackQueryHandler(workflow_button_callback, pattern="^workflow_"))
    app.add_handler(CallbackQueryHandler(handle_integrated_youtube_callback, pattern="^integrated_youtube_(yes|no)$"))
    app.add_handler(CallbackQueryHandler(handle_integrated_youtube_metadata_callback, pattern="^integrated_youtube_meta_"))
    
    # Media and text handlers
    app.add_handler(MessageHandler(filters.VIDEO | filters.Document.VIDEO, handle_message))
    app.add_handler(MessageHandler(filters.PHOTO, handle_message))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))
    app.add_handler(MessageHandler(filters.COMMAND, unknown_command))

    if app.job_queue:
        app.job_queue.run_repeating(check_vitals_and_alert, interval=ALERT_INTERVAL_SECONDS, first=10)
        app.job_queue.run_daily(
            growth_audit_job,
            time=dt_time(hour=YOUTUBE_GROWTH_AUDIT_HOUR, minute=YOUTUBE_GROWTH_AUDIT_MINUTE),
            days=(YOUTUBE_GROWTH_AUDIT_DAY,),
            name="weekly_youtube_growth_audit",
        )

    studio_review.register(app)
    logging.info("[Telegram] Bot is live")
    app.run_polling()
import ollama
import json
import os
import hashlib
import logging
from pathlib import Path


MODEL_NAME = os.getenv("OLLAMA_MODEL", "deepseek-r1:32b").strip()
ROOT_DIR = Path(__file__).resolve().parents[1]
CACHE_DIR = ROOT_DIR / "output" / "cache"
CACHE_PATH = CACHE_DIR / "content_generation_cache.json"
_CONTENT_CACHE: dict[str, dict] = {}


def _load_cache() -> None:
    global _CONTENT_CACHE
    if _CONTENT_CACHE:
        return
    try:
        if CACHE_PATH.exists():
            _CONTENT_CACHE = json.loads(CACHE_PATH.read_text(encoding="utf-8"))
    except Exception as error:
        logging.warning(f"Failed to load content cache: {error}")
        _CONTENT_CACHE = {}


def _save_cache() -> None:
    try:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        CACHE_PATH.write_text(json.dumps(_CONTENT_CACHE, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as error:
        logging.warning(f"Failed to save content cache: {error}")


def _cache_key(prompt_text: str) -> str:
    normalized = " ".join((prompt_text or "").split()).strip().lower()
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()

def generate_content(prompt_text: str) -> dict:
    """
    Generates a title, description, and hashtags for the video using Ollama.
    Returns a dictionary with keys: title, description, hashtags
    """
    _load_cache()
    key = _cache_key(prompt_text)
    cached = _CONTENT_CACHE.get(key)
    if cached:
        return cached

    system_prompt = (
        "Write YouTube metadata as JSON with title, description, hashtags. "
        "Keep the title short, the description brief, and hashtags as a space-separated string."
    )

    try:
        response = ollama.chat(
            model=MODEL_NAME,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": prompt_text},
            ],
            format="json",
            options={"temperature": 0.4, "num_ctx": 2048, "num_predict": 256},
        )

        content = json.loads(response["message"]["content"])
        result = {
            "title": content.get("title", "My Awesome Video"),
            "description": content.get("description", "Check out my new video!"),
            "hashtags": content.get("hashtags", "#video #awesome")
        }
        _CONTENT_CACHE[key] = result
        _save_cache()
        return result

    except Exception as e:
        print(f"Error generating content with Ollama: {e}")
        # Fallback to default content
        return {
            "title": "My Awesome Video",
            "description": "Check out my new video!",
            "hashtags": "#video #awesome"
        }



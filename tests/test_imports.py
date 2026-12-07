import sys
print(f"Python version: {sys.version}")
print("-" * 20)

try:
    print("Importing telegram...")
    from telegram import Update
    print("Importing moviepy...")
    from moviepy.editor import VideoFileClip
    print("Importing dateparser...")
    import dateparser
    print("Importing pynvml (for NVIDIA stats)...")
    import pynvml
    print("\n✅ All critical libraries imported successfully.")
except ImportError as e:
    print(f"\n❌ FAILED: An import error occurred: {e}")
except Exception as e:
    print(f"\n❌ FAILED: An unexpected error occurred: {e}")

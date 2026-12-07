import sys
from src.social_media_uploader import upload_to_youtube

def main():
    if len(sys.argv) < 2:
        print("Usage: python test_youtube_upload.py <path_to_video>")
        print("Example: python test_youtube_upload.py output/test_video.mp4")
        sys.exit(1)

    video_path = sys.argv[1]
    title = "Test Video Upload from Telegram Bot"
    description = "This is a test upload to verify the YouTube Data API v3 integration."
    tags = "test, api, bot, telegram"

    print("Starting upload test...")
    print(f"Video Path: {video_path}")
    print(f"Title: {title}")
    
    url = upload_to_youtube(video_path, title, description, tags)
    
    if url:
        print(f"\nSuccess! Video can be found at: {url}")
        print("Note: The video has been uploaded as 'Private'. You can change this in YouTube Studio.")
    else:
        print("\nUpload failed.")

if __name__ == "__main__":
    main()

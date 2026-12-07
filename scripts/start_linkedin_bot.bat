@echo off
echo Starting LinkedIn review bot...
set "PROJECT_DIR=E:\AI\AI_Projects_telegram\Telegram_bot"
set "PYTHON_EXE=%PROJECT_DIR%\venv\Scripts\python.exe"
set "BOT_LOG=%PROJECT_DIR%\linkedin_bot_log.txt"
cd /d "%PROJECT_DIR%"
start "LinkedInReviewBot" /min cmd /c ""%PYTHON_EXE%" -B -m src.linkedin_review_bot >> "%BOT_LOG%" 2>&1"
echo Started. Log: %BOT_LOG%

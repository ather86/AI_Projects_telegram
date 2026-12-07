@echo off
set "PROJECT_DIR=E:\AI\AI_Projects_telegram\Telegram_bot"
cd /d "%PROJECT_DIR%"
"%PROJECT_DIR%\venv\Scripts\python.exe" -B -m src.linkedin_api auth
echo.
pause

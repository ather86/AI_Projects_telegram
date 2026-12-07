@echo off
echo Starting Markaz Studio review bot...
set "PROJECT_DIR=E:\AI\AI_Projects_telegram\Telegram_bot"
set "PYTHON_EXE=%PROJECT_DIR%\venv\Scripts\python.exe"
set "BOT_LOG=%PROJECT_DIR%\studio_bot_log.txt"
cd /d "%PROJECT_DIR%"
findstr /b /c:"STUDIO_BOT_TOKEN=" .env >nul 2>&1 || (echo STUDIO_BOT_TOKEN not in .env - studio bot not started. & exit /b 0)
start "StudioBot" cmd /c ""%PYTHON_EXE%" -B -m src.studio_bot >> "%BOT_LOG%" 2>&1"
echo Started. Log: %BOT_LOG%

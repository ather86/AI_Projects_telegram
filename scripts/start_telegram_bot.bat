@echo off
echo Starting Telegram Bot...
set "PROJECT_DIR=E:\AI\AI_Projects_telegram\Telegram_bot"
set "PYTHON_EXE=%PROJECT_DIR%\venv\Scripts\python.exe"
set "BOT_LOG=%PROJECT_DIR%\telegram_gate_log.txt"

cd /d "%PROJECT_DIR%"
if not exist "%PYTHON_EXE%" (
	echo ERROR: Python executable not found at %PYTHON_EXE%
	exit /b 1
)

start "TelegramGate" cmd /c ""%PYTHON_EXE%" -B -m src.telegram_gate >> "%BOT_LOG%" 2>&1"
echo Telegram Bot started.
call "%PROJECT_DIR%\scripts\start_studio_bot.bat"

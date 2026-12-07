@echo off
rem Starts the watchdog, which runs the Manager Bot and restarts it if it crashes.
set "ROOT=E:\AI\AI_Projects_telegram\Telegram_bot"
echo [launcher] start_manager_bot.bat ran at %date% %time%>> "%ROOT%\watchdog_log.txt"
start "" "%ROOT%\venv\Scripts\pythonw.exe" "%ROOT%\scripts\manager_watchdog.py"
echo Manager Bot watchdog started (runs in background).

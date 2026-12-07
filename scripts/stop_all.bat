@echo off
echo Stopping services (gate bot + ComfyUI), leaving the manager bot alive...
"E:\AI\AI_Projects_telegram\Telegram_bot\venv\Scripts\python.exe" "E:\AI\AI_Projects_telegram\Telegram_bot\scripts\stop_services.py"
echo All services stopped.

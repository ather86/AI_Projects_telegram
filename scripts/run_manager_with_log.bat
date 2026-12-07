@echo off
cd /d "E:\AI\AI_Projects_telegram\Telegram_bot"
echo Activating virtual environment...
call venv\Scripts\activate.bat

echo Starting Manager Bot with logging...
set "PYTHON_EXE=e:\AI\AI_Projects_telegram\Telegram_bot\venv\Scripts\python.exe"
set "SCRIPT_PATH=e:\AI\AI_Projects_telegram\Telegram_bot\src\manager_bot.py"

echo Starting manager_bot.py with logging and no cache...
rem The -B flag prevents Python from writing .pyc files, ensuring the .py is always read.
%PYTHON_EXE% -B %SCRIPT_PATH% > manager_bot_log.txt 2>&1

echo Script finished. Press any key to exit.
pause

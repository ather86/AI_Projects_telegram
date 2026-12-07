@echo off
title ManagerBot DEBUG
cd /d "%~dp0"
set "LOG=%~dp0debug_run.txt"
echo [debug] started %date% %time% > "%LOG%"
echo [debug] folder: %cd% >> "%LOG%"
if exist "venv\Scripts\python.exe" (echo [debug] venv python found >> "%LOG%") else (echo [debug] venv python MISSING >> "%LOG%")
"venv\Scripts\python.exe" --version >> "%LOG%" 2>&1
echo Manager bot running in this window. Keep it open. Send /help to the bot now.
echo (If it crashes, the error is saved in debug_run.txt)
"venv\Scripts\python.exe" -B -u "src\manager_bot.py" >> "%LOG%" 2>&1
echo [debug] python exited with code %errorlevel% >> "%LOG%"
echo.
echo Bot stopped. Last lines of the log:
powershell -NoProfile -Command "Get-Content -Tail 25 '%LOG%'"
pause

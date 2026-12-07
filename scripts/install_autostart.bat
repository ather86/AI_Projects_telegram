@echo off
rem Starts the Manager Bot watchdog at every Windows login (hidden), and starts it now.
set "ROOT=E:\AI\AI_Projects_telegram\Telegram_bot"
set "STARTUP=%APPDATA%\Microsoft\Windows\Start Menu\Programs\Startup"
set "LAUNCHER=%STARTUP%\ManagerBot.vbs"

> "%LAUNCHER%" echo Set sh = CreateObject("WScript.Shell")
>> "%LAUNCHER%" echo WScript.Sleep 15000
>> "%LAUNCHER%" echo sh.Run """%ROOT%\venv\Scripts\pythonw.exe"" ""%ROOT%\scripts\manager_watchdog.py""", 0, False
echo Autostart installed: %LAUNCHER%

echo Starting the watchdog now...
start "" "%ROOT%\venv\Scripts\pythonw.exe" "%ROOT%\scripts\manager_watchdog.py"
echo.
echo Done. The bot now runs in the background and restarts itself if it crashes.
echo Close any "ManagerBot DEBUG" window first if you still have one open.
pause

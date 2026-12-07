@echo off
del "%APPDATA%\Microsoft\Windows\Start Menu\Programs\Startup\ManagerBot.vbs" 2>nul && echo Autostart removed.
echo Stopping watchdog and manager bot...
"E:\AI\AI_Projects_telegram\Telegram_bot\venv\Scripts\python.exe" -c "import psutil;[p.kill() for p in psutil.process_iter(['cmdline']) if any(k in ' '.join(p.info['cmdline'] or []).lower() for k in ('manager_watchdog','manager_bot.py'))]"
echo Stopped.
pause

@echo off
echo Stopping LinkedIn review bot...
powershell -NoProfile -Command "Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -like '*src.linkedin_review_bot*' -and $_.Name -ne 'powershell.exe' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }"
timeout /t 3 >nul
call "%~dp0start_linkedin_bot.bat"
timeout /t 8 >nul
echo.
echo Last lines of the log:
powershell -NoProfile -Command "Get-Content 'E:\AI\AI_Projects_telegram\Telegram_bot\linkedin_bot_log.txt' -Tail 4"
echo.
pause

@echo off
setlocal
cd /d "%~dp0"
if not exist "..\.venv\Scripts\pythonw.exe" (
    echo Missing project virtual environment.
    pause
    exit /b 1
)
curl.exe --noproxy "*" -fsS --max-time 3 http://127.0.0.1:8050/tx-chips >nul 2>nul
if errorlevel 1 (
    start "" "..\.venv\Scripts\pythonw.exe" -B start_dashboard.py --background
    timeout /t 3 /nobreak >nul
)
start "" http://127.0.0.1:8050/tx-chips

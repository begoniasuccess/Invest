@echo off
setlocal
cd /d "%~dp0"
if not exist "..\.venv\Scripts\pythonw.exe" (
    echo Missing project virtual environment.
    pause
    exit /b 1
)
curl.exe --noproxy "*" -fsS --max-time 3 http://127.0.0.1:8051/progress >nul 2>nul
if errorlevel 1 (
    start "" "..\.venv\Scripts\pythonw.exe" -B tx_view.py
    timeout /t 3 /nobreak >nul
)
start "" http://127.0.0.1:8051/

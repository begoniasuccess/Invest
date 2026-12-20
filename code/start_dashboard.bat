@echo off
cd /d "%~dp0"
if exist "..\.venv\Scripts\python.exe" (
  "..\.venv\Scripts\python.exe" -B start_dashboard.py
) else (
  python start_dashboard.py
)
if errorlevel 1 (
  echo.
  echo Dashboard failed to start. Run install_dashboard.bat first and check POSTGRES_DSN in .env.
  pause
)

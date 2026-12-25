@echo off
cd /d "%~dp0"
python --version >nul 2>&1
if errorlevel 1 (
  echo Python not found. Install it from https://www.python.org/downloads/ and tick "Add python.exe to PATH".
  pause
  exit /b 1
)
echo Installing / checking Python packages...
python -m pip install --upgrade pip >nul
python -m pip install -r bridge\requirements.txt
echo.
echo Starting the bridge. Keep this window open.
python bridge\mt5_bridge.py
pause

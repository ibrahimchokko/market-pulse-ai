@echo off
cd /d "%~dp0"
echo Starting Market Pulse AI dashboard at http://localhost:5500
echo Keep this window open. Close it to stop.
start "" "http://localhost:5500/Market%%20Pulse%%20AI%%20v2.dc.html"
python -m http.server 5500
if errorlevel 1 (
  echo.
  echo Python not found. Install it from https://www.python.org/downloads/ and tick "Add python.exe to PATH".
  pause
)

#!/bin/sh
cd "$(dirname "$0")"
command -v python3 >/dev/null || { echo "Install Python from https://www.python.org/downloads/"; exit 1; }
python3 -m pip install -r bridge/requirements.txt
echo "Starting the bridge. Keep this window open (Ctrl+C to stop)."
python3 bridge/mt5_bridge.py

#!/bin/sh
cd "$(dirname "$0")"
URL="http://localhost:5500/Market%20Pulse%20AI%20v2.dc.html"
echo "Starting Market Pulse AI dashboard at $URL (Ctrl+C to stop)"
( sleep 1; (open "$URL" 2>/dev/null || xdg-open "$URL" 2>/dev/null) ) &
python3 -m http.server 5500

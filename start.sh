#!/bin/bash
# start.sh — Start the Desihub Downloader web UI
cd "$(dirname "$0")"
echo "Starting Desihub & MMSTown Downloader..."
echo "Open in browser: http://localhost:5000"
python3 app.py

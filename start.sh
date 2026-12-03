#!/usr/bin/env bash
# start.sh — Start the Desihub Downloader web UI
set -e
cd "$(dirname "$0")"

venv_dir=${DESIHUB_VENV:-.venv}
if command -v pkg >/dev/null 2>&1; then
    venv_dir=${DESIHUB_VENV:-"$HOME/.local/share/desihub-downloader/venv"}
fi
if [ ! -x "$venv_dir/bin/python" ]; then
    echo "Python environment missing at $venv_dir. Run ./install.sh first." >&2
    exit 1
fi
export PATH="$(cd "$venv_dir/bin" && pwd):$PATH"
echo "Starting Desihub & MMSTown Downloader..."
echo "Open in browser: http://localhost:5000"
exec "$venv_dir/bin/python" app.py

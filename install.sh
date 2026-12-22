#!/usr/bin/env bash
# install.sh — Install all dependencies needed to run the Desihub/MMSTown downloader.
set -e

cd "$(dirname "$0")"

venv_dir=${DESIHUB_VENV:-.venv}
venv_args=()

echo "==> Installing system packages (ffmpeg/ffprobe)..."
if command -v pkg >/dev/null 2>&1; then
    # Termux / Android
    pkg update -y
    pkg install -y ffmpeg python python-pillow
    venv_dir=${DESIHUB_VENV:-"$HOME/.local/share/desihub-downloader/venv"}
    venv_args+=(--system-site-packages)
elif command -v apt-get >/dev/null 2>&1; then
    # Debian / Ubuntu
    if command -v sudo >/dev/null 2>&1; then
        sudo apt-get update
        sudo apt-get install -y ffmpeg python3-venv
    else
        apt-get update
        apt-get install -y ffmpeg python3-venv
    fi
elif command -v dnf >/dev/null 2>&1; then
    # Fedora
    sudo dnf install -y ffmpeg
elif command -v yum >/dev/null 2>&1; then
    # RHEL / CentOS
    sudo yum install -y ffmpeg
elif command -v pacman >/dev/null 2>&1; then
    # Arch
    sudo pacman -Sy --noconfirm ffmpeg
else
    echo "  ⚠ Could not detect a package manager. Please install ffmpeg manually."
fi

if ! command -v ffmpeg >/dev/null 2>&1; then
    echo "  ❌ ffmpeg is still missing. Install it manually, then re-run this script."
    exit 1
fi
if ! command -v ffprobe >/dev/null 2>&1; then
    echo "  ⚠ ffprobe not found (usually comes with ffmpeg)."
fi

echo "==> Installing Python dependencies in $venv_dir..."
python3 -m venv "${venv_args[@]}" "$venv_dir"
"$venv_dir/bin/python" -m pip install -r requirements.txt

echo "==> Done. Start the app with:  ./start.sh"

#!/usr/bin/env python3
"""
download_upfiles.py — Download a file from an UpFiles link.

UpFiles (upfiles.com / upfilesgo.com) protects the free-download button with a
Cloudflare Turnstile captcha, so the final download link cannot be obtained
fully automatically. This script:

  1. Opens the UpFiles page in your browser so you can solve the captcha.
  2. Lets you paste the direct download link that appears afterwards.
  3. Downloads the file with a progress bar.

Usage:
  python3 download_upfiles.py
  python3 download_upfiles.py --link "https://..." --out myfile.zip
  python3 download_upfiles.py --page "https://upfiles.com/XXXX"
"""
import argparse
import os
import re
import sys
import webbrowser
from urllib.parse import urlparse, unquote

import requests


DEFAULT_PAGE = "https://upfiles.com/5AlBgE"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def filename_from_url(url: str) -> str:
    name = unquote(url.split("?")[0].rsplit("/", 1)[-1])
    return name or "download.bin"


def download(url: str, out_path: str) -> None:
    print(f"Downloading: {url}")
    with requests.get(url, stream=True, headers=HEADERS, timeout=120) as resp:
        resp.raise_for_status()
        total = int(resp.headers.get("content-length", 0))
        downloaded = 0
        with open(out_path, "wb") as f:
            for chunk in resp.iter_content(chunk_size=1024 * 64):
                if not chunk:
                    continue
                f.write(chunk)
                downloaded += len(chunk)
                if total:
                    pct = downloaded * 100 // total
                    print(f"\r  {pct}% ({downloaded // (1024*1024)} / {total // (1024*1024)} MB)",
                          end="", flush=True)
        print()
    print(f"Saved: {out_path} ({os.path.getsize(out_path) / (1024*1024):.2f} MB)")


def try_fetch_page(page_url: str):
    # upfiles.com often resets TLS for non-browser clients; upfilesgo.com usually works.
    candidates = [page_url]
    if "upfiles.com" in page_url:
        candidates.append(page_url.replace("upfiles.com", "upfilesgo.com"))
    for url in candidates:
        try:
            r = requests.get(url, headers=HEADERS, timeout=30)
            if r.status_code == 200:
                return url, r.text
        except Exception:
            continue
    return None, None


def main():
    parser = argparse.ArgumentParser(description="Download a file from an UpFiles link.")
    parser.add_argument("--page", default=DEFAULT_PAGE, help="UpFiles page URL")
    parser.add_argument("--link", help="Direct download URL (skips the manual step)")
    parser.add_argument("--out", help="Output filename")
    args = parser.parse_args()

    if args.link:
        out = args.out or filename_from_url(args.link)
        download(args.link, out)
        return

    page_url, html = try_fetch_page(args.page)
    if html:
        m = re.search(r"<title>(.*?)</title>", html, re.S)
        title = m.group(1).strip() if m else "UpFiles file"
        print(f"Page: {title}")
        # Try to find a filename hint
        m2 = re.search(r"Download:\s*<bdi>(.*?)</bdi>", html)
        if m2:
            print(f"File: {m2.group(1)}")
    else:
        print("Could not fetch the page automatically (site may block this client).")

    print("\nUpFiles requires solving a captcha in a browser.")
    print("1) Opening the page in your default browser...")
    webbrowser.open(args.page)
    print("2) Solve the captcha, click 'Free Download', then copy the direct download link.")
    link = input("Paste the direct download URL here: ").strip()
    if not link:
        print("No URL provided. Exiting.")
        sys.exit(1)

    out = args.out or filename_from_url(link)
    download(link, out)


if __name__ == "__main__":
    main()

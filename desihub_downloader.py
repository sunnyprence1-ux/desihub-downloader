#!/usr/bin/env python3
"""
desihub_downloader.py
─────────────────────
Downloads title images and videos from desihub.sh AND mmstown.com posts.

Usage:
  python3 desihub_downloader.py <post_url> [post_url2 ...]
  python3 desihub_downloader.py --file urls.txt
  python3 desihub_downloader.py --file urls.txt --output ./downloads

Options:
  --output DIR    Directory to save files (default: ./downloads)
  --file FILE     Text file with one post URL per line
  --no-image      Skip image downloads
  --no-video      Skip video downloads
  --timeout SEC   HTTP timeout in seconds (default: 30)
  --delay SEC     Delay between posts (default: 1.0)

Supported sites:
  • desihub.sh  — cover image (og:image) + direct mp4 videos
  • mmstown.com / dropmms.com — image hosts (full-res) + yt-dlp for video links

Requirements:
  pip install requests beautifulsoup4 yt-dlp
"""

import argparse
import json
import os
import re
import subprocess
import tempfile
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urljoin, urlparse, unquote

try:
    import requests
    from bs4 import BeautifulSoup
except ImportError:
    print("Missing dependencies. Run:  pip install requests beautifulsoup4 yt-dlp")
    sys.exit(1)

# ─── Constants ────────────────────────────────────────────────────────────────

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

# ─── Helpers ──────────────────────────────────────────────────────────────────

def sanitize_filename(name: str) -> str:
    name = re.sub(r'[\\/*?:"<>|]', "", name)
    name = re.sub(r'\s+', "_", name.strip())
    return name[:180]


def get_ext(url: str, fallback: str = ".bin") -> str:
    path = urlparse(url).path
    _, ext = os.path.splitext(path)
    return ext.lower() if ext else fallback


def download_file(url: str, dest: Path, session: requests.Session, timeout: int,
                  referer: str = "") -> bool:
    """Stream-download a file. Returns True on success."""
    if dest.exists():
        print(f"  [SKIP] Already exists: {dest.name}")
        return True
    try:
        hdrs = dict(HEADERS)
        if referer:
            hdrs["Referer"] = referer
        resp = session.get(url, stream=True, timeout=timeout, headers=hdrs)
        resp.raise_for_status()

        # Reject HTML responses (image hosts redirecting to their pages)
        ct = resp.headers.get("content-type", "")
        if "text/html" in ct:
            print(f"\n  [WARN] Got HTML instead of media for {url} — skipping")
            return False

        dest.parent.mkdir(parents=True, exist_ok=True)
        total = int(resp.headers.get("content-length", 0))
        downloaded = 0
        partial = dest.with_name(dest.name + ".part")
        with open(partial, "wb") as f:
            for chunk in resp.iter_content(chunk_size=1024 * 64):
                f.write(chunk)
                downloaded += len(chunk)
                if total:
                    pct = downloaded * 100 // total
                    print(f"\r  Downloading {dest.name} … {pct}%", end="", flush=True)
        os.replace(partial, dest)
        print(f"\r  [OK] Saved: {dest.name}            ")
        return True
    except Exception as exc:
        print(f"\n  [ERROR] Failed to download {url}: {exc}")
        dest.with_name(dest.name + ".part").unlink(missing_ok=True)
        if dest.exists():
            dest.unlink()
        return False


def ytdlp_download(url: str, out_dir: Path, label: str, referer: str = "") -> bool:
    """Use yt-dlp to download a video URL. Returns True on success."""
    try:
        cmd = [
            "yt-dlp",
            "--no-playlist",
            "--restrict-filenames",
            "--user-agent", HEADERS["User-Agent"],
            "-o", str(out_dir / f"{label}_%(autonumber)02d.%(ext)s"),
        ]
        if referer:
            cmd.extend(["--add-header", f"Referer:{referer}"])
        cmd.append(url)
        result = subprocess.run(cmd, capture_output=False, timeout=300)
        return result.returncode == 0
    except FileNotFoundError:
        print("  [WARN] yt-dlp not found. Install it: pip install yt-dlp")
        return False
    except Exception as exc:
        print(f"  [ERROR] yt-dlp failed for {url}: {exc}")
        return False


def ytdlp_supported(url: str) -> bool:
    """Check if yt-dlp claims to support this URL."""
    try:
        result = subprocess.run(
            ["yt-dlp", "--simulate", "--quiet", "--no-warnings", url],
            capture_output=True, text=True, timeout=20,
        )
        return result.returncode == 0
    except Exception:
        return False


# ─── Imagetwist resolver ──────────────────────────────────────────────────────

def resolve_imagetwist(it_url: str, session: requests.Session, timeout: int) -> str | None:
    """
    Given an imagetwist.com page URL like:
      https://imagetwist.com/CODE/FILENAME.jpg
    Fetches the page and extracts the full-resolution image URL.
    Pattern: https://img120.imagetwist.com/i/XXXXX/CODE.jpg/FILENAME.jpg
    """
    try:
        hdrs = dict(HEADERS)
        hdrs["Referer"] = "https://mmstown.com/"
        r = session.get(it_url, headers=hdrs, timeout=timeout)
        r.raise_for_status()
        # Match the full-res src (jpg, jpeg, png, webp, gif)
        m = re.search(
            r'(https?://img\w+\.imagetwist\.com/i/[^\s"<>]+\.(?:jpg|jpeg|png|webp|gif))',
            r.text,
            re.IGNORECASE,
        )
        if m:
            return m.group(1)
    except Exception as exc:
        print(f"  [WARN] Could not resolve imagetwist URL {it_url}: {exc}")
    return None


def resolve_imagenimage(it_url: str, session: requests.Session, timeout: int) -> str | None:
    """Resolve an imagenimage.com page URL to the full-resolution image URL."""
    try:
        hdrs = dict(HEADERS)
        hdrs["Referer"] = "https://dropmms.com/"
        r = session.get(it_url, headers=hdrs, timeout=timeout)
        r.raise_for_status()
        m = re.search(
            r'(https?://img\w+\.imagenimage\.com/i/[^\s"<>]+\.(?:jpg|jpeg|png|webp|gif))',
            r.text,
            re.IGNORECASE,
        )
        if m:
            return m.group(1)
    except Exception as exc:
        print(f"  [WARN] Could not resolve imagenimage URL {it_url}: {exc}")
    return None


def resolve_pixhost(ph_url: str, session: requests.Session, timeout: int) -> str | None:
    """Resolve https://pixhost.to/show/... page to full-resolution image URL."""
    try:
        r = session.get(ph_url, headers={**HEADERS, "Referer": "https://mmstown.com/"}, timeout=timeout)
        r.raise_for_status()
        m = re.search(r'(https?://img\d*\.pixhost\.to/images/[^\s"\'<>]+)', r.text)
        if m:
            return m.group(1)
    except Exception as exc:
        print(f"  [WARN] Could not resolve pixhost URL {ph_url}: {exc}")
    return None


# ─── mmstown video host resolvers ─────────────────────────────────────────────

def _unpack_packer(html: str) -> str:
    """Unpack Dean Edwards eval(function(p,a,c,k,e,d)...) JS payload."""
    m = re.search(
        r"eval\(function\(p,a,c,k,e,d\)\{.*?\}\('(.*?)',(\d+),(\d+),'(.*?)'\.split\('\|'\)",
        html,
        re.DOTALL,
    )
    if not m:
        return ""
    p, a, c, k = m.group(1), int(m.group(2)), int(m.group(3)), m.group(4).split("|")
    chars = "0123456789abcdefghijklmnopqrstuvwxyz"

    def encode(val: int) -> str:
        first = "" if val < a else encode(val // a)
        val = val % a
        return first + (chr(val + 29) if val > 35 else chars[val])

    mapping = {encode(i): (k[i] if i < len(k) and k[i] else encode(i)) for i in range(c)}
    return re.sub(r"\b\w+\b", lambda x: mapping.get(x.group(0), x.group(0)), p)


def resolve_vidara(url: str, session: requests.Session, timeout: int) -> tuple[str | None, str]:
    """Resolve vidara.to / vidara.so / sufgbva.com embed to (m3u8_url, referer)."""
    try:
        r = session.get(url, headers=HEADERS, timeout=timeout)
        r.raise_for_status()
        m = re.search(r'<iframe[^>]+src=["\']([^"\']+/e/([^"\'/?#]+))', r.text)
        if not m:
            return None, ""
        embed_url, filecode = m.group(1), m.group(2)
        parsed = urlparse(embed_url)
        base = f"{parsed.scheme}://{parsed.netloc}"
        api_res = session.post(
            f"{base}/api/stream",
            json={"filecode": filecode, "device": "desktop", "codecs": ["h264"]},
            headers={**HEADERS, "Referer": embed_url},
            timeout=timeout,
        )
        api_res.raise_for_status()
        stream_url = api_res.json().get("streaming_url")
        if stream_url:
            return stream_url, f"{base}/"
    except Exception as exc:
        print(f"  [WARN] Could not resolve vidara URL {url}: {exc}")
    return None, ""


def resolve_lplaygo(url: str, session: requests.Session, timeout: int, *, referer: str = "",
                    player_headers: dict | None = None) -> tuple[str | None, str]:
    """Resolve lplaygo.com (Lulustream) embed to (m3u8_or_mp4_url, referer)."""
    try:
        embed_url = url
        if not referer:
            r = session.get(url, headers=HEADERS, timeout=timeout)
            r.raise_for_status()
            m = re.search(r'<iframe[^>]+src=["\']([^"\']+)["\']', r.text)
            embed_url = m.group(1) if m else url
        parsed = urlparse(embed_url)
        base = f"{parsed.scheme}://{parsed.netloc}"
        headers = player_headers or {**HEADERS, "Referer": referer or url}
        r2 = session.get(embed_url, headers=headers, timeout=timeout)
        r2.raise_for_status()
        unpacked = _unpack_packer(r2.text) or r2.text
        v = re.search(r'https?://[^\s"<>\\\']+\.(?:m3u8|mp4)[^\s"<>\\\']*', unpacked)
        if v:
            return v.group(0), f"{base}/"
    except Exception as exc:
        print(f"  [WARN] Could not resolve lplaygo URL {url}: {exc}")
    return None, ""


def resolve_streamfile(url: str, session: requests.Session, timeout: int) -> tuple[str | None, str]:
    """Resolve streamfiles.net / streamfile.net URL to (m3u8_or_mp4_url, referer)."""
    try:
        # Extract file code from URL like https://streamfiles.net/9973fvqplpfo.html
        m = re.search(r'/([a-zA-Z0-9]+)(?:\.html)?(?:[?#]|$)', urlparse(url).path)
        if not m:
            return None, ""
        code = m.group(1)
        embed_url = f"https://streamfile.net/embed-{code}.html"
        r = session.get(embed_url, headers={**HEADERS, "Referer": "https://streamfile.net/"}, timeout=timeout)
        r.raise_for_status()
        unpacked = _unpack_packer(r.text) or r.text
        v = re.search(r'https?://[^\s"<>\\\']+\.(?:m3u8|mp4)[^\s"<>\\\']*', unpacked)
        if v:
            return v.group(0), "https://streamfile.net/"
    except Exception as exc:
        print(f"  [WARN] Could not resolve streamfile URL {url}: {exc}")
    return None, ""


# ─── desihub.sh scraper ───────────────────────────────────────────────────────

SHARED_POST_HOSTS = {
    "goondesi.cc", "desiprime.com", "poonampandey.cc", "desisexmasala.co",
    "mydesi.com.co", "thotdesi.nl", "xmaal.in",
}


def scrape_desihub(url: str, session: requests.Session, timeout: int) -> dict:
    """
    Returns:
      title    : post title
      og_image : cover image URL (images.downloaddirect.xyz)
      images   : list of all full-res gallery image URLs in the post
      videos   : list of direct mp4/webm URLs
    """
    from urllib.parse import parse_qs
    try:
        resp = session.get(url, headers=HEADERS, timeout=timeout)
        resp.raise_for_status()
    except Exception as exc:
        print(f"  [ERROR] Cannot fetch page: {exc}")
        return {}

    html = resp.text
    soup = BeautifulSoup(html, "html.parser")

    host = (urlparse(resp.url).hostname or "").removeprefix("www.")
    heading = soup.select_one("main h1") if host in SHARED_POST_HOSTS - {"goondesi.cc"} else None
    title_tag = heading or soup.find("title")
    raw_title = title_tag.get_text(" ", strip=True) if title_tag else "unknown"
    title = re.sub(r"\s*\|\s*(?:Desihub|Desi Babe|Goon Desi)\s*$", "", raw_title, flags=re.IGNORECASE).strip()

    if host == "xmaal.in":
        # Xmaal exposes the cast and platform as taxonomy links on each post.
        # Use them to create a searchable topic format:
        # "Actress 1 Actress 2 Series Platform".
        cast = []
        for link in soup.select('main a[href*="/model/"]'):
            name = " ".join(link.get_text(" ", strip=True).split())
            if name and name not in cast:
                cast.append(name)
        platform_link = soup.select_one('main a[href*="/video_platform/"]')
        platform = " ".join(platform_link.get_text(" ", strip=True).split()) if platform_link else ""
        if cast and platform:
            title = f"{' '.join(cast)} {title} {platform}"

    if host == "desiprime.com":
        return scrape_desiprime_player(soup, resp.url, title)

    og_img = None
    og_tag = soup.find("meta", property="og:image")
    if og_tag and og_tag.get("content"):
        og_img = og_tag["content"].strip()

    # Extract all post gallery images (not inside <a> links to other posts/banners)
    gallery_imgs = []
    main = soup.find("main") or soup
    for img in main.find_all("img"):
        if img.find_parent("a") is not None:
            continue
        src = img.get("src") or img.get("data-src") or ""
        if "url=" in src:
            qs = parse_qs(urlparse(src).query)
            real_url = qs.get("url", [""])[0]
        else:
            real_url = src
        if real_url.startswith("http") and "images.downloaddirect.xyz" in real_url:
            if real_url not in gallery_imgs:
                gallery_imgs.append(real_url)

    if og_img and og_img not in gallery_imgs:
        gallery_imgs.insert(0, og_img)

    video_pattern = re.compile(
        r'https?://video\.downloaddirect\.xyz/[^\s"\\<>?#]+\.(?:mp4|webm|mov)',
        re.IGNORECASE,
    )
    videos = list(dict.fromkeys(video_pattern.findall(html)))
    for tag in soup.find_all(["video", "source"]):
        src = tag.get("src") or tag.get("data-src")
        if src and "video.downloaddirect.xyz" in src and src not in videos:
            videos.append(src)

    if host in {"poonampandey.cc", "mydesi.com.co", "xmaal.in"}:
        player = main.find("video")
        if player:
            for tag in [player, *player.find_all("source")]:
                src = tag.get("src")
                if src and get_ext(src) in {".mp4", ".webm", ".mov"}:
                    videos.append(urljoin(resp.url, src))
            poster = player.get("poster")
            if poster:
                gallery_imgs.append(urljoin(resp.url, poster))

    if host == "xmaal.in":
        # A series landing page links each episode (Episode 1, Episode 2, ...).
        # Fetch those child pages and merge their media so one topic contains
        # the complete series instead of only the landing page's first video.
        episode_urls = []
        for link in main.select('a[href]'):
            label = " ".join(link.get_text(" ", strip=True).split())
            if not re.search(r"\bepisode\b", label, re.IGNORECASE):
                continue
            episode = urljoin(resp.url, link.get("href", ""))
            parsed = urlparse(episode)
            if parsed.hostname in {"xmaal.in", "www.xmaal.in"}:
                episode = episode.split("#", 1)[0].split("?", 1)[0]
                if episode.rstrip("/") != resp.url.rstrip("/") and episode not in episode_urls:
                    episode_urls.append(episode)
        for episode in episode_urls:
            try:
                episode_resp = session.get(episode, headers=HEADERS, timeout=timeout)
                episode_resp.raise_for_status()
                episode_soup = BeautifulSoup(episode_resp.text, "html.parser")
                episode_player = episode_soup.find("main") or episode_soup
                player = episode_player.find("video")
                if not player:
                    continue
                for tag in [player, *player.find_all("source")]:
                    src = tag.get("src")
                    if src and get_ext(src) in {".mp4", ".webm", ".mov"}:
                        source = urljoin(episode_resp.url, src)
                        if source not in videos:
                            videos.append(source)
                poster = player.get("poster")
                if poster:
                    poster_url = urljoin(episode_resp.url, poster)
                    if poster_url not in gallery_imgs:
                        gallery_imgs.append(poster_url)
            except Exception as exc:
                print(f"  [WARN] Could not read Xmaal episode {episode}: {exc}")
    return {
        "title": title,
        "og_image": og_img,
        "images": list(dict.fromkeys(gallery_imgs)),
        "videos": list(dict.fromkeys(videos)),
        "site": "desihub",
    }


def scrape_desiprime_player(soup, url: str, title: str) -> dict:
    """Read the media and poster from the same current-post player."""
    streams, posters = [], []
    for script in soup.find_all("script"):
        push = re.fullmatch(r"\s*self\.__next_f\.push\(\s*(\[.*\])\s*\)\s*;?\s*", script.string or "", re.DOTALL)
        if not push:
            continue
        try:
            payload = json.loads(push[1])
        except json.JSONDecodeError:
            continue
        if len(payload) < 2 or not isinstance(payload[1], str):
            continue
        for match in re.finditer(r'(\{"src":"[^"]+","poster":"[^"]*"\})', payload[1]):
            player = json.loads(match[1])
            source = urljoin(url, player["src"])
            if urlparse(source).hostname not in {"videos.desiprime.com", "vms.viralmms.net"}:
                continue
            if get_ext(source) not in {".mp4", ".webm", ".mov"}:
                continue
            streams.append(source)
            if player["poster"]:
                poster = urljoin(url, player["poster"])
                if urlparse(poster).scheme in {"http", "https"}:
                    posters.append(poster)
    return {
        "title": title,
        "og_image": posters[0] if posters else None,
        "images": list(dict.fromkeys(posters)),
        "videos": list(dict.fromkeys(streams)),
        "site": "desiprime",
    }


# ─── mmstown.com scraper ──────────────────────────────────────────────────────

def scrape_erome(url: str, session: requests.Session, timeout: int) -> dict:
    response = session.get(url, headers=HEADERS, timeout=timeout)
    response.raise_for_status()
    soup = BeautifulSoup(response.text, "html.parser")
    title = soup.select_one("h1.album-title-page")
    images, videos = [], []
    for group in soup.select(".media-group"):
        image = group.select_one(".img[data-src]")
        if image:
            images.append(urljoin(response.url, image["data-src"]))
        player = group.select_one("video.player") or group.select_one("video")
        if player:
            sources = [tag for tag in player.select("source[src]") if get_ext(tag["src"]) == ".mp4"]
            if sources:
                best = max(sources, key=lambda tag: int(tag["res"]) if tag.get("res", "").isdigit() else 0)
                videos.append(urljoin(response.url, best["src"]))
            elif player.get("src") and get_ext(player["src"]) == ".mp4":
                videos.append(urljoin(response.url, player["src"]))
    return {
        "title": title.get_text(" ", strip=True) if title else "",
        "images": list(dict.fromkeys(images)),
        "videos": list(dict.fromkeys(videos)),
    }


def process_erome(url: str, out_dir: Path, session: requests.Session,
                  timeout: int, want_image: bool, want_video: bool, *, info: dict | None = None) -> None:
    if info is None:
        info = scrape_erome(url, session, timeout)
    if not info["title"]:
        raise RuntimeError("Could not read the Erome album title")
    post_dir = out_dir / sanitize_filename(info["title"])
    downloads = []
    if want_image:
        downloads.extend(("photo", photo, ".jpg") for photo in info["images"])
    if want_video:
        downloads.extend(("video", video, ".mp4") for video in info["videos"])
    if not downloads:
        raise RuntimeError("No requested media found in the Erome album")
    for index, (kind, media, extension) in enumerate(downloads, start=1):
        dest = post_dir / f"{kind}_{index:03d}{get_ext(media, extension)}"
        if not download_file(media, dest, session, timeout, referer=url):
            raise RuntimeError(f"Erome {kind} {index} failed to download")


def scrape_pornpics(url: str, session: requests.Session, timeout: int) -> dict:
    response = session.get(url, headers=HEADERS, timeout=timeout)
    response.raise_for_status()
    soup = BeautifulSoup(response.text, "html.parser")
    heading = soup.select_one("h1")
    photos = {}
    for link in soup.select("#tiles a[href]"):
        image = urljoin(response.url, link["href"])
        if urlparse(image).hostname == "cdni.pornpics.com" and get_ext(image) in {".jpg", ".jpeg", ".png", ".webp", ".gif"}:
            photos[image] = None
    return {
        "title": heading.get_text(" ", strip=True) if heading else "",
        "photos": list(photos),
    }


def process_pornpics(url: str, out_dir: Path, session: requests.Session,
                      timeout: int, *, info: dict | None = None) -> None:
    if info is None:
        info = scrape_pornpics(url, session, timeout)
    if not info["title"] or not info["photos"]:
        raise RuntimeError("Could not find the PornPics gallery title and photos")
    post_dir = out_dir / sanitize_filename(info["title"])
    post_dir.mkdir(parents=True, exist_ok=True)
    results = [
        download_file(photo, post_dir / f"photo_{index:03d}{get_ext(photo)}", session, timeout, referer=url)
        for index, photo in enumerate(info["photos"], start=1)
    ]
    if not all(results):
        raise RuntimeError(f"Downloaded {sum(results)} of {len(results)} PornPics photos")


def scrape_lovexhub(url: str, session: requests.Session, timeout: int) -> dict:
    response = session.get(url, headers=HEADERS, timeout=timeout)
    response.raise_for_status()
    soup = BeautifulSoup(response.text, "html.parser")
    heading = soup.select_one("main h1")
    cover = soup.select_one('meta[property="og:image"][content]')
    embeds = re.findall(
        r'https?://(?:www\.)?lulustream\.com/e/[a-zA-Z0-9]+',
        response.text.replace(r"\/", "/"),
    )
    return {
        "title": heading.get_text(" ", strip=True) if heading else "",
        "cover": urljoin(response.url, cover["content"]) if cover else "",
        "embeds": list(dict.fromkeys(embeds)),
    }


def process_lovexhub(url: str, out_dir: Path, session: requests.Session,
                     timeout: int, want_image: bool, want_video: bool, *, info: dict | None = None) -> None:
    if info is None:
        info = scrape_lovexhub(url, session, timeout)
    if not info["title"]:
        raise RuntimeError("Could not read the LoveXHub post title")
    post_dir = out_dir / sanitize_filename(info["title"])
    post_dir.mkdir(parents=True, exist_ok=True)
    if want_image and info["cover"]:
        cover = info["cover"]
        download_file(cover, post_dir / f"cover{get_ext(cover, '.jpg')}", session, timeout, referer=url)
    if want_video:
        if not info["embeds"]:
            raise RuntimeError("This LoveXHub post has no supported video player")
        for index, embed in enumerate(info["embeds"], start=1):
            if not download_lplaygo_hls(embed, session, post_dir, f"video_{index:02d}", timeout, referer=url):
                raise RuntimeError(f"LoveXHub video {index} failed to download")


def is_hotpic_album(url: str) -> bool:
    parsed = urlparse(url)
    return (
        parsed.scheme in {"http", "https"}
        and re.fullmatch(r"hotpic\d*\.cc", parsed.hostname or "") is not None
        and re.fullmatch(r"/album/[^/]+/?", parsed.path) is not None
    )


def scrape_hotpic_album(url: str, session: requests.Session, timeout: int) -> dict:
    try:
        response = session.get(url, timeout=timeout)
        response.raise_for_status()
    except requests.RequestException as exc:
        print(f"  [WARN] Cannot fetch HotPic album: {exc}")
        return {}

    soup = BeautifulSoup(response.text, "html.parser")
    media = {}
    for tag in soup.select(".hp-album-grid img, .hp-album-grid video, .hp-album-grid video source"):
        src = tag.get("data-full") or tag.get("data-src") or tag.get("src")
        if not src:
            continue
        media_url = urljoin(response.url, src)
        if urlparse(media_url).scheme not in {"http", "https"}:
            continue
        kind = "image" if tag.name == "img" else "video"
        media[media_url] = kind
    if not media:
        print(f"  [WARN] No public media found in HotPic album: {url}")
    return {
        "title": soup.title.get_text(strip=True) if soup.title else urlparse(url).path.split("/")[2],
        "url": response.url,
        "media": media,
    }


def download_hotpic_album(info, post_dir, prefix, session, timeout, want_image, want_video):
    for index, (url, kind) in enumerate(info.get("media", {}).items(), start=1):
        if (kind == "image" and not want_image) or (kind == "video" and not want_video):
            continue
        ext = get_ext(url, ".jpg" if kind == "image" else ".mp4")
        dest = post_dir / f"{prefix}_{index:03d}{ext}"
        download_file(url, dest, session, timeout, referer=info["url"])


def scrape_mmstown(url: str, session: requests.Session, timeout: int) -> dict:
    """
    Returns:
      title        : post title
      images       : list of imagetwist page URLs (full-res to be resolved)
      video_links  : list of external video URLs (yt-dlp targets)
    """
    try:
        hdrs = dict(HEADERS)
        hdrs["Referer"] = "https://mmstown.com/"
        resp = session.get(url, headers=hdrs, timeout=timeout)
        resp.raise_for_status()
    except Exception as exc:
        print(f"  [ERROR] Cannot fetch page: {exc}")
        return {}

    html = resp.text
    soup = BeautifulSoup(html, "html.parser")

    # Title
    title_tag = soup.find("title")
    raw_title = title_tag.get_text(strip=True) if title_tag else "unknown"
    title = re.sub(r"\s*-\s*(?:MMS Town|DropMMS(?:\.com)?)\s*$", "", raw_title, flags=re.IGNORECASE).strip()
    # Clean HTML entities
    title = title.replace("&#039;", "'").replace("&amp;", "&").replace("&quot;", '"')

    # First article = OP post
    article = soup.find("article")
    if not article:
        print("  [WARN] No article/post found on page.")
        return {"title": title, "images": [], "video_links": [], "site": "mmstown"}

    body = article.find(attrs={"data-role": "commentContent"})
    if not body:
        body = article

    # Images: imagetwist, pixhost, and direct images
    image_entries = []   # list of (kind, url_or_page, thumb_url)
    seen_imgs = set()

    album_links = {}
    for a in body.find_all("a", href=True):
        href = urljoin(resp.url, a["href"].strip())
        if is_hotpic_album(href):
            album_links[href] = None

    for img in body.find_all("img"):
        src = (img.get("data-src") or img.get("src") or "").strip()
        if not src or "spacer.png" in src or src.startswith("data:"):
            continue
        parent_a = img.find_parent("a")
        href = parent_a["href"].strip() if parent_a and parent_a.get("href") else ""

        if is_hotpic_album(urljoin(resp.url, href)):
            continue
        if "imagetwist.com" in href or "imagenimage.com" in href:
            if href not in seen_imgs:
                seen_imgs.add(href)
                kind = "imagenimage" if "imagenimage.com" in href else "imagetwist"
                image_entries.append((kind, href, src))
        elif "pixhost.to" in href:
            if href not in seen_imgs:
                seen_imgs.add(href)
                image_entries.append(("pixhost", href, src))
        elif src.startswith("http") and "mmstown.com/applications/" not in src:
            if src not in seen_imgs:
                seen_imgs.add(src)
                image_entries.append(("direct", src, ""))

    # Video links: any <a href> that is NOT an image host or file-archive host
    video_links = []
    image_exts = re.compile(r'\.(jpg|jpeg|png|gif|webp|bmp|svg)(\?|$)', re.IGNORECASE)
    known_image_hosts = re.compile(r'(imagetwist\.com|imgur\.com|imgbb\.com|pixhost\.to)', re.IGNORECASE)
    skip_archive_hosts = re.compile(r'(torupload\.com|upfiles\.com|frdl\.io|myupload\.us)', re.IGNORECASE)

    for a in body.find_all("a", href=True):
        href = a["href"]
        if not href.startswith("http"):
            continue
        if is_hotpic_album(href) or image_exts.search(href) or known_image_hosts.search(href) or skip_archive_hosts.search(href):
            continue
        if "mmstown.com" in href:
            continue
        video_links.append(href)

    return {
        "title": title,
        "image_entries": image_entries,
        "album_links": list(album_links),
        "video_links": list(dict.fromkeys(video_links)),
        "site": "mmstown",
    }


# ─── Post processor ───────────────────────────────────────────────────────────

def _normalize_image(path: Path) -> None:
    """Ensure an image file is a real JPEG (converts webp/avif/unknown in place)."""
    try:
        from PIL import Image
        with Image.open(path) as im:
            if getattr(im, "format", None) == "JPEG" and im.mode in ("RGB", "L"):
                return
    except Exception:
        pass
    tmp = path.with_suffix(".tmp.jpg")
    try:
        r = subprocess.run(
            ["ffmpeg", "-y", "-v", "error", "-i", str(path),
             "-frames:v", "1", "-q:v", "2", str(tmp)],
            capture_output=True, text=True, timeout=60,
        )
        if r.returncode == 0 and tmp.exists() and tmp.stat().st_size > 0:
            os.replace(tmp, path)
        else:
            tmp.unlink(missing_ok=True)
    except Exception:
        tmp.unlink(missing_ok=True)


def process_desihub(url: str, out_dir: Path, session: requests.Session,
                    timeout: int, want_image: bool, want_video: bool, *, info: dict | None = None) -> None:
    if info is None:
        info = scrape_desihub(url, session, timeout)
    if not info:
        return

    host = (urlparse(url).hostname or "").removeprefix("www.")
    origin = f"https://{host}" if host in SHARED_POST_HOSTS | {"desibabe.co"} else "https://desihub.sh"
    title   = info["title"]
    images  = info.get("images") or ([info["og_image"]] if info.get("og_image") else [])
    videos  = info["videos"]
    print(f"Title: {title}")

    desiprime = info.get("site") == "desiprime"
    if desiprime and not ((want_image and images) or (want_video and videos)):
        raise RuntimeError("No requested media found in the DesiPrime post player")

    post_dir = out_dir / sanitize_filename(title)
    post_dir.mkdir(parents=True, exist_ok=True)

    if want_image:
        from urllib.parse import quote
        if not images:
            print("  [INFO] No images found.")
        for i, img_url in enumerate(images, start=1):
            ext = get_ext(img_url, ".webp")
            dl_url = img_url
            if ext == ".webp" and "images.downloaddirect.xyz" in img_url:
                dl_url = f"{origin}/_next/image?url={quote(img_url, safe='')}&w=3840&q=75"
                ext = ".jpg"
            name = f"img_{i:03d}{ext}" if len(images) > 1 else f"cover{ext}"
            if desiprime:
                name = f"post_{name}"
            dest = post_dir / name
            print(f"  [Image {i}/{len(images)}] {img_url}")
            ok = download_file(dl_url, dest, session, timeout)
            if ok and dest.exists():
                _normalize_image(dest)
            if not ok and dl_url != img_url:
                # Fallback to original CDN URL if Next.js proxy fails
                orig_ext = get_ext(img_url, ".webp")
                orig_name = str(Path(name).with_suffix(orig_ext))
                if download_file(img_url, post_dir / orig_name, session, timeout):
                    _normalize_image(post_dir / orig_name)

    if want_video:
        if not videos:
            print("  [INFO] No direct video URLs found.")
        for i, vid_url in enumerate(videos, start=1):
            ext  = get_ext(vid_url, ".mp4")
            name = f"video_{i:02d}{ext}" if len(videos) > 1 else f"video{ext}"
            if desiprime:
                name = f"post_{name}"
            dest = post_dir / name
            print(f"  [Video {i}/{len(videos)}] {vid_url}")
            download_file(vid_url, dest, session, timeout, referer=f"{origin}/")

    print(f"  → Saved to: {post_dir}")


def process_mmstown(url: str, out_dir: Path, session: requests.Session,
                    timeout: int, want_image: bool, want_video: bool, *, info: dict | None = None) -> None:
    if info is None:
        info = scrape_mmstown(url, session, timeout)
    if not info:
        return

    title          = info["title"]
    image_entries  = info.get("image_entries", [])
    video_links    = info.get("video_links", [])
    album_links    = info.get("album_links", [])
    print(f"Title: {title}")
    print(f"  Found: {len(image_entries)} images | {len(video_links)} video link(s)")
    if album_links:
        print(f"  Found: {len(album_links)} HotPic album(s)")

    post_dir = out_dir / sanitize_filename(title)
    post_dir.mkdir(parents=True, exist_ok=True)

    # ── Images ──────────────────────────────────────────────────────────────
    if want_image:
        if not image_entries:
            print("  [INFO] No images found in post.")
        for i, (kind, img_url, thumb_url) in enumerate(image_entries, start=1):
            if kind == "direct":
                ext = get_ext(img_url, ".jpg")
                dest = post_dir / f"img_{i:03d}{ext}"
                print(f"  [Image {i}/{len(image_entries)}] {img_url}")
                download_file(img_url, dest, session, timeout, referer="https://mmstown.com/")
            else:
                print(f"  [Image {i}/{len(image_entries)}] Resolving ({kind}) {img_url} …")
                if kind == "imagetwist":
                    full_url = resolve_imagetwist(img_url, session, timeout)
                    ref = "https://imagetwist.com/"
                elif kind == "imagenimage":
                    full_url = resolve_imagenimage(img_url, session, timeout)
                    ref = "https://imagenimage.com/"
                else:
                    full_url = resolve_pixhost(img_url, session, timeout)
                    ref = "https://pixhost.to/"

                ok = False
                if full_url:
                    ext = get_ext(full_url, ".jpg")
                    dest = post_dir / f"img_{i:03d}{ext}"
                    print(f"    → {full_url}")
                    ok = download_file(full_url, dest, session, timeout, referer=ref)
                if not ok and thumb_url:
                    print(f"    [Fallback] Thumbnail: {thumb_url}")
                    dest = post_dir / f"img_{i:03d}_thumb.jpg"
                    download_file(thumb_url, dest, session, timeout, referer="https://mmstown.com/")
                time.sleep(0.3)

    if want_image or want_video:
        for index, album_url in enumerate(album_links, start=1):
            album = scrape_hotpic_album(album_url, session, timeout)
            download_hotpic_album(album, post_dir, f"hotpic_{index:02d}", session, timeout, want_image, want_video)

    # ── Videos ──────────────────────────────────────────────────────────────
    if want_video:
        vidara_links = [u for u in video_links if "vidara." in u]
        streamtape_links = [u for u in video_links if "streamtape." in u]
        streamfile_links = [u for u in video_links if "streamfile" in u]

        ordered_batches = []
        if vidara_links:
            ordered_batches.append(("vidara", vidara_links))
        if streamtape_links:
            ordered_batches.append(("streamtape", streamtape_links))
        if streamfile_links:
            ordered_batches.append(("streamfile", streamfile_links))

        if not ordered_batches:
            print("  [INFO] No vidara, streamtape, or streamfile links found.")
        else:
            for kind, links in ordered_batches:
                batch_ok = False
                for i, vid_url in enumerate(links, start=1):
                    print(f"  [{kind} {i}/{len(links)}] {vid_url}")
                    stream_url, ref = vid_url, ""
                    if kind == "vidara":
                        stream_url, ref = resolve_vidara(vid_url, session, timeout)
                    elif kind == "streamfile":
                        stream_url, ref = resolve_streamfile(vid_url, session, timeout)

                    if not stream_url:
                        print(f"    [WARN] Could not extract stream from {vid_url}")
                        continue

                    label = f"video_{i:02d}"
                    ok = ytdlp_download(stream_url, post_dir, label, referer=ref)
                    if ok:
                        batch_ok = True
                    else:
                        print(f"    [INFO] yt-dlp could not download {stream_url}")

                if batch_ok:
                    break   # only download from one working domain

    print(f"  → Saved to: {post_dir}")


# ─── mmsbee42.run scraper ─────────────────────────────────────────────────────

def scrape_mmsbee(url: str, session: requests.Session, timeout: int) -> dict:
    """
    Returns:
      title       : post title
      images      : list of image URLs (cover/og image)
      video_links : list of video/watch/download URLs (lplaygo + externals)
    """
    try:
        resp = session.get(url, headers=HEADERS, timeout=timeout)
        resp.raise_for_status()
    except Exception as exc:
        print(f"  [ERROR] Cannot fetch page: {exc}")
        return {}

    html = resp.text
    soup = BeautifulSoup(html, "html.parser")

    title_tag = soup.find("title")
    raw_title = title_tag.get_text(strip=True) if title_tag else "unknown"
    title = re.sub(r"\s*[-|]\s*mmsbee42\.(?:autos|run)\s*$", "", raw_title, flags=re.IGNORECASE).strip()
    title = title.replace("&#039;", "'").replace("&amp;", "&").replace("&quot;", '"')

    og_img = None
    og_tag = soup.find("meta", property="og:image")
    if og_tag and og_tag.get("content"):
        og_img = og_tag["content"].strip()
    images = [og_img] if og_img else []

    content = soup.find(class_="entry-content") or soup.find("article") or soup
    seen_imgs = set(images)
    for img in content.find_all("img"):
        src = (img.get("data-src") or img.get("src") or "").strip()
        if not src or src.startswith("data:") or re.search(r"mmsbee42\.(?:autos|run)/wp-content/themes", src):
            continue
        if src not in seen_imgs:
            seen_imgs.add(src)
            images.append(src)

    video_links = []
    seen_links = set()
    for iframe in content.find_all("iframe"):
        src = (iframe.get("src") or "").strip()
        if src and src not in seen_links:
            seen_links.add(src)
            video_links.append(src)
    for a in content.find_all("a", href=True):
        href = a["href"].strip()
        if not href.startswith("http") or re.search(r"mmsbee42\.(?:autos|run)", href):
            continue
        if re.search(r"\.(jpg|jpeg|png|gif|webp|bmp|svg)(\?|$)", href, re.IGNORECASE):
            continue
        if href not in seen_links:
            seen_links.add(href)
            video_links.append(href)

    return {
        "title": title,
        "images": images,
        "video_links": list(dict.fromkeys(video_links)),
        "site": "mmsbee",
    }


def download_lplaygo_hls(embed_url: str, session: requests.Session, out_dir: Path,
                         label: str, timeout: int, *, referer: str = "") -> bool:
    """Download the public player stream and remux it locally."""
    dest = out_dir / f"{label}_01.mp4"
    if dest.is_file() and dest.stat().st_size:
        return True

    player_headers = None
    if referer:
        embed = urlparse(embed_url)
        origin = f"{embed.scheme}://{embed.netloc}"
        player_headers = {
            **HEADERS,
            "User-Agent": "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 "
                          "(KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
            "Origin": origin,
            "Referer": f"{origin}/",
        }

    def fetch(url, player_referer, active_session):
        if urlparse(url).scheme not in {"http", "https"}:
            raise ValueError("Unsupported URL in the video playlist")
        for attempt in range(3):
            try:
                headers = player_headers or {**HEADERS, "Referer": player_referer}
                response = active_session.get(url, timeout=timeout, headers=headers)
                response.raise_for_status()
                return response
            except requests.HTTPError as exc:
                if exc.response.status_code not in {408, 429, 500, 502, 503, 504} or attempt == 2:
                    raise
            except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
                if attempt == 2:
                    raise
            time.sleep(attempt + 1)

    try:
        stream_url, player_referer = resolve_lplaygo(
            embed_url, session, timeout, referer=referer, player_headers=player_headers,
        )
        if not stream_url:
            print(f"    [WARN] Could not extract stream from {embed_url}")
            return False
        if get_ext(stream_url) == ".mp4":
            dest.unlink(missing_ok=True)
            return download_file(stream_url, dest, session, timeout, referer=player_referer)

        playlist = fetch(stream_url, player_referer, session)
        if "#EXT-X-STREAM-INF" in playlist.text:
            variant = next(
                (line.strip() for line in playlist.text.splitlines() if line.strip() and not line.startswith("#")),
                None,
            )
            if not variant:
                raise ValueError("The master playlist contains no video variants")
            playlist = fetch(urljoin(playlist.url, variant), player_referer, session)
        if not playlist.text.lstrip().startswith("#EXTM3U"):
            raise ValueError("The player returned an invalid media playlist")

        out_dir.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".hls-", dir=out_dir) as temp_dir:
            work = Path(temp_dir)
            resources = {}

            def localize(uri, extension):
                url = urljoin(playlist.url, uri)
                if url not in resources:
                    name = f"resource_{len(resources):04d}{extension}"
                    resources[url] = name
                return resources[url]

            local_lines = []
            segment_count = 0
            for line in playlist.text.splitlines():
                line = line.strip()
                if line.startswith("#EXT-X-KEY:"):
                    line = re.sub(r'URI="([^"]+)"', lambda m: f'URI="{localize(m[1], ".key")}"', line)
                elif line.startswith("#EXT-X-MAP:"):
                    line = re.sub(r'URI="([^"]+)"', lambda m: f'URI="{localize(m[1], ".mp4")}"', line)
                elif line and not line.startswith("#"):
                    ext = ".m4s" if get_ext(line) == ".m4s" else ".ts"
                    line = localize(line, ext)
                    segment_count += 1
                local_lines.append(line)
            if not segment_count:
                raise ValueError("The media playlist contains no video segments")

            def save_resource(resource, active_session):
                url, name = resource
                response = fetch(url, player_referer, active_session)
                if "text/html" in response.headers.get("Content-Type", "").lower() or not response.content:
                    raise ValueError("The player returned an invalid media resource")
                (work / name).write_bytes(response.content)

            def save_segment(resource):
                with requests.Session() as worker:
                    worker.cookies.update(session.cookies)
                    save_resource(resource, worker)

            segments = []
            for resource in resources.items():
                if player_headers and resource[1].endswith((".ts", ".m4s")):
                    segments.append(resource)
                else:
                    save_resource(resource, session)
            if segments:
                with ThreadPoolExecutor(max_workers=3) as pool:
                    for completed, _ in enumerate(pool.map(save_segment, segments), start=1):
                        if completed == len(segments) or completed % 5 == 0:
                            print(f"  [HLS] Downloaded {completed}/{len(segments)} segments")

            playlist_path = work / "index.m3u8"
            playlist_path.write_text("\n".join(local_lines) + "\n")
            temp_video = work / "video.mp4"
            cmd = [
                "ffmpeg", "-y", "-v", "error", "-allowed_extensions", "ALL",
                "-protocol_whitelist", "file,crypto", "-i", str(playlist_path),
                "-c", "copy", str(temp_video),
            ]
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
            if result.returncode != 0 or not temp_video.is_file() or not temp_video.stat().st_size:
                raise RuntimeError(f"ffmpeg remux failed: {result.stderr.strip()[:200]}")
            temp_video.replace(dest)
        print(f"  [OK] Saved: {dest.name} ({dest.stat().st_size / (1024*1024):.2f} MB)")
        return True
    except (requests.RequestException, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
        print(f"    [WARN] Video download failed: {exc}")
        return False


def process_mmsbee(url: str, out_dir: Path, session: requests.Session,
                   timeout: int, want_image: bool, want_video: bool, *, info: dict | None = None) -> None:
    if info is None:
        info = scrape_mmsbee(url, session, timeout)
    if not info:
        return

    title = info["title"]
    images = info.get("images", [])
    video_links = info.get("video_links", [])
    print(f"Title: {title}")
    print(f"  Found: {len(images)} image(s) | {len(video_links)} video link(s)")

    post_dir = out_dir / sanitize_filename(title)
    post_dir.mkdir(parents=True, exist_ok=True)

    if want_image:
        if not images:
            print("  [INFO] No images found in post.")
        for i, img_url in enumerate(images, start=1):
            ext = get_ext(img_url, ".jpg")
            name = f"img_{i:03d}{ext}" if len(images) > 1 else f"cover{ext}"
            dest = post_dir / name
            print(f"  [Image {i}/{len(images)}] {img_url}")
            download_file(img_url, dest, session, timeout, referer=url)
            time.sleep(0.2)

    if want_video:
        lplaygo_links = [u for u in video_links if "lplaygo" in u]
        other_links = [u for u in video_links if "lplaygo" not in u]

        downloaded = False
        for i, vid_url in enumerate(lplaygo_links, start=1):
            print(f"  [lplaygo {i}/{len(lplaygo_links)}] {vid_url}")
            label = f"video_{i:02d}"
            if download_lplaygo_hls(vid_url, session, post_dir, label, timeout):
                downloaded = True
                break

        if not downloaded and other_links:
            print("  [INFO] Trying external video links with yt-dlp...")
            for i, vid_url in enumerate(other_links, start=1):
                print(f"  [external {i}/{len(other_links)}] {vid_url}")
                if ytdlp_download(vid_url, post_dir, f"video_{i:02d}", referer=url):
                    downloaded = True
                    break

        if not downloaded:
            print("  [INFO] No downloadable video found.")

    print(f"  -> Saved to: {post_dir}")

# ─── Router ───────────────────────────────────────────────────────────────────

def process_post(url: str, out_dir: Path, session: requests.Session,
                 timeout: int, want_image: bool, want_video: bool) -> None:
    print(f"\n{'─'*62}")
    print(f"URL : {url}")

    if "desihub.sh" in url or (urlparse(url).hostname or "").removeprefix("www.") in SHARED_POST_HOSTS:
        process_desihub(url, out_dir, session, timeout, want_image, want_video)
    elif urlparse(url).hostname in {"erome.com", "www.erome.com"}:
        process_erome(url, out_dir, session, timeout, want_image, want_video)
    elif urlparse(url).hostname in {"pornpics.com", "www.pornpics.com"}:
        if want_image:
            process_pornpics(url, out_dir, session, timeout)
    elif urlparse(url).hostname in {"lovexhub.in", "www.lovexhub.in"}:
        process_lovexhub(url, out_dir, session, timeout, want_image, want_video)
    elif is_hotpic_album(url):
        info = scrape_hotpic_album(url, session, timeout)
        if info.get("media"):
            post_dir = out_dir / sanitize_filename(info["title"])
            download_hotpic_album(info, post_dir, "hotpic", session, timeout, want_image, want_video)
    elif "mmstown.com" in url or "dropmms.com" in url:
        process_mmstown(url, out_dir, session, timeout, want_image, want_video)
    elif "mmsbee" in url:
        process_mmsbee(url, out_dir, session, timeout, want_image, want_video)
    else:
        print("  [ERROR] Unsupported URL. Supported: desihub.sh, mmstown.com, dropmms.com, mmsbee42.run, LoveXHub, PornPics, HotPic albums")


# ─── Entry point ──────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Download images and videos from desihub.sh, mmstown.com, mmsbee42.run and dropmms.com posts",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("urls", nargs="*", help="Post URL(s)")
    parser.add_argument("--file", "-f", metavar="FILE",
                        help="Text file with one post URL per line")
    parser.add_argument("--output", "-o", default="downloads",
                        help="Output directory (default: downloads)")
    parser.add_argument("--no-image", action="store_true",
                        help="Skip image downloads")
    parser.add_argument("--no-video", action="store_true",
                        help="Skip video downloads")
    parser.add_argument("--timeout", type=int, default=30,
                        help="HTTP timeout in seconds (default: 30)")
    parser.add_argument("--delay", type=float, default=1.5,
                        help="Seconds between posts (default: 1.5)")

    args = parser.parse_args()

    urls = list(args.urls)
    if args.file:
        try:
            with open(args.file) as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#"):
                        urls.append(line)
        except FileNotFoundError:
            print(f"[ERROR] URL file not found: {args.file}")
            sys.exit(1)

    if not urls:
        parser.print_help()
        sys.exit(0)

    out_dir = Path(args.output).expanduser().resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"Output directory: {out_dir}")

    session = requests.Session()
    session.headers.update(HEADERS)

    for i, url in enumerate(urls, start=1):
        url = url.strip()
        if not url:
            continue
        process_post(url, out_dir, session,
                     timeout=args.timeout,
                     want_image=not args.no_image,
                     want_video=not args.no_video)
        if i < len(urls):
            time.sleep(args.delay)

    print(f"\n{'='*62}")
    print(f"Done! Files saved in: {out_dir}")


if __name__ == "__main__":
    main()

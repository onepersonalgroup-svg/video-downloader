import asyncio
import ipaddress
import json
import os
import re
import socket
import time
from collections import defaultdict, deque
from pathlib import Path
from typing import Any, Optional
from urllib.parse import quote, unquote, urlparse

import httpx
import yt_dlp
from bs4 import BeautifulSoup
from curl_cffi.requests import AsyncSession
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel, HttpUrl

# ---------------------------------------------------------------------------
# Config (overridable via Render Environment Variables)
# ---------------------------------------------------------------------------
ALLOWED_ORIGINS = [
    o.strip() for o in os.getenv("ALLOWED_ORIGINS", "*").split(",") if o.strip()
]
API_KEY = os.getenv("API_KEY", "").strip()
PROXY_URL = os.getenv("PROXY_URL", "").strip() or None
RATE_LIMIT_PER_MIN = int(os.getenv("RATE_LIMIT_PER_MIN", "30"))

BROWSER_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,video/mp4,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.snapchat.com/",
}

app = FastAPI(
    title="Video Downloader API",
    version="2.1.0",
    description="Snapchat Spotlight & multi-platform public video downloader",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS if ALLOWED_ORIGINS else ["*"],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Rate Limiting & Optional API Key
# ---------------------------------------------------------------------------
_rate_buckets: dict[str, deque[float]] = defaultdict(deque)


def get_client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


async def guard_request(
    request: Request,
    x_api_key: Optional[str] = Header(default=None),
    api_key: Optional[str] = Query(default=None),
):
    if API_KEY:
        provided = x_api_key or api_key or ""
        if provided != API_KEY:
            raise HTTPException(status_code=401, detail="Invalid or missing API key")

    if RATE_LIMIT_PER_MIN > 0:
        ip = get_client_ip(request)
        now = time.monotonic()
        bucket = _rate_buckets[ip]
        while bucket and now - bucket[0] > 60.0:
            bucket.popleft()
        if len(bucket) >= RATE_LIMIT_PER_MIN:
            raise HTTPException(
                status_code=429,
                detail="Rate limit exceeded. Please wait a minute and try again.",
            )
        bucket.append(now)


# ---------------------------------------------------------------------------
# Models & Security Helpers
# ---------------------------------------------------------------------------
class UrlRequest(BaseModel):
    url: HttpUrl


def is_private_ip(ip_str: str) -> bool:
    ip = ipaddress.ip_address(ip_str)
    return (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    )


async def validate_public_url(raw_url: str) -> str:
    url = raw_url.strip()
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise HTTPException(status_code=400, detail="Invalid HTTP/HTTPS URL.")

    host = parsed.hostname.lower()
    if host in ("localhost", "127.0.0.1", "::1", "0.0.0.0"):
        raise HTTPException(status_code=400, detail="Localhost URLs are not allowed.")

    try:
        ipaddress.ip_address(host)
        if is_private_ip(host):
            raise HTTPException(status_code=400, detail="Private IP URLs are not allowed.")
    except ValueError:
        try:
            infos = await asyncio.to_thread(socket.getaddrinfo, host, None)
            for info in infos:
                addr = info[4][0]
                if is_private_ip(addr):
                    raise HTTPException(
                        status_code=400, detail="Target resolves to a private network."
                    )
        except socket.gaierror:
            raise HTTPException(status_code=400, detail="Could not resolve hostname.")

    return url


def sanitize_filename(title: str, video_id: str = "") -> str:
    cleaned = re.sub(r'[\\/*?:"<>|\r\n\t]+', " ", title or "")
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" ._-")
    if len(cleaned) > 60:
        cleaned = cleaned[:60].rstrip(" ._-")
    if not cleaned:
        cleaned = f"snapchat_{video_id}" if video_id else "video"
    return f"{cleaned}.mp4"


def is_snapchat_url(url: str) -> bool:
    host = (urlparse(url).hostname or "").lower()
    return host == "snapchat.com" or host.endswith(".snapchat.com")


def is_likely_video_url(url: str) -> bool:
    if not url or not url.startswith("http"):
        return False
    lower = url.lower()
    if any(ext in lower for ext in (".jpg", ".jpeg", ".png", ".webp", ".svg", ".css", ".js")):
        return False
    if re.search(r"\.(?:256|400|410|1023|1400)\.", lower):
        return False
    if "sc-cdn.net" in lower or ".mp4" in lower or "video" in lower:
        return True
    return False


def is_clean_snapchat_url(url: str) -> bool:
    return bool(re.search(r"\.1034\.", url))


def extract_media_hash(url: str) -> Optional[str]:
    m = re.search(r"/([A-Za-z0-9_-]{8,})\.(?:\d+)\.", url)
    return m.group(1) if m else None


def _extract_id_from_snapchat_url(url: str) -> str:
    match = re.search(r"/(?:spotlight|t|highlight)/([A-Za-z0-9_-]+)", url)
    return match.group(1)[:64] if match else "spotlight"


def _extract_username_from_url(url: str) -> Optional[str]:
    m = re.search(r"snapchat\.com/(?:@|add/)([A-Za-z0-9._-]+)", url)
    return m.group(1) if m else None


# ---------------------------------------------------------------------------
# Snapchat Extractor (Clean .1034. prioritized + Creator Profile Lookup)
# ---------------------------------------------------------------------------
def _walk_json_for_snapchat_media(
    node: Any,
    found: dict[str, Any],
    target_id: Optional[str] = None,
    inside_target: bool = False,
) -> None:
    if isinstance(node, dict):
        node_ids = []
        for id_key in ("id", "storyId", "snapId"):
            val = node.get(id_key)
            if isinstance(val, str):
                node_ids.append(val)
            elif isinstance(val, dict) and isinstance(val.get("value"), str):
                node_ids.append(val["value"])

        is_target = inside_target or (bool(target_id) and target_id in node_ids)

        urls_here: list[str] = []
        for key in ("contentUrl", "mediaUrl", "videoUrl"):
            val = node.get(key)
            if isinstance(val, str) and is_likely_video_url(val):
                urls_here.append(val)

        snap_urls = node.get("snapUrls")
        if isinstance(snap_urls, dict):
            for k in ("mediaUrl", "mp4Url", "url"):
                val = snap_urls.get(k)
                if isinstance(val, str) and is_likely_video_url(val):
                    urls_here.append(val)

        for u in urls_here:
            if is_clean_snapchat_url(u):
                if is_target or not found.get("clean_url"):
                    found["clean_url"] = u
            else:
                if is_target or not found.get("fallback_url"):
                    found["fallback_url"] = u

        if not found.get("thumbnail") or is_target:
            for key in ("thumbnailUrl", "previewUrl", "posterUrl"):
                val = node.get(key)
                if isinstance(val, str) and val.startswith("http"):
                    found["thumbnail"] = val
                    break
                elif isinstance(val, dict) and isinstance(val.get("value"), str):
                    found["thumbnail"] = val["value"]
                    break

        if not found.get("title") or is_target:
            for key in ("description", "title", "name"):
                val = node.get(key)
                if isinstance(val, str) and val.strip():
                    found["title"] = val.strip()
                    break

        if (not found.get("duration") or is_target) and isinstance(
            node.get("durationMs"), (int, float)
        ):
            found["duration"] = round(float(node["durationMs"]) / 1000.0, 2)

        if (not found.get("width") or is_target) and isinstance(node.get("width"), int):
            found["width"] = node["width"]
        if (not found.get("height") or is_target) and isinstance(node.get("height"), int):
            found["height"] = node["height"]

        creator = node.get("creator")
        if isinstance(creator, dict) and (is_target or not found.get("creator_username")):
            for subkey in ("personCreator", "publicProfileInfo", "businessProfileInfo"):
                person = creator.get(subkey)
                if isinstance(person, dict):
                    uname = person.get("username") or _extract_username_from_url(
                        person.get("url", "")
                    )
                    dname = person.get("displayName") or person.get("name") or uname
                    if isinstance(uname, str) and uname.strip():
                        found["creator_username"] = uname.strip()
                    if isinstance(dname, str) and dname.strip():
                        found["creator"] = dname.strip()
                    break
            if not found.get("creator_username") and isinstance(creator.get("username"), str):
                found["creator_username"] = creator["username"].strip()
                found.setdefault("creator", creator.get("name") or found["creator_username"])

        for k, v in node.items():
            if k == "spotlightStories" and isinstance(v, list) and v:
                _walk_json_for_snapchat_media(v[0], found, target_id, is_target)
            else:
                _walk_json_for_snapchat_media(v, found, target_id, is_target)

    elif isinstance(node, list):
        for item in node:
            _walk_json_for_snapchat_media(item, found, target_id, inside_target)


def _find_matching_clean_url_in_html(
    html: str, target_id: str, media_hash: Optional[str]
) -> Optional[str]:
    unescaped = (
        html.replace('\\"', '"')
        .replace("\\/", "/")
        .replace("\\u0026", "&")
        .replace("\\u003d", "=")
    )

    if media_hash:
        pattern = rf"https://(?:cf-st|bolt-gcdn|cf-vod)\.sc-cdn\.net/[^\s\"'<>\\,}}\]]*{re.escape(media_hash)}\.1034\.[^\s\"'<>\\,}}\]]+"
        m = re.search(pattern, unescaped)
        if m:
            return m.group(0)

    soup = BeautifulSoup(html, "html.parser")
    next_tag = soup.find("script", id="__NEXT_DATA__")
    if next_tag and next_tag.string:
        try:
            data = json.loads(next_tag.string)
            found: dict[str, Any] = {}
            _walk_json_for_snapchat_media(data, found, target_id=target_id)
            if found.get("clean_url"):
                return found["clean_url"]
        except json.JSONDecodeError:
            pass

    if target_id and target_id in unescaped:
        matches = re.findall(
            r"https://(?:cf-st|bolt-gcdn|cf-vod)\.sc-cdn\.net/[^\s\"'<>\\,}\]]+\.1034\.[^\s\"'<>\\,}\]]+",
            unescaped,
        )
        if matches:
            return matches[0]

    return None


def parse_snapchat_html(html: str, final_url: str) -> Optional[dict[str, Any]]:
    soup = BeautifulSoup(html, "html.parser")
    video_id = _extract_id_from_snapchat_url(final_url)
    found: dict[str, Any] = {}

    url_uname = _extract_username_from_url(final_url)
    if url_uname:
        found["creator_username"] = url_uname

    next_data_tag = soup.find("script", id="__NEXT_DATA__")
    if next_data_tag and next_data_tag.string:
        try:
            data = json.loads(next_data_tag.string)
            _walk_json_for_snapchat_media(data, found, target_id=video_id)
        except json.JSONDecodeError:
            pass

    for ld_tag in soup.find_all("script", type="application/ld+json"):
        if not ld_tag.string:
            continue
        try:
            ld_data = json.loads(ld_tag.string)
            _walk_json_for_snapchat_media(ld_data, found, target_id=video_id)
        except json.JSONDecodeError:
            continue

    unescaped_html = (
        html.replace('\\"', '"')
        .replace("\\/", "/")
        .replace("\\u0026", "&")
        .replace("\\u003d", "=")
    )
    if not found.get("clean_url"):
        clean_matches = re.findall(
            r"https://(?:cf-st|bolt-gcdn|cf-vod)\.sc-cdn\.net/[^\s\"'<>\\,}\]]+\.1034\.[^\s\"'<>\\,}\]]+",
            unescaped_html,
        )
        if clean_matches:
            found["clean_url"] = clean_matches[0]

    if not found.get("clean_url") and not found.get("fallback_url"):
        for candidate in re.findall(r'"contentUrl"\s*:\s*"(https://[^"]+)"', unescaped_html):
            if is_likely_video_url(candidate):
                found["fallback_url"] = candidate
                break

    if not found.get("clean_url") and not found.get("fallback_url"):
        for candidate in re.findall(
            r"https://(?:cf-st|bolt-gcdn|cf-vod)\.sc-cdn\.net/[^\s\"'<>\\,}\]]+",
            unescaped_html,
        ):
            if is_likely_video_url(candidate):
                found["fallback_url"] = candidate
                break

    if not found.get("creator_username"):
        m_user = re.search(r'"username"\s*:\s*"([A-Za-z0-9._-]+)"', unescaped_html)
        if m_user:
            found["creator_username"] = m_user.group(1)

    if not found.get("clean_url") and not found.get("fallback_url"):
        meta_video = (
            soup.find("meta", property="og:video:secure_url")
            or soup.find("meta", property="og:video")
            or soup.find("meta", property="og:video:url")
            or soup.find("meta", attrs={"name": "twitter:player:stream"})
        )
        if meta_video and meta_video.get("content"):
            cand = meta_video["content"].strip()
            if is_likely_video_url(cand):
                found["fallback_url"] = cand

    chosen_url = found.get("clean_url") or found.get("fallback_url")
    if not chosen_url:
        return None

    if not found.get("title"):
        og_title = soup.find("meta", property="og:title")
        og_desc = soup.find("meta", property="og:description")
        title_val = (
            (og_desc.get("content") if og_desc else None)
            or (og_title.get("content") if og_title else None)
            or (soup.title.string if soup.title else None)
            or "Snapchat Spotlight Video"
        )
        found["title"] = str(title_val).strip()

    if not found.get("thumbnail"):
        og_img = soup.find("meta", property="og:image")
        if og_img and og_img.get("content"):
            found["thumbnail"] = og_img["content"].strip()

    has_watermark = not is_clean_snapchat_url(chosen_url)
    return {
        "platform": "snapchat",
        "id": video_id,
        "title": found.get("title", "Snapchat Spotlight Video"),
        "creator": found.get("creator"),
        "creator_username": found.get("creator_username"),
        "thumbnail": found.get("thumbnail"),
        "duration": found.get("duration"),
        "width": found.get("width"),
        "height": found.get("height"),
        "webpage_url": final_url,
        "download_url": chosen_url,
        "has_watermark": has_watermark,
        "filename": sanitize_filename(found.get("title", ""), video_id),
        "formats": [
            {
                "format_id": "mp4-clean" if not has_watermark else "mp4-spotlight",
                "ext": "mp4",
                "width": found.get("width"),
                "height": found.get("height"),
                "url": chosen_url,
                "has_audio": True,
                "has_video": True,
                "has_watermark": has_watermark,
            }
        ],
    }


async def extract_snapchat(url: str) -> Optional[dict[str, Any]]:
    proxies = {"http": PROXY_URL, "https": PROXY_URL} if PROXY_URL else None
    async with AsyncSession(impersonate="chrome", timeout=25) as session:
        resp = await session.get(
            url,
            headers=BROWSER_HEADERS,
            allow_redirects=True,
            proxies=proxies,
        )
        if resp.status_code >= 400:
            return None

        parsed = parse_snapchat_html(resp.text, str(resp.url))
        if not parsed:
            return None

        if parsed["has_watermark"] and parsed.get("creator_username"):
            uname = parsed["creator_username"]
            vid_id = parsed["id"]
            media_hash = extract_media_hash(parsed["download_url"])

            candidate_pages = []
            if vid_id and vid_id != "spotlight":
                candidate_pages.append(f"https://www.snapchat.com/@{uname}/spotlight/{vid_id}")
            candidate_pages.append(f"https://www.snapchat.com/@{uname}")

            for page_url in candidate_pages:
                try:
                    p_resp = await session.get(
                        page_url,
                        headers=BROWSER_HEADERS,
                        allow_redirects=True,
                        proxies=proxies,
                    )
                    if p_resp.status_code >= 400:
                        continue
                    clean_url = _find_matching_clean_url_in_html(
                        p_resp.text, vid_id, media_hash
                    )
                    if clean_url:
                        parsed["download_url"] = clean_url
                        parsed["has_watermark"] = False
                        parsed["formats"][0]["format_id"] = "mp4-clean"
                        parsed["formats"][0]["url"] = clean_url
                        parsed["formats"][0]["has_watermark"] = False
                        break
                except Exception:
                    continue

        return parsed


def _ytdlp_extract_sync(url: str) -> dict[str, Any]:
    ydl_opts: dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "skip_download": True,
        "extract_flat": False,
        "socket_timeout": 20,
    }
    if PROXY_URL:
        ydl_opts["proxy"] = PROXY_URL

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=False)

    if "entries" in info and info["entries"]:
        info = info["entries"][0]

    formats_out = []
    best_progressive = None

    for f in info.get("formats") or []:
        f_url = f.get("url")
        if not f_url:
            continue
        has_video = f.get("vcodec") not in (None, "none")
        has_audio = f.get("acodec") not in (None, "none")
        ext = f.get("ext") or "mp4"
        item = {
            "format_id": f.get("format_id"),
            "ext": ext,
            "width": f.get("width"),
            "height": f.get("height"),
            "filesize": f.get("filesize") or f.get("filesize_approx"),
            "url": f_url,
            "has_video": has_video,
            "has_audio": has_audio,
        }
        formats_out.append(item)
        if has_video and has_audio and ext == "mp4" and not f_url.endswith(".m3u8"):
            best_progressive = item

    direct_url = (
        (best_progressive["url"] if best_progressive else None)
        or info.get("url")
        or (formats_out[-1]["url"] if formats_out else None)
    )
    if not direct_url:
        raise ValueError("No downloadable stream URL found.")

    video_id = str(info.get("id") or "video")
    title = info.get("title") or "Video"
    return {
        "platform": (info.get("extractor_key") or "generic").lower(),
        "id": video_id,
        "title": title,
        "creator": info.get("uploader") or info.get("channel"),
        "thumbnail": info.get("thumbnail"),
        "duration": info.get("duration"),
        "width": info.get("width"),
        "height": info.get("height"),
        "webpage_url": info.get("webpage_url") or url,
        "download_url": direct_url,
        "has_watermark": ".27." in direct_url,
        "filename": sanitize_filename(title, video_id),
        "formats": formats_out[-10:],
    }


async def extract_video_info(url: str) -> dict[str, Any]:
    clean_url = await validate_public_url(url)

    if is_snapchat_url(clean_url):
        try:
            snap_data = await extract_snapchat(clean_url)
            if snap_data:
                return snap_data
        except Exception:
            pass

    try:
        return await asyncio.to_thread(_ytdlp_extract_sync, clean_url)
    except Exception as exc:
        raise HTTPException(
            status_code=422,
            detail=f"Could not extract video. Ensure the link is public and valid. ({exc})",
        )


# ---------------------------------------------------------------------------
# Embedded HTML Frontend
# ---------------------------------------------------------------------------
EMBEDDED_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Snapchat Video Downloader</title>
  <style>
    * { box-sizing: border-box; }
    body {
      font-family: system-ui, -apple-system, sans-serif;
      background: #0f172a;
      color: #f8fafc;
      margin: 0;
      padding: 16px;
      display: flex;
      justify-content: center;
      min-height: 100vh;
    }
    .card {
      width: 100%;
      max-width: 480px;
      background: #1e293b;
      padding: 20px;
      border-radius: 18px;
      box-shadow: 0 12px 30px rgba(0,0,0,.4);
      align-self: flex-start;
      margin-top: 12px;
    }
    h2 { margin: 0 0 6px; font-size: 1.3rem; }
    .sub { margin: 0 0 16px; font-size: 0.9rem; color: #94a3b8; }
    .input-wrap { display: flex; gap: 8px; margin-bottom: 10px; }
    input {
      flex: 1;
      min-width: 0;
      padding: 13px;
      border-radius: 10px;
      border: 1px solid #334155;
      background: #0f172a;
      color: #fff;
      font-size: 15px;
    }
    .paste-btn {
      width: auto;
      padding: 0 14px;
      margin: 0;
      background: #334155;
      color: #f8fafc;
      border: none;
      border-radius: 10px;
      font-weight: 600;
      cursor: pointer;
    }
    button, a.btn {
      display: block;
      width: 100%;
      text-align: center;
      padding: 13px;
      border: none;
      border-radius: 10px;
      font-weight: 700;
      font-size: 15px;
      cursor: pointer;
      text-decoration: none;
      margin-top: 8px;
    }
    button:disabled { opacity: 0.6; cursor: not-allowed; }
    .primary { background: #facc15; color: #000; }
    .download { background: #22c55e; color: #000; }
    .secondary { background: #334155; color: #fff; }
    .meta { margin-top: 12px; font-size: 14px; color: #cbd5e1; word-break: break-word; }
    .meta-sub { margin-top: 4px; font-size: 12px; color: #94a3b8; }
    .badge {
      display: inline-block;
      margin-top: 8px;
      padding: 4px 10px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 700;
    }
    .clean { background: #14532d; color: #86efac; }
    .wm { background: #78350f; color: #fde68a; }
    video {
      width: 100%;
      border-radius: 12px;
      margin-top: 14px;
      background: #000;
      max-height: 440px;
    }
    .hidden { display: none; }
  </style>
</head>
<body>
  <div class="card">
    <h2>Snapchat Video Downloader</h2>
    <p class="sub">Paste a public Snapchat Spotlight, Story, or video link.</p>

    <div class="input-wrap">
      <input id="url" type="url" placeholder="https://www.snapchat.com/spotlight/..." />
      <button class="paste-btn" type="button" onclick="pasteUrl()">Paste</button>
    </div>

    <button id="fetchBtn" class="primary" type="button" onclick="fetchVideo()">Get Video</button>

    <div id="status" class="meta"></div>
    <div id="metaSub" class="meta-sub"></div>
    <div id="badgeWrap"></div>

    <div id="result" class="hidden">
      <video id="preview" controls playsinline></video>
      <a id="dlProxy" class="btn download" href="#" download>Download HD MP4</a>
      <a id="dlDirect" class="btn secondary" href="#" target="_blank" rel="noopener">Open Direct CDN Link</a>
    </div>
  </div>

  <script>
    async function pasteUrl() {
      try {
        const text = await navigator.clipboard.readText();
        if (text) document.getElementById('url').value = text.trim();
      } catch {
        document.getElementById('status').textContent = 'Long-press the input box and tap Paste.';
      }
    }

    async function fetchVideo() {
      const urlInput = document.getElementById('url');
      const fetchBtn = document.getElementById('fetchBtn');
      const status = document.getElementById('status');
      const metaSub = document.getElementById('metaSub');
      const badgeWrap = document.getElementById('badgeWrap');
      const result = document.getElementById('result');
      const url = urlInput.value.trim();

      if (!url) {
        status.textContent = 'Please paste a link first.';
        return;
      }

      fetchBtn.disabled = true;
      fetchBtn.textContent = 'Loading...';
      status.textContent = 'Fetching video... (cold start on free Render may take ~30s)';
      metaSub.textContent = '';
      badgeWrap.innerHTML = '';
      result.classList.add('hidden');

      try {
        const res = await fetch('/api/info?url=' + encodeURIComponent(url));
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || 'Failed to fetch video');

        const videoEl = document.getElementById('preview');
        videoEl.src = data.download_url;
        if (data.thumbnail) videoEl.poster = data.thumbnail;

        document.getElementById('dlProxy').href = data.proxy_download_url;
        document.getElementById('dlDirect').href = data.download_url;

        status.textContent = data.title || 'Ready!';
        const details = [];
        if (data.creator) details.push('Creator: ' + data.creator);
        if (data.duration) details.push('Duration: ' + data.duration + 's');
        metaSub.textContent = details.join(' • ');

        if (data.platform === 'snapchat') {
          badgeWrap.innerHTML = data.has_watermark
            ? '<span class="badge wm">Watermarked public stream (.27) — no clean stream exposed</span>'
            : '<span class="badge clean">Clean HD stream (.1034) — No Watermark</span>';
        }

        result.classList.remove('hidden');
      } catch (e) {
        status.textContent = 'Error: ' + e.message;
      } finally {
        fetchBtn.disabled = false;
        fetchBtn.textContent = 'Get Video';
      }
    }
  </script>
</body>
</html>"""


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
async def root():
    html_path = Path(__file__).resolve().parent / "index.html"
    if html_path.is_file():
        return html_path.read_text(encoding="utf-8")
    return EMBEDDED_HTML


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.get("/api/info", dependencies=[Depends(guard_request)])
async def info_get(request: Request, url: str = Query(..., description="Video page URL")):
    data = await extract_video_info(url)
    base_url = str(request.base_url).rstrip("/")
    data["proxy_download_url"] = f"{base_url}/api/download?url={quote(url, safe='')}"
    return data


@app.post("/api/info", dependencies=[Depends(guard_request)])
async def info_post(request: Request, body: UrlRequest):
    raw_url = str(body.url)
    data = await extract_video_info(raw_url)
    base_url = str(request.base_url).rstrip("/")
    data["proxy_download_url"] = f"{base_url}/api/download?url={quote(raw_url, safe='')}"
    return data


async def _stream_video_response(source_page_url: str, range_header: Optional[str] = None):
    info = await extract_video_info(source_page_url)
    cdn_url = info["download_url"]

    if ".m3u8" in cdn_url.lower():
        raise HTTPException(
            status_code=422,
            detail="This video uses an HLS (.m3u8) stream. Use /api/info to get the stream URL directly.",
        )

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        ),
        "Referer": "https://www.snapchat.com/",
    }
    if range_header:
        headers["Range"] = range_header

    client = httpx.AsyncClient(
        follow_redirects=True,
        timeout=httpx.Timeout(connect=15.0, read=60.0, write=30.0, pool=15.0),
        proxy=PROXY_URL,
    )
    req = client.build_request("GET", cdn_url, headers=headers)
    upstream = await client.send(req, stream=True)

    if upstream.status_code >= 400:
        await upstream.aclose()
        await client.aclose()
        raise HTTPException(
            status_code=502,
            detail=f"Upstream CDN returned status {upstream.status_code}.",
        )

    content_type = upstream.headers.get("content-type", "video/mp4")
    if "text/html" in content_type.lower():
        await upstream.aclose()
        await client.aclose()
        raise HTTPException(
            status_code=502,
            detail="Upstream CDN returned an HTML page instead of a video stream.",
        )

    resp_headers = {
        "Content-Disposition": f'attachment; filename="{info["filename"]}"',
        "Accept-Ranges": upstream.headers.get("accept-ranges", "bytes"),
        "Cache-Control": "no-store",
    }
    if upstream.headers.get("content-length"):
        resp_headers["Content-Length"] = upstream.headers["content-length"]
    if upstream.headers.get("content-range"):
        resp_headers["Content-Range"] = upstream.headers["content-range"]

    async def iter_chunks():
        try:
            async for chunk in upstream.aiter_bytes(chunk_size=65536):
                if chunk:
                    yield chunk
        finally:
            await upstream.aclose()
            await client.aclose()

    return StreamingResponse(
        iter_chunks(),
        status_code=upstream.status_code,
        media_type=content_type,
        headers=resp_headers,
    )


@app.get("/api/download", dependencies=[Depends(guard_request)])
async def download_get(request: Request, url: str = Query(..., description="Video page URL")):
    return await _stream_video_response(unquote(url), request.headers.get("range"))


@app.post("/api/download", dependencies=[Depends(guard_request)])
async def download_post(request: Request, body: UrlRequest):
    return await _stream_video_response(str(body.url), request.headers.get("range"))

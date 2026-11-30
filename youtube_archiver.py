import json
import re
import subprocess
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import feedparser
import pandas as pd
from youtube_transcript_api import YouTubeTranscriptApi

WORK_DIR = Path("./yt_work")
RCLONE_REMOTE = "gdrive:Primary_Vault_5TB"
HISTORY_REMOTE = f"{RCLONE_REMOTE}/_system/crawled_youtube_ids.txt"
CHANNEL_CACHE_REMOTE = f"{RCLONE_REMOTE}/_system/youtube_channel_cache.json"
CHANNELS_FILE = Path("youtube_channels.txt")
JST = timezone(timedelta(hours=9))

MAX_VIDEOS_PER_RUN = 30
MAX_PER_SOURCE = 5
REQUEST_DELAY_SEC = 3.0
SKIP_SHORTS = True
PREFERRED_LANGS = ["ja", "ja-JP", "en", "en-US"]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)


def sanitize_text(text: str) -> str:
    if not text:
        return ""
    return text.encode("utf-8", errors="ignore").decode("utf-8")


def sanitize_filename(name: str, max_len: int = 50) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t\s　]+', "_", name).strip(" ._")
    return cleaned[:max_len] if cleaned else "youtube"


def run_rclone(args: list[str], step_name: str, check: bool = True) -> bool:
    cmd = ["rclone", "--retries", "3", "--low-level-retries", "10"] + args
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        if check:
            print(f"[ERROR in {step_name}]")
            print(res.stdout[-1500:])
            print(res.stderr[-1500:])
            raise RuntimeError(f"{step_name} failed with exit code {res.returncode}")
        return False
    return True


def load_processed_ids(local_path: Path) -> set[str]:
    ok = run_rclone(["copyto", HISTORY_REMOTE, str(local_path)], "YouTube履歴取得", check=False)
    if ok and local_path.exists():
        return {line.strip() for line in local_path.read_text(encoding="utf-8", errors="ignore").splitlines() if line.strip()}
    return set()


def save_processed_ids(local_path: Path, video_ids: set[str]):
    local_path.write_text("\n".join(sorted(video_ids)) + "\n", encoding="utf-8")
    run_rclone(["copyto", str(local_path), HISTORY_REMOTE], "YouTube履歴保存")


def load_channel_cache(local_cache: Path) -> dict[str, str]:
    ok = run_rclone(["copyto", CHANNEL_CACHE_REMOTE, str(local_cache)], "チャンネルキャッシュ取得", check=False)
    if ok and local_cache.exists():
        try:
            return json.loads(local_cache.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def save_channel_cache(local_cache: Path, cache: dict[str, str]):
    local_cache.write_text(json.dumps(cache, ensure_ascii=False, indent=2), encoding="utf-8")
    run_rclone(["copyto", str(local_cache), CHANNEL_CACHE_REMOTE], "チャンネルキャッシュ保存")


def resolve_channel_id(raw_entry: str, cache: dict[str, str]) -> str | None:
    entry = raw_entry.strip()
    if entry in cache:
        return cache[entry]

    if re.fullmatch(r"UC[0-9A-Za-z_-]{22}", entry):
        return entry

    if "feeds/videos.xml" in entry:
        qs = parse_qs(urlparse(entry).query)
        cid = qs.get("channel_id", [""])[0]
        if re.fullmatch(r"UC[0-9A-Za-z_-]{22}", cid):
            return cid

    m_direct = re.search(r"/channel/(UC[0-9A-Za-z_-]{22})", entry)
    if m_direct:
        return m_direct.group(1)

    target_url = f"https://www.youtube.com/{entry}" if entry.startswith("@") else entry
    if not target_url.startswith("http"):
        return None

    try:
        req = urllib.request.Request(
            target_url,
            headers={
                "User-Agent": USER_AGENT,
                "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
                "Cookie": "CONSENT=YES+cb",
            },
        )
        with urllib.request.urlopen(req, timeout=20) as resp:
            html_str = resp.read().decode("utf-8", errors="ignore")

        for pattern in (
            r'"externalId"\s*:\s*"(UC[0-9A-Za-z_-]{22})"',
            r'<meta\s+itemprop="identifier"\s+content="(UC[0-9A-Za-z_-]{22})"',
            r'"channelId"\s*:\s*"(UC[0-9A-Za-z_-]{22})"',
        ):
            found = re.search(pattern, html_str)
            if found:
                cid = found.group(1)
                cache[entry] = cid
                return cid
    except Exception as e:
        print(f"[WARN] チャンネルID解決失敗 ({entry}): {e}")

    return None


def discover_from_rss(rss_url: str, processed_ids: set[str], seen_in_batch: set[str], default_label: str) -> list[dict]:
    feed = feedparser.parse(rss_url, agent=USER_AGENT)
    results = []
    for entry in feed.entries:
        if len(results) >= MAX_PER_SOURCE:
            break
        vid = getattr(entry, "yt_videoid", "").strip()
        link = getattr(entry, "link", "").strip()
        if not vid and "v=" in link:
            vid = parse_qs(urlparse(link).query).get("v", [""])[0]
        if not vid or vid in processed_ids or vid in seen_in_batch:
            continue
        if SKIP_SHORTS and "/shorts/" in link:
            processed_ids.add(vid)
            continue

        results.append({
            "video_id": vid,
            "url": f"https://www.youtube.com/watch?v={vid}",
            "title": getattr(entry, "title", "").strip() or "無題の動画",
            "channel": getattr(entry, "author", "").strip() or default_label,
            "published": getattr(entry, "published", "").strip(),
        })
        seen_in_batch.add(vid)
    return results


def discover_from_search(keyword: str, processed_ids: set[str], seen_in_batch: set[str]) -> list[dict]:
    """search:キーワード 指定時にyt-dlpで新着・関連動画を自動発見する"""
    cmd = [
        "yt-dlp",
        "--quiet",
        "--no-warnings",
        "--flat-playlist",
        "--dump-single-json",
        f"ytsearch{MAX_PER_SOURCE * 2}:{keyword}",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=45, check=False)
    if res.returncode != 0 or not res.stdout.strip():
        print(f"[WARN] キーワード検索失敗 ({keyword})")
        return []

    try:
        data = json.loads(res.stdout)
    except Exception:
        return []

    results = []
    for entry in (data.get("entries") or []):
        if len(results) >= MAX_PER_SOURCE:
            break
        if not isinstance(entry, dict):
            continue
        vid = str(entry.get("id") or "").strip()
        if not vid or vid in processed_ids or vid in seen_in_batch:
            continue
        duration = entry.get("duration")
        if SKIP_SHORTS and isinstance(duration, (int, float)) and duration < 65:
            processed_ids.add(vid)
            continue

        ch_name = str(entry.get("channel") or entry.get("uploader") or f"検索:{keyword}").strip()
        results.append({
            "video_id": vid,
            "url": f"https://www.youtube.com/watch?v={vid}",
            "title": str(entry.get("title") or "無題の動画").strip(),
            "channel": ch_name,
            "published": str(entry.get("upload_date") or ""),
        })
        seen_in_batch.add(vid)
    return results


def format_timestamp(seconds: float) -> str:
    total_sec = max(0, int(seconds))
    hours, rem = divmod(total_sec, 3600)
    mins, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours:02d}:{mins:02d}:{secs:02d}"
    return f"{mins:02d}:{secs:02d}"


def build_readable_transcript(segments: list[tuple[float, str]]) -> str:
    if not segments:
        return ""
    blocks: list[str] = []
    current_lines: list[str] = []
    last_marker_sec = -999.0
    prev_line = ""

    for start_sec, raw_line in segments:
        line = re.sub(r"\s+", " ", raw_line).strip()
        if not line or line == prev_line:
            continue
        prev_line = line

        if start_sec - last_marker_sec >= 60.0:
            if current_lines:
                blocks.append(" ".join(current_lines))
                current_lines = []
            current_lines.append(f"[{format_timestamp(start_sec)}]")
            last_marker_sec = start_sec

        current_lines.append(line)

    if current_lines:
        blocks.append(" ".join(current_lines))

    return "\n\n".join(blocks).strip()


def fetch_via_transcript_api(video_id: str) -> tuple[str, str]:
    try:
        ytt_api = YouTubeTranscriptApi()
        if hasattr(ytt_api, "fetch"):
            fetched = ytt_api.fetch(video_id, languages=PREFERRED_LANGS)
            lang = getattr(fetched, "language_code", "auto")
            segments = [(float(getattr(s, "start", 0.0)), str(getattr(s, "text", ""))) for s in fetched]
            return build_readable_transcript(segments), lang
    except Exception:
        pass

    if hasattr(YouTubeTranscriptApi, "get_transcript"):
        raw_list = YouTubeTranscriptApi.get_transcript(video_id, languages=PREFERRED_LANGS)
        segments = [(float(item.get("start", 0.0)), str(item.get("text", ""))) for item in raw_list]
        return build_readable_transcript(segments), "api"

    return "", ""


def parse_vtt_file(vtt_path: Path) -> str:
    lines = vtt_path.read_text(encoding="utf-8", errors="ignore").splitlines()
    segments: list[tuple[float, str]] = []
    current_sec = 0.0
    ts_pattern = re.compile(r"^(?:(\d{2}):)?(\d{2}):(\d{2})\.\d{3}\s+-->")

    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith(("WEBVTT", "Kind:", "Language:", "NOTE")):
            continue
        m = ts_pattern.match(stripped)
        if m:
            h = int(m.group(1) or 0)
            mins = int(m.group(2))
            secs = int(m.group(3))
            current_sec = h * 3600 + mins * 60 + secs
            continue
        if stripped.isdigit():
            continue
        clean_txt = re.sub(r"<[^>]+>", "", stripped).strip()
        if clean_txt:
            segments.append((current_sec, clean_txt))

    return build_readable_transcript(segments)


def fetch_via_ytdlp_fallback(video_id: str) -> tuple[str, str]:
    sub_dir = WORK_DIR / "subs"
    sub_dir.mkdir(parents=True, exist_ok=True)
    for old in sub_dir.glob(f"{video_id}*"):
        old.unlink(missing_ok=True)

    url = f"https://www.youtube.com/watch?v={video_id}"
    cmd = [
        "yt-dlp",
        "--quiet",
        "--no-warnings",
        "--skip-download",
        "--write-sub",
        "--write-auto-sub",
        "--sub-langs", "ja.*,en.*",
        "--sub-format", "vtt",
        "-o", str(sub_dir / "%(id)s.%(ext)s"),
        url,
    ]
    subprocess.run(cmd, capture_output=True, text=True, timeout=45, check=False)

    vtt_files = sorted(sub_dir.glob(f"{video_id}*.vtt"))
    if not vtt_files:
        return "",

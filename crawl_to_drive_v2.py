#!/usr/bin/env python3
"""
crawl_to_drive_v2.py (v2.3 - muse-xkit X integration)
Multi-source daily crawler -> Parquet + SQLite + latest_digest.md + run_logs.csv
Supports: rss, atom, rdf, html, hn_api, yt_trending, x_user, x_search
"""

import csv
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import feedparser
import pandas as pd
import requests
from bs4 import BeautifulSoup

try:
    import html2text
except ImportError:
    html2text = None

JST = timezone(timedelta(hours=9))
WORKSPACE_DIR = Path(os.environ.get("WORKSPACE_DIR", "workspace"))
CONFIG_DIR = WORKSPACE_DIR / "_config"
DB_DIR = WORKSPACE_DIR / "db"
PARQUET_DIR = WORKSPACE_DIR / "raw_parquet"

TARGETS_CSV = CONFIG_DIR / "crawl_targets.csv"
RUN_LOGS_CSV = CONFIG_DIR / "run_logs.csv"
SQLITE_PATH = DB_DIR / "app.sqlite"
DIGEST_PATH = DB_DIR / "latest_digest.md"

YOUTUBE_API_KEY = os.environ.get("YOUTUBE_API_KEY", "").strip()
XKIT_SCRIPT = os.environ.get("XKIT_SCRIPT", "./muse-xkit/scripts/xkit.py")
GITHUB_RUN_NUMBER = os.environ.get("GITHUB_RUN_NUMBER", "local")

HTTP_TIMEOUT = 20
FULLTEXT_MAX_PER_RUN = 180
FULLTEXT_MAX_CHARS = 30000
HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; PersonalVaultCrawler/2.3; +https://github.com/spotbillp/my-primary-vault)"
}

PARQUET_COLUMNS = [
    "target_id",
    "source_name",
    "category",
    "title",
    "url",
    "published",
    "crawled_at",
    "source_type",
    "summary",
    "content_hash",
    "views",
    "likes",
    "comments",
    "full_text",
    "transcript",
    "text_archived_at",
]


def now_jst() -> datetime:
    return datetime.now(JST)


def make_hash(url: str, title: str) -> str:
    return hashlib.md5(f"{url}|{title}".encode("utf-8", errors="ignore")).hexdigest()


def clean_html_text(raw: str) -> str:
    if not raw:
        return ""
    soup = BeautifulSoup(raw, "html.parser")
    text = soup.get_text(" ", strip=True)
    return re.sub(r"\s+", " ", text).strip()


def init_sqlite(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS items (
            url TEXT PRIMARY KEY,
            target_id TEXT,
            source_name TEXT,
            category TEXT,
            title TEXT,
            published TEXT,
            crawled_at TEXT,
            source_type TEXT,
            summary TEXT,
            content_hash TEXT,
            views REAL,
            likes REAL,
            comments REAL,
            full_text TEXT,
            transcript TEXT,
            text_archived_at TEXT
        )
        """
    )
    existing_cols = {
        row[1] for row in conn.execute("PRAGMA table_info(items)").fetchall()
    }
    for col, col_type in [
        ("views", "REAL"),
        ("likes", "REAL"),
        ("comments", "REAL"),
        ("full_text", "TEXT"),
        ("transcript", "TEXT"),
        ("text_archived_at", "TEXT"),
    ]:
        if col not in existing_cols:
            conn.execute(f"ALTER TABLE items ADD COLUMN {col} {col_type}")
    conn.commit()


def fetch_feed(target: Dict[str, str], crawled_at: str) -> List[Dict[str, Any]]:
    resp = requests.get(target["url"], headers=HEADERS, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    parsed = feedparser.parse(resp.content)
    records = []
    for entry in parsed.entries[:30]:
        url = (entry.get("link") or "").strip()
        title = (entry.get("title") or "").strip()
        if not url or not title:
            continue
        published = (
            entry.get("published")
            or entry.get("updated")
            or entry.get("dc_date")
            or ""
        )
        summary = clean_html_text(entry.get("summary") or entry.get("description") or "")[:500]
        records.append(
            {
                "target_id": target["target_id"],
                "source_name": target["name"],
                "category": target["category"],
                "title": title,
                "url": url,
                "published": str(published),
                "crawled_at": crawled_at,
                "source_type": target["source_type"],
                "summary": summary,
                "content_hash": make_hash(url, title),
                "views": None,
                "likes": None,
                "comments": None,
                "full_text": "",
                "transcript": "",
                "text_archived_at": "",
            }
        )
    return records


def fetch_html_snapshot(target: Dict[str, str], crawled_at: str) -> List[Dict[str, Any]]:
    resp = requests.get(target["url"], headers=HEADERS, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")
    title = (soup.title.string.strip() if soup.title and soup.title.string else target["name"])
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()
    return [
        {
            "target_id": target["target_id"],
            "source_name": target["name"],
            "category": target["category"],
            "title": f"{title} ({crawled_at[:10]})",
            "url": target["url"],
            "published": crawled_at,
            "crawled_at": crawled_at,
            "source_type": "html",
            "summary": text[:500],
            "content_hash": make_hash(target["url"], text[:2000]),
            "views": None,
            "likes": None,
            "comments": None,
            "full_text": text[:FULLTEXT_MAX_CHARS],
            "transcript": "",
            "text_archived_at": crawled_at,
        }
    ]


def fetch_hn_api(target: Dict[str, str], crawled_at: str) -> List[Dict[str, Any]]:
    resp = requests.get(target["url"], headers=HEADERS, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    story_ids = resp.json()[:30]
    records = []
    for sid in story_ids:
        try:
            r = requests.get(
                f"https://hacker-news.firebaseio.com/v0/item/{sid}.json",
                headers=HEADERS,
                timeout=10,
            )
            r.raise_for_status()
            item = r.json() or {}
            title = (item.get("title") or "").strip()
            url = (item.get("url") or f"https://news.ycombinator.com/item?id={sid}").strip()
            if not title:
                continue
            ts = item.get("time")
            published = (
                datetime.fromtimestamp(ts, JST).isoformat() if isinstance(ts, (int, float)) else ""
            )
            score = item.get("score")
            descendants = item.get("descendants")
            records.append(
                {
                    "target_id": target["target_id"],
                    "source_name": target["name"],
                    "category": target["category"],
                    "title": title,
                    "url": url,
                    "published": published,
                    "crawled_at": crawled_at,
                    "source_type": "hn_api",
                    "summary": f"HN score: {score}, comments: {descendants}",
                    "content_hash": make_hash(url, title),
                    "views": None,
                    "likes": float(score) if score is not None else None,
                    "comments": float(descendants) if descendants is not None else None,
                    "full_text": "",
                    "transcript": "",
                    "text_archived_at": "",
                }
            )
        except Exception:
            continue
    return records


def fetch_yt_trending(target: Dict[str, str], crawled_at: str) -> List[Dict[str, Any]]:
    if not YOUTUBE_API_KEY:
        raise RuntimeError("YOUTUBE_API_KEY is not set")
    sep = "&" if "?" in target["url"] else "?"
    api_url = f"{target['url']}{sep}key={YOUTUBE_API_KEY}"
    resp = requests.get(api_url, headers=HEADERS, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    data = resp.json()
    records = []
    for item in data.get("items", []):
        vid = item.get("id")
        snippet = item.get("snippet") or {}
        stats = item.get("statistics") or {}
        if not vid:
            continue
        title = (snippet.get("title") or "").strip()
        channel = (snippet.get("channelTitle") or "").strip()
        url = f"https://www.youtube.com/watch?v={vid}"
        views = float(stats["viewCount"]) if "viewCount" in stats else None
        likes = float(stats["likeCount"]) if "likeCount" in stats else None
        comments = float(stats["commentCount"]) if "commentCount" in stats else None
        records.append(
            {
                "target_id": target["target_id"],
                "source_name": f"YT急上昇:{channel}" if channel else target["name"],
                "category": target["category"],
                "title": title,
                "url": url,
                "published": snippet.get("publishedAt", ""),
                "crawled_at": crawled_at,
                "source_type": "yt_trending",
                "summary": (snippet.get("description") or "").strip()[:500],
                "content_hash": make_hash(url, title),
                "views": views,
                "likes": likes,
                "comments": comments,
                "full_text": "",
                "transcript": "",
                "text_archived_at": "",
            }
        )
    return records


def _extract_x_handle(raw: str) -> str:
    s = raw.strip().rstrip("/")
    for prefix in (
        "https://x.com/",
        "http://x.com/",
        "https://twitter.com/",
        "http://twitter.com/",
    ):
        if s.startswith(prefix):
            s = s[len(prefix) :].split("/")[0]
    return s.lstrip("@")


def _to_float(val: Any) -> Optional[float]:
    try:
        return float(val) if val is not None and str(val).strip() != "" else None
    except (ValueError, TypeError):
        return None


def fetch_xkit_source(target: Dict[str, str], crawled_at: str, count: int = 15) -> List[Dict[str, Any]]:
    if not os.path.exists(XKIT_SCRIPT):
        raise FileNotFoundError(f"muse-xkit not found: {XKIT_SCRIPT}")

    stype = target["source_type"]
    raw_val = target["url"].strip()
    if stype == "x_user":
        handle = _extract_x_handle(raw_val)
        cmd = ["python3", XKIT_SCRIPT, "scrape", handle, "--count", str(count), "--json"]
    elif stype == "x_search":
        cmd = ["python3", XKIT_SCRIPT, "search", raw_val, "--count", str(count), "--json"]
    else:
        return []

    env = os.environ.copy()
    env.setdefault("XKIT_TOR_AUTOPROBE", "0")

    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=75, env=env)
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()[:240]
        raise RuntimeError(f"xkit exit {proc.returncode}: {err}")

    data = json.loads(proc.stdout)
    posts = data.get("posts") or []
    records = []

    for p in posts:
        if not isinstance(p, dict):
            continue
        xmeta = p.get("_xkit") if isinstance(p.get("_xkit"), dict) else {}
        is_rt = bool(xmeta.get("is_repost"))

        raw_text_obj = p.get("raw_text") if isinstance(p.get("raw_text"), dict) else {}
        text = (p.get("text") or raw_text_obj.get("text") or p.get("content") or "").strip()
        if not text:
            continue

        author_obj = p.get("author") if isinstance(p.get("author"), dict) else {}
        handle = str(
            author_obj.get("screen_name")
            or p.get("screen_name")
            or p.get("handle")
            or ""
        ).lstrip("@")

        post_id = str(p.get("id") or p.get("status_id") or "")
        post_url = str(p.get("url") or p.get("status_url") or "").strip()
        if not post_url and handle and post_id:
            post_url = f"https://x.com/{handle}/status/{post_id}"
        if not post_url:
            continue

        published = str(p.get("created_at") or p.get("created_timestamp") or "")
        likes = _to_float(p.get("likes") if p.get("likes") is not None else p.get("like_count"))
        reposts = _to_float(p.get("retweets") if p.get("retweets") is not None else p.get("repost_count"))
        replies = _to_float(p.get("replies") if p.get("replies") is not None else p.get("reply_count"))
        views = _to_float(p.get("views") if p.get("views") is not None else p.get("view_count"))

        prefix = "[RT] " if is_rt else ""
        first_line = text.splitlines()[0][:90]
        title = f"{prefix}@{handle}: {first_line}" if handle else f"{prefix}{first_line}"
        stats_note = f"[likes:{likes or 0:.0f} / rt:{reposts or 0:.0f} / views:{views or 0:.0f}]"

        records.append(
            {
                "target_id": target["target_id"],
                "source_name": target["name"],
                "category": target["category"],
                "title": title,
                "url": post_url,
                "published": published,
                "crawled_at": crawled_at,
                "source_type": stype,
                "summary": f"{stats_note} {text[:260]}",
                "content_hash": make_hash(post_url, title),
                "views": views,
                "likes": likes,
                "comments": replies,
                "full_text": f"{stats_note}\n{text}"[:FULLTEXT_MAX_CHARS],
                "transcript": "",
                "text_archived_at": crawled_at,
            }
        )
    return records


def extract_full_text(url: str) -> str:
    host = urlparse(url).netloc.lower()
    if any(d in host for d in ("youtube.com", "youtu.be", "x.com", "twitter.com")):
        return ""
    try:
        resp = requests.get(url, headers=HEADERS, timeout=12)
        resp.raise_for_status()
        ctype = resp.headers.get("Content-Type", "").lower()
        if "text/html" not in ctype and "application/xhtml" not in ctype:
            return ""
        soup = BeautifulSoup(resp.content, "html.parser")
        for tag in soup(["script", "style", "noscript", "header", "footer", "nav"]):
            tag.decompose()
        main_node = soup.find("article") or soup.find("main") or soup.body
        if not main_node:
            return ""
        if html2text is not None:
            conv = html2text.HTML2Text()
            conv.ignore_links = False
            conv.ignore_images = True
            conv.body_width = 0
            text = conv.handle(str(main_node)).strip()
        else:
            text = re.sub(r"\s+", " ", main_node.get_text(" ", strip=True)).strip()
        return text[:FULLTEXT_MAX_CHARS]
    except Exception:
        return ""


def write_digest(conn: sqlite3.Connection, run_ts: str) -> Tuple[int, int, int]:
    total = conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]
    ft_total = conn.execute(
        "SELECT COUNT(*) FROM items WHERE full_text IS NOT NULL AND LENGTH(TRIM(full_text)) > 0"
    ).fetchone()[0]
    tr_total = conn.execute(
        "SELECT COUNT(*) FROM items WHERE transcript IS NOT NULL AND LENGTH(TRIM(transcript)) > 0"
    ).fetchone()[0]

    cat_rows = conn.execute(
        "SELECT category, COUNT(*) as cnt FROM items GROUP BY category ORDER BY cnt DESC"
    ).fetchall()
    recent_rows = conn.execute(
        """
        SELECT category, source_name, title, url
        FROM items
        ORDER BY crawled_at DESC
        LIMIT 80
        """
    ).fetchall()

    lines = [
        f"# Latest Crawl Digest ({run_ts})",
        "",
        f"- 累計レコード数: {total} 件（記事全文アーカイブ済: {ft_total} 件 / YouTube字幕アーカイブ済: {tr_total} 件）",
        "",
        "## カテゴリ別件数",
    ]
    for cat, cnt in cat_rows:
        lines.append(f"- `{cat}`: {cnt} 件")

    lines.extend(["", "## 最新ピックアップ（直近24時間）"])
    for cat, sname, title, url in recent_rows:
        lines.append(f"- [{cat}] {sname}: [{title}]({url})")

    DIGEST_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return total, ft_total, tr_total


def append_run_log(row: Dict[str, Any]) -> None:
    fieldnames = [
        "run_id",
        "timestamp",
        "runner",
        "job_name",
        "status",
        "records_added",
        "output_file",
        "message",
    ]
    file_exists = RUN_LOGS_CSV.exists() and RUN_LOGS_CSV.stat().st_size > 0
    with RUN_LOGS_CSV.open("a", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


def main() -> None:
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)
    DB_DIR.mkdir(parents=True, exist_ok=True)
    PARQUET_DIR.mkdir(parents=True, exist_ok=True)

    run_dt = now_jst()
    run_ts = run_dt.strftime("%Y-%m-%d %H:%M:%S")
    run_id = f"RUN-{run_dt.strftime('%Y%m%d-%H%M%S')}"
    crawled_at = run_dt.isoformat()

    if not TARGETS_CSV.exists():
        print(f"[ERROR] Missing {TARGETS_CSV}", file=sys.stderr)
        sys.exit(1)

    with TARGETS_CSV.open("r", encoding="utf-8-sig", newline="") as f:
        targets = [
            row
            for row in csv.DictReader(f)
            if str(row.get("enabled", "")).strip().upper() == "TRUE"
        ]

    conn = sqlite3.connect(SQLITE_PATH)
    init_sqlite(conn)
    existing_ft_urls = {
        r[0]
        for r in conn.execute(
            "SELECT url FROM items WHERE full_text IS NOT NULL AND LENGTH(TRIM(full_text)) > 0"
        ).fetchall()
    }

    all_records: List[Dict[str, Any]] = []
    errors: List[str] = []

    for t in targets:
        stype = (t.get("source_type") or "").strip().lower()
        try:
            if stype in ("rss", "atom", "rdf"):
                items = fetch_feed(t, crawled_at)
            elif stype == "html":
                items = fetch_html_snapshot(t, crawled_at)
            elif stype == "hn_api":
                items = fetch_hn_api(t, crawled_at)
            elif stype == "yt_trending":
                items = fetch_yt_trending(t, crawled_at)
            elif stype in ("x_user", "x_search"):
                items = fetch_xkit_source(t, crawled_at)
            else:
                continue
            all_records.extend(items)
        except Exception as e:
            errors.append(f"{t.get('name', t.get('target_id'))}: {e}")

    # Full-text enrichment for non-X / non-YT newly seen articles
    ft_saved_this_run = 0
    for rec in all_records:
        if rec["full_text"]:
            ft_saved_this_run += 1
            continue
        if ft_saved_this_run >= FULLTEXT_MAX_PER_RUN:
            break
        if rec["url"] in existing_ft_urls:
            continue
        text = extract_full_text(rec["url"])
        if text:
            rec["full_text"] = text
            rec["text_archived_at"] = crawled_at
            ft_saved_this_run += 1

    # Save daily Parquet
    parquet_name = f"crawl_{run_dt.strftime('%Y%m%d_%H%M%S')}.parquet"
    parquet_path = PARQUET_DIR / parquet_name
    df = pd.DataFrame(all_records, columns=PARQUET_COLUMNS)
    df.to_parquet(parquet_path, index=False)

    # Upsert into SQLite
    for rec in all_records:
        conn.execute(
            """
            INSERT INTO items (
                url, target_id, source_name, category, title, published,
                crawled_at, source_type, summary, content_hash,
                views, likes, comments, full_text, transcript, text_archived_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(url) DO UPDATE SET
                title=excluded.title,
                crawled_at=excluded.crawled_at,
                summary=CASE WHEN LENGTH(excluded.summary) > 0 THEN excluded.summary ELSE items.summary END,
                views=COALESCE(excluded.views, items.views),
                likes=COALESCE(excluded.likes, items.likes),
                comments=COALESCE(excluded.comments, items.comments),
                 full_text=CASE WHEN LENGTH(excluded.full_text) > 0 THEN excluded.full_text ELSE items.full_text END,
                text_archived_at=CASE WHEN LENGTH(excluded.full_text) > 0 THEN excluded.text_archived_at ELSE items.text_archived_at END
            """,
            (
                rec["url"],
                rec["target_id"],
                rec["source_name"],
                rec["category"],
                rec["title"],
                rec["published"],
                rec["crawled_at"],
                rec["source_type"],
                rec["summary"],
                rec["content_hash"],
                rec["views"],
                rec["likes"],
                rec["comments"],
                rec["full_text"],
                rec["transcript"],
                rec["text_archived_at"],
            ),
        )
    conn.commit()

    total_db, _, _ = write_digest(conn, run_ts)
    conn.close()

    status = "SUCCESS" if not errors else "PARTIAL"
    msg = f"Parquet保存・SQLite更新（累計 {total_db} 件 / 本文保存 {ft_saved_this_run} 件 / 字幕保存 0 件）"
    if errors:
        msg += f" / 一部失敗({len(errors)}件): " + " ; ".join(errors[:3])

    append_run_log(
        {
            "run_id": run_id,
            "timestamp": run_ts,
            "runner": f"GitHub Actions {GITHUB_RUN_NUMBER}",
            "job_name": "multi_source_crawl",
            "status": status,
            "records_added": len(all_records),
            "output_file": f"raw_parquet/{parquet_name}",
            "message": msg,
        }
    )
    print(f"[{status}] {run_id}: {len(all_records)} rows -> {parquet_name}")
    if errors:
        print("Errors:", errors, file=sys.stderr)


if __name__ == "__main__":
    main()

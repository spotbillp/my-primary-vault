#!/usr/bin/env python3
"""
Work space Multi-Source Archiver (v2.2)
- Reads _config/crawl_targets.csv (rss / atom / rdf / hn_api / html / yt_trending)
- Archives FULL article text via trafilatura (never downloads video/audio binaries)
- Archives YouTube transcript text ONLY (with fast-fail circuit breaker on cloud IP block)
- URL-based deduplication + automatic one-time duplicate cleanup
- External-content FTS5 (tokenize='trigram') for fast Japanese & English substring search
- Saves zstd-compressed daily Parquet + updates SQLite + refreshes db/latest_digest.md
"""

import csv
import hashlib
import os
import re
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import feedparser
import pandas as pd
import requests
import trafilatura
from bs4 import BeautifulSoup
from youtube_transcript_api import YouTubeTranscriptApi

# ---- Config ----
JST = timezone(timedelta(hours=9))
WORK_DIR = Path(os.environ.get("WORKSPACE_DIR", "workspace"))
CONFIG_CSV = WORK_DIR / "_config" / "crawl_targets.csv"
RUN_LOGS_CSV = WORK_DIR / "_config" / "run_logs.csv"
RAW_PARQUET_DIR = WORK_DIR / "raw_parquet"
DB_PATH = WORK_DIR / "db" / "app.sqlite"
DIGEST_PATH = WORK_DIR / "db" / "latest_digest.md"

YOUTUBE_API_KEY = os.environ.get("YOUTUBE_API_KEY", "").strip()
RUNNER_NAME = f"GitHub Actions {os.environ.get('GITHUB_RUN_NUMBER', 'local')}"
USER_AGENT = "Mozilla/5.0 (compatible; PersonalArchiver/2.2)"

MAX_FULLTEXT_PER_RUN = int(os.environ.get("MAX_FULLTEXT_PER_RUN", "250"))
MAX_TRANSCRIPTS_PER_RUN = int(os.environ.get("MAX_TRANSCRIPTS_PER_RUN", "80"))
YT_TRANSCRIPT_FAIL_LIMIT = 3  # Stop retrying YouTube transcripts if cloud IP is blocked
MAX_FULLTEXT_CHARS = 50_000
MAX_TRANSCRIPT_CHARS = 60_000
REQUEST_TIMEOUT = 12
MAX_WORKERS = 6

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": USER_AGENT})


# ---- SQLite Schema, Deduplication & Japanese FTS5 Trigram ----
def init_db(conn: sqlite3.Connection) -> int:
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS items (
            target_id TEXT,
            source_name TEXT,
            category TEXT,
            title TEXT,
            url TEXT,
            published TEXT,
            crawled_at TEXT,
            source_type TEXT,
            summary TEXT,
            content_hash TEXT,
            views INTEGER,
            likes INTEGER,
            comments INTEGER,
            full_text TEXT,
            transcript TEXT,
            text_archived_at TEXT
        )
    """)
    existing_cols = {row[1] for row in cur.execute("PRAGMA table_info(items)")}
    for col, col_type in [
        ("full_text", "TEXT"),
        ("transcript", "TEXT"),
        ("text_archived_at", "TEXT"),
    ]:
        if col not in existing_cols:
            cur.execute(f"ALTER TABLE items ADD COLUMN {col} {col_type}")

    cur.execute("CREATE INDEX IF NOT EXISTS idx_items_url ON items(url)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_items_hash ON items(content_hash)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_items_cat_date ON items(category, crawled_at)")

    # Clean up any duplicate URLs (except html ToS snapshots which track changes over time)
    # Keep the row with the longest full_text, then latest rowid
    before_cnt = cur.execute("SELECT COUNT(*) FROM items").fetchone()[0]
    cur.execute("""
        DELETE FROM items
        WHERE source_type != 'html'
          AND url IS NOT NULL AND url != ''
          AND rowid NOT IN (
              SELECT keep_rowid FROM (
                  SELECT rowid AS keep_rowid,
                         ROW_NUMBER() OVER (
                             PARTITION BY url
                             ORDER BY LENGTH(COALESCE(full_text, '')) DESC,
                                      LENGTH(COALESCE(transcript, '')) DESC,
                                      rowid DESC
                         ) AS rn
                  FROM items
                  WHERE source_type != 'html' AND url IS NOT NULL AND url != ''
              ) WHERE rn = 1
          )
    """)
    deduped = before_cnt - cur.execute("SELECT COUNT(*) FROM items").fetchone()[0]

    # Setup or rebuild external-content FTS5 trigram table
    fts_row = cur.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='items_fts'"
    ).fetchone()
    needs_fts_setup = (
        fts_row is None
        or "trigram" not in (fts_row[0] or "").lower()
        or "content='items'" not in (fts_row[0] or "").lower()
    )

    if needs_fts_setup:
        cur.execute("DROP TRIGGER IF EXISTS items_ai")
        cur.execute("DROP TRIGGER IF EXISTS items_ad")
        cur.execute("DROP TRIGGER IF EXISTS items_au")
        cur.execute("DROP TABLE IF EXISTS items_fts")

        cur.execute("""
            CREATE VIRTUAL TABLE items_fts USING fts5(
                title,
                summary,
                full_text,
                transcript,
                url UNINDEXED,
                category UNINDEXED,
                content='items',
                content_rowid='rowid',
                tokenize='trigram'
            )
        """)
        cur.execute("""
            CREATE TRIGGER items_ai AFTER INSERT ON items BEGIN
                INSERT INTO items_fts(rowid, title, summary, full_text, transcript, url, category)
                VALUES (new.rowid, new.title, new.summary, new.full_text, new.transcript, new.url, new.category);
            END
        """)
        cur.execute("""
            CREATE TRIGGER items_ad AFTER DELETE ON items BEGIN
                INSERT INTO items_fts(items_fts, rowid, title, summary, full_text, transcript, url, category)
                VALUES ('delete', old.rowid, old.title, old.summary, old.full_text, old.transcript, old.url, old.category);
            END
        """)
        cur.execute("""
            CREATE TRIGGER items_au AFTER UPDATE ON items BEGIN
                INSERT INTO items_fts(items_fts, rowid, title, summary, full_text, transcript, url, category)
                VALUES ('delete', old.rowid, old.title, old.summary, old.full_text, old.transcript, old.url, old.category);
                INSERT INTO items_fts(rowid, title, summary, full_text, transcript, url, category)
                VALUES (new.rowid, new.title, new.summary, new.full_text, new.transcript, new.url, new.category);
            END
        """)
        cur.execute("INSERT INTO items_fts(items_fts) VALUES('rebuild')")
    elif deduped > 0:
        cur.execute("INSERT INTO items_fts(items_fts) VALUES('rebuild')")

    conn.commit()
    return deduped


def get_already_archived(conn: sqlite3.Connection) -> tuple[set[str], set[str], set[str], set[str]]:
    cur = conn.cursor()
    existing_hashes = {r[0] for r in cur.execute("SELECT content_hash FROM items WHERE content_hash IS NOT NULL")}
    existing_urls = {r[0] for r in cur.execute("SELECT url FROM items WHERE source_type != 'html' AND url IS NOT NULL")}
    archived_fulltext = {r[0] for r in cur.execute("SELECT url FROM items WHERE full_text IS NOT NULL AND LENGTH(full_text) > 100")}
    archived_transcript = {r[0] for r in cur.execute("SELECT url FROM items WHERE transcript IS NOT NULL AND LENGTH(transcript) > 50")}
    return existing_hashes, existing_urls, archived_fulltext, archived_transcript


# ---- Helpers ----
def make_hash(url: str, title: str) -> str:
    return hashlib.sha256(f"{url}|{title}".encode("utf-8", errors="ignore")).hexdigest()[:32]


def extract_youtube_id(url: str) -> str | None:
    if not url:
        return None
    parsed = urlparse(url)
    host = parsed.netloc.lower()
    if "youtube.com" in host:
        if parsed.path == "/watch":
            return parse_qs(parsed.query).get("v", [None])[0]
        m = re.match(r"^/(shorts|live|embed)/([A-Za-z0-9_-]{11})", parsed.path)
        if m:
            return m.group(2)
    elif "youtu.be" in host:
        vid = parsed.path.lstrip("/").split("/")[0]
        if len(vid) == 11:
            return vid
    return None


def fetch_article_full_text(url: str) -> str:
    """Download and extract clean article body text (no images/videos)."""
    try:
        resp = SESSION.get(url, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
        ctype = resp.headers.get("Content-Type", "").lower()
        if "html" not in ctype and "text" not in ctype:
            return ""
        text = trafilatura.extract(
            resp.text,
            url=url,
            include_comments=False,
            include_tables=True,
            output_format="markdown",
        )
        if not text:
            soup = BeautifulSoup(resp.text, "lxml")
            for tag in soup(["script", "style", "nav", "footer", "header"]):
                tag.decompose()
            text = "\n".join(p.get_text(" ", strip=True) for p in soup.find_all("p") if len(p.get_text(strip=True)) > 20)
        return (text or "").strip()[:MAX_FULLTEXT_CHARS]
    except Exception:
        return ""


def fetch_youtube_transcript(video_id: str) -> str:
    """Fetch transcript text ONLY (ja / en priority). Never downloads video files."""
    try:
        api = YouTubeTranscriptApi()
        fetched = api.fetch(video_id, languages=["ja", "en", "en-US", "en-GB"])
        lines = [snip.text.strip() for snip in fetched if getattr(snip, "text", "").strip()]
        return " ".join(lines)[:MAX_TRANSCRIPT_CHARS]
    except Exception:
        try:
            segs = YouTubeTranscriptApi.get_transcript(video_id, languages=["ja", "en", "en-US", "en-GB"])
            lines = [s.get("text", "").strip() for s in segs if s.get("text", "").strip()]
            return " ".join(lines)[:MAX_TRANSCRIPT_CHARS]
        except Exception:
            return ""


# ---- Source Crawlers ----
def crawl_feed(target: dict, now_iso: str) -> list[dict]:
    resp = SESSION.get(target["url"], timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()
    parsed = feedparser.parse(resp.content)
    rows = []
    for entry in parsed.entries[:40]:
        title = (entry.get("title") or "").strip()
        link = (entry.get("link") or "").strip()
        if not title or not link:
            continue
        summary = (entry.get("summary") or entry.get("description") or "").strip()
        summary = BeautifulSoup(summary, "lxml").get_text(" ", strip=True)[:2000]
        published = entry.get("published") or entry.get("updated") or now_iso
        rows.append({
            "target_id": target["target_id"],
            "source_name": target["name"],
            "category": target["category"],
            "title": title,
            "url": link,
            "published": published,
            "crawled_at": now_iso,
            "source_type": target["source_type"],
            "summary": summary,
            "content_hash": make_hash(link, title),
            "views": None,
            "likes": None,
            "comments": None,
            "full_text": "",
            "transcript": "",
            "text_archived_at": "",
        })
    return rows


def crawl_hn_api(target: dict, now_iso: str) -> list[dict]:
    ids = SESSION.get(target["url"], timeout=REQUEST_TIMEOUT).json()[:30]
    rows = []
    for item_id in ids:
        item = SESSION.get(f"https://hacker-news.firebaseio.com/v0/item/{item_id}.json", timeout=8).json()
        if not item or not item.get("title"):
            continue
        url = item.get("url") or f"https://news.ycombinator.com/item?id={item_id}"
        title = item["title"].strip()
        rows.append({
            "target_id": target["target_id"],
            "source_name": target["name"],
            "category": target["category"],
            "title": title,
            "url": url,
            "published": datetime.fromtimestamp(item.get("time", time.time()), JST).isoformat(),
            "crawled_at": now_iso,
            "source_type": "hn_api",
            "summary": f"HN score: {item.get('score', 0)}, comments: {item.get('descendants', 0)}",
            "content_hash": make_hash(url, title),
            "views": None,
            "likes": item.get("score"),
            "comments": item.get("descendants"),
            "full_text": "",
            "transcript": "",
            "text_archived_at": "",
        })
    return rows


def crawl_html_snapshot(target: dict, now_iso: str) -> list[dict]:
    text = fetch_article_full_text(target["url"])
    content_hash = hashlib.sha256(f"{target['url']}|{text[:4000]}".encode("utf-8", errors="ignore")).hexdigest()[:32]
    return [{
        "target_id": target["target_id"],
        "source_name": target["name"],
        "category": target["category"],
        "title": f"{target['name']} Snapshot ({now_iso[:10]})",
        "url": target["url"],
        "published": now_iso,
        "crawled_at": now_iso,
        "source_type": "html",
        "summary": text[:2000],
        "content_hash": content_hash,
        "views": None,
        "likes": None,
        "comments": None,
        "full_text": text,
        "transcript": "",
        "text_archived_at": now_iso if text else "",
    }]


def crawl_yt_trending(target: dict, now_iso: str) -> list[dict]:
    if not YOUTUBE_API_KEY:
        raise RuntimeError("YOUTUBE_API_KEY is not set")
    sep = "&" if "?" in target["url"] else "?"
    api_url = f"{target['url']}{sep}key={YOUTUBE_API_KEY}"
    data = SESSION.get(api_url, timeout=REQUEST_TIMEOUT).json()
    rows = []
    for item in data.get("items", []):
        vid = item["id"]
        sn = item.get("snippet", {})
        st = item.get("statistics", {})
        url = f"https://www.youtube.com/watch?v={vid}"
        title = (sn.get("title") or "").strip()
        channel = (sn.get("channelTitle") or "").strip()
        rows.append({
            "target_id": target["target_id"],
            "source_name": f"YT急上昇:{channel}",
            "category": target["category"],
            "title": title,
            "url": url,
            "published": sn.get("publishedAt", now_iso),
            "crawled_at": now_iso,
            "source_type": "yt_trending",
            "summary": (sn.get("description") or "").strip()[:2000],
            "content_hash": make_hash(url, title),
            "views": int(st["viewCount"]) if "viewCount" in st else None,
            "likes": int(st["likeCount"]) if "likeCount" in st else None,
            "comments": int(st["commentCount"]) if "commentCount" in st else None,
            "full_text": "",
            "transcript": "",
            "text_archived_at": "",
        })
    return rows


# ---- Enrichment (Full Text & YouTube Transcripts with Circuit Breaker) ----
def enrich_rows(
    rows: list[dict],
    archived_fulltext: set[str],
    archived_transcript: set[str],
    now_iso: str,
) -> tuple[int, int]:
    article_targets = []
    yt_targets = []

    for idx, r in enumerate(rows):
        if r["source_type"] == "html" and r["full_text"]:
            continue
        vid = extract_youtube_id(r["url"])
        if vid:
            if r["url"] not in archived_transcript and len(yt_targets) < MAX_TRANSCRIPTS_PER_RUN:
                yt_targets.append((idx, vid, r["url"]))
                archived_transcript.add(r["url"])
        else:
            if r["url"] not in archived_fulltext and len(article_targets) < MAX_FULLTEXT_PER_RUN:
                article_targets.append((idx, r["url"]))
                archived_fulltext.add(r["url"])

    ft_ok = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = {ex.submit(fetch_article_full_text, url): idx for idx, url in article_targets}
        for fut in as_completed(futs):
            idx = futs[fut]
            text = fut.result()
            if text:
                rows[idx]["full_text"] = text
                rows[idx]["text_archived_at"] = now_iso
                ft_ok += 1

    tr_ok = 0
    consecutive_yt_fails = 0
    for idx, vid, _ in yt_targets:
        if consecutive_yt_fails >= YT_TRANSCRIPT_FAIL_LIMIT:
            break  # Cloud IP likely blocked by YouTube; skip remaining to save runtime
        tr = fetch_youtube_transcript(vid)
        if tr:
            rows[idx]["transcript"] = tr
            rows[idx]["text_archived_at"] = now_iso
            tr_ok += 1
            consecutive_yt_fails = 0
        else:
            consecutive_yt_fails += 1

    return ft_ok, tr_ok


# ---- Digest Generation ----
def write_latest_digest(conn: sqlite3.Connection, now_str: str) -> None:
    cur = conn.cursor()
    total = cur.execute("SELECT COUNT(*) FROM items").fetchone()[0]
    with_ft = cur.execute("SELECT COUNT(*) FROM items WHERE full_text IS NOT NULL AND LENGTH(full_text) > 100").fetchone()[0]
    with_tr = cur.execute("SELECT COUNT(*) FROM items WHERE transcript IS NOT NULL AND LENGTH(transcript) > 50").fetchone()[0]
    cats = cur.execute("""
        SELECT category, COUNT(*) FROM items GROUP BY category ORDER BY COUNT(*) DESC
    """).fetchall()

    lines = [
        f"# Latest Crawl Digest ({now_str})",
        "",
        f"- 累計レコード数: {total} 件（記事全文アーカイブ済: {with_ft} 件 / YouTube字幕アーカイブ済: {with_tr} 件）",
        "",
        "## カテゴリ別件数",
    ]
    for cat, cnt in cats:
        lines.append(f"- `{cat}`: {cnt} 件")

    lines.append("\n## 最新ピックアップ（直近24時間）")
    recent = cur.execute("""
        SELECT category, source_name, title, url, COALESCE(views, 0)
        FROM items
        ORDER BY crawled_at DESC
        LIMIT 80
    """).fetchall()
    for cat, src, title, url, views in recent:
        v_str = f" ({views:,} views)" if views else ""
        lines.append(f"- [{cat}] {src}: [{title}]({url}){v_str}")

    DIGEST_PATH.parent.mkdir(parents=True, exist_ok=True)
    DIGEST_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")


# ---- Main ----
def main() -> None:
    now = datetime.now(JST)
    now_iso = now.isoformat()
    run_id = f"RUN-{now.strftime('%Y%m%d-%H%M%S')}"
    ts_str = now.strftime("%Y-%m-%d %H:%M:%S")

    RAW_PARQUET_DIR.mkdir(parents=True, exist_ok=True)
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(DB_PATH)
    deduped = init_db(conn)
    existing_hashes, existing_urls, archived_fulltext, archived_transcript = get_already_archived(conn)

    with open(CONFIG_CSV, "r", encoding="utf-8-sig", newline="") as f:
        targets = [r for r in csv.DictReader(f) if str(r.get("enabled", "")).strip().upper() == "TRUE"]

    all_rows: list[dict] = []
    errors: list[str] = []

    for t in targets:
        stype = t["source_type"].strip().lower()
        try:
            if stype in ("rss", "atom", "rdf"):
                all_rows.extend(crawl_feed(t, now_iso))
            elif stype == "hn_api":
                all_rows.extend(crawl_hn_api(t, now_iso))
            elif stype == "html":
                all_rows.extend(crawl_html_snapshot(t, now_iso))
            elif stype == "yt_trending":
                all_rows.extend(crawl_yt_trending(t, now_iso))
        except Exception as e:
            errors.append(f"{t['name']}: {e}")

    # Enrich with full article text & YouTube transcripts (text only, no video binaries)
    ft_ok, tr_ok = enrich_rows(all_rows, archived_fulltext, archived_transcript, now_iso)

    parquet_name = f"raw_parquet/crawl_{now.strftime('%Y%m%d_%H%M%S')}.parquet"
    if all_rows:
        df = pd.DataFrame(all_rows)
        df.to_parquet(WORK_DIR / parquet_name, index=False, compression="zstd")

        # URL-based deduplication for articles/videos; hash-based for HTML ToS snapshots
        new_rows = []
        seen_urls_this_run: set[str] = set()
        for r in all_rows:
            if r["source_type"] == "html":
                if r["content_hash"] not in existing_hashes:
                    new_rows.append(r)
                    existing_hashes.add(r["content_hash"])
            else:
                if r["url"] not in existing_urls and r["url"] not in seen_urls_this_run:
                    new_rows.append(r)
                    seen_urls_this_run.add(r["url"])
                elif r["full_text"] and r["url"] in existing_urls:
                    # Backfill full_text onto existing URL row if it previously lacked full_text
                    conn.execute(
                        "UPDATE items SET full_text = ?, text_archived_at = ? WHERE url = ? AND (full_text IS NULL OR LENGTH(full_text) <= 100)",
                        (r["full_text"], r["text_archived_at"], r["url"]),
                    )

        if new_rows:
            cur = conn.cursor()
            cur.executemany("""
                INSERT INTO items (
                    target_id, source_name, category, title, url, published, crawled_at,
                    source_type, summary, content_hash, views, likes, comments,
                    full_text, transcript, text_archived_at
                ) VALUES (
                    :target_id, :source_name, :category, :title, :url, :published, :crawled_at,
                    :source_type, :summary, :content_hash, :views, :likes, :comments,
                    :full_text, :transcript, :text_archived_at
                )
            """, new_rows)
        conn.commit()

    if deduped > 0:
        conn.execute("VACUUM")

    total_count = conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]
    write_latest_digest(conn, ts_str)
    conn.close()

    status = "PARTIAL" if errors else "SUCCESS"
    msg = f"Parquet保存・SQLite更新（累計 {total_count} 件 / 本文保存 {ft_ok} 件 / 字幕保存 {tr_ok} 件）"
    if deduped > 0:
        msg += f" / 重複整理 {deduped} 件"
    if errors:
        msg += f" / 一部失敗({len(errors)}件): " + "; ".join(errors[:3])

    log_exists = RUN_LOGS_CSV.exists()
    with open(RUN_LOGS_CSV, "a", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        if not log_exists:
            w.writerow(["run_id", "timestamp", "runner", "job_name", "status", "records_added", "output_file", "message"])
        w.writerow([run_id, ts_str, RUNNER_NAME, "multi_source_crawl", status, len(all_rows), parquet_name, msg])

    print(f"[{status}] {run_id}: fetched={len(all_rows)}, total={total_count}, fulltext={ft_ok}, transcripts={tr_ok}, deduped={deduped}, errors={len(errors)}")


if __name__ == "__main__":
    main()

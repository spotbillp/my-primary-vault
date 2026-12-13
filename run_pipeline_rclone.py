"""rclone 完結型データ収集・SQLite統合スクリプト（RSS / Atom / YouTube Data API v3 / RDF / JSON API / HTML定点監視対応）。"""

from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
from html.parser import HTMLParser
import os
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
import xml.etree.ElementTree as ET

import pandas as pd
import requests

JST = timezone(timedelta(hours=9))
WORK_DIR = Path(os.environ.get("WORK_DIR", "./work"))
CONFIG_DIR = WORK_DIR / "_config"
RAW_DIR = WORK_DIR / "raw_parquet"
DB_DIR = WORK_DIR / "db"

TARGETS_CSV = CONFIG_DIR / "crawl_targets.csv"
LOGS_CSV = CONFIG_DIR / "run_logs.csv"
SQLITE_PATH = DB_DIR / "app.sqlite"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; WorkSpaceRcloneCrawler/2.3)",
    "Accept-Language": "ja,en;q=0.9",
}


def now_jst() -> datetime:
    return datetime.now(JST)


def now_jst_str() -> str:
    return now_jst().strftime("%Y-%m-%d %H:%M:%S")


class _TextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._skip = False
        self._in_title = False
        self.title_parts: list[str] = []
        self.text_parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t in ("script", "style", "noscript"):
            self._skip = True
        elif t == "title":
            self._in_title = True

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t in ("script", "style", "noscript"):
            self._skip = False
        elif t == "title":
            self._in_title = False

    def handle_data(self, data: str) -> None:
        if self._skip:
            return
        cleaned = data.strip()
        if not cleaned:
            return
        if self._in_title:
            self.title_parts.append(cleaned)
        self.text_parts.append(cleaned)


def strip_html(raw: str) -> tuple[str, str]:
    parser = _TextExtractor()
    parser.feed(raw)
    title = re.sub(r"\s+", " ", " ".join(parser.title_parts)).strip()
    text = re.sub(r"\s+", " ", " ".join(parser.text_parts)).strip()
    return title, text


def parse_xml_safe(resp: requests.Response) -> ET.Element:
    """Shift_JIS / EUC-JP 等の日本語XMLも安全にパースする。"""
    try:
        return ET.fromstring(resp.content)
    except (ET.ParseError, ValueError):
        enc = resp.apparent_encoding or "cp932"
        text = resp.content.decode(enc, errors="replace")
        text = re.sub(r'(<\?xml[^>]*encoding=["\'])[^"\']+(["\'])', r"\1utf-8\2", text, count=1)
        return ET.fromstring(text.encode("utf-8"))


def make_row(
    target: dict[str, str],
    title: str,
    url: str,
    published: str = "",
    summary: str = "",
    content_hash: str = "",
    views: int = 0,
    likes: int = 0,
    comments: int = 0,
    source_name_override: str = "",
) -> dict[str, Any]:
    return {
        "target_id": target.get("target_id", ""),
        "source_name": source_name_override or target.get("name", ""),
        "source_type": target.get("source_type", "").strip().lower(),
        "category": target.get("category", ""),
        "title": title.strip(),
        "url": url.strip(),
        "published": published.strip(),
        "summary": summary.strip()[:2000],
        "content_hash": content_hash.strip(),
        "views": views,
        "likes": likes,
        "comments": comments,
        "crawled_at": now_jst_str(),
    }


def ensure_dirs_and_templates() -> None:
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    DB_DIR.mkdir(parents=True, exist_ok=True)

    if not TARGETS_CSV.exists():
        with TARGETS_CSV.open("w", newline="", encoding="utf-8-sig") as f:
            writer = csv.writer(f)
            writer.writerow(["target_id", "name", "source_type", "url", "category", "enabled", "notes"])

    if not LOGS_CSV.exists():
        with LOGS_CSV.open("w", newline="", encoding="utf-8-sig") as f:
            writer = csv.writer(f)
            writer.writerow(["run_id", "timestamp", "runner", "job_name", "status", "records_added", "output_file", "message"])


def load_active_targets() -> list[dict[str, str]]:
    targets: list[dict[str, str]] = []
    with TARGETS_CSV.open("r", newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            if str(row.get("enabled", "")).strip().upper() == "TRUE" and row.get("url"):
                targets.append(row)
    return targets


def append_log(runner: str, job_name: str, status: str, records_added: int, output_file: str, message: str) -> None:
    run_id = f"RUN-{now_jst().strftime('%Y%m%d-%H%M%S')}"
    with LOGS_CSV.open("a", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow([run_id, now_jst_str(), runner, job_name, status, records_added, output_file, message])


def fetch_feed_items(target: dict[str, str], limit: int = 50) -> list[dict[str, Any]]:
    resp = requests.get(target["url"].strip(), timeout=25, headers=HEADERS)
    resp.raise_for_status()
    root = parse_xml_safe(resp)

    rows: list[dict[str, Any]] = []
    # 1. RSS 2.0
    for elem in root.findall(".//item")[:limit]:
        _, desc = strip_html(elem.findtext("description") or "")
        rows.append(make_row(
            target,
            title=elem.findtext("title") or "",
            url=elem.findtext("link") or "",
            published=elem.findtext("pubDate") or "",
            summary=desc,
        ))
    if rows:
        return rows

    # 2. RSS 1.0 / RDF（総務省など官公庁フィード）
    rdf_ns = {
        "rss": "http://purl.org/rss/1.0/",
        "dc": "http://purl.org/dc/elements/1.1/",
    }
    for elem in root.findall(".//rss:item", rdf_ns)[:limit]:
        _, desc = strip_html(elem.findtext("rss:description", default="", namespaces=rdf_ns) or "")
        rows.append(make_row(
            target,
            title=elem.findtext("rss:title", default="", namespaces=rdf_ns) or "",
            url=elem.findtext("rss:link", default="", namespaces=rdf_ns) or "",
            published=elem.findtext("dc:date", default="", namespaces=rdf_ns) or "",
            summary=desc,
        ))
    if rows:
        return rows

    # 3. Atom（YouTube概要欄・再生数・高評価数対応）
    atom_ns = {
        "atom": "http://www.w3.org/2005/Atom",
        "media": "http://search.yahoo.com/mrss/",
    }
    for elem in root.findall(".//atom:entry", atom_ns)[:limit]:
        link_el = elem.find("atom:link", atom_ns)
        link = link_el.attrib.get("href", "") if link_el is not None else ""
        media_desc = elem.findtext("media:group/media:description", default="", namespaces=atom_ns) or ""
        if media_desc:
            desc = media_desc.strip()
        else:
            _, desc = strip_html(
                elem.findtext("atom:summary", default="", namespaces=atom_ns)
                or elem.findtext("atom:content", default="", namespaces=atom_ns)
                or ""
            )
        stat_el = elem.find("media:group/media:community/media:statistics", atom_ns)
        rate_el = elem.find("media:group/media:community/media:starRating", atom_ns)
        views = int(stat_el.attrib.get("views", 0)) if stat_el is not None else 0
        likes = int(rate_el.attrib.get("count", 0)) if rate_el is not None else 0
        rows.append(make_row(
            target,
            title=elem.findtext("atom:title", default="", namespaces=atom_ns) or "",
            url=link,
            published=(
                elem.findtext("atom:updated", default="", namespaces=atom_ns)
                or elem.findtext("atom:published", default="", namespaces=atom_ns)
                or ""
            ),
            summary=desc,
            views=views,
            likes=likes,
        ))
    return rows


def fetch_yt_trending_items(target: dict[str, str]) -> list[dict[str, Any]]:
    """YouTube Data API v3 で日本の公式人気動画（mostPopular）を取得する。"""
    api_key = os.environ.get("YOUTUBE_API_KEY", "").strip()
    if not api_key:
        print("[SKIP] YOUTUBE_API_KEY 未設定のため YouTube人気急上昇Top50 をスキップしました")
        return []

    resp = requests.get(target["url"].strip(), params={"key": api_key}, timeout=25, headers=HEADERS)
    resp.raise_for_status()
    data = resp.json()

    rows: list[dict[str, Any]] = []
    for item in data.get("items", []):
        vid = item.get("id", "")
        snippet = item.get("snippet", {})
        stats = item.get("statistics", {})
        channel = snippet.get("channelTitle", "")
        desc = snippet.get("description", "")
        summary = f"[{channel}] {desc}" if channel else desc
        rows.append(make_row(
            target,
            title=snippet.get("title", ""),
            url=f"https://www.youtube.com/watch?v={vid}" if vid else "",
            published=snippet.get("publishedAt", ""),
            summary=summary,
            views=int(stats.get("viewCount", 0) or 0),
            likes=int(stats.get("likeCount", 0) or 0),
            comments=int(stats.get("commentCount", 0) or 0),
            source_name_override=f"YT急上昇:{channel}" if channel else target.get("name", ""),
        ))
    return rows


def fetch_hn_api_items(target: dict[str, str], limit: int = 30) -> list[dict[str, Any]]:
    resp = requests.get(target["url"].strip(), timeout=20, headers=HEADERS)
    resp.raise_for_status()
    story_ids = resp.json()[:limit]

    def _get_item(item_id: int) -> dict[str, Any] | None:
        r = requests.get(f"https://hacker-news.firebaseio.com/v0/item/{item_id}.json", timeout=15, headers=HEADERS)
        if r.status_code != 200:
            return None
        return r.json()

    rows: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        for item in pool.map(_get_item, story_ids):
            if not item or not item.get("title"):
                continue
            item_id = item.get("id", "")
            url = item.get("url") or f"https://news.ycombinator.com/item?id={item_id}"
            ts = item.get("time")
            pub = datetime.fromtimestamp(ts, tz=JST).strftime("%Y-%m-%d %H:%M:%S") if ts else ""
            score = int(item.get("score", 0) or 0)
            comments = int(item.get("descendants", 0) or 0)
            summary = f"score: {score} | comments: {comments} | by: {item.get('by', '')}"
            rows.append(make_row(target, title=item["title"], url=url, published=pub, summary=summary, likes=score, comments=comments))
    return rows


def fetch_json_items(target: dict[str, str], limit: int = 50) -> list[dict[str, Any]]:
    resp = requests.get(target["url"].strip(), timeout=25, headers=HEADERS)
    resp.raise_for_status()
    data = resp.json()
    if isinstance(data, dict):
        for key in ("items", "results", "data", "articles", "entries"):
            if isinstance(data.get(key), list):
                data = data[key]
                break
    if not isinstance(data, list):
        return []

    rows: list[dict[str, Any]] = []
    for item in data[:limit]:
        if not isinstance(item, dict):
            continue
        title = str(item.get("title") or item.get("name") or item.get("id") or "")
        url = str(item.get("url") or item.get("link") or item.get("html_url") or target["url"])
        pub = str(item.get("published") or item.get("date") or item.get("updated_at") or item.get("created_at") or "")
        summary = str(item.get("summary") or item.get("description") or "")
        rows.append(make_row(target, title=title, url=url, published=pub, summary=summary))
    return rows


def fetch_html_snapshot(target: dict[str, str]) -> list[dict[str, Any]]:
    resp = requests.get(target["url"].strip(), timeout=25, headers=HEADERS)
    resp.raise_for_status()
    page_title, plain_text = strip_html(resp.text)
    content_hash = hashlib.sha256(plain_text.encode("utf-8")).hexdigest()[:16]
    display_title = f"{page_title or target.get('name', 'Snapshot')} [hash:{content_hash[:8]}]"
    return [
        make_row(
            target,
            title=display_title,
            url=target["url"].strip(),
            published=now_jst_str(),
            summary=plain_text[:2000],
            content_hash=content_hash,
        )
    ]


def fetch_target(target: dict[str, str]) -> list[dict[str, Any]]:
    stype = target.get("source_type", "").strip().lower()
    if stype in ("rss", "atom", "rdf"):
        return fetch_feed_items(target)
    if stype == "yt_trending":
        return fetch_yt_trending_items(target)
    if stype == "hn_api":
        return fetch_hn_api_items(target)
    if stype == "json":
        return fetch_json_items(target)
    if stype == "html":
        return fetch_html_snapshot(target)
    return []


def rebuild_sqlite() -> int:
    parquet_files = sorted(RAW_DIR.glob("*.parquet"))
    if not parquet_files:
        return 0

    frames = [pd.read_parquet(p) for p in parquet_files]
    merged = pd.concat(frames, ignore_index=True)
    for col in ("source_type", "summary", "content_hash"):
        if col not in merged.columns:
            merged[col] = ""
        merged[col] = merged[col].fillna("")
    for col in ("views", "likes", "comments"):
        if col not in merged.columns:
            merged[col] = 0
        merged[col] = merged[col].fillna(0).astype(int)

    if "url" in merged.columns:
        merged = merged.drop_duplicates(subset=["url", "content_hash"], keep="last")

    if SQLITE_PATH.exists():
        SQLITE_PATH.unlink()
    with sqlite3.connect(SQLITE_PATH) as conn:
        merged.to_sql("items", conn, if_exists="replace", index=False)
    return len(merged)


def main() -> None:
    runner = os.environ.get("RUNNER_NAME", "GitHub Actions")
    ensure_dirs_and_templates()

    try:
        targets = load_active_targets()
        collected: list[dict[str, Any]] = []
        errors: list[str] = []

        for t in targets:
            if "example.com" in t["url"]:
                continue
            try:
                rows = fetch_target(t)
                collected.extend(rows)
                print(f"[OK] {t.get('name')} ({t.get('source_type')}): {len(rows)} 件")
            except Exception as exc:
                msg = f"{t.get('name')}: {exc}"
                errors.append(msg)
                print(f"[WARN] {msg}")

        if not collected:
            status = "ERROR" if errors else "SUCCESS"
            append_log(
                runner=runner,
                job_name="multi_source_crawl",
                status=status,
                records_added=0,
                output_file="-",
                message="; ".join(errors)[:300] if errors else "有効な対象から新規レコードは取得されませんでした。",
            )
            return

        df = pd.DataFrame(collected)
        parquet_name = f"crawl_{now_jst().strftime('%Y%m%d_%H%M%S')}.parquet"
        df.to_parquet(RAW_DIR / parquet_name, index=False)
        total_rows = rebuild_sqlite()

        status = "PARTIAL" if errors else "SUCCESS"
        msg = f"Parquet保存完了・SQLite更新済み（累計 {total_rows} 件）"
        if errors:
            msg += f" / 一部失敗({len(errors)}件): " + "; ".join(errors)
        append_log(
            runner=runner,
            job_name="multi_source_crawl",
            status=status,
            records_added=len(df),
            output_file=f"raw_parquet/{parquet_name}",
            message=msg[:300],
        )
    except Exception as exc:
        append_log(
            runner=runner,
            job_name="multi_source_crawl",
            status="ERROR",
            records_added=0,
            output_file="-",
            message=str(exc)[:300],
        )
        raise


if __name__ == "__main__":
    main()

import csv
import os
import sqlite3
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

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


def now_jst():
    return datetime.now(JST)


def now_jst_str():
    return now_jst().strftime("%Y-%m-%d %H:%M:%S")


def ensure_dirs():
    for d in (CONFIG_DIR, RAW_DIR, DB_DIR):
        d.mkdir(parents=True, exist_ok=True)
    if not TARGETS_CSV.exists():
        with TARGETS_CSV.open("w", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow(["target_id", "name", "source_type", "url", "category", "enabled", "notes"])
            w.writerow([
                "CT-SAMPLE-01",
                "【サンプル】ニュースRSS",
                "rss",
                "https://example.com/rss.xml",
                "news",
                "FALSE",
                "URLを書き換えてenabledをTRUEにしてください",
            ])
    if not LOGS_CSV.exists():
        with LOGS_CSV.open("w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerow([
                "run_id", "timestamp", "runner", "job_name",
                "status", "records_added", "output_file", "message",
            ])


def append_log(runner, job, status, cnt, out, msg):
    with LOGS_CSV.open("a", newline="", encoding="utf-8-sig") as f:
        csv.writer(f).writerow([
            f"RUN-{now_jst().strftime('%Y%m%d-%H%M%S')}",
            now_jst_str(), runner, job, status, cnt, out, msg,
        ])


def fetch_rss(t, limit=20):
    r = requests.get(t["url"].strip(), timeout=20, headers={"User-Agent": "WorkSpaceRcloneCrawler/1.0"})
    r.raise_for_status()
    root = ET.fromstring(r.content)
    rows = [
        {
            "target_id": t.get("target_id", ""),
            "source_name": t.get("name", ""),
            "category": t.get("category", ""),
            "title": (e.findtext("title") or "").strip(),
            "url": (e.findtext("link") or "").strip(),
            "published": (e.findtext("pubDate") or "").strip(),
            "crawled_at": now_jst_str(),
        }
        for e in root.findall(".//item")[:limit]
    ]
    if not rows:
        ns = {"atom": "http://www.w3.org/2005/Atom"}
        for e in root.findall(".//atom:entry", ns)[:limit]:
            lk = e.find("atom:link", ns)
            rows.append({
                "target_id": t.get("target_id", ""),
                "source_name": t.get("name", ""),
                "category": t.get("category", ""),
                "title": (e.findtext("atom:title", default="", namespaces=ns) or "").strip(),
                "url": (lk.attrib.get("href", "") if lk is not None else "").strip(),
                "published": (
                    e.findtext("atom:updated", default="", namespaces=ns)
                    or e.findtext("atom:published", default="", namespaces=ns)
                    or ""
                ).strip(),
                "crawled_at": now_jst_str(),
            })
    return rows


def rebuild_sqlite():
    ps = sorted(RAW_DIR.glob("*.parquet"))
    if not ps:
        return 0
    df = pd.concat([pd.read_parquet(p) for p in ps], ignore_index=True)
    if "url" in df.columns:
        df = df.drop_duplicates(subset=["url"], keep="last")
    if SQLITE_PATH.exists():
        SQLITE_PATH.unlink()
    with sqlite3.connect(SQLITE_PATH) as conn:
        df.to_sql("items", conn, if_exists="replace", index=False)
    return len(df)


def main():
    runner = os.environ.get("RUNNER_NAME", "GitHub Actions")
    ensure_dirs()
    try:
        with TARGETS_CSV.open("r", newline="", encoding="utf-8-sig") as f:
            targets = [
                r for r in csv.DictReader(f)
                if str(r.get("enabled", "")).strip().upper() == "TRUE" and r.get("url")
            ]
        rows = []
        for t in targets:
            if "example.com" not in t["url"] and t.get("source_type", "").strip().lower() in ("rss", "atom"):
                rows.extend(fetch_rss(t))
        if not rows:
            append_log(runner, "rss_crawl", "SUCCESS", 0, "-", "有効な対象なし（初回テンプレート生成）")
            return
        df = pd.DataFrame(rows)
        pname = f"crawl_{now_jst().strftime('%Y%m%d_%H%M%S')}.parquet"
        df.to_parquet(RAW_DIR / pname, index=False)
        total = rebuild_sqlite()
        append_log(
            runner, "rss_crawl", "SUCCESS", len(df),
            f"raw_parquet/{pname}", f"Parquet保存・SQLite更新（累計 {total} 件）",
        )
    except Exception as e:
        append_log(runner, "rss_crawl", "ERROR", 0, "-", str(e)[:300])
        raise


if __name__ == "__main__":
    main()

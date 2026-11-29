import hashlib
import re
import subprocess
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

import feedparser
import pandas as pd
import trafilatura
from trafilatura.feeds import find_feed_urls

WORK_DIR = Path("./crawl_work")
RCLONE_REMOTE = "gdrive:Primary_Vault_5TB"
HISTORY_REMOTE = f"{RCLONE_REMOTE}/_system/crawled_urls.txt"
SOURCES_FILE = Path("sources.txt")
JST = timezone(timedelta(hours=9))

MAX_ARTICLES_PER_RUN = 30
REQUEST_DELAY_SEC = 2.0

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)


def sanitize_text(text: str) -> str:
    if not text:
        return ""
    return text.encode("utf-8", errors="ignore").decode("utf-8")


def sanitize_filename(name: str, max_len: int = 60) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t]+', "_", name).strip(" ._")
    return cleaned[:max_len] if cleaned else "article"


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


def is_captcha_or_block(html_content: str, text: str) -> bool:
    if len(text.strip()) >= 400:
        return False
    lower_html = html_content.lower()
    markers = (
        "unusual traffic",
        "g-recaptcha",
        "cf-turnstile",
        "cf-challenge",
        "just a moment...",
        "attention required! | cloudflare",
        "ロボットではありません",
        "異常なトラフィック",
    )
    return any(m in lower_html for m in markers)


def load_crawled_history(local_history: Path) -> set[str]:
    ok = run_rclone(["copyto", HISTORY_REMOTE, str(local_history)], "履歴ダウンロード", check=False)
    if ok and local_history.exists():
        lines = local_history.read_text(encoding="utf-8", errors="ignore").splitlines()
        return {line.strip() for line in lines if line.strip()}
    return set()


def save_crawled_history(local_history: Path, urls: set[str]):
    local_history.write_text("\n".join(sorted(urls)) + "\n", encoding="utf-8")
    run_rclone(["copyto", str(local_history), HISTORY_REMOTE], "履歴アップロード")


def load_sources() -> list[str]:
    if not SOURCES_FILE.exists():
        raise FileNotFoundError("sources.txt が見つかりません。")
    sources = []
    for line in SOURCES_FILE.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and line.startswith("http"):
            sources.append(line)
    return sources


def discover_article_urls(source_url: str) -> list[str]:
    """RSSフィード（またはサイトURLから自動検出したRSS）から最新記事URL一覧を取得"""
    feed_urls = [source_url]
    parsed_feed = feedparser.parse(source_url, agent=USER_AGENT)

    # 直接RSSでなかった場合はサイト内のRSSフィードを自動探索
    if not parsed_feed.entries:
        detected = find_feed_urls(source_url)
        if detected:
            feed_urls = detected[:2]

    discovered = []
    for f_url in feed_urls:
        fp = parsed_feed if f_url == source_url and parsed_feed.entries else feedparser.parse(f_url, agent=USER_AGENT)
        for entry in fp.entries[:20]:
            link = getattr(entry, "link", "").strip()
            if link.startswith("http"):
                discovered.append(link)
    return discovered


def fetch_html(url: str) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept-Language": "ja,en;q=0.9"})
    with urllib.request.urlopen(req, timeout=25) as resp:
        raw = resp.read()
        charset = resp.headers.get_content_charset() or "utf-8"
        return raw.decode(charset, errors="ignore")


def run_crawler():
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    local_history = WORK_DIR / "crawled_urls.txt"
    crawled_urls = load_crawled_history(local_history)
    print(f"[INFO] 既知の取得済みURL数: {len(crawled_urls)} 件")

    sources = load_sources()
    if not sources:
        print("[WARN] sources.txt に有効なURLが登録されていません。")
        return

    candidate_urls: list[str] = []
    seen_in_batch: set[str] = set()

    for src in sources:
        print(f"[SCAN] 巡回ソース確認中: {src}")
        try:
            links = discover_article_urls(src)
            for link in links:
                if link not in crawled_urls and link not in seen_in_batch:
                    candidate_urls.append(link)
                    seen_in_batch.add(link)
        except Exception as e:
            print(f"[WARN] ソーススキャン失敗 ({src}): {e}")

    print(f"[INFO] 新着未取得URL: {len(candidate_urls)} 件（今回の上限: {MAX_ARTICLES_PER_RUN} 件）")
    if not candidate_urls:
        print("[INFO] 新着記事はありませんでした。")
        return

    now = datetime.now(JST)
    month_str = now.strftime("%Y-%m")
    records = []

    for target_url in candidate_urls[:MAX_ARTICLES_PER_RUN]:
        time.sleep(REQUEST_DELAY_SEC)
        try:
            html_content = fetch_html(target_url)
            extracted = trafilatura.bare_extraction(
                html_content,
                url=target_url,
                include_links=True,
                include_tables=True,
                favor_recall=True,
                output_format="markdown",
            )
            if extracted is None:
                title, text, pub_date = "", "", ""
            elif isinstance(extracted, dict):
                title = extracted.get("title") or ""
                text = extracted.get("text") or ""
                pub_date = extracted.get("date") or ""
            else:
                title = getattr(extracted, "title", None) or ""
                text = getattr(extracted, "text", None) or ""
                pub_date = getattr(extracted, "date", None) or ""

            title = sanitize_text(title) or "無題の記事"
            text = sanitize_text(text)

            if is_captcha_or_block(html_content, text):
                print(f"[SKIP] CAPTCHA/ブロック画面のためスキップ: {target_url}")
                continue

            if len(text.strip()) < 100:
                print(f"[SKIP] 本文が短すぎるためスキップ: {target_url}")
                continue

            parsed = urlparse(target_url)
            safe_domain = sanitize_filename(parsed.hostname or "unknown", max_len=40)
            url_hash = hashlib.sha256(target_url.encode("utf-8")).hexdigest()[:12]
            base_stem = f"{now.strftime('%Y%m%d_%H%M%S')}_{safe_domain}_{url_hash}"

            # 1. 生HTML保存
            local_html = WORK_DIR / f"{base_stem}.html"
            local_html.write_text(html_content, encoding="utf-8")
            remote_html = f"{RCLONE_REMOTE}/auto_crawl/html/{month_str}/{base_stem}.html"
            run_rclone(["moveto", str(local_html), remote_html], f"HTML転送 ({safe_domain})")

            # 2. 読めるMarkdown保存
            local_md = WORK_DIR / f"{base_stem}.md"
            md_body = (
                f"# {title}\n\n"
                f"- URL: {target_url}\n"
                f"- 公開日: {pub_date or '不明'}\n"
                f"- 収集日時: {now.isoformat()}\n\n---\n\n{text}\n"
            )
            local_md.write_text(md_body, encoding="utf-8")
            remote_md = f"{RCLONE_REMOTE}/auto_crawl/markdown/{month_str}/{base_stem}.md"
            run_rclone(["moveto", str(local_md), remote_md], f"Markdown転送 ({safe_domain})")

            records.append({
                "url": sanitize_text(target_url),
                "domain": safe_domain,
                "title": title,
                "published_at": sanitize_text(str(pub_date)),
                "saved_at": now.isoformat(),
                "source_type": "auto_crawl",
                "text": text,
                "drive_path": remote_html,
            })
            crawled_urls.add(target_url)
            print(f"[SAVED] {title} ({safe_domain})")

        except Exception as e:
            print(f"[WARN] 記事取得失敗 ({target_url}): {e}")

    if records:
        pq_path = WORK_DIR / f"crawl_{int(now.timestamp())}.parquet"
        pd.DataFrame(records).to_parquet(pq_path, engine="pyarrow", compression="zstd", index=False)
        run_rclone(
            ["moveto", str(pq_path), f"{RCLONE_REMOTE}/search_index/auto_crawl/{month_str}/{pq_path.name}"],
            "Parquetインデックス転送",
        )
        save_crawled_history(local_history, crawled_urls)
        print(f"[CRAWL COMPLETE] 新規 {len(records)} 件を保存し、履歴を更新しました。")
    else:
        print("[INFO] 保存対象となる有効な新着記事はありませんでした。")


if __name__ == "__main__":
    run_crawler()

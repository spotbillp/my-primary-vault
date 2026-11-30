import hashlib
import random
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

MAX_ARTICLES_PER_RUN = 150
REQUEST_DELAY_SEC = 1.5
MIN_QUALITY_SCORE = 40  # 40点未満の広告・低品質記事はDriveに保存しない

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

TRUSTED_DOMAINS = (
    "nhk.or.jp", "bbc.co.uk", "publickey1.jp", "zenn.dev", "qiita.com",
    "wired.jp", "sorae.info", "github.com", "arxiv.org",
)

LOW_QUALITY_DOMAINS = (
    "livedoor.jp", "livedoor.biz", "hamusoku.com", "alfalfalfa.com",
    "girlschannel.net", "togetter.com", "matome", "2ch", "5ch",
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


def is_captcha_or_block(raw_lower: str, text: str) -> bool:
    if len(text.strip()) >= 400:
        return False
    markers = (
        "unusual traffic", "g-recaptcha", "cf-turnstile", "cf-challenge",
        "just a moment...", "attention required! | cloudflare",
        "ロボットではありません", "異常なトラフィック",
    )
    return any(m in raw_lower for m in markers)


def evaluate_article_quality(url: str, title: str, text: str, raw_lower: str) -> tuple[int, bool, str]:
    """記事の広告性・情報密度を100点満点で採点し (スコア, 広告フラグ, 評価メモ) を返す"""
    score = 50
    notes = []
    url_low = url.lower()
    title_head = f"{title} {text[:300]}"
    full_check = f"{title}\n{text}"

    # 1. PR・ステマ規制表記・セール連載枠の即除外（0点）
    pr_or_sale_patterns = (
        r"【\s*PR\s*】", r"\[\s*PR\s*\]", r"［\s*PR\s*］", r"^PR[:：\s]",
        r"Sponsored", r"タイアップ記事", r"記事広告", r"提供[:：]",
        r"プロモーションを含みます", r"広告を含みます",
        r"売上の一部が.*還元", r"アソシエイト・プログラム",
        r"お買い得情報", r"ブラックフライデー", r"プライムデー", r"スマイルSALE",
        r"\d{1,3}[％%]OFF", r"[\d,]+円OFF", r"実質半額", r"セール情報",
    )
    if any(re.search(p, full_check, re.IGNORECASE) for p in pr_or_sale_patterns):
        return 0, True, "PR・セール・アフィリエイト記事判定"

    if any(slug in url_low for slug in ("/goodbuy/", "/sale/", "/deal/", "/pr/", "/ad/")):
        return 0, True, "セール・広告専用URL枠"

    # 2. HTML全体＋本文内のアフィリエイト・通販誘導の強い減点
    ad_signals = (
        "amzn.to", "amazon.co.jp/dp", "amazon.co.jp/gp", "tag=",
        "a8.net", "valuecommerce", "rakuten.co.jp", "afl.rakuten",
        "今すぐ購入", "キャンペーン実施中", "期間限定セール",
        "クーポンコード", "公式サイトはこちら", "無料で試す", "資料請求はこちら",
        "最安値で購入", "売れ筋ランキング", "販売中です",
    )
    combined_low = f"{text.lower()}\n{raw_lower}"
    ad_hits = sum(1 for sig in ad_signals if sig in combined_low)
    if ad_hits > 0:
        penalty = min(60, ad_hits * 15)
        score -= penalty
        notes.append(f"販促・通販要素({ad_hits}件:-{penalty})")

    # 3. 釣り見出し・まとめサイト減点
    clickbait_patterns = (r"【悲報】", r"【朗報】", r"【衝撃】", r"【閲覧注意】", r"ｗｗｗ", r"！！+")
    if any(re.search(p, title) for p in clickbait_patterns):
        score -= 15
        notes.append("煽り見出し(-15)")

    domain = (urlparse(url).hostname or "").lower()
    if any(bad in domain for bad in LOW_QUALITY_DOMAINS):
        score -= 20
        notes.append("まとめ・雑談系(-20)")

    # 4. 価格表記（〇〇円）が多すぎる記事はカタログ・宣伝扱いで減点
    price_hits = len(re.findall(r"[\d,]{3,}円", text))
    if price_hits >= 5:
        score -= 25
        notes.append(f"価格羅列({price_hits}件:-25)")

    # 5. 一次情報・統計・技術密度の加点（価格や容量の単なる羅列は除外）
    stat_hits = len(re.findall(r"\d+(?:\.\d+)?\s*(?:%|％|億円|万円|万人|倍|件|社|人|論文|研究)", text))
    if stat_hits >= 8 and price_hits < 3:
        score += 15
        notes.append("統計データ豊富(+15)")
    elif stat_hits >= 3 and price_hits < 3:
        score += 8
        notes.append("統計データあり(+8)")

    if "```" in text or "引用" in text or "参考文献" in text or "出典" in text:
        score += 10
        notes.append("出典・技術記述(+10)")

    if any(good in domain for good in TRUSTED_DOMAINS) or domain.endswith((".go.jp", ".ac.jp")):
        score += 15
        notes.append("信頼ドメイン(+15)")

    # 6. 純粋本文の文章量評価
    char_len = len(text.strip())
    if char_len >= 2000:
        score += 12
        notes.append("詳細解説(+12)")
    elif char_len >= 800:
        score += 6
        notes.append("標準記事(+6)")
    elif char_len < 250:
        score -= 15
        notes.append("短文(-15)")

    final_score = max(0, min(100, score))
    note_str = " / ".join(notes) if notes else "標準"
    return final_score, False, note_str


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


def discover_article_entries(source_url: str) -> list[dict]:
    feed_urls = [source_url]
    parsed_feed = feedparser.parse(source_url, agent=USER_AGENT)

    if not parsed_feed.entries:
        detected = find_feed_urls(source_url)
        if detected:
            feed_urls = detected[:2]

    entries_out = []
    for f_url in feed_urls:
        fp = parsed_feed if f_url == source_url and parsed_feed.entries else feedparser.parse(f_url, agent=USER_AGENT)
        for entry in fp.entries[:20]:
            link = getattr(entry, "link", "").strip()
            if not link.startswith("http"):
                continue

            feed_html = ""
            if hasattr(entry, "content") and entry.content:
                feed_html = entry.content[0].get("value", "")
            if not feed_html:
                feed_html = getattr(entry, "summary", "") or getattr(entry, "description", "")

            entries_out.append({
                "url": link,
                "feed_title": getattr(entry, "title", "").strip(),
                "feed_html": feed_html,
                "published": getattr(entry, "published", "") or getattr(entry, "updated", ""),
            })
    return entries_out


def fetch_html_bytes(url: str) -> bytes:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
        },
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        return resp.read()


def extract_clean_article(payload: bytes | str, url: str) -> tuple[str, str, str]:
    """メニュー・ランキング・フッターを除外し、純粋な記事本文だけを厳格に抽出する"""
    extracted = trafilatura.bare_extraction(
        payload,
        url=url,
        include_links=False,
        include_tables=True,
        include_comments=False,
        favor_precision=True,
        output_format="markdown",
    )
    if extracted is None:
        return "", "", ""
    if isinstance(extracted, dict):
        title = extracted.get("title") or ""
        text = extracted.get("text") or ""
        pub_date = extracted.get("date") or ""
    else:
        title = getattr(extracted, "title", None) or ""
        text = getattr(extracted, "text", None) or ""
        pub_date = getattr(extracted, "date", None) or ""

    return sanitize_text(title), sanitize_text(text), sanitize_text(str(pub_date))


def run_crawler():
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    local_history = WORK_DIR / "crawled_urls.txt"
    crawled_urls = load_crawled_history(local_history)
    print(f"[INFO] 既知の取得済みURL数: {len(crawled_urls)} 件")

    sources = load_sources()
    if not sources:
        print("[WARN] sources.txt に有効なURLが登録されていません。")
        return

    candidates: list[dict] = []
    seen_in_batch: set[str] = set()

    for src in sources:
        try:
            items = discover_article_entries(src)
            for item in items:
                u = item["url"]
                if u not in crawled_urls and u not in seen_in_batch:
                    candidates.append(item)
                    seen_in_batch.add(u)
        except Exception as e:
            print(f"[WARN] ソーススキャン失敗 ({src}): {e}")

    random.shuffle(candidates)
    print(f"[INFO] 新着未取得URL: {len(candidates)} 件（今回の上限: {MAX_ARTICLES_PER_RUN} 件）")
    if not candidates:
        return

    now = datetime.now(JST)
    month_str = now.strftime("%Y-%m")
    records = []

    for item in candidates[:MAX_ARTICLES_PER_RUN]:
        target_url = item["url"]
        time.sleep(REQUEST_DELAY_SEC)

        raw_bytes = b""
        title, text, pub_date = "", "", ""
        used_feed_fallback = False

        try:
            raw_bytes = fetch_html_bytes(target_url)
            title, text, pub_date = extract_clean_article(raw_bytes, target_url)
        except Exception:
            pass

        raw_lower = raw_bytes.decode("utf-8", errors="ignore").lower() if raw_bytes else ""
        blocked = is_captcha_or_block(raw_lower, text)

        if (blocked or len(text.strip()) < 100) and item["feed_html"]:
            f_title, f_text, f_date = extract_clean_article(item["feed_html"], target_url)
            if len(f_text.strip()) >= 80:
                title = f_title or item["feed_title"] or title
                text = f_text
                pub_date = f_date or item["published"] or pub_date
                used_feed_fallback = True
                blocked = False

        title = sanitize_text(title or item["feed_title"]) or "無題の記事"
        pub_date = sanitize_text(pub_date or item["published"])

        if blocked or len(text.strip()) < 100:
            continue

        q_score, is_ad, eval_notes = evaluate_article_quality(target_url, title, text, raw_lower)
        if is_ad or q_score < MIN_QUALITY_SCORE:
            crawled_urls.add(target_url)
            print(f"[DROP:{q_score}点] 広告/低品質のため除外: {title} ({eval_notes})")
            continue

        try:
            parsed = urlparse(target_url)
            safe_domain = sanitize_filename(parsed.hostname or "unknown", max_len=40)
            url_hash = hashlib.sha256(target_url.encode("utf-8")).hexdigest()[:12]
            base_stem = f"{now.strftime('%Y%m%d_%H%M%S')}_{safe_domain}_{url_hash}"

            local_html = WORK_DIR / f"{base_stem}.html"
            if raw_bytes and not used_feed_fallback:
                local_html.write_bytes(raw_bytes)
            else:
                wrapped_html = f"<!DOCTYPE html><html><head><meta charset='utf-8'><title>{title}</title></head><body><h1>{title}</h1>{item['feed_html']}</body></html>"
                local_html.write_text(wrapped_html, encoding="utf-8")

            remote_html = f"{RCLONE_REMOTE}/auto_crawl/html/{month_str}/{base_stem}.html"
            run_rclone(["moveto", str(local_html), remote_html], f"HTML転送 ({safe_domain})")

            local_md = WORK_DIR / f"{base_stem}.md"
            md_body = (
                f"# {title}\n\n"
                f"- **品質スコア:** {q_score} / 100 点（{eval_notes}）\n"
                f"- **URL:** {target_url}\n"
                f"- **公開日:** {pub_date or '不明'}\n"
                f"- **収集日時:** {now.isoformat()}\n\n---\n\n{text}\n"
            )
            local_md.write_text(md_body, encoding="utf-8")
            remote_md = f"{RCLONE_REMOTE}/auto_crawl/markdown/{month_str}/{base_stem}.md"
            run_rclone(["moveto", str(local_md), remote_md], f"Markdown転送 ({safe_domain})")

            records.append({
                "url": sanitize_text(target_url),
                "domain": safe_domain,
                "title": title,
                "published_at": pub_date,
                "saved_at": now.isoformat(),
                "source_type": "auto_crawl",
                "quality_score": q_score,
                "eval_notes": eval_notes,
                "text": text,
                "drive_path": remote_html,
            })
            crawled_urls.add(target_url)
            print(f"[SAVED:{q_score}点] {title} ({safe_domain} / {len(text)}文字)")

        except Exception as e:
            print(f"[WARN] 保存転送エラー ({target_url}): {e}")

    if records:
        pq_path = WORK_DIR / f"crawl_{int(now.timestamp())}.parquet"
        pd.DataFrame(records).to_parquet(pq_path, engine="pyarrow", compression="zstd", index=False)
        run_rclone(
            ["moveto", str(pq_path), f"{RCLONE_REMOTE}/search_index/auto_crawl/{month_str}/{pq_path.name}"],
            "Parquetインデックス転送",
        )
        save_crawled_history(local_history, crawled_urls)
        print(f"[CRAWL COMPLETE] 基準通過 {len(records)} 件を保存し、履歴を更新しました。")
    else:
        save_crawled_history(local_history, crawled_urls)
        print("[INFO] 今回の巡回で品質基準を満たす新着記事はありませんでした。")


if __name__ == "__main__":
    run_crawler()

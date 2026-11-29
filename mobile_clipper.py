import hashlib
import os
import re
import shutil
import subprocess
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pandas as pd
import trafilatura
from pypdf import PdfReader

WORK_DIR = Path("./mobile_work")
RCLONE_REMOTE = "gdrive:Primary_Vault_5TB"
JST = timezone(timedelta(hours=9))


def sanitize_text(text: str) -> str:
    if not text:
        return ""
    return text.encode("utf-8", errors="ignore").decode("utf-8")


def sanitize_filename(name: str, max_len: int = 60) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t]+', "_", name).strip(" ._")
    return (cleaned[:max_len] if cleaned else "document")


def run_rclone(args: list[str], step_name: str):
    cmd = ["rclone", "--retries", "3", "--low-level-retries", "10"] + args
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        print(f"[ERROR in {step_name}]")
        print(res.stdout[-1500:])
        print(res.stderr[-1500:])
        raise RuntimeError(f"{step_name} failed with exit code {res.returncode}")


def extract_clean_url(raw_text: str) -> str:
    match = re.search(r"https?://[^\s\"'<>]+", raw_text)
    if not match:
        return ""
    url = match.group(0)
    parsed = urlparse(url)
    if "google." in parsed.netloc and parsed.path == "/url":
        qs = parse_qs(parsed.query)
        for key in ("q", "url"):
            if key in qs and qs[key][0].startswith("http"):
                return qs[key][0]
    return url


def find_browser_path() -> str | None:
    for name in ("google-chrome", "google-chrome-stable", "chromium", "chromium-browser"):
        found = shutil.which(name)
        if found:
            return found
    return None


def is_captcha_blocked(html_content: str, extracted_text: str) -> bool:
    """中身がCAPTCHAやアクセス拒否のブロック画面かを判定する"""
    if len(extracted_text.strip()) >= 400:
        return False
    lower_html = html_content.lower()
    block_markers = (
        "unusual traffic",
        "g-recaptcha",
        "cf-turnstile",
        "cf-challenge",
        "just a moment...",
        "attention required! | cloudflare",
        "ロボットではありません",
        "異常なトラフィック",
    )
    return any(marker in lower_html for marker in block_markers)


def save_html_with_fallback(url: str, local_html: Path):
    browser_args = (
        '["--no-sandbox", "--disable-setuid-sandbox", '
        '"--disable-blink-features=AutomationControlled", '
        '"--window-size=1920,1080", "--lang=ja-JP"]'
    )
    user_agent = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    )
    cmd = [
        "single-file",
        url,
        str(local_html),
        "--browser-args", browser_args,
        "--user-agent", user_agent,
        "--browser-wait-delay", "2000",
        "--browser-load-max-time", "45000",
    ]
    browser_path = find_browser_path()
    if browser_path:
        cmd.extend(["--browser-executable-path", browser_path])

    res = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
    if res.returncode == 0 and local_html.exists() and local_html.stat().st_size > 0:
        return

    print(f"[WARN] single-file失敗のためフォールバック取得を実行: {res.stderr[-500:]}")
    req = urllib.request.Request(url, headers={"User-Agent": user_agent})
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw_bytes = resp.read()
    local_html.write_bytes(raw_bytes)


def clip_url_from_mobile(raw_input: str):
    url = extract_clean_url(raw_input)
    if not url:
        raise ValueError(f"有効なURLが見つかりません: {raw_input}")

    parsed = urlparse(url)
    print(f"[DEBUG] 抽出したURL: {url}")
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    now = datetime.now(JST)
    url_hash = hashlib.sha256(url.encode("utf-8")).hexdigest()[:12]
    safe_domain = sanitize_filename(parsed.hostname or "unknown", max_len=40)
    month_str = now.strftime("%Y-%m")

    html_filename = f"{now.strftime('%Y%m%d_%H%M%S')}_{safe_domain}_{url_hash}.html"
    local_html = WORK_DIR / html_filename

    save_html_with_fallback(url, local_html)

    html_content = local_html.read_text(encoding="utf-8", errors="ignore")
    extracted = trafilatura.bare_extraction(
        html_content,
        url=url,
        include_links=True,
        include_tables=True,
        output_format="markdown",
    )
    if extracted is None:
        title = "無題の記事"
        text = ""
    elif isinstance(extracted, dict):
        title = extracted.get("title") or "無題の記事"
        text = extracted.get("text") or ""
    else:
        title = getattr(extracted, "title", None) or "無題の記事"
        text = getattr(extracted, "text", None) or ""

    title = sanitize_text(title)
    text = sanitize_text(text)

    if is_captcha_blocked(html_content, text):
        local_html.unlink(missing_ok=True)
        raise RuntimeError(
            "対象サイト側でCAPTCHA/ボット検知が発動したためDriveへの保存を中止しました。"
            "Chromeの「共有＞印刷＞PDFとして保存」で _mobile_inbox へ保存してください。"
        )

    remote_html = f"{RCLONE_REMOTE}/mobile_clips/html/{month_str}/{html_filename}"
    run_rclone(["moveto", str(local_html), remote_html], step_name="rclone (Google Drive転送)")

    if text:
        pq_path = WORK_DIR / f"clip_{int(now.timestamp())}_{url_hash}.parquet"
        df = pd.DataFrame([{
            "url": sanitize_text(url),
            "domain": safe_domain,
            "title": title,
            "saved_at": now.isoformat(),
            "source_type": "mobile_html",
            "text": text,
            "drive_path": remote_html,
        }])
        df.to_parquet(pq_path, engine="pyarrow", compression="zstd", index=False)
        run_rclone(
            ["moveto", str(pq_path), f"{RCLONE_REMOTE}/search_index/mobile/{month_str}/{pq_path.name}"],
            step_name="rclone (検索用インデックス転送)",
        )

    print(f"[MOBILE CLIP DONE] {title} -> {remote_html}")


def process_mobile_pdf_inbox():
    inbox_local = WORK_DIR / "pdf_inbox"
    inbox_local.mkdir(parents=True, exist_ok=True)

    subprocess.run(
        ["rclone", "--retries", "3", "copy", f"{RCLONE_REMOTE}/_mobile_inbox", str(inbox_local)],
        check=False,
    )
    pdf_files = [p for p in inbox_local.iterdir() if p.is_file() and p.suffix.lower() == ".pdf"]
    if not pdf_files:
        print("[INFO] _mobile_inbox に新規PDFはありませんでした。")
        return

    now = datetime.now(JST)
    month_str = now.strftime("%Y-%m")
    records = []

    for pdf_path in pdf_files:
        try:
            reader = PdfReader(str(pdf_path))
            if reader.is_encrypted:
                full_text = "[暗号化PDFのためテキスト未抽出]"
            else:
                full_text = "\n".join(page.extract_text() or "" for page in reader.pages)
        except Exception as e:
            print(f"[WARN] PDFテキスト抽出スキップ ({pdf_path.name}): {e}")
            full_text = "[破損または画像スキャンPDFのためテキスト未抽出]"

        full_text = sanitize_text(full_text)
        file_hash = hashlib.sha256(pdf_path.read_bytes()).hexdigest()[:12]
        safe_stem = sanitize_filename(pdf_path.stem, max_len=50)

        clean_name = f"{now.strftime('%Y%m%d')}_{file_hash}_{safe_stem}.pdf"
        remote_pdf = f"{RCLONE_REMOTE}/mobile_clips/member_pdfs/{month_str}/{clean_name}"

        run_rclone(["copyto", str(pdf_path), remote_pdf], step_name=f"rclone (PDF転送: {pdf_path.name})")
        run_rclone(["deletefile", f"{RCLONE_REMOTE}/_mobile_inbox/{pdf_path.name}"], step_name=f"rclone (受信箱削除: {pdf_path.name})")

        records.append({
            "url": sanitize_text(f"pdf://{pdf_path.name}"),
            "domain": "member_pdf",
            "title": sanitize_text(pdf_path.stem),
            "saved_at": now.isoformat(),
            "source_type": "mobile_pdf",
            "text": full_text,
            "drive_path": remote_pdf,
        })
        print(f"[PDF DONE] {pdf_path.name} -> {remote_pdf}")

    if records:
        pq_path = WORK_DIR / f"pdf_index_{int(now.timestamp())}.parquet"
        pd.DataFrame(records).to_parquet(pq_path, engine="pyarrow", compression="zstd", index=False)
        run_rclone(
            ["moveto", str(pq_path), f"{RCLONE_REMOTE}/search_index/mobile/{month_str}/{pq_path.name}"],
            step_name="rclone (PDFインデックス転送)",
        )


if __name__ == "__main__":
    target_url = os.environ.get("TARGET_URL", "").strip()
    if target_url:
        clip_url_from_mobile(target_url)
    else:
        process_mobile_pdf_inbox()

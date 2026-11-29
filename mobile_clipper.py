import hashlib
import os
import re
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd
import trafilatura
from pypdf import PdfReader

WORK_DIR = Path("./mobile_work")
RCLONE_REMOTE = "gdrive:Primary_Vault_5TB"


def run_cmd(cmd: list[str], step_name: str):
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        print(f"[ERROR in {step_name}]")
        print(res.stdout[-1500:])
        print(res.stderr[-1500:])
        raise RuntimeError(f"{step_name} failed with exit code {res.returncode}")


def extract_clean_url(raw_text: str) -> str:
    match = re.search(r"https?://[^\s\"'<>]+", raw_text)
    return match.group(0) if match else ""


def find_browser_path() -> str | None:
    for name in ("google-chrome", "google-chrome-stable", "chromium", "chromium-browser"):
        found = shutil.which(name)
        if found:
            return found
    return None


def clip_url_from_mobile(raw_input: str):
    print(f"[DEBUG] 受信データ: {repr(raw_input)}")
    url = extract_clean_url(raw_input)
    if not url:
        raise ValueError(f"有効なURLが見つかりません: {raw_input}")

    print(f"[DEBUG] 抽出したURL: {url}")
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc)
    url_hash = hashlib.sha256(url.encode("utf-8")).hexdigest()[:12]
    domain = urlparse(url).netloc or "unknown"
    month_str = now.strftime("%Y-%m")

    html_filename = f"{now.strftime('%Y%m%d_%H%M%S')}_{domain}_{url_hash}.html"
    local_html = WORK_DIR / html_filename

    cmd = [
        "single-file",
        url,
        str(local_html),
        "--browser-args", '["--no-sandbox", "--disable-setuid-sandbox"]',
    ]
    browser_path = find_browser_path()
    if browser_path:
        print(f"[DEBUG] 使用ブラウザ: {browser_path}")
        cmd.extend(["--browser-executable-path", browser_path])

    run_cmd(cmd, step_name="single-file (ページ保存)")

    html_content = local_html.read_text(encoding="utf-8", errors="ignore")
    extracted = trafilatura.bare_extraction(
        html_content,
        url=url,
        include_links=True,
        include_tables=True,
        output_format="markdown",
    )
    if hasattr(extracted, "as_dict"):
        extracted = extracted.as_dict()
    elif not isinstance(extracted, dict):
        extracted = {}

    title = extracted.get("title") or "無題の記事"
    text = extracted.get("text") or ""

    remote_html = f"{RCLONE_REMOTE}/mobile_clips/html/{month_str}/{html_filename}"
    run_cmd(["rclone", "moveto", str(local_html), remote_html], step_name="rclone (Google Drive転送)")

    if text:
        pq_path = WORK_DIR / f"clip_{int(now.timestamp())}_{url_hash}.parquet"
        df = pd.DataFrame([{
            "url": url,
            "domain": domain,
            "title": title,
            "saved_at": now.isoformat(),
            "source_type": "mobile_html",
            "text": text,
            "drive_path": remote_html,
        }])
        df.to_parquet(pq_path, engine="pyarrow", compression="zstd", index=False)
        run_cmd(
            ["rclone", "moveto", str(pq_path), f"{RCLONE_REMOTE}/search_index/mobile/{month_str}/{pq_path.name}"],
            step_name="rclone (検索用インデックス転送)",
        )

    print(f"[MOBILE CLIP DONE] {title} -> {remote_html}")


def process_mobile_pdf_inbox():
    inbox_local = WORK_DIR / "pdf_inbox"
    inbox_local.mkdir(parents=True, exist_ok=True)

    subprocess.run(["rclone", "copy", f"{RCLONE_REMOTE}/_mobile_inbox", str(inbox_local)], check=False)
    pdf_files = list(inbox_local.glob("*.pdf"))
    if not pdf_files:
        return

    now = datetime.now(timezone.utc)
    month_str = now.strftime("%Y-%m")
    records = []

    for pdf_path in pdf_files:
        reader = PdfReader(str(pdf_path))
        full_text = "\n".join(page.extract_text() or "" for page in reader.pages)
        file_hash = hashlib.sha256(pdf_path.read_bytes()).hexdigest()[:12]

        clean_name = f"{now.strftime('%Y%m%d')}_{file_hash}_{pdf_path.name}"
        remote_pdf = f"{RCLONE_REMOTE}/mobile_clips/member_pdfs/{month_str}/{clean_name}"

        run_cmd(["rclone", "copyto", str(pdf_path), remote_pdf], step_name="rclone (PDF転送)")
        run_cmd(["rclone", "deletefile", f"{RCLONE_REMOTE}/_mobile_inbox/{pdf_path.name}"], step_name="rclone (受信箱削除)")

        records.append({
            "url": f"pdf://{pdf_path.name}",
            "domain": "member_pdf",
            "title": pdf_path.stem,
            "saved_at": now.isoformat(),
            "source_type": "mobile_pdf",
            "text": full_text,
            "drive_path": remote_pdf,
        })

    if records:
        pq_path = WORK_DIR / f"pdf_index_{int(now.timestamp())}.parquet"
        pd.DataFrame(records).to_parquet(pq_path, engine="pyarrow", compression="zstd", index=False)
        run_cmd(
            ["rclone", "moveto", str(pq_path), f"{RCLONE_REMOTE}/search_index/mobile/{month_str}/{pq_path.name}"],
            step_name="rclone (PDFインデックス転送)",
        )


if __name__ == "__main__":
    target_url = os.environ.get("TARGET_URL", "").strip()
    if target_url:
        clip_url_from_mobile(target_url)
    else:
        process_mobile_pdf_inbox()

import html
import os
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

WORK_DIR = Path("./search_work")
INDEX_DIR = WORK_DIR / "index"
RCLONE_REMOTE = "gdrive:Primary_Vault_5TB"
JST = timezone(timedelta(hours=9))


def sanitize_filename(name: str, max_len: int = 40) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t\s　]+', "_", name).strip(" ._")
    return cleaned[:max_len] if cleaned else "query"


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


def parse_query(raw_query: str) -> tuple[list[str], list[str]]:
    """スペース区切りの検索語を(必須ワードリスト, 除外ワードリスト)に分解"""
    tokens = [t.strip() for t in re.split(r"[\s　]+", raw_query.strip()) if t.strip()]
    must_have = []
    must_not = []
    for tok in tokens:
        if tok.startswith("-") and len(tok) > 1:
            must_not.append(tok[1:].lower())
        else:
            must_have.append(tok.lower())
    return must_have, must_not


def make_snippet(text: str, keywords: list[str], max_len: int = 240) -> str:
    """最初にキーワードが出現する位置の前後を抜き出して強調表示する"""
    clean_text = re.sub(r"\s+", " ", text).strip()
    if not clean_text:
        return "（本文なし）"

    lower_text = clean_text.lower()
    first_pos = -1
    for kw in keywords:
        idx = lower_text.find(kw)
        if idx != -1 and (first_pos == -1 or idx < first_pos):
            first_pos = idx

    if first_pos == -1:
        snippet = clean_text[:max_len]
    else:
        start = max(0, first_pos - 60)
        end = min(len(clean_text), start + max_len)
        snippet = ("..." if start > 0 else "") + clean_text[start:end] + ("..." if end < len(clean_text) else "")

    for kw in keywords:
        if kw:
            snippet = re.sub(f"({re.escape(kw)})", r"**\1**", snippet, flags=re.IGNORECASE)
    return snippet


def load_all_indexes() -> pd.DataFrame:
    INDEX_DIR.mkdir(parents=True, exist_ok=True)
    run_rclone(["copy", f"{RCLONE_REMOTE}/search_index", str(INDEX_DIR)], "検索インデックス取得", check=False)

    parquet_files = sorted(INDEX_DIR.rglob("*.parquet"))
    if not parquet_files:
        return pd.DataFrame()

    dfs = []
    for pq in parquet_files:
        try:
            dfs.append(pd.read_parquet(pq))
        except Exception as e:
            print(f"[WARN] Parquet読み込みスキップ ({pq.name}): {e}")

    if not dfs:
        return pd.DataFrame()

    df = pd.concat(dfs, ignore_index=True)
    for col in ("url", "domain", "title", "published_at", "saved_at", "source_type", "text", "drive_path"):
        if col not in df.columns:
            df[col] = ""
        df[col] = df[col].fillna("").astype(str)

    # 同一URLが複数インデックスに存在する場合は最新の記録を残す
    df = df.sort_values("saved_at", ascending=False).drop_duplicates(subset=["url"], keep="first")
    return df.reset_index(drop=True)


def run_search():
    raw_query = os.environ.get("SEARCH_QUERY", "").strip()
    domain_filter = os.environ.get("DOMAIN_FILTER", "").strip().lower()
    month_filter = os.environ.get("MONTH_FILTER", "").strip()
    try:
        max_results = max(1, min(200, int(os.environ.get("MAX_RESULTS", "30").strip() or "30")))
    except ValueError:
        max_results = 30

    if not raw_query:
        raise ValueError("検索キーワード（query）が入力されていません。")

    must_have, must_not = parse_query(raw_query)
    print(f"[SEARCH] キーワード: {must_have} / 除外: {must_not} / サイト: '{domain_filter}' / 月: '{month_filter}'")

    df = load_all_indexes()
    total_docs = len(df)
    print(f"[INFO] 検索対象アーカイブ総数: {total_docs} 件")

    if total_docs == 0:
        summary_msg = "## 検索結果: 0 件\n\nまだ Google Drive の `search_index` にデータが保存されていません。先にクローラーを実行してください。\n"
        write_github_summary(summary_msg)
        return

    # 1. 月・ドメインによる事前絞り込み
    if month_filter:
        df = df[df["saved_at"].str.startswith(month_filter)]
    if domain_filter:
        df = df[
            df["domain"].str.lower().str.contains(re.escape(domain_filter), regex=True)
            | df["url"].str.lower().str.contains(re.escape(domain_filter), regex=True)
        ]

    # 2. 全文AND検索＆除外フィルタ＆関連度スコア計算
    matched_rows = []
    for _, row in df.iterrows():
        title_low = row["title"].lower()
        text_low = row["text"].lower()
        combined = f"{title_low}\n{text_low}\n{row['domain'].lower()}"

        if any(ng in combined for ng in must_not):
            continue
        if not all(kw in combined for kw in must_have):
            continue

        # タイトル一致を重み付けし、出現回数が多い順に並べる
        score = 0
        for kw in must_have:
            score += title_low.count(kw) * 10
            score += text_low.count(kw)

        matched_rows.append((score, row["saved_at"], row))

    matched_rows.sort(key=lambda x: (x[0], x[1]), reverse=True)
    total_hits = len(matched_rows)
    top_rows = [item[2] for item in matched_rows[:max_results]]

    now = datetime.now(JST)
    lines = [
        f"# Vault 横断検索結果: `{raw_query}`",
        "",
        f"- **検索日時:** {now.strftime('%Y-%m-%d %H:%M:%S')} (JST)",
        f"- **検索対象総数:** {total_docs:,} 件",
        f"- **ヒット件数:** {total_hits:,} 件（上位 {len(top_rows)} 件を表示）",
    ]
    if domain_filter:
        lines.append(f"- **サイト絞り込み:** `{domain_filter}`")
    if month_filter:
        lines.append(f"- **保存月絞り込み:** `{month_filter}`")
    lines.extend(["", "---", ""])

    if not top_rows:
        lines.append("条件に一致する記事・投稿は見つかりませんでした。キーワードを短くするか、別の言葉で試してください。")
    else:
        # クイック一覧テーブル
        lines.extend([
            "## ヒット一覧",
            "",
            "| No. | 保存日時 | サイト | タイトル |",
            "| :--- | :--- | :--- | :--- |",
        ])
        for idx, r in enumerate(top_rows, 1):
            saved_short = r["saved_at"][:16].replace("T", " ")
            safe_title = r["title"].replace("|", "｜").replace("\n", " ")[:60]
            lines.append(f"| {idx} | {saved_short} | `{r['domain']}` | [{safe_title}]({r['url']}) |")

        lines.extend(["", "---", "", "## 抜粋・本文プレビュー", ""])

        for idx, r in enumerate(top_rows, 1):
            snippet = make_snippet(r["text"], must_have)
            escaped_body = html.escape(r["text"])
            lines.extend([
                f"### {idx}. {r['title']}",
                f"- **URL:** {r['url']}",
                f"- **サイト:** `{r['domain']}` / **保存日時:** {r['saved_at'][:19].replace('T', ' ')}",
                f"- **Drive保存先:** `{r['drive_path']}`",
                "",
                f"> {snippet}",
                "",
                "<details>",
                f"<summary>本文全文を開く（{len(r['text']):,} 文字）</summary>",
                "",
                escaped_body,
                "",
                "</details>",
                "",
                "---",
                "",
            ])

    report_md = "\n".join(lines)

    # 1. Google Drive に検索結果Markdownを保存
    safe_q = sanitize_filename(raw_query)
    report_filename = f"search_{now.strftime('%Y%m%d_%H%M%S')}_{safe_q}.md"
    local_report = WORK_DIR / report_filename
    local_report.write_text(report_md, encoding="utf-8")
    remote_report = f"{RCLONE_REMOTE}/_search_results/{report_filename}"
    run_rclone(["moveto", str(local_report), remote_report], "検索結果レポート保存")
    print(f"[SEARCH DONE] {total_hits} 件ヒット -> {remote_report}")

    # 2. GitHub Actions の画面下部（Summary）にも直接表示（1MB上限対策付き）
    write_github_summary(report_md[:850_000])


def write_github_summary(markdown_text: str):
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write(markdown_text + "\n")


if __name__ == "__main__":
    run_search()

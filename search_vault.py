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
    return cleaned[:max_len] if cleaned else "ranking"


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
    tokens = [t.strip() for t in re.split(r"[\s　]+", raw_query.strip()) if t.strip()]
    must_have, must_not = [], []
    for tok in tokens:
        if tok.startswith("-") and len(tok) > 1:
            must_not.append(tok[1:].lower())
        else:
            must_have.append(tok.lower())
    return must_have, must_not


def make_snippet(text: str, keywords: list[str], max_len: int = 240) -> str:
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
        snippet = clean_text[:max_len] + ("..." if len(clean_text) > max_len else "")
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
    for col in ("url", "domain", "title", "published_at", "saved_at", "source_type", "text", "drive_path", "eval_notes"):
        if col not in df.columns:
            df[col] = ""
        df[col] = df[col].fillna("").astype(str)

    if "quality_score" not in df.columns:
        df["quality_score"] = 50
    df["quality_score"] = pd.to_numeric(df["quality_score"], errors="coerce").fillna(50).astype(int)

    df = df.sort_values("saved_at", ascending=False).drop_duplicates(subset=["url"], keep="first")
    return df.reset_index(drop=True)


def run_search():
    raw_query = os.environ.get("SEARCH_QUERY", "").strip()
    domain_filter = os.environ.get("DOMAIN_FILTER", "").strip().lower()
    month_filter = os.environ.get("MONTH_FILTER", "").strip()
    sort_by = os.environ.get("SORT_BY", "score").strip().lower()
    try:
        min_score = max(0, min(100, int(os.environ.get("MIN_SCORE", "55").strip() or "55")))
    except ValueError:
        min_score = 55
    try:
        max_results = max(1, min(200, int(os.environ.get("MAX_RESULTS", "30").strip() or "30")))
    except ValueError:
        max_results = 30

    must_have, must_not = parse_query(raw_query)
    df = load_all_indexes()
    total_docs = len(df)

    if total_docs == 0:
        write_github_summary("## 検索結果: 0 件\n\nまだ Google Drive にデータが保存されていません。\n")
        return

    df = df[df["quality_score"] >= min_score]
    if month_filter:
        df = df[df["saved_at"].str.startswith(month_filter)]
    if domain_filter:
        df = df[
            df["domain"].str.lower().str.contains(re.escape(domain_filter), regex=True)
            | df["url"].str.lower().str.contains(re.escape(domain_filter), regex=True)
        ]

    matched_rows = []
    for _, row in df.iterrows():
        title_low = row["title"].lower()
        text_low = row["text"].lower()
        combined = f"{title_low}\n{text_low}\n{row['domain'].lower()}"

        if must_not and any(ng in combined for ng in must_not):
            continue
        if must_have and not all(kw in combined for kw in must_have):
            continue

        kw_bonus = sum((title_low.count(kw) * 5 + text_low.count(kw)) for kw in must_have)
        total_rank = (row["quality_score"] * 10) + kw_bonus
        matched_rows.append((total_rank, int(row["quality_score"]), row["saved_at"], row))

    if sort_by == "date":
        matched_rows.sort(key=lambda x: (x[2], x[1]), reverse=True)
    else:
        matched_rows.sort(key=lambda x: (x[0], x[2]), reverse=True)

    total_hits = len(matched_rows)
    top_rows = [item[3] for item in matched_rows[:max_results]]

    now = datetime.now(JST)
    heading_label = f"`{raw_query}`" if raw_query else "高評価記事ランキング（全ジャンル）"
    lines = [
        f"# Vault 評価・検索レポート: {heading_label}",
        "",
        f"- **実行日時:** {now.strftime('%Y-%m-%d %H:%M:%S')} (JST)",
        f"- **アーカイブ総数:** {total_docs:,} 件 / **基準クリア（{min_score}点以上）:** {total_hits:,} 件",
        f"- **並び順:** {'品質スコア優先' if sort_by != 'date' else '新着順'}（上位 {len(top_rows)} 件を表示）",
        "",
        "---",
        "",
    ]

    if not top_rows:
        lines.append(f"条件（最低スコア {min_score}点以上）に一致する記事はありませんでした。最低スコアを下げて再試行してください。")
    else:
        lines.extend([
            "## 評価ランク一覧",
            "",
            "| No. | 評価 | サイト | タイトル | 評価内訳 |",
            "| :--- | :--- | :--- | :--- | :--- |",
        ])
        for idx, r in enumerate(top_rows, 1):
            safe_title = r["title"].replace("|", "｜").replace("\n", " ")[:55]
            notes = r["eval_notes"] or "旧データ"
            lines.append(f"| {idx} | **{r['quality_score']}点** | `{r['domain']}` | [{safe_title}]({r['url']}) | {notes} |")

        lines.extend(["", "---", "", "## 抜粋・本文プレビュー", ""])

        for idx, r in enumerate(top_rows, 1):
            snippet = make_snippet(r["text"], must_have)
            escaped_body = html.escape(r["text"])
            lines.extend([
                f"### {idx}. [{r['quality_score']}点] {r['title']}",
                f"- **評価内訳:** {r['eval_notes'] or '旧データ'}",
                f"- **URL:** {r['url']}",
                f"- **サイト:** `{r['domain']}` / **保存日時:** {r['saved_at'][:19].replace('T', ' ')}",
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
    safe_q = sanitize_filename(raw_query)
    report_filename = f"eval_{now.strftime('%Y%m%d_%H%M%S')}_{safe_q}.md"
    local_report = WORK_DIR / report_filename
    local_report.write_text(report_md, encoding="utf-8")
    remote_report = f"{RCLONE_REMOTE}/_search_results/{report_filename}"
    run_rclone(["moveto", str(local_report), remote_report], "評価レポート保存")
    print(f"[DONE] {total_hits} 件抽出 -> {remote_report}")

    write_github_summary(report_md[:850_000])


def write_github_summary(markdown_text: str):
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write(markdown_text + "\n")


if __name__ == "__main__":
    run_search()

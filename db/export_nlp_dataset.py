"""Export and measure the raw material for the self-trained NLP model.

Step 1 of HANDOFF_MODEL_NLP.md. Read-only: it never writes to any database.

Joins Silver (`articles_clean`, AI-relevant only) with the existing Groq labels
in Gold (`article_analysis`, model_name 'groq:%') on (urlhash, content_hash).
Silver and Gold are separate servers, so the join happens here in Python.

Every AI-relevant article gets a time-based split: the oldest go to train, the
newest to test, so evaluation mirrors the model meeting news it has never seen.

Run inside the Airflow worker (it already has the DB env and the bind-mounted,
git-ignored `output/` folder). `db/` is not mounted there, so pipe the file in:

    docker compose exec -T airflow-worker python - --stats-only < db/export_nlp_dataset.py
    docker compose exec -T airflow-worker python - < db/export_nlp_dataset.py

With --all, every Silver article is exported (NER and sentiment are not
AI-specific); `is_ai_relevant` on each line says which ones feed the topic model.

Writes to --out (default /opt/airflow/output/nlp_dataset):
    articles.jsonl   one article per line, with split and Groq label if any
    stats.json       the numbers printed at the end
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

for candidate in (Path(__file__).resolve().parents[1] / "dags", Path("/opt/airflow/dags")):
    if candidate.is_dir():
        sys.path.insert(0, str(candidate))
        break

SILVER_FIELDS = ["urlhash", "url", "source", "title", "content_clean", "published_at",
                 "tag", "content_hash", "quality_issues", "is_ai_relevant"]
GOLD_FIELDS = ["urlhash", "content_hash", "model_name", "analysis_version", "taxonomy_version",
               "topics", "sentiment", "entities", "summary", "needs_review", "analyzed_at"]
LABEL_KEYS = ["model_name", "analysis_version", "taxonomy_version", "topics", "sentiment",
              "entities", "summary", "needs_review"]


def latest_labels(gold_rows):
    """Newest Groq label per (urlhash, content_hash)."""
    best = {}
    for r in gold_rows:
        g = dict(zip(GOLD_FIELDS, r))
        key = (g["urlhash"], g["content_hash"])
        cur = best.get(key)
        if cur is None or str(g["analyzed_at"] or "") > str(cur["analyzed_at"] or ""):
            best[key] = g
    return best


def build_records(silver_rows, gold_rows):
    """One record per AI-relevant Silver article, carrying its Groq label when
    the label was made from the same content version. A label for an older
    content_hash is stale (the article changed since) and is only counted."""
    labels = latest_labels(gold_rows)
    labelled_urls = {k[0] for k in labels}
    records = []
    for r in silver_rows:
        s = dict(zip(SILVER_FIELDS, r))
        g = labels.get((s["urlhash"], s["content_hash"]))
        s["published_at"] = s["published_at"].isoformat() if hasattr(s["published_at"], "isoformat") else s["published_at"]
        s["tag"] = list(s["tag"] or [])
        s["quality_issues"] = s["quality_issues"] or []
        s["n_chars"] = len(s["content_clean"] or "")
        s["groq_label"] = {k: g[k] for k in LABEL_KEYS} if g else None
        s["groq_label_stale"] = g is None and s["urlhash"] in labelled_urls
        records.append(s)
    return records


def assign_time_split(records, val_frac=0.10, test_frac=0.15):
    """Oldest -> train, then val, newest -> test. Undated articles go to train:
    without a date they cannot be placed in time, and train is the only split
    where a misplaced article does not leak future news into evaluation."""
    dated = sorted((r for r in records if r["published_at"]), key=lambda r: (r["published_at"], r["urlhash"]))
    n = len(dated)
    n_test, n_val = round(n * test_frac), round(n * val_frac)
    for i, r in enumerate(dated):
        r["split"] = "test" if i >= n - n_test else "val" if i >= n - n_test - n_val else "train"
    for r in records:
        r.setdefault("split", "train")
    return records


def _percentiles(values, ps=(10, 50, 90)):
    if not values:
        return {}
    v = sorted(values)
    return {f"p{p}": v[min(len(v) - 1, round(p / 100 * (len(v) - 1)))] for p in ps}


def compute_stats(records, silver_total=None, gold_by_model=None, min_chars=300):
    labelled = [r for r in records if r["groq_label"]]
    dates = sorted(r["published_at"] for r in records if r["published_at"])
    split_range = {}
    for sp in ("train", "val", "test"):
        d = sorted(r["published_at"] for r in records if r["split"] == sp and r["published_at"])
        split_range[sp] = {"n": sum(r["split"] == sp for r in records),
                           "labelled": sum(r["split"] == sp and bool(r["groq_label"]) for r in records),
                           "from": d[0] if d else None, "to": d[-1] if d else None}
    n_ai = sum(bool(r.get("is_ai_relevant", True)) for r in records)
    return {
        "silver_total": silver_total,
        "exported": len(records),
        "ai_relevant": n_ai,
        "ai_relevant_ratio": round(n_ai / silver_total, 4) if silver_total else None,
        "date_range": {"from": dates[0] if dates else None, "to": dates[-1] if dates else None},
        "undated": sum(not r["published_at"] for r in records),
        "by_source": dict(Counter(r["source"] for r in records).most_common()),
        "by_month": dict(sorted(Counter((r["published_at"] or "unknown")[:7] for r in records).items())),
        "content_chars": _percentiles([r["n_chars"] for r in records]),
        f"shorter_than_{min_chars}_chars": sum(r["n_chars"] < min_chars for r in records),
        "with_quality_issues": sum(bool(r["quality_issues"]) for r in records),
        "groq_labelled": len(labelled),
        "groq_label_stale": sum(r["groq_label_stale"] for r in records),
        "unlabelled": len(records) - len(labelled),
        "topics": dict(Counter(t for r in labelled for t in r["groq_label"]["topics"]).most_common()),
        "sentiment": dict(Counter(r["groq_label"]["sentiment"] for r in labelled).most_common()),
        "entity_types": dict(Counter((e.get("type") or "?") for r in labelled
                                     for e in (r["groq_label"]["entities"] or []) if isinstance(e, dict)).most_common()),
        "entities_per_article": _percentiles([len(r["groq_label"]["entities"] or []) for r in labelled]),
        "splits": split_range,
        "gold_rows_by_model": gold_by_model or {},
    }


def fetch(all_articles=False):
    from script.repository import db
    where = "" if all_articles else "WHERE is_ai_relevant"
    with db("SILVER") as c, c.cursor() as q:
        q.execute("SELECT count(*) FROM articles_clean")
        silver_total = int(q.fetchone()[0])
        q.execute(f"SELECT {','.join(SILVER_FIELDS)} FROM articles_clean {where} ORDER BY published_at NULLS LAST, urlhash")
        silver_rows = q.fetchall()
    with db("GOLD") as c, c.cursor() as q:
        q.execute("SELECT model_name, count(*) FROM article_analysis GROUP BY 1 ORDER BY 2 DESC")
        gold_by_model = {r[0]: int(r[1]) for r in q.fetchall()}
        q.execute(f"SELECT {','.join(GOLD_FIELDS)} FROM article_analysis WHERE model_name LIKE 'groq:%%'")
        gold_rows = q.fetchall()
    return silver_total, silver_rows, gold_by_model, gold_rows


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", default="/opt/airflow/output/nlp_dataset")
    ap.add_argument("--stats-only", action="store_true", help="print numbers, write nothing")
    ap.add_argument("--val-frac", type=float, default=0.10)
    ap.add_argument("--test-frac", type=float, default=0.15)
    ap.add_argument("--min-chars", type=int, default=300)
    ap.add_argument("--all", action="store_true",
                    help="every Silver article, not only AI-relevant (for NER/sentiment, which are not AI-specific)")
    args = ap.parse_args()

    silver_total, silver_rows, gold_by_model, gold_rows = fetch(args.all)
    records = assign_time_split(build_records(silver_rows, gold_rows), args.val_frac, args.test_frac)
    stats = compute_stats(records, silver_total, gold_by_model, args.min_chars)
    print(json.dumps(stats, ensure_ascii=False, indent=2, default=str))

    if args.stats_only:
        return
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    with (out / "articles.jsonl").open("w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False, default=str) + "\n")
    (out / "stats.json").write_text(json.dumps(stats, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"\nwrote {len(records)} articles to {out / 'articles.jsonl'}", file=sys.stderr)


if __name__ == "__main__":
    main()

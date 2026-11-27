"""Replace legacy local mock Gold rows with budget-gated Groq analyses.

Run inside the Airflow worker. Existing mock rows are retained until a valid
Groq response is persisted successfully, so a failed API call never erases the
only available analysis. The normal daily application budget still applies.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, "/opt/airflow/dags")

from script.analysis import _groq_analyze
from script.crawler import is_known_source_url
from script.repository import (
    db,
    fetch_today_api_cost,
    mark_analysis_pending,
    mark_analysis_processing,
    persist_gold_batch,
    save_failed_jobs,
)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=100)
    args = parser.parse_args()
    if os.getenv("AI_ANALYSIS_MODE", "").lower() != "api":
        raise RuntimeError("AI_ANALYSIS_MODE must be api")

    with db("GOLD") as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT urlhash, content_hash FROM article_analysis "
            "WHERE model_name='local_keyword_mock_v1' ORDER BY urlhash"
        )
        mock_pairs = cur.fetchall()
    if not mock_pairs:
        print(json.dumps({"message": "No local mock rows to replace"}))
        return

    pairs = [tuple(x) for x in mock_pairs]
    with db("GOLD") as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT urlhash, content_hash FROM article_analysis "
            "WHERE model_name LIKE 'groq:%'"
        )
        groq_pairs = set(cur.fetchall())
    # Prefer an already persisted Groq result for this exact article version;
    # never spend API budget to reproduce it just to remove the duplicate mock.
    already_groq = set(pairs) & groq_pairs
    if already_groq:
        with db("GOLD") as conn, conn.cursor() as cur:
            cur.executemany(
                "DELETE FROM article_analysis WHERE urlhash=%s AND content_hash=%s "
                "AND model_name='local_keyword_mock_v1'",
                sorted(already_groq),
            )
    pairs = [pair for pair in pairs if pair not in groq_pairs]
    with db("SILVER") as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT urlhash,url,title,content_clean,content_hash,published_at "
            "FROM articles_clean WHERE (urlhash,content_hash) IN %s",
            (tuple(pairs),),
        )
        columns = [d[0] for d in cur.description]
        rows = [dict(zip(columns, values)) for values in cur.fetchall()]

    # Some old analyses may no longer have a corresponding Silver version.
    # Leave those untouched and report them for manual review.
    rows = [r for r in rows if is_known_source_url(r.get("url"))]
    rows.sort(key=lambda r: r["urlhash"])
    budget = float(os.getenv("AI_DAILY_BUDGET_USD", "0"))
    cost_today = fetch_today_api_cost()
    processed = 0
    deferred = 0
    failures = []
    removed_mock = 0

    for row in rows[: max(0, args.limit)]:
        mark_analysis_processing([row])
        try:
            result, reason, cost = _groq_analyze(row, max(0.0, budget - cost_today))
            if reason:
                mark_analysis_pending([row])
                deferred += 1
                break
            persist_gold_batch([result])
            with db("GOLD") as conn, conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM article_analysis WHERE urlhash=%s AND content_hash=%s "
                    "AND model_name='local_keyword_mock_v1'",
                    (row["urlhash"], row["content_hash"]),
                )
                removed_mock += cur.rowcount
            processed += 1
            cost_today += cost
        except Exception as exc:
            failures.append(
                {
                    "urlhash": row["urlhash"],
                    "content_hash": row["content_hash"],
                    "error": str(exc),
                }
            )

    if failures:
        save_failed_jobs(failures, "analysis")
    with db("GOLD") as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM article_analysis "
            "WHERE model_name='local_keyword_mock_v1'"
        )
        mocks_remaining = cur.fetchone()[0]
    print(
        json.dumps(
            {
                "mock_rows_found": len(mock_pairs),
                "existing_groq_reused": len(already_groq),
                "groq_reanalyzed": processed,
                "mock_rows_replaced": removed_mock,
                "deferred_by_budget": deferred,
                "failed": len(failures),
                "mock_rows_remaining": mocks_remaining,
                "api_cost_today_usd": round(cost_today, 6),
                "daily_budget_usd": budget,
            }
        )
    )


if __name__ == "__main__":
    main()

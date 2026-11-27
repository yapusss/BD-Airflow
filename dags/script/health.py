"""Guards that turn silent degradation into something a human sees.

The pipeline's failure mode is not a crash, it is a successful run that wrote
nothing: a listing page changes markup, every selector misses, Bronze gains
zero rows and every task reports success. These checks exist to make that
state loud.

Nothing here writes to the warehouse.
"""
from __future__ import annotations
import json, os


def _env_float(name: str, default: float) -> float:
    try: return float(os.getenv(name, "") or default)
    except ValueError: return default


def _env_int(name: str, default: int) -> int:
    try: return int(os.getenv(name, "") or default)
    except ValueError: return default


def assert_crawl_healthy(metrics: dict) -> list[str]:
    """Fail a single source's crawl when its listing or extraction has broken.

    Raises RuntimeError so only the mapped task instance for that source fails;
    the other sources keep their results. Returns the non-fatal warnings.
    """
    source = metrics.get("source", "?")
    links = int(metrics.get("links_found", 0) or 0)
    attempted = int(metrics.get("detail_attempted", 0) or 0)
    detail_failed = int(metrics.get("detail_failed", 0) or 0)
    warnings: list[str] = []

    # A listing that answers HTTP 200 with no article link at all is the exact
    # shape of a layout change. crawl_raw only raises when the request itself
    # failed, so without this the run would be a silent success.
    if links < _env_int("CRAWL_MIN_LINKS", 1):
        raise RuntimeError(
            f"{source}: listing returned {links} article links; "
            f"the listing URL or article_path pattern has probably changed")

    # A ratio needs a sample. CNN routinely has only a couple of genuinely new
    # articles in a run; two of them failing is 100% and must not fail the task.
    max_ratio = _env_float("CRAWL_MAX_FAILURE_RATIO", 0.5)
    min_sample = _env_int("CRAWL_FAILURE_MIN_SAMPLE", 5)
    if attempted >= min_sample and detail_failed / attempted > max_ratio:
        raise RuntimeError(
            f"{source}: {detail_failed}/{attempted} article pages failed to extract "
            f"(> {max_ratio:.0%}); the body selectors have probably changed")

    if detail_failed:
        warnings.append(f"{source}: {detail_failed}/{attempted} article pages failed to extract")

    for walk, reason in (metrics.get("stop_reasons") or {}).items():
        if reason == "page_ceiling":
            warnings.append(f"{walk}: hit CRAWL_PAGE_CEILING; raise MAX_ARTICLES or lower the ceiling")
        if reason == "listing_error":
            warnings.append(f"{walk}: pagination ended on a request error rather than running out")
    return warnings


def evaluate_snapshot(snap: dict) -> tuple[list[str], list[str]]:
    """Split a health snapshot into (problems, warnings).

    Problems mean the pipeline is broken and a task should fail. Warnings are
    states worth reading but by design, such as the daily AI budget being
    spent -- failing on those would make the DAG cry wolf every day.
    """
    problems: list[str] = []
    warnings: list[str] = []

    stale_hours = _env_float("PIPELINE_STALE_HOURS", 48)
    for row in snap.get("sources", []):
        age = row.get("hours_since_last")
        if age is None:
            problems.append(f"{row['source']}: no rows in Bronze at all")
        elif age > stale_hours:
            problems.append(
                f"{row['source']}: newest article is {age:.0f}h old (> {stale_hours:.0f}h); "
                f"crawling for this source has stopped working")

    bronze, silver = snap.get("bronze_rows", 0), snap.get("silver_rows", 0)
    if bronze and silver < bronze * _env_float("SILVER_MIN_COVERAGE", 0.9):
        problems.append(f"Silver has {silver} rows against Bronze {bronze}: preprocessing is falling behind")

    budget, spent = snap.get("budget_usd", 0.0), snap.get("cost_today_usd", 0.0)
    if budget > 0:
        used = spent / budget
        if used >= 1.0:
            warnings.append(f"AI budget for today is spent (USD {spent:.6f} of {budget:.2f}); analysis deferred")
        elif used >= _env_float("AI_BUDGET_WARN_RATIO", 0.7):
            warnings.append(f"AI budget {used:.0%} used today (USD {spent:.6f} of {budget:.2f})")

    unanalyzed = snap.get("relevant_unanalyzed", 0)
    if unanalyzed:
        warnings.append(f"{unanalyzed} AI-relevant article(s) awaiting analysis")

    # Quarantined articles are skipped, not dropped. Surfacing them is what
    # keeps that an operational decision rather than a silent loss.
    quarantined = snap.get("quarantined_articles", 0)
    if quarantined:
        warnings.append(
            f"{quarantined} article version(s) quarantined after repeated billed attempts "
            f"with no result; bump AI_PROMPT_VERSION or the model to retry them")

    for stage, count in (snap.get("errors_24h") or {}).items():
        warnings.append(f"{count} pipeline error(s) in the last 24h at stage {stage}")
    return problems, warnings


def report(snap: dict) -> dict:
    """Log the snapshot and raise when something is actually broken."""
    problems, warnings = evaluate_snapshot(snap)
    out = {"task": "pipeline_health", **snap, "problems": problems, "warnings": warnings,
           "status": "broken" if problems else ("degraded" if warnings else "ok")}
    print(json.dumps(out, default=str))
    for line in warnings: print(f"[health] WARNING {line}")
    if problems:
        raise RuntimeError("Pipeline health check failed: " + "; ".join(problems))
    return out

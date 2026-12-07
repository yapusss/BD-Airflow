"""Airflow task callables for the multi-source Bronze/Silver/Gold workflow."""
from __future__ import annotations
import json, os
from pathlib import Path
from script.analysis import analyze_pending, analyze_shadow
from script.crawler import crawl_raw
from script.health import assert_crawl_healthy, evaluate_snapshot, report as report_health
from script.notify import notify_health
from script.sources import enabled_sources, get_source
from script.preprocessing import transform_record
from script.relevance import classify_ai_relevance
from script.repository import (export_bronze_json,fetch_health_snapshot,fetch_raw_hashes,
    fetch_unprocessed_raw,persist_raw_batch,persist_silver_batch,persist_gold_batch,
    save_failed_jobs,save_pipeline_errors)
from script.report import build_report

def crawl_to_bronze(source=None):
    """Crawl one source into Bronze. One mapped task instance per source, so a
    site that changes layout or blocks us cannot fail the others."""
    source=source or (enabled_sources() or ["cnbc_indonesia"])[0]
    spec=get_source(source)
    existing=fetch_raw_hashes()
    records,metrics=crawl_raw(source=spec.key,existing_hashes=existing)
    written=persist_raw_batch(records)
    save_pipeline_errors(metrics.get("failed",[]),f"crawl:{spec.key}")
    result={**metrics,"inserted":written,"label":spec.label}
    print(json.dumps({"task":"crawl_to_bronze",**result}))
    # Persist first, then judge: whatever this run did manage to collect is
    # already safely in Bronze before a broken-source failure is raised.
    for line in assert_crawl_healthy(metrics): print(f"[health] WARNING {line}")
    return result

def export_bronze_task():
    """Single writer for output/result.json, after every source has been
    crawled: the per-source crawl tasks run in parallel and must not race on
    the same file."""
    if os.getenv("CNBC_EXPORT_JSON","true").lower()!="true":
        print(json.dumps({"task":"export_bronze","skipped":True})); return {"skipped":True}
    path=Path(os.getenv("CNBC_OUTPUT","/opt/airflow/output/result.json")); export_bronze_json(path)
    result={"path":str(path),"bytes":path.stat().st_size if path.exists() else 0}
    print(json.dumps({"task":"export_bronze",**result})); return result

def preprocess_to_silver():
    version=os.getenv("PREPROCESSING_VERSION","v1"); raw=fetch_unprocessed_raw(version); output=[]; failures=[]
    for row in raw:
        try:
            clean=transform_record(row,version); clean.update(classify_ai_relevance(clean)); output.append(clean)
        except Exception as exc: failures.append({"urlhash":row.get("urlhash"),"content_hash":row.get("content_hash"),"error":str(exc)})
    written=persist_silver_batch(output); save_failed_jobs(failures,"preprocess")
    result={"input":len(raw),"written":written,"failed":len(failures),"ai_relevant":sum(x["is_ai_relevant"] for x in output)}
    print(json.dumps({"task":"preprocess_to_silver",**result,"errors":failures[:20]})); return result

def analyze_to_gold():
    records,metrics=analyze_pending()
    written=metrics.get("written",0) if metrics.get("mode")=="api" else persist_gold_batch(records)
    result={**metrics,"written":written}
    print(json.dumps({"task":"analyze_to_gold",**result})); return result

def analyze_shadow_task():
    """Shadow mode (AI_SHADOW_MODE=local_nlp): the local model analyses the
    same articles as production into its own Gold rows, for comparison.
    Never fails the run; problems are logged and counted in the health digest."""
    result=analyze_shadow()
    print(json.dumps({"task":"analyze_shadow",**result},default=str)); return result

def pipeline_health_task():
    """Final gate: read the warehouse and fail when the pipeline is quietly
    broken rather than reporting a successful run that wrote nothing."""
    snapshot=fetch_health_snapshot()
    problems,warnings=evaluate_snapshot(snapshot)
    # Send the digest before report_health raises on a problem, so a broken
    # pipeline produces the detailed digest as well as the failure message.
    notify_health({**snapshot,"problems":problems,"warnings":warnings,
                   "status":"broken" if problems else ("degraded" if warnings else "ok")})
    return report_health(snapshot)

def build_report_task():
    result=build_report(Path(os.getenv("ANALYSIS_OUTPUT_DIR","/opt/airflow/output")))
    print(json.dumps({"task":"build_report",**result},default=str)); return result

"""Export curated multi-source production analysis from separate Silver and Gold databases for Tableau.

Only rows of the production model are exported (`primary_model_prefix`:
`groq:` in api mode, NLP_MODEL_NAME in local_nlp mode), so shadow-mode rows
never appear twice in Tableau and a cutover needs no change here.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import tempfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from script.repository import db, primary_model_prefix
from script.crawler import source_for_url
from script.sources import ALL_ALLOWED_HOSTS, SOURCES

WIB = ZoneInfo("Asia/Jakarta")
# Every registered source, so adding a source in script.sources also widens
# this export instead of silently dropping its articles.
HOSTS = set(ALL_ALLOWED_HOSTS)
ARTICLE_FIELDS = ["article_id", "source", "source_label", "url", "title", "published_at_wib", "published_date_wib", "analyzed_at_utc", "sentiment", "summary", "needs_review", "model_name", "analysis_version", "taxonomy_version", "topics_display", "entities_display", "entity_count", "topic_count", "input_tokens", "output_tokens", "estimated_cost_usd"]
TOPIC_FIELDS = ["article_id", "topic_code", "topic_label"]
ENTITY_FIELDS = ["article_id", "entity_name", "entity_type"]
USAGE_FIELDS = ["usage_date_wib", "provider", "model_name", "request_count", "input_tokens", "output_tokens", "estimated_cost_usd"]
TOPIC_LABELS = {"generative_ai": "AI Generatif", "machine_learning": "Machine Learning", "ai_business": "Bisnis AI", "ai_infrastructure": "Infrastruktur AI", "ai_policy_safety": "Kebijakan & Keamanan AI", "other_ai": "AI Lainnya"}


def read_rows(layer, sql):
    with db(layer) as conn, conn.cursor() as cur:
        cur.execute(sql)
        names = [d[0] for d in cur.description]
        return [dict(zip(names, row)) for row in cur.fetchall()]


def write_csv(path, fields, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def export(output):
    silver = read_rows("SILVER", "SELECT urlhash,content_hash,url,title,published_at,is_ai_relevant,source FROM articles_clean")
    gold = read_rows("GOLD", "SELECT urlhash,content_hash,published_at,analyzed_at,analysis_version,model_name,taxonomy_version,topics,sentiment,entities,summary,needs_review,input_tokens,output_tokens,estimated_cost_usd FROM article_analysis")
    usage = read_rows("GOLD", "SELECT created_at,provider,model_name,input_tokens,output_tokens,estimated_cost_usd FROM api_usage")
    silver_by_key = {(r["urlhash"].strip(), r["content_hash"].strip()): r for r in silver}
    selected = {}
    unmatched = 0
    excluded_other_model = 0
    excluded_domain = 0
    prefix = primary_model_prefix()
    is_production = (lambda name: name.startswith(prefix)) if prefix.endswith(":") else (lambda name: name == prefix)
    for row in gold:
        if not is_production(row["model_name"]):
            excluded_other_model += 1
            continue
        aid = row["urlhash"].strip()
        match = silver_by_key.get((aid, row["content_hash"].strip()))
        if match is None:
            unmatched += 1
            continue
        if not match["is_ai_relevant"]:
            continue
        if (urlparse(match["url"]).hostname or "").lower() not in HOSTS:
            excluded_domain += 1
            continue
        order = (row["analyzed_at"], row["analysis_version"], row["taxonomy_version"], row["model_name"], row["content_hash"])
        if aid not in selected or order > selected[aid][0]:
            selected[aid] = (order, match, row)

    articles, topics, entities = [], [], []
    for aid, (_, clean, result) in sorted(selected.items()):
        source_key = clean.get("source") or source_for_url(clean["url"]) or "unknown"
        source_label = SOURCES[source_key].label if source_key in SOURCES else source_key
        date = clean["published_at"] or result["published_at"]
        local_date = date.astimezone(WIB) if date else None
        topic_codes = list(dict.fromkeys(str(x).strip() for x in (result["topics"] or []) if str(x).strip()))
        entity_rows = []
        entity_seen = set()
        for item in result["entities"] or []:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "").strip()
            kind = str(item.get("type") or "").strip()
            key = (name.casefold(), kind.casefold())
            if name and key not in entity_seen:
                entity_seen.add(key)
                entity_rows.append({"article_id": aid, "entity_name": name, "entity_type": kind})
        topics.extend({"article_id": aid, "topic_code": code, "topic_label": TOPIC_LABELS.get(code, code.replace("_", " ").title())} for code in topic_codes)
        entities.extend(entity_rows)
        articles.append({"article_id": aid, "source": source_key, "source_label": source_label, "url": clean["url"], "title": clean["title"], "published_at_wib": local_date.isoformat() if local_date else "", "published_date_wib": local_date.date().isoformat() if local_date else "", "analyzed_at_utc": result["analyzed_at"].astimezone(timezone.utc).isoformat(), "sentiment": result["sentiment"], "summary": result["summary"], "needs_review": str(bool(result["needs_review"])).lower(), "model_name": result["model_name"], "analysis_version": result["analysis_version"], "taxonomy_version": result["taxonomy_version"], "topics_display": ", ".join(TOPIC_LABELS.get(x, x.replace("_", " ").title()) for x in topic_codes), "entities_display": ", ".join(x["entity_name"] for x in entity_rows) or "—", "entity_count": len(entity_rows), "topic_count": len(topic_codes), "input_tokens": result["input_tokens"], "output_tokens": result["output_tokens"], "estimated_cost_usd": result["estimated_cost_usd"]})

    by_day = defaultdict(lambda: {"request_count": 0, "input_tokens": 0, "output_tokens": 0, "estimated_cost_usd": 0})
    for item in usage:
        key = (item["created_at"].astimezone(WIB).date().isoformat(), item["provider"], item["model_name"])
        current = by_day[key]
        current["request_count"] += 1
        current["input_tokens"] += item["input_tokens"]
        current["output_tokens"] += item["output_tokens"]
        current["estimated_cost_usd"] += item["estimated_cost_usd"]
    usage_daily = [dict(zip(("usage_date_wib", "provider", "model_name"), key), **totals) for key, totals in sorted(by_day.items())]
    dates = sorted(x["published_date_wib"] for x in articles if x["published_date_wib"])
    manifest = {"generated_at_utc": datetime.now(timezone.utc).isoformat(), "source_mode": {"api": "groq_api"}.get(os.getenv("AI_ANALYSIS_MODE", "mock").lower(), os.getenv("AI_ANALYSIS_MODE", "mock").lower()), "model_filter": prefix, "article_count": len(articles), "topic_link_count": len(topics), "entity_link_count": len(entities), "zero_entity_article_count": sum(x["entity_count"] == 0 for x in articles), "unmatched_version_count": unmatched, "excluded_non_groq_count": excluded_other_model, "excluded_other_model_count": excluded_other_model, "excluded_domain_count": excluded_domain, "missing_published_date_count": len(articles) - len(dates), "date_min_wib": dates[0] if dates else None, "date_max_wib": dates[-1] if dates else None, "articles_by_source": {k: sum(1 for x in articles if x["source"] == k) for k in sorted({x["source"] for x in articles})}, "schema_version": "2"}
    if len({x["article_id"] for x in articles}) != len(articles):
        raise RuntimeError("Duplicate article_id in export")
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        staging = Path(tmp)
        write_csv(staging / "articles.csv", ARTICLE_FIELDS, articles)
        write_csv(staging / "article_topics.csv", TOPIC_FIELDS, topics)
        write_csv(staging / "article_entities.csv", ENTITY_FIELDS, entities)
        write_csv(staging / "api_usage_daily.csv", USAGE_FIELDS, usage_daily)
        (staging / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        for file in staging.iterdir():
            os.replace(file, output / file.name)
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default="/opt/airflow/output/tableau")
    args = parser.parse_args()
    print(json.dumps(export(args.output), ensure_ascii=False))

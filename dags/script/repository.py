"""PostgreSQL repositories for Bronze, Silver, and Gold."""
from __future__ import annotations
import hashlib, json, os
from contextlib import contextmanager
from datetime import date, datetime
import psycopg2
from psycopg2.extras import Json, execute_values
from script.crawler import is_known_source_url, source_for_url

LAYERS = ("BRONZE", "SILVER", "GOLD")

def connect(layer):
    layer = layer.upper()
    if layer not in LAYERS: raise ValueError(f"Unknown layer: {layer}")
    p = f"{layer}_DB_"
    password = os.getenv(p+"PASSWORD")
    if not password: raise RuntimeError(f"Missing {p}PASSWORD")
    return psycopg2.connect(host=os.getenv(p+"HOST", layer.lower()),
        port=int(os.getenv(p+"PORT", "5432")), dbname=os.getenv(p+"NAME", layer.lower()),
        user=os.getenv(p+"USER", layer.lower()), password=password, connect_timeout=8,
        application_name="cnbc_news_pipeline")

@contextmanager
def db(layer):
    conn=connect(layer)
    try:
        with conn: yield conn
    finally: conn.close()

def fetch_raw_hashes():
    with db("BRONZE") as c, c.cursor() as q:
        q.execute("SELECT urlhash FROM articles_raw")
        return {r[0] for r in q.fetchall()}

def persist_raw_batch(records):
    if not records: return 0
    invalid=[r.get("url") for r in records if not is_known_source_url(r.get("url"))]
    if invalid: raise ValueError(f"Refusing to persist {len(invalid)} URL(s) from unregistered source(s) to Bronze: {invalid[:5]}")
    rows=[(r["urlhash"],r["url"],r.get("source") or source_for_url(r["url"]),r["title_raw"],
        r.get("published_raw"),r["content_raw"],Json(r.get("tag_raw") or []),r.get("author_raw",""),
        Json(r),r["content_hash"]) for r in records]
    sql="""INSERT INTO articles_raw(urlhash,url,source,title_raw,published_raw,content_raw,
        tag_raw,author_raw,raw_payload,content_hash) VALUES %s ON CONFLICT(urlhash) DO NOTHING"""
    with db("BRONZE") as c, c.cursor() as q:
        execute_values(q,sql,rows,template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)")
        return q.rowcount

def fetch_unprocessed_raw(version):
    with db("BRONZE") as b, db("SILVER") as s:
        with b.cursor() as q: q.execute("SELECT urlhash,url,source,title_raw,published_raw,content_raw,tag_raw,author_raw,content_hash FROM articles_raw"); raw=q.fetchall()
        with s.cursor() as q: q.execute("SELECT urlhash,content_hash,preprocessing_version FROM articles_clean"); done={r[0]:(r[1],r[2]) for r in q.fetchall()}
    keys=["urlhash","url","source","title_raw","published_raw","content_raw","tag_raw","author_raw","content_hash"]
    return [dict(zip(keys,r)) for r in raw if done.get(r[0]) != (r[8],version)]

def persist_silver_batch(records):
    if not records:return 0
    invalid=[r.get("url") for r in records if not is_known_source_url(r.get("url"))]
    if invalid: raise ValueError(f"Refusing to persist {len(invalid)} URL(s) from unregistered source(s) to Silver: {invalid[:5]}")
    rows=[(r["urlhash"],r["url"],r.get("source") or source_for_url(r["url"]),r["title"],r["content_clean"],r["published_at"],r["tag"],r["author"],r["is_ai_relevant"],Json(r["relevance_signals"]),r["content_hash"],r["preprocessing_version"],Json(r["quality_issues"])) for r in records]
    sql="""INSERT INTO articles_clean(urlhash,url,source,title,content_clean,published_at,tag,author,is_ai_relevant,relevance_signals,content_hash,preprocessing_version,quality_issues)
    VALUES %s ON CONFLICT(urlhash) DO UPDATE SET url=EXCLUDED.url,source=EXCLUDED.source,title=EXCLUDED.title,content_clean=EXCLUDED.content_clean,published_at=EXCLUDED.published_at,tag=EXCLUDED.tag,author=EXCLUDED.author,is_ai_relevant=EXCLUDED.is_ai_relevant,relevance_signals=EXCLUDED.relevance_signals,content_hash=EXCLUDED.content_hash,preprocessing_version=EXCLUDED.preprocessing_version,quality_issues=EXCLUDED.quality_issues,processed_at=now()"""
    with db("SILVER") as c,c.cursor() as q: execute_values(q,sql,rows,template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)"); return q.rowcount

ANALYSIS_FIELDS=["urlhash","url","title","content_clean","content_hash","published_at","source"]

def max_paid_attempts()->int:
    """Paid Groq calls allowed per article version before it is left alone.

    Low on purpose. Requests go out at temperature 0, so re-sending identical
    input to the same model and prompt version yields near-identical output: a
    third attempt has almost no expected value and simply pays again for the
    same validation failure while occupying one of AI_MAX_ARTICLES_PER_RUN
    slots. One retry is enough to absorb a transient provider hiccup.

    0 disables the cap.
    """
    try: return int(os.getenv("AI_MAX_PAID_ATTEMPTS","") or 2)
    except ValueError: return 2

def select_analysis_candidates(rows,done,exhausted,version,model,taxonomy):
    """Pure candidate filter, kept separate from its queries so the quarantine
    rule is testable without a database.

    `done` holds the full analysis key, so an article re-analysed under a new
    version is correctly a candidate again. `exhausted` is keyed only by
    (urlhash, content_hash): it means "this article version has been paid for
    repeatedly and produced nothing".
    """
    out=[]
    for r in rows:
        record=dict(zip(ANALYSIS_FIELDS,r))
        if (r[0],r[4],version,model,taxonomy) in done: continue
        if (r[0],r[4]) in exhausted: continue
        out.append(record)
    return out

def fetch_exhausted_analysis_targets(attempts=None):
    """(urlhash, content_hash) pairs that have been billed `attempts` times for
    the current model and prompt version without producing an analysis row.

    Derived from api_usage rather than a counter column: api_usage already
    records one row per *billed* request, keyed by content_hash and tagged with
    model_name and prompt_version. That means the quarantine clears itself the
    moment the model or AI_PROMPT_VERSION changes -- precisely when an article
    deserves a fresh chance -- with no migration and no manual cleanup.

    Requests that failed with an HTTP error never reach api_usage, so they are
    not counted here; they cost nothing and should not consume the quota.
    """
    cap=max_paid_attempts() if attempts is None else attempts
    if cap<=0: return set()
    if os.getenv("AI_ANALYSIS_MODE","mock").lower()!="api": return set()
    model=os.getenv("AI_MODEL",""); prompt=os.getenv("AI_PROMPT_VERSION","v1")
    if not model: return set()
    with db("GOLD") as g, g.cursor() as q:
        q.execute("""SELECT u.urlhash,u.content_hash FROM api_usage u
                     WHERE u.model_name=%s AND u.prompt_version=%s
                       AND NOT EXISTS (SELECT 1 FROM article_analysis a
                                       WHERE a.urlhash=u.urlhash AND a.content_hash=u.content_hash)
                     GROUP BY u.urlhash,u.content_hash HAVING count(*)>=%s""",
                  (model,prompt,cap))
        return {(r[0],r[1]) for r in q.fetchall()}

def analysis_model_name(mode=None):
    """model_name written to Gold for an analysis mode. Part of the Gold key,
    so each mode keeps its own rows and switching modes never overwrites."""
    mode=(mode or os.getenv("AI_ANALYSIS_MODE","mock")).lower()
    if mode=="api": return f"{os.getenv('AI_PROVIDER','')}:{os.getenv('AI_MODEL','')}"
    if mode=="local_nlp": return os.getenv("NLP_MODEL_NAME","nlp:local-v1")
    return "local_keyword_mock_v1"

def primary_model_prefix():
    """Which Gold rows are the production analysis. The report, the health
    check and the Tableau export read only these, so shadow-mode rows from a
    second model are never double counted."""
    mode=os.getenv("AI_ANALYSIS_MODE","mock").lower()
    return f"{os.getenv('AI_PROVIDER','groq')}:" if mode=="api" else analysis_model_name(mode)

def fetch_failed_urlhashes(stage,min_count):
    """urlhashes with at least `min_count` errors recorded at `stage`."""
    if min_count<=0: return set()
    with db("GOLD") as g, g.cursor() as q:
        q.execute("SELECT urlhash FROM pipeline_errors WHERE stage=%s GROUP BY urlhash HAVING count(*)>=%s",(stage,min_count))
        return {r[0].strip() for r in q.fetchall()}

def fetch_analysis_candidates(mode=None,track_jobs=True):
    """AI-relevant Silver articles not yet analysed by `mode`'s model.

    track_jobs=False is for shadow mode: it must not touch analysis_jobs,
    which tracks the production analysis."""
    mode=(mode or os.getenv("AI_ANALYSIS_MODE","mock")).lower()
    with db("SILVER") as s, db("GOLD") as g:
        with s.cursor() as q:q.execute("SELECT urlhash,url,title,content_clean,content_hash,published_at,source FROM articles_clean WHERE is_ai_relevant ORDER BY published_at NULLS LAST"); rows=q.fetchall()
        with g.cursor() as q:q.execute("SELECT urlhash,content_hash,analysis_version,model_name,taxonomy_version FROM article_analysis"); done=set(q.fetchall())
    exhausted=fetch_exhausted_analysis_targets() if mode=="api" else set()
    model=analysis_model_name(mode)
    version=f"{os.getenv('ANALYSIS_VERSION','v1')}:{os.getenv('AI_PROMPT_VERSION','v1')}"; taxonomy=os.getenv("TAXONOMY_VERSION","v1")
    candidates=select_analysis_candidates(rows,done,exhausted,version,model,taxonomy)
    if exhausted:
        print(f"[analysis] {len(exhausted)} article version(s) left alone after "
              f"{max_paid_attempts()} billed attempt(s) with no result")
    if candidates and track_jobs:
        with db("GOLD") as g,g.cursor() as q:
            execute_values(q,"INSERT INTO analysis_jobs(urlhash,content_hash,stage,status) VALUES %s ON CONFLICT(urlhash,content_hash,stage) DO UPDATE SET status='pending',error_message=NULL,updated_at=now()",
                [(r["urlhash"],r["content_hash"],"analysis","pending") for r in candidates])
    return candidates

def persist_gold_rows(records):
    """Insert analysis rows only, without touching analysis_jobs (shadow mode)."""
    if not records:return 0
    with db("GOLD") as c,c.cursor() as q:
        execute_values(q,_GOLD_INSERT,_gold_tuples(records)); return q.rowcount

_GOLD_INSERT="""INSERT INTO article_analysis(urlhash,content_hash,source,published_at,analysis_version,model_name,taxonomy_version,topics,sentiment,entities,summary,needs_review,input_tokens,output_tokens,estimated_cost_usd) VALUES %s ON CONFLICT(urlhash,content_hash,analysis_version,model_name,taxonomy_version) DO NOTHING"""

def _gold_tuples(records):
    return [(r["urlhash"],r["content_hash"],r.get("source") or "cnbc_indonesia",r["published_at"],r["analysis_version"],r["model_name"],r["taxonomy_version"],Json(r["topics"]),r["sentiment"],Json(r["entities"]),r["summary"],r["needs_review"],r["input_tokens"],r["output_tokens"],r["estimated_cost_usd"]) for r in records]

def persist_gold_batch(records):
    if not records:return 0
    rows=[(r["urlhash"],r["content_hash"],r.get("source") or "cnbc_indonesia",r["published_at"],r["analysis_version"],r["model_name"],r["taxonomy_version"],Json(r["topics"]),r["sentiment"],Json(r["entities"]),r["summary"],r["needs_review"],r["input_tokens"],r["output_tokens"],r["estimated_cost_usd"]) for r in records]
    sql="""INSERT INTO article_analysis(urlhash,content_hash,source,published_at,analysis_version,model_name,taxonomy_version,topics,sentiment,entities,summary,needs_review,input_tokens,output_tokens,estimated_cost_usd) VALUES %s ON CONFLICT(urlhash,content_hash,analysis_version,model_name,taxonomy_version) DO NOTHING"""
    with db("GOLD") as c,c.cursor() as q:
        execute_values(q,sql,rows); written=q.rowcount
        execute_values(q,"INSERT INTO analysis_jobs(urlhash,content_hash,stage,status) VALUES %s ON CONFLICT(urlhash,content_hash,stage) DO UPDATE SET status='completed',error_message=NULL,updated_at=now()",
            [(r["urlhash"],r["content_hash"],"analysis","completed") for r in records])
        return written

def mark_analysis_processing(records):
    if not records:return
    with db("GOLD") as c,c.cursor() as q:
        execute_values(q,"INSERT INTO analysis_jobs(urlhash,content_hash,stage,status) VALUES %s ON CONFLICT(urlhash,content_hash,stage) DO UPDATE SET status='processing',error_message=NULL,updated_at=now()",
            [(r["urlhash"],r["content_hash"],"analysis","processing") for r in records])

def mark_analysis_pending(records):
    if not records:return
    with db("GOLD") as c,c.cursor() as q:
        execute_values(q,"INSERT INTO analysis_jobs(urlhash,content_hash,stage,status) VALUES %s ON CONFLICT(urlhash,content_hash,stage) DO UPDATE SET status='pending',error_message=NULL,updated_at=now()",
            [(r["urlhash"],r["content_hash"],"analysis","pending") for r in records])

def export_bronze_json(path):
    """Write the Bronze export. CNBC_EXPORT_LIMIT caps it to that many most
    recently crawled articles (0 = whole table); the file is still ordered
    oldest-first so a diff between runs stays readable. The cap matters because
    this rebuilds the whole file in worker memory on every run."""
    try: limit=max(0,int(os.getenv("CNBC_EXPORT_LIMIT","") or 2000))
    except ValueError: limit=2000
    cols="urlhash,url,title_raw AS title,published_raw AS published_date,content_raw AS content,tag_raw AS tag,author_raw AS author"
    sql=(f"SELECT {cols} FROM articles_raw ORDER BY crawled_at,urlhash" if not limit else
         f"SELECT * FROM (SELECT {cols},crawled_at FROM articles_raw ORDER BY crawled_at DESC,urlhash DESC LIMIT {int(limit)}) t ORDER BY crawled_at,urlhash")
    with db("BRONZE") as c,c.cursor() as q:
        q.execute(sql)
        rows=q.fetchall(); names=[d[0] for d in q.description]
        if limit:   # drop the crawled_at column the subquery needed for ordering
            keep=[i for i,n in enumerate(names) if n!="crawled_at"]
            rows=[tuple(r[i] for i in keep) for r in rows]; names=[names[i] for i in keep]
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps([dict(zip(names,r)) for r in rows],ensure_ascii=False,indent=2,default=str),encoding="utf-8")

def save_failed_jobs(failures, stage="analysis"):
    if not failures:return
    with db("GOLD") as c,c.cursor() as q:
        execute_values(q,"INSERT INTO pipeline_errors(urlhash,stage,error_message) VALUES %s",[(r.get("urlhash") or "unknown",stage,r["error"][:2000]) for r in failures])
        tracked=[r for r in failures if r.get("content_hash")]
        if tracked:
            execute_values(q,"INSERT INTO analysis_jobs(urlhash,content_hash,stage,status,error_message) VALUES %s ON CONFLICT(urlhash,content_hash,stage) DO UPDATE SET status='failed',error_message=EXCLUDED.error_message,updated_at=now()",
                [(r["urlhash"],r["content_hash"],stage,"failed",r["error"][:2000]) for r in tracked])

def save_pipeline_errors(failures, stage):
    if not failures:return
    rows=[(r.get("urlhash") or r.get("url") or r.get("category") or "unknown",stage,str(r.get("error","unknown error"))[:2000]) for r in failures]
    with db("GOLD") as c,c.cursor() as q:
        execute_values(q,"INSERT INTO pipeline_errors(urlhash,stage,error_message) VALUES %s",rows)

def fetch_report_rows():
    with db("GOLD") as c,c.cursor() as q:
        q.execute("SELECT topics,sentiment,model_name,published_at,source,urlhash,content_hash,needs_review FROM article_analysis")
        return [{"topics":r[0],"sentiment":r[1],"model_name":r[2],"published_at":r[3],"source":r[4],
                 "urlhash":r[5].strip(),"content_hash":r[6].strip(),"needs_review":r[7]} for r in q.fetchall()]

def fetch_today_api_cost():
    with db("GOLD") as c,c.cursor() as q:
        q.execute("SELECT COALESCE(SUM(estimated_cost_usd),0) FROM api_usage WHERE created_at >= (date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')")
        return float(q.fetchone()[0])

def fetch_health_snapshot():
    """Read-only cross-layer snapshot for the health check.

    Deliberately a handful of cheap aggregates rather than a join across
    databases: Bronze, Silver and Gold are separate servers.
    """
    import os as _os
    with db("BRONZE") as c, c.cursor() as q:
        q.execute("""SELECT source, count(*),
                            round(extract(epoch from (now()-max(crawled_at)))/3600.0, 1)
                     FROM articles_raw GROUP BY source ORDER BY source""")
        sources=[{"source":r[0],"rows":int(r[1]),"hours_since_last":float(r[2]) if r[2] is not None else None}
                 for r in q.fetchall()]
        q.execute("SELECT count(*) FROM articles_raw"); bronze_rows=int(q.fetchone()[0])
    with db("SILVER") as c, c.cursor() as q:
        q.execute("SELECT count(*), count(*) FILTER (WHERE is_ai_relevant) FROM articles_clean")
        silver_rows, silver_relevant = (int(x) for x in q.fetchone())
        q.execute("SELECT urlhash FROM articles_clean WHERE is_ai_relevant")
        relevant={r[0] for r in q.fetchall()}
    with db("GOLD") as c, c.cursor() as q:
        # Production rows only: shadow-mode rows from a second model must not
        # make an article look analysed when production never handled it.
        prefix=primary_model_prefix()+("%" if primary_model_prefix().endswith(":") else "")
        q.execute("SELECT count(*) FROM article_analysis WHERE model_name LIKE %s",(prefix,)); gold_rows=int(q.fetchone()[0])
        q.execute("SELECT DISTINCT urlhash FROM article_analysis WHERE model_name LIKE %s",(prefix,)); analysed={r[0] for r in q.fetchall()}
        q.execute("""SELECT stage, count(*) FROM pipeline_errors
                     WHERE created_at > now() - interval '24 hours' GROUP BY stage""")
        errors={r[0]:int(r[1]) for r in q.fetchall()}
    return {"sources":sources,"bronze_rows":bronze_rows,"silver_rows":silver_rows,
            "silver_relevant":silver_relevant,"gold_rows":gold_rows,
            "relevant_unanalyzed":len(relevant-analysed),"errors_24h":errors,
            "quarantined_articles":len(fetch_exhausted_analysis_targets()),
            "cost_today_usd":round(fetch_today_api_cost(),6),
            "budget_usd":float(_os.getenv("AI_DAILY_BUDGET_USD","0") or 0)}

def record_api_usage(item):
    with db("GOLD") as c,c.cursor() as q:
        q.execute("""INSERT INTO api_usage(urlhash,content_hash,provider,model_name,prompt_version,request_id,status,input_tokens,output_tokens,estimated_cost_usd)
          VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(request_id) DO NOTHING""",
          (item["urlhash"],item["content_hash"],item["provider"],item["model_name"],item["prompt_version"],item.get("request_id"),item["status"],item["input_tokens"],item["output_tokens"],item["estimated_cost_usd"]))


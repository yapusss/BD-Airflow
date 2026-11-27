DO $$ BEGIN
 IF to_regclass('public.article_analysis') IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='article_analysis' AND column_name='content_hash') THEN
   IF to_regclass('public.article_analysis_legacy') IS NOT NULL THEN RAISE EXCEPTION 'Both legacy and target Gold tables exist; inspect before migration'; END IF;
   ALTER TABLE article_analysis RENAME TO article_analysis_legacy;
 END IF;
END $$;
CREATE TABLE IF NOT EXISTS article_analysis (
 urlhash CHAR(32) NOT NULL, content_hash CHAR(64) NOT NULL, published_at TIMESTAMPTZ,
 analysis_version TEXT NOT NULL, model_name TEXT NOT NULL, taxonomy_version TEXT NOT NULL,
 topics JSONB NOT NULL, sentiment TEXT NOT NULL CHECK(sentiment IN ('positive','negative','neutral')),
 entities JSONB NOT NULL DEFAULT '[]', summary TEXT NOT NULL DEFAULT '', needs_review BOOLEAN NOT NULL DEFAULT true,
 input_tokens INTEGER NOT NULL DEFAULT 0, output_tokens INTEGER NOT NULL DEFAULT 0,
 estimated_cost_usd NUMERIC(12,6) NOT NULL DEFAULT 0, analyzed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(urlhash,content_hash,analysis_version,model_name,taxonomy_version)
);
ALTER TABLE article_analysis ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'cnbc_indonesia';
CREATE INDEX IF NOT EXISTS idx_article_analysis_source ON article_analysis(source,published_at);
CREATE TABLE IF NOT EXISTS pipeline_errors (
 error_id BIGSERIAL PRIMARY KEY, urlhash TEXT NOT NULL, stage TEXT NOT NULL,
 error_message TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS analysis_jobs (
 urlhash CHAR(32) NOT NULL, content_hash CHAR(64) NOT NULL,
 stage TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('pending','processing','completed','failed')),
 error_message TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(urlhash,content_hash,stage)
);
CREATE TABLE IF NOT EXISTS api_usage (
 usage_id BIGSERIAL PRIMARY KEY, urlhash CHAR(32) NOT NULL,
 content_hash CHAR(64) NOT NULL, provider TEXT NOT NULL, model_name TEXT NOT NULL,
 prompt_version TEXT NOT NULL, request_id TEXT UNIQUE, status TEXT NOT NULL,
 input_tokens INTEGER NOT NULL DEFAULT 0, output_tokens INTEGER NOT NULL DEFAULT 0,
 estimated_cost_usd NUMERIC(12,6) NOT NULL DEFAULT 0,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_api_usage_created ON api_usage(created_at);
INSERT INTO analysis_jobs(urlhash,content_hash,stage,status)
SELECT urlhash,content_hash,'analysis','completed' FROM article_analysis
ON CONFLICT(urlhash,content_hash,stage) DO UPDATE SET status='completed',error_message=NULL,updated_at=now();
CREATE INDEX IF NOT EXISTS idx_analysis_published ON article_analysis(published_at);

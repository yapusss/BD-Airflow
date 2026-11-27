DO $$ BEGIN
 IF to_regclass('public.articles_raw') IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='articles_raw' AND column_name='title_raw') THEN
   IF to_regclass('public.articles_raw_legacy') IS NOT NULL THEN RAISE EXCEPTION 'Both legacy and target Bronze tables exist; inspect before migration'; END IF;
   ALTER TABLE articles_raw RENAME TO articles_raw_legacy;
 END IF;
END $$;
CREATE TABLE IF NOT EXISTS articles_raw (
 urlhash CHAR(32) PRIMARY KEY, url TEXT NOT NULL UNIQUE,
 source TEXT NOT NULL DEFAULT 'cnbc_indonesia', title_raw TEXT NOT NULL,
 published_raw TEXT, content_raw TEXT NOT NULL, tag_raw JSONB NOT NULL DEFAULT '[]',
 author_raw TEXT NOT NULL DEFAULT '', raw_payload JSONB NOT NULL,
 content_hash CHAR(64) NOT NULL, crawled_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_articles_raw_crawled_at ON articles_raw(crawled_at);

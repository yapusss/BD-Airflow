DO $$ BEGIN
 IF to_regclass('public.articles_clean') IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='articles_clean' AND column_name='content_hash') THEN
   IF to_regclass('public.articles_clean_legacy') IS NOT NULL THEN RAISE EXCEPTION 'Both legacy and target Silver tables exist; inspect before migration'; END IF;
   ALTER TABLE articles_clean RENAME TO articles_clean_legacy;
 END IF;
END $$;
CREATE TABLE IF NOT EXISTS articles_clean (
 urlhash CHAR(32) PRIMARY KEY, url TEXT NOT NULL, title TEXT NOT NULL,
 content_clean TEXT NOT NULL, published_at TIMESTAMPTZ, tag TEXT[] NOT NULL DEFAULT '{}',
 author TEXT NOT NULL DEFAULT '', is_ai_relevant BOOLEAN NOT NULL,
 relevance_signals JSONB NOT NULL DEFAULT '{}', content_hash CHAR(64) NOT NULL,
 preprocessing_version TEXT NOT NULL, quality_issues JSONB NOT NULL DEFAULT '[]',
 processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE articles_clean ADD COLUMN IF NOT EXISTS quality_issues JSONB NOT NULL DEFAULT '[]';
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='articles_clean' AND column_name='tag' AND data_type='text') THEN
   ALTER TABLE articles_clean ALTER COLUMN tag DROP DEFAULT;
   ALTER TABLE articles_clean ALTER COLUMN tag TYPE TEXT[] USING CASE WHEN tag IS NULL OR trim(tag)='' THEN '{}'::TEXT[] ELSE string_to_array(tag,',') END;
   ALTER TABLE articles_clean ALTER COLUMN tag SET DEFAULT '{}'::TEXT[];
 END IF;
END $$;
ALTER TABLE articles_clean ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'cnbc_indonesia';
CREATE INDEX IF NOT EXISTS idx_articles_clean_source ON articles_clean(source,published_at);
CREATE INDEX IF NOT EXISTS idx_articles_clean_relevant ON articles_clean(is_ai_relevant,published_at);

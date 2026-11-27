-- Add article_analysis.source (GOLD database). Same guarantees as the Silver
-- migration: repeatable, non-destructive, existing rows backfilled to
-- 'cnbc_indonesia', DEFAULT retained so pre-deploy inserts keep working.
--
-- source is denormalised here on purpose: Gold is read on its own by report.py
-- and the Tableau exporter, which must not need a cross-database join to
-- answer "which outlet published this".
--
-- Run with:
--   docker exec -i gold psql -U "$GOLD_DB_USER" -d "$GOLD_DB_NAME" \
--     -v ON_ERROR_STOP=1 -f - < db/migrations/003_gold_add_source.sql
BEGIN;

ALTER TABLE article_analysis
  ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'cnbc_indonesia';

CREATE INDEX IF NOT EXISTS idx_article_analysis_source ON article_analysis(source, published_at);

DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM article_analysis WHERE source IS NULL OR btrim(source) = '') THEN
    RAISE EXCEPTION 'article_analysis.source has empty values after migration';
  END IF;
END $$;

COMMIT;

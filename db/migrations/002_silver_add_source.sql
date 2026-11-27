-- Add articles_clean.source (SILVER database). Repeatable and non-destructive:
-- no DROP, no TRUNCATE, no row deletion, and no rewrite of existing values.
--
-- Existing rows are backfilled to 'cnbc_indonesia' because every row that
-- predates this migration came from that single source (verified: Bronze held
-- only source='cnbc_indonesia' when this ran).
--
-- The DEFAULT is kept on purpose: it makes the migration safe to apply BEFORE
-- the multi-source code is deployed, so an older worker inserting without the
-- column cannot hit a NOT NULL violation. The new code always sets source
-- explicitly, so the default only ever applies to legacy rows.
--
-- Run with:
--   docker exec -i silver psql -U "$SILVER_DB_USER" -d "$SILVER_DB_NAME" \
--     -v ON_ERROR_STOP=1 -f - < db/migrations/002_silver_add_source.sql
BEGIN;

ALTER TABLE articles_clean
  ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'cnbc_indonesia';

CREATE INDEX IF NOT EXISTS idx_articles_clean_source ON articles_clean(source, published_at);

DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM articles_clean WHERE source IS NULL OR btrim(source) = '') THEN
    RAISE EXCEPTION 'articles_clean.source has empty values after migration';
  END IF;
END $$;

COMMIT;

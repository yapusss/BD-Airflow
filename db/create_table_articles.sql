-- Safe compatibility entry point; this script never drops or truncates data.
-- The canonical DDL is db/init/bronze.sql, db/init/silver.sql, db/init/gold.sql.
\i db/init/bronze.sql

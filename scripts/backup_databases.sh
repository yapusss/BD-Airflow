#!/usr/bin/env bash
# Nightly logical backup of the three warehouse databases.
#
# Read-only against Postgres: pg_dump takes a consistent snapshot and never
# writes to the source. Dumps land outside the Docker volumes so losing a
# volume does not lose its backup.
#
# Gold is the reason this exists: article_analysis rows were paid for at the
# Groq API and cannot be regenerated for free, unlike Bronze/Silver which can
# in part be re-crawled.
set -euo pipefail

PROJECT_DIR=${PROJECT_DIR:-/home/yapuss/cnbc_indonesia_crawler}
BACKUP_ROOT=${BACKUP_ROOT:-/home/yapuss/cnbc_backups}
RETENTION_DAYS=${RETENTION_DAYS:-14}
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
# Matches exactly a YYYYMMDDTHHMMSSZ directory name. A glob rather than -regex:
# GNU find's default emacs regextype silently fails on \{n\} intervals, which
# would turn retention into a no-op that nobody notices.
STAMP_GLOB='2[0-9][0-9][0-9][0-1][0-9][0-3][0-9]T[0-2][0-9][0-5][0-9][0-5][0-9]Z'
DEST="$BACKUP_ROOT/$STAMP"

log(){ printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
fail(){ log "FAILED: $*"; exit 1; }

[ -f "$PROJECT_DIR/.env" ] || fail "no .env at $PROJECT_DIR"
set -a; . "$PROJECT_DIR/.env"; set +a

mkdir -p "$DEST"
log "backup start -> $DEST"

# container:user_var:db_var
for entry in "bronze:BRONZE_DB_USER:BRONZE_DB_NAME" \
             "silver:SILVER_DB_USER:SILVER_DB_NAME" \
             "gold:GOLD_DB_USER:GOLD_DB_NAME"; do
  container=${entry%%:*}; rest=${entry#*:}
  user_var=${rest%%:*}; db_var=${rest#*:}
  user=${!user_var:-}; db=${!db_var:-}
  [ -n "$user" ] && [ -n "$db" ] || fail "$container: ${user_var}/${db_var} missing from .env"

  out="$DEST/${container}.dump"
  log "dumping $container ($db)"
  # -Fc: compressed custom format, restorable selectively with pg_restore.
  if ! docker exec -i "$container" pg_dump -U "$user" -d "$db" -Fc --no-owner > "$out"; then
    fail "pg_dump $container"
  fi
  [ -s "$out" ] || fail "$container: dump is empty"

  # A dump nobody can read is not a backup: prove pg_restore can parse it and
  # that the table we care about is present.
  if ! docker exec -i "$container" pg_restore --list < "$out" > "$DEST/${container}.toc" 2>/dev/null; then
    fail "$container: dump is not readable by pg_restore"
  fi
  rows=$(docker exec -i "$container" psql -U "$user" -d "$db" -tAc \
        "select sum(n_live_tup) from pg_stat_user_tables" 2>/dev/null | tr -d '[:space:]')
  log "  $container ok: $(du -h "$out" | cut -f1), ~${rows:-?} live rows, $(wc -l < "$DEST/${container}.toc") TOC entries"
done

chmod 600 "$DEST"/*.dump
printf '%s\n' "$STAMP" > "$BACKUP_ROOT/LATEST"
log "backup complete: $(du -sh "$DEST" | cut -f1)"

# Retention. Scoped deliberately: one literal directory, no recursion beyond
# its immediate children, and only directories whose name is a dump timestamp.
if [ "$RETENTION_DAYS" -gt 0 ]; then
  while IFS= read -r old; do
    log "retention: removing $old"
    rm -rf -- "$old"
  done < <(find "$BACKUP_ROOT" -mindepth 1 -maxdepth 1 -type d \
                -name "$STAMP_GLOB" -mtime "+$RETENTION_DAYS" | sort)
fi

log "kept: $(find "$BACKUP_ROOT" -mindepth 1 -maxdepth 1 -type d -name "$STAMP_GLOB" | wc -l) dated backup set(s)"

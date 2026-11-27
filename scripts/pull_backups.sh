#!/usr/bin/env bash
# Copy the newest server backup set to this machine.
#
# Run this from the laptop, not the server. The server keeps its dumps on the
# same single NVMe as the databases themselves, so they survive a bad
# migration or a deleted volume but not the loss of the host. This is what
# makes a copy exist on different hardware.
#
# Deliberately never deletes anything: pruning what lands on your own machine
# is your call. A set is about 2 MB.
set -euo pipefail

REMOTE=${REMOTE:-home-server}
REMOTE_ROOT=${REMOTE_ROOT:-/home/yapuss/cnbc_backups}
LOCAL_ROOT=${LOCAL_ROOT:-$HOME/cnbc_backups}

log(){ printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
fail(){ log "FAILED: $*"; exit 1; }

STAMP=${1:-}
if [ -z "$STAMP" ]; then
  STAMP=$(ssh "$REMOTE" "cat $REMOTE_ROOT/LATEST" 2>/dev/null | tr -d '[:space:]') \
    || fail "cannot reach $REMOTE"
fi
[ -n "$STAMP" ] || fail "no backup set named on the server"
log "pulling set $STAMP from $REMOTE"

mkdir -p "$LOCAL_ROOT"
scp -q -r "$REMOTE:$REMOTE_ROOT/$STAMP" "$LOCAL_ROOT/" || fail "transfer failed"

# A copy you have not verified is not a backup. Compare checksums end to end.
remote_sums=$(ssh "$REMOTE" "cd $REMOTE_ROOT/$STAMP && md5sum *.dump | sort")
if command -v md5sum >/dev/null; then
  local_sums=$(cd "$LOCAL_ROOT/$STAMP" && md5sum *.dump | sort)
else   # macOS
  local_sums=$(cd "$LOCAL_ROOT/$STAMP" && for f in *.dump; do printf '%s  %s\n' "$(md5 -q "$f")" "$f"; done | sort)
fi
if [ "$remote_sums" != "$local_sums" ]; then
  printf 'remote:\n%s\nlocal:\n%s\n' "$remote_sums" "$local_sums"
  fail "checksum mismatch; the local copy is not trustworthy"
fi

log "verified $(printf '%s\n' "$local_sums" | wc -l | tr -d ' ') dump(s) byte-for-byte"
du -h "$LOCAL_ROOT/$STAMP"/*.dump | sed 's/^/  /'
log "local sets: $(find "$LOCAL_ROOT" -mindepth 1 -maxdepth 1 -type d | wc -l | tr -d ' '), total $(du -sh "$LOCAL_ROOT" | cut -f1)"

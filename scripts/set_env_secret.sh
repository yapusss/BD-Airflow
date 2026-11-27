#!/usr/bin/env bash
# Set KEY=<value read from stdin> in .env, without the value ever being
# printed, echoed, or placed on a command line.
#
#   printf '%s' "$SECRET" | ./scripts/set_env_secret.sh TELEGRAM_BOT_TOKEN
#
# Why stdin: a value passed as an argument is visible to every local user in
# the process list, and ends up in shell history. Only its length is reported,
# which is enough to confirm the write without disclosing anything.
#
# Idempotent: an existing line for the same key is replaced, not duplicated.
set -euo pipefail

KEY=${1:?usage: set_env_secret.sh KEY < value}
ENV_FILE=${ENV_FILE:-.env}

case "$KEY" in
  [A-Za-z_][A-Za-z0-9_]*) ;;
  *) echo "refusing a key that is not a shell-safe identifier: $KEY" >&2; exit 1;;
esac
[ -f "$ENV_FILE" ] || { echo "no $ENV_FILE in $(pwd)" >&2; exit 1; }

value=$(cat | tr -d '\r\n')
value=${value#"${value%%[![:space:]]*}"}      # trim leading whitespace
value=${value%"${value##*[![:space:]]}"}      # trim trailing whitespace
[ -n "$value" ] || { echo "nothing on stdin; $ENV_FILE untouched" >&2; exit 1; }

had=$(grep -c "^${KEY}=" "$ENV_FILE" || true)

umask 077
tmp=$(mktemp "${ENV_FILE}.XXXXXX")
trap 'rm -f -- "$tmp"' EXIT
grep -v "^${KEY}=" "$ENV_FILE" > "$tmp" || true
printf '%s=%s\n' "$KEY" "$value" >> "$tmp"
chmod 600 "$tmp"
mv -- "$tmp" "$ENV_FILE"
trap - EXIT

mode=$(stat -c %a "$ENV_FILE" 2>/dev/null || stat -f %Lp "$ENV_FILE")
echo "$KEY set: ${#value} characters, $( [ "$had" -gt 0 ] && echo "replaced $had existing line(s)" || echo "new line" )"
echo "$ENV_FILE: $(wc -l < "$ENV_FILE" | tr -d ' ') lines, mode $mode"

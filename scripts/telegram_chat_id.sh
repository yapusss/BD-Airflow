#!/usr/bin/env bash
# Print the chat ids your bot can currently see.
#
# Run this on the server, where the token already lives in .env. Two reasons
# not to just open the getUpdates URL in a browser: the token would land in
# browser history and sync, and the request is a GET whose URL other local
# users could read from the process list -- so the URL is handed to curl on
# stdin rather than on the command line.
#
# The token is never printed.
set -euo pipefail

TOKEN=${1:-${TELEGRAM_BOT_TOKEN:-}}
if [ -z "$TOKEN" ] && [ -f .env ]; then
  TOKEN=$(sed -n 's/^TELEGRAM_BOT_TOKEN=//p' .env | tr -d '[:space:]')
fi
if [ -z "$TOKEN" ]; then
  echo "No token. Pass it as an argument, export TELEGRAM_BOT_TOKEN, or put it in ./.env" >&2
  exit 1
fi

ask(){ printf 'url = "https://api.telegram.org/bot%s/%s"\n' "$TOKEN" "$1" | curl -sS --config -; }

# A bot with a webhook set never returns anything from getUpdates. That is the
# single most common reason this appears to be broken.
hook=$(ask getWebhookInfo | python3 -c 'import json,sys; print(json.load(sys.stdin).get("result",{}).get("url") or "")')
if [ -n "$hook" ]; then
  echo "This bot has a webhook registered, so getUpdates will stay empty."
  echo "Remove it with deleteWebhook if you want to use polling, then run this again."
  exit 1
fi

ask getUpdates | python3 -c '
import json, sys
payload = json.load(sys.stdin)
if not payload.get("ok"):
    print("Telegram rejected the request:", payload.get("description", "unknown error"))
    print("A 401 means the token is wrong.")
    raise SystemExit(1)
seen = {}
for update in payload.get("result", []):
    msg = update.get("message") or update.get("channel_post") or {}
    chat = msg.get("chat") or {}
    if chat.get("id") is not None:
        seen[chat["id"]] = chat
if not seen:
    print("No chats visible yet. Telegram only keeps updates for 24 hours, and a")
    print("bot cannot start a conversation, so:")
    print("  - private chat: open the bot and send it any message, then re-run")
    print("  - group: add the bot, then send /start@your_bot_name -- with privacy")
    print("    mode on a bot only sees commands addressed to it")
    raise SystemExit(1)
print(f"{len(seen)} chat(s) visible:\n")
for cid, chat in seen.items():
    label = chat.get("title") or chat.get("username") or chat.get("first_name") or ""
    kind = chat.get("type", "?")
    note = "  <- negative id: group/supergroup" if cid < 0 else "  <- your own user id"
    print(f"  TELEGRAM_CHAT_ID={cid}    ({kind}) {label}{note}")
'

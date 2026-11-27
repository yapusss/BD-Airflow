"""Deliver pipeline failures to Telegram.

The health guards in script.health decide *that* something is wrong. This
module is how that leaves the machine: without it a failure is a red task in
the Airflow UI, which is only loud if somebody happens to be looking.

Two rules shape everything here:

1. A notifier must never fail the thing it is reporting on. Every entry point
   swallows its own exceptions and logs instead.
2. The bot token appears in the request URL, so the URL is never logged, never
   returned and never put in an exception message.
"""
from __future__ import annotations
import os
from datetime import datetime, timedelta, timezone

import requests

API_ROOT = "https://api.telegram.org"
WIB = timezone(timedelta(hours=7), "WIB")
_MAX_LEN = 3500          # Telegram hard-limits a message to 4096 characters


def _token() -> str: return os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
def _chat() -> str: return os.getenv("TELEGRAM_CHAT_ID", "").strip()


def _redact(text: str) -> str:
    """Strip the bot token from anything bound for a log.

    requests puts the request URL in its exception text, and a provider error
    body can echo it back. Both paths end up on stdout, which Airflow keeps.
    """
    token = _token()
    return text.replace(token, "***") if token else text


def _as_int(value, default: int = 0) -> int:
    try: return int(value)
    except (TypeError, ValueError): return default


def telegram_configured() -> bool:
    return bool(_token() and _chat())


def send_telegram(text: str) -> bool:
    """Post one message. True when Telegram accepted it.

    Returns False rather than raising: a failed notification must not turn a
    warning into a second, unrelated failure.
    """
    if not telegram_configured():
        print("[notify] TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID not set; skipping notification")
        return False
    body = text if len(text) <= _MAX_LEN else text[:_MAX_LEN - 3] + "..."
    try:
        response = requests.post(
            f"{API_ROOT}/bot{_token()}/sendMessage",
            data={"chat_id": _chat(), "text": body, "disable_web_page_preview": "true"},
            timeout=(5, 15))
    except requests.RequestException as exc:
        # str(exc) can contain the request URL, and the URL contains the token.
        print(_redact(f"[notify] Telegram unreachable ({type(exc).__name__}); notification dropped"))
        return False
    if response.status_code != 200:
        detail = _redact(response.text[:300].replace("\n", " "))
        print(f"[notify] Telegram rejected the message: HTTP {response.status_code} {detail}")
        return False
    print("[notify] sent")
    return True


def _is_final_attempt(ti) -> bool:
    """True when no retry remains, so a blip that heals itself stays quiet.

    Unknown counts return True: a missed notification is worse than a spurious
    one.
    """
    if os.getenv("TELEGRAM_NOTIFY_EVERY_ATTEMPT", "false").lower() == "true":
        return True
    try_number = getattr(ti, "try_number", None)
    max_tries = getattr(ti, "max_tries", None)
    if not isinstance(try_number, int) or not isinstance(max_tries, int):
        return True
    return try_number > max_tries


def format_failure(context: dict) -> str:
    ti = context.get("task_instance") or context.get("ti")
    task_id = getattr(ti, "task_id", None) or "unknown_task"
    dag_id = getattr(ti, "dag_id", None) or "unknown_dag"
    map_index = getattr(ti, "map_index", -1)
    target = f"{task_id}[{map_index}]" if isinstance(map_index, int) and map_index >= 0 else task_id
    attempt = f"{getattr(ti, 'try_number', '?')}/{_as_int(getattr(ti, 'max_tries', 0)) + 1}"
    reason = str(context.get("exception") or "").strip().splitlines()
    reason = reason[-1] if reason else "no exception message"
    return ("\n".join([
        f"FAILED  {dag_id}",
        f"task    {target}  (attempt {attempt})",
        f"run     {context.get('run_id') or getattr(ti, 'run_id', '?')}",
        f"when    {datetime.now(WIB):%Y-%m-%d %H:%M} WIB",
        "",
        reason[:1200],
    ]))


def notify_failure(context) -> None:
    """Airflow on_failure_callback. Never raises."""
    try:
        ti = (context or {}).get("task_instance") or (context or {}).get("ti")
        if not _is_final_attempt(ti):
            print("[notify] retry remains; holding the notification until the last attempt")
            return
        send_telegram(format_failure(context or {}))
    except Exception as exc:
        print(_redact(f"[notify] notification failed ({type(exc).__name__}: {exc}); task result unaffected"))


def format_digest(snapshot: dict) -> str:
    rows = snapshot.get("sources") or []
    lines = [
        f"{snapshot.get('status', '?').upper()}  cnbc_indonesia_pipeline",
        f"when    {datetime.now(WIB):%Y-%m-%d %H:%M} WIB",
        "",
        f"bronze {snapshot.get('bronze_rows', '?')}  silver {snapshot.get('silver_rows', '?')}"
        f"  gold {snapshot.get('gold_rows', '?')}",
        f"budget  USD {snapshot.get('cost_today_usd', 0):.6f} of {snapshot.get('budget_usd', 0):.2f} today",
    ]
    for row in rows:
        age = row.get("hours_since_last")
        lines.append(f"  {row.get('source')}: {row.get('rows')} rows, newest "
                     + (f"{age:.0f}h ago" if age is not None else "never"))
    for line in snapshot.get("problems") or []: lines.append(f"PROBLEM {line}")
    for line in snapshot.get("warnings") or []: lines.append(f"warn    {line}")
    return "\n".join(lines)


def notify_health(snapshot: dict) -> None:
    """Send a digest when the pipeline is not clean.

    Off unless TELEGRAM_NOTIFY_WARNINGS=true: the standing warnings here are
    by design, and four identical messages a day is how a channel gets muted.
    A `broken` snapshot raises in script.health, so notify_failure covers it
    whatever this is set to.
    """
    try:
        if os.getenv("TELEGRAM_NOTIFY_WARNINGS", "false").lower() != "true": return
        if snapshot.get("status") == "ok": return
        send_telegram(format_digest(snapshot))
    except Exception as exc:
        print(_redact(f"[notify] digest failed ({type(exc).__name__}: {exc}); task result unaffected"))

"""Telegram delivery.

Two properties matter more than the formatting: a notifier must never fail the
task it is reporting on, and the bot token lives in the request URL so it must
never reach a log line.
"""
from __future__ import annotations
import io, os, sys, unittest
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
import requests
from script import notify

TOKEN = "123456:SECRET-BOT-TOKEN-VALUE"


class Response:
    def __init__(self, status_code=200, text="ok"):
        self.status_code, self.text = status_code, text


class Base(unittest.TestCase):
    def setUp(self):
        self._post = notify.requests.post
        self.calls: list[dict] = []
        os.environ["TELEGRAM_BOT_TOKEN"] = TOKEN
        os.environ["TELEGRAM_CHAT_ID"] = "-100999"
        os.environ.pop("TELEGRAM_NOTIFY_EVERY_ATTEMPT", None)
        os.environ.pop("TELEGRAM_NOTIFY_WARNINGS", None)

    def tearDown(self):
        notify.requests.post = self._post
        for k in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID",
                  "TELEGRAM_NOTIFY_EVERY_ATTEMPT", "TELEGRAM_NOTIFY_WARNINGS"):
            os.environ.pop(k, None)

    def stub(self, response=None, raises=None):
        def post(url, data=None, timeout=None):
            self.calls.append({"url": url, "data": data})
            if raises: raise raises
            return response or Response()
        notify.requests.post = post

    def run_capturing(self, fn, *a):
        buf = io.StringIO()
        with redirect_stdout(buf): fn(*a)
        return buf.getvalue()


class TestSend(Base):
    def test_a_message_is_posted_to_the_configured_chat(self):
        self.stub()
        self.assertTrue(notify.send_telegram("hello"))
        self.assertEqual(self.calls[0]["data"]["chat_id"], "-100999")
        self.assertEqual(self.calls[0]["data"]["text"], "hello")

    def test_nothing_is_sent_when_unconfigured(self):
        os.environ.pop("TELEGRAM_BOT_TOKEN")
        self.stub()
        self.assertFalse(notify.send_telegram("hello"))
        self.assertEqual(self.calls, [])

    def test_an_unreachable_telegram_returns_false_instead_of_raising(self):
        self.stub(raises=requests.ConnectionError(f"failed to reach bot{TOKEN}/sendMessage"))
        self.assertFalse(notify.send_telegram("hello"))

    def test_the_token_never_reaches_stdout_on_a_network_error(self):
        """requests puts the full URL in its exception text, and the URL
        contains the token."""
        self.stub(raises=requests.ConnectionError(f"failed to reach bot{TOKEN}/sendMessage"))
        out = self.run_capturing(notify.send_telegram, "hello")
        self.assertNotIn("SECRET-BOT-TOKEN-VALUE", out)

    def test_the_token_never_reaches_stdout_on_a_rejection(self):
        self.stub(Response(401, f"Unauthorized for bot{TOKEN}"))
        out = self.run_capturing(notify.send_telegram, "hello")
        self.assertNotIn("SECRET-BOT-TOKEN-VALUE", out)

    def test_a_rejected_message_returns_false(self):
        self.stub(Response(400, "chat not found"))
        self.assertFalse(notify.send_telegram("hello"))

    def test_an_overlong_message_is_truncated_below_the_telegram_limit(self):
        self.stub()
        notify.send_telegram("x" * 9000)
        self.assertLessEqual(len(self.calls[0]["data"]["text"]), 4096)


class FakeTI:
    def __init__(self, try_number=1, max_tries=1, map_index=-1):
        self.task_id, self.dag_id, self.run_id = "crawl_to_bronze", "cnbc_indonesia_pipeline", "r1"
        self.try_number, self.max_tries, self.map_index = try_number, max_tries, map_index


class TestFailureCallback(Base):
    def context(self, **over):
        ctx = {"task_instance": FakeTI(try_number=2, max_tries=1),
               "run_id": "scheduled__2026-11-27T11:00:00+00:00",
               "exception": RuntimeError("cnn_indonesia: listing returned 0 article links")}
        ctx.update(over); return ctx

    def test_the_last_attempt_notifies(self):
        self.stub()
        notify.notify_failure(self.context())
        self.assertEqual(len(self.calls), 1)
        text = self.calls[0]["data"]["text"]
        self.assertIn("FAILED", text)
        self.assertIn("listing returned 0 article links", text)

    def test_a_failure_with_a_retry_left_stays_quiet(self):
        """Otherwise every transient blip that heals itself still pings."""
        self.stub()
        notify.notify_failure(self.context(task_instance=FakeTI(try_number=1, max_tries=1)))
        self.assertEqual(self.calls, [])

    def test_every_attempt_can_be_requested(self):
        os.environ["TELEGRAM_NOTIFY_EVERY_ATTEMPT"] = "true"
        self.stub()
        notify.notify_failure(self.context(task_instance=FakeTI(try_number=1, max_tries=1)))
        self.assertEqual(len(self.calls), 1)

    def test_a_mapped_task_names_its_index(self):
        self.stub()
        notify.notify_failure(self.context(task_instance=FakeTI(2, 1, map_index=2)))
        self.assertIn("crawl_to_bronze[2]", self.calls[0]["data"]["text"])

    def test_a_broken_notifier_never_fails_the_task(self):
        self.stub(raises=ValueError("boom"))
        notify.notify_failure(self.context())          # must not raise
        notify.notify_failure(None)                    # nor on a missing context
        notify.notify_failure({})

    def test_a_malformed_attempt_count_still_notifies(self):
        """Unknown is treated as final: a missed alert is worse than a spare."""
        self.stub()
        notify.notify_failure(self.context(task_instance=FakeTI(try_number="x", max_tries=None)))
        self.assertEqual(len(self.calls), 1)


class TestHealthDigest(Base):
    snap = {"status": "degraded", "bronze_rows": 806, "silver_rows": 806, "gold_rows": 94,
            "cost_today_usd": 0.007378, "budget_usd": 0.03,
            "sources": [{"source": "cnn_indonesia", "rows": 32, "hours_since_last": 0.7}],
            "problems": [], "warnings": ["1 AI-relevant article(s) awaiting analysis"]}

    def test_the_digest_is_off_by_default(self):
        self.stub()
        notify.notify_health(self.snap)
        self.assertEqual(self.calls, [])

    def test_the_digest_can_be_enabled(self):
        os.environ["TELEGRAM_NOTIFY_WARNINGS"] = "true"
        self.stub()
        notify.notify_health(self.snap)
        text = self.calls[0]["data"]["text"]
        self.assertIn("DEGRADED", text)
        self.assertIn("awaiting analysis", text)
        self.assertIn("USD 0.007378 of 0.03", text)

    def test_a_clean_pipeline_sends_nothing_even_when_enabled(self):
        os.environ["TELEGRAM_NOTIFY_WARNINGS"] = "true"
        self.stub()
        notify.notify_health({**self.snap, "status": "ok", "warnings": []})
        self.assertEqual(self.calls, [])

    def test_a_broken_digest_never_fails_the_task(self):
        os.environ["TELEGRAM_NOTIFY_WARNINGS"] = "true"
        self.stub(raises=ValueError("boom"))
        notify.notify_health(self.snap)                # must not raise
        notify.notify_health({})

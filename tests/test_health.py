"""Health-guard tests: what fails a task, what only warns.

The distinction matters operationally. A guard that fails on a by-design
condition (the daily AI budget being spent) makes the DAG cry wolf and gets
ignored; a guard that only warns about a broken crawl never gets read.
"""
from __future__ import annotations
import os, sys, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
from script.health import assert_crawl_healthy, evaluate_snapshot


def metrics(**over):
    base = {"source": "cnbc_indonesia", "links_found": 50, "detail_attempted": 10,
            "detail_failed": 0, "stop_reasons": {}}
    base.update(over); return base


def snapshot(**over):
    base = {"sources": [{"source": "cnbc_indonesia", "rows": 500, "hours_since_last": 2.0}],
            "bronze_rows": 500, "silver_rows": 500, "silver_relevant": 60, "gold_rows": 60,
            "relevant_unanalyzed": 0, "errors_24h": {}, "cost_today_usd": 0.0, "budget_usd": 0.03,
            "quarantined_articles": 0}
    base.update(over); return base


class TestCrawlGuard(unittest.TestCase):
    def setUp(self):
        for k in ("CRAWL_MIN_LINKS", "CRAWL_MAX_FAILURE_RATIO", "CRAWL_FAILURE_MIN_SAMPLE"):
            os.environ.pop(k, None)

    def test_a_healthy_crawl_passes_without_warnings(self):
        self.assertEqual(assert_crawl_healthy(metrics()), [])

    def test_a_listing_with_no_article_links_fails(self):
        """HTTP 200 and zero links is the signature of a layout change; the
        crawler itself only raises when the request failed."""
        with self.assertRaises(RuntimeError) as cm:
            assert_crawl_healthy(metrics(links_found=0))
        self.assertIn("article_path", str(cm.exception))

    def test_mass_extraction_failure_fails(self):
        with self.assertRaises(RuntimeError) as cm:
            assert_crawl_healthy(metrics(detail_attempted=10, detail_failed=6))
        self.assertIn("body selectors", str(cm.exception))

    def test_a_total_failure_on_a_tiny_sample_only_warns(self):
        """CNN often has two genuinely new articles in a run. Both failing is
        100% and must not fail the task on a sample that small."""
        warns = assert_crawl_healthy(metrics(detail_attempted=2, detail_failed=2))
        self.assertEqual(len(warns), 1)

    def test_the_sample_floor_is_tunable(self):
        os.environ["CRAWL_FAILURE_MIN_SAMPLE"] = "2"
        with self.assertRaises(RuntimeError):
            assert_crawl_healthy(metrics(detail_attempted=2, detail_failed=2))

    def test_a_few_extraction_failures_only_warn(self):
        warns = assert_crawl_healthy(metrics(detail_attempted=10, detail_failed=2))
        self.assertEqual(len(warns), 1)

    def test_failure_ratio_is_measured_against_article_pages_only(self):
        """extraction_failed also counts listing errors; using it here would
        fail a source whose listing hiccupped but whose articles were fine."""
        self.assertEqual(assert_crawl_healthy(metrics(extraction_failed=99, detail_failed=0)), [])

    def test_hitting_the_page_ceiling_warns(self):
        warns = assert_crawl_healthy(metrics(stop_reasons={"x/indeks": "page_ceiling"}))
        self.assertTrue(any("CRAWL_PAGE_CEILING" in w for w in warns))

    def test_thresholds_are_tunable(self):
        os.environ["CRAWL_MAX_FAILURE_RATIO"] = "0.9"
        self.assertTrue(assert_crawl_healthy(metrics(detail_attempted=10, detail_failed=6)))


class TestSnapshotEvaluation(unittest.TestCase):
    def setUp(self):
        for k in ("PIPELINE_STALE_HOURS", "AI_BUDGET_WARN_RATIO", "SILVER_MIN_COVERAGE"):
            os.environ.pop(k, None)

    def test_a_healthy_snapshot_is_clean(self):
        problems, warnings = evaluate_snapshot(snapshot())
        self.assertEqual((problems, warnings), ([], []))

    def test_a_source_that_stopped_producing_is_a_problem(self):
        problems, _ = evaluate_snapshot(snapshot(
            sources=[{"source": "detik_inet", "rows": 100, "hours_since_last": 60.0}]))
        self.assertEqual(len(problems), 1)
        self.assertIn("stopped working", problems[0])

    def test_a_source_with_no_rows_at_all_is_a_problem(self):
        problems, _ = evaluate_snapshot(snapshot(
            sources=[{"source": "cnn_indonesia", "rows": 0, "hours_since_last": None}]))
        self.assertIn("no rows in Bronze", problems[0])

    def test_a_quiet_news_day_is_not_a_problem(self):
        problems, _ = evaluate_snapshot(snapshot(
            sources=[{"source": "cnn_indonesia", "rows": 10, "hours_since_last": 30.0}]))
        self.assertEqual(problems, [])

    def test_silver_falling_behind_bronze_is_a_problem(self):
        problems, _ = evaluate_snapshot(snapshot(bronze_rows=1000, silver_rows=500))
        self.assertIn("preprocessing is falling behind", problems[0])

    def test_spending_the_daily_budget_warns_but_does_not_fail(self):
        """Budget exhaustion is the configured design, not a breakage."""
        problems, warnings = evaluate_snapshot(snapshot(cost_today_usd=0.03, budget_usd=0.03))
        self.assertEqual(problems, [])
        self.assertTrue(any("budget for today is spent" in w for w in warnings))

    def test_approaching_the_budget_warns_early(self):
        _, warnings = evaluate_snapshot(snapshot(cost_today_usd=0.022, budget_usd=0.03))
        self.assertTrue(any("73% used" in w for w in warnings))

    def test_unanalysed_relevant_articles_are_surfaced(self):
        _, warnings = evaluate_snapshot(snapshot(relevant_unanalyzed=40))
        self.assertTrue(any("awaiting analysis" in w for w in warnings))

    def test_quarantined_articles_warn_with_the_way_out(self):
        """Skipped, not dropped: the warning has to say how to retry them."""
        problems, warnings = evaluate_snapshot(snapshot(quarantined_articles=3))
        self.assertEqual(problems, [])
        self.assertTrue(any("quarantined" in w and "AI_PROMPT_VERSION" in w for w in warnings))

    def test_recent_pipeline_errors_are_surfaced(self):
        _, warnings = evaluate_snapshot(snapshot(errors_24h={"crawl:cnn_indonesia": 3}))
        self.assertTrue(any("crawl:cnn_indonesia" in w for w in warnings))


if __name__ == "__main__":
    unittest.main(verbosity=2)

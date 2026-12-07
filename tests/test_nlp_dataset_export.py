"""Dataset export for the self-trained NLP model (db/export_nlp_dataset.py).

Pure functions only: the join between Silver and Gold, the time-based split,
and the statistics. No database is touched.
"""
from __future__ import annotations
import importlib.util, unittest
from datetime import datetime, timezone
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "export_nlp_dataset", Path(__file__).resolve().parents[1] / "db" / "export_nlp_dataset.py")
exp = importlib.util.module_from_spec(_spec); _spec.loader.exec_module(exp)


def silver(urlhash, content_hash="c1", day=1, text="x" * 500):
    published = datetime(2026, 1, day, tzinfo=timezone.utc) if day else None
    return (urlhash, f"https://x/{urlhash}", "cnbc_indonesia", "T", text, published, ["ai"], content_hash, [], True)


def gold(urlhash, content_hash="c1", analyzed="2026-02-01", topics=("generative_ai",), sentiment="neutral"):
    return (urlhash, content_hash, "groq:openai/gpt-oss-20b", "v1:v1", "v1", list(topics), sentiment,
            [{"name": "OpenAI", "type": "organization"}], "s", False, analyzed)


class TestBuildRecords(unittest.TestCase):
    def test_label_attached_only_for_same_content_version(self):
        recs = exp.build_records([silver("a"), silver("b", "c2")], [gold("a"), gold("b", "c1")])
        by = {r["urlhash"]: r for r in recs}
        self.assertEqual(by["a"]["groq_label"]["topics"], ["generative_ai"])
        self.assertIsNone(by["b"]["groq_label"])
        self.assertTrue(by["b"]["groq_label_stale"])

    def test_newest_label_wins(self):
        recs = exp.build_records([silver("a")], [gold("a", analyzed="2026-01-01", sentiment="negative"),
                                                 gold("a", analyzed="2026-03-01", sentiment="positive")])
        self.assertEqual(recs[0]["groq_label"]["sentiment"], "positive")

    def test_unlabelled_article_kept(self):
        recs = exp.build_records([silver("a")], [])
        self.assertIsNone(recs[0]["groq_label"])
        self.assertFalse(recs[0]["groq_label_stale"])


class TestTimeSplit(unittest.TestCase):
    def test_newest_articles_are_test_oldest_train(self):
        recs = exp.assign_time_split(exp.build_records([silver(f"u{d:02d}", day=d) for d in range(1, 21)], []),
                                     val_frac=0.1, test_frac=0.2)
        split = {r["urlhash"]: r["split"] for r in recs}
        self.assertEqual([split[f"u{d:02d}"] for d in (17, 18, 19, 20)], ["test"] * 4)
        self.assertEqual([split[f"u{d:02d}"] for d in (15, 16)], ["val"] * 2)
        self.assertTrue(all(split[f"u{d:02d}"] == "train" for d in range(1, 15)))

    def test_undated_goes_to_train(self):
        recs = exp.assign_time_split(exp.build_records([silver("a", day=None), silver("b", day=2)], []), 0, 1.0)
        self.assertEqual({r["urlhash"]: r["split"] for r in recs}, {"a": "train", "b": "test"})


class TestStats(unittest.TestCase):
    def test_counts(self):
        recs = exp.assign_time_split(exp.build_records(
            [silver("a", day=1), silver("b", day=2, text="short")], [gold("a")]), 0, 0.5)
        s = exp.compute_stats(recs, silver_total=10, gold_by_model={"groq:x": 1})
        self.assertEqual((s["ai_relevant"], s["groq_labelled"], s["unlabelled"]), (2, 1, 1))
        self.assertEqual(s["ai_relevant_ratio"], 0.2)
        self.assertEqual(s["shorter_than_300_chars"], 1)
        self.assertEqual(s["topics"], {"generative_ai": 1})
        self.assertEqual(s["entity_types"], {"organization": 1})
        self.assertEqual(s["splits"]["test"]["n"], 1)


if __name__ == "__main__":
    unittest.main()

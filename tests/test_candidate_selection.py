"""Analysis candidate selection, including the paid-attempt quarantine.

The quarantine exists because validation runs after the Groq request has been
billed and recorded: a rejected response leaves the article a candidate, so
without a cap the same article is paid for on every later run and occupies one
of the AI_MAX_ARTICLES_PER_RUN slots.
"""
from __future__ import annotations
import os, sys, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
from script.repository import ANALYSIS_FIELDS, max_paid_attempts, select_analysis_candidates

V, MODEL, TAX = "v1:v1", "groq:openai/gpt-oss-20b", "v1"


def row(urlhash="u1", content_hash="c1"):
    return (urlhash, f"https://x/{urlhash}", "Title", "body text", content_hash, None, "cnbc_indonesia")


def select(rows, done=(), exhausted=()):
    return select_analysis_candidates(list(rows), set(done), set(exhausted), V, MODEL, TAX)


class TestSelection(unittest.TestCase):
    def test_an_unanalysed_article_is_a_candidate(self):
        got = select([row()])
        self.assertEqual(len(got), 1)
        self.assertEqual(sorted(got[0]), sorted(ANALYSIS_FIELDS))

    def test_an_already_analysed_article_is_skipped(self):
        self.assertEqual(select([row()], done=[("u1", "c1", V, MODEL, TAX)]), [])

    def test_a_new_analysis_version_makes_it_a_candidate_again(self):
        self.assertEqual(len(select([row()], done=[("u1", "c1", "v2:v1", MODEL, TAX)])), 1)

    def test_a_different_model_makes_it_a_candidate_again(self):
        self.assertEqual(len(select([row()], done=[("u1", "c1", V, "groq:other", TAX)])), 1)

    def test_a_quarantined_article_version_is_skipped(self):
        self.assertEqual(select([row()], exhausted=[("u1", "c1")]), [])

    def test_quarantine_is_keyed_on_content_so_re_crawled_text_is_retried(self):
        """A corrected or updated article body is a new content_hash and
        deserves its own quota."""
        got = select([row(content_hash="c2")], exhausted=[("u1", "c1")])
        self.assertEqual(len(got), 1)

    def test_quarantine_does_not_affect_other_articles(self):
        got = select([row("u1", "c1"), row("u2", "c2")], exhausted=[("u1", "c1")])
        self.assertEqual([r["urlhash"] for r in got], ["u2"])

    def test_ordering_from_the_query_is_preserved(self):
        got = select([row("u1", "c1"), row("u2", "c2"), row("u3", "c3")])
        self.assertEqual([r["urlhash"] for r in got], ["u1", "u2", "u3"])


class TestAttemptCap(unittest.TestCase):
    def setUp(self): os.environ.pop("AI_MAX_PAID_ATTEMPTS", None)
    tearDown = setUp

    def test_defaults_to_one_retry(self):
        """temperature is 0, so a third identical request has almost no
        expected value and just pays again."""
        self.assertEqual(max_paid_attempts(), 2)

    def test_is_configurable(self):
        os.environ["AI_MAX_PAID_ATTEMPTS"] = "5"
        self.assertEqual(max_paid_attempts(), 5)

    def test_zero_disables_the_cap(self):
        os.environ["AI_MAX_PAID_ATTEMPTS"] = "0"
        self.assertEqual(max_paid_attempts(), 0)

    def test_a_malformed_value_falls_back_to_the_default(self):
        os.environ["AI_MAX_PAID_ATTEMPTS"] = "two"
        self.assertEqual(max_paid_attempts(), 2)

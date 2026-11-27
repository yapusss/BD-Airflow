"""Response validation for the paid analysis call.

The ordering matters for cost: the Groq request is billed and recorded before
_validate_result runs, so a rejection discards something already paid for and
leaves the article a candidate for the next run. Anything salvageable must be
salvaged here.
"""
from __future__ import annotations
import sys, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
from script.analysis import TAXONOMY, _validate_result


def response(**over):
    base = {"topics": ["generative_ai"], "sentiment": "neutral",
            "entities": [{"name": "Anthropic", "type": "ORG"}],
            "summary": "A short summary.", "needs_review": False}
    base.update(over); return base


class TestValidation(unittest.TestCase):
    def test_a_well_formed_response_passes(self):
        self.assertEqual(_validate_result(response())["topics"], ["generative_ai"])

    def test_empty_topics_fall_back_instead_of_wasting_a_paid_response(self):
        """Observed in production: the model returned topics: [], which the
        schema allows. Rejecting it burned budget again on the next run."""
        self.assertEqual(_validate_result(response(topics=[]))["topics"], ["other_ai"])

    def test_a_topic_outside_the_taxonomy_is_still_rejected(self):
        with self.assertRaises(ValueError) as cm:
            _validate_result(response(topics=["cryptocurrency_moonshot"]))
        self.assertEqual(str(cm.exception), "invalid_taxonomy")

    def test_every_taxonomy_key_is_accepted(self):
        for topic in TAXONOMY:
            self.assertEqual(_validate_result(response(topics=[topic]))["topics"], [topic])

    def test_missing_topics_key_is_rejected(self):
        payload = response(); payload.pop("topics")
        with self.assertRaises(ValueError):
            _validate_result(payload)

    def test_a_bad_sentiment_is_rejected(self):
        with self.assertRaises(ValueError) as cm:
            _validate_result(response(sentiment="optimistic"))
        self.assertEqual(str(cm.exception), "invalid_sentiment")

    def test_malformed_field_types_are_rejected(self):
        with self.assertRaises(ValueError) as cm:
            _validate_result(response(entities="Anthropic"))
        self.assertEqual(str(cm.exception), "invalid_response_fields")

    def test_a_non_object_response_is_rejected(self):
        with self.assertRaises(ValueError) as cm:
            _validate_result(["topics"])
        self.assertEqual(str(cm.exception), "response_not_object")

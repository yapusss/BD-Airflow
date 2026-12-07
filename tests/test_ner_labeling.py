"""NER teacher labelling (db/label_ner_groq.py): mention cleaning, span
finding and target ordering. No network, no database."""
from __future__ import annotations
import importlib.util, unittest
from datetime import datetime, timezone
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "label_ner_groq", Path(__file__).resolve().parents[1] / "db" / "label_ner_groq.py")
ner = importlib.util.module_from_spec(_spec); _spec.loader.exec_module(ner)


class TestCleanMentions(unittest.TestCase):
    def test_drops_bad_types_duplicates_and_noise(self):
        got = ner.clean_mentions([
            {"text": " OpenAI ", "type": "ORG"}, {"text": "OpenAI", "type": "PRODUCT"},
            {"text": "x", "type": "ORG"}, {"text": "Rp 5 triliun", "type": "MONEY"}, "junk", None])
        self.assertEqual(got, [{"text": "OpenAI", "type": "ORG"}])

    def test_drops_generic_terms_and_headline_but_keeps_real_names(self):
        title = "Terungkap! 5 Hal Ini Bikin Bos BI Siaga di 2027"
        got = ner.clean_mentions([
            {"text": title, "type": "EVENT"}, {"text": "AI", "type": "PRODUCT"},
            {"text": "artificial intelligence", "type": "PRODUCT"},
            {"text": "Satu dua tiga empat lima enam tujuh delapan sembilan", "type": "EVENT"},
            {"text": "Gemini AI", "type": "PRODUCT"}, {"text": "Google Cloud", "type": "ORG"}], title)
        self.assertEqual([m["text"] for m in got], ["Gemini AI", "Google Cloud"])

    def test_non_list_is_empty(self):
        self.assertEqual(ner.clean_mentions(None), [])


class TestFindSpans(unittest.TestCase):
    def test_all_occurrences_with_offsets(self):
        text = "Nvidia rilis H100. Saham Nvidia naik."
        spans, unmatched = ner.find_spans(text, [{"text": "Nvidia", "type": "ORG"}, {"text": "H100", "type": "PRODUCT"}])
        self.assertEqual([(s["start"], s["end"], s["type"]) for s in spans], [(0, 6, "ORG"), (13, 17, "PRODUCT"), (25, 31, "ORG")])
        self.assertTrue(all(text[s["start"]:s["end"]] == s["text"] for s in spans))
        self.assertEqual(unmatched, [])

    def test_longer_mention_wins_overlap(self):
        spans, _ = ner.find_spans("Google Cloud dan Google", [{"text": "Google", "type": "ORG"},
                                                               {"text": "Google Cloud", "type": "PRODUCT"}])
        self.assertEqual([(s["text"], s["type"]) for s in spans], [("Google Cloud", "PRODUCT"), ("Google", "ORG")])

    def test_no_match_inside_words(self):
        spans, _ = ner.find_spans("MAIN dan AI.", [{"text": "AI", "type": "PRODUCT"}])
        self.assertEqual([(s["start"], s["end"]) for s in spans], [(9, 11)])

    def test_unmatched_reported(self):
        spans, unmatched = ner.find_spans("Komdigi", [{"text": "Kementerian Komdigi", "type": "ORG"}])
        self.assertEqual(spans, [])
        self.assertEqual(unmatched, [{"text": "Kementerian Komdigi", "type": "ORG"}])

    def test_regex_characters_are_literal(self):
        spans, _ = ner.find_spans("Acara Google I/O (2026).", [{"text": "Google I/O", "type": "EVENT"}])
        self.assertEqual(spans[0]["text"], "Google I/O")


class TestOrderTargets(unittest.TestCase):
    def test_ai_first_newest_first_and_done_skipped(self):
        d = lambda day: datetime(2026, 12, day, tzinfo=timezone.utc)
        rows = [{"urlhash": "old_ai", "content_hash": "c", "is_ai_relevant": True, "published_at": d(1)},
                {"urlhash": "new_other", "content_hash": "c", "is_ai_relevant": False, "published_at": d(5)},
                {"urlhash": "new_ai", "content_hash": "c", "is_ai_relevant": True, "published_at": d(4)},
                {"urlhash": "undated", "content_hash": "c", "is_ai_relevant": False, "published_at": None},
                {"urlhash": "done", "content_hash": "c", "is_ai_relevant": True, "published_at": d(6)}]
        got = [r["urlhash"] for r in ner.order_targets(rows, {("done", "c")})]
        self.assertEqual(got, ["new_ai", "old_ai", "new_other", "undated"])


if __name__ == "__main__":
    unittest.main()

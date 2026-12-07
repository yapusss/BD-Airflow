"""Local NLP adapter (script/local_nlp.py): the pure helpers around the models,
shadow-mode switches, and production/shadow separation in the report.

No torch, transformers, network or database: the models themselves are only
loaded by local_model_analyze, which these tests do not call.
"""
from __future__ import annotations
import os, sys, unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
from script import local_nlp as nlp


class TestSummary(unittest.TestCase):
    def test_dateline_variants_are_removed(self):
        for text in ("Jakarta, CNBC Indonesia - Bank Indonesia menahan suku bunga acuan pekan ini.",
                     "Jakarta, CNBC Indonesia -Bank Indonesia menahan suku bunga acuan pekan ini.",
                     "Jakarta,CNBC Indonesia-\n\nBank Indonesia menahan suku bunga acuan pekan ini.",
                     "Jakarta - Bank Indonesia menahan suku bunga acuan pekan ini."):
            self.assertTrue(nlp.extractive_summary(text).startswith("Bank Indonesia"), text)

    def test_hyphenated_words_are_not_a_dateline(self):
        text = "China meluncurkan Shenzhou-24 ke stasiun Tiangong pada Rabu pagi. Roket membawa tiga astronaut."
        self.assertTrue(nlp.extractive_summary(text).startswith("China meluncurkan Shenzhou-24"))
        text = "Menjelang akhir 2026, orang-orang akan terus dimanjakan dengan hiburan digital."
        self.assertTrue(nlp.extractive_summary(text).startswith("Menjelang akhir 2026, orang-orang"))

    def test_two_lead_sentences_within_limit(self):
        text = "Kalimat pertama yang cukup panjang ini. Kalimat kedua juga cukup panjang. Kalimat ketiga tidak ikut."
        self.assertEqual(nlp.extractive_summary(text), "Kalimat pertama yang cukup panjang ini. Kalimat kedua juga cukup panjang.")
        self.assertLessEqual(len(nlp.extractive_summary("Kata " * 400 + ".")), 300)


class TestChunking(unittest.TestCase):
    def test_chunks_keep_offsets(self):
        text = "Satu kalimat. " * 300
        chunks = nlp.chunk_text(text, 200)
        self.assertTrue(all(text[o:o + len(c)] == c and len(c) <= 200 for o, c in chunks))

    def test_fit_to_tokens_splits_until_it_fits(self):
        text = "kata " * 300
        pieces = nlp.fit_to_tokens(10, text, len, 100)        # 1 token per character
        self.assertTrue(all(len(c) <= 100 for _, c in pieces))
        self.assertEqual("".join(c for _, c in pieces), text)
        self.assertEqual(pieces[0][0], 10)


class TestEntities(unittest.TestCase):
    GAZ = frozenset({"iPhone", "iOS", "Gemini"})

    def test_longest_span_wins_then_gazetteer(self):
        text = "Beli iPhone 18 Pro Max dan Gemini."
        gaz = nlp.find_spans(text, [{"text": "iPhone", "type": "PRODUCT"}, {"text": "Gemini", "type": "PRODUCT"}])
        teacher = [{"start": 5, "end": 22, "type": "PRODUCT", "text": "iPhone 18 Pro Max"},
                   {"start": 27, "end": 33, "type": "PERSON", "text": "Gemini"}]
        got = [(s["text"], s["type"]) for s in nlp.merge_spans(gaz, teacher)]
        self.assertEqual(got, [("iPhone 18 Pro Max", "PRODUCT"), ("Gemini", "PRODUCT")])

    def test_problems_seen_in_colab_output_are_cleaned(self):
        # From the notebook's section C example (Jensen Huang article).
        self.assertEqual(nlp.clean_entity_text("raksasa teknologi Nvidia"), "Nvidia")
        for noise in ("chip", "Chip", "centre", "sidang dengar pendapat", "chip kecerdasan buatan"):
            self.assertIsNone(nlp.clean_entity_text(noise), noise)
        self.assertEqual(nlp.clean_entity_text("Jensen Huang"), "Jensen Huang")
        # From the first run on the VPS.
        self.assertIsNone(nlp.clean_entity_text("AI) canggih"))
        self.assertIsNone(nlp.clean_entity_text("Chip Terlarang"))
        self.assertEqual(nlp.clean_entity_text("Bank Indonesia (BI)"), "Bank Indonesia (BI)")
        self.assertEqual(nlp.clean_entity_text("Google Cloud"), "Google Cloud")

    def test_lowercase_brand_names_survive(self):
        self.assertEqual(nlp.clean_entity_text("iPhone 18 Pro Max", self.GAZ), "iPhone 18 Pro Max")
        self.assertEqual(nlp.clean_entity_text("iOS", self.GAZ), "iOS")

    def test_finalize_dedupes_case_insensitively_and_caps(self):
        spans = [{"text": "Nvidia", "type": "ORG"}, {"text": "NVIDIA", "type": "ORG"}, {"text": "chip", "type": "PRODUCT"},
                 {"text": "Jensen Huang", "type": "PERSON"}, {"text": "China", "type": "LOCATION"}]
        got = nlp.finalize_entities(spans, limit=2)
        self.assertEqual(got, [{"name": "Nvidia", "type": "organization"}, {"name": "Jensen Huang", "type": "person"}])


class TestTopicsAndReview(unittest.TestCase):
    TH = {"generative_ai": 0.4, "machine_learning": 0.5, "ai_business": 0.4, "ai_infrastructure": 0.15,
          "ai_policy_safety": 0.6, "other_ai": 0.5}

    def probs(self, **kw):
        return {t: kw.get(t, 0.0) for t in nlp.TOPICS}

    def test_floor_overrides_a_too_low_tuned_threshold(self):
        self.assertEqual(nlp.select_topics(self.probs(ai_infrastructure=0.3), self.TH, floor=0.4), ["other_ai"])
        self.assertEqual(nlp.select_topics(self.probs(ai_infrastructure=0.45), self.TH, floor=0.4), ["ai_infrastructure"])

    def test_colab_example_topics(self):
        p = self.probs(generative_ai=0.163, machine_learning=0.074, ai_business=0.754, ai_infrastructure=0.709,
                       ai_policy_safety=0.982, other_ai=0.008)
        self.assertEqual(nlp.select_topics(p, self.TH), ["ai_business", "ai_infrastructure", "ai_policy_safety"])

    def test_max_topics_keeps_the_most_probable_in_taxonomy_order(self):
        p = self.probs(generative_ai=0.9, machine_learning=0.55, ai_business=0.95, ai_policy_safety=0.7)
        self.assertEqual(nlp.select_topics(p, self.TH, max_topics=2), ["generative_ai", "ai_business"])
        self.assertEqual(nlp.select_topics(p, self.TH, max_topics=0),
                         ["generative_ai", "machine_learning", "ai_business", "ai_policy_safety"])
        self.assertEqual(nlp.select_topics(self.probs(), self.TH, max_topics=2), ["other_ai"])

    def test_topic_threshold_override(self):
        got = nlp.topic_thresholds(self.TH, '{"ai_business": 0.65, "machine_learning": 1}')
        self.assertEqual((got["ai_business"], got["machine_learning"], got["generative_ai"]), (0.65, 1.0, 0.4))
        self.assertEqual(nlp.topic_thresholds(self.TH, ""), self.TH)
        for bad in ('{"ai_bisnis": 0.5}', '{"ai_business": 1.5}', '{"ai_business": "0.5"}', '[0.5]', "{oops"):
            with self.assertRaises(ValueError, msg=bad):
                nlp.topic_thresholds(self.TH, bad)

    def test_needs_review(self):
        confident = {"positive": 0.05, "negative": 0.9, "neutral": 0.05}
        self.assertFalse(nlp.needs_review(self.probs(ai_business=0.95), confident, self.TH))
        self.assertTrue(nlp.needs_review(self.probs(ai_business=0.95), {"positive": 0.4, "negative": 0.35, "neutral": 0.25}, self.TH))
        self.assertTrue(nlp.needs_review(self.probs(ai_business=0.45), confident, self.TH))   # near 0.4

    def test_needs_review_chosen_scope_ignores_topics_just_below_threshold(self):
        confident = {"positive": 0.05, "negative": 0.9, "neutral": 0.05}
        below = self.probs(ai_business=0.95, generative_ai=0.35)          # 0.05 under its 0.4 threshold
        self.assertTrue(nlp.needs_review(below, confident, self.TH, margin=0.1, scope="all"))
        self.assertFalse(nlp.needs_review(below, confident, self.TH, margin=0.1, scope="chosen"))
        barely = self.probs(ai_business=0.95, generative_ai=0.43)         # chosen, only 0.03 over
        self.assertTrue(nlp.needs_review(barely, confident, self.TH, margin=0.05, scope="chosen"))
        self.assertFalse(nlp.needs_review(barely, confident, self.TH, margin=0.0, scope="chosen"))


class TestGazetteer(unittest.TestCase):
    def test_extra_file_merges_and_generic_terms_are_dropped(self):
        import json, tempfile
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "gazetteer.json"
            path.write_text(json.dumps({"PRODUCT": ["Deka LLM", "AI"], "BOGUS": ["x"]}))
            gaz = nlp.build_gazetteer(path)
        self.assertEqual(gaz["Deka LLM"], "PRODUCT")
        self.assertNotIn("AI", gaz)
        self.assertEqual(gaz["UU PDP"], "LAW")


class TestModeSelection(unittest.TestCase):
    def setUp(self):
        try:
            from script import repository
        except ImportError as exc:             # psycopg2 is only in the Airflow image
            self.skipTest(f"needs the Airflow image: {exc}")
        self.repo = repository

    def test_model_names_and_production_prefix(self):
        env = {"AI_PROVIDER": "groq", "AI_MODEL": "openai/gpt-oss-20b", "NLP_MODEL_NAME": "nlp:local-v1"}
        with mock.patch.dict(os.environ, {**env, "AI_ANALYSIS_MODE": "api"}):
            self.assertEqual(self.repo.analysis_model_name(), "groq:openai/gpt-oss-20b")
            self.assertEqual(self.repo.analysis_model_name("local_nlp"), "nlp:local-v1")
            self.assertEqual(self.repo.primary_model_prefix(), "groq:")
        with mock.patch.dict(os.environ, {**env, "AI_ANALYSIS_MODE": "local_nlp"}):
            self.assertEqual(self.repo.primary_model_prefix(), "nlp:local-v1")

    def test_shadow_is_skipped_unless_enabled_or_when_already_production(self):
        from script import analysis
        with mock.patch.dict(os.environ, {"AI_ANALYSIS_MODE": "api", "AI_SHADOW_MODE": ""}):
            self.assertTrue(analysis.analyze_shadow()["skipped"])
        with mock.patch.dict(os.environ, {"AI_ANALYSIS_MODE": "local_nlp", "AI_SHADOW_MODE": "local_nlp"}):
            self.assertTrue(analysis.analyze_shadow()["skipped"])

    def test_shadow_never_raises(self):
        from script import analysis
        with mock.patch.dict(os.environ, {"AI_ANALYSIS_MODE": "api", "AI_SHADOW_MODE": "local_nlp"}), \
             mock.patch.object(analysis, "fetch_analysis_candidates", side_effect=RuntimeError("db down")), \
             mock.patch.object(analysis, "save_pipeline_errors"):
            out = analysis.analyze_shadow()
        self.assertIn("db down", out["error"])


class TestReportShadow(unittest.TestCase):
    def setUp(self):
        try:
            from script import report
        except ImportError as exc:
            self.skipTest(f"needs the Airflow image: {exc}")
        self.report = report

    def row(self, key, model, topics, sentiment, review=False):
        return {"urlhash": key, "content_hash": "c", "model_name": model, "topics": topics,
                "sentiment": sentiment, "needs_review": review}

    def test_comparison_only_on_articles_both_models_analysed(self):
        rows = [self.row("a", "groq:m", ["ai_business"], "neutral"), self.row("a", "nlp:local-v1", ["ai_business"], "neutral"),
                self.row("b", "groq:m", ["ai_business", "generative_ai"], "negative"),
                self.row("b", "nlp:local-v1", ["ai_business"], "neutral", review=True),
                self.row("c", "nlp:local-v1", ["other_ai"], "positive")]
        got = self.report.shadow_comparison(rows, "groq:", "nlp:local-v1")
        self.assertEqual((got["shadow_rows"], got["compared"]), (3, 2))
        self.assertEqual(got["sentiment_agreement"], 0.5)
        self.assertEqual(got["topic_exact_match"], 0.5)
        self.assertEqual(got["topic_jaccard_mean"], 0.75)
        self.assertEqual(got["topics"]["generative_ai"], {"f1_vs_production": 0.0, "production": 1, "shadow": 0})
        self.assertEqual(got["shadow_needs_review_ratio"], 0.5)

    def test_production_filter(self):
        self.assertTrue(self.report._is_primary("groq:openai/gpt-oss-20b", "groq:"))
        self.assertFalse(self.report._is_primary("nlp:local-v1", "groq:"))
        self.assertTrue(self.report._is_primary("nlp:local-v1", "nlp:local-v1"))


if __name__ == "__main__":
    unittest.main()

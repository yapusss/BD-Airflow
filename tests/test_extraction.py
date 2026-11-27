"""Article extraction against real saved pages.

These are regression tests, not drift detectors: a saved fixture never
changes, so it proves a parser refactor still handles each site's real markup.
Detecting that a live site has changed is the job of script.health, which runs
in the pipeline itself.

Refresh a fixture with tests/fixtures/README.md's instructions when a site is
known to have changed.
"""
from __future__ import annotations
import gzip, json, sys, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
from bs4 import BeautifulSoup
from script import crawler
from script.sources import get_source

FIXTURES = Path(__file__).parent / "fixtures"
EXPECTED = json.loads((FIXTURES / "expected.json").read_text(encoding="utf-8"))


class TestExtraction(unittest.TestCase):
    def scrape(self, key):
        spec = get_source(key)
        html = gzip.open(FIXTURES / f"{key}.html.gz", "rt", encoding="utf-8").read()
        real_fetch, real_robots = crawler.fetch_soup, crawler.robots_allows
        crawler.fetch_soup = lambda session, url: BeautifulSoup(html, "html.parser")
        crawler.robots_allows = lambda session, spec, url: True
        try:
            return crawler.scrape_raw(None, EXPECTED[key]["url"], spec)
        finally:
            crawler.fetch_soup, crawler.robots_allows = real_fetch, real_robots

    def assert_well_formed(self, key):
        rec = self.scrape(key)
        exp = EXPECTED[key]
        self.assertEqual(rec["source"], key)
        self.assertTrue(rec["title_raw"].strip(), "title must not be empty")
        self.assertTrue(exp["title"].startswith(rec["title_raw"][:40]) or
                        rec["title_raw"].startswith(exp["title"][:40]),
                        f"title drifted: {rec['title_raw'][:60]!r}")
        # Bodies grow and shrink as a story is updated; assert the order of
        # magnitude, not the exact length, or the test fails on live edits.
        self.assertGreater(len(rec["content_raw"]), 500,
                           "body extraction collapsed to a fragment")
        self.assertAlmostEqual(len(rec["content_raw"]), exp["content_len"], delta=exp["content_len"] * 0.5)
        self.assertTrue(rec["published_raw"], "published date must be extracted")
        self.assertEqual(len(rec["content_hash"]), 64)
        self.assertEqual(rec["urlhash"], crawler.url_hash(exp["url"]))
        return rec

    def test_cnbc_indonesia(self): self.assert_well_formed("cnbc_indonesia")
    def test_cnn_indonesia(self): self.assert_well_formed("cnn_indonesia")
    def test_detik_inet(self): self.assert_well_formed("detik_inet")

    def test_boilerplate_is_dropped_from_the_body(self):
        for key in EXPECTED:
            body = self.scrape(key)["content_raw"].lower()
            for junk in ("baca juga", "advertisement", "lihat juga"):
                self.assertNotIn(junk, body, f"{key}: {junk!r} survived drop_selectors")

    def test_an_article_without_a_body_is_rejected(self):
        """Bronze must never store a title with no content."""
        spec = get_source("cnbc_indonesia")
        real_fetch, real_robots = crawler.fetch_soup, crawler.robots_allows
        crawler.fetch_soup = lambda s, u: BeautifulSoup("<h1>Headline only</h1>", "html.parser")
        crawler.robots_allows = lambda s, sp, u: True
        try:
            with self.assertRaises(ValueError) as cm:
                crawler.scrape_raw(None, EXPECTED["cnbc_indonesia"]["url"], spec)
            self.assertIn("article_missing_title_or_content", str(cm.exception))
        finally:
            crawler.fetch_soup, crawler.robots_allows = real_fetch, real_robots


if __name__ == "__main__":
    unittest.main(verbosity=2)

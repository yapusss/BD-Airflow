"""Discovery-walk tests: stop conditions, dedup and page accounting.

No network. Each case drives the real discover_article_links against a fake
listing, so the stop conditions are tested rather than described.

Run: python -m unittest discover -s tests -t .
"""
from __future__ import annotations
import os, sys, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))

import requests
from bs4 import BeautifulSoup
from script import crawler
from script.sources import get_source


def listing_html(page: int, per_page: int = 10) -> str:
    """A CNBC-shaped listing whose links are unique per page."""
    return "".join(
        f'<a href="/tech/2024010{page % 9}1234-37-{page}{i}/slug-{page}-{i}">x</a>'
        for i in range(per_page))


class WalkCase(unittest.TestCase):
    spec = get_source("cnbc_indonesia")

    def setUp(self):
        # Set, never setdefault: these must not inherit whatever the ambient
        # environment says, or the suite passes locally and fails in the image.
        os.environ["CRAWL_STALE_PAGES"] = "3"
        os.environ["CRAWL_PAGE_CEILING"] = "2000"
        os.environ["CRAWL_DELAY"] = "0"
        self.fetched: list[str] = []
        self._real_fetch = crawler.fetch_soup
        self._real_robots = crawler.robots_allows
        self._real_delay = crawler.robots_delay
        # These tests are about walk logic. Stubbing robots keeps them off the
        # network whatever RESPECT_ROBOTS happens to be set to.
        crawler.robots_allows = lambda session, spec, url: True
        crawler.robots_delay = lambda session, spec: 0.0

    def tearDown(self):
        crawler.fetch_soup = self._real_fetch
        crawler.robots_allows = self._real_robots
        crawler.robots_delay = self._real_delay

    def walk(self, body, pages=0, known=None, needed=None):
        def fake(session, url):
            self.fetched.append(url)
            html = body(int(url.split("page=")[1]))
            if html is None: raise requests.HTTPError("404")
            return BeautifulSoup(html, "html.parser")
        crawler.fetch_soup = fake
        stats: dict = {}
        links = crawler.discover_article_links(
            None, self.spec, "indeks", pages, stats, known=known or set(), needed=needed)
        return links, stats

    def reason(self, stats):
        return next(iter(stats["stop_reasons"].values()))


class TestStopConditions(WalkCase):
    def test_stops_as_soon_as_the_target_is_met(self):
        links, stats = self.walk(listing_html, needed=100)
        self.assertEqual(len(self.fetched), 10)
        self.assertEqual(len(links), 100)
        self.assertEqual(self.reason(stats), "target_reached")

    def test_small_target_costs_a_single_page(self):
        _, stats = self.walk(listing_html, needed=5)
        self.assertEqual(len(self.fetched), 1)
        self.assertEqual(self.reason(stats), "target_reached")

    def test_caught_up_source_gives_up_after_the_stale_patience(self):
        """The guard that bounds steady-state cost: a paginating archive always
        has another page, so only 'nothing new' can end the walk."""
        known = {crawler.url_hash(
            f"https://www.cnbcindonesia.com/tech/2024010{p % 9}1234-37-{p}{i}/slug-{p}-{i}")
            for p in range(1, 60) for i in range(10)}
        _, stats = self.walk(listing_html, known=known, needed=100)
        self.assertEqual(len(self.fetched), 3, "should stop after CRAWL_STALE_PAGES pages")
        self.assertEqual(self.reason(stats), "no_new_articles")

    def test_site_that_ignores_the_page_parameter_is_not_walked_forever(self):
        """CNBC /tech and CNN /teknologi behave this way: page 400 == page 1."""
        _, stats = self.walk(lambda p: listing_html(1), needed=100)
        self.assertEqual(len(self.fetched), 4)
        self.assertEqual(self.reason(stats), "no_new_articles")

    def test_end_of_archive_shows_up_as_a_request_error(self):
        links, stats = self.walk(lambda p: listing_html(p) if p <= 5 else None, needed=None)
        self.assertEqual(len(links), 50)
        self.assertEqual(stats["pages_walked"], 5, "the failed page must not be counted as walked")
        self.assertEqual(self.reason(stats), "listing_error")

    def test_a_first_page_failure_is_raised_not_swallowed(self):
        with self.assertRaises(requests.HTTPError):
            self.walk(lambda p: None)

    def test_ceiling_is_the_last_resort(self):
        os.environ["CRAWL_PAGE_CEILING"] = "7"
        _, stats = self.walk(listing_html, needed=None)
        self.assertEqual(len(self.fetched), 7)
        self.assertEqual(self.reason(stats), "page_ceiling")

    def test_an_explicit_page_count_is_exact(self):
        links, stats = self.walk(listing_html, pages=3, needed=None)
        self.assertEqual(len(self.fetched), 3)
        self.assertEqual(len(links), 30)
        self.assertEqual(self.reason(stats), "page_limit")


class TestLinkFiltering(WalkCase):
    def test_other_publishers_linked_from_a_listing_are_dropped(self):
        html = ('<a href="https://evil.example.com/tech/20240101234-37-1/x">no</a>'
                '<a href="/tech/20240101234-37-11/yes">yes</a>')
        links, _ = self.walk(lambda p: html, needed=1)
        self.assertEqual(len(links), 1)
        self.assertIn("cnbcindonesia.com", links[0])

    def test_bare_hostname_strings_are_not_resolved_against_our_base_url(self):
        links, _ = self.walk(lambda p: '<a href="other-site.com/tech/20240101234-37-1/x">no</a>',
                             needed=None)
        self.assertEqual(links, [])

    def test_excluded_sections_are_not_treated_as_articles(self):
        links, _ = self.walk(lambda p: '<a href="/foto/20240101234-37-1/gallery">no</a>', needed=None)
        self.assertEqual(links, [])

    def test_the_same_article_is_returned_once(self):
        html = '<a href="/tech/20240101234-37-11/a">x</a>' * 4
        links, _ = self.walk(lambda p: html, needed=None)
        self.assertEqual(len(links), 1)


class TestCanonicalisation(unittest.TestCase):
    def test_tracking_parameters_do_not_change_the_url_hash(self):
        base = "https://www.cnbcindonesia.com/tech/20240101234-37-1/x"
        self.assertEqual(crawler.url_hash(base),
                         crawler.url_hash(base + "?utm_source=twitter&fbclid=abc"))

    def test_meaningful_query_parameters_are_kept(self):
        base = "https://www.cnbcindonesia.com/tech/20240101234-37-1/x"
        self.assertNotEqual(crawler.url_hash(base), crawler.url_hash(base + "?page=2"))

    def test_known_source_gate_rejects_relative_and_foreign_urls(self):
        self.assertTrue(crawler.is_known_source_url("https://inet.detik.com/x/d-123456/y"))
        self.assertFalse(crawler.is_known_source_url("/tech/20240101234-37-1/x"))
        self.assertFalse(crawler.is_known_source_url("https://evil.example.com/x"))


if __name__ == "__main__":
    unittest.main(verbosity=2)

"""Declarative registry of news sources.

Adding a site means adding one SourceSpec here; crawler.py stays generic.
Every spec is validated at import time so a typo fails fast instead of
silently crawling nothing.
"""
from __future__ import annotations
import os, re
from dataclasses import dataclass, field
from typing import Pattern

@dataclass(frozen=True)
class SourceSpec:
    key: str                      # value written to articles_raw.source
    label: str                    # human readable, for logs/reports
    base_url: str
    allowed_hosts: frozenset      # exact hostnames accepted for this source
    categories: tuple             # listing sections to walk
    listing_template: str         # {base}/{category}, {page} available
    article_path: Pattern         # path must match to be treated as an article
    exclude_path: Pattern | None = None   # photo/video sections, tag pages, ...
    body_selectors: tuple = (".detail__body-text", ".detail_text", ".detail__body", "#detail_text", "article")
    author_selectors: tuple = (".author", ".detail__author", "[class*='author']")
    tag_selectors: tuple = (".detail__label a", ".detail__category a", ".breadcrumb a")
    drop_selectors: tuple = ("script", "style", "iframe", ".baca-juga", ".advertisement", ".related",
                             ".detail__media", ".para_caption", ".lihatjg", ".linksisip",
                             # CNN marks its inline ad slot with an *id*, not a
                             # class: <p id="para_caption2">Advertisement /
                             # Scroll to resume content</p>. Without this the
                             # placeholder text reaches Bronze and is then paid
                             # for as prompt tokens in the AI analysis.
                             "[id^='para_caption']", "[class*='ads-']", ".detail__ads")
    default_pages: int = 0        # 0 = unlimited: walk until pagination runs out
    default_max_articles: int = 100   # per source, per run; 0 = no cap
    crawl_delay: float = 1.0

    def listing_url(self, category: str, page: int) -> str:
        return self.listing_template.format(base=self.base_url.rstrip("/"), category=category, page=page)

    @property
    def paginates_by_category(self) -> bool:
        """False for a site whose only paginating listing is a single combined
        index. Walking such a source once per configured category would refetch
        the very same pages, so the crawler collapses them to one walk."""
        return "{category}" in self.listing_template

    def accepts_path(self, path: str) -> bool:
        if self.exclude_path and self.exclude_path.match(path): return False
        return bool(self.article_path.match(path))


# Trans Media / CT Corp sites share one CMS: JSON-LD NewsArticle for metadata,
# `.detail__body-text` for the body, `{base}/{category}?page=N` style listings.
_TRANSMEDIA_DATED = r"^/(?:%s)/\d{8,}-\d+-\d+/"

SOURCES: dict[str, SourceSpec] = {
    "cnbc_indonesia": SourceSpec(
        key="cnbc_indonesia",
        label="CNBC Indonesia",
        base_url="https://www.cnbcindonesia.com",
        allowed_hosts=frozenset({"cnbcindonesia.com", "www.cnbcindonesia.com"}),
        categories=("indeks",),
        listing_template="{base}/indeks?page={page}",
        article_path=re.compile(_TRANSMEDIA_DATED % "news|market|tech|lifestyle|entrepreneur|syariah|investment|mymoney|internasional"),
        exclude_path=re.compile(r"^/(?:foto|video|infografis)/"),
    ),
    "cnn_indonesia": SourceSpec(
        key="cnn_indonesia",
        label="CNN Indonesia Teknologi",
        base_url="https://www.cnnindonesia.com",
        allowed_hosts=frozenset({"cnnindonesia.com", "www.cnnindonesia.com"}),
        # CNN exposes no paginating teknologi-only index: /indeks does paginate
        # but carries roughly one teknologi article per page, while
        # /teknologi?page=N ignores the page parameter yet lists 21 at once.
        # The latter wins on every run.
        categories=("teknologi",),
        listing_template="{base}/{category}?page={page}",
        article_path=re.compile(_TRANSMEDIA_DATED % "teknologi"),
        exclude_path=re.compile(r"^/(?:foto|video|infografis)/"),
    ),
    "detik_inet": SourceSpec(
        key="detik_inet",
        label="detikInet",
        base_url="https://inet.detik.com",
        allowed_hosts=frozenset({"inet.detik.com"}),
        categories=("indeks",),
        listing_template="{base}/{category}?page={page}",
        # /<subkanal>/d-<id>/<slug>
        article_path=re.compile(r"^/[a-z0-9-]+/d-\d{6,}/"),
        # fotoinet and detiktv are photo/video galleries with almost no body text
        exclude_path=re.compile(r"^/(?:fotoinet|detiktv|foto|video)/"),
    ),
}

DEFAULT_SOURCE = "cnbc_indonesia"

def _validate() -> None:
    for key, spec in SOURCES.items():
        if key != spec.key: raise ValueError(f"SOURCES key {key!r} != spec.key {spec.key!r}")
        if not spec.categories: raise ValueError(f"{key}: no categories configured")
        if not spec.allowed_hosts: raise ValueError(f"{key}: no allowed_hosts configured")
        host = spec.base_url.split("//", 1)[-1].split("/", 1)[0].lower()
        if host not in spec.allowed_hosts:
            raise ValueError(f"{key}: base_url host {host!r} missing from allowed_hosts")
_validate()

ALL_ALLOWED_HOSTS = frozenset(h for s in SOURCES.values() for h in s.allowed_hosts)

def get_source(key: str) -> SourceSpec:
    try: return SOURCES[key]
    except KeyError:
        raise ValueError(f"Unknown source {key!r}; known: {sorted(SOURCES)}") from None

def enabled_sources() -> list[str]:
    """Sources the DAG should crawl, from NEWS_SOURCES (comma separated)."""
    raw = os.getenv("NEWS_SOURCES", "").strip()
    if not raw: return [DEFAULT_SOURCE]
    keys = [k.strip() for k in raw.split(",") if k.strip()]
    unknown = [k for k in keys if k not in SOURCES]
    if unknown: raise ValueError(f"NEWS_SOURCES contains unknown source(s) {unknown}; known: {sorted(SOURCES)}")
    return keys or [DEFAULT_SOURCE]

def source_setting(key: str, name: str, default):
    """Per-source env override, e.g. SOURCE_DETIK_INET_PAGES, falling back to
    the global CRAWL_* / legacy CNBC_* value, then to the spec default."""
    for env in (f"SOURCE_{key.upper()}_{name}", f"CRAWL_{name}", f"CNBC_{name}"):
        value = os.getenv(env)
        if value not in (None, ""): return type(default)(value) if default is not None else value
    return default

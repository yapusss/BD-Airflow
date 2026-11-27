"""Discover and extract raw articles from the configured news sources.

Source-specific knowledge (hosts, listing URLs, article path shapes, DOM
fallbacks) lives in script.sources; this module stays generic. No relevance
filtering happens here.
"""
from __future__ import annotations
import hashlib, json, os, re, time
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse
from urllib.robotparser import RobotFileParser
import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from script.sources import (ALL_ALLOWED_HOSTS, DEFAULT_SOURCE, SOURCES, SourceSpec,
                            enabled_sources, get_source, source_setting)

HEADERS={"User-Agent":os.getenv("CRAWL_USER_AGENT","Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"),
         "Accept-Language":"id-ID,id;q=0.9,en;q=0.8"}
TRACKING_PARAMS={"fbclid","gclid","ref"}   # unchanged from v1: urlhash must stay stable

# Kept so existing imports keep working; prefer get_source(...).base_url.
BASE_URL=SOURCES[DEFAULT_SOURCE].base_url

def canonical_url(url:str,base_url:str=BASE_URL)->str:
    p=urlparse(urljoin(base_url,url))
    query=[(k,v) for k,v in parse_qsl(p.query) if not k.lower().startswith("utm_") and k.lower() not in TRACKING_PARAMS]
    return urlunparse((p.scheme.lower(),p.netloc.lower(),p.path.rstrip("/"),"",urlencode(query),""))

def _absolute_or_relative(raw:str)->bool:
    """False when a bare 'other-site.com/path' string was given: those must not
    be resolved against our own base URL."""
    parsed=urlparse(raw)
    if parsed.scheme or parsed.netloc: return True
    first=raw.lstrip("/").split("/",1)[0]
    return not ("." in first and not raw.startswith(("/","./","../")))

def is_allowed_url(url:str,spec:SourceSpec)->bool:
    """True when url belongs to this source (host allowlisted)."""
    raw=str(url or "").strip()
    if not raw or not _absolute_or_relative(raw): return False
    p=urlparse(urljoin(spec.base_url,raw))
    return p.scheme in {"http","https"} and (p.hostname or "").lower() in spec.allowed_hosts

def is_known_source_url(url:str)->bool:
    """True when url belongs to any registered source. This is the persistence
    gate: it keeps unrelated publishers linked from a listing page out of the
    warehouse, while allowing every configured source in."""
    raw=str(url or "").strip()
    if not raw: return False
    p=urlparse(raw)
    if not p.scheme and not p.netloc: return False   # relative: no source implied
    return p.scheme in {"http","https"} and (p.hostname or "").lower() in ALL_ALLOWED_HOSTS

def source_for_url(url:str)->str|None:
    host=(urlparse(str(url or "")).hostname or "").lower()
    return next((s.key for s in SOURCES.values() if host in s.allowed_hosts),None)

# Backwards-compatible alias used by older code paths.
def is_cnbc_url(url:str)->bool:
    return is_allowed_url(url,SOURCES["cnbc_indonesia"])

def url_hash(url:str,base_url:str=BASE_URL)->str:return hashlib.md5(canonical_url(url,base_url).encode()).hexdigest()
def content_hash(content:str)->str:return hashlib.sha256(content.encode("utf-8")).hexdigest()

def make_session():
    s=requests.Session(); s.headers.update(HEADERS)
    retry=Retry(total=3,connect=3,read=2,status=3,backoff_factor=1,status_forcelist=(429,500,502,503,504),allowed_methods=frozenset({"GET"}),respect_retry_after_header=True)
    s.mount("https://",HTTPAdapter(max_retries=retry)); s.mount("http://",HTTPAdapter(max_retries=retry)); return s

_ROBOTS:dict[str,RobotFileParser|None]={}

def _robots_root(spec:SourceSpec)->str:
    parts=urlparse(spec.base_url); return f"{parts.scheme}://{parts.netloc}"

def _robots_parser(session,spec:SourceSpec)->RobotFileParser|None:
    """robots.txt must be fetched with the same session/User-Agent we crawl
    with: RobotFileParser.read() uses urllib's default agent, which these sites
    answer with 403, and the parser then reads that as "everything forbidden".

    Returns None when no usable robots.txt could be read. Per RFC 9309 a 4xx
    means no restrictions; a 5xx or network error is treated the same way here
    (fail open) so a flaky robots endpoint cannot silently halt the pipeline --
    the warning is printed to the task log instead.
    """
    root=_robots_root(spec)
    if root in _ROBOTS: return _ROBOTS[root]
    parser=None
    try:
        response=session.get(f"{root}/robots.txt",timeout=(10,20))
        if response.status_code==200:
            parser=RobotFileParser(); parser.parse(response.text.splitlines())
        elif response.status_code>=500:
            print(f"[robots] {root} returned HTTP {response.status_code}; proceeding without robots rules")
    except requests.RequestException as exc:
        print(f"[robots] {root} unreachable ({exc}); proceeding without robots rules")
    _ROBOTS[root]=parser
    return parser

def robots_allows(session,spec:SourceSpec,url:str)->bool:
    """Honour robots.txt for this source. Set RESPECT_ROBOTS=false only for a
    site you own."""
    if os.getenv("RESPECT_ROBOTS","true").lower()!="true": return True
    parser=_robots_parser(session,spec)
    return True if parser is None else parser.can_fetch(HEADERS["User-Agent"],url)

def robots_delay(session,spec:SourceSpec)->float:
    """Site-requested Crawl-delay, never below the configured delay."""
    floor=float(os.getenv("CRAWL_DELAY",str(spec.crawl_delay)) or spec.crawl_delay)
    parser=_robots_parser(session,spec) if os.getenv("RESPECT_ROBOTS","true").lower()=="true" else None
    try: requested=parser.crawl_delay(HEADERS["User-Agent"]) if parser else None
    except Exception: requested=None
    return max(floor,float(requested or 0))

def fetch_soup(session,url):
    response=session.get(url,timeout=(10,30)); response.raise_for_status()
    return BeautifulSoup(response.text,"html.parser")

def _env_int(name:str,default:int)->int:
    try: return int(os.getenv(name,"") or default)
    except ValueError: return default

def page_ceiling()->int:
    """Absolute stop for an unlimited walk, so a site that keeps minting new
    listing URLs cannot loop forever. Not a crawl budget: a normal walk ends
    long before this on one of the conditions in discover_article_links."""
    return max(1,_env_int("CRAWL_PAGE_CEILING",2000))

def stale_page_patience()->int:
    """How many consecutive listing pages may yield nothing we do not already
    hold before an unlimited walk gives up.

    This is what bounds steady-state cost. Once a source's archive has been
    crawled, "stop when a page has no new links" never fires -- every page
    still lists articles, we simply have them all -- so without this guard
    each run would page to the ceiling to discover nothing.
    """
    return max(1,_env_int("CRAWL_STALE_PAGES",3))

def _links_on_page(soup,spec:SourceSpec,seen:set)->list[str]:
    out=[]
    for a in soup.select("a[href]"):
        href=a.get("href","")
        if not _absolute_or_relative(href): continue
        link=canonical_url(href,spec.base_url); p=urlparse(link)
        if is_allowed_url(link,spec) and spec.accepts_path(p.path) and link not in seen:
            out.append(link); seen.add(link)
    return out

def discover_article_links(session,spec:SourceSpec,category:str,pages:int,stats:dict|None=None,
                           known=None,needed:int|None=None):
    """Walk a category's listing pages and return every article URL found.

    pages<=0 means unlimited: page only as deep as the run actually needs.
    The walk stops at the first of:
      * `needed` articles we do not already hold have been found;
      * stale_page_patience() consecutive pages yield nothing new -- which
        also covers a site that clamps an out-of-range ?page= back to the
        first page, since the repeat pages' links are all in `seen`;
      * the listing stops responding (end of the archive shows up as a 404
        more often than as an empty page);
      * page_ceiling().

    `known` is the set of urlhashes already in the warehouse. Every accepted
    link is returned regardless, so the caller's duplicate accounting stays
    honest; `known` only decides when to stop paging.
    """
    unlimited=pages<=0
    limit=page_ceiling() if unlimited else max(1,pages)
    patience=stale_page_patience(); known=known or set()
    links=[]; seen=set(); walked=0; new_found=0; stale=0; reason="page_limit"
    for page in range(1,limit+1):
        url=spec.listing_url(category,page)
        if not robots_allows(session,spec,url): raise PermissionError(f"robots.txt disallows listing {url}")
        try: soup=fetch_soup(session,url)
        except requests.RequestException as exc:
            # Only once at least one page is in hand, and only on an unlimited
            # walk: an explicit page count stays exact and still fails loudly.
            if unlimited and page>1:
                print(f"[crawl] {spec.key}/{category}: listing ended at page {page} ({type(exc).__name__}: {exc})")
                reason="listing_error"; break
            raise
        walked=page
        fresh=_links_on_page(soup,spec,seen)
        links.extend(fresh)
        unknown=sum(1 for u in fresh if url_hash(u,spec.base_url) not in known)
        new_found+=unknown
        stale=stale+1 if unknown==0 else 0
        time.sleep(robots_delay(session,spec))
        if needed and new_found>=needed: reason="target_reached"; break
        # A page with nothing new is not proof the archive ended: on a combined
        # index a page can simply hold no article this source accepts. Only
        # `patience` such pages in a row end the walk.
        if unlimited and stale>=patience: reason="no_new_articles"; break
    else:
        if unlimited: reason="page_ceiling"
    print(f"[crawl] {spec.key}/{category}: {walked} page(s), {len(links)} link(s), "
          f"{new_found} new, stopped on {reason}")
    if stats is not None:
        stats["pages_walked"]=stats.get("pages_walked",0)+walked
        stats.setdefault("stop_reasons",{})[f"{spec.key}/{category}"]=reason
    return links

def _jsonld(soup):
    out=[]
    for node in soup.select('script[type="application/ld+json"]'):
        try: payload=json.loads(node.string or node.get_text())
        except (json.JSONDecodeError,TypeError): continue
        pending=payload if isinstance(payload,list) else [payload]
        while pending:
            item=pending.pop(0)
            if isinstance(item,dict):
                out.append(item)
                if isinstance(item.get("@graph"),list): pending.extend(item["@graph"])
    return out

def _text(node:Any)->str:return " ".join(node.stripped_strings) if node else ""

def _body_from_dom(soup,spec:SourceSpec)->str:
    for selector in spec.body_selectors:
        node=soup.select_one(selector)
        if not node: continue
        for unwanted in node.select(",".join(spec.drop_selectors)): unwanted.decompose()
        paragraphs=[_text(p) for p in node.select("p") if _text(p)]
        if paragraphs: return "\n\n".join(paragraphs)
    return ""

def scrape_raw(session,url,spec:SourceSpec|None=None):
    if spec is None:
        key=source_for_url(url)
        if key is None: raise ValueError("unknown_source_domain")
        spec=get_source(key)
    url=canonical_url(url,spec.base_url)
    if not is_allowed_url(url,spec): raise ValueError(f"url_not_in_{spec.key}_domain")
    if not robots_allows(session,spec,url): raise PermissionError("robots_disallowed")
    soup=fetch_soup(session,url); metadata=_jsonld(soup)
    article=next((x for x in metadata if "Article" in str(x.get("@type",""))),{})
    title=str(article.get("headline") or _text(soup.select_one("h1")) or _text(soup.select_one("title"))).strip()
    published=article.get("datePublished") or article.get("dateCreated") or ""
    if not published:
        meta=soup.select_one('meta[property="article:published_time"],meta[name="publishdate"],meta[name="pubdate"]')
        published=meta.get("content","") if meta else ""
    body=article.get("articleBody","")
    if not isinstance(body,str) or not body.strip(): body=_body_from_dom(soup,spec)
    author=article.get("author","")
    if isinstance(author,dict): author=author.get("name","")
    elif isinstance(author,list): author=", ".join(str(x.get("name","")) for x in author if isinstance(x,dict))
    author=str(author or "").strip()
    if author in ("","-"): author=_text(soup.select_one(",".join(spec.author_selectors)))
    tags=article.get("keywords",[])
    if not tags: tags=[_text(x) for x in soup.select(",".join(spec.tag_selectors)) if _text(x)]
    if isinstance(tags,str): tags=[t.strip() for t in tags.split(",") if t.strip()]
    record={"urlhash":url_hash(url,spec.base_url),"url":url,"source":spec.key,"title_raw":title,
            "published_raw":str(published or ""),"content_raw":body,"tag_raw":tags,
            "author_raw":str(author).strip(),"metadata":metadata}
    record["content_hash"]=content_hash(body)
    if not title or not body.strip(): raise ValueError("article_missing_title_or_content")
    return record

def crawl_raw(source:str=DEFAULT_SOURCE,pages:int|None=None,max_articles:int|None=None,
              existing_hashes=None,categories=None):
    """Crawl one source. Returns (records, metrics); metrics always carry the
    source key so a mapped Airflow task is attributable."""
    spec=get_source(source)
    pages=int(pages if pages is not None else source_setting(spec.key,"PAGES",spec.default_pages))
    max_articles=int(max_articles if max_articles is not None else source_setting(spec.key,"MAX_ARTICLES",spec.default_max_articles))
    cats=tuple(categories) if categories else tuple(
        c.strip() for c in str(source_setting(spec.key,"CATEGORIES","") or "").split(",") if c.strip())
    if not cats and spec.key=="cnbc_indonesia" and os.getenv("CNBC_CATEGORY"):
        # Legacy single-category variable: keep honouring it (and the implicit
        # "tech also pulls news" behaviour) so an existing .env is not ignored.
        legacy=os.getenv("CNBC_CATEGORY").strip()
        cats=(legacy,)+(("news",) if legacy=="tech" else ())
    cats=cats or spec.categories
    if not spec.paginates_by_category and len(cats)>1:
        # The configured categories all resolve to the same combined index for
        # this source (e.g. legacy CNBC_CATEGORY=tech plus the implicit "news"),
        # so walking each one would refetch identical pages.
        print(f"[crawl] {spec.key}: listing is a single combined index; collapsing categories {list(cats)} to {list(spec.categories)}")
        cats=spec.categories
    known=existing_hashes or set(); cap=max(0,max_articles)
    session=make_session(); links=[]; seen=set(); new_seen=set(); failed=[]; stats={}
    for cat in cats:
        # Discovery is bounded by what this run can still consume, not by how
        # deep the archive goes: without this a paginating source would fetch
        # thousands of listing pages to feed a cap of `max_articles`.
        needed=max(0,cap-len(new_seen)) if cap else None
        if cap and not needed: break
        try:
            for link in discover_article_links(session,spec,cat,pages,stats,known=known,needed=needed):
                if link not in seen:
                    links.append(link); seen.add(link)
                    if url_hash(link,spec.base_url) not in known: new_seen.add(link)
        except (requests.RequestException,PermissionError) as exc:
            failed.append({"source":spec.key,"category":cat,"error":f"{type(exc).__name__}: {exc}"})
    if not links and failed:
        raise RuntimeError(f"All listing requests failed for {spec.key}: {failed}")
    new=[u for u in links if url_hash(u,spec.base_url) not in known]
    selected=new[:cap] if cap else new
    rows=[]
    for link in selected:
        try: rows.append(scrape_raw(session,link,spec))
        except (requests.RequestException,ValueError,PermissionError) as exc:
            failed.append({"source":spec.key,"url":link,"error":f"{type(exc).__name__}: {exc}"})
        time.sleep(robots_delay(session,spec))
    metrics={"source":spec.key,"categories":list(cats),"pages":pages,
             "pages_walked":stats.get("pages_walked",0),"stop_reasons":stats.get("stop_reasons",{}),
             "links_found":len(links),
             "duplicates_skipped":len(links)-len(new),"detail_attempted":len(selected),
             # extraction_failed counts every problem including listing errors;
             # detail_failed counts only article pages, which is what a
             # selector-drift check must be measured against.
             "detail_failed":sum(1 for f in failed if f.get("url")),
             "extraction_failed":len(failed),"failed":failed[:50]}
    return rows,metrics

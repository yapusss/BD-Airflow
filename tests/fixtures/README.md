# Extraction fixtures

One real article page per source, gzipped, plus `expected.json` describing what
the parser got out of each at capture time.

These are **regression** fixtures. A saved page never changes, so they prove a
parser change still handles each site's real markup. They cannot tell you a
live site has changed — that is what the `pipeline_health` task and
`script.health.assert_crawl_healthy` are for.

Refresh them when a site is known to have changed layout:

```bash
python - <<'PY'
import sys, gzip, json, time
sys.path.insert(0, "dags")
from script import crawler
from script.sources import SOURCES
out = {}
for key, spec in SOURCES.items():
    s = crawler.make_session()
    url = crawler.discover_article_links(s, spec, spec.categories[0], 1, None,
                                         known=set(), needed=1)[0]
    r = s.get(url, timeout=(10, 30)); r.raise_for_status()
    gzip.open(f"tests/fixtures/{key}.html.gz", "wt", encoding="utf-8").write(r.text)
    rec = crawler.scrape_raw(s, url, spec)
    out[key] = {"url": url, "title": rec["title_raw"][:70],
                "content_len": len(rec["content_raw"]), "author": rec["author_raw"][:40],
                "tags": rec["tag_raw"][:4], "published": rec["published_raw"][:30]}
    time.sleep(1)
open("tests/fixtures/expected.json", "w").write(json.dumps(out, indent=2, ensure_ascii=False))
PY
```

Then run the suite and read the diff before committing: a fixture refresh that
makes a previously failing assertion pass is exactly the layout change you
wanted to be told about.

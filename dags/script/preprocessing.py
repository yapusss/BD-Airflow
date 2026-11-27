"""Deterministic Bronze-to-Silver normalization."""
from __future__ import annotations
import re, unicodedata
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

BOILERPLATE=re.compile(r"(?:baca\s+juga|baca\s*:|simak\s+video|advertisement|iklan|berlanggan(?:an)?\s+untuk\s+mendapatkan|langganan\s+sekarang|lanjutkan\s+membaca)",re.I)
def clean_text(value):
    text=unicodedata.normalize("NFKC",value or "").replace("\u200b","").replace("\ufeff","")
    text=re.sub(r"[\t\r\f\v ]+"," ",text); text=re.sub(r"\n\s*\n+","\n\n",text).strip()
    paras=[]
    for para in text.split("\n"):
        sentences=re.split(r"(?<=[.!?])\s+",para.strip())
        kept=[s.strip() for s in sentences if s.strip() and not BOILERPLATE.search(s)]
        if kept: paras.append(" ".join(kept))
    return "\n\n".join(paras)
def parse_published(value):
    if not value:return None
    try: dt=datetime.fromisoformat(value.replace("Z","+00:00"))
    except ValueError:
        try:dt=parsedate_to_datetime(value)
        except (TypeError,ValueError,OverflowError):return None
    if dt.tzinfo is None:dt=dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
def transform_record(raw,version="v1"):
    title=clean_text(raw.get("title_raw")); body=clean_text(raw.get("content_raw"))
    if not raw.get("url"):raise ValueError("missing_url")
    if not title:raise ValueError("missing_title")
    if not body:raise ValueError("missing_content")
    tags=raw.get("tag_raw") or []
    if isinstance(tags,str):tags=re.split(r"[,;|]",tags)
    tags=list(dict.fromkeys(clean_text(x) for x in tags if clean_text(x)))
    issues=[]
    if raw.get("published_raw") and parse_published(raw.get("published_raw")) is None: issues.append("unparseable_published_date")
    return {"urlhash":raw["urlhash"],"url":raw["url"],"source":raw.get("source") or "cnbc_indonesia","title":title,"content_clean":body,
      "published_at":parse_published(raw.get("published_raw")),"tag":tags,
      "author":clean_text(raw.get("author_raw")),"content_hash":raw["content_hash"],
      "preprocessing_version":version,"quality_issues":issues}

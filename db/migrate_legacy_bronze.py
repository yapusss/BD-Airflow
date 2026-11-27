"""Non-destructive import from legacy Bronze table `articles` to `articles_raw`."""
from __future__ import annotations
import hashlib, json, os, sys
from pathlib import Path
from urllib.parse import urljoin,urlparse,urlunparse
import psycopg2
from psycopg2.extras import Json,execute_values
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"dags"))
from script.crawler import canonical_url,url_hash,content_hash,is_cnbc_url

def main():
    conn=psycopg2.connect(host=os.getenv("BRONZE_DB_HOST","localhost"),port=int(os.getenv("BRONZE_DB_PORT","5001")),dbname=os.getenv("BRONZE_DB_NAME","bronze"),user=os.getenv("BRONZE_DB_USER","l1"),password=os.environ["BRONZE_DB_PASSWORD"])
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass('public.articles')")
                if cur.fetchone()[0] is None:
                    print("Legacy table articles not found; nothing to migrate.");return
                cur.execute("SELECT urls,title,content,tag,published_date FROM articles ORDER BY id")
                old=cur.fetchall(); rows=[]
                for url,title,content,tag,published in old:
                    if not url or not title or not content or not is_cnbc_url(url): continue
                    url=canonical_url(url); tags=tag if isinstance(tag,list) else ([x.strip() for x in tag.split(",") if x.strip()] if tag else [])
                    rec={"urlhash":url_hash(url),"url":url,"source":"cnbc_indonesia","title_raw":title,"published_raw":str(published or ""),"content_raw":content,"tag_raw":tags,"author_raw":"","legacy_import":True}
                    rec["content_hash"]=content_hash(content)
                    rows.append((rec["urlhash"],url,rec["source"],title,rec["published_raw"],content,Json(tags),"",Json(rec),rec["content_hash"]))
                if rows:
                    execute_values(cur,"INSERT INTO articles_raw(urlhash,url,source,title_raw,published_raw,content_raw,tag_raw,author_raw,raw_payload,content_hash) VALUES %s ON CONFLICT(urlhash) DO NOTHING",rows)
                    print(f"Legacy rows={len(old)}; valid imported candidates={len(rows)}; inserted={cur.rowcount}. Legacy table retained.")
    finally:conn.close()
if __name__=="__main__":main()

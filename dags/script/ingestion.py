"""Compatibility wrappers; database credentials are read only from environment."""
from script.repository import fetch_raw_hashes,persist_raw_batch

def insert_data(data,urlhash=None):
    """Idempotently insert one raw record through the shared Bronze repository."""
    record=dict(data)
    if urlhash and not record.get("urlhash"):record["urlhash"]=urlhash
    return persist_raw_batch([record])

def select_data(limit=5):
    from script.repository import db
    with db("BRONZE") as conn,conn.cursor() as cur:
        cur.execute("SELECT urlhash,url,title_raw FROM articles_raw ORDER BY crawled_at LIMIT %s",(limit,))
        return [{"urlhash":r[0],"url":r[1],"title":r[2]} for r in cur.fetchall()]

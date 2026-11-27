-- Optional, repeatable copy from the old `articles` table. It never drops it.
CREATE EXTENSION IF NOT EXISTS pgcrypto;
DO $$
BEGIN
  IF to_regclass('public.articles_raw_legacy') IS NOT NULL THEN
    EXECUTE $copy_raw$
      INSERT INTO articles_raw(urlhash,url,source,title_raw,published_raw,content_raw,tag_raw,author_raw,raw_payload,content_hash)
      SELECT DISTINCT ON (md5(regexp_replace(regexp_replace(trim(url),'[?#].*$',''),'/+$','')))
        md5(regexp_replace(regexp_replace(trim(url),'[?#].*$',''),'/+$','')),
        regexp_replace(regexp_replace(trim(url),'[?#].*$',''),'/+$',''),COALESCE(source,'cnbc_indonesia'),
        COALESCE(title,''),published_date::text,COALESCE(content_raw,''),
        CASE WHEN tag IS NULL OR trim(tag)='' THEN '[]'::jsonb ELSE to_jsonb(string_to_array(tag,',')) END,
        COALESCE(author,''),COALESCE(raw_payload,jsonb_build_object('legacy_import',true,'url',url,'title',title,'content',content_raw)),
        encode(digest(COALESCE(content_raw,''),'sha256'),'hex')
      FROM articles_raw_legacy
      WHERE url IS NOT NULL AND title IS NOT NULL AND content_raw IS NOT NULL
        AND lower(split_part(trim(url), '/', 3)) IN ('www.cnbcindonesia.com','cnbcindonesia.com')
      ORDER BY md5(regexp_replace(regexp_replace(trim(url),'[?#].*$',''),'/+$','')),crawled_at
      ON CONFLICT(urlhash) DO NOTHING
    $copy_raw$;
  END IF;
  IF to_regclass('public.articles') IS NOT NULL THEN
    EXECUTE $copy$
      INSERT INTO articles_raw
        (urlhash,url,source,title_raw,published_raw,content_raw,tag_raw,author_raw,raw_payload,content_hash)
      SELECT DISTINCT ON (md5(regexp_replace(regexp_replace(trim(urls),'[?#].*$',''),'/+$','')))
        md5(regexp_replace(regexp_replace(trim(urls),'[?#].*$',''),'/+$','')),
        regexp_replace(regexp_replace(trim(urls),'[?#].*$',''),'/+$',''),
        'cnbc_indonesia', title, published_date::text, content,
        to_jsonb(string_to_array(COALESCE(tag,''),',')), '',
        jsonb_build_object('legacy_import',true,'url',urls,'title',title,'content',content,
                           'tag',tag,'published_date',published_date),
        encode(digest(content,'sha256'),'hex')
      FROM articles
      WHERE urls IS NOT NULL AND title IS NOT NULL AND content IS NOT NULL
        AND lower(split_part(trim(urls), '/', 3)) IN ('www.cnbcindonesia.com','cnbcindonesia.com')
      ORDER BY md5(regexp_replace(regexp_replace(trim(urls),'[?#].*$',''),'/+$','')), id
      ON CONFLICT(urlhash) DO NOTHING
    $copy$;
  END IF;
END $$;

"""Materialize reproducible JSON/CSV reports and charts from Gold."""
from __future__ import annotations
import csv,json,os
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path
from script.repository import fetch_report_rows,primary_model_prefix

def _is_primary(model_name,prefix):
    return model_name.startswith(prefix) if prefix.endswith(":") else model_name==prefix

def shadow_comparison(rows,primary_prefix,shadow_model):
    """Agreement between the production analysis and the shadow model on the
    article versions both have analysed (latest row per model and version)."""
    def latest(pred):
        out={}
        for r in rows:
            if pred(r["model_name"]): out[(r["urlhash"],r["content_hash"])]=r
        return out
    prod=latest(lambda m:_is_primary(m,primary_prefix)); shadow=latest(lambda m:m==shadow_model)
    both=sorted(set(prod)&set(shadow))
    result={"model_name":shadow_model,"shadow_rows":len(shadow),"compared":len(both)}
    if not both: return result
    def jaccard(a,b):
        a,b=set(a or []),set(b or []); return len(a&b)/len(a|b) if a|b else 1.0
    pairs=[(prod[k],shadow[k]) for k in both]
    topic_names=sorted({t for p,s in pairs for t in (p["topics"] or [])+(s["topics"] or [])})
    per_topic={}
    for t in topic_names:
        tp=sum(t in (p["topics"] or []) and t in (s["topics"] or []) for p,s in pairs)
        fp=sum(t not in (p["topics"] or []) and t in (s["topics"] or []) for p,s in pairs)
        fn=sum(t in (p["topics"] or []) and t not in (s["topics"] or []) for p,s in pairs)
        per_topic[t]={"f1_vs_production":round(2*tp/(2*tp+fp+fn),3) if tp+fp+fn else None,"production":tp+fn,"shadow":tp+fp}
    confusion=Counter(f"{p['sentiment']}->{s['sentiment']}" for p,s in pairs)
    result.update({
        "sentiment_agreement":round(sum(p["sentiment"]==s["sentiment"] for p,s in pairs)/len(pairs),3),
        "sentiment_confusion_production_to_shadow":dict(confusion.most_common()),
        "topic_exact_match":round(sum(set(p["topics"] or [])==set(s["topics"] or []) for p,s in pairs)/len(pairs),3),
        "topic_jaccard_mean":round(sum(jaccard(p["topics"],s["topics"]) for p,s in pairs)/len(pairs),3),
        "topics":per_topic,
        "shadow_needs_review_ratio":round(sum(bool(s.get("needs_review")) for _,s in pairs)/len(pairs),3),
    })
    return result

def build_report(output:Path):
    output.mkdir(parents=True,exist_ok=True); all_rows=fetch_report_rows()
    prefix=primary_model_prefix()
    # The report describes production only; a shadow model's rows are compared
    # separately below instead of being counted twice.
    rows=[r for r in all_rows if _is_primary(r["model_name"],prefix)]
    topics=Counter(); sentiments=Counter(); days=Counter(); sources=Counter(); source_sentiment={}
    models=Counter(row["model_name"] for row in rows)
    for row in rows:
        topics.update(row["topics"] or []); sentiments[row["sentiment"]]+=1
        key=row.get("source") or "unknown"; sources[key]+=1
        source_sentiment.setdefault(key,Counter())[row["sentiment"]]+=1
        if row["published_at"]:days[str(row["published_at"].date())]+=1
    mode=("no_data" if not rows else "local_keyword_mock_v1" if set(models)=={"local_keyword_mock_v1"}
          else "groq_api" if all(name.startswith("groq:") for name in models)
          else "local_nlp" if all(name.startswith("nlp:") for name in models) else "mixed")
    shadow=None
    if os.getenv("AI_SHADOW_MODE","").strip().lower()=="local_nlp":
        shadow=shadow_comparison(all_rows,prefix,os.getenv("NLP_MODEL_NAME","nlp:local-v1"))
    report={"generated_at_utc":datetime.now(timezone.utc).isoformat(),"sample_size":len(rows),"mode":mode,
      "models":dict(models),
      "date_from":min(days) if days else None,"date_to":max(days) if days else None,
      "taxonomy_version":"v1","topics":dict(topics.most_common()),"sentiment":dict(sentiments),"daily_counts":dict(sorted(days.items())),
      "sources":dict(sources.most_common()),"sentiment_by_source":{k:dict(v) for k,v in sorted(source_sentiment.items())},
      "shadow":shadow}
    (output/"analysis_report.json").write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    with (output/"topic_counts.csv").open("w",newline="",encoding="utf-8-sig") as f:
        w=csv.writer(f);w.writerow(["topic","article_count"]);w.writerows(topics.most_common())
    with (output/"source_counts.csv").open("w",newline="",encoding="utf-8-sig") as f:
        w=csv.writer(f);w.writerow(["source","article_count"]);w.writerows(sources.most_common())
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        fig,axes=plt.subplots(1,3,figsize=(15,5))
        if topics: axes[0].bar(list(dict(topics.most_common(10))),list(dict(topics.most_common(10)).values()));axes[0].tick_params(axis="x",rotation=45)
        axes[0].set_title(f"Topik (n={len(rows)})"); axes[1].bar(list(sentiments),list(sentiments.values()));axes[1].set_title("Sentimen")
        if days: axes[2].plot(list(sorted(days)),list(dict(sorted(days.items())).values()),marker="o");axes[2].tick_params(axis="x",rotation=45)
        axes[2].set_title("Berita per tanggal publikasi")
        fig.tight_layout();fig.savefig(output/"analysis_overview.png",dpi=150);plt.close(fig)
    except ImportError: pass
    return {"output_dir":str(output),"sample_size":len(rows),"sources":dict(sources),"files":["analysis_report.json","topic_counts.csv","source_counts.csv"]+( ["analysis_overview.png"] if (output/"analysis_overview.png").exists() else [])}

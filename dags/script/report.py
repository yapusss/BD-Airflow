"""Materialize reproducible JSON/CSV reports and charts from Gold."""
from __future__ import annotations
import csv,json
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path
from script.repository import fetch_report_rows

def build_report(output:Path):
    output.mkdir(parents=True,exist_ok=True); rows=fetch_report_rows()
    topics=Counter(); sentiments=Counter(); days=Counter(); sources=Counter(); source_sentiment={}
    models=Counter(row["model_name"] for row in rows)
    for row in rows:
        topics.update(row["topics"] or []); sentiments[row["sentiment"]]+=1
        key=row.get("source") or "unknown"; sources[key]+=1
        source_sentiment.setdefault(key,Counter())[row["sentiment"]]+=1
        if row["published_at"]:days[str(row["published_at"].date())]+=1
    mode="no_data" if not rows else "local_keyword_mock_v1" if set(models)=={"local_keyword_mock_v1"} else "groq_api" if all(name.startswith("groq:") for name in models) else "mixed"
    report={"generated_at_utc":datetime.now(timezone.utc).isoformat(),"sample_size":len(rows),"mode":mode,
      "models":dict(models),
      "date_from":min(days) if days else None,"date_to":max(days) if days else None,
      "taxonomy_version":"v1","topics":dict(topics.most_common()),"sentiment":dict(sentiments),"daily_counts":dict(sorted(days.items())),
      "sources":dict(sources.most_common()),"sentiment_by_source":{k:dict(v) for k,v in sorted(source_sentiment.items())}}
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

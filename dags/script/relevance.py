"""Versioned, explainable keyword classifier for AI relevance."""
import re
RELEVANCE_VERSION="keyword_v1"
PATTERNS={
 "ai":re.compile(r"\bAI\b|artificial intelligence|kecerdasan buatan",re.I),
 "generative_ai":re.compile(r"generative AI|AI generatif|gen ?AI",re.I),
 "machine_learning":re.compile(r"machine learning|pembelajaran mesin",re.I),
 "deep_learning_llm":re.compile(r"deep learning|large language model|\bLLM\b",re.I),
 "products_companies":re.compile(r"ChatGPT|OpenAI|Gemini AI|Anthropic|Copilot AI",re.I),
 "neural_network":re.compile(r"neural network|jaringan saraf",re.I),
}
def classify_ai_relevance(record):
    title=record.get("title",""); body=record.get("content_clean","")
    title_hits=[k for k,p in PATTERNS.items() if p.search(title)]
    body_hits=[k for k,p in PATTERNS.items() if p.search(body)]
    return {"is_ai_relevant":bool(title_hits) or len(body_hits)>=2,
            "relevance_signals":{"version":RELEVANCE_VERSION,"title":title_hits,"body":body_hits}}

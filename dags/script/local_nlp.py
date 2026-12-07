"""Local NLP adapter: replaces the Groq analysis with models that run on the
worker's CPU, offline, at no per-article cost.

Produces exactly the dict `_groq_analyze` produces (and passes the same
`_validate_result`), so Gold, the report and Tableau need no schema change.

    topics, sentiment   fine-tuned IndoBERT, one encoder with two heads
                        (artefact `nlp-topic-sentiment-v1`, trained in
                        notebooks/train_nlp_models_colab.ipynb)
    entities            public NER model `cahya/bert-base-indonesian-NER`
                        mapped to our six types, plus a gazetteer for
                        products/events/laws and a clean-up filter. The
                        student NER trained on its labels scored lower than
                        the teacher itself (F1 0.58 vs teacher), so the
                        teacher is used directly until human-corrected data
                        exists.
    summary             extractive: the article's lead sentences
    needs_review        low sentiment confidence or a topic near its threshold

Model files live in a read-only volume (NLP_MODEL_DIR). torch/transformers
are imported lazily, so importing this module costs nothing in mock/api mode
and the pure helpers below are testable without them.
"""
from __future__ import annotations

import json
import os
import re
import threading
import time
from pathlib import Path

TOPICS = ["generative_ai", "machine_learning", "ai_business", "ai_infrastructure", "ai_policy_safety", "other_ai"]
SENTIMENTS = ["positive", "negative", "neutral"]
ENTITY_TYPES = ["PERSON", "ORG", "LOCATION", "PRODUCT", "EVENT", "LAW"]
ENTITY_TYPE_OUT = {"PERSON": "person", "ORG": "organization", "LOCATION": "location",
                   "PRODUCT": "product", "EVENT": "event", "LAW": "law"}
TEACHER_MAP = {"PER": "PERSON", "ORG": "ORG", "GPE": "LOCATION", "LOC": "LOCATION", "FAC": "LOCATION",
               "PRD": "PRODUCT", "EVT": "EVENT", "LAW": "LAW"}
GENERIC_TERMS = {
    "ai", "a.i.", "artificial intelligence", "kecerdasan buatan", "kecerdasan artifisial", "ai generatif",
    "generative ai", "genai", "gen ai", "machine learning", "deep learning", "llm", "large language model",
    "cloud", "cloud computing", "data center", "pusat data", "chip", "chips", "cip", "chatbot", "internet",
    "shadow ai", "agentic ai", "ai agent", "robot", "ipo", "search", "forum", "5g", "4g", "wifi", "wi-fi",
    "app", "aplikasi", "centre", "center", "smartphone", "ponsel", "hp", "gpu", "cpu", "server", "software",
    "perangkat lunak", "platform", "startup", "pemerintah", "perusahaan",
}
SEED_GAZETTEER = {
    "PRODUCT": ["ChatGPT", "GPT-4", "GPT-4o", "GPT-5", "Gemini", "Gemini Pro", "Gemini Nano", "Claude", "Claude Code",
                "Copilot", "Microsoft Copilot", "GitHub Copilot", "Llama", "Meta AI", "Grok", "DeepSeek", "Qwen",
                "Mistral", "Sora", "DALL-E", "Midjourney", "Stable Diffusion", "Perplexity", "Siri", "Alexa", "Bard",
                "Bing", "Apple Intelligence", "Galaxy AI", "Vertex AI", "Amazon Bedrock", "Azure", "AWS",
                "Google Cloud", "H100", "H200", "B200", "Blackwell", "GB200", "CUDA", "Snapdragon", "TPU", "Trainium",
                "Android", "iOS", "iPhone", "WhatsApp", "Instagram", "TikTok", "YouTube", "QRIS", "Starlink"],
    "EVENT": ["Google I/O", "WWDC", "CES", "GTC", "Computex", "MWC", "Web Summit", "AI Summit", "KTT G20",
              "KTT ASEAN", "Harbolnas"],
    "LAW": ["UU PDP", "UU ITE", "EU AI Act", "AI Act", "GDPR", "UU Pelindungan Data Pribadi"],
}
MAX_TEXT_CHARS = 16000
MAX_TEACHER_TOKENS = 500
TOKEN_RE = re.compile(r"\w+(?:[-.]\w+)*|[^\w\s]")


# ------------------------------------------------------------------ config

def model_dir() -> Path:
    return Path(os.getenv("NLP_MODEL_DIR", "/opt/airflow/models"))


def model_name() -> str:
    return os.getenv("NLP_MODEL_NAME", "nlp:local-v1")


def _env_float(name, default):
    try:
        return float(os.getenv(name, "") or default)
    except ValueError:
        return default


# ------------------------------------------------------------------ pure helpers

def article_text(row) -> str:
    return f"{(row.get('title') or '').strip()}\n\n{(row.get('content_clean') or '').strip()}"[:MAX_TEXT_CHARS]


def extractive_summary(text, max_sentences=2, max_chars=300) -> str:
    """Lead sentences without the dateline ("Jakarta, CNBC Indonesia - ")."""
    body = re.sub(r"^(?:[A-Z][\w ]{0,30}?(?:,\s*[A-Za-z][A-Za-z ]{1,24}?)?(?:\s+[-–—]+|[-–—]+\s)\s*)+", "", (text or "").strip())
    sentences = [s.strip() for s in re.split(r'(?<=[.!?])\s+(?=[A-Z"“])', body) if len(s.strip()) > 20]
    out = ""
    for s in sentences[:max_sentences]:
        if out and len(out) + len(s) + 1 > max_chars:
            break
        out = (out + " " + s).strip()
    return out[:max_chars]


def chunk_text(text, max_chars=1200):
    """Sentence-aligned pieces of at most max_chars, each with its start offset."""
    pieces = []
    for m in re.finditer(r"[^\n]+", text):
        for s in re.finditer(r"[^.!?]+(?:[.!?]+|$)", m.group()):
            if s.group().strip():
                pieces.append((m.start() + s.start(), m.start() + s.end()))
    chunks, cur = [], None
    for s, e in pieces:
        if cur and e - cur[0] <= max_chars:
            cur[1] = e
        else:
            if cur:
                chunks.append(tuple(cur))
            cur = [s, e]
    if cur:
        chunks.append(tuple(cur))
    out = []
    for s, e in chunks:
        while e - s > max_chars:
            cut = text.rfind(" ", s, s + max_chars)
            cut = cut if cut > s else s + max_chars
            out.append((s, cut))
            s = cut
        out.append((s, e))
    return [(s, text[s:e]) for s, e in out if text[s:e].strip()]


def fit_to_tokens(offset, chunk, count_tokens, max_tokens=MAX_TEACHER_TOKENS):
    """Split a piece at the space nearest its middle until it fits the model.
    Characters are not enough: digits, URLs and symbols cost many tokens."""
    if len(chunk) < 20 or count_tokens(chunk) <= max_tokens:
        return [(offset, chunk)]
    mid = len(chunk) // 2
    cut = chunk.rfind(" ", 0, mid)
    cut = cut if cut > 0 else mid
    return (fit_to_tokens(offset, chunk[:cut], count_tokens, max_tokens)
            + fit_to_tokens(offset + cut, chunk[cut:], count_tokens, max_tokens))


def find_spans(text, mentions):
    out = []
    for m in mentions:
        pattern = re.compile(r"(?<!\w)" + re.escape(m["text"]) + r"(?!\w)")
        out += [{"start": h.start(), "end": h.end(), "type": m["type"], "text": h.group(), "src": "gazetteer"}
                for h in pattern.finditer(text)]
    return out


def merge_spans(gazetteer_spans, teacher_spans):
    """Longest span wins; on equal length the gazetteer (curated type) wins."""
    cands = [(s, 0) for s in gazetteer_spans] + [(s, 1) for s in teacher_spans]
    taken = []
    for s, _ in sorted(cands, key=lambda x: (-(x[0]["end"] - x[0]["start"]), x[1], x[0]["start"])):
        if not any(s["start"] < t["end"] and t["start"] < s["end"] for t in taken):
            taken.append(s)
    return sorted(taken, key=lambda s: s["start"])


def clean_entity_text(name, gazetteer_names=frozenset()):
    """Normalise one predicted entity, or None to drop it.

    The teacher sometimes swallows a lowercase descriptor ("raksasa teknologi
    Nvidia") or tags a common noun ("chip", "centre"). Leading lowercase
    words are trimmed; what is left must start with an uppercase letter or a
    digit unless it is a known gazetteer name ("iPhone", "iOS")."""
    name = re.sub(r"\s+", " ", (name or "").strip(" ,.;:\"'“”"))
    if name.count("(") != name.count(")"):      # "AI) canggih": span cut through a bracket
        name = re.sub(r"\s+", " ", re.sub(r"[()]", " ", name)).strip()
    if name in gazetteer_names:
        return name
    words = name.split(" ")
    while words and words[0][:1].islower() and words[0] not in gazetteer_names:
        words.pop(0)
    name = " ".join(words)
    if len(name) < 2 or name.lower() in GENERIC_TERMS or len(words) > 8:
        return None
    # Title-cased headline words ("Chip Terlarang") look like names to the
    # model; a "name" that starts with a generic term is not one.
    if words[0].lower() in GENERIC_TERMS and words[0] not in gazetteer_names:
        return None
    if not (name[0].isupper() or name[0].isdigit()) and words[0] not in gazetteer_names:
        return None
    return name


def finalize_entities(spans, gazetteer_names=frozenset(), limit=20):
    """Gold contract entities: cleaned, deduplicated case-insensitively in
    order of first mention, capped at `limit`."""
    out, seen = [], set()
    for s in spans:
        name = clean_entity_text(s["text"], gazetteer_names)
        if not name or name.casefold() in seen:
            continue
        seen.add(name.casefold())
        out.append({"name": name, "type": ENTITY_TYPE_OUT[s["type"]]})
        if len(out) >= limit:
            break
    return out


def select_topics(probs, thresholds, floor=0.4, max_topics=0):
    """Topics above max(per-topic threshold, floor). The thresholds were tuned
    on a 29-article validation split and came out as low as 0.15, which made
    the model over-predict; the floor guards against that. `max_topics` > 0
    keeps only the most probable ones. `other_ai` is the catch-all: used only
    when nothing else qualifies. Order follows TOPICS."""
    chosen = [t for t in TOPICS if t != "other_ai" and probs[t] >= max(thresholds.get(t, 0.5), floor)]
    if max_topics > 0 and len(chosen) > max_topics:
        keep = set(sorted(chosen, key=lambda t: probs[t], reverse=True)[:max_topics])
        chosen = [t for t in chosen if t in keep]
    return chosen or ["other_ai"]


def topic_thresholds(base, override=""):
    """Per-topic thresholds from thresholds.json, overridden by the JSON object
    in NLP_TOPIC_THRESHOLDS (tuned in notebooks/tune_topics_colab.ipynb).
    A malformed override raises: silently ignoring it would hide a bad deploy."""
    out = dict(base)
    if not (override or "").strip():
        return out
    try:
        extra = json.loads(override)
    except ValueError as exc:
        raise ValueError(f"NLP_TOPIC_THRESHOLDS is not valid JSON: {exc}") from exc
    if not isinstance(extra, dict):
        raise ValueError("NLP_TOPIC_THRESHOLDS must be a JSON object")
    for topic, value in extra.items():
        if topic not in TOPICS or isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 1:
            raise ValueError(f"NLP_TOPIC_THRESHOLDS: bad entry {topic!r}: {value!r}")
        out[topic] = float(value)
    return out


def _env_int(name, default):
    try:
        return int(os.getenv(name, "") or default)
    except ValueError:
        return default


def needs_review(topic_probs, sent_probs, thresholds, floor=0.4, confidence=0.6, margin=0.1, scope="all"):
    """True when the model is unsure. scope "all": any topic within `margin`
    of its threshold (either side); scope "chosen": only a chosen topic that
    cleared its threshold by less than `margin`. Tuned in
    notebooks/tune_thresholds_colab.ipynb (NLP project)."""
    if max(sent_probs.values()) < confidence:
        return True
    th = {t: max(thresholds.get(t, 0.5), floor) for t in TOPICS if t != "other_ai"}
    if scope == "chosen":
        return any(th[t] <= topic_probs[t] < th[t] + margin for t in th)
    return any(abs(topic_probs[t] - th[t]) < margin for t in th)


def build_gazetteer(extra_path=None):
    gaz = {n: t for t, names in SEED_GAZETTEER.items() for n in names}
    if extra_path and Path(extra_path).exists():
        for t, names in json.loads(Path(extra_path).read_text(encoding="utf-8")).items():
            if t in ENTITY_TYPES:
                gaz.update({n: t for n in names})
    return {n: t for n, t in gaz.items() if len(n) >= 2 and n.lower() not in GENERIC_TERMS}


# ------------------------------------------------------------------ models

_MODELS = None
_LOCK = threading.Lock()


def _load():
    """Load once per worker process. Airflow runs each task in a fresh
    process, so this is paid once per task, not per article."""
    global _MODELS
    with _LOCK:
        if _MODELS is not None:
            return _MODELS
        os.environ.setdefault("HF_HUB_OFFLINE", "1")
        os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")
        import torch
        from torch import nn
        from transformers import AutoModel, AutoTokenizer, pipeline

        torch.set_num_threads(max(1, int(os.getenv("NLP_TORCH_THREADS", "2") or 2)))
        root = model_dir()
        ts_dir = root / os.getenv("NLP_TOPIC_SENTIMENT_DIR", "nlp-topic-sentiment-v1")
        ner_dir = root / os.getenv("NLP_NER_TEACHER_DIR", "cahya-bert-base-indonesian-NER")
        for p in (ts_dir / "encoder", ts_dir / "heads.pt", ner_dir):
            if not p.exists():
                raise RuntimeError(f"NLP model file missing: {p} (see README, 'Model NLP lokal')")

        class TopicSentimentModel(nn.Module):
            def __init__(self, encoder_dir):
                super().__init__()
                self.encoder = AutoModel.from_pretrained(encoder_dir)
                h = self.encoder.config.hidden_size
                self.topic_head = nn.Linear(h, len(TOPICS))
                self.sent_head = nn.Linear(h, len(SENTIMENTS))

            def forward(self, input_ids, attention_mask):
                cls = self.encoder(input_ids=input_ids, attention_mask=attention_mask).last_hidden_state[:, 0]
                return self.topic_head(cls), self.sent_head(cls)

        labels = json.loads((ts_dir / "label_map.json").read_text())
        if labels.get("topics") != TOPICS or labels.get("sentiments") != SENTIMENTS:
            raise RuntimeError(f"Label map in {ts_dir} does not match taxonomy v1: {labels}")
        ts = TopicSentimentModel(str(ts_dir / "encoder"))
        heads = torch.load(ts_dir / "heads.pt", map_location="cpu")
        ts.topic_head.load_state_dict(heads["topic_head"])
        ts.sent_head.load_state_dict(heads["sent_head"])
        ts.eval()
        cfg = json.loads((ts_dir / "thresholds.json").read_text())
        gaz = build_gazetteer(root / "gazetteer.json")
        _MODELS = {
            "torch": torch,
            "ts": ts,
            "ts_tok": AutoTokenizer.from_pretrained(str(ts_dir / "encoder")),
            "ts_max_len": json.loads((ts_dir / "inference_config.json").read_text()).get("max_length", 512)
                          if (ts_dir / "inference_config.json").exists() else 512,
            "ner": pipeline("token-classification", model=str(ner_dir), aggregation_strategy="first", device=-1),
            "thresholds": topic_thresholds(cfg.get("topics", {}), os.getenv("NLP_TOPIC_THRESHOLDS", "")),
            "max_topics": _env_int("NLP_MAX_TOPICS", 0),
            "confidence": _env_float("MODEL_CONFIDENCE_THRESHOLD", cfg.get("confidence_threshold", 0.6)),
            "margin": _env_float("NLP_REVIEW_MARGIN", cfg.get("near_threshold_margin", 0.1)),
            "margin_scope": (os.getenv("NLP_REVIEW_MARGIN_SCOPE", "all") or "all").strip().lower(),
            "gaz_mentions": [{"text": n, "type": t} for n, t in gaz.items()],
            "gaz_names": frozenset(gaz),
        }
        return _MODELS


def _teacher_spans(m, text):
    tok = m["ner"].tokenizer
    count = lambda s: len(tok(s, add_special_tokens=False)["input_ids"])
    chunks = [p for off, c in chunk_text(text) for p in fit_to_tokens(off, c, count)]
    if not chunks:
        return []
    min_score = _env_float("NLP_NER_MIN_SCORE", 0.6)
    out = []
    for (offset, _), ents in zip(chunks, m["ner"]([c for _, c in chunks], batch_size=8)):
        for e in ents:
            typ = TEACHER_MAP.get(e["entity_group"])
            if typ and e["score"] >= min_score:
                out.append({"start": offset + e["start"], "end": offset + e["end"], "type": typ,
                            "text": text[offset + e["start"]:offset + e["end"]], "src": "teacher"})
    return out


def local_model_analyze(row):
    """One Silver row in, one Gold record out (same shape as _groq_analyze)."""
    from script.analysis import _analysis_version, _validate_result

    m = _load()
    torch = m["torch"]
    text = article_text(row)
    enc = m["ts_tok"](text, truncation=True, max_length=m["ts_max_len"], return_tensors="pt")
    with torch.no_grad():
        t_logits, s_logits = m["ts"](enc["input_ids"], enc["attention_mask"])
    topic_probs = dict(zip(TOPICS, t_logits.sigmoid()[0].tolist()))
    sent_probs = dict(zip(SENTIMENTS, s_logits.softmax(-1)[0].tolist()))
    floor = _env_float("NLP_TOPIC_MIN_THRESHOLD", 0.4)

    spans = merge_spans(find_spans(text, m["gaz_mentions"]), _teacher_spans(m, text))
    result = _validate_result({
        "topics": select_topics(topic_probs, m["thresholds"], floor, m["max_topics"]),
        "sentiment": max(sent_probs, key=sent_probs.get),
        "entities": finalize_entities(spans, m["gaz_names"], int(os.getenv("NLP_MAX_ENTITIES", "20") or 20)),
        "summary": extractive_summary(row.get("content_clean") or "") or (row.get("title") or ""),
        "needs_review": needs_review(topic_probs, sent_probs, m["thresholds"], floor, m["confidence"], m["margin"],
                                     m["margin_scope"]),
    })
    return {"urlhash": row["urlhash"], "content_hash": row["content_hash"], "source": row.get("source"),
            "published_at": row.get("published_at"), "analysis_version": _analysis_version(),
            "model_name": model_name(), "taxonomy_version": os.getenv("TAXONOMY_VERSION", "v1"),
            **result, "input_tokens": 0, "output_tokens": 0, "estimated_cost_usd": 0}


def analyze_rows(rows, deadline_s=None):
    """Analyse rows one by one; never raises for a single bad article.
    Stops early (leaving the rest for the next run) once `deadline_s` seconds
    have passed, so a slow CPU cannot push the task past its timeout."""
    done, failures, start = [], [], time.monotonic()
    if rows:
        _load()   # a missing/broken model fails the whole batch once, not every row
    for row in rows:
        if deadline_s and time.monotonic() - start > deadline_s:
            break
        try:
            done.append(local_model_analyze(row))
        except Exception as exc:
            failures.append({"urlhash": row["urlhash"], "content_hash": row["content_hash"], "error": str(exc)})
    return done, failures

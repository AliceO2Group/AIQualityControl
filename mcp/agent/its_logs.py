"""
BM25 search over the past ITS on-call forms, for the `fetch_logs` tool of mcp_sever.py.

Reads only the files written on the host by
evals_phoenix/datasets/reported-before-its/export_its_logs.py (never MariaDB: the server runs in the LibreChat
container). Standard library only, since the container has no numpy/pandas. The BM25 and the tokenizer are copies of
its_retrieval.Bm25Index and its_retrieval.make_tokenizer() (k1=1.5, b=0.75, numbers and single letters dropped).
"""

import json
import math
import re
from collections import Counter
from functools import cache
from pathlib import Path

DATA_DIR = Path(__file__).parent / "evals_phoenix" / "datasets" / "reported-before-its" / "generated"
LOGS_FILE = DATA_DIR / "its_logs.jsonl"
CATEGORIES_JSON = DATA_DIR / "its_categories.json"
LOG_URL = "https://ali-bookkeeping.cern.ch/?page=log-detail&id={}"
THREAD_CHARS = 3000  # per form in the tool result
NEWEST_MIN_SCORE = 0.5  # order="newest": only hits scoring at least this fraction of the best one

K1, B = 1.5, 0.75
_TOKEN = re.compile(r"[a-z0-9_]+")
_PLURAL_S = re.compile(r"(?<=[a-z0-9])\(s\)")
_ESCAPE = re.compile(r"\\[nrt]")


def tokens(text: str) -> list[str]:
    """its_retrieval.make_tokenizer() with its defaults (drop_numbers="all", stem=False)."""
    text = _ESCAPE.sub(" ", str(text).lower()).replace("\\", "")
    out = [w.strip("_") for w in _TOKEN.findall(_PLURAL_S.sub("", text))]
    return [w for w in out if not w.isdigit() and len(w) >= 2]


def load_categories() -> list[dict]:
    """[{id, doc_section}], or [] before the first export (the tool then has no category filter)."""
    return json.loads(CATEGORIES_JSON.read_text()) if CATEGORIES_JSON.exists() else []


@cache
def _index():
    if not LOGS_FILE.exists():
        raise FileNotFoundError(f"{LOGS_FILE.name} is missing: run export_its_logs.py on the host first")
    forms = [json.loads(line) for line in LOGS_FILE.read_text().splitlines()]
    docs = [Counter(tokens(f["thread"])) for f in forms]
    dl = [sum(d.values()) for d in docs]
    df = Counter(w for d in docs for w in d)
    idf = {w: math.log(1 + (len(docs) - c + 0.5) / (c + 0.5)) for w, c in df.items()}
    return forms, docs, dl, sum(dl) / len(dl), idf


def bm25_scores(query: str) -> tuple[list[float], list[str], list[str]]:
    """-> (score per form, query words used, query words found in no form)."""
    _, docs, dl, avgdl, idf = _index()
    words = list(dict.fromkeys(tokens(query)))
    used = [w for w in words if w in idf]
    scores = [sum(idf[w] * d[w] * (K1 + 1) / (d[w] + K1 * (1 - B + B * n / avgdl)) for w in used if w in d)
              for d, n in zip(docs, dl)]
    return scores, used, [w for w in words if w not in idf]


def search(query: str = "", category: str | None = None, order: str = "relevance", k: int = 5) -> dict:
    forms, *_ = _index()
    scores, used, ignored = bm25_scores(query)
    hits = [(s, f) for s, f in zip(scores, forms) if category is None or category in f["categories"]]
    if used:
        hits = [(s, f) for s, f in hits if s > 0]
    # Best first; ties (and a query with no usable words) newest first, like Bm25Index.rank.
    hits.sort(key=lambda h: (h[0], h[1]["created_at"]), reverse=True)
    if order == "newest" and hits:
        top = hits[0][0]
        hits = sorted([h for h in hits if h[0] >= NEWEST_MIN_SCORE * top], key=lambda h: h[1]["created_at"], reverse=True)
    results = [{**{key: f[key] for key in ("log_id", "created_at", "title", "beam_mode", "run_numbers", "categories",
                                          "primary_category", "outcome")},
                "score": round(s, 2), "url": LOG_URL.format(f["log_id"]),
                "thread": f["thread"] if len(f["thread"]) <= THREAD_CHARS else f["thread"][:THREAD_CHARS] + " [truncated]"}
               for s, f in hits[:k]]
    return {"results": results, "matches": len(hits), "ignored_words": ignored,
            "data_until": max(f["created_at"] for f in forms)}

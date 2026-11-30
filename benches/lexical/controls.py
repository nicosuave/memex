"""Literal verification, date filters and fixed query routing on the common pool."""

import re
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from math import log, sqrt

from scoring import blend, identifiers, words


def literal_scores(query, records, corpus):
    texts = [r["text"].casefold() for r in records]
    grams = defaultdict(set)
    for i, text in enumerate(texts):
        for pos in range(len(text) - 2):
            grams[text[pos : pos + 3]].add(i)
    verified = [0.0] * len(records)
    for value in identifiers(query.casefold()):
        keys = {value[p : p + 3] for p in range(len(value) - 2)}
        candidates = (
            set.intersection(*(grams[key] for key in keys))
            if keys
            else range(len(records))
        )
        hits = {i for i in candidates if value in texts[i]}
        assert hits == {i for i, text in enumerate(texts) if value in text}
        for i in hits:
            verified[i] += corpus.idf(value)
    return verified


def add_controls(arms, case, records, corpus):
    query = case["query"]
    base = arms["lucene"]
    verified = literal_scores(query, records, corpus)
    arms["trigram-verified"] = blend((0.6, base), (0.4, verified))
    qw = Counter(words(query))
    unigram, pivoted, mixed = [], [], []
    for r in records:
        tokens = words(r["text"])
        windows = [tokens[j : j + 200] for j in range(0, max(1, len(tokens) - 199), 25)]
        windows.append(tokens[-200:])
        unigram.append(max(corpus.ql(qw, Counter(w), len(w)) for w in windows))
        weights = {t: w * corpus.idf(t) for t, w in qw.items()}
        values = []
        for w in windows:
            counts = Counter(w)
            counts = {t: 1 + log(f) for t, f in counts.items()}
            cosine_norm = sqrt(sum(f * f for f in counts.values()))
            values.append(
                sum(v * counts.get(t, 0) for t, v in weights.items())
                / (0.8 * sqrt(200) + 0.2 * cosine_norm)
            )
        pivoted.append(max(values))
        sentences = [words(z) for z in re.split(r"[.!?]\s+|\n", r["text"])]
        scores = sorted(
            (corpus.bm25(qw, Counter(z), len(z)) for z in sentences), reverse=True
        )
        mixed.append(sum(scores[:2]))
    arms["passage-dirichlet"] = unigram
    arms["passage-pivoted-cosine"] = pivoted
    arms["global-two-sentences"] = blend((0.5, base), (0.5, mixed))
    technical = bool(re.search(r"\w[/.#:_=-]\w|[a-z][A-Z]", query))
    rare = any(corpus.df[t] <= 0.01 * corpus.n for t in words(query))
    arms["identifier-router"] = arms["whole-and-parts"] if technical else base
    arms["sparse-router"] = base if rare or technical else arms["splade"]
    chronological = [r["ts_ms"] for r in records]
    arms["newest-first"] = chronological
    date = datetime.fromtimestamp(case["until_ms"] / 1000, UTC)
    start = date.replace(hour=0, minute=0, second=0, microsecond=0)
    if re.search(r"\byesterday\b", query, re.IGNORECASE):
        lower, upper = start - timedelta(days=1), start
    elif re.search(
        r"\b(today|past 24 hours|last week|past week)\b", query, re.IGNORECASE
    ):
        lower = (
            start
            if "today" in query.lower()
            else date - timedelta(days=7 if "week" in query.lower() else 1)
        )
        upper = date
    else:
        return None
    return {
        r["doc_id"]
        for r in records
        if lower.timestamp() * 1000 <= r["ts_ms"] < upper.timestamp() * 1000
    }

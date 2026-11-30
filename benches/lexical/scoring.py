"""Lexical ranking experiments for bounded, time-eligible sets of transcript records."""

import itertools
import re
from collections import Counter, defaultdict
from datetime import datetime
from math import exp, log, log1p


def words(text):
    return re.findall(r"[^\W_]+", text.lower())


def identifiers(text):
    return re.findall(r"[A-Za-z0-9_]+(?:[./:#@=-][A-Za-z0-9_]+)*", text)


def parts(text):
    return words(re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", " ", text))


def frame_terms(text):
    """Retain normalized locations, symbols and error classes found in technical text."""
    frames = []
    for line in text.splitlines():
        for fn, path in re.findall(
            r"\bat\s+([\w.$:<>]+)\s*\(([^()\s]+):\d+(?::\d+)?\)", line
        ):
            frames.extend([fn.lower(), path.lower()])
        locations = re.findall(
            r'(?:File "([^"]+)", line \d+|([\w./-]+\.[a-z]{1,6}):\d+)', line
        )
        frames.extend((p or s).lower() for p, s in locations)
        frames.extend(
            x.lower() for x in re.findall(r"\b\w+(?:Exception|Error|Panic)\b", line)
        )
    return frames


def norm(values):
    low, high = min(values), max(values)
    return [(v - low) / (high - low) if high > low else 0.0 for v in values]


def blend(*parts):
    return [
        sum(w * v for (w, _), v in zip(parts, row))
        for row in zip(*(norm(v) for _, v in parts))
    ]


def ranking(scores, records):
    # Neutral tie-break independent of the order used to construct the judgment pool.
    return sorted(
        range(len(scores)), key=lambda i: (-scores[i], records[i]["record_id"])
    )


class Collection:
    def __init__(self, documents):
        self.df = Counter()
        self.cf = Counter()
        for document in documents:
            counts = Counter(document)
            self.df.update(counts.keys())
            self.cf.update(counts)
        self.n = len(documents)
        self.total = self.cf.total()
        self.avg = self.total / max(1, self.n)

    def idf(self, term):
        return log1p((self.n - self.df[term] + 0.5) / (self.df[term] + 0.5))

    def probability(self, term):
        return max(0.5, self.cf[term]) / max(1, self.total)

    def bm25(self, query, counts, length, variant="lucene"):
        score = 0.0
        k, b = 1.2, 0.75
        factor = 1 - b + b * length / max(1, self.avg)
        for term, weight in query.items():
            tf = counts[term]
            if not tf:
                continue
            df = max(1, self.df[term])
            idf = self.idf(term)
            tfpart = (k + 1) * tf / (tf + k * factor)
            if variant == "atire":
                idf = log(self.n / df)
            elif variant == "robertson":
                idf = log((self.n - df + 0.5) / (df + 0.5))
            elif variant == "bm25l":
                idf = log((self.n + 1) / (df + 0.5))
                # Subtract the query-wide zero-frequency offset to work on postings.
                scaled = tf / factor
                tfpart = (k + 1) * (
                    (scaled + 0.5) / (k + scaled + 0.5) - 0.5 / (k + 0.5)
                )
            elif variant == "bm25plus":
                idf = log((self.n + 1) / df)
                tfpart += 1
            elif variant == "binary":
                tfpart = 1
            score += weight * idf * tfpart
        return score

    def ql(self, query, counts, length, mu=1500):
        return sum(
            weight * log((counts[t] + mu * self.probability(t)) / (length + mu))
            for t, weight in query.items()
        )


def gaps(tokens, query):
    """Ordered bigrams, adjacent-query unordered windows and closest distinct query terms."""
    positions = defaultdict(list)
    for i, token in enumerate(tokens):
        if token in query:
            positions[token].append(i)
    consecutive = list(itertools.pairwise(query))
    pairs = [(l, r) for l in set(query) for r in set(query) if l < r]
    nearest = float("inf")
    for l, r in pairs:
        left, right = positions[l], positions[r]
        a = b = 0
        while a < len(left) and b < len(right):
            nearest = min(nearest, abs(left[a] - right[b]))
            if left[a] < right[b]:
                a += 1
            else:
                b += 1
    exact, window = [], []
    for left, right in consecutive:
        rightset = set(positions[right])
        exact.append(sum(i + 1 in rightset for i in positions[left]))
        window.append(
            sum(
                j in rightset
                for i in positions[left]
                for j in range(max(0, i - 7), i + 8)
                if i != j
            )
        )
    return exact, window, nearest


def views_fusion(view_scores, records):
    orders = [ranking(v, records) for v in view_scores]
    rankmaps = [{d: i + 1 for i, d in enumerate(order)} for order in orders]
    rows = len(records)
    rrf = lambda maps, k: [sum(1 / (k + rank[i]) for rank in maps) for i in range(rows)]
    unique = {tuple(order): r for order, r in zip(orders, rankmaps)}
    normalized = [norm(v) for v in view_scores]
    sums = [sum(x) for x in zip(*normalized)]
    depth = min(10, rows)
    heads = [set(order[:depth]) for order in orders]
    weights = [
        1
        / (
            1
            + sum(
                len(h & other) / max(1, len(h | other))
                for j, other in enumerate(heads)
                if i != j
            )
        )
        for i, h in enumerate(heads)
    ]
    return {
        "rrf10": rrf(rankmaps, 10),
        "rrf60": rrf(rankmaps, 60),
        "deduplicated-rrf": rrf(unique.values(), 60),
        "combsum": sums,
        "combmnz": [s * sum(v[i] > 0 for v in normalized) for i, s in enumerate(sums)],
        "overlap-discount": [
            sum(w * v[i] for w, v in zip(weights, normalized)) for i in range(rows)
        ],
    }


def temporal_score(text, cutoff, timestamp):
    day = 86_400
    when = datetime.fromisoformat(timestamp).timestamp()
    age = max(0, cutoff / 1000 - when)
    if re.search(r"\byesterday\b", text, re.IGNORECASE):
        return exp(-abs(age - day) / day)
    if re.search(r"\b(last week|past week)\b", text, re.IGNORECASE):
        return exp(-max(0, age - 7 * day) / (7 * day))
    if re.search(r"\b(recent|latest|last|previous|yesterday)\b", text, re.IGNORECASE):
        return exp(-age / (30 * day))
    return 0.0


def score_case(case, corpus, expansions=None):
    records = case["candidates"]
    query = case["query"]
    q = words(query)
    qw = Counter(q)
    tokens = [words(d["text"]) for d in records]
    counts = list(map(Counter, tokens))
    lengths = list(map(len, tokens))

    def scores(weights, variant="lucene"):
        return [corpus.bm25(weights, c, n, variant) for c, n in zip(counts, lengths)]

    arms = {
        name: scores(qw, name)
        for name in ["lucene", "atire", "robertson", "bm25l", "bm25plus", "binary"]
    }
    base = arms["lucene"]
    arms["query-tf-saturation"] = scores({t: 9 * w / (8 + w) for t, w in qw.items()})
    arms["dirichlet"] = [corpus.ql(qw, c, n) for c, n in zip(counts, lengths)]
    arms["jm"] = [
        sum(
            w * log(0.8 * c[t] / max(1, n) + 0.2 * corpus.probability(t))
            for t, w in qw.items()
        )
        for c, n in zip(counts, lengths)
    ]
    arms["pivoted-tfidf"] = [
        sum(
            w
            * corpus.idf(t)
            * (1 + log1p(log(c[t])))
            / (0.8 + 0.2 * n / max(1, corpus.avg))
            for t, w in qw.items()
            if c[t]
        )
        for c, n in zip(counts, lengths)
    ]
    features = [gaps(doc, q) for doc in tokens]
    arms["closest-terms"] = blend((0.8, base), (0.2, [1 / d for _, _, d in features]))
    # Estimate pair background on this candidate set; full text unigram prior is supplied by caller.
    pair_background = []
    for j in (0, 1):
        freq = Counter()
        for row in features:
            freq.update(dict(enumerate(row[j])))
        pair_background.append(
            [(freq[i] + 0.5) / (sum(lengths) + 1) for i in range(max(0, len(q) - 1))]
        )
    arms["sdm"] = []
    for i, (adj, unordered, _) in enumerate(features):
        score = 0.8 * arms["dirichlet"][i]
        for values, prior, weight in zip((adj, unordered), pair_background, (0.1, 0.1)):
            score += weight * sum(
                log((v + 1500 * p) / (lengths[i] + 1500)) for v, p in zip(values, prior)
            )
        arms["sdm"].append(score)
    fields = [
        tokens,
        [parts(d["project"]) for d in records],
        [parts(d.get("tool_name", "") or "") for d in records],
        [words(d["role"]) for d in records],
    ]
    collections = [corpus] + [Collection(f) for f in fields[1:]]
    weights = (1, 2, 2, 0.5)
    arms["bm25f"] = []
    arms["independent-fields"] = []
    field_df = Counter()
    for fs in zip(*fields):
        field_df.update(set().union(*fs))
    for fs in zip(*fields):
        channel = [Counter(f) for f in fs]
        arms["independent-fields"].append(
            sum(
                w * s.bm25(qw, c, len(f))
                for w, s, c, f in zip(weights, collections, channel, fs)
            )
        )
        field_score = 0.0
        for term, weight in qw.items():
            tf = sum(
                w * c[term] / (0.25 + 0.75 * len(f) / max(1, s.avg))
                for w, c, f, s in zip(weights, channel, fs, collections)
            )
            field_score += (
                weight
                * log((len(records) + 1) / (field_df[term] + 0.5))
                * 2.2
                * tf
                / (1.2 + tf)
            )
        arms["bm25f"].append(field_score)
    for name, tokenize in [
        ("whole-identifier", lambda x: [w.lower() for w in identifiers(x)]),
        ("identifier-components", parts),
        ("whole-and-parts", lambda x: [w.lower() for w in identifiers(x)] + parts(x)),
    ]:
        docs = [tokenize(d["text"]) for d in records]
        stats = Collection(docs)
        arms[name] = [
            stats.bm25(Counter(tokenize(query)), Counter(d), len(d)) for d in docs
        ]
    # A gram-based candidate filter followed by substring verification has the same
    # matching semantics as this scan. Keep term values and punctuation intact.
    literals = [w.lower() for w in identifiers(query)]
    arms["verified-substring"] = blend(
        (0.6, base),
        (
            0.4,
            [
                sum(corpus.idf(t) for t in literals if t in d["text"].lower())
                for d in records
            ],
        ),
    )
    frames = [frame_terms(d["text"]) for d in records]
    queryframes = frame_terms(query) or [x.lower() for x in identifiers(query)]
    arms["stack-frames"] = blend(
        (0.75, base),
        (
            0.25,
            [
                sum(1 / (j + 1) for j, t in enumerate(doc) if t in queryframes)
                for doc in frames
            ],
        ),
    )
    for size in (50, 150, 300, 600):
        per_doc = []
        for doc in tokens:
            starts = list(range(0, max(1, len(doc) - size + 1), max(1, size // 2)))
            starts.append(max(0, len(doc) - size))
            windows = [doc[i : i + size] for i in sorted(set(starts))]
            per_doc.append(
                [corpus.bm25(qw, Counter(window), len(window)) for window in windows]
            )
        for agg, fn in [
            ("first", lambda a: a[0]),
            ("max", max),
            ("sum", sum),
            ("top2", lambda a: sum(sorted(a, reverse=True)[:2])),
        ]:
            values = [fn(v) for v in per_doc]
            arms[f"passage-{size}-{agg}"] = values
        arms[f"global-passage-{size}"] = blend(
            (0.5, base), (0.5, arms[f"passage-{size}-max"])
        )
    order = ranking(base, records)
    # Relevance model over first-pass evidence, using normalized query likelihoods.
    first = order[:5]
    logits = [arms["dirichlet"][i] for i in first]
    posterior = [exp(v - max(logits)) for v in logits]
    feedback = Counter()
    for i, p in zip(first, posterior):
        for term, tf in counts[i].items():
            if len(term) > 2:
                feedback[term] += p * tf / (max(1, lengths[i]) * sum(posterior))
    selected = feedback.most_common(10)
    mixed = Counter({t: 0.5 * v / max(1, len(q)) for t, v in qw.items()})
    for t, v in selected:
        mixed[t] += 0.5 * v / max(1e-12, sum(w for _, w in selected))
    arms["rm3"] = scores(mixed)
    arms["protected-rm3"] = blend((0.5, base), (0.5, arms["rm3"]))
    # Sentence feedback takes lexically relevant sentences from the first pass.
    sentences = [
        s
        for i in first
        for s in re.split(r"[.!?]\s+|\n", records[i]["text"])
        if s.strip()
    ]
    best = sorted(
        sentences,
        key=lambda s: corpus.bm25(qw, Counter(words(s)), len(words(s))),
        reverse=True,
    )[:3]
    arms["sentence-feedback"] = blend(
        (0.7, base), (0.3, scores(Counter(words(" ".join(best)))))
    )
    by_session = defaultdict(list)
    for i, d in enumerate(records):
        by_session[d["session_id"]].append(i)
    context_scores = [0.0] * len(records)
    iterative = base.copy()
    for indices in by_session.values():
        ordered = sorted(
            indices, key=lambda i: (records[i]["ts"], records[i]["doc_id"])
        )
        for j, i in enumerate(ordered):
            neighbor = [
                token
                for index in ordered[max(0, j - 1) : j + 2]
                for token in tokens[index]
            ]
            context_scores[i] = corpus.bm25(qw, Counter(neighbor), len(neighbor))
    arms["neighbor-bm25"] = blend((0.6, base), (0.4, context_scores))
    picked = set()
    for i in order:
        session = records[i]["session_id"]
        if session in picked:
            continue
        picked.add(session)
        if len(picked) == 4:
            break
    for i, d in enumerate(records):
        if d["session_id"] in picked:
            iterative[i] += context_scores[i]
    arms["four-session-expansion"] = iterative
    if expansions:
        expanded = [words(expansions[d["text"]]) + t for t, d in zip(tokens, records)]
        stats = Collection(expanded)
        arms["doct5query-bm25"] = [stats.bm25(qw, Counter(t), len(t)) for t in expanded]
    shingles = [set(zip(t, t[1:], t[2:])) for t in tokens]

    def similarity(i, j, containment):
        denominator = (
            min(len(shingles[i]), len(shingles[j]))
            if containment
            else len(shingles[i] | shingles[j])
        )
        return len(shingles[i] & shingles[j]) / max(1, denominator)

    for name, containment in [("mmr", False), ("shingle-containment", True)]:
        selected = []
        remaining = set(range(len(records)))
        relevance = norm(base)
        while remaining and len(selected) < 10:

            def value(
                i, selected=selected, containment=containment, relevance=relevance
            ):
                overlap = max(
                    (similarity(i, j, containment) for j in selected), default=0
                )
                return 0.75 * relevance[i] - 0.25 * overlap

            winner = min(remaining, key=lambda i: (-value(i), records[i]["record_id"]))
            selected.append(winner)
            remaining.remove(winner)
        ranks = selected + [i for i in order if i in remaining]
        arms[name] = [len(ranks) - ranks.index(i) for i in range(len(records))]
    dates = [temporal_score(query, case["until_ms"], d["ts"]) for d in records]
    arms["temporal-intent"] = blend((0.8, base), (0.2, dates))
    return arms

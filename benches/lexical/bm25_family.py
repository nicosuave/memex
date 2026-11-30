"""The eight scoring formulations compared by Kamphuis et al., with shared k1=.9, b=.4."""

import numpy as np


def adaptive_saturation(normalized_tf, n):
    """Estimate the term-specific saturation curve from the normalized TF survival function."""
    freq = np.bincount(np.floor(normalized_tf + 0.5).astype(int))
    surviving = np.cumsum(freq[::-1])[::-1]
    df = len(normalized_tf)
    base = np.log((n + 1) / (df + 0.5))
    gain = [0.0]
    current = df
    for at in range(2, len(surviving) + 1):
        nxt = surviving[at] if at < len(surviving) else 0
        value = base + np.log((nxt + 0.5) / (current + 1))
        gain.append(value)
        if value <= gain[-2]:
            break
        current = nxt
    if len(gain) <= 1:
        return 0.001, base
    if len(gain) <= 3 or gain[1] <= 0:
        return 0.001, gain[1]
    x = np.arange(len(gain), dtype=float)
    observed = np.array(gain) / gain[1]
    grid = np.geomspace(0.001, 10, 160)[:, None]
    error = np.square(observed - (grid + 1) * x / (grid + x)).sum(axis=1)
    return float(grid[error.argmin(), 0]), gain[1]


def variants(tf, exact, compressed, n, df, average, adaptive):
    idf = np.log((n + 1) / (df + 0.5))
    normalized = tf / (0.6 + 0.4 * exact / average)
    approximate = tf / (0.6 + 0.4 * compressed / average)
    saturation = normalized / (normalized + 0.9)
    k, ig = adaptive
    logidf = np.log((n + 1) / df)
    return {
        "paper-robertson": np.log((n - df + 0.5) / (df + 0.5)) * saturation,
        "paper-lucene": idf * approximate / (approximate + 0.9),
        "paper-lucene-exact": idf * saturation,
        "paper-atire": np.log(n / df) * saturation,
        "paper-bm25l": idf * 1.9 * (normalized + 0.5) / (normalized + 1.4),
        "paper-bm25plus": logidf * (1 + 1.9 * saturation),
        "paper-bm25adpt": ig * (k + 1) * normalized / (k + normalized),
        "paper-loglog-idf": logidf * (1 + np.log1p(np.log1p(normalized))),
    }

"""Generate-and-test identifier segmentation with local lexical resources.

Uses published GenTest coefficients for available features. Replaces the paper's
program corpus, dictionaries and Web 1T co-occurrences with transcript statistics.
"""

import keyword
from collections import Counter
from functools import lru_cache
from itertools import combinations, pairwise
from pathlib import Path

from scoring import parts


class SplitSearch:
    def __init__(self, texts, dictionary):
        self.dictionary = {s.lower() for s in Path(dictionary).read_text().splitlines()}
        self.terms = Counter()
        self.pairs = Counter()
        for text in texts:
            tokens = parts(text)
            self.terms.update(tokens)
            for offset in range(1, 5):
                self.pairs.update(zip(tokens, tokens[offset:]))
        self.small = set(self.terms).intersection(self.dictionary)
        self.total = self.terms.total()

        self.split = lru_cache(maxsize=32000)(self._split)

    def _split(self, word):
        if not word.isalpha() or not 3 <= len(word) <= 12:
            return (word,)

        def score(pieces):
            n = len(pieces)
            pairs = list(pairwise(pieces))
            associations = [
                self.pairs[a, b] / max(1, 4 * self.terms[b]) for a, b in pairs
            ]
            adjacency = sum(
                (829.2 if min(len(a), len(b)) >= 3 else 0) * f - 714.9 * f
                for (a, b), f in zip(pairs, associations)
            ) / max(1, len(pairs))
            return (
                -6.27 * n
                - 0.95 * len(word) / n
                + 0.66 * max(map(len, pieces))
                + adjacency
                + sum(
                    4.27 * (s in keyword.kwlist)
                    + 2.10 * (s in self.small)
                    + 1.86 * (s in self.small)
                    - 0.45 * (s in self.dictionary)
                    + 2.14 * (s in self.dictionary and len(s) >= 3)
                    + 0.95 * (len(s) == 1)
                    - 0.73 * any(v in s for v in "aeiou")
                    + 377 * self.terms[s] / self.total
                    for s in pieces
                )
            )

        options = [(word,)]
        for n in range(1, min(4, len(word))):
            for cuts in combinations(range(1, len(word)), n):
                bounds = (0, *cuts, len(word))
                pieces = tuple(word[a:b] for a, b in pairwise(bounds))
                options.append(pieces)
        return max(options, key=score)

    def tokenize(self, text):
        return [t for w in parts(text) for t in self.split(w)]

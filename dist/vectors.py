"""Exact top-k similarity search over fixed-dimensional vectors."""
import math
import numpy as np

METRICS = ("cosine", "euclidean")


def validate(vec, dim, metric):
    if len(vec) != dim:
        raise ValueError(f"expected a {dim}-dimensional vector, got {len(vec)}")
    v = [float(x) for x in vec]
    if not all(math.isfinite(x) for x in v):
        raise ValueError("vector contains NaN or infinity")
    if metric == "cosine" and not any(v):
        raise ValueError("cosine similarity is undefined for a zero vector")
    return v


class VectorIndex:
    """Flat (brute-force) index: every stored vector is compared, so results are exact.
    Ranking key: distance ascending (cosine uses 1 - similarity), then id."""

    def __init__(self, dim, metric="cosine"):
        if metric not in METRICS:
            raise ValueError(f"metric must be one of {METRICS}")
        self.dim, self.metric = dim, metric
        self.vectors = {}
        self._matrix = self._ids = None

    def put(self, key, vec):
        self.vectors[key] = validate(vec, self.dim, self.metric)
        self._matrix = None

    def _build(self):
        ids = sorted(self.vectors)
        m = np.array([self.vectors[i] for i in ids], dtype=np.float64).reshape(len(ids), self.dim)
        if self.metric == "cosine" and ids:
            m = m / np.linalg.norm(m, axis=1, keepdims=True)
        self._ids, self._matrix = np.array(ids, dtype=np.int64), m

    def search(self, query, k):
        """Return up to k pairs [distance, id]."""
        q = np.array(validate(query, self.dim, self.metric), dtype=np.float64)
        if k <= 0 or not self.vectors:
            return []
        if self._matrix is None:
            self._build()
        if self.metric == "cosine":
            # einsum keeps each row's result independent of which other rows are in the matrix
            dist = 1.0 - np.einsum("ij,j->i", self._matrix, q / np.linalg.norm(q))
        else:
            diff = self._matrix - q
            dist = np.sqrt(np.einsum("ij,ij->i", diff, diff))
        order = np.lexsort((self._ids, dist))[:k]
        return [[float(dist[i]), int(self._ids[i])] for i in order]


def full_scan(vectors, query, k, metric="cosine"):
    """Independent pure-Python reference used by the correctness tests. vectors: {id: list}."""
    def distance(v):
        if metric == "euclidean":
            return math.sqrt(sum((a - b) ** 2 for a, b in zip(v, query)))
        dot = sum(a * b for a, b in zip(v, query))
        return 1.0 - dot / (math.sqrt(sum(a * a for a in v)) * math.sqrt(sum(b * b for b in query)))
    return sorted([distance(v), i] for i, v in vectors.items())[:k]

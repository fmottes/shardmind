"""Deterministic stdlib-only feature-hashing embedding provider for offline tests."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence

from shardmind.embeddings.base import normalize_vector

_TOKEN_PATTERN = re.compile(r"[a-z0-9]+")


class HashEmbeddingProvider:
    """Lightweight deterministic embedding provider using signed feature hashing."""

    def __init__(self, dimensions: int = 128, model_id: str = "hash-v1") -> None:
        if dimensions <= 0:
            raise ValueError("HashEmbeddingProvider dimensions must be positive.")
        self._dimensions = dimensions
        self._model_id = model_id

    @property
    def backend_name(self) -> str:
        return "hash"

    @property
    def model_id(self) -> str:
        return self._model_id

    @property
    def dimensions(self) -> int | None:
        return self._dimensions

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        return [self._embed_one(text) for text in texts]

    def embed_query(self, text: str) -> list[float]:
        return self._embed_one(text)

    def close(self) -> None:
        return None

    def _embed_one(self, text: str) -> list[float]:
        buckets = [0.0] * self._dimensions
        tokens = _TOKEN_PATTERN.findall(text.lower())
        for token in tokens:
            self._accumulate(buckets, f"w:{token}", 2.0)
            for n in (3, 4):
                if len(token) < n:
                    continue
                for idx in range(len(token) - n + 1):
                    self._accumulate(buckets, f"c{n}:{token[idx : idx + n]}", 0.5)
        return normalize_vector(buckets)

    def _accumulate(self, buckets: list[float], feature: str, weight: float) -> None:
        digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
        value = int.from_bytes(digest, "little")
        sign = 1.0 if (value & 1) else -1.0
        bucket = (value >> 1) % self._dimensions
        buckets[bucket] += sign * weight

"""Core embedding provider protocol, exceptions, and vector math helpers."""

from __future__ import annotations

import math
import struct
from collections.abc import Sequence
from typing import Any, Protocol, runtime_checkable


class EmbeddingError(RuntimeError):
    """Raised when embedding generation fails due to backend or vector errors."""


class EmbeddingUnavailableError(EmbeddingError):
    """Raised when embeddings are disabled or an optional dependency is missing."""


@runtime_checkable
class EmbeddingProvider(Protocol):
    """Protocol implemented by ShardMind embedding backends."""

    @property
    def backend_name(self) -> str: ...

    @property
    def model_id(self) -> str: ...

    @property
    def dimensions(self) -> int | None:
        """Return known embedding dimensionality without forcing lazy model loading."""
        ...

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]: ...

    def embed_query(self, text: str) -> list[float]: ...

    def close(self) -> None: ...


def normalize_vector(values: Sequence[float]) -> list[float]:
    """Validate and L2-normalize a non-empty float vector."""
    if not values:
        raise EmbeddingError("Embedding vector must not be empty.")
    floats: list[float] = []
    for value in values:
        if isinstance(value, bool):
            raise EmbeddingError("Embedding vector contains boolean values.")
        try:
            item = float(value)
        except (TypeError, ValueError) as exc:
            raise EmbeddingError("Embedding vector contains non-numeric values.") from exc
        if not math.isfinite(item):
            raise EmbeddingError("Embedding vector contains non-finite values.")
        floats.append(item)
    norm_sq = math.fsum(x * x for x in floats)
    if norm_sq == 0.0:
        return [0.0] * len(floats)
    norm = math.sqrt(norm_sq)
    return [x / norm for x in floats]


def normalize_vector_batch(
    raw_vectors: Sequence[Any],
    *,
    dimensions: int | None = None,
    truncate: bool = False,
) -> list[list[float]]:
    """Validate, optionally truncate, and L2-normalize a uniform-dimension batch of vectors."""
    converted: list[list[float]] = []
    expected_dims: int | None = dimensions
    for raw in raw_vectors:
        if hasattr(raw, "tolist"):
            values = raw.tolist()
        else:
            try:
                values = list(raw)
            except TypeError as exc:
                raise EmbeddingError("Embedding vector must be a sequence of numbers.") from exc
        if not isinstance(values, list):
            raise EmbeddingError("Embedding vector must be a 1D sequence of numbers.")
        if dimensions is not None and truncate:
            if len(values) < dimensions:
                raise EmbeddingError(
                    f"Requested dimensions ({dimensions}) exceed "
                    f"model output dimensions ({len(values)})."
                )
            values = values[:dimensions]
        normalized = normalize_vector(values)
        if expected_dims is None:
            expected_dims = len(normalized)
        elif len(normalized) != expected_dims:
            raise EmbeddingError(
                f"Embedding vector length mismatch: expected {expected_dims}, "
                f"got {len(normalized)}."
            )
        converted.append(normalized)
    return converted


def pack_vector(vector: Sequence[float]) -> bytes:
    """Serialize a float vector as little-endian float32 bytes."""
    if not vector:
        raise EmbeddingError("Cannot pack an empty embedding vector.")
    return struct.pack(f"<{len(vector)}f", *vector)


def unpack_vector(blob: bytes, dims: int) -> tuple[float, ...]:
    """Deserialize little-endian float32 bytes into a tuple of floats."""
    if dims <= 0:
        raise EmbeddingError(f"Invalid embedding dimensions: {dims}.")
    expected_bytes = dims * 4
    if len(blob) != expected_bytes:
        raise EmbeddingError(
            f"Embedding blob length mismatch: expected {expected_bytes} bytes, got {len(blob)}."
        )
    return struct.unpack(f"<{dims}f", blob)


def dot_product(a: Sequence[float], b: Sequence[float]) -> float:
    """Compute exact dot product between two equal-length vectors."""
    if len(a) != len(b):
        raise EmbeddingError(f"Vector length mismatch: {len(a)} != {len(b)}.")
    return math.fsum(x * y for x, y in zip(a, b, strict=True))


def default_model_prefixes(model_id: str) -> tuple[str, str]:
    """Return trained (query_prefix, document_prefix) defaults for known model families."""
    lowered = model_id.lower()
    if "nomic-embed" in lowered:
        return ("search_query: ", "search_document: ")
    if "qwen3-embedding" in lowered:
        return (
            "Instruct: Given a search query, retrieve relevant passages that answer the query\n"
            "Query:",
            "",
        )
    if "bge-" in lowered and "v1.5" in lowered:
        return ("Represent this sentence for searching relevant passages: ", "")
    if "embeddinggemma" in lowered:
        return ("task: search result | query: ", "title: none | text: ")
    if "e5-" in lowered:
        return ("query: ", "passage: ")
    return ("", "")


def default_min_semantic_score(model_id: str, backend_name: str) -> float:
    """Return a default cosine similarity noise threshold for the given backend/model."""
    if backend_name == "hash":
        return 0.15
    lowered = model_id.lower()
    if "bge-" in lowered:
        return 0.62
    if "nomic-embed" in lowered:
        return 0.54
    if "qwen3-embedding" in lowered:
        return 0.40
    if "embeddinggemma" in lowered:
        return 0.42
    return 0.45

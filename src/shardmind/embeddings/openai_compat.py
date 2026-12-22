"""Zero-dependency OpenAI-compatible HTTP embedding provider."""

from __future__ import annotations

import http.client
import json
import math
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Sequence
from typing import Any

from shardmind.embeddings.base import (
    EmbeddingError,
    default_model_prefixes,
    normalize_vector_batch,
)


def _normalize_embeddings_endpoint(base_url: str) -> str:
    cleaned = base_url.strip().rstrip("/")
    if not cleaned:
        raise ValueError("base_url must not be empty.")
    parsed = urllib.parse.urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("base_url must be a valid http:// or https:// URL.")
    if cleaned.endswith("/embeddings"):
        return cleaned
    return f"{cleaned}/embeddings"


class OpenAICompatEmbeddingProvider:
    """Embedding provider targeting OpenAI-compatible /embeddings endpoints."""

    def __init__(
        self,
        base_url: str,
        model: str,
        *,
        api_key: str = "",
        timeout_seconds: float = 30.0,
        batch_size: int = 32,
        query_prefix: str | None = None,
        document_prefix: str | None = None,
        dimensions: int | None = None,
    ) -> None:
        clean_model = model.strip()
        if not clean_model:
            raise ValueError("model must not be empty.")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive.")
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be a finite positive number.")
        if dimensions is not None and dimensions <= 0:
            raise ValueError("dimensions must be positive when provided.")
        default_q, default_d = default_model_prefixes(clean_model)
        self._endpoint = _normalize_embeddings_endpoint(base_url)
        self._model = clean_model
        self._api_key = api_key
        self._timeout_seconds = timeout_seconds
        self._batch_size = batch_size
        self._query_prefix = default_q if query_prefix is None else query_prefix
        self._document_prefix = default_d if document_prefix is None else document_prefix
        self._requested_dimensions = dimensions
        self._detected_dimensions: int | None = None

    @property
    def backend_name(self) -> str:
        return "openai-compat"

    @property
    def endpoint(self) -> str:
        return self._endpoint

    @property
    def model_id(self) -> str:
        return self._model

    @property
    def query_prefix(self) -> str:
        return self._query_prefix

    @property
    def document_prefix(self) -> str:
        return self._document_prefix

    @property
    def requested_dimensions(self) -> int | None:
        return self._requested_dimensions

    @property
    def dimensions(self) -> int | None:
        if self._requested_dimensions is not None:
            return self._requested_dimensions
        return self._detected_dimensions

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        prefixed = [f"{self._document_prefix}{text}" for text in texts]
        vectors: list[list[float]] = []
        for start in range(0, len(prefixed), self._batch_size):
            batch = prefixed[start : start + self._batch_size]
            vectors.extend(self._request_batch(batch))
        return vectors

    def embed_query(self, text: str) -> list[float]:
        return self._request_batch([f"{self._query_prefix}{text}"])[0]

    def close(self) -> None:
        return None

    def _request_batch(self, batch: list[str]) -> list[list[float]]:
        payload: dict[str, Any] = {
            "model": self._model,
            "input": batch,
        }
        if self._requested_dimensions is not None:
            payload["dimensions"] = self._requested_dimensions
        body = json.dumps(payload).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        request = urllib.request.Request(
            self._endpoint,
            data=body,
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self._timeout_seconds) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            raise EmbeddingError(f"Embedding HTTP request failed with status {exc.code}.") from exc
        except urllib.error.URLError as exc:
            raise EmbeddingError(f"Embedding request failed: {exc.reason}.") from exc
        except (http.client.HTTPException, OSError) as exc:
            raise EmbeddingError(f"Embedding request failed: {type(exc).__name__}.") from exc

        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise EmbeddingError("Embedding endpoint returned invalid JSON.") from exc

        if not isinstance(parsed, dict) or not isinstance(parsed.get("data"), list):
            raise EmbeddingError("Embedding response missing 'data' list.")
        data: list[Any] = parsed["data"]
        if len(data) != len(batch):
            raise EmbeddingError(
                f"Embedding response count mismatch: expected {len(batch)}, got {len(data)}."
            )

        indexed_items: list[tuple[int, Sequence[Any]]] = []
        seen_indices: set[int] = set()
        for fallback_idx, item in enumerate(data):
            if not isinstance(item, dict) or not isinstance(item.get("embedding"), list):
                raise EmbeddingError("Embedding response item missing 'embedding' list.")
            raw_index = item.get("index", fallback_idx)
            if isinstance(raw_index, bool) or not isinstance(raw_index, int):
                raise EmbeddingError("Embedding response item has invalid 'index'.")
            if not 0 <= raw_index < len(batch):
                raise EmbeddingError(
                    f"Embedding response index {raw_index} out of range for batch of {len(batch)}."
                )
            if raw_index in seen_indices:
                raise EmbeddingError(f"Embedding response contains duplicate index {raw_index}.")
            seen_indices.add(raw_index)
            indexed_items.append((raw_index, item["embedding"]))
        indexed_items.sort(key=lambda pair: pair[0])

        vectors = normalize_vector_batch(
            [raw_vector for _, raw_vector in indexed_items],
            dimensions=self._requested_dimensions,
            truncate=False,
        )
        if vectors:
            self._detected_dimensions = len(vectors[0])
        return vectors

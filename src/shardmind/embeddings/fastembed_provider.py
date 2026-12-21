"""Lazy-loading FastEmbed ONNX provider with idle auto-unload."""

from __future__ import annotations

import gc
import threading
import time
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from shardmind.embeddings.base import (
    EmbeddingError,
    EmbeddingUnavailableError,
    normalize_vector,
)

DEFAULT_FASTEMBED_MODEL = "BAAI/bge-small-en-v1.5"
DEFAULT_IDLE_UNLOAD_SECONDS = 300.0


class FastEmbedEmbeddingProvider:
    """In-process ONNX embedding provider using fastembed with idle memory release."""

    def __init__(
        self,
        model_name: str = DEFAULT_FASTEMBED_MODEL,
        *,
        cache_dir: Path | None = None,
        idle_unload_seconds: float = DEFAULT_IDLE_UNLOAD_SECONDS,
        query_prefix: str = "",
        document_prefix: str = "",
        dimensions: int | None = None,
    ) -> None:
        clean_model = model_name.strip()
        if not clean_model:
            raise ValueError("model_name must not be empty.")
        if idle_unload_seconds < 0:
            raise ValueError("idle_unload_seconds must be >= 0.")
        if dimensions is not None and dimensions <= 0:
            raise ValueError("dimensions must be positive when provided.")
        self._model_name = clean_model
        self._cache_dir = cache_dir
        self._idle_unload_seconds = idle_unload_seconds
        self._query_prefix = query_prefix
        self._document_prefix = document_prefix
        self._requested_dimensions = dimensions
        self._detected_dimensions: int | None = None
        self._model: Any = None
        self._lock = threading.RLock()
        self._unload_timer: threading.Timer | None = None
        self._last_used = 0.0
        self._closed = False

    @property
    def backend_name(self) -> str:
        return "fastembed"

    @property
    def model_id(self) -> str:
        return self._model_name

    @property
    def dimensions(self) -> int | None:
        if self._requested_dimensions is not None:
            return self._requested_dimensions
        return self._detected_dimensions

    @property
    def is_loaded(self) -> bool:
        with self._lock:
            return self._model is not None

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        with self._lock:
            self._cancel_timer_locked()
            model = self._load_model_locked()
            try:
                if self._document_prefix:
                    raw_iter: Iterable[Any] = model.embed(
                        [f"{self._document_prefix}{text}" for text in texts]
                    )
                elif hasattr(model, "passage_embed"):
                    raw_iter = model.passage_embed(list(texts))
                else:
                    raw_iter = model.embed(list(texts))
                vectors = self._convert_vectors(list(raw_iter))
            except EmbeddingError:
                self._mark_used_locked()
                raise
            except Exception as exc:
                self._mark_used_locked()
                raise EmbeddingError(f"FastEmbed document embedding failed: {exc}") from exc
            if len(vectors) != len(texts):
                self._mark_used_locked()
                raise EmbeddingError(
                    f"FastEmbed returned {len(vectors)} vectors for {len(texts)} documents."
                )
            self._mark_used_locked()
            return vectors

    def embed_query(self, text: str) -> list[float]:
        with self._lock:
            self._cancel_timer_locked()
            model = self._load_model_locked()
            try:
                if self._query_prefix:
                    raw_iter: Iterable[Any] = model.embed([f"{self._query_prefix}{text}"])
                elif hasattr(model, "query_embed"):
                    raw_iter = model.query_embed([text])
                else:
                    raw_iter = model.embed([text])
                vectors = self._convert_vectors(list(raw_iter))
            except EmbeddingError:
                self._mark_used_locked()
                raise
            except Exception as exc:
                self._mark_used_locked()
                raise EmbeddingError(f"FastEmbed query embedding failed: {exc}") from exc
            if len(vectors) != 1:
                self._mark_used_locked()
                raise EmbeddingError(f"FastEmbed returned {len(vectors)} vectors for 1 query.")
            self._mark_used_locked()
            return vectors[0]

    def unload(self) -> None:
        """Immediately release the loaded ONNX model session and run garbage collection."""
        with self._lock:
            self._cancel_timer_locked()
            if self._model is not None:
                self._model = None
                gc.collect()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._cancel_timer_locked()
            if self._model is not None:
                self._model = None
                gc.collect()

    def _load_model_locked(self) -> Any:
        if self._closed:
            raise EmbeddingUnavailableError("FastEmbed provider is closed.")
        if self._model is not None:
            return self._model
        try:
            from fastembed import TextEmbedding
        except ImportError as exc:
            raise EmbeddingUnavailableError(
                "fastembed is not installed. "
                "Install optional dependencies with: uv sync --extra semantic"
            ) from exc
        kwargs: dict[str, Any] = {"model_name": self._model_name}
        if self._cache_dir is not None:
            kwargs["cache_dir"] = str(self._cache_dir)
        try:
            self._model = TextEmbedding(**kwargs)
        except Exception as exc:
            raise EmbeddingError(
                f"Failed to load FastEmbed model '{self._model_name}': {exc}"
            ) from exc
        return self._model

    def _convert_vectors(self, raw_vectors: Sequence[Any]) -> list[list[float]]:
        converted: list[list[float]] = []
        for raw in raw_vectors:
            values = raw.tolist() if hasattr(raw, "tolist") else list(raw)
            if self._requested_dimensions is not None:
                if len(values) < self._requested_dimensions:
                    raise EmbeddingError(
                        f"Requested dimensions ({self._requested_dimensions}) exceed "
                        f"model output dimensions ({len(values)})."
                    )
                values = values[: self._requested_dimensions]
            normalized = normalize_vector(values)
            self._detected_dimensions = len(normalized)
            converted.append(normalized)
        return converted

    def _cancel_timer_locked(self) -> None:
        if self._unload_timer is not None:
            self._unload_timer.cancel()
            self._unload_timer = None

    def _mark_used_locked(self) -> None:
        self._last_used = time.monotonic()
        self._cancel_timer_locked()
        if self._idle_unload_seconds > 0 and not self._closed and self._model is not None:
            timer = threading.Timer(self._idle_unload_seconds, self._unload_if_idle)
            timer.daemon = True
            self._unload_timer = timer
            timer.start()

    def _unload_if_idle(self) -> None:
        with self._lock:
            if self._model is None or self._closed:
                self._unload_timer = None
                return
            elapsed = time.monotonic() - self._last_used
            if elapsed >= self._idle_unload_seconds:
                self._model = None
                self._unload_timer = None
                gc.collect()
            else:
                remaining = max(0.01, self._idle_unload_seconds - elapsed)
                timer = threading.Timer(remaining, self._unload_if_idle)
                timer.daemon = True
                self._unload_timer = timer
                timer.start()

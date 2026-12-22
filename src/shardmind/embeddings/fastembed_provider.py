"""Lazy-loading FastEmbed ONNX provider with idle-exiting worker isolation."""

from __future__ import annotations

import atexit
import base64
import contextlib
import gc
import importlib.util
import json
import math
import subprocess
import sys
import threading
import time
import weakref
from collections.abc import Iterable, Sequence
from concurrent.futures import Future
from pathlib import Path
from queue import SimpleQueue
from typing import Any

from shardmind.embeddings.base import (
    EmbeddingError,
    EmbeddingUnavailableError,
    default_model_prefixes,
    normalize_vector_batch,
    unpack_vector,
)

DEFAULT_FASTEMBED_MODEL = "BAAI/bge-small-en-v1.5"
DEFAULT_IDLE_UNLOAD_SECONDS = 300.0


def _cleanup_provider(ref: weakref.ReferenceType[FastEmbedEmbeddingProvider]) -> None:
    provider = ref()
    if provider is not None:
        provider.close()


class _WorkerIO:
    """One owner for both buffered pipes, including closing them.

    An inherited descriptor can delay EOF beyond the lifetime of the worker.
    A daemon thread avoids the unconditional join at interpreter exit that a
    ThreadPoolExecutor would impose in that case.
    """

    def __init__(self, worker: subprocess.Popen[str]) -> None:
        self.requests: SimpleQueue[tuple[str, Future[str]] | None] = SimpleQueue()
        self.thread = threading.Thread(
            target=self._run, args=(worker,), name="fastembed-ipc", daemon=True
        )
        self.thread.start()

    def _run(self, worker: subprocess.Popen[str]) -> None:
        assert worker.stdin is not None and worker.stdout is not None
        try:
            while (item := self.requests.get()) is not None:
                request, response = item
                try:
                    worker.stdin.write(request + "\n")
                    worker.stdin.flush()
                    response.set_result(worker.stdout.readline())
                except (OSError, ValueError) as exc:
                    response.set_exception(EmbeddingError(f"FastEmbed worker IPC failed: {exc}"))
                    return
                finally:
                    del item, request, response
        finally:
            for stream in (worker.stdin, worker.stdout):
                with contextlib.suppress(OSError):
                    stream.close()

    def exchange(self, request: str, timeout: float) -> str:
        response: Future[str] = Future()
        self.requests.put((request, response))
        return response.result(timeout=timeout)

    def stop(self) -> None:
        self.requests.put(None)


class FastEmbedEmbeddingProvider:
    """FastEmbed ONNX provider with trained retrieval prefixes and idle memory release.

    By default, when ``idle_unload_seconds > 0``, inference runs inside a lazy
    worker subprocess that is terminated on idle timeout so the OS reclaims 100%
    of ONNX Runtime's RSS memory (in-process session teardown on macOS retains
    most allocator arenas).
    """

    def __init__(
        self,
        model_name: str = DEFAULT_FASTEMBED_MODEL,
        *,
        cache_dir: Path | None = None,
        idle_unload_seconds: float = DEFAULT_IDLE_UNLOAD_SECONDS,
        query_prefix: str | None = None,
        document_prefix: str | None = None,
        dimensions: int | None = None,
        isolate_process: bool | None = None,
        timeout_seconds: float | None = None,
    ) -> None:
        clean_model = model_name.strip()
        if not clean_model:
            raise ValueError("model_name must not be empty.")
        if not math.isfinite(idle_unload_seconds) or idle_unload_seconds < 0:
            raise ValueError("idle_unload_seconds must be a finite number >= 0.")
        if dimensions is not None and dimensions <= 0:
            raise ValueError("dimensions must be positive when provided.")
        default_q, default_d = default_model_prefixes(clean_model)
        if timeout_seconds is not None and (
            not math.isfinite(timeout_seconds) or timeout_seconds <= 0
        ):
            raise ValueError("timeout_seconds must be finite and positive.")
        self._timeout_seconds = timeout_seconds
        self._ipc: _WorkerIO | None = None
        self._model_name = clean_model
        self._cache_dir = cache_dir
        self._idle_unload_seconds = idle_unload_seconds
        self._query_prefix = default_q if query_prefix is None else query_prefix
        self._document_prefix = default_d if document_prefix is None else document_prefix
        self._requested_dimensions = dimensions
        self._detected_dimensions: int | None = None
        self._isolate_process = (
            (idle_unload_seconds > 0) if isolate_process is None else isolate_process
        )
        self._model: Any = None
        self._worker: subprocess.Popen[str] | None = None
        self._worker_model_loaded = False
        self._lock = threading.RLock()
        self._unload_timer: threading.Timer | None = None
        self._last_used = 0.0
        self._closed = False
        self_ref = weakref.ref(self)

        def _on_exit() -> None:
            _cleanup_provider(self_ref)

        self._atexit_cb = _on_exit
        atexit.register(self._atexit_cb)

    @property
    def backend_name(self) -> str:
        return "fastembed"

    @property
    def model_id(self) -> str:
        return self._model_name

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

    @property
    def is_loaded(self) -> bool:
        with self._lock:
            if self._isolate_process:
                return (
                    self._worker is not None
                    and self._worker.poll() is None
                    and self._worker_model_loaded
                )
            return self._model is not None

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        prefixed = [f"{self._document_prefix}{text}" for text in texts]
        vectors = self._embed_texts(prefixed, label="document")
        if len(vectors) != len(texts):
            raise EmbeddingError(
                f"FastEmbed returned {len(vectors)} vectors for {len(texts)} documents."
            )
        return vectors

    def embed_query(self, text: str) -> list[float]:
        prefixed = [f"{self._query_prefix}{text}"]
        vectors = self._embed_texts(prefixed, label="query")
        if len(vectors) != 1:
            raise EmbeddingError(f"FastEmbed returned {len(vectors)} vectors for 1 query.")
        return vectors[0]

    def unload(self) -> None:
        """Immediately release the loaded model or terminate the worker subprocess."""
        with self._lock:
            self._cancel_timer_locked()
            self._release_locked()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._cancel_timer_locked()
            self._release_locked()
        atexit.unregister(self._atexit_cb)

    def _embed_texts(self, texts: list[str], *, label: str) -> list[list[float]]:
        with self._lock:
            try:
                if self._closed:
                    raise EmbeddingUnavailableError("FastEmbed provider is closed.")
                if self._isolate_process:
                    vectors = self._embed_via_worker_locked(texts)
                else:
                    vectors = self._embed_in_process_locked(texts, label=label)
            finally:
                self._mark_used_locked()
            return vectors

    def _embed_in_process_locked(self, texts: list[str], *, label: str) -> list[list[float]]:
        model = self._load_model_locked()
        try:
            with contextlib.redirect_stdout(sys.stderr):
                raw_iter: Iterable[Any] = model.embed(texts)
                raw_vectors = list(raw_iter)
            vectors = normalize_vector_batch(
                raw_vectors,
                dimensions=self._requested_dimensions,
                truncate=True,
            )
            if vectors:
                self._detected_dimensions = len(vectors[0])
            return vectors
        except EmbeddingError:
            raise
        except Exception as exc:
            raise EmbeddingError(f"FastEmbed {label} embedding failed: {exc}") from exc

    def _request_timeout(self, count: int) -> float:
        if self._timeout_seconds is not None:
            return self._timeout_seconds
        # A cold worker may have to download the model. Scale compute time
        # with the batch while keeping warm, single-query failures bounded.
        return (0.0 if self._worker_model_loaded else 900.0) + 120.0 * math.ceil(count / 16)

    def _embed_via_worker_locked(self, texts: list[str]) -> list[list[float]]:
        worker = self._ensure_worker_locked()
        assert worker.stdin is not None and worker.stdout is not None
        request = json.dumps(
            {
                "op": "embed",
                "texts": texts,
                "dimensions": self._requested_dimensions,
            }
        )
        if self._ipc is None:
            self._ipc = _WorkerIO(worker)
        try:
            response_line = self._ipc.exchange(request, self._request_timeout(len(texts)))
        except TimeoutError as exc:
            self._terminate_worker_locked(force=True)
            raise EmbeddingError("FastEmbed worker request timed out.") from exc
        except EmbeddingError:
            self._terminate_worker_locked(force=True)
            raise
        if not response_line:
            self._terminate_worker_locked()
            raise EmbeddingError("FastEmbed worker exited unexpectedly.")
        try:
            payload = json.loads(response_line)
        except json.JSONDecodeError as exc:
            self._terminate_worker_locked()
            raise EmbeddingError("FastEmbed worker returned invalid JSON.") from exc
        if not isinstance(payload, dict):
            self._terminate_worker_locked()
            raise EmbeddingError("FastEmbed worker returned malformed payload.")
        if not payload.get("ok"):
            message = str(payload.get("message") or "FastEmbed worker error.")
            error_type = payload.get("error_type")
            if error_type == "unavailable" or not self._worker_model_loaded:
                self._terminate_worker_locked()
            if error_type == "unavailable":
                raise EmbeddingUnavailableError(message)
            raise EmbeddingError(message)
        count = payload.get("count")
        dims = payload.get("dims")
        encoded = payload.get("vectors_b64")
        if (
            isinstance(count, bool)
            or not isinstance(count, int)
            or isinstance(dims, bool)
            or not isinstance(dims, int)
            or not isinstance(encoded, str)
            or count != len(texts)
            or dims <= 0
        ):
            raise EmbeddingError("FastEmbed worker returned unexpected vector metadata.")
        try:
            raw_bytes = base64.b64decode(encoded.encode("ascii"))
        except ValueError as exc:
            raise EmbeddingError("FastEmbed worker returned invalid base64 data.") from exc
        chunk_bytes = dims * 4
        if len(raw_bytes) != count * chunk_bytes:
            raise EmbeddingError("FastEmbed worker returned mismatched vector byte length.")
        vectors = [
            list(unpack_vector(raw_bytes[idx * chunk_bytes : (idx + 1) * chunk_bytes], dims))
            for idx in range(count)
        ]
        self._worker_model_loaded = True
        self._detected_dimensions = dims
        return vectors

    def _ensure_worker_locked(self) -> subprocess.Popen[str]:
        if self._worker is not None:
            if self._worker.poll() is None:
                return self._worker
            self._terminate_worker_locked()
        if importlib.util.find_spec("fastembed") is None:
            raise EmbeddingUnavailableError(
                "fastembed is not installed. "
                "Install optional dependencies with: uv sync --extra semantic"
            )
        cmd = [
            sys.executable,
            "-m",
            "shardmind.embeddings.fastembed_worker",
            "--model",
            self._model_name,
        ]
        if self._cache_dir is not None:
            cmd.extend(["--cache-dir", str(self._cache_dir)])
        try:
            self._worker = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=None,
                text=True,
                bufsize=1,
            )
        except OSError as exc:
            raise EmbeddingError(f"Failed to start FastEmbed worker: {exc}") from exc
        return self._worker

    def _load_model_locked(self) -> Any:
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
            with contextlib.redirect_stdout(sys.stderr):
                self._model = TextEmbedding(**kwargs)
        except Exception as exc:
            raise EmbeddingError(
                f"Failed to load FastEmbed model '{self._model_name}': {exc}"
            ) from exc
        return self._model

    def _release_locked(self) -> None:
        if self._worker is not None:
            self._terminate_worker_locked()
        if self._model is not None:
            self._model = None
            gc.collect()

    def _terminate_worker_locked(self, *, force: bool = False) -> None:
        worker, self._worker = self._worker, None
        ipc, self._ipc = self._ipc, None
        self._worker_model_loaded = False
        if ipc is not None:
            # Closing stdin signals EOF for an idle worker. Never close the
            # buffered pipes here: readline or flush may hold their locks.
            ipc.stop()
        if worker is not None and worker.poll() is None:
            if not force:
                with contextlib.suppress(subprocess.TimeoutExpired):
                    worker.wait(timeout=2.0)
            if worker.poll() is None:
                with contextlib.suppress(OSError):
                    worker.kill()
                with contextlib.suppress(subprocess.TimeoutExpired):
                    worker.wait(timeout=2.0)
        if ipc is not None:
            ipc.thread.join(timeout=0.1)
        elif worker is not None:
            # A worker that never received a request has no pipe owner.
            for stream in (worker.stdin, worker.stdout):
                if stream is not None:
                    with contextlib.suppress(OSError):
                        stream.close()

    def _has_active_runtime_locked(self) -> bool:
        if self._isolate_process:
            return self._worker is not None and self._worker.poll() is None
        return self._model is not None

    def _schedule_unload_locked(self, delay: float) -> None:
        timer = threading.Timer(delay, self._unload_if_idle)
        timer.daemon = True
        self._unload_timer = timer
        timer.start()

    def _cancel_timer_locked(self) -> None:
        if self._unload_timer is not None:
            self._unload_timer.cancel()
            self._unload_timer = None

    def _mark_used_locked(self) -> None:
        self._last_used = time.monotonic()
        # An existing timer will recheck the updated timestamp under the lock.
        if self._unload_timer is not None:
            return
        if self._idle_unload_seconds > 0 and not self._closed and self._has_active_runtime_locked():
            self._schedule_unload_locked(self._idle_unload_seconds)

    def _unload_if_idle(self) -> None:
        with self._lock:
            self._unload_timer = None
            if self._closed or not self._has_active_runtime_locked():
                return
            elapsed = time.monotonic() - self._last_used
            if elapsed >= self._idle_unload_seconds:
                self._release_locked()
            else:
                self._schedule_unload_locked(max(0.01, self._idle_unload_seconds - elapsed))

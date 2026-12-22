from __future__ import annotations

import io
import json
import math
import os
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
import urllib.error
from pathlib import Path
from typing import Any
from unittest.mock import patch

from shardmind.config import Settings
from shardmind.embeddings import (
    DEFAULT_FASTEMBED_MODEL,
    EmbeddingError,
    EmbeddingProvider,
    EmbeddingUnavailableError,
    FastEmbedEmbeddingProvider,
    HashEmbeddingProvider,
    OpenAICompatEmbeddingProvider,
    create_embedding_provider,
    default_min_semantic_score,
    default_model_prefixes,
    dot_product,
    normalize_vector,
    normalize_vector_batch,
    pack_vector,
    unpack_vector,
)


class _FakeHTTPResponse:
    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def read(self) -> bytes:
        return self._payload

    def __enter__(self) -> _FakeHTTPResponse:
        return self

    def __exit__(self, *_args: object) -> None:
        return None


class _FakeTextEmbedding:
    instances: list[_FakeTextEmbedding] = []

    def __init__(self, model_name: str, cache_dir: str | None = None) -> None:
        self.model_name = model_name
        self.cache_dir = cache_dir
        self.calls: list[tuple[str, list[str]]] = []
        _FakeTextEmbedding.instances.append(self)

    def embed(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(("embed", list(texts)))
        return [[float(idx + 1), 1.0, 2.0, 3.0] for idx in range(len(texts))]

    def query_embed(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(("query_embed", list(texts)))
        return [[1.0, 0.0, 0.0, 0.0] for _ in texts]

    def passage_embed(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(("passage_embed", list(texts)))
        return [[0.0, 1.0, 0.0, 0.0] for _ in texts]


class VectorUtilsTest(unittest.TestCase):
    def test_pack_unpack_round_trip(self) -> None:
        original = [0.25, -0.5, 0.75, 1.0]
        blob = pack_vector(original)
        unpacked = unpack_vector(blob, len(original))
        self.assertEqual(len(unpacked), len(original))
        for left, right in zip(original, unpacked, strict=True):
            self.assertAlmostEqual(left, right, places=6)

    def test_unpack_rejects_invalid_size_or_dims(self) -> None:
        with self.assertRaises(EmbeddingError):
            unpack_vector(b"\x00" * 8, 0)
        with self.assertRaises(EmbeddingError):
            unpack_vector(b"\x00" * 7, 2)

    def test_normalize_vector_unit_zero_and_non_finite(self) -> None:
        normed = normalize_vector([3.0, 4.0])
        self.assertAlmostEqual(math.sqrt(dot_product(normed, normed)), 1.0, places=6)
        self.assertAlmostEqual(normed[0], 0.6, places=6)
        self.assertAlmostEqual(normed[1], 0.8, places=6)

        self.assertEqual(normalize_vector([0.0, 0.0, 0.0]), [0.0, 0.0, 0.0])

        with self.assertRaises(EmbeddingError):
            normalize_vector([])
        with self.assertRaises(EmbeddingError):
            normalize_vector([1.0, float("nan")])
        with self.assertRaises(EmbeddingError):
            normalize_vector([float("inf"), 0.0])
        with self.assertRaises(EmbeddingError):
            normalize_vector([True, False])  # type: ignore[list-item]
        with self.assertRaises(EmbeddingError):
            normalize_vector(["not-a-number"])  # type: ignore[list-item]

    def test_normalize_vector_batch_truncates_and_validates(self) -> None:
        truncated = normalize_vector_batch([[3.0, 4.0, 9.0]], dimensions=2, truncate=True)
        self.assertEqual(len(truncated), 1)
        self.assertAlmostEqual(truncated[0][0], 0.6, places=6)
        self.assertAlmostEqual(truncated[0][1], 0.8, places=6)

        with self.assertRaises(EmbeddingError):
            normalize_vector_batch([[1.0, 0.0], [1.0, 0.0, 0.0]])
        with self.assertRaises(EmbeddingError):
            normalize_vector_batch([[1.0]], dimensions=2, truncate=True)
        with self.assertRaises(EmbeddingError):
            normalize_vector_batch([42])

        class _ScalarArray:
            def tolist(self) -> float:
                return 3.14

        with self.assertRaises(EmbeddingError):
            normalize_vector_batch([_ScalarArray()])

    def test_dot_product_rejects_length_mismatch(self) -> None:
        with self.assertRaises(EmbeddingError):
            dot_product([1.0, 2.0], [1.0])

    def test_default_model_prefixes(self) -> None:
        self.assertEqual(
            default_model_prefixes("nomic-ai/nomic-embed-text-v1.5-Q"),
            ("search_query: ", "search_document: "),
        )
        qwen_q, qwen_d = default_model_prefixes("Qwen/Qwen3-Embedding-0.6B-Q")
        self.assertTrue(qwen_q.startswith("Instruct: "))
        self.assertIn("Query:", qwen_q)
        self.assertEqual(qwen_d, "")
        self.assertEqual(
            default_model_prefixes("BAAI/bge-small-en-v1.5"),
            ("Represent this sentence for searching relevant passages: ", ""),
        )
        self.assertEqual(
            default_model_prefixes("google/embeddinggemma-300m"),
            ("task: search result | query: ", "title: none | text: "),
        )
        self.assertEqual(default_model_prefixes("unknown/model"), ("", ""))

    def test_default_min_semantic_score_by_model(self) -> None:
        self.assertEqual(default_min_semantic_score("hash-v1", "hash"), 0.15)
        self.assertEqual(default_min_semantic_score("BAAI/bge-small-en-v1.5", "fastembed"), 0.62)
        self.assertEqual(
            default_min_semantic_score("nomic-ai/nomic-embed-text-v1.5", "fastembed"), 0.54
        )
        self.assertEqual(
            default_min_semantic_score("Qwen/Qwen3-Embedding-0.6B-Q", "fastembed"), 0.40
        )
        self.assertEqual(default_min_semantic_score("google/embeddinggemma-2", "fastembed"), 0.42)
        self.assertEqual(default_min_semantic_score("custom-model", "openai-compat"), 0.45)


class HashEmbeddingProviderTest(unittest.TestCase):
    def test_deterministic_unit_vectors_and_similarity(self) -> None:
        provider = HashEmbeddingProvider(dimensions=128)
        self.assertIsInstance(provider, EmbeddingProvider)
        self.assertEqual(provider.backend_name, "hash")
        self.assertEqual(provider.model_id, "hash-v1")
        self.assertEqual(provider.dimensions, 128)
        self.assertEqual(provider.embed_documents([]), [])

        first = provider.embed_query("sparse autoencoder feature interpretability")
        second = provider.embed_query("sparse autoencoder feature interpretability")
        self.assertEqual(first, second)
        self.assertAlmostEqual(dot_product(first, first), 1.0, places=6)

        related, unrelated = provider.embed_documents(
            [
                "sparse autoencoders extract interpretable features",
                "sourdough bread fermentation temperature baking",
            ]
        )
        self.assertGreater(dot_product(first, related), dot_product(first, unrelated))
        provider.close()


class OpenAICompatEmbeddingProviderTest(unittest.TestCase):
    def test_batches_prefixes_sorts_index_and_normalizes(self) -> None:
        captured: list[tuple[str, dict[str, Any], dict[str, str]]] = []

        def fake_urlopen(req: Any, timeout: float = 0.0) -> _FakeHTTPResponse:
            _ = timeout
            body = json.loads(req.data.decode("utf-8"))
            captured.append((req.full_url, body, dict(req.header_items())))
            items = []
            for idx in reversed(range(len(body["input"]))):
                vec = [3.0, 4.0] if body["dimensions"] == 2 else [3.0, 4.0, 0.0]
                if idx == 1:
                    vec = [0.0, 5.0]
                items.append({"index": idx, "embedding": vec})
            return _FakeHTTPResponse(json.dumps({"data": items}).encode("utf-8"))

        provider = OpenAICompatEmbeddingProvider(
            "http://127.0.0.1:11434/v1/",
            "qwen3-embedding:0.6b",
            api_key="secret-token",
            batch_size=2,
            query_prefix="query: ",
            document_prefix="doc: ",
            dimensions=2,
        )
        self.assertEqual(provider.dimensions, 2)

        with patch("urllib.request.urlopen", side_effect=fake_urlopen):
            doc_vecs = provider.embed_documents(["alpha", "beta", "gamma"])
            query_vec = provider.embed_query("find alpha")

        self.assertEqual(len(doc_vecs), 3)
        self.assertAlmostEqual(doc_vecs[0][0], 0.6, places=6)
        self.assertAlmostEqual(doc_vecs[1][1], 1.0, places=6)
        self.assertAlmostEqual(dot_product(query_vec, query_vec), 1.0, places=6)

        self.assertEqual(captured[0][0], "http://127.0.0.1:11434/v1/embeddings")
        self.assertEqual(captured[0][1]["input"], ["doc: alpha", "doc: beta"])
        self.assertEqual(captured[0][1]["dimensions"], 2)
        self.assertEqual(captured[0][2]["Authorization"], "Bearer secret-token")
        self.assertEqual(captured[1][1]["input"], ["doc: gamma"])
        self.assertEqual(captured[2][1]["input"], ["query: find alpha"])

    def test_error_wrapping_does_not_leak_api_key(self) -> None:
        api_key = "super-secret-key-xyz"
        provider = OpenAICompatEmbeddingProvider(
            "http://127.0.0.1:11434/v1/embeddings",
            "test-model",
            api_key=api_key,
        )

        http_err = urllib.error.HTTPError(
            url="http://127.0.0.1:11434/v1/embeddings",
            code=500,
            msg="server error",
            hdrs=None,  # type: ignore[arg-type]
            fp=io.BytesIO(b"fail"),
        )
        with patch("urllib.request.urlopen", side_effect=http_err):
            with self.assertRaises(EmbeddingError) as ctx:
                provider.embed_query("hello")
        self.assertIn("500", str(ctx.exception))
        self.assertNotIn(api_key, str(ctx.exception))

        with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("refused")):
            with self.assertRaises(EmbeddingError) as ctx:
                provider.embed_query("hello")
        self.assertNotIn(api_key, str(ctx.exception))

        with patch("urllib.request.urlopen", return_value=_FakeHTTPResponse(b"not-json")):
            with self.assertRaises(EmbeddingError):
                provider.embed_query("hello")

    def test_rejects_non_http_url_and_invalid_response_indices_or_bools(self) -> None:
        with self.assertRaises(ValueError):
            OpenAICompatEmbeddingProvider("file:///etc/passwd", "test-model")
        with self.assertRaises(ValueError):
            OpenAICompatEmbeddingProvider(
                "http://127.0.0.1:11434/v1",
                "test-model",
                timeout_seconds=float("nan"),
            )

        provider = OpenAICompatEmbeddingProvider("http://127.0.0.1:11434/v1", "test-model")
        bad_payloads = [
            {"data": [{"index": 1, "embedding": [1.0, 0.0]}]},
            {
                "data": [
                    {"index": 0, "embedding": [1.0, 0.0]},
                    {"index": 0, "embedding": [0.0, 1.0]},
                ]
            },
            {"data": [{"index": 0, "embedding": [True, 0.0]}]},
        ]
        for payload in bad_payloads:
            batch = ["a"] if len(payload["data"]) == 1 else ["a", "b"]
            with (
                self.subTest(payload=payload),
                patch(
                    "urllib.request.urlopen",
                    return_value=_FakeHTTPResponse(json.dumps(payload).encode("utf-8")),
                ),
                self.assertRaises(EmbeddingError),
            ):
                provider.embed_documents(batch)

    def test_auto_applies_default_model_prefixes_and_allows_empty_override(self) -> None:
        captured_inputs: list[list[str]] = []

        def fake_urlopen(req: Any, timeout: float = 0.0) -> _FakeHTTPResponse:
            _ = timeout
            body = json.loads(req.data.decode("utf-8"))
            captured_inputs.append(list(body["input"]))
            items = [{"index": i, "embedding": [1.0, 0.0]} for i in range(len(body["input"]))]
            return _FakeHTTPResponse(json.dumps({"data": items}).encode("utf-8"))

        auto_provider = OpenAICompatEmbeddingProvider(
            "http://127.0.0.1:11434/v1",
            "nomic-embed-text:latest",
        )
        self.assertEqual(auto_provider.query_prefix, "search_query: ")
        self.assertEqual(auto_provider.document_prefix, "search_document: ")
        with patch("urllib.request.urlopen", side_effect=fake_urlopen):
            auto_provider.embed_documents(["doc"])
            auto_provider.embed_query("qry")
        self.assertEqual(
            captured_inputs,
            [["search_document: doc"], ["search_query: qry"]],
        )

        # Explicit empty override disables defaults both directly and via factory.
        base = dict(
            project_root=None,
            vault_path=Path("/tmp/v"),
            sqlite_path=Path("/tmp/s.sqlite3"),
            shared_path=Path("/tmp/shared"),
            embedding_backend="openai-compat",
            embedding_url="http://127.0.0.1:11434/v1",
            embedding_model="nomic-embed-text:latest",
        )
        factory_auto = create_embedding_provider(Settings(**base))
        assert isinstance(factory_auto, OpenAICompatEmbeddingProvider)
        self.assertEqual(factory_auto.query_prefix, "search_query: ")
        self.assertEqual(factory_auto.document_prefix, "search_document: ")

        factory_disabled = create_embedding_provider(
            Settings(**base, embedding_query_prefix="", embedding_document_prefix="")
        )
        assert isinstance(factory_disabled, OpenAICompatEmbeddingProvider)
        self.assertEqual(factory_disabled.query_prefix, "")
        self.assertEqual(factory_disabled.document_prefix, "")


class FastEmbedEmbeddingProviderTest(unittest.TestCase):
    def setUp(self) -> None:
        _FakeTextEmbedding.instances.clear()

    def test_lazy_load_prefixes_mrl_and_idle_unload(self) -> None:
        fake_mod = types.ModuleType("fastembed")
        fake_mod.TextEmbedding = _FakeTextEmbedding  # type: ignore[attr-defined]
        provider = FastEmbedEmbeddingProvider(
            model_name="nomic-ai/nomic-embed-text-v1.5-Q",
            cache_dir=Path("/tmp/cache"),
            idle_unload_seconds=0.05,
            dimensions=2,
            isolate_process=False,
        )
        self.addCleanup(provider.close)

        # Must not load before first call
        self.assertFalse(provider.is_loaded)
        self.assertEqual(len(_FakeTextEmbedding.instances), 0)
        self.assertEqual(provider.dimensions, 2)

        with patch.dict(sys.modules, {"fastembed": fake_mod}):
            docs = provider.embed_documents(["d1", "d2"])
            query = provider.embed_query("q1")

            self.assertTrue(provider.is_loaded)
            self.assertEqual(len(_FakeTextEmbedding.instances), 1)
            fake_model = _FakeTextEmbedding.instances[0]
            self.assertEqual(fake_model.cache_dir, "/tmp/cache")
            self.assertEqual(
                fake_model.calls[0],
                ("embed", ["search_document: d1", "search_document: d2"]),
            )
            self.assertEqual(fake_model.calls[1], ("embed", ["search_query: q1"]))
            self.assertEqual(len(docs), 2)
            self.assertEqual(len(docs[0]), 2)
            self.assertEqual(len(query), 2)
            self.assertAlmostEqual(dot_product(query, query), 1.0, places=6)

            # Wait for idle auto-unload
            deadline = time.monotonic() + 1.0
            while provider.is_loaded and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertFalse(provider.is_loaded)

            # Subsequent query reloads cleanly
            reloaded = provider.embed_query("q2")
            self.assertEqual(len(reloaded), 2)
            self.assertTrue(provider.is_loaded)
            self.assertEqual(len(_FakeTextEmbedding.instances), 2)

        provider.close()
        self.assertFalse(provider.is_loaded)

    def test_explicit_prefix_override_including_empty(self) -> None:
        fake_mod = types.ModuleType("fastembed")
        fake_mod.TextEmbedding = _FakeTextEmbedding  # type: ignore[attr-defined]
        provider = FastEmbedEmbeddingProvider(
            model_name="nomic-ai/nomic-embed-text-v1.5-Q",
            idle_unload_seconds=0.0,
            query_prefix="",
            document_prefix="",
            isolate_process=False,
        )
        self.addCleanup(provider.close)

        with patch.dict(sys.modules, {"fastembed": fake_mod}):
            provider.embed_documents(["doc"])
            provider.embed_query("qry")

        fake_model = _FakeTextEmbedding.instances[0]
        self.assertEqual(fake_model.calls, [("embed", ["doc"]), ("embed", ["qry"])])
        self.assertEqual(provider.dimensions, 4)

    def test_missing_fastembed_raises_unavailable(self) -> None:
        provider = FastEmbedEmbeddingProvider(
            model_name="fake/model",
            idle_unload_seconds=0.0,
            isolate_process=False,
        )
        self.addCleanup(provider.close)
        with patch.dict(sys.modules, {"fastembed": None}):
            with self.assertRaises(EmbeddingUnavailableError):
                provider.embed_query("hello")

    def test_in_process_rejects_ragged_batch_without_setting_dimensions(self) -> None:
        class _RaggedTextEmbedding:
            def __init__(self, model_name: str, cache_dir: str | None = None) -> None:
                _ = (model_name, cache_dir)

            def embed(self, texts: list[str]) -> list[list[float]]:
                _ = texts
                return [[1.0, 0.0], [1.0, 0.0, 0.0]]

        fake_mod = types.ModuleType("fastembed")
        fake_mod.TextEmbedding = _RaggedTextEmbedding  # type: ignore[attr-defined]
        provider = FastEmbedEmbeddingProvider(
            model_name="fake/ragged",
            idle_unload_seconds=0.0,
            isolate_process=False,
        )
        self.addCleanup(provider.close)
        with patch.dict(sys.modules, {"fastembed": fake_mod}):
            with self.assertRaises(EmbeddingError):
                provider.embed_documents(["a", "b"])
        self.assertIsNone(provider.dimensions)

    def test_in_process_redirects_library_stdout_to_stderr(self) -> None:
        import contextlib

        class _NoisyTextEmbedding:
            def __init__(self, model_name: str, cache_dir: str | None = None) -> None:
                _ = (model_name, cache_dir)
                print("noisy init stdout")

            def embed(self, texts: list[str]) -> list[list[float]]:
                print("noisy embed stdout")
                return [[3.0, 4.0] for _ in texts]

        fake_mod = types.ModuleType("fastembed")
        fake_mod.TextEmbedding = _NoisyTextEmbedding  # type: ignore[attr-defined]
        provider = FastEmbedEmbeddingProvider(
            model_name="fake/noisy",
            idle_unload_seconds=0.0,
            isolate_process=False,
        )
        self.addCleanup(provider.close)
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        with (
            patch.dict(sys.modules, {"fastembed": fake_mod}),
            contextlib.redirect_stdout(out_buf),
            contextlib.redirect_stderr(err_buf),
        ):
            vectors = provider.embed_query("hello")
        self.assertEqual(len(vectors), 2)
        self.assertEqual(out_buf.getvalue(), "")
        self.assertIn("noisy init stdout", err_buf.getvalue())
        self.assertIn("noisy embed stdout", err_buf.getvalue())

    def test_isolated_worker_round_trip_noise_safety_and_idle_exit(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            stub_dir = Path(tempdir)
            (stub_dir / "fastembed.py").write_text(
                "import sys\n"
                "class TextEmbedding:\n"
                "    def __init__(self, model_name, cache_dir=None):\n"
                "        self.model_name = model_name\n"
                "        print('noisy stdout banner from library', flush=True)\n"
                "    def embed(self, texts):\n"
                "        return [[float(len(t)), 1.0, 2.0, 3.0] for t in texts]\n",
                encoding="utf-8",
            )
            existing_pp = os.environ.get("PYTHONPATH", "")
            new_pp = f"{stub_dir}{os.pathsep}{existing_pp}" if existing_pp else str(stub_dir)
            with (
                patch.dict("os.environ", {"PYTHONPATH": new_pp}, clear=False),
                patch("importlib.util.find_spec", return_value=object()),
            ):
                provider = FastEmbedEmbeddingProvider(
                    model_name="fake/isolated",
                    idle_unload_seconds=0.15,
                    query_prefix="Q: ",
                    document_prefix="D: ",
                    isolate_process=True,
                )
                self.addCleanup(provider.close)
                self.assertFalse(provider.is_loaded)

                docs = provider.embed_documents(["alpha", "beta"])
                self.assertTrue(provider.is_loaded)
                self.assertEqual(len(docs), 2)
                self.assertAlmostEqual(dot_product(docs[0], docs[0]), 1.0, places=6)

                ipc = provider._ipc
                timer = provider._unload_timer
                query = provider.embed_query("alpha")
                self.assertIs(provider._ipc, ipc)
                self.assertIs(provider._unload_timer, timer)
                self.assertEqual(len(query), 4)
                self.assertAlmostEqual(dot_product(query, query), 1.0, places=6)

                # Wait for idle auto-exit of the worker process.
                deadline = time.monotonic() + 2.0
                while provider.is_loaded and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertFalse(provider.is_loaded)

                # Respawns cleanly on next call.
                respawned = provider.embed_query("gamma")
                self.assertTrue(provider.is_loaded)
                self.assertEqual(len(respawned), 4)

                provider.close()
                self.assertFalse(provider.is_loaded)

    def test_rejects_non_finite_idle_timeout_and_unregisters_atexit(self) -> None:
        for bad_timeout in (float("nan"), float("inf")):
            with self.subTest(idle_unload_seconds=bad_timeout):
                with self.assertRaises(ValueError):
                    FastEmbedEmbeddingProvider(
                        model_name="fake/model",
                        idle_unload_seconds=bad_timeout,
                    )

        with (
            patch("atexit.register") as mock_reg,
            patch("atexit.unregister") as mock_unreg,
        ):
            provider = FastEmbedEmbeddingProvider(model_name="fake/model", idle_unload_seconds=0.0)
            self.assertEqual(mock_reg.call_count, 1)
            provider.close()
            mock_unreg.assert_called_once_with(mock_reg.call_args[0][0])

    def test_isolated_worker_is_loaded_stays_false_on_model_load_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            stub_dir = Path(tempdir)
            (stub_dir / "fastembed.py").write_text(
                "class TextEmbedding:\n"
                "    def __init__(self, model_name, cache_dir=None):\n"
                "        raise RuntimeError('model download failed')\n",
                encoding="utf-8",
            )
            existing_pp = os.environ.get("PYTHONPATH", "")
            new_pp = f"{stub_dir}{os.pathsep}{existing_pp}" if existing_pp else str(stub_dir)
            with (
                patch.dict("os.environ", {"PYTHONPATH": new_pp}, clear=False),
                patch("importlib.util.find_spec", return_value=object()),
            ):
                provider = FastEmbedEmbeddingProvider(
                    model_name="fake/broken",
                    idle_unload_seconds=60.0,
                    isolate_process=True,
                )
                self.addCleanup(provider.close)
                with self.assertRaises(EmbeddingError):
                    provider.embed_query("hello")
                self.assertFalse(provider.is_loaded)
                self.assertIsNone(provider._worker)  # noqa: SLF001
                provider.close()

    def test_timeout_defaults_allow_cold_start_and_large_batches(self) -> None:
        provider = FastEmbedEmbeddingProvider()
        self.addCleanup(provider.close)
        cold = provider._request_timeout(1)
        provider._worker_model_loaded = True
        self.assertGreater(cold, provider._request_timeout(1))
        self.assertGreater(provider._request_timeout(64), provider._request_timeout(1))
        explicit = FastEmbedEmbeddingProvider(timeout_seconds=42)
        self.addCleanup(explicit.close)
        self.assertEqual(explicit._request_timeout(64), 42)

    def test_stalled_worker_times_out_and_is_reaped(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "fastembed.py").write_text(
                "import time\nclass TextEmbedding:\n    def __init__(self, **kw): time.sleep(30)\n"
            )
            with (
                patch.dict(os.environ, {"PYTHONPATH": directory}),
                patch("importlib.util.find_spec", return_value=object()),
            ):
                provider = FastEmbedEmbeddingProvider(timeout_seconds=0.25)
                self.addCleanup(provider.close)
                with self.assertRaisesRegex(EmbeddingError, "timed out"):
                    provider.embed_query("slow")
                self.assertIsNone(provider._worker)

    def test_timeout_does_not_wait_for_an_inherited_pipe(self) -> None:
        # Keep another writer open after the direct child dies, like a
        # descendant that inherited the worker's protocol descriptor.
        read_fd, write_fd = os.pipe()
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(5)"],
            stdin=subprocess.PIPE,
            stdout=write_fd,
            text=True,
        )
        worker.stdout = os.fdopen(read_fd, "r")
        provider = FastEmbedEmbeddingProvider(timeout_seconds=0.1)
        provider._worker = worker
        release = threading.Event()

        def hold_pipe() -> None:
            release.wait(timeout=2)
            os.close(write_fd)

        holder = threading.Thread(target=hold_pipe)
        holder.start()
        try:
            start = time.monotonic()
            with self.assertRaisesRegex(EmbeddingError, "timed out"):
                provider.embed_query("slow")
            self.assertLess(time.monotonic() - start, 1.5)
            self.assertIsNotNone(worker.poll())
            self.assertIsNone(provider._worker)
            self.assertIsNone(provider._ipc)
        finally:
            release.set()
            holder.join()
            provider.close()
            if worker.poll() is None:
                worker.kill()
                worker.wait(timeout=2)
        deadline = time.monotonic() + 1
        while not worker.stdout.closed and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(worker.stdout.closed)

    def test_isolated_worker_recovers_after_external_kill(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            stub_dir = Path(tempdir)
            (stub_dir / "fastembed.py").write_text(
                "class TextEmbedding:\n"
                "    def __init__(self, model_name, cache_dir=None):\n"
                "        self.model_name = model_name\n"
                "    def embed(self, texts):\n"
                "        return [[1.0, 2.0, 3.0, 4.0] for _ in texts]\n",
                encoding="utf-8",
            )
            existing_pp = os.environ.get("PYTHONPATH", "")
            new_pp = f"{stub_dir}{os.pathsep}{existing_pp}" if existing_pp else str(stub_dir)
            with (
                patch.dict("os.environ", {"PYTHONPATH": new_pp}, clear=False),
                patch("importlib.util.find_spec", return_value=object()),
            ):
                provider = FastEmbedEmbeddingProvider(
                    model_name="fake/respawn",
                    idle_unload_seconds=60.0,
                    isolate_process=True,
                )
                self.addCleanup(provider.close)
                first = provider.embed_query("hello")
                self.assertEqual(len(first), 4)
                assert provider._worker is not None  # noqa: SLF001
                first_pid = provider._worker.pid  # noqa: SLF001
                provider._worker.kill()  # noqa: SLF001
                provider._worker.wait(timeout=2.0)  # noqa: SLF001

                self.assertFalse(provider.is_loaded)
                second = provider.embed_query("again")
                self.assertEqual(len(second), 4)
                self.assertTrue(provider.is_loaded)
                assert provider._worker is not None  # noqa: SLF001
                self.assertNotEqual(provider._worker.pid, first_pid)  # noqa: SLF001
                provider.close()

    def test_isolated_worker_handles_non_dict_json_and_continues(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            stub_dir = Path(tempdir)
            (stub_dir / "fastembed.py").write_text(
                "class TextEmbedding:\n"
                "    def __init__(self, model_name, cache_dir=None):\n"
                "        self.model_name = model_name\n"
                "    def embed(self, texts):\n"
                "        return [[3.0, 4.0] for _ in texts]\n",
                encoding="utf-8",
            )
            env = dict(os.environ)
            existing_pp = env.get("PYTHONPATH", "")
            env["PYTHONPATH"] = (
                f"{stub_dir}{os.pathsep}{existing_pp}" if existing_pp else str(stub_dir)
            )
            worker_input = "\n".join(
                [
                    "[]",
                    json.dumps({"op": "embed", "texts": [123], "dimensions": None}),
                    json.dumps({"op": "embed", "texts": ["ok"], "dimensions": None}),
                    json.dumps({"op": "shutdown"}),
                ]
            )
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "shardmind.embeddings.fastembed_worker",
                    "--model",
                    "fake/json-guard",
                ],
                input=worker_input + "\n",
                capture_output=True,
                text=True,
                env=env,
                timeout=10,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            frames = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
            self.assertEqual(len(frames), 3)
            self.assertFalse(frames[0]["ok"])
            self.assertFalse(frames[1]["ok"])
            self.assertTrue(frames[2]["ok"])
            self.assertEqual(frames[2]["count"], 1)
            self.assertEqual(frames[2]["dims"], 2)


class SettingsAndFactoryTest(unittest.TestCase):
    def test_settings_defaults_and_overrides(self) -> None:
        with patch.dict("os.environ", {}, clear=True):
            defaults = Settings.load()
            self.assertEqual(defaults.embedding_backend, "none")
            self.assertEqual(defaults.embedding_model, "")
            self.assertEqual(defaults.embedding_idle_seconds, 300.0)
            self.assertIsNone(defaults.embedding_dimensions)
            self.assertIsNone(defaults.min_semantic_score)

        env = {
            "SHARDMIND_EMBEDDING_BACKEND": "fastembed",
            "SHARDMIND_EMBEDDING_MODEL": "nomic-ai/nomic-embed-text-v1.5",
            "SHARDMIND_EMBEDDING_CACHE_DIR": "/tmp/embed-cache",
            "SHARDMIND_EMBEDDING_IDLE_SECONDS": "120",
            "SHARDMIND_EMBEDDING_DIMENSIONS": "256",
            "SHARDMIND_MIN_SEMANTIC_SCORE": "0.52",
        }
        with patch.dict("os.environ", env, clear=True):
            loaded = Settings.load()
            self.assertEqual(loaded.embedding_backend, "fastembed")
            self.assertEqual(loaded.embedding_model, "nomic-ai/nomic-embed-text-v1.5")
            self.assertEqual(loaded.embedding_cache_dir, Path("/tmp/embed-cache"))
            self.assertEqual(loaded.embedding_idle_seconds, 120.0)
            self.assertEqual(loaded.embedding_dimensions, 256)
            self.assertEqual(loaded.min_semantic_score, 0.52)

    def test_settings_rejects_invalid_numeric_env(self) -> None:
        for key, bad_val in (
            ("SHARDMIND_EMBEDDING_IDLE_SECONDS", "-1"),
            ("SHARDMIND_EMBEDDING_IDLE_SECONDS", "abc"),
            ("SHARDMIND_EMBEDDING_IDLE_SECONDS", "nan"),
            ("SHARDMIND_EMBEDDING_IDLE_SECONDS", "inf"),
            ("SHARDMIND_EMBEDDING_TIMEOUT_SECONDS", "0"),
            ("SHARDMIND_EMBEDDING_TIMEOUT_SECONDS", "inf"),
            ("SHARDMIND_EMBEDDING_DIMENSIONS", "0"),
            ("SHARDMIND_MIN_SEMANTIC_SCORE", "1.5"),
            ("SHARDMIND_MIN_SEMANTIC_SCORE", "nan"),
            ("SHARDMIND_MIN_SEMANTIC_SCORE", "inf"),
        ):
            with self.subTest(key=key, value=bad_val):
                with patch.dict("os.environ", {key: bad_val}, clear=True):
                    with self.assertRaises(ValueError):
                        Settings.load()

    def test_http_uses_configured_timeout(self) -> None:
        with patch.dict(
            os.environ,
            {
                "SHARDMIND_EMBEDDING_BACKEND": "openai-compat",
                "SHARDMIND_EMBEDDING_URL": "http://localhost/v1",
                "SHARDMIND_EMBEDDING_MODEL": "test",
                "SHARDMIND_EMBEDDING_TIMEOUT_SECONDS": "23.5",
            },
            clear=True,
        ):
            provider = create_embedding_provider(Settings.load())
        assert isinstance(provider, OpenAICompatEmbeddingProvider)
        with patch("urllib.request.urlopen", side_effect=TimeoutError) as request:
            with self.assertRaises(EmbeddingError):
                provider.embed_query("hello")
        self.assertEqual(request.call_args.kwargs["timeout"], 23.5)

    def test_factory_creates_expected_providers(self) -> None:
        base = dict(
            project_root=None,
            vault_path=Path("/tmp/v"),
            sqlite_path=Path("/tmp/s.sqlite3"),
            shared_path=Path("/tmp/shared"),
        )
        for disabled in ("", "none", "disabled", "off", "stub"):
            self.assertIsNone(
                create_embedding_provider(Settings(**base, embedding_backend=disabled))
            )

        hash_prov = create_embedding_provider(Settings(**base, embedding_backend="hash"))
        self.assertIsInstance(hash_prov, HashEmbeddingProvider)

        fe_prov = create_embedding_provider(Settings(**base, embedding_backend="fastembed"))
        self.assertIsInstance(fe_prov, FastEmbedEmbeddingProvider)
        assert isinstance(fe_prov, FastEmbedEmbeddingProvider)
        self.assertEqual(fe_prov.model_id, DEFAULT_FASTEMBED_MODEL)
        self.assertFalse(fe_prov.is_loaded)
        fe_prov.close()

        oai_prov = create_embedding_provider(
            Settings(
                **base,
                embedding_backend="openai-compat",
                embedding_url="http://127.0.0.1:11434/v1",
                embedding_model="embeddinggemma-2",
            )
        )
        self.assertIsInstance(oai_prov, OpenAICompatEmbeddingProvider)

        with self.assertRaises(ValueError):
            create_embedding_provider(
                Settings(**base, embedding_backend="openai-compat", embedding_model="m")
            )
        with self.assertRaises(ValueError):
            create_embedding_provider(
                Settings(
                    **base,
                    embedding_backend="openai-compat",
                    embedding_url="http://127.0.0.1:11434/v1",
                )
            )
        with self.assertRaises(ValueError):
            create_embedding_provider(Settings(**base, embedding_backend="unknown"))


if __name__ == "__main__":
    unittest.main()

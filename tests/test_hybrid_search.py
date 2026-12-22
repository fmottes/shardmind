from __future__ import annotations

import os
import tempfile
import unittest
from collections.abc import Sequence
from pathlib import Path
from unittest.mock import patch

import anyio
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError

from shardmind.bootstrap import build_runtime
from shardmind.embeddings import EmbeddingError, normalize_vector
from shardmind.index.search import fuse_hybrid_results
from shardmind.mcp.main import register_tools
from shardmind.models import SearchResult

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class _SemanticConceptProvider:
    """Deterministic orthogonal-concept embedding provider for offline hybrid tests."""

    def __init__(self, mapping: dict[str, list[float]], *, fail_query: bool = False) -> None:
        self._mapping = mapping
        self.fail_query = fail_query
        self.query_calls: list[str] = []

    @property
    def backend_name(self) -> str:
        return "synthetic"

    @property
    def model_id(self) -> str:
        return "synthetic-v1"

    @property
    def dimensions(self) -> int | None:
        return 4

    def _encode(self, text: str) -> list[float]:
        lowered = text.lower()
        vec = [0.0, 0.0, 0.0, 0.0]
        for keyword, basis in self._mapping.items():
            if keyword in lowered:
                for idx, val in enumerate(basis):
                    vec[idx] += val
        if not any(vec):
            vec = [0.0, 0.0, 0.0, 1.0]
        return normalize_vector(vec)

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._encode(text) for text in texts]

    def embed_query(self, text: str) -> list[float]:
        self.query_calls.append(text)
        if self.fail_query:
            raise EmbeddingError("query endpoint down")
        return self._encode(text)

    def close(self) -> None:
        return None


def _sr(
    doc_id: str,
    score: float,
    *,
    sections: list[str] | None = None,
    snippet: str = "",
) -> SearchResult:
    return SearchResult(
        id=doc_id,
        type="note",
        title=f"Title {doc_id}",
        path=f"notes/inbox/{doc_id}.md",
        score=score,
        matched_sections=list(sections or ["Content"]),
        snippet=snippet or f"snippet-{doc_id}",
        tags=[],
    )


class HybridFusionUnitTest(unittest.TestCase):
    def test_rrf_boosts_overlap_preserves_lexical_snippet_and_merges_sections(self) -> None:
        lex = [
            _sr("doc-both", 0.9, sections=["Title"], snippet="lex snippet"),
            _sr("doc-lex-only", 0.8, sections=["Citekey"], snippet="citekey snippet"),
        ]
        sem = [
            _sr("doc-both", 0.95, sections=["Summary"], snippet="sem snippet"),
            _sr("doc-sem-only", 0.88, sections=["Main claims"], snippet="semantic hit"),
        ]

        fused = fuse_hybrid_results(lex, sem)
        self.assertEqual([r.id for r in fused], ["doc-both", "doc-lex-only", "doc-sem-only"])
        self.assertEqual(fused[0].snippet, "lex snippet")
        self.assertEqual(fused[0].matched_sections, ["Title", "Summary"])
        self.assertAlmostEqual(fused[0].score, 1.0, places=6)
        self.assertGreater(fused[0].score, fused[1].score)
        self.assertGreater(fused[1].score, fused[2].score)

    def test_empty_inputs(self) -> None:
        self.assertEqual(fuse_hybrid_results([], []), [])


class HybridSearchIntegrationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = Path(self.tempdir.name)
        self.provider = _SemanticConceptProvider(
            {
                "kv-cache": [1.0, 0.0, 0.0, 0.0],
                "shrinking decoder memory": [0.98, 0.2, 0.0, 0.0],
                "sparse autoencoder": [0.0, 1.0, 0.0, 0.0],
                "decomposing superposed": [0.0, 0.99, 0.14, 0.0],
                "unrelated baking": [0.0, 0.0, 1.0, 0.0],
            }
        )
        self.env = patch.dict(
            "os.environ",
            {
                "SHARDMIND_VAULT_PATH": str(self.root / "vault"),
                "SHARDMIND_SQLITE_PATH": str(self.root / "var" / "shardmind.sqlite3"),
                "SHARDMIND_SHARED_PATH": str(PROJECT_ROOT / "shared"),
                "SHARDMIND_EMBEDDING_BACKEND": "none",
                "SHARDMIND_EMBEDDING_MODEL": "",
                "SHARDMIND_EMBEDDING_URL": "",
                "SHARDMIND_EMBEDDING_DIMENSIONS": "",
                "SHARDMIND_EMBEDDING_IDLE_SECONDS": "",
                "SHARDMIND_MIN_SEMANTIC_SCORE": "0.5",
            },
            clear=False,
        )
        self.env.start()
        self.addCleanup(self.env.stop)
        self.provider_patch = patch(
            "shardmind.bootstrap.create_embedding_provider",
            return_value=self.provider,
        )
        self.provider_patch.start()
        self.addCleanup(self.provider_patch.stop)
        self.runtime = build_runtime()
        self.addCleanup(self.runtime.close)

    def test_paraphrase_retrieval_cutoff_and_modes(self) -> None:
        kv_paper = self.runtime.tools.create_paper_card(
            title="H2O Eviction",
            sections={"summary": "KV-cache heavy hitter eviction for inference."},
            relative_path="library/papers/kv/h2o.md",
        )
        sae_paper = self.runtime.tools.create_paper_card(
            title="Monosemanticity",
            sections={"summary": "Sparse autoencoder dictionary learning."},
            relative_path="library/papers/interp/sae.md",
        )
        self.assertTrue(kv_paper["ok"])
        self.assertTrue(sae_paper["ok"])

        # Lexical misses zero-overlap paraphrase
        lex_res = self.runtime.tools.search(
            query="shrinking decoder memory",
            search_mode="lexical",
        )
        self.assertTrue(lex_res["ok"])
        self.assertEqual(lex_res["result"]["search_mode"], "lexical")
        self.assertEqual(lex_res["result"]["results"], [])

        # Hybrid and semantic both find the KV-cache paper
        hybrid_res = self.runtime.tools.search(query="shrinking decoder memory")
        self.assertTrue(hybrid_res["ok"])
        self.assertEqual(hybrid_res["result"]["search_mode"], "hybrid")
        self.assertEqual(
            [r["id"] for r in hybrid_res["result"]["results"]],
            [kv_paper["result"]["id"]],
        )

        sem_res = self.runtime.tools.search(
            query="decomposing superposed",
            search_mode="semantic",
        )
        self.assertTrue(sem_res["ok"])
        self.assertEqual(sem_res["result"]["search_mode"], "semantic")
        self.assertEqual(
            [r["id"] for r in sem_res["result"]["results"]],
            [sae_paper["result"]["id"]],
        )

        # Unrelated query below min_semantic_score returns empty list
        noise_res = self.runtime.tools.search(query="unrelated baking")
        self.assertTrue(noise_res["ok"])
        self.assertEqual(noise_res["result"]["results"], [])

    def test_paraphrase_seeded_get_context_expands_graph_with_hub_damping(self) -> None:
        kv_paper = self.runtime.tools.create_paper_card(
            title="H2O Eviction",
            sections={"summary": "KV-cache heavy hitter eviction."},
            relative_path="library/papers/kv/h2o.md",
        )
        kv_note = self.runtime.tools.create_note(
            title="Decode Latency",
            content="Follow-up benchmarks referencing [[h2o]].",
            relative_path="notes/projects/decode-latency.md",
        )
        # Distractor leaf behind a large MOC hub
        leaves = []
        for idx in range(10):
            leaf = self.runtime.tools.create_note(
                title=f"Misc {idx}",
                content="Unrelated administrative log.",
                relative_path=f"archive/2026/misc-{idx}.md",
            )
            leaves.append(leaf["result"]["wikilink"])
        self.runtime.tools.create_note(
            title="MOC Hub",
            content="Links: [[h2o]] " + " ".join(f"[[{stem}]]" for stem in leaves),
            relative_path="notes/inbox/moc-hub.md",
        )

        ctx = self.runtime.tools.get_context(
            query="shrinking decoder memory",
            max_objects=3,
            max_hops=2,
        )
        self.assertTrue(ctx["ok"])
        included = [item["id"] for item in ctx["result"]["objects_included"]]
        self.assertIn(kv_paper["result"]["id"], included)
        self.assertIn(kv_note["result"]["id"], included)
        self.assertNotIn(
            "archive/2026/misc-0.md",
            [i["path"] for i in ctx["result"]["objects_included"]],
        )

    def test_query_vector_cache_avoids_reembedding_on_retry_and_pagination(self) -> None:
        note = self.runtime.tools.create_note(
            title="KV-cache Notes",
            content="KV-cache experiments.",
        )
        self.assertTrue(note["ok"])
        # Modify mtime so live reconciliation triggers a retry loop.
        disk_path = self.runtime.settings.vault_path / note["result"]["path"]
        st = disk_path.stat()
        os.utime(disk_path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        self.provider.query_calls.clear()
        self.runtime.tools.search(query="shrinking decoder memory", top_k=5, offset=0)
        self.runtime.tools.search(query="shrinking decoder memory", top_k=5, offset=1)
        self.assertEqual(self.provider.query_calls, ["shrinking decoder memory"])

    def test_runtime_query_error_degrades_hybrid_and_errors_on_semantic(self) -> None:
        note = self.runtime.tools.create_note(
            title="KV-cache Study",
            content="KV-cache eviction details.",
        )
        self.assertTrue(note["ok"])
        self.provider.fail_query = True

        degraded = self.runtime.tools.search(query="KV-cache")
        self.assertTrue(degraded["ok"])
        self.assertEqual(degraded["result"]["search_mode"], "lexical")
        self.assertEqual(
            [r["id"] for r in degraded["result"]["results"]],
            [note["result"]["id"]],
        )

        semantic_err = self.runtime.tools.search(query="KV-cache", search_mode="semantic")
        self.assertFalse(semantic_err["ok"])
        self.assertEqual(semantic_err["error"]["code"], "EMBEDDINGS_UNAVAILABLE")

        ctx_err = self.runtime.tools.get_context(query="KV-cache", search_mode="semantic")
        self.assertFalse(ctx_err["ok"])
        self.assertEqual(ctx_err["error"]["code"], "EMBEDDINGS_UNAVAILABLE")

    def test_hybrid_search_skips_embed_when_model_has_no_embeddings(self) -> None:
        note = self.runtime.tools.create_note(
            title="KV-cache Unembedded",
            content="KV-cache notes before backfill.",
        )
        self.assertTrue(note["ok"])
        conn = self.runtime.index.connection
        assert conn is not None
        with conn:
            conn.execute("DELETE FROM embeddings")

        self.provider.query_calls.clear()
        res = self.runtime.tools.search(query="KV-cache")
        self.assertTrue(res["ok"])
        self.assertEqual(res["result"]["search_mode"], "lexical")
        self.assertEqual([r["id"] for r in res["result"]["results"]], [note["result"]["id"]])
        self.assertEqual(self.provider.query_calls, [])

    def test_hybrid_search_skips_embed_when_only_other_dims_exist(self) -> None:
        note = self.runtime.tools.create_note(
            title="KV-cache MRL",
            content="KV-cache notes stored at a different dimension.",
        )
        self.assertTrue(note["ok"])
        conn = self.runtime.index.connection
        assert conn is not None
        with conn:
            conn.execute("UPDATE embeddings SET dims = 8 WHERE model_id = ?", ("synthetic-v1",))

        self.provider.query_calls.clear()
        res = self.runtime.tools.search(query="KV-cache")
        self.assertTrue(res["ok"])
        self.assertEqual(res["result"]["search_mode"], "lexical")
        self.assertEqual([r["id"] for r in res["result"]["results"]], [note["result"]["id"]])
        self.assertEqual(self.provider.query_calls, [])

    def test_query_vector_cache_separates_provider_instances_with_same_model_id(self) -> None:
        note = self.runtime.tools.create_note(
            title="KV-cache Provider Swap",
            content="KV-cache eviction details.",
        )
        self.assertTrue(note["ok"])

        self.provider.query_calls.clear()
        self.runtime.tools.search(query="shrinking decoder memory")
        self.assertEqual(self.provider.query_calls, ["shrinking decoder memory"])

        replacement = _SemanticConceptProvider({"kv-cache": [1.0, 0.0, 0.0, 0.0]})
        self.runtime.index.embedding_provider = replacement
        self.runtime.tools.search(query="shrinking decoder memory")
        self.assertEqual(replacement.query_calls, ["shrinking decoder memory"])


class DisabledEmbeddingsAndMCPContractTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = Path(self.tempdir.name)
        self.env = patch.dict(
            "os.environ",
            {
                "SHARDMIND_VAULT_PATH": str(self.root / "vault"),
                "SHARDMIND_SQLITE_PATH": str(self.root / "var" / "shardmind.sqlite3"),
                "SHARDMIND_SHARED_PATH": str(PROJECT_ROOT / "shared"),
                "SHARDMIND_EMBEDDING_BACKEND": "none",
                "SHARDMIND_EMBEDDING_MODEL": "",
                "SHARDMIND_EMBEDDING_URL": "",
                "SHARDMIND_EMBEDDING_DIMENSIONS": "",
                "SHARDMIND_EMBEDDING_IDLE_SECONDS": "",
                "SHARDMIND_MIN_SEMANTIC_SCORE": "",
            },
            clear=False,
        )
        self.env.start()
        self.addCleanup(self.env.stop)
        self.runtime = build_runtime()
        self.addCleanup(self.runtime.close)

    def test_disabled_embeddings_degrades_hybrid_and_errors_semantic(self) -> None:
        note = self.runtime.tools.create_note(title="Alpha", content="unique lexical phrase")
        self.assertTrue(note["ok"])

        hybrid = self.runtime.tools.search(query="unique lexical phrase")
        self.assertTrue(hybrid["ok"])
        self.assertEqual(hybrid["result"]["search_mode"], "lexical")
        self.assertEqual([r["id"] for r in hybrid["result"]["results"]], [note["result"]["id"]])

        sem = self.runtime.tools.search(query="unique lexical phrase", search_mode="semantic")
        self.assertFalse(sem["ok"])
        self.assertEqual(sem["error"]["code"], "EMBEDDINGS_UNAVAILABLE")

    def test_mcp_contract_15_tools_strict_search_mode_and_report_keys(self) -> None:
        server = register_tools(FastMCP("ShardMind"), self.runtime.tools)
        tools = server._tool_manager._tools  # noqa: SLF001
        self.assertEqual(len(tools), 15)
        self.assertEqual(tools["shardmind_reindex_all"].parameters["properties"], {})
        self.assertEqual(tools["shardmind_sync_index"].parameters["properties"], {})

        with self.assertRaises(ToolError):
            anyio.run(
                tools["shardmind_search"].run,
                {"query": "hello", "search_mode": "bogus"},
            )
        with self.assertRaises(ToolError):
            anyio.run(
                tools["shardmind_get_context"].run,
                {"query": "hello", "search_mode": "bogus"},
            )

        expected_embed_keys = {
            "embedding_backend",
            "embedding_model",
            "embedded_documents",
            "embedded_chunks",
            "embedding_errors",
        }
        rebuilt = self.runtime.tools.reindex_all()
        self.assertTrue(rebuilt["ok"])
        self.assertTrue(expected_embed_keys.issubset(rebuilt["result"].keys()))

        synced = self.runtime.tools.sync_index()
        self.assertTrue(synced["ok"])
        self.assertTrue(expected_embed_keys.issubset(synced["result"].keys()))


if __name__ == "__main__":
    unittest.main()

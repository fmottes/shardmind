from __future__ import annotations

import json
import unittest
from pathlib import Path
from unittest.mock import patch

from evals.retrieval_eval import DEFAULT_FIXTURE_PATH, run_retrieval_eval
from shardmind.embeddings.base import EmbeddingError
from shardmind.embeddings.hash_provider import HashEmbeddingProvider
from shardmind.vault.links import extract_wikilinks


class RetrievalEvalTest(unittest.TestCase):
    def test_fixture_wikilinks_resolve(self) -> None:
        fixture = json.loads(DEFAULT_FIXTURE_PATH.read_text(encoding="utf-8"))
        objects = fixture["objects"]
        valid_stems = {Path(obj["relative_path"]).stem.casefold() for obj in objects}
        valid_paths = {obj["relative_path"].removesuffix(".md").casefold() for obj in objects}

        unresolved: list[tuple[str, str]] = []
        for obj in objects:
            texts: list[str] = []
            if obj["type"] == "note":
                texts.append(obj.get("content", ""))
            else:
                texts.extend(obj.get("sections", {}).values())
            for text in texts:
                for link in extract_wikilinks(text):
                    if link.target_path:
                        rel_no_ext = link.target_path.removesuffix(".md").casefold()
                        if rel_no_ext not in valid_paths:
                            unresolved.append((obj["key"], link.target_ref))
                    elif link.target_stem.casefold() not in valid_stems:
                        unresolved.append((obj["key"], link.target_ref))

        self.assertEqual(unresolved, [], f"Unresolved fixture wikilinks: {unresolved}")

    def test_lexical_and_context_graph_meet_regression_floors(self) -> None:
        report = run_retrieval_eval()
        categories = report["categories"]

        # Cross-section multi-term FTS5 matching scores R@5=1.000 and MRR@5=1.000.
        lexical = categories["lexical"]
        self.assertGreaterEqual(lexical["recall_at_5"], 0.95, lexical)
        self.assertGreaterEqual(lexical["mrr_at_5"], 0.95, lexical)

        # Degree-normalized PPR hub damping scores R@5=0.938, R@K=1.000, MRR@5=0.438, zero excl.
        context_graph = categories["context_graph"]
        self.assertGreaterEqual(context_graph["recall_at_5"], 0.90, context_graph)
        self.assertGreaterEqual(context_graph["recall_at_k"], 0.95, context_graph)
        self.assertGreaterEqual(context_graph["mrr_at_5"], 0.40, context_graph)
        self.assertEqual(context_graph["must_exclude_violations"], 0, context_graph)

        # Diagnostic baseline for Milestone 6 semantic/hybrid retrieval (no high floor yet).
        semantic = categories["semantic_paraphrase"]
        for metric in ("recall_at_3", "recall_at_5", "recall_at_k", "hit_at_5", "mrr_at_5"):
            value = semantic[metric]
            self.assertIsInstance(value, float)
            self.assertGreaterEqual(value, 0.0)
            self.assertLessEqual(value, 1.0)

        # Negative/irrelevant queries must return zero false positives.
        negative = categories["negative_irrelevant"]
        self.assertEqual(negative["false_positives"], 0, negative)

        # Semantic-seeded context cases run cleanly under lexical-only fallback.
        ctx_sem = categories["context_semantic_graph"]
        self.assertEqual(ctx_sem["must_exclude_violations"], 0, ctx_sem)

    def test_reports_lexical_fallback_on_embedding_failure(self) -> None:
        with (
            patch.object(
                HashEmbeddingProvider, "embed_documents", side_effect=EmbeddingError("offline")
            ),
            self.assertLogs(level="WARNING"),
        ):
            report = run_retrieval_eval(embedding_backend="hash")
        self.assertTrue(report["degraded"])
        self.assertEqual(report["embedding_coverage"]["documents"], 0)
        self.assertGreater(report["effective_modes"]["lexical"], 0)
        self.assertNotIn("hybrid", report["effective_modes"])

    def test_retrieval_eval_runs_with_hash_backend(self) -> None:
        with patch.dict("os.environ", {"SHARDMIND_EMBEDDING_TIMEOUT_SECONDS": "invalid"}):
            report = run_retrieval_eval(embedding_backend="hash")
        self.assertFalse(report["degraded"])
        self.assertGreater(report["effective_modes"]["hybrid"], 0)
        self.assertEqual(
            set(report["categories"].keys()),
            {
                "lexical",
                "context_graph",
                "semantic_paraphrase",
                "negative_irrelevant",
                "context_semantic_graph",
            },
        )
        self.assertGreaterEqual(report["categories"]["lexical"]["recall_at_5"], 0.95)
        self.assertEqual(report["categories"]["context_graph"]["must_exclude_violations"], 0)


if __name__ == "__main__":
    unittest.main()

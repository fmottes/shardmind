from __future__ import annotations

import builtins
import sqlite3
import tempfile
import unittest
from collections.abc import Sequence
from pathlib import Path
from typing import Any
from unittest.mock import patch

from shardmind.bootstrap import build_runtime
from shardmind.embeddings import EmbeddingError, HashEmbeddingProvider
from shardmind.index.schema import SCHEMA_VERSION
from shardmind.index.service import IndexService
from shardmind.index.vectors import (
    backfill_embeddings,
    build_embedding_chunks,
    search_vectors,
    split_section_text,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class _TrackingProvider:
    def __init__(
        self,
        *,
        model_id: str = "track-v1",
        dimensions: int = 128,
        fail_next: bool = False,
    ) -> None:
        self._inner = HashEmbeddingProvider(dimensions=dimensions, model_id=model_id)
        self.doc_batches: list[list[str]] = []
        self.query_calls: list[str] = []
        self.fail_next = fail_next

    @property
    def backend_name(self) -> str:
        return "track"

    @property
    def model_id(self) -> str:
        return self._inner.model_id

    @property
    def dimensions(self) -> int | None:
        return self._inner.dimensions

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        batch = list(texts)
        self.doc_batches.append(batch)
        if self.fail_next:
            raise EmbeddingError("backend offline")
        return self._inner.embed_documents(batch)

    def embed_query(self, text: str) -> list[float]:
        self.query_calls.append(text)
        if self.fail_next:
            raise EmbeddingError("backend offline")
        return self._inner.embed_query(text)

    def close(self) -> None:
        self._inner.close()


class ChunkingAndSchemaV4Test(unittest.TestCase):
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

    def test_split_section_text_windowing_and_boundaries(self) -> None:
        short = "Single short paragraph."
        self.assertEqual(split_section_text(short, max_chars=100), [short])
        self.assertEqual(split_section_text("hello", max_chunks=0), [])
        self.assertEqual(split_section_text("hello", max_chars=0), [])

        long_text = " ".join(f"sentence{i} has content." for i in range(40))
        windows = split_section_text(long_text, max_chars=150, overlap=30, max_chunks=5)
        self.assertGreater(len(windows), 1)
        self.assertLessEqual(len(windows), 5)
        self.assertTrue(all(len(w) <= 150 for w in windows))
        # Verify overlap preserves boundary tokens
        tail_words = set(windows[0].split()[-3:])
        head_words = set(windows[1].split()[:8])
        self.assertTrue(tail_words & head_words)

    def test_build_embedding_chunks_filters_sections_and_title_fallback(self) -> None:
        paper_chunks = [
            ("Title", "Attention Is All You Need"),
            ("Citekey", "vaswani2017attention"),
            ("Authors", "Ashish Vaswani"),
            ("Year", "2017"),
            ("URL", "https://example.com/paper"),
            ("Related links", "[[other-paper]]"),
            ("Summary", "Replaces recurrence with self-attention."),
            ("Main claims", "Achieves strong BLEU with parallel training."),
        ]
        specs = build_embedding_chunks("Attention Is All You Need", "paper-card", paper_chunks)
        self.assertEqual([s.section_name for s in specs], ["Summary", "Main claims"])
        self.assertTrue(specs[0].embed_text.startswith("Attention Is All You Need\nSummary: "))

        unread_specs = build_embedding_chunks(
            "Unread Stub Paper",
            "paper-card",
            [("Title", "Unread Stub Paper"), ("URL", "https://example.com")],
        )
        self.assertEqual(len(unread_specs), 1)
        self.assertEqual(unread_specs[0].section_name, "Title")
        self.assertEqual(unread_specs[0].embed_text, "Unread Stub Paper")

    def test_schema_v4_indexes_and_v3_to_v4_migration_skips_startup_embed(self) -> None:
        # Build a v3 SQLite DB with one row.
        legacy_db = self.root / "var" / "legacy-v3.sqlite3"
        legacy_db.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(legacy_db)
        conn.executescript(
            """
            CREATE TABLE documents (
                id TEXT PRIMARY KEY, type TEXT NOT NULL, title TEXT NOT NULL,
                path TEXT NOT NULL, tags TEXT NOT NULL, updated_at TEXT NOT NULL,
                normalized_title TEXT NOT NULL DEFAULT '', url TEXT NOT NULL DEFAULT '',
                citekey TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT '',
                year INTEGER, mtime_ns INTEGER NOT NULL DEFAULT 0, size INTEGER NOT NULL DEFAULT 0,
                stem TEXT NOT NULL DEFAULT '', stem_fold TEXT NOT NULL DEFAULT ''
            );
            CREATE TABLE embeddings (
                document_id TEXT NOT NULL,
                section_name TEXT NOT NULL,
                vector BLOB,
                FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
            );
            INSERT INTO documents(id, type, title, path, tags, updated_at)
            VALUES ('old-v3', 'note', 'Old v3', 'notes/inbox/old.md', '', '2026-01-01T00:00:00Z');
            PRAGMA user_version = 3;
            """
        )
        conn.close()

        # Seed a real note in the vault using a separate runtime.
        seed_rt = build_runtime()
        try:
            note, _ = seed_rt.vault.create_note(title="Migrated", content="hello semantic world")
        finally:
            seed_rt.close()

        fake_provider = _TrackingProvider()
        with (
            patch.dict("os.environ", {"SHARDMIND_SQLITE_PATH": str(legacy_db)}, clear=False),
            patch("shardmind.bootstrap.create_embedding_provider", return_value=fake_provider),
        ):
            migrated_rt = build_runtime()
            try:
                self.assertIsNotNone(migrated_rt.index.connection)
                self.assertEqual(
                    migrated_rt.index.connection.execute("PRAGMA user_version").fetchone()[0],
                    SCHEMA_VERSION,
                )
                self.assertFalse(migrated_rt.index.needs_rebuild)
                self.assertIsNotNone(migrated_rt.index.get_path(note.id))
                # Startup migration must NOT invoke the embedding provider.
                self.assertEqual(fake_provider.doc_batches, [])
                index_names = {
                    row[0]
                    for row in migrated_rt.index.connection.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'index'"
                    ).fetchall()
                }
                self.assertIn("embeddings_document_id_idx", index_names)
                self.assertIn("embeddings_model_dims_doc_idx", index_names)

                plan = " ".join(
                    str(row[3])
                    for row in migrated_rt.index.connection.execute(
                        "EXPLAIN QUERY PLAN SELECT document_id FROM embeddings "
                        "WHERE model_id = ? AND dims = ?",
                        ("track-v1", 128),
                    ).fetchall()
                )
                self.assertIn("embeddings_model_dims_doc_idx", plan)

                # Explicit sync_index backfills embeddings for the migrated vault.
                report = migrated_rt.vault.sync_index()
                self.assertEqual(report["embedded_documents"], 1)
                self.assertEqual(report["embedded_chunks"], 1)
                self.assertEqual(report["embedding_errors"], 0)
            finally:
                migrated_rt.close()


class IncrementalEmbeddingsAndSearchTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = Path(self.tempdir.name)
        self.provider = _TrackingProvider(model_id="model-a", dimensions=128)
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
        self.provider_patch = patch(
            "shardmind.bootstrap.create_embedding_provider",
            return_value=self.provider,
        )
        self.provider_patch.start()
        self.addCleanup(self.provider_patch.stop)
        self.runtime = build_runtime()
        self.addCleanup(self.runtime.close)

    def test_metadata_edits_and_moves_skip_reembedding_and_section_edits_diff(self) -> None:
        card, _ = self.runtime.vault.create_paper_card(
            title="Graph Retrieval Paper",
            tags=["graph"],
            status="unread",
            sections={
                "summary": "Personalized PageRank over citations.",
                "main_claims": "Improves multi-hop recall substantially.",
            },
        )
        # Initial create embedded 2 semantic sections.
        self.assertEqual(len(self.provider.doc_batches), 1)
        self.assertEqual(len(self.provider.doc_batches[0]), 2)
        self.provider.doc_batches.clear()

        # Tag-only and status-only edits trigger ZERO re-embeddings.
        self.runtime.vault.update_paper_card_with_report(
            card.id,
            metadata={"status": "reviewed"},
            add_tags=["memory"],
            mode="refresh",
        )
        self.assertEqual(self.provider.doc_batches, [])

        # Move triggers ZERO re-embeddings.
        self.runtime.vault.move_object(card.id, "library/papers/graphs/graph-paper.md")
        self.assertEqual(self.provider.doc_batches, [])

        # Editing only main_claims re-embeds ONLY that 1 section.
        self.runtime.vault.update_paper_card_with_report(
            card.id,
            sections={"main_claims": "Outperforms flat retrieval on multi-hop benchmarks."},
            mode="refresh",
        )
        self.assertEqual(len(self.provider.doc_batches), 1)
        self.assertEqual(len(self.provider.doc_batches[0]), 1)
        self.assertIn("Main claims:", self.provider.doc_batches[0][0])
        self.provider.doc_batches.clear()

        # Editing title changes content_hash for all sections -> re-embeds both.
        self.runtime.vault.update_paper_card_with_report(
            card.id,
            metadata={"title": "Renamed Graph Retrieval Paper"},
            mode="refresh",
        )
        self.assertEqual(len(self.provider.doc_batches), 1)
        self.assertEqual(len(self.provider.doc_batches[0]), 2)

    def test_model_isolation_and_backfill_without_disk_reparse(self) -> None:
        note, _ = self.runtime.vault.create_note(
            title="Neural Memory",
            content="Sparse associative memory networks for long context.",
        )
        conn = self.runtime.index.connection
        assert conn is not None
        q_a = self.provider.embed_query("associative memory networks")
        hits_a = search_vectors(conn, q_a, "model-a", min_score=0.1)
        self.assertEqual([h.id for h in hits_a], [note.id])
        # Different model_id must never return model-a vectors.
        hits_b_empty = search_vectors(conn, q_a, "model-b", min_score=0.1)
        self.assertEqual(hits_b_empty, [])

        # Switch to model-b on the same IndexService and run sync_index().
        provider_b = _TrackingProvider(model_id="model-b", dimensions=128)
        self.runtime.index.embedding_provider = provider_b
        with patch.object(
            self.runtime.vault,
            "_safe_parse_object_path",
            side_effect=AssertionError("unchanged files must not be re-parsed"),
        ):
            report = self.runtime.vault.sync_index()
        self.assertEqual(report["unchanged"], 1)
        self.assertEqual(report["embedded_documents"], 1)
        self.assertEqual(report["embedded_chunks"], 1)
        self.assertEqual(report["embedding_model"], "model-b")

        hits_b = search_vectors(conn, provider_b.embed_query("associative memory"), "model-b")
        self.assertEqual([h.id for h in hits_b], [note.id])

    def test_writes_succeed_when_embedding_backend_fails_and_sync_backfills(self) -> None:
        self.provider.fail_next = True
        note, _ = self.runtime.vault.create_note(
            title="Resilient Note",
            content="Canonical write stays safe.",
        )
        card, _ = self.runtime.vault.create_paper_card(
            title="Resilient Paper",
            sections={"summary": "Paper survives offline embeddings."},
        )
        self.runtime.vault.append_to_note(note.id, "Appended line.")
        self.runtime.vault.update_note(note.id, metadata={"tags": ["safe"]})
        self.runtime.vault.update_paper_card_sections(
            card.id,
            sections={"why_relevant": "Tests fault tolerance."},
            mode="fill-empty",
        )
        # FTS5 lexical search works even though embedding backend was offline.
        self.assertEqual([r.id for r in self.runtime.index.search("Canonical")], [note.id])

        # Backfill fails fast (only 1 batch attempt when offline).
        self.provider.doc_batches.clear()
        failed_report = self.runtime.vault.sync_index()
        self.assertEqual(failed_report["embedding_errors"], 1)
        self.assertEqual(failed_report["embedded_documents"], 0)

        # Once backend recovers, sync_index backfills all missing docs.
        self.provider.fail_next = False
        recovered_report = self.runtime.vault.sync_index()
        self.assertEqual(recovered_report["embedding_errors"], 0)
        self.assertEqual(recovered_report["embedded_documents"], 2)
        self.assertEqual(recovered_report["embedded_chunks"], 3)

    def test_search_vectors_filters_cutoff_and_stdlib_fallback(self) -> None:
        p1, _ = self.runtime.vault.create_paper_card(
            title="Memory Paper 2023",
            year=2023,
            status="unread",
            tags=["memory"],
            sections={"summary": "Long-term memory paging for agents."},
            relative_path="library/papers/mem/p1.md",
        )
        p2, _ = self.runtime.vault.create_paper_card(
            title="Memory Paper 2025",
            year=2025,
            status="reviewed",
            tags=["memory", "graph"],
            sections={"summary": "Long-term memory graph retrieval for agents."},
            relative_path="library/papers/mem/p2.md",
        )
        self.runtime.vault.create_note(
            title="Cooking Recipe",
            content="Sourdough bread fermentation baking temperature.",
            tags=["food"],
            relative_path="notes/inbox/cooking.md",
        )

        conn = self.runtime.index.connection
        assert conn is not None
        q_vec = self.provider.embed_query("long-term memory graph retrieval agents")

        filtered = search_vectors(
            conn,
            q_vec,
            "model-a",
            object_types=["paper-card"],
            path_scope="library/papers/mem",
            tags=["GRAPH"],
            status="reviewed",
            year=2025,
            year_min=2024,
            year_max=2026,
            min_score=0.05,
        )
        self.assertEqual([h.id for h in filtered], [p2.id])

        # Verify year_max excludes p2 and selects p1.
        older = search_vectors(conn, q_vec, "model-a", year_max=2024, min_score=0.05)
        self.assertEqual([h.id for h in older], [p1.id])

        # Verify min_score cutoff suppresses unrelated cooking note.
        strict = search_vectors(conn, q_vec, "model-a", min_score=0.2)
        self.assertNotIn("Cooking Recipe", [h.title for h in strict])

        # Verify stdlib fallback matches when numpy import raises ImportError.
        real_import = builtins.__import__

        def block_numpy(name: str, *args: Any, **kwargs: Any) -> Any:
            if name == "numpy":
                raise ImportError("no numpy")
            return real_import(name, *args, **kwargs)

        with patch.object(builtins, "__import__", side_effect=block_numpy):
            stdlib_hits = search_vectors(conn, q_vec, "model-a", top_k=5, min_score=0.05)
        normal_hits = search_vectors(conn, q_vec, "model-a", top_k=5, min_score=0.05)
        self.assertEqual([h.id for h in stdlib_hits], [h.id for h in normal_hits])
        for left, right in zip(stdlib_hits, normal_hits, strict=True):
            self.assertAlmostEqual(left.score, right.score, places=5)

    def test_backfill_none_provider_is_noop(self) -> None:
        index = IndexService(self.root / "var" / "plain.sqlite3")
        try:
            assert index.connection is not None
            report = backfill_embeddings(index.connection, None)
            self.assertEqual(report.embedding_backend, "none")
            self.assertEqual(report.embedded_documents, 0)
        finally:
            index.close()

    def test_search_vectors_ignores_corrupt_nan_vectors(self) -> None:
        import struct

        note, _ = self.runtime.vault.create_note(
            title="Valid Note",
            content="Sparse memory retrieval notes.",
        )
        corrupt_note, _ = self.runtime.vault.create_note(
            title="Corrupt Vector Note",
            content="Unrelated filler text.",
        )
        conn = self.runtime.index.connection
        assert conn is not None
        nan_blob = struct.pack("<128f", *([float("nan")] * 128))
        with conn:
            conn.execute(
                "UPDATE embeddings SET vector = ? WHERE document_id = ? AND model_id = ?",
                (nan_blob, corrupt_note.id, "model-a"),
            )
        hits = search_vectors(
            conn,
            self.provider.embed_query("sparse memory retrieval"),
            "model-a",
            min_score=0.05,
        )
        self.assertEqual([h.id for h in hits], [note.id])

    def test_malformed_provider_vectors_do_not_break_writes_or_sync(self) -> None:
        class _BadVectorProvider:
            def __init__(self, payload: list[list[float]]) -> None:
                self._payload = payload

            @property
            def backend_name(self) -> str:
                return "bad"

            @property
            def model_id(self) -> str:
                return "bad-v1"

            @property
            def dimensions(self) -> int | None:
                return None

            def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
                _ = texts
                return self._payload

            def embed_query(self, text: str) -> list[float]:
                _ = text
                return [1.0, 0.0]

            def close(self) -> None:
                return None

        for label, bad_payload in (
            ("empty", [[]]),
            ("nan", [[float("nan"), 1.0]]),
            ("ragged", [[1.0, 0.0], [1.0, 0.0, 0.0]]),
        ):
            with self.subTest(case=label):
                self.runtime.index.embedding_provider = _BadVectorProvider(bad_payload)
                note, _ = self.runtime.vault.create_note(
                    title=f"Safe {label}",
                    content="First paragraph" if label != "ragged" else "Body",
                )
                self.assertIsNotNone(self.runtime.index.get_path(note.id))
                report = self.runtime.vault.sync_index()
                self.assertEqual(report["embedding_errors"], 1)

    def test_search_vectors_tie_breaks_by_chunk_index(self) -> None:
        import struct

        note, _ = self.runtime.vault.create_note(
            title="Tie Note",
            content="Single content body.",
        )
        conn = self.runtime.index.connection
        assert conn is not None
        unit_blob = struct.pack("<128f", *([1.0] + [0.0] * 127))
        with conn:
            conn.execute(
                "DELETE FROM embeddings WHERE document_id = ? AND model_id = ?",
                (note.id, "model-a"),
            )
            conn.executemany(
                """
                INSERT INTO embeddings(
                    document_id, section_name, chunk_index, model_id,
                    dims, content_hash, chunk_text, vector
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (note.id, "Content", 2, "model-a", 128, "h2", "second chunk", unit_blob),
                    (note.id, "Content", 0, "model-a", 128, "h0", "first chunk", unit_blob),
                ],
            )
        hits = search_vectors(conn, [1.0] + [0.0] * 127, "model-a", min_score=0.5)
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0].snippet, "first chunk")

    def test_search_vectors_two_phase_unfiltered_and_filtered_preserve_metadata(self) -> None:
        import struct

        card, _ = self.runtime.vault.create_paper_card(
            title="Two Phase Paper",
            tags=["alpha", "beta"],
            status="reviewed",
            year=2025,
            sections={
                "summary": "Primary summary chunk.",
                "main_claims": "Secondary main claims chunk.",
            },
            relative_path="library/papers/two-phase.md",
        )
        conn = self.runtime.index.connection
        assert conn is not None
        best_vec = [1.0] + [0.0] * 127
        # Cosine similarity 0.98 is within _SECONDARY_SECTION_MARGIN (0.05) of 1.0.
        secondary_vec = [0.98, 0.198997487421324] + [0.0] * 126
        best_blob = struct.pack("<128f", *best_vec)
        secondary_blob = struct.pack("<128f", *secondary_vec)
        with conn:
            conn.execute(
                "DELETE FROM embeddings WHERE document_id = ? AND model_id = ?",
                (card.id, "model-a"),
            )
            conn.executemany(
                """
                INSERT INTO embeddings(
                    document_id, section_name, chunk_index, model_id,
                    dims, content_hash, chunk_text, vector
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (card.id, "Summary", 0, "model-a", 128, "hs", "Best summary text.", best_blob),
                    (
                        card.id,
                        "Main claims",
                        0,
                        "model-a",
                        128,
                        "hm",
                        "Secondary claims text.",
                        secondary_blob,
                    ),
                ],
            )
        unfiltered = search_vectors(conn, best_vec, "model-a", min_score=0.5)
        filtered = search_vectors(
            conn,
            best_vec,
            "model-a",
            object_types=["paper-card"],
            tags=["alpha"],
            min_score=0.5,
        )
        for result_set in (unfiltered, filtered):
            self.assertEqual(len(result_set), 1)
            hit = result_set[0]
            self.assertEqual(hit.id, card.id)
            self.assertEqual(hit.matched_sections, ["Summary", "Main claims"])
            self.assertEqual(hit.snippet, "Best summary text.")
            self.assertEqual(hit.tags, ["alpha", "beta"])

    def test_backfill_rejects_non_positive_batch_size(self) -> None:
        conn = self.runtime.index.connection
        assert conn is not None
        with self.assertRaises(ValueError):
            backfill_embeddings(conn, self.provider, batch_size=0)

    def test_sync_index_preserves_embeddings_across_manual_disk_moves(self) -> None:
        note, note_path = self.runtime.vault.create_note(
            title="Moved Note",
            content="Persistent semantic content for note.",
            relative_path="notes/inbox/moved-note.md",
        )
        card, card_path = self.runtime.vault.create_paper_card(
            title="Moved Paper",
            citekey="move2026paper",
            sections={"summary": "Persistent semantic summary for paper."},
            relative_path="library/papers/moved-paper.md",
        )
        self.provider.doc_batches.clear()

        vault_root = self.runtime.settings.vault_path
        new_note_rel = "notes/projects/moved-note-renamed.md"
        new_card_rel = "library/papers/sub/moved-paper-renamed.md"
        (vault_root / new_note_rel).parent.mkdir(parents=True, exist_ok=True)
        (vault_root / new_card_rel).parent.mkdir(parents=True, exist_ok=True)
        (vault_root / note_path).replace(vault_root / new_note_rel)
        (vault_root / card_path).replace(vault_root / new_card_rel)

        report = self.runtime.vault.sync_index()
        self.assertEqual(report["added"], 0)
        self.assertEqual(report["updated"], 2)
        self.assertEqual(report["removed"], 0)
        self.assertEqual(report["embedded_documents"], 0)
        self.assertEqual(report["embedded_chunks"], 0)
        self.assertEqual(self.provider.doc_batches, [])
        self.assertEqual(self.runtime.index.get_path(note.id), new_note_rel)
        self.assertEqual(self.runtime.index.get_path(card.id), new_card_rel)

    def test_sync_index_citekey_reuse_and_conflicting_move_cleanup(self) -> None:
        from shardmind.models import PaperCard
        from shardmind.vault.markdown import render_paper_card

        vault_root = self.runtime.settings.vault_path
        existing, _ = self.runtime.vault.create_paper_card(
            title="Keeper Paper",
            citekey="keep2026one",
            relative_path="library/papers/keeper.md",
        )
        deleted_card, deleted_path = self.runtime.vault.create_paper_card(
            title="Deleted Paper",
            citekey="reuse2026key",
            relative_path="library/papers/deleted.md",
        )
        moving_card, moving_path = self.runtime.vault.create_paper_card(
            title="Moving Conflict Paper",
            citekey="move2026old",
            relative_path="library/papers/moving-old.md",
        )

        # Delete deleted_card and create a brand-new card reusing its citekey in one sync.
        (vault_root / deleted_path).unlink()
        reused_card = PaperCard(
            id="paper-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            title="Replacement Paper",
            citekey="reuse2026key",
            created_at="2026-03-18T15:42:00Z",
            updated_at="2026-03-18T15:42:00Z",
        )
        (vault_root / "library/papers/replacement.md").write_text(
            render_paper_card(reused_card),
            encoding="utf-8",
        )

        # Move moving_card AND change its citekey to conflict with existing -> skip & clean old.
        moving_card.citekey = existing.citekey
        (vault_root / moving_path).unlink()
        conflict_rel = "library/papers/moving-conflict.md"
        (vault_root / conflict_rel).write_text(
            render_paper_card(moving_card),
            encoding="utf-8",
        )

        report = self.runtime.vault.sync_index()
        self.assertEqual(report["added"], 1)
        self.assertEqual(report["removed"], 2)
        self.assertIn(conflict_rel, report["skipped_paths"])
        self.assertIsNone(self.runtime.index.get_path(deleted_card.id))
        self.assertIsNone(self.runtime.index.get_path(moving_card.id))
        self.assertEqual(
            self.runtime.index.get_path(reused_card.id),
            "library/papers/replacement.md",
        )

    def test_sync_index_in_place_overwrite_citekey_reuse_and_duplicate_id_cleanup(self) -> None:
        from shardmind.models import Note, NoteProvenance, NoteSections, PaperCard
        from shardmind.vault.markdown import render_note, render_paper_card

        vault_root = self.runtime.settings.vault_path
        # Case A: overwrite a paper card in place with a new ID reusing the same citekey.
        old_card, old_card_path = self.runtime.vault.create_paper_card(
            title="Old Card",
            citekey="inplace2026key",
            relative_path="library/papers/inplace.md",
        )
        new_card = PaperCard(
            id="paper-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            title="New Replacement Card",
            citekey="inplace2026key",
            created_at="2026-03-19T12:00:00Z",
            updated_at="2026-03-19T12:00:00Z",
        )
        (vault_root / old_card_path).write_text(render_paper_card(new_card), encoding="utf-8")

        # Case B: overwrite note_a in place with a duplicate copy of already-indexed note_b.
        note_a, path_a = self.runtime.vault.create_note(
            title="Note A",
            content="Original note A body.",
            relative_path="notes/inbox/a.md",
        )
        note_b, path_b = self.runtime.vault.create_note(
            title="Note B",
            content="Original note B body.",
            relative_path="notes/inbox/b.md",
        )
        dup_copy = Note(
            id=note_b.id,
            title=note_b.title,
            tags=list(note_b.tags),
            provenance=NoteProvenance(created_from="manual"),
            created_at=note_b.created_at,
            updated_at=note_b.updated_at,
            sections=NoteSections(content="Duplicate copy of note B with longer body."),
        )
        (vault_root / path_a).write_text(render_note(dup_copy), encoding="utf-8")

        report = self.runtime.vault.sync_index()
        self.assertEqual(report["added"], 1)
        self.assertEqual(report["removed"], 2)
        self.assertIn(path_a, report["skipped_paths"])
        self.assertIsNone(self.runtime.index.get_path(old_card.id))
        self.assertEqual(self.runtime.index.get_path(new_card.id), old_card_path)
        self.assertIsNone(self.runtime.index.get_path(note_a.id))
        self.assertEqual(self.runtime.index.get_path(note_b.id), path_b)


if __name__ == "__main__":
    unittest.main()

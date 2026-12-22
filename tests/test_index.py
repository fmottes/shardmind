from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from shardmind.bootstrap import build_runtime
from shardmind.index.service import SCHEMA_VERSION, IndexService
from shardmind.vault.ids import short_id

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class IndexServiceTest(unittest.TestCase):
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

    def test_reindex_and_search_note(self) -> None:
        note, path = self.runtime.vault.create_note(
            title="Memory Architecture Idea",
            content="Typed long-term memory for research agents",
            tags=["memory"],
        )
        self.runtime.index.reindex_note(note, path)

        results = self.runtime.index.search("memory")
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].id, note.id)
        self.assertIn("memory", results[0].snippet.lower())

    def test_list_objects_orders_by_recent_update(self) -> None:
        first, first_path = self.runtime.vault.create_note(title="First", content="alpha")
        self.runtime.index.reindex_note(first, first_path)
        second, second_path = self.runtime.vault.create_note(title="Second", content="beta")
        self.runtime.index.reindex_note(second, second_path)

        objects = self.runtime.index.list_objects(object_type="note", limit=10)
        self.assertEqual(objects[0]["id"], second.id)
        self.assertEqual(objects[1]["id"], first.id)

    def test_reindex_and_search_paper_card_sections(self) -> None:
        paper_card, path = self.runtime.vault.create_paper_card(
            title="Memory Systems for Research Agents",
            sections={"notes": "abstract"},
            tags=["memory", "agents"],
        )
        paper_card, path = self.runtime.vault.update_paper_card_sections(
            paper_card.id,
            sections={"summary": "Typed long-term memory for research agents"},
            mode="fill-empty",
        )
        self.runtime.index.reindex_object(paper_card, path)

        results = self.runtime.index.search("memory", object_types=["paper-card"], tags=["memory"])
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].id, paper_card.id)
        self.assertIn("Summary", results[0].matched_sections)

    def test_search_tag_filter_is_case_insensitive(self) -> None:
        note, path = self.runtime.vault.create_note(
            title="Case tag",
            content="hello memory",
            tags=["memory"],
        )
        self.runtime.index.reindex_object(note, path)
        results = self.runtime.index.search(
            "hello",
            object_types=["note"],
            tags=["MEMORY"],
        )
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].id, note.id)

    def test_list_tags_returns_distinct_tags_with_filters(self) -> None:
        note, note_path = self.runtime.vault.create_note(
            title="N1",
            content="alpha",
            tags=["shared", "note-only"],
        )
        paper, paper_path = self.runtime.vault.create_paper_card(
            title="P1",
            sections={"notes": "beta"},
            tags=["shared", "paper-only"],
        )
        self.runtime.index.reindex_object(note, note_path)
        self.runtime.index.reindex_object(paper, paper_path)

        all_tags = self.runtime.index.list_tags(limit=50)
        self.assertEqual(set(all_tags), {"note-only", "paper-only", "shared"})

        note_tags = self.runtime.index.list_tags(object_type="note", limit=50)
        self.assertEqual(set(note_tags), {"note-only", "shared"})

        scoped = self.runtime.index.list_tags(path_scope="notes/", limit=50)
        self.assertEqual(set(scoped), {"note-only", "shared"})

    def test_search_collapses_mixed_object_results(self) -> None:
        note, note_path = self.runtime.vault.create_note(
            title="Memory note",
            content="Memory systems notes",
            tags=["memory"],
        )
        self.runtime.index.reindex_object(note, note_path)
        paper_card, paper_path = self.runtime.vault.create_paper_card(
            title="Memory paper",
            sections={"notes": "memory substrate"},
            tags=["memory"],
        )
        paper_card, paper_path = self.runtime.vault.update_paper_card_sections(
            paper_card.id,
            sections={
                "summary": "memory summary",
                "why_relevant": "memory relevance",
            },
            mode="fill-empty",
        )
        self.runtime.index.reindex_object(paper_card, paper_path)

        results = self.runtime.index.search("memory", top_k=5)
        self.assertEqual({result.type for result in results}, {"note", "paper-card"})

    def test_read_object_repairs_stale_index_path(self) -> None:
        note, path = self.runtime.vault.create_note(title="Repair me", content="body")
        self.runtime.index.reindex_object(note, path)
        source = self.runtime.settings.vault_path / path
        destination = self.runtime.settings.vault_path / "notes" / "scratch" / "2026" / source.name
        destination.parent.mkdir(parents=True, exist_ok=True)
        source.replace(destination)

        fetched, repaired_path = self.runtime.vault.read_object(note.id)
        self.assertEqual(fetched.id, note.id)
        self.assertEqual(
            repaired_path,
            f"notes/scratch/2026/repair-me--{short_id(note.id)}.md",
        )
        self.assertEqual(self.runtime.index.get_path(note.id), repaired_path)

    def test_rebuild_includes_nested_note_and_nested_paper_card_paths(self) -> None:
        note, note_path = self.runtime.vault.create_note(
            title="Nested indexed",
            content="body",
            relative_path="archive/2026/rebuild/nested-note.md",
        )
        paper_card, paper_path = self.runtime.vault.create_paper_card(
            title="Nested paper",
            sections={"notes": "abstract"},
            relative_path="library/papers/ml/rebuild/nested-paper.md",
        )

        self.runtime.index.rebuild(self.runtime.vault.list_objects_strict())

        objects = self.runtime.index.list_objects(limit=10)
        paths = {str(item["path"]) for item in objects}
        self.assertIn(note_path, paths)
        self.assertIn(paper_path, paths)
        self.assertEqual(self.runtime.index.get_path(note.id), note_path)
        self.assertEqual(self.runtime.index.get_path(paper_card.id), paper_path)

    def test_duplicate_detection_uses_index_metadata(self) -> None:
        paper_card, path = self.runtime.vault.create_paper_card(
            title="Duplicate via index",
            url="https://example.com/duplicate",
            citekey="mottes2026gradient",
        )
        self.runtime.index.reindex_object(paper_card, path)
        self.assertEqual(
            self.runtime.index.find_duplicate_paper_card(
                normalized_title="",
                url="",
                citekey="mottes2026gradient",
            ),
            paper_card.id,
        )

    def test_rebuild_restores_manually_added_object(self) -> None:
        note, path = self.runtime.vault.create_note(title="Indexed", content="body")
        self.runtime.index.reindex_object(note, path)
        manual_note, manual_path = self.runtime.vault.create_note(
            title="Manual",
            content="outside index",
        )
        self.runtime.index.remove_object(manual_note.id)

        self.runtime.index.rebuild(self.runtime.vault.list_objects_strict())
        ids = {item["id"] for item in self.runtime.index.list_objects(limit=10)}
        self.assertIn(note.id, ids)
        self.assertIn(manual_note.id, ids)
        self.assertEqual(self.runtime.index.get_path(manual_note.id), manual_path)

    def test_rebuild_keeps_existing_index_when_vault_parse_fails(self) -> None:
        note, path = self.runtime.vault.create_note(title="Safe note", content="body")
        self.runtime.index.reindex_object(note, path)
        bad_path = self.runtime.settings.vault_path / "notes" / "inbox" / "broken.md"
        bad_path.write_text(
            "---\nid: paper-11111111111111111111111111111111\ntype: paper-card\n---\n",
            encoding="utf-8",
        )

        with self.assertRaises(ValueError):
            self.runtime.vault.list_objects_strict()

        objects = self.runtime.index.list_objects(limit=10)
        self.assertEqual([item["id"] for item in objects], [note.id])

    def test_foreign_key_delete_cleans_related_rows(self) -> None:
        note, path = self.runtime.vault.create_note(
            title="Delete rows",
            content="body referencing [[some-target]]",
            tags=["x"],
        )
        self.runtime.index.reindex_object(note, path)
        connection = self.runtime.index.connection
        self.assertIsNotNone(connection)
        self.assertEqual(
            connection.execute(
                "SELECT COUNT(*) FROM links WHERE source_id = ?",
                (note.id,),
            ).fetchone()[0],
            1,
        )
        self.runtime.index.remove_object(note.id)
        chunk_count = connection.execute(
            "SELECT COUNT(*) FROM chunks WHERE document_id = ?",
            (note.id,),
        ).fetchone()[0]
        tag_count = connection.execute(
            "SELECT COUNT(*) FROM tags WHERE document_id = ?",
            (note.id,),
        ).fetchone()[0]
        link_count = connection.execute(
            "SELECT COUNT(*) FROM links WHERE source_id = ?",
            (note.id,),
        ).fetchone()[0]
        self.assertEqual(chunk_count, 0)
        self.assertEqual(tag_count, 0)
        self.assertEqual(link_count, 0)

        # Also verify SQLite ON DELETE CASCADE directly without remove_object helper.
        cascade_note, cascade_path = self.runtime.vault.create_note(
            title="Cascade rows",
            content="body referencing [[another-target]]",
            tags=["y"],
        )
        self.runtime.index.reindex_object(cascade_note, cascade_path)
        self.assertEqual(
            connection.execute(
                "SELECT COUNT(*) FROM links WHERE source_id = ?",
                (cascade_note.id,),
            ).fetchone()[0],
            1,
        )
        with connection:
            connection.execute("DELETE FROM documents WHERE id = ?", (cascade_note.id,))
        self.assertEqual(
            connection.execute(
                "SELECT COUNT(*) FROM links WHERE source_id = ?",
                (cascade_note.id,),
            ).fetchone()[0],
            0,
        )

    def test_connection_pragmas_are_enabled(self) -> None:
        connection = self.runtime.index.connection
        self.assertIsNotNone(connection)
        self.assertEqual(connection.execute("PRAGMA foreign_keys").fetchone()[0], 1)
        self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0].lower(), "wal")
        self.assertEqual(connection.execute("PRAGMA busy_timeout").fetchone()[0], 5000)

    def test_unique_index_exists_for_non_empty_paper_citekeys(self) -> None:
        connection = self.runtime.index.connection
        self.assertIsNotNone(connection)
        indexes = {
            row[1]: row[2] for row in connection.execute("PRAGMA index_list(documents)").fetchall()
        }
        self.assertIn("documents_paper_citekey_unique", indexes)
        self.assertEqual(indexes["documents_paper_citekey_unique"], 1)

    def test_search_fts5_query_safety(self) -> None:
        note, path = self.runtime.vault.create_note(
            title="C++ long-term notes",
            content="References arxiv:2501 and dashes ---",
        )
        self.runtime.index.reindex_object(note, path)

        for query in ("long-term", "arxiv:2501", "C++", '"unclosed', "OR", "---"):
            with self.subTest(query=query):
                results = self.runtime.index.search(query)
                self.assertIsInstance(results, list)

    def test_search_uses_porter_stemming(self) -> None:
        note, path = self.runtime.vault.create_note(
            title="Episodic recall",
            content="Agents consolidate memories over time.",
        )
        self.runtime.index.reindex_object(note, path)

        results = self.runtime.index.search("memory")
        self.assertEqual([item.id for item in results], [note.id])

    def test_search_section_name_is_unindexed(self) -> None:
        note, path = self.runtime.vault.create_note(
            title="Alpha",
            content="Bravo charlie delta",
        )
        self.runtime.index.reindex_object(note, path)

        results = self.runtime.index.search("content")
        self.assertEqual(results, [])

    def test_search_matches_paper_card_citekey(self) -> None:
        card, path = self.runtime.vault.create_paper_card(
            title="Gradient Dynamics",
            citekey="mottes2026gradient",
            sections={"notes": "Optimization study"},
        )
        self.runtime.index.reindex_object(card, path)

        results = self.runtime.index.search("mottes2026gradient")
        self.assertEqual([item.id for item in results], [card.id])
        self.assertIn("Citekey", results[0].matched_sections)

    def test_search_bm25_score_monotonicity(self) -> None:
        for i in range(8):
            filler, filler_path = self.runtime.vault.create_note(
                title=f"Filler {i}",
                content=f"Unrelated topic number {i} about gardening and cooking.",
            )
            self.runtime.index.reindex_object(filler, filler_path)

        weak, weak_path = self.runtime.vault.create_note(
            title="Weekly log",
            content="Mentioned lattice briefly at the end of a long unrelated paragraph "
            "about weather, schedules, groceries, travel, books, music, and tea.",
        )
        strong, strong_path = self.runtime.vault.create_note(
            title="Lattice theory",
            content="Lattice lattice lattice structure for lattice optimization.",
        )
        self.runtime.index.reindex_object(weak, weak_path)
        self.runtime.index.reindex_object(strong, strong_path)

        results = self.runtime.index.search("lattice", top_k=5)
        self.assertEqual([item.id for item in results], [strong.id, weak.id])
        self.assertGreater(results[0].score, results[1].score)

    def test_search_matches_multi_term_query_across_sections(self) -> None:
        paper, paper_path = self.runtime.vault.create_paper_card(
            title="HippoRAG: Neurobiologically Inspired Long-Term Memory",
            sections={"summary": "Combines open IE with Personalized PageRank over graphs."},
        )
        partial, partial_path = self.runtime.vault.create_paper_card(
            title="HippoRAG Follow-up",
            sections={"summary": "Explores entity canonicalization only."},
        )
        self.runtime.index.reindex_object(paper, paper_path)
        self.runtime.index.reindex_object(partial, partial_path)

        results = self.runtime.index.search("HippoRAG Personalized PageRank", top_k=5)
        self.assertEqual([item.id for item in results], [paper.id])
        self.assertIn("Title", results[0].matched_sections)
        self.assertIn("Summary", results[0].matched_sections)

    def test_search_matches_quoted_phrases_across_sections_and_enforces_adjacency(self) -> None:
        matching, matching_path = self.runtime.vault.create_paper_card(
            title="Efficient Streaming with Attention Sinks",
            sections={"summary": "Maintains a sliding window for long generation."},
        )
        non_adjacent, non_adjacent_path = self.runtime.vault.create_paper_card(
            title="Attention across distributed sinks",
            sections={"summary": "Uses a sliding window cache."},
        )
        self.runtime.index.reindex_object(matching, matching_path)
        self.runtime.index.reindex_object(non_adjacent, non_adjacent_path)

        results = self.runtime.index.search('"attention sinks" "sliding window"', top_k=5)
        self.assertEqual([item.id for item in results], [matching.id])
        self.assertIn("Title", results[0].matched_sections)
        self.assertIn("Summary", results[0].matched_sections)

    def test_search_multi_term_respects_filters_and_offset(self) -> None:
        first, first_path = self.runtime.vault.create_paper_card(
            title="SnapKV Prefill Study",
            tags=["kv-cache"],
            sections={"summary": "Observation window selection cuts memory."},
        )
        second, second_path = self.runtime.vault.create_paper_card(
            title="SnapKV Variant",
            tags=["kv-cache"],
            sections={"summary": "Observation window pooling reduces latency."},
        )
        note, note_path = self.runtime.vault.create_note(
            title="Prefill Notes",
            tags=["kv-cache"],
            content="Observation window pooling notes.",
        )
        other_tag, other_tag_path = self.runtime.vault.create_paper_card(
            title="Prefill Unrelated Tag",
            tags=["other"],
            sections={"summary": "Observation window details."},
        )
        for rec, rel in (
            (first, first_path),
            (second, second_path),
            (note, note_path),
            (other_tag, other_tag_path),
        ):
            self.runtime.index.reindex_object(rec, rel)

        filtered = self.runtime.index.search(
            "observation window prefill",
            object_types=["paper-card"],
            tags=["kv-cache"],
            top_k=5,
        )
        self.assertEqual([item.id for item in filtered], [first.id])

        all_kv = self.runtime.index.search(
            "observation window",
            object_types=["paper-card"],
            tags=["kv-cache"],
            top_k=5,
        )
        self.assertEqual({item.id for item in all_kv}, {first.id, second.id})

        paged = self.runtime.index.search(
            "observation window",
            object_types=["paper-card"],
            tags=["kv-cache"],
            top_k=5,
            offset=1,
        )
        self.assertEqual([item.id for item in paged], [all_kv[1].id])

    def test_search_ignores_standalone_punctuation_tokens(self) -> None:
        paper, paper_path = self.runtime.vault.create_paper_card(
            title="HippoRAG Memory",
            sections={"summary": "Uses Personalized PageRank over graphs."},
        )
        self.runtime.index.reindex_object(paper, paper_path)

        for query in ("HippoRAG + PageRank", "HippoRAG — PageRank", "HippoRAG / PageRank"):
            with self.subTest(query=query):
                results = self.runtime.index.search(query, top_k=5)
                self.assertEqual([item.id for item in results], [paper.id])

        for empty_query in ("---", "+ /", '"---"'):
            with self.subTest(query=empty_query):
                self.assertEqual(self.runtime.index.search(empty_query, top_k=5), [])

    def test_path_scope_enforces_directory_boundary_and_escapes_wildcards(self) -> None:
        inbox_note, inbox_path = self.runtime.vault.create_note(
            title="Inbox match",
            content="boundarytoken",
            relative_path="notes/inbox/x.md",
        )
        extra_note, extra_path = self.runtime.vault.create_note(
            title="Inbox extra",
            content="boundarytoken",
            relative_path="notes/inbox-extra/x.md",
        )
        my_dir_note, my_dir_path = self.runtime.vault.create_note(
            title="Underscore dir",
            content="wildcardtoken",
            relative_path="notes/my_dir/x.md",
        )
        my_x_dir_note, my_x_dir_path = self.runtime.vault.create_note(
            title="X dir",
            content="wildcardtoken",
            relative_path="notes/myXdir/x.md",
        )
        for rec, p in (
            (inbox_note, inbox_path),
            (extra_note, extra_path),
            (my_dir_note, my_dir_path),
            (my_x_dir_note, my_x_dir_path),
        ):
            self.runtime.index.reindex_object(rec, p)

        inbox_ids = {
            item.id for item in self.runtime.index.search("boundarytoken", path_scope="notes/inbox")
        }
        self.assertEqual(inbox_ids, {inbox_note.id})
        inbox_list_ids = {
            item["id"] for item in self.runtime.index.list_objects(path_scope="notes/inbox")
        }
        self.assertEqual(inbox_list_ids, {inbox_note.id})

        dir_ids = {
            item.id
            for item in self.runtime.index.search("wildcardtoken", path_scope="notes/my_dir")
        }
        self.assertEqual(dir_ids, {my_dir_note.id})
        dir_list_ids = {
            item["id"] for item in self.runtime.index.list_objects(path_scope="notes/my_dir")
        }
        self.assertEqual(dir_list_ids, {my_dir_note.id})

    def test_rebuild_skips_duplicate_paper_card_citekeys(self) -> None:
        first, first_path = self.runtime.vault.create_paper_card(
            title="First",
            citekey="dup2026key",
        )
        second, second_path = self.runtime.vault.create_paper_card(
            title="Second",
            citekey="other2026key",
        )
        second.citekey = "dup2026key"

        skipped = self.runtime.index.rebuild([(first, first_path), (second, second_path)])
        self.assertEqual(skipped, [second_path])
        self.assertEqual(self.runtime.index.get_path(first.id), first_path)
        self.assertIsNone(self.runtime.index.get_path(second.id))

    def test_schema_v1_to_v2_auto_migration_and_runtime_rebuild(self) -> None:
        note, _ = self.runtime.vault.create_note(title="Vault Note", content="Survived migration")
        legacy_db = self.root / "var" / "legacy.sqlite3"
        legacy_db.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(legacy_db)
        conn.execute(
            """
            CREATE TABLE documents (
                id TEXT PRIMARY KEY,
                type TEXT NOT NULL,
                title TEXT NOT NULL,
                path TEXT NOT NULL,
                tags TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "INSERT INTO documents(id, type, title, path, tags, updated_at) "
            "VALUES ('old-1', 'note', 'Old', 'notes/inbox/old.md', '', '2026-01-01T00:00:00Z')"
        )
        conn.execute("PRAGMA user_version = 0")
        conn.commit()
        conn.close()

        migrated = IndexService(legacy_db)
        try:
            self.assertIsNotNone(migrated.connection)
            version = migrated.connection.execute("PRAGMA user_version").fetchone()[0]
            self.assertEqual(version, SCHEMA_VERSION)
            self.assertTrue(migrated.needs_rebuild)
        finally:
            migrated.close()

        # Re-create a legacy DB with a row and confirm build_runtime() auto-rebuilds from vault.
        conn = sqlite3.connect(legacy_db)
        conn.execute("DROP TABLE documents")
        conn.execute(
            """
            CREATE TABLE documents (
                id TEXT PRIMARY KEY,
                type TEXT NOT NULL,
                title TEXT NOT NULL,
                path TEXT NOT NULL,
                tags TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "INSERT INTO documents(id, type, title, path, tags, updated_at) "
            "VALUES ('old-2', 'note', 'Old2', 'notes/inbox/old2.md', '', '2026-01-01T00:00:00Z')"
        )
        conn.execute("PRAGMA user_version = 0")
        conn.commit()
        conn.close()

        with patch.dict(
            "os.environ",
            {"SHARDMIND_SQLITE_PATH": str(legacy_db)},
            clear=False,
        ):
            rebuilt_runtime = build_runtime()
            self.addCleanup(rebuilt_runtime.close)

        self.assertFalse(rebuilt_runtime.index.needs_rebuild)
        self.assertIsNotNone(rebuilt_runtime.index.get_path(note.id))
        self.assertIsNone(rebuilt_runtime.index.get_path("old-2"))

    def test_migration_drops_legacy_embedding_jobs_referencing_chunks(self) -> None:
        # Pre-v2 databases could carry an embedding_jobs table whose foreign key
        # points at chunks. Dropping chunks while it remains breaks the migration.
        legacy_db = self.root / "var" / "legacy-embedding-jobs.sqlite3"
        legacy_db.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(legacy_db)
        conn.executescript(
            """
            CREATE TABLE documents (
                id TEXT PRIMARY KEY, type TEXT NOT NULL, title TEXT NOT NULL,
                path TEXT NOT NULL, tags TEXT NOT NULL, updated_at TEXT NOT NULL
            );
            CREATE TABLE chunks (
                chunk_id INTEGER PRIMARY KEY AUTOINCREMENT,
                document_id TEXT NOT NULL, section_name TEXT NOT NULL, content TEXT NOT NULL,
                FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
            );
            CREATE TABLE embedding_jobs (
                chunk_id INTEGER PRIMARY KEY,
                document_id TEXT NOT NULL, section_name TEXT NOT NULL,
                content_hash TEXT NOT NULL, queued_at TEXT NOT NULL,
                FOREIGN KEY(chunk_id) REFERENCES chunks(chunk_id) ON DELETE CASCADE,
                FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
            );
            INSERT INTO documents VALUES
                ('old-1', 'note', 'Old', 'notes/inbox/old.md', '', '2026-01-01T00:00:00Z');
            INSERT INTO chunks(document_id, section_name, content) VALUES ('old-1', 'body', 'x');
            INSERT INTO embedding_jobs VALUES (1, 'old-1', 'body', 'h', '2026-01-01T00:00:00Z');
            PRAGMA user_version = 0;
            """
        )
        conn.close()

        migrated = IndexService(legacy_db)
        try:
            self.assertIsNotNone(migrated.connection)
            version = migrated.connection.execute("PRAGMA user_version").fetchone()[0]
            self.assertEqual(version, SCHEMA_VERSION)
            self.assertEqual(migrated.connection.execute("PRAGMA foreign_keys").fetchone()[0], 1)
            self.assertTrue(migrated.needs_rebuild)
            leftover = migrated.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name = 'embedding_jobs'"
            ).fetchone()
            self.assertIsNone(leftover)
        finally:
            migrated.close()

    def test_migration_drops_arbitrary_legacy_tables_views_and_triggers(self) -> None:
        legacy_db = self.root / "var" / "legacy-arbitrary.sqlite3"
        legacy_db.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(legacy_db)
        conn.executescript(
            """
            CREATE TABLE documents (
                id TEXT PRIMARY KEY, type TEXT NOT NULL, title TEXT NOT NULL,
                path TEXT NOT NULL, tags TEXT NOT NULL, updated_at TEXT NOT NULL
            );
            CREATE TABLE chunks (
                chunk_id INTEGER PRIMARY KEY AUTOINCREMENT,
                document_id TEXT NOT NULL, section_name TEXT NOT NULL, content TEXT NOT NULL,
                FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
            );
            CREATE VIRTUAL TABLE chunks_fts USING fts5(
                document_id UNINDEXED, section_name, content
            );
            CREATE TABLE legacy_custom_refs (
                ref_id INTEGER PRIMARY KEY,
                chunk_id INTEGER NOT NULL,
                document_id TEXT NOT NULL,
                FOREIGN KEY(chunk_id) REFERENCES chunks(chunk_id) ON DELETE CASCADE,
                FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
            );
            CREATE VIEW legacy_doc_view AS SELECT id, title FROM documents;
            CREATE TRIGGER legacy_doc_trigger AFTER DELETE ON documents BEGIN
                SELECT 1;
            END;
            INSERT INTO documents VALUES
                ('old-1', 'note', 'Old', 'notes/inbox/old.md', '', '2026-01-01T00:00:00Z');
            INSERT INTO chunks(document_id, section_name, content) VALUES ('old-1', 'body', 'x');
            INSERT INTO legacy_custom_refs VALUES (1, 1, 'old-1');
            PRAGMA user_version = 1;
            """
        )
        conn.close()

        migrated = IndexService(legacy_db)
        try:
            self.assertIsNotNone(migrated.connection)
            self.assertEqual(
                migrated.connection.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION
            )
            self.assertEqual(migrated.connection.execute("PRAGMA foreign_keys").fetchone()[0], 1)
            self.assertTrue(migrated.needs_rebuild)
            leftovers = migrated.connection.execute(
                "SELECT name FROM sqlite_master "
                "WHERE name IN ('legacy_custom_refs', 'legacy_doc_view', 'legacy_doc_trigger')"
            ).fetchall()
            self.assertEqual(leftovers, [])
            note, note_path = self.runtime.vault.create_note(
                title="Post migration", content="verified clean triggers"
            )
            migrated.reindex_note(note, note_path)
            results = migrated.search("verified")
            self.assertEqual([result.id for result in results], [note.id])
        finally:
            migrated.close()

    def test_required_v2_indexes_exist_and_are_used_by_deletes(self) -> None:
        connection = self.runtime.index.connection
        self.assertIsNotNone(connection)
        index_names = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            ).fetchall()
        }
        expected = {
            "documents_type_updated_idx",
            "documents_path_idx",
            "tags_document_id_idx",
            "tags_tag_nocase_doc_idx",
            "chunks_document_id_idx",
        }
        self.assertTrue(expected.issubset(index_names))

        chunks_plan = " ".join(
            str(row[3])
            for row in connection.execute(
                "EXPLAIN QUERY PLAN DELETE FROM chunks WHERE document_id = ?",
                ("note-1",),
            ).fetchall()
        )
        tags_plan = " ".join(
            str(row[3])
            for row in connection.execute(
                "EXPLAIN QUERY PLAN DELETE FROM tags WHERE document_id = ?",
                ("note-1",),
            ).fetchall()
        )
        self.assertIn("chunks_document_id_idx", chunks_plan)
        self.assertNotIn("SCAN ", chunks_plan)
        self.assertIn("tags_document_id_idx", tags_plan)
        self.assertNotIn("SCAN ", tags_plan)

    def test_list_objects_and_search_support_status_year_and_offset_filters(self) -> None:
        p1, p1_path = self.runtime.vault.create_paper_card(
            title="Filter Paper 2022",
            year=2022,
            status="unread",
            sections={"notes": "filtertoken"},
        )
        p2, p2_path = self.runtime.vault.create_paper_card(
            title="Filter Paper 2024",
            year=2024,
            status="reviewed",
            sections={"notes": "filtertoken"},
        )
        p3, p3_path = self.runtime.vault.create_paper_card(
            title="Filter Paper 2026",
            year=2026,
            status="reviewed",
            sections={"notes": "filtertoken"},
        )
        for rec, p in ((p1, p1_path), (p2, p2_path), (p3, p3_path)):
            self.runtime.index.reindex_object(rec, p)

        # list_objects filters
        self.assertEqual(
            {item["id"] for item in self.runtime.index.list_objects(status="reviewed")},
            {p2.id, p3.id},
        )
        self.assertEqual(
            {item["id"] for item in self.runtime.index.list_objects(year=2024)},
            {p2.id},
        )
        self.assertEqual(
            {item["id"] for item in self.runtime.index.list_objects(year_min=2024)},
            {p2.id, p3.id},
        )
        self.assertEqual(
            {item["id"] for item in self.runtime.index.list_objects(year_max=2024)},
            {p1.id, p2.id},
        )
        page1 = self.runtime.index.list_objects(object_type="paper-card", limit=2, offset=0)
        page2 = self.runtime.index.list_objects(object_type="paper-card", limit=2, offset=2)
        self.assertEqual(len(page1), 2)
        self.assertEqual(len(page2), 1)
        self.assertFalse({item["id"] for item in page1} & {item["id"] for item in page2})

        # search filters
        self.assertEqual(
            {item.id for item in self.runtime.index.search("filtertoken", status="reviewed")},
            {p2.id, p3.id},
        )
        self.assertEqual(
            {item.id for item in self.runtime.index.search("filtertoken", year=2022)},
            {p1.id},
        )
        self.assertEqual(
            {
                item.id
                for item in self.runtime.index.search("filtertoken", year_min=2023, year_max=2025)
            },
            {p2.id},
        )
        search_page1 = self.runtime.index.search("filtertoken", top_k=2, offset=0)
        search_page2 = self.runtime.index.search("filtertoken", top_k=2, offset=2)
        self.assertEqual(len(search_page1), 2)
        self.assertEqual(len(search_page2), 1)
        self.assertFalse({item.id for item in search_page1} & {item.id for item in search_page2})

    def test_list_tag_counts_returns_distinct_document_counts(self) -> None:
        n1, n1_path = self.runtime.vault.create_note(
            title="N1",
            content="a",
            tags=["shared", "alpha"],
        )
        n2, n2_path = self.runtime.vault.create_note(
            title="N2",
            content="b",
            tags=["shared", "beta"],
        )
        p1, p1_path = self.runtime.vault.create_paper_card(
            title="P1",
            tags=["shared"],
            sections={"notes": "c"},
        )
        for rec, p in ((n1, n1_path), (n2, n2_path), (p1, p1_path)):
            self.runtime.index.reindex_object(rec, p)

        # Insert a duplicate tag row for n1 to verify COUNT(DISTINCT document_id).
        connection = self.runtime.index.connection
        self.assertIsNotNone(connection)
        with connection:
            connection.execute(
                "INSERT INTO tags(document_id, tag) VALUES (?, ?)", (n1.id, "shared")
            )

        counts = {row["tag"]: row["count"] for row in self.runtime.index.list_tag_counts()}
        self.assertEqual(counts, {"alpha": 1, "beta": 1, "shared": 3})

        note_counts = {
            row["tag"]: row["count"]
            for row in self.runtime.index.list_tag_counts(object_type="note")
        }
        self.assertEqual(note_counts, {"alpha": 1, "beta": 1, "shared": 2})

    def test_rebuild_skips_duplicate_document_ids(self) -> None:
        note, first_path = self.runtime.vault.create_note(
            title="Duplicate ID",
            content="Body text",
            tags=["dup-tag"],
        )
        dup_path = "notes/inbox/duplicate-id-copy.md"

        skipped = self.runtime.index.rebuild([(note, first_path), (note, dup_path)])

        self.assertEqual(skipped, [dup_path])
        self.assertEqual(self.runtime.index.get_path(note.id), first_path)
        connection = self.runtime.index.connection
        self.assertIsNotNone(connection)
        chunk_count = connection.execute(
            "SELECT COUNT(*) FROM chunks WHERE document_id = ?",
            (note.id,),
        ).fetchone()[0]
        tag_count = connection.execute(
            "SELECT COUNT(*) FROM tags WHERE document_id = ?",
            (note.id,),
        ).fetchone()[0]
        self.assertEqual(chunk_count, 2)
        self.assertEqual(tag_count, 1)

    def test_search_propagates_non_fts_operational_error(self) -> None:
        class FailingConnection:
            def __init__(self, exc: sqlite3.OperationalError) -> None:
                self.exc = exc

            def execute(self, *_args: object, **_kwargs: object) -> object:
                raise self.exc

        with patch.object(
            self.runtime.index,
            "connection",
            FailingConnection(sqlite3.OperationalError("database is locked")),
        ):
            with self.assertRaisesRegex(sqlite3.OperationalError, "database is locked"):
                self.runtime.index.search("memory")

        with patch.object(
            self.runtime.index,
            "connection",
            FailingConnection(sqlite3.OperationalError("fts5: syntax error")),
        ):
            self.assertEqual(self.runtime.index.search("memory"), [])

    def test_list_tags_and_counts_tie_break_deterministically(self) -> None:
        first, first_path = self.runtime.vault.create_note(
            title="Lower",
            content="a",
            tags=["alpha"],
        )
        second, second_path = self.runtime.vault.create_note(
            title="Upper",
            content="b",
            tags=["Alpha"],
        )
        self.runtime.index.reindex_object(first, first_path)
        self.runtime.index.reindex_object(second, second_path)

        self.assertEqual(self.runtime.index.list_tags(), ["Alpha", "alpha"])
        self.assertEqual(
            [row["tag"] for row in self.runtime.index.list_tag_counts()],
            ["Alpha", "alpha"],
        )

    def test_schema_v2_to_v3_auto_migration_rebuilds_links(self) -> None:
        target, target_path = self.runtime.vault.create_note(
            title="Target Note",
            content="Destination",
            relative_path="notes/inbox/target-note.md",
        )
        source, _ = self.runtime.vault.create_note(
            title="Source Note",
            content=f"Links to [[{Path(target_path).stem}]]",
            relative_path="notes/inbox/source-note.md",
        )
        legacy_v2_db = self.root / "var" / "legacy-v2.sqlite3"
        legacy_v2_db.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(legacy_v2_db)
        conn.executescript(
            """
            CREATE TABLE documents (
                id TEXT PRIMARY KEY,
                type TEXT NOT NULL,
                title TEXT NOT NULL,
                path TEXT NOT NULL,
                tags TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            INSERT INTO documents VALUES
                ('old-v2', 'note', 'Old', 'notes/inbox/old.md', '', '2026-01-01T00:00:00Z');
            PRAGMA user_version = 2;
            """
        )
        conn.close()

        migrated = IndexService(legacy_v2_db)
        try:
            self.assertIsNotNone(migrated.connection)
            self.assertEqual(
                migrated.connection.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION
            )
            self.assertTrue(migrated.needs_rebuild)
            table = migrated.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='links'"
            ).fetchone()
            self.assertIsNotNone(table)
        finally:
            migrated.close()

        # Recreate a genuine v2 schema (without links, stem, or stem_fold)
        # and confirm build_runtime() auto-rebuilds and indexes links.
        legacy_v2_db.unlink()
        conn = sqlite3.connect(legacy_v2_db)
        conn.executescript(
            """
            CREATE TABLE documents (
                id TEXT PRIMARY KEY,
                type TEXT NOT NULL,
                title TEXT NOT NULL,
                path TEXT NOT NULL,
                tags TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                normalized_title TEXT NOT NULL DEFAULT '',
                url TEXT NOT NULL DEFAULT '',
                citekey TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT '',
                year INTEGER,
                mtime_ns INTEGER NOT NULL DEFAULT 0,
                size INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE chunks (
                chunk_id INTEGER PRIMARY KEY AUTOINCREMENT,
                document_id TEXT NOT NULL,
                section_name TEXT NOT NULL,
                content TEXT NOT NULL,
                FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
            );
            CREATE TABLE tags (
                document_id TEXT NOT NULL,
                tag TEXT NOT NULL,
                FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
            );
            CREATE TABLE embeddings (
                document_id TEXT NOT NULL,
                section_name TEXT NOT NULL,
                vector BLOB,
                FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
            );
            CREATE VIRTUAL TABLE chunks_fts USING fts5(
                document_id UNINDEXED,
                section_name UNINDEXED,
                content,
                content='chunks',
                content_rowid='chunk_id',
                tokenize='porter unicode61'
            );
            CREATE TRIGGER chunks_ai AFTER INSERT ON chunks BEGIN
                INSERT INTO chunks_fts(rowid, document_id, section_name, content)
                VALUES (new.chunk_id, new.document_id, new.section_name, new.content);
            END;
            CREATE TRIGGER chunks_ad AFTER DELETE ON chunks BEGIN
                INSERT INTO chunks_fts(chunks_fts, rowid, document_id, section_name, content)
                VALUES ('delete', old.chunk_id, old.document_id, old.section_name, old.content);
            END;
            CREATE TRIGGER chunks_au AFTER UPDATE ON chunks BEGIN
                INSERT INTO chunks_fts(chunks_fts, rowid, document_id, section_name, content)
                VALUES ('delete', old.chunk_id, old.document_id, old.section_name, old.content);
                INSERT INTO chunks_fts(rowid, document_id, section_name, content)
                VALUES (new.chunk_id, new.document_id, new.section_name, new.content);
            END;
            INSERT INTO documents(id, type, title, path, tags, updated_at)
            VALUES ('old-v2-2', 'note', 'Old2', 'notes/inbox/old2.md', '', '2026-01-01T00:00:00Z');
            PRAGMA user_version = 2;
            """
        )
        conn.close()

        with patch.dict(
            "os.environ",
            {"SHARDMIND_SQLITE_PATH": str(legacy_v2_db)},
            clear=False,
        ):
            rebuilt_runtime = build_runtime()
            self.addCleanup(rebuilt_runtime.close)

        self.assertFalse(rebuilt_runtime.index.needs_rebuild)
        outgoing, unresolved = rebuilt_runtime.index.get_outgoing_links(source.id)
        self.assertEqual([item["id"] for item in outgoing], [target.id])
        self.assertEqual(unresolved, [])
        incoming = rebuilt_runtime.index.get_incoming_links(target.id)
        self.assertEqual([item["id"] for item in incoming], [source.id])

    def test_required_v3_link_indexes_exist_and_are_used(self) -> None:
        connection = self.runtime.index.connection
        self.assertIsNotNone(connection)
        index_names = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            ).fetchall()
        }
        expected = {
            "documents_stem_fold_idx",
            "links_source_id_idx",
            "links_target_stem_fold_idx",
        }
        self.assertTrue(expected.issubset(index_names))

        delete_plan = " ".join(
            str(row[3])
            for row in connection.execute(
                "EXPLAIN QUERY PLAN DELETE FROM links WHERE source_id = ?",
                ("note-1",),
            ).fetchall()
        )
        stem_explain = " ".join(
            str(row[3])
            for row in connection.execute(
                "EXPLAIN QUERY PLAN SELECT id FROM documents WHERE stem_fold IN (?, ?)",
                ("a", "b"),
            ).fetchall()
        )
        incoming_explain = " ".join(
            str(row[3])
            for row in connection.execute(
                """
                EXPLAIN QUERY PLAN
                SELECT l.source_id
                FROM links l
                JOIN documents d ON d.id = l.source_id
                WHERE l.target_stem_fold = ?
                  AND l.source_id != ?
                """,
                ("target", "doc-1"),
            ).fetchall()
        )
        self.assertIn("links_source_id_idx", delete_plan)
        self.assertNotIn("SCAN ", delete_plan)
        self.assertIn("documents_stem_fold_idx", stem_explain)
        self.assertNotIn("SCAN ", stem_explain)
        self.assertIn("links_target_stem_fold_idx", incoming_explain)
        self.assertNotIn("SCAN ", incoming_explain)

    def test_rebuild_is_order_independent_for_links(self) -> None:
        alpha, alpha_path = self.runtime.vault.create_note(
            title="Alpha",
            content="References [[beta-target]]",
            relative_path="notes/inbox/alpha-source.md",
        )
        beta, beta_path = self.runtime.vault.create_note(
            title="Beta",
            content="Target body",
            relative_path="notes/inbox/beta-target.md",
        )
        # alpha appears before beta in rebuild order
        skipped = self.runtime.index.rebuild([(alpha, alpha_path), (beta, beta_path)])
        self.assertEqual(skipped, [])
        outgoing, unresolved = self.runtime.index.get_outgoing_links(alpha.id)
        self.assertEqual([item["id"] for item in outgoing], [beta.id])
        self.assertEqual(unresolved, [])
        incoming = self.runtime.index.get_incoming_links(beta.id)
        self.assertEqual([item["id"] for item in incoming], [alpha.id])

    def test_forward_link_resolves_when_target_is_created_later(self) -> None:
        source, _ = self.runtime.vault.create_note(
            title="Source",
            content="Will cite [[future-note]] later.",
            relative_path="notes/inbox/source.md",
        )
        outgoing, unresolved = self.runtime.index.get_outgoing_links(source.id)
        self.assertEqual(outgoing, [])
        self.assertEqual(unresolved, [{"target": "future-note", "sections": ["Content"]}])

        future, _ = self.runtime.vault.create_note(
            title="Future",
            content="Now I exist.",
            relative_path="notes/inbox/future-note.md",
        )
        outgoing, unresolved = self.runtime.index.get_outgoing_links(source.id)
        self.assertEqual([item["id"] for item in outgoing], [future.id])
        self.assertEqual(unresolved, [])
        incoming = self.runtime.index.get_incoming_links(future.id)
        self.assertEqual([item["id"] for item in incoming], [source.id])

    def test_links_aggregate_sections_include_user_notes_and_ignore_metadata(self) -> None:
        target, _ = self.runtime.vault.create_note(
            title="Target",
            content="body",
            relative_path="notes/inbox/target.md",
        )
        paper, paper_path = self.runtime.vault.create_paper_card(
            title="Title with [[ignored-title-link]]",
            url="https://example.com/[[ignored-url-link]]",
            sections={
                "summary": "See [[target]]",
                "related_links": "Also [[target]] and [[missing-paper]]",
            },
            relative_path="library/papers/paper-card.md",
        )
        # Add a wikilink directly in User notes on disk and reindex.
        disk_path = self.runtime.settings.vault_path / paper_path
        disk_path.write_text(
            disk_path.read_text(encoding="utf-8").replace(
                "# User notes\n", "# User notes\nUser mentions [[target]]\n"
            ),
            encoding="utf-8",
        )
        reloaded, _ = self.runtime.vault.read_paper_card(paper.id)
        self.runtime.index.reindex_object(reloaded, paper_path)

        outgoing, unresolved = self.runtime.index.get_outgoing_links(paper.id)
        self.assertEqual(len(outgoing), 1)
        self.assertEqual(outgoing[0]["id"], target.id)
        self.assertEqual(
            outgoing[0]["sections"],
            ["Summary", "User notes", "Related links"],
        )
        self.assertEqual(
            unresolved,
            [{"target": "missing-paper", "sections": ["Related links"]}],
        )

    def test_self_links_are_excluded(self) -> None:
        note, _ = self.runtime.vault.create_note(
            title="Self",
            content="I reference [[self-ref]] and [[notes/inbox/self-ref]].",
            relative_path="notes/inbox/self-ref.md",
        )
        outgoing, unresolved = self.runtime.index.get_outgoing_links(note.id)
        self.assertEqual(outgoing, [])
        self.assertEqual(unresolved, [])
        self.assertEqual(self.runtime.index.get_incoming_links(note.id), [])

    def test_stem_collision_and_path_disambiguation_are_symmetric(self) -> None:
        shallow, _ = self.runtime.vault.create_note(
            title="Shallow",
            content="shallow",
            relative_path="notes/shared.md",
        )
        deep_exact, _ = self.runtime.vault.create_note(
            title="Deep Exact",
            content="deep",
            relative_path="archive/2026/sub/Shared.md",
        )
        other_deep, _ = self.runtime.vault.create_note(
            title="Other Deep",
            content="other",
            relative_path="notes/project/shared.md",
        )
        linker_stem, _ = self.runtime.vault.create_note(
            title="Linker Stem",
            content="[[shared]]",
            relative_path="notes/inbox/linker-stem.md",
        )
        linker_case, _ = self.runtime.vault.create_note(
            title="Linker Case",
            content="[[Shared]]",
            relative_path="notes/inbox/linker-case.md",
        )
        linker_subpath, _ = self.runtime.vault.create_note(
            title="Linker Subpath",
            content="[[project/shared]]",
            relative_path="notes/inbox/linker-subpath.md",
        )

        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_outgoing_links(linker_stem.id)[0]],
            [shallow.id],
        )
        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_outgoing_links(linker_case.id)[0]],
            [deep_exact.id],
        )
        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_outgoing_links(linker_subpath.id)[0]],
            [other_deep.id],
        )
        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_incoming_links(shallow.id)],
            [linker_stem.id],
        )
        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_incoming_links(deep_exact.id)],
            [linker_case.id],
        )
        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_incoming_links(other_deep.id)],
            [linker_subpath.id],
        )

    def test_link_queries_support_object_types_and_limit(self) -> None:
        paper, _ = self.runtime.vault.create_paper_card(
            title="Cited Paper",
            relative_path="library/papers/cited-paper.md",
        )
        note_target, _ = self.runtime.vault.create_note(
            title="Target Note",
            content="body",
            relative_path="notes/inbox/target-note.md",
        )
        hub, _ = self.runtime.vault.create_note(
            title="Hub Note",
            content="Cites [[cited-paper]] and mentions [[target-note]] and [[dangling]].",
            relative_path="notes/inbox/hub.md",
        )
        citing_paper, _ = self.runtime.vault.create_paper_card(
            title="Citing Paper",
            sections={"related_links": "Follows [[cited-paper]]"},
            relative_path="library/papers/citing-paper.md",
        )

        out_papers, unresolved = self.runtime.index.get_outgoing_links(
            hub.id,
            object_types=["paper-card"],
        )
        self.assertEqual([item["id"] for item in out_papers], [paper.id])
        self.assertEqual(unresolved, [{"target": "dangling", "sections": ["Content"]}])

        out_limited, _ = self.runtime.index.get_outgoing_links(hub.id, limit=1)
        self.assertEqual(len(out_limited), 1)
        self.assertEqual(out_limited[0]["id"], note_target.id)

        in_notes = self.runtime.index.get_incoming_links(paper.id, object_types=["note"])
        self.assertEqual([item["id"] for item in in_notes], [hub.id])
        in_papers = self.runtime.index.get_incoming_links(paper.id, object_types=["paper-card"])
        self.assertEqual([item["id"] for item in in_papers], [citing_paper.id])
        in_limited = self.runtime.index.get_incoming_links(paper.id, limit=1)
        self.assertEqual(len(in_limited), 1)

    def test_unicode_casefold_wikilink_resolution(self) -> None:
        cafe, _ = self.runtime.vault.create_note(
            title="Cafe",
            content="Espresso notes",
            relative_path="notes/inbox/Café.md",
        )
        uber, _ = self.runtime.vault.create_note(
            title="Uber",
            content="German notes",
            relative_path="notes/inbox/Über.md",
        )
        linker, _ = self.runtime.vault.create_note(
            title="Unicode Linker",
            content="See [[café]] and [[über]].",
            relative_path="notes/inbox/unicode-linker.md",
        )

        outgoing, unresolved = self.runtime.index.get_outgoing_links(linker.id)
        self.assertEqual({item["id"] for item in outgoing}, {cafe.id, uber.id})
        self.assertEqual(unresolved, [])
        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_incoming_links(cafe.id)],
            [linker.id],
        )
        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_incoming_links(uber.id)],
            [linker.id],
        )

    def test_distinct_case_links_in_same_section_resolve_both_colliding_files(self) -> None:
        lower, _ = self.runtime.vault.create_note(
            title="Lower Shared",
            content="lower",
            relative_path="notes/shared.md",
        )
        upper, _ = self.runtime.vault.create_note(
            title="Upper Shared",
            content="upper",
            relative_path="archive/2026/sub/Shared.md",
        )
        both_linker, _ = self.runtime.vault.create_note(
            title="Both Linker",
            content="Compare [[shared]] and [[Shared]].",
            relative_path="notes/inbox/both-linker.md",
        )

        outgoing, unresolved = self.runtime.index.get_outgoing_links(both_linker.id)
        self.assertEqual({item["id"] for item in outgoing}, {lower.id, upper.id})
        self.assertEqual(unresolved, [])
        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_incoming_links(lower.id)],
            [both_linker.id],
        )
        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_incoming_links(upper.id)],
            [both_linker.id],
        )

    def test_unicode_nfc_and_nfd_wikilinks_resolve_both_directions(self) -> None:
        cafe_nfd = "Cafe\u0301"
        cafe_nfc = "Caf\u00e9"
        target_nfd, _ = self.runtime.vault.create_note(
            title="Cafe NFD",
            content="coffee",
            relative_path=f"notes/inbox/{cafe_nfd}.md",
        )
        stem_linker_nfc, _ = self.runtime.vault.create_note(
            title="Stem Linker NFC",
            content=f"See [[{cafe_nfc}]]",
            relative_path="notes/inbox/stem-linker-nfc.md",
        )
        path_linker_nfc, _ = self.runtime.vault.create_note(
            title="Path Linker NFC",
            content=f"See [[notes/inbox/{cafe_nfc}]]",
            relative_path="notes/inbox/path-linker-nfc.md",
        )
        target_nfc, _ = self.runtime.vault.create_note(
            title="Uber NFC",
            content="german",
            relative_path="notes/inbox/\u00dcber.md",
        )
        linker_nfd, _ = self.runtime.vault.create_note(
            title="Linker NFD",
            content="See [[U\u0308ber]] and [[notes/inbox/U\u0308ber]].",
            relative_path="notes/inbox/linker-nfd.md",
        )

        for src in (stem_linker_nfc, path_linker_nfc):
            outgoing, unresolved = self.runtime.index.get_outgoing_links(src.id)
            self.assertEqual([item["id"] for item in outgoing], [target_nfd.id])
            self.assertEqual(unresolved, [])
        self.assertEqual(
            {item["id"] for item in self.runtime.index.get_incoming_links(target_nfd.id)},
            {stem_linker_nfc.id, path_linker_nfc.id},
        )

        outgoing_nfd, unresolved_nfd = self.runtime.index.get_outgoing_links(linker_nfd.id)
        self.assertEqual([item["id"] for item in outgoing_nfd], [target_nfc.id])
        self.assertEqual(unresolved_nfd, [])
        self.assertEqual(
            [item["id"] for item in self.runtime.index.get_incoming_links(target_nfc.id)],
            [linker_nfd.id],
        )

    def test_get_ego_graph_hops_direction_and_edges(self) -> None:
        node_d, _ = self.runtime.vault.create_note(
            title="D",
            content="Leaf D",
            relative_path="notes/inbox/node-d.md",
        )
        node_c, _ = self.runtime.vault.create_note(
            title="C",
            content="Links [[node-d]]",
            relative_path="notes/inbox/node-c.md",
        )
        node_b, _ = self.runtime.vault.create_note(
            title="B",
            content="Links [[node-c]]",
            relative_path="notes/inbox/node-b.md",
        )
        node_a, _ = self.runtime.vault.create_note(
            title="A",
            content="Links [[node-b]]",
            relative_path="notes/inbox/node-a.md",
        )

        nodes_1, edges_1, hops_1 = self.runtime.index.get_ego_graph([node_a.id], max_hops=1)
        self.assertEqual(set(nodes_1.keys()), {node_a.id, node_b.id})
        self.assertEqual(hops_1, {node_a.id: 0, node_b.id: 1})
        self.assertEqual(edges_1, [(node_a.id, node_b.id)])

        nodes_2, edges_2, hops_2 = self.runtime.index.get_ego_graph([node_a.id], max_hops=2)
        self.assertEqual(set(nodes_2.keys()), {node_a.id, node_b.id, node_c.id})
        self.assertEqual(hops_2, {node_a.id: 0, node_b.id: 1, node_c.id: 2})
        self.assertEqual(
            set(edges_2),
            {(node_a.id, node_b.id), (node_b.id, node_c.id)},
        )
        self.assertNotIn(node_d.id, nodes_2)

    def test_get_ego_graph_bidirectional_discovery_preserves_directed_edges(self) -> None:
        paper, _ = self.runtime.vault.create_paper_card(
            title="Foundational Paper",
            relative_path="library/papers/foundational-paper.md",
        )
        note_b, _ = self.runtime.vault.create_note(
            title="Related Note B",
            content="Concept detail",
            relative_path="notes/inbox/note-b.md",
        )
        note_a, _ = self.runtime.vault.create_note(
            title="Synthesis Note A",
            content="Cites [[foundational-paper]] and links [[note-b]].",
            relative_path="notes/inbox/note-a.md",
        )

        nodes, edges, hops = self.runtime.index.get_ego_graph([paper.id], max_hops=2)
        self.assertEqual(set(nodes.keys()), {paper.id, note_a.id, note_b.id})
        self.assertEqual(hops, {paper.id: 0, note_a.id: 1, note_b.id: 2})
        self.assertEqual(set(edges), {(note_a.id, paper.id), (note_a.id, note_b.id)})

    def test_get_ego_graph_stem_collision_nfc_nfd_and_max_nodes(self) -> None:
        shallow, _ = self.runtime.vault.create_note(
            title="Shallow",
            content="shadow",
            relative_path="notes/dup-ego.md",
        )
        deep, _ = self.runtime.vault.create_note(
            title="Deep",
            content="shadowed",
            relative_path="archive/2026/dup-ego.md",
        )
        linker, _ = self.runtime.vault.create_note(
            title="Linker",
            content="Links [[dup-ego]]",
            relative_path="notes/inbox/ego-linker.md",
        )
        cafe_nfd, _ = self.runtime.vault.create_note(
            title="Cafe NFD",
            content="espresso",
            relative_path="notes/inbox/Cafe\u0301.md",
        )
        cafe_linker, _ = self.runtime.vault.create_note(
            title="Cafe Linker",
            content="See [[Caf\u00e9]]",
            relative_path="notes/inbox/cafe-linker.md",
        )

        # Deep shadowed file must not pick up linker's edge intended for shallow.
        deep_nodes, deep_edges, _ = self.runtime.index.get_ego_graph([deep.id], max_hops=1)
        self.assertEqual(set(deep_nodes.keys()), {deep.id})
        self.assertEqual(deep_edges, [])

        shallow_nodes, shallow_edges, _ = self.runtime.index.get_ego_graph([shallow.id], max_hops=1)
        self.assertEqual(set(shallow_nodes.keys()), {shallow.id, linker.id})
        self.assertEqual(shallow_edges, [(linker.id, shallow.id)])

        # NFC/NFD parity.
        nfd_nodes, nfd_edges, _ = self.runtime.index.get_ego_graph([cafe_linker.id], max_hops=1)
        self.assertEqual(set(nfd_nodes.keys()), {cafe_linker.id, cafe_nfd.id})
        self.assertEqual(nfd_edges, [(cafe_linker.id, cafe_nfd.id)])

        # max_nodes cap enforcement.
        hub_targets = [
            self.runtime.vault.create_note(
                title=f"Cap {i}",
                content="body",
                relative_path=f"notes/inbox/cap-{i}.md",
            )[0]
            for i in range(5)
        ]
        hub_links = " ".join(f"[[cap-{i}]]" for i in range(5))
        hub, _ = self.runtime.vault.create_note(
            title="Cap Hub",
            content=hub_links,
            relative_path="notes/inbox/cap-hub.md",
        )
        capped_nodes, capped_edges, capped_hops = self.runtime.index.get_ego_graph(
            [hub.id], max_hops=1, max_nodes=3
        )
        self.assertEqual(len(capped_nodes), 3)
        self.assertIn(hub.id, capped_nodes)
        self.assertEqual(capped_hops[hub.id], 0)
        self.assertEqual(len(capped_edges), 2)
        for u, v in capped_edges:
            self.assertIn(u, capped_nodes)
            self.assertIn(v, capped_nodes)
        self.assertEqual(len(hub_targets), 5)

    def test_get_ego_graph_queries_use_indexes_without_scan(self) -> None:
        connection = self.runtime.index.connection
        self.assertIsNotNone(connection)
        out_plan = " ".join(
            str(row[3])
            for row in connection.execute(
                """
                EXPLAIN QUERY PLAN
                SELECT source_id, target_stem, target_stem_fold, target_path
                FROM links
                WHERE source_id IN (?, ?)
                """,
                ("doc-1", "doc-2"),
            ).fetchall()
        )
        in_plan = " ".join(
            str(row[3])
            for row in connection.execute(
                """
                EXPLAIN QUERY PLAN
                SELECT l.source_id
                FROM links l
                JOIN documents d ON d.id = l.source_id
                WHERE l.target_stem_fold IN (?, ?)
                """,
                ("alpha", "beta"),
            ).fetchall()
        )
        self.assertIn("links_source_id_idx", out_plan)
        self.assertNotIn("SCAN ", out_plan)
        self.assertIn("links_target_stem_fold_idx", in_plan)
        self.assertNotIn("SCAN ", in_plan)

    def test_get_ego_graph_preserves_caller_seed_order_under_max_nodes(self) -> None:
        s1, _ = self.runtime.vault.create_note(
            title="Seed One",
            content="first",
            relative_path="notes/inbox/order-1.md",
        )
        s2, _ = self.runtime.vault.create_note(
            title="Seed Two",
            content="second",
            relative_path="notes/inbox/order-2.md",
        )
        s3, _ = self.runtime.vault.create_note(
            title="Seed Three",
            content="third",
            relative_path="notes/inbox/order-3.md",
        )
        # Put the lexicographically smallest ID last to prove caller order wins over SQLite order.
        ordered_by_id = sorted([s1, s2, s3], key=lambda rec: rec.id)
        caller_order = [ordered_by_id[2].id, ordered_by_id[1].id, ordered_by_id[0].id]

        nodes, edges, hops = self.runtime.index.get_ego_graph(
            caller_order,
            max_hops=1,
            max_nodes=2,
        )
        self.assertEqual(set(nodes.keys()), {caller_order[0], caller_order[1]})
        self.assertNotIn(caller_order[2], nodes)
        self.assertEqual(hops, {caller_order[0]: 0, caller_order[1]: 0})
        self.assertEqual(edges, [])

    def test_get_ego_graph_reports_full_vault_degree_for_frontier_and_capped_nodes(self) -> None:
        for i in range(5):
            self.runtime.vault.create_note(
                title=f"Hub Leaf {i}",
                content="leaf body",
                relative_path=f"notes/inbox/deg-leaf-{i}.md",
            )
        hub_links = " ".join(f"[[deg-leaf-{i}]]" for i in range(5))
        hub, _ = self.runtime.vault.create_note(
            title="Degree Hub",
            content=hub_links,
            relative_path="notes/inbox/deg-hub.md",
        )
        seed, _ = self.runtime.vault.create_note(
            title="Degree Seed",
            content="Points to [[deg-hub]]",
            relative_path="notes/inbox/deg-seed.md",
        )

        nodes_1hop, edges_1hop, _ = self.runtime.index.get_ego_graph([seed.id], max_hops=1)
        self.assertEqual(set(nodes_1hop.keys()), {seed.id, hub.id})
        self.assertEqual(edges_1hop, [(seed.id, hub.id)])
        self.assertEqual(nodes_1hop[hub.id]["degree"], 6)
        self.assertEqual(nodes_1hop[seed.id]["degree"], 1)

        capped_nodes, _, _ = self.runtime.index.get_ego_graph([hub.id], max_hops=1, max_nodes=2)
        self.assertEqual(len(capped_nodes), 2)
        self.assertEqual(capped_nodes[hub.id]["degree"], 6)

    def test_get_document_stats_by_ids_and_degree_only_query_plan(self) -> None:
        self.assertEqual(self.runtime.index.get_document_stats_by_ids([]), {})
        n1, p1 = self.runtime.vault.create_note(title="Stat One", content="one")
        n2, p2 = self.runtime.vault.create_note(title="Stat Two", content="two")

        stats = self.runtime.index.get_document_stats_by_ids([n1.id, "missing-id", n2.id, n1.id])
        self.assertEqual(set(stats.keys()), {n1.id, n2.id})
        self.assertEqual(stats[n1.id][0], p1)
        self.assertEqual(stats[n2.id][0], p2)
        self.assertEqual(stats[n1.id], self.runtime.index.get_document_stat(n1.id))

        connection = self.runtime.index.connection
        self.assertIsNotNone(connection)
        degree_in_plan = " ".join(
            str(row[3])
            for row in connection.execute(
                """
                EXPLAIN QUERY PLAN
                SELECT source_id, target_stem, target_stem_fold, target_path
                FROM links
                WHERE target_stem_fold IN (?, ?)
                """,
                ("alpha", "beta"),
            ).fetchall()
        )
        self.assertIn("links_target_stem_fold_idx", degree_in_plan)
        self.assertNotIn("SCAN ", degree_in_plan)

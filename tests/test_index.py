from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from shardmind.bootstrap import build_runtime
from shardmind.index.service import IndexService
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
        bad_path.write_text("not frontmatter", encoding="utf-8")

        with self.assertRaises(ValueError):
            self.runtime.vault.list_objects_strict()

        objects = self.runtime.index.list_objects(limit=10)
        self.assertEqual([item["id"] for item in objects], [note.id])

    def test_foreign_key_delete_cleans_related_rows(self) -> None:
        note, path = self.runtime.vault.create_note(title="Delete rows", content="body", tags=["x"])
        self.runtime.index.reindex_object(note, path)
        self.runtime.index.remove_object(note.id)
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
        self.assertEqual(
            chunk_count,
            0,
        )
        self.assertEqual(
            tag_count,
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
            self.assertEqual(version, 2)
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
            self.assertEqual(version, 2)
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
            self.assertEqual(migrated.connection.execute("PRAGMA user_version").fetchone()[0], 2)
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

"""Regression scenarios using disposable vaults and SQLite indexes."""

import errno
import http.client
import os
import random
import shutil
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from shardmind.bootstrap import build_runtime
from shardmind.index import vectors
from shardmind.index.search import path_scope_clause
from shardmind.index.service import IndexService
from shardmind.vault.markdown import render_paper_card
from shardmind.vault.service import VaultService


class ReviewTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.v = self.root / "vault"
        env = patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        for k in list(os.environ):
            if k.startswith("SHARDMIND_"):
                del os.environ[k]
        os.environ.update(
            SHARDMIND_VAULT_PATH=str(self.v),
            SHARDMIND_SQLITE_PATH=str(self.root / "index.db"),
            SHARDMIND_EMBEDDING_BACKEND="none",
        )
        self.r = self.runtime()
        self.t = self.r.tools

    def runtime(self, **env):
        with patch.dict(os.environ, env):
            r = build_runtime()
        self.addCleanup(r.close)
        return r

    def fake_http(self, prefix=""):
        fake = patch("urllib.request.urlopen")
        mock = fake.start()
        self.addCleanup(fake.stop)
        mock.return_value.__enter__.return_value.read.return_value = (
            b'{"data":[{"embedding":[1,0]}]}'
        )
        r = self.runtime(
            SHARDMIND_EMBEDDING_BACKEND="openai-compat",
            SHARDMIND_EMBEDDING_MODEL="dummy",
            SHARDMIND_EMBEDDING_URL="http://127.0.0.1:9999/v1",
            SHARDMIND_EMBEDDING_DOCUMENT_PREFIX=prefix,
        )
        return r, mock

    def test_reads_use_single_snapshot_without_updating_index(self):
        note, path = self.r.vault.create_note("body")
        vault = self.r.vault
        with (
            patch.object(vault, "_parse_text", wraps=vault._parse_text) as parse,
            patch.object(
                vault, "_try_reindex_if_available", side_effect=AssertionError("unexpected repair")
            ),
        ):
            first = self.t.get_object(note.id)["result"]
            second = self.t.get_object(relative_path=path)["result"]
        self.assertEqual(first, second)
        self.assertEqual(parse.call_count, 2)

    def test_broken_managed_yaml_is_skipped_and_recovers(self):
        note, path = self.r.vault.create_note("original")
        original = (self.v / path).read_text()
        for damaged in (
            original.replace("tags: []", "tags: [oops"),
            original.replace("\n---\n", "\n"),
        ):
            (self.v / path).write_text(damaged)
            self.assertIn(path, self.t.sync_index()["result"]["skipped_paths"])
            self.assertIn(path, self.t.reindex_all()["result"]["skipped_paths"])
            self.assertFalse(self.t.get_object(relative_path=path)["ok"])
        (self.v / path).write_text(original)
        self.assertEqual(self.t.get_object(relative_path=path)["result"]["id"], note.id)

    def test_legacy_managed_id_kept_with_provenance(self):
        note, path = self.r.vault.create_note("original")
        file = self.v / path
        file.write_text(file.read_text().replace(note.id, "note-legacy"))
        self.t.sync_index()
        self.assertEqual(self.t.get_object("note-legacy")["result"]["path"], path)

    def test_external_title_skips_fences_and_handles_non_scalar_yaml(self):
        path = "notes/plain.md"
        (self.v / path).write_text(
            '---\ntitle: [A, B]\ntags: ["#ML", "ml", " spaced ", " "]\n---\n'
            "~~~~sh\n# install dependencies\n~~~~\n# Project\n"
        )
        result = self.t.get_object(relative_path=path)["result"]
        self.assertEqual(result["note_title"], "Project")
        self.assertEqual(result["frontmatter"]["tags"], ["ML", "spaced"])

    def test_managed_metadata_patch_does_not_require_body_heading(self):
        note, path = self.r.vault.create_note("body")
        file = self.v / path
        file.write_text(file.read_text().replace("# Content", "# Custom"))
        self.assertTrue(self.t.edit_note(note.id, add_tags=["ml"])["ok"])
        self.assertIn("# Custom\n\nbody", file.read_text())
        self.assertFalse(self.t.edit_note(note.id, sections={"content": "new"})["ok"])

    def test_managed_mutations_skip_scan_and_recheck_known_copies(self):
        note, path = self.r.vault.create_note("draft")
        with patch.object(self.r.vault, "_object_paths", side_effect=AssertionError("scan")):
            self.assertTrue(self.t.append_to_note(note.id, "next")["ok"])
            self.assertTrue(self.t.edit_note(note.id, add_tags=["tag"])["ok"])
        copy = self.v / "notes/copy.md"
        shutil.copy2(self.v / path, copy)
        self.t.reindex_all()
        other = self.runtime()
        self.assertEqual(other.tools.delete_object(note.id)["error"]["code"], "WRITE_CONFLICT")
        copy.unlink()
        self.assertTrue(other.tools.delete_object(note.id)["ok"])

    def test_paper_create_skips_sync_when_current(self):
        self.r.vault.create_paper_card(title="First")
        with patch.object(self.r.vault, "_sync_documents", side_effect=AssertionError("full sync")):
            self.r.vault.create_paper_card(title="Second")

    def test_profiles_can_be_reused_after_switching_back(self):
        first, _ = self.fake_http("v1")
        first.vault.create_note("text")
        second, _ = self.fake_http("v2")
        self.assertEqual(second.vault.sync_index()["embedded_documents"], 1)
        self.assertEqual(first.vault.sync_index()["embedded_documents"], 0)

    def test_migrate_v5_preserves_vectors_and_documents(self):
        r = self.runtime(SHARDMIND_EMBEDDING_BACKEND="hash")
        note, _ = r.vault.create_note("profile")
        (self.v / "notes/plain.md").write_text("# Title")
        r.vault.sync_index()
        conn = r.index.connection
        with conn:
            conn.execute("ALTER TABLE embeddings RENAME TO source")
            conn.execute("""CREATE TABLE embeddings AS SELECT * FROM source""")
            conn.execute("DROP TABLE source")
            conn.execute("PRAGMA user_version=5")
        migrated = self.runtime(SHARDMIND_EMBEDDING_BACKEND="hash")
        self.assertIsNotNone(migrated.index.get_path(note.id))
        stats = migrated.vault.sync_index()
        self.assertEqual(stats["embedded_documents"], 0)
        self.assertEqual(stats["updated"], 1)
        self.assertEqual(stats["unchanged"], 1)
        fields = {row[1] for row in conn.execute("pragma table_info(embeddings)") if row[5]}
        self.assertIn("profile", fields)

    def test_creates_and_moves_on_volumes_without_hardlinks(self):
        with patch("os.link", side_effect=OSError(errno.EOPNOTSUPP, "unsupported")):
            note, path = self.r.vault.create_note("body")
            before = (self.v / path).read_bytes()
            self.r.vault.move_object(note.id, "archive/moved.md")
            self.assertFalse((self.v / path).exists())
            self.assertEqual((self.v / "archive/moved.md").read_bytes(), before)
            self.r.vault.create_paper_card(title="paper")

    def test_failed_cross_volume_copy_keeps_source(self):
        note, path = self.r.vault.create_note("body")
        with (
            patch("os.link", side_effect=OSError(errno.EXDEV, "different volume")),
            patch("shutil.copyfileobj", side_effect=OSError("full")),
        ):
            result = self.t.move_object(note.id, "archive/moved.md")
        self.assertEqual(result["error"]["code"], "WRITE_FAILED")
        self.assertTrue((self.v / path).exists())
        self.assertFalse((self.v / "archive/moved.md").exists())

    def test_no_link_fallback_does_not_overwrite_concurrent_create(self):
        def collide(source, target):
            target.write_text("theirs")
            raise OSError(errno.EPERM, "unsupported")

        with patch("os.link", side_effect=collide):
            result = self.t.create_note(content="mine", relative_path="notes/exists.md")
        self.assertEqual(result["error"]["code"], "DUPLICATE_OBJECT")
        self.assertEqual((self.v / "notes/exists.md").read_text(), "theirs")

    def test_hybrid_only_materializes_requested_page(self):
        r = self.runtime(SHARDMIND_EMBEDDING_BACKEND="hash")
        for i in range(30):
            (self.v / f"notes/entry{i}.md").write_text("shared document")
        r.vault.sync_index()
        with patch.object(vectors, "_make_snippet", wraps=vectors._make_snippet) as snippet:
            hits = r.index.search("shared document", top_k=3, offset=7)
            self.assertEqual(len(hits), 3)
            self.assertEqual(snippet.call_count, 3)
        self.assertEqual(hits, r.index.search("shared document", top_k=10)[7:])

    def test_path_scope_uses_index_and_exact_boundaries(self):
        clause, params = path_scope_clause("notes/A_%", "d.path")
        conn = self.r.index.connection
        sql = f"SELECT id FROM documents d WHERE {clause}"
        plan = list(conn.execute("EXPLAIN QUERY PLAN " + sql, params))
        self.assertIn("documents_path_idx", str([tuple(row) for row in plan]))
        for i, folder in enumerate(("A_%", "a_%", "A_%more", "A_x")):
            self.r.vault.create_note("x", relative_path=f"notes/{folder}/{i}.md")
        self.assertEqual(len(list(conn.execute(sql, params))), 1)

    def test_live_search_retries_a_transient_conflict(self):
        note, path = self.r.vault.create_note("retrypage")
        with patch.object(
            self.t.live, "_reconcile_row", side_effect=[("conflict", (note, path)), ("fresh", None)]
        ):
            self.assertEqual(
                self.t.search("retrypage", top_k=1)["result"]["results"][0]["id"], note.id
            )

    def test_live_search_fills_past_conflicting_citekey(self):
        first, _ = self.r.vault.create_paper_card(title="other", citekey="one2026a")
        bad, path = self.r.vault.create_paper_card(title="seekword", citekey="two2026b")
        good, _ = self.r.vault.create_note("seekword extra terms", title="more")
        self.assertEqual(self.r.index.search("seekword", top_k=1)[0].id, bad.id)
        bad.citekey = first.citekey
        bad.title = "changed"
        (self.v / path).write_text(render_paper_card(bad))
        result = self.t.search("seekword", top_k=1)
        self.assertEqual([hit["id"] for hit in result["result"]["results"]], [good.id])
        self.assertFalse(self.t.search("seekword", top_k=1, offset=1)["result"]["results"])

    def test_legacy_quotes_survive_sync_rebuild_and_unrelated_edits(self):
        for record, path in (
            self.r.vault.create_note("body", title="Original"),
            self.r.vault.create_paper_card(title="Original"),
        ):
            with self.subTest(path=path):
                file = self.v / path
                legacy = 'title: "A "quoted" title"'
                original = (
                    file.read_text().replace('title: "Original"', legacy).replace("\n", "\r\n")
                )
                file.write_bytes(original.encode())
                for scan in (self.t.sync_index, self.t.reindex_all):
                    self.assertNotIn(path, scan()["result"]["skipped_paths"])
                    obj = self.t.get_object(record.id)["result"]
                    self.assertEqual(obj["ownership"], "managed")
                    self.assertIn('A "quoted" title', obj["frontmatter"]["title"])
                    self.assertEqual(file.read_bytes(), original.encode())
                edit = self.t.edit_note if record.type == "note" else self.t.edit_paper_card
                result = edit(record.id, add_tags=["topic"])
                self.assertTrue(result["ok"], result)
                self.assertIn((legacy + "\r\n").encode(), file.read_bytes())
                self.assertEqual(
                    self.t.get_object(record.id)["result"]["frontmatter"]["tags"], ["topic"]
                )
                self.assertTrue(edit(record.id, metadata={"title": "Fixed"}, mode="refresh")["ok"])
                self.assertIn(b'title: "Fixed"\r\n', file.read_bytes())

    def test_legacy_quote_recovery_rejects_other_yaml_errors(self):
        _, path = self.r.vault.create_note("body", title="original")
        file = self.v / path
        original = file.read_text()
        for title in (r'"unrecognized\q"', '"unclosed', '"A "quoted" title"\ntorn: ['):
            file.write_text(original.replace('"original"', title))
            self.assertIn(path, self.t.sync_index()["result"]["skipped_paths"])

    def test_incomplete_directory_scan_keeps_index(self):
        note, path = self.r.vault.create_note("body")
        folder = (self.v / path).parent
        scandir = os.scandir

        def denied(base):
            if Path(base) == folder:
                raise PermissionError("temporarily inaccessible")
            return scandir(base)

        with patch("os.scandir", side_effect=denied):
            for operation in (self.r.vault.sync_index, self.r.vault.rebuild_index):
                with self.assertRaises(PermissionError):
                    operation()
                self.assertEqual(self.r.index.get_path(note.id), path)
        self.assertEqual(self.r.vault.sync_index()["unchanged"], 1)
        (self.v / path).unlink()
        self.assertEqual(self.r.vault.sync_index()["removed"], 1)

    def test_temporary_file_read_error_keeps_index(self):
        note, path = self.r.vault.create_note("body")
        target = self.v / path
        target.write_text(target.read_text() + "more text")
        with patch.object(Path, "read_bytes", side_effect=OSError(errno.EIO, "read error")):
            for operation in (self.r.vault.sync_index, self.r.vault.rebuild_index):
                with self.assertRaises(OSError):
                    operation()
                self.assertEqual(self.r.index.get_path(note.id), path)
        self.assertEqual(self.r.vault.sync_index()["updated"], 1)

    def test_markdown_links_do_not_interrupt_scans(self):
        note, path = self.r.vault.create_note("still searchable")
        root = self.v / "notes"
        (root / "loop.md").symlink_to("loop.md")
        (root / "broken.md").symlink_to("missing")
        (root / "alias.md").symlink_to(self.v / path)
        (root / "ignored.MD").write_text("uppercase suffix")
        skipped = ["notes/alias.md", "notes/broken.md", "notes/loop.md"]
        self.assertEqual(self.r.vault.sync_index()["skipped_paths"], skipped)
        self.assertEqual(self.r.vault.rebuild_index(), (1, skipped, []))
        self.assertEqual(self.r.vault.list_indexable_objects()[1], skipped)
        self.assertEqual(self.r.index.get_path(note.id), path)

    def test_unrelated_database_survives(self):
        db = self.root / "unrelated.db"
        with closing(sqlite3.connect(db)) as con:
            con.execute("CREATE TABLE research (info TEXT)")
            con.execute("INSERT INTO research VALUES ('example')")
            con.commit()
        with self.assertRaises(ValueError):
            IndexService(db).close()
        with closing(sqlite3.connect(db)) as con:
            self.assertIn(("research",), con.execute("SELECT name FROM sqlite_master").fetchall())
            self.assertEqual(con.execute("SELECT * FROM research").fetchall(), [("example",)])

    def test_cross_vault_index(self):
        _, path = self.r.vault.create_note(
            "secretphrase", title="source", relative_path="notes/a.md"
        )
        other = self.root / "second"
        p = other / path
        p.parent.mkdir(parents=True)
        shutil.copy2(self.v / path, p)
        st = p.stat()
        p.write_text(p.read_text().replace("secretphrase", "publicphrase"))
        os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))
        try:
            second = self.runtime(SHARDMIND_VAULT_PATH=str(other))
        except (ValueError, RuntimeError):
            return
        second.vault.sync_index()
        self.assertEqual(second.tools.search("secretphrase")["result"]["results"], [])

    def test_future_database_version_untouched(self):
        db = self.root / "future.db"
        with closing(sqlite3.connect(db)) as con:
            con.execute("PRAGMA user_version=500")
        with self.assertRaises(ValueError):
            IndexService(db)
        with closing(sqlite3.connect(db)) as con:
            self.assertEqual(con.execute("PRAGMA user_version").fetchone()[0], 500)

    def test_duplicate_path_read_does_not_redirect_id(self):
        n, path = self.r.vault.create_note("original", relative_path="notes/a.md")
        copy = "notes/z.md"
        (self.v / copy).write_text((self.v / path).read_text().replace("original", "second"))
        self.t.sync_index()
        self.t.get_object(relative_path=copy)
        self.t.sync_index()
        result = self.t.append_to_note(n.id, "appended")
        self.assertEqual(result["error"]["code"], "WRITE_CONFLICT")
        self.assertNotIn("appended", (self.v / copy).read_text())

    def test_simultaneous_appends(self):
        n, path = self.r.vault.create_note("start")
        barrier = threading.Barrier(2)
        read = VaultService.read_note

        def paused(vault, *args, **kwargs):
            snapshot = read(vault, *args, **kwargs)
            try:
                barrier.wait(timeout=0.25)
            except threading.BrokenBarrierError:
                pass  # A future vault lock could serialize the reads.
            return snapshot

        def append(value):
            with closing(build_runtime()) as r:
                return r.tools.append_to_note(n.id, value)["ok"]

        labels = ["first change", "second change"]
        with (
            patch.object(VaultService, "read_note", paused),
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            accepted = list(pool.map(append, labels))
        self.assertTrue(any(accepted))
        for label, ok in zip(labels, accepted, strict=True):
            if ok:
                self.assertIn(label, (self.v / path).read_text())

    def test_reserved_directory_alias(self):
        (self.v / "notes/link").symlink_to(self.v / "system", target_is_directory=True)
        self.t.create_note("example", relative_path="notes/link/example.md")
        self.assertFalse((self.v / "system/example.md").exists())

    def test_truncated_http_response_after_append(self):
        r, mock = self.fake_http()
        n, path = r.vault.create_note("start", title="n")
        mock.return_value.__enter__.return_value.read.side_effect = http.client.IncompleteRead(
            b'{"data":'
        )
        res = r.tools.append_to_note(n.id, "extra")
        self.assertIn("extra", (self.v / path).read_text())
        self.assertTrue(res["ok"], res)

    def test_stale_revision_rejected_before_mutation(self):
        note, path = self.r.vault.create_note("before")
        revision = self.t.get_object(note.id)["result"]["revision"]
        self.t.append_to_note(note.id, "elsewhere")
        for result in [
            self.t.edit_note(note.id, sections={"content": "after"}, expected_revision=revision),
            self.t.move_object(note.id, "archive/file.md", expected_revision=revision),
            self.t.delete_object(note.id, expected_revision=revision),
        ]:
            self.assertEqual(result["error"]["code"], "WRITE_CONFLICT")
        self.assertIn("elsewhere", (self.v / path).read_text())

    def test_saved_file_survives_index_failure(self):
        with patch.object(self.r.index, "reindex_object", side_effect=sqlite3.OperationalError()):
            result = self.t.invoke("shardmind_create_note", {"content": "committed"})
        self.assertTrue(result["ok"])
        self.assertIn("shardmind_sync_index", result["warnings"][0])
        self.assertIn("committed", (self.v / result["result"]["path"]).read_text())
        self.assertEqual(self.t.sync_index()["result"]["added"], 1)

    def test_external_frontmatter_id_is_not_a_mutation_handle(self):
        p = self.v / "notes/manual.md"
        p.write_text("---\ntype: note\nid: 42\n---\nOther application\n")
        self.t.sync_index()
        result = self.t.delete_object("42")
        self.assertTrue(p.exists(), result)

    def test_unknown_properties_preserved(self):
        n, path = self.r.vault.create_note("text")
        p = self.v / path
        p.write_text(p.read_text().replace("type:", 'aliases: ["preferred"]\ntype:'))
        self.t.edit_note(n.id, add_tags=["tag"])
        self.assertIn("preferred", p.read_text())

    def test_paper_section_round_trip(self):
        result = self.t.create_paper_card(
            title="Card",
            sections={
                "summary": "intro\n# Limitations\nimportant text",
                "limitations": "another concern",
            },
        )
        if not result["ok"]:
            self.assertEqual(result["error"]["code"], "INVALID_INPUT")
            return
        self.t.edit_paper_card(result["result"]["id"], add_tags=["tag"])
        self.assertIn("important text", (self.v / result["result"]["path"]).read_text())

    def test_unindexable_year_skipped(self):
        p = self.v / "library/papers/manual.md"
        p.write_text(
            "---\ntype: paper-card\nid: paper-"
            + "1" * 32
            + "\nyear: 9999999999999999999999\n---\n# Summary\nhello"
        )
        result = self.t.reindex_all()
        self.assertTrue(result["ok"], result)
        self.assertIn("library/papers/manual.md", result["result"]["skipped_paths"])

    def test_external_markdown_lifecycle(self):
        p = self.v / "notes/plain.md"
        original = b"# Field Notes\r\n\r\nUnstructured [[target]]\r\n"
        p.write_bytes(original)
        target, _ = self.r.vault.create_note("destination", relative_path="notes/target.md")
        self.assertEqual(self.t.sync_index()["result"]["added"], 1)
        hit = self.t.search("Unstructured")["result"]["results"][0]
        self.assertEqual(hit["ownership"], "external")
        oid = hit["id"]
        self.assertEqual(hit["note_title"], "Field Notes")
        self.assertEqual(self.t.get_links(target.id)["result"]["incoming"][0]["id"], oid)
        self.assertIn(
            "Unstructured", self.t.get_context(seed_ids=[target.id])["result"]["assembled"]
        )
        self.assertFalse(self.t.delete_object(oid)["ok"])
        self.assertEqual(p.read_bytes(), original)

        def rev():
            return self.t.get_object(oid)["result"]["revision"]

        self.assertTrue(self.t.append_to_note(oid, "more", expected_revision=rev())["ok"])
        self.assertEqual(p.read_bytes(), original + b"\r\nmore\r\n")
        self.assertTrue(self.t.move_object(oid, "archive/moved.md", expected_revision=rev())["ok"])
        self.t.reindex_all()
        self.assertEqual(self.t.get_object(oid)["result"]["path"], "archive/moved.md")
        p.write_text("another file")
        self.assertNotEqual(self.t.get_object(relative_path="notes/plain.md")["result"]["id"], oid)
        self.assertTrue(self.t.delete_object(oid, expected_revision=rev())["ok"])
        self.assertTrue(p.exists())
        self.assertFalse((self.v / "archive/moved.md").exists())

    def test_external_move_rolls_back_markers_on_failure(self):
        path = "notes/plain.md"
        target = "archive/dest.md"
        (self.v / path).write_text("keep me")
        obj = self.t.get_object(relative_path=path)["result"]
        with patch("shardmind.vault.service.os.link", side_effect=OSError("link failed")):
            result = self.t.move_object(obj["id"], target, expected_revision=obj["revision"])
        self.assertEqual(result["error"]["code"], "WRITE_FAILED")
        self.assertEqual(self.t.get_object(obj["id"])["result"]["path"], path)
        (self.v / target).write_text("different note")
        self.assertNotEqual(self.t.get_object(relative_path=target)["result"]["id"], obj["id"])

    def test_failed_identity_write_leaves_external_source_in_place(self):
        path = "notes/plain.md"
        (self.v / path).write_text("keep me")
        obj = self.t.get_object(relative_path=path)["result"]
        with patch.object(self.r.vault, "_write_object", side_effect=OSError("disk full")):
            result = self.t.move_object(
                obj["id"], "archive/dest.md", expected_revision=obj["revision"]
            )
        self.assertEqual(result["error"]["code"], "WRITE_FAILED")
        self.assertEqual((self.v / path).read_text(), "keep me")
        self.assertFalse((self.v / "archive/dest.md").exists())

    def test_stale_live_read_cannot_undo_newer_write(self):
        note, path = self.r.vault.create_note("stalecontent", title="Draft")
        self.t.edit_note(note.id, sections={"content": "currentcontent"})
        self.assertFalse(self.r.vault._try_reindex_if_available(note, path))
        self.assertEqual(self.t.search("stalecontent")["result"]["results"], [])
        self.assertTrue(self.t.search("currentcontent")["result"]["results"])

    def test_external_metadata_patch_preserves_other_bytes(self):
        p = self.v / "notes/obsidian.md"
        before = (
            "---\r\n# keep\r\nid: 42\r\naliases: [A, B]\r\n"
            "tags: [old] # keep\r\n---\r\n# One\r\n# Two"
        )
        p.write_bytes(before.encode())
        obj = self.t.get_object(relative_path="notes/obsidian.md")["result"]
        res = self.t.edit_note(obj["id"], add_tags=["new"], expected_revision=obj["revision"])
        self.assertTrue(res["ok"], res)
        self.assertEqual(p.read_bytes(), before.replace("[old]", '["old", "new"]').encode())
        self.assertEqual(self.t.list_tags()["result"]["tag_counts"], {"old": 1, "new": 1})

    def test_external_body_and_custom_tags(self):
        path = "notes/freeform.md"
        file = self.v / path
        file.write_bytes(b"---\r\naliases: [A]\r\n---\r\n# One\r\n# Two")
        obj = self.t.get_object(relative_path=path)["result"]
        body = "    code\ntext  \n\n"
        result = self.t.edit_note(
            obj["id"],
            sections={"content": body},
            add_tags=["日本語", "a|b", "two words"],
            expected_revision=obj["revision"],
        )
        self.assertTrue(result["ok"], result)
        saved = file.read_bytes()
        self.assertTrue(saved.endswith(b"---\r\n    code\r\ntext  \r\n\r\n"))
        self.assertIn(b"aliases: [A]\r\n", saved)
        self.assertNotIn(b"# Content", saved)
        self.assertEqual(
            self.t.search("code")["result"]["results"][0]["tags"], ["日本語", "a|b", "two words"]
        )
        stale = self.t.delete_object(obj["id"], expected_revision=obj["revision"])
        self.assertEqual(stale["error"]["code"], "WRITE_CONFLICT")
        self.assertEqual(file.read_bytes(), saved)

    def test_refuse_destructive_external_metadata_changes(self):
        path = "archive/free.md"
        file = self.v / path
        for header in [
            "tags: [a, {b: c}]",
            "a: &ref abc\ntags:\n  - *ref",
            "tags:\n  - first # explanation\n  - other",
        ]:
            before = f"---\n{header}\n---\n# Fine\n"
            file.write_text(before)
            obj = self.t.get_object(relative_path=path)["result"]
            result = self.t.edit_note(
                obj["id"], add_tags=["more"], expected_revision=obj["revision"]
            )
            self.assertEqual(result["error"]["code"], "INVALID_INPUT")
            self.assertEqual(file.read_text(), before)

    def test_refuse_frontmatter_injection_via_external_body(self):
        path = "archive/plain.md"
        file = self.v / path
        file.write_text("Original")
        obj = self.t.get_object(relative_path=path)["result"]
        result = self.t.edit_note(
            obj["id"],
            sections={"content": "---\ntitle: changed\n---\nhi"},
            expected_revision=obj["revision"],
        )
        self.assertEqual(result["error"]["code"], "INVALID_INPUT")
        self.assertEqual(file.read_text(), "Original")

    def test_managed_append_preserves_hard_breaks_and_requires_heading(self):
        note, path = self.r.vault.create_note("text")
        file = self.v / path
        file.write_text(file.read_text().rstrip() + "  \n\n\n")
        result = self.t.append_to_note(note.id, "extra")
        self.assertTrue(result["ok"], result)
        self.assertTrue(file.read_text().endswith("text  \n\n\nextra\n"))
        before = file.read_text().replace("# Content", "# Different")
        file.write_text(before)
        self.assertFalse(self.t.append_to_note(note.id, "oops")["ok"])
        self.assertEqual(file.read_text(), before)

    def test_reuse_path_then_sync(self):
        n, path = self.r.vault.create_note("old", relative_path="notes/a.md")
        (self.v / path).unlink()
        self.r.vault.create_note("new", relative_path=path)
        self.t.sync_index()
        self.t.sync_index()
        self.assertIsNone(self.r.index.get_path(n.id))

    def test_swapped_citekeys(self):
        a, pa = self.r.vault.create_paper_card(
            title="A", citekey="aaa2020x", sections={"summary": "vanishedterm"}
        )
        b, pb = self.r.vault.create_paper_card(title="B", citekey="bbb2020y")
        a.citekey, b.citekey = b.citekey, a.citekey
        a.sections.summary = "replacement text"
        (self.v / pa).write_text(render_paper_card(a))
        (self.v / pb).write_text(render_paper_card(b))
        self.t.sync_index()
        self.assertEqual(self.t.search("vanishedterm")["result"]["results"], [])

    def test_non_latin_titles_are_distinct(self):
        self.assertTrue(self.t.create_paper_card(title="机器学习")["ok"])
        self.assertTrue(self.t.create_paper_card(title="人类语言")["ok"])

    def test_sync_is_atomic_when_second_change_fails(self):
        for name in ["a", "b"]:
            (self.v / f"notes/{name}.md").write_text("oldterm")
        self.t.sync_index()
        for name in ["a", "b"]:
            (self.v / f"notes/{name}.md").write_text("newterm plus extra")
        store = self.r.index._store_change

        def fail_second(connection, record, path, *args):
            if path.endswith("/b.md"):
                raise sqlite3.OperationalError("interrupted")
            return store(connection, record, path, *args)

        with patch.object(self.r.index, "_store_change", fail_second):
            with self.assertRaises(sqlite3.OperationalError):
                self.r.vault.sync_index()
        self.assertEqual(len(self.r.index.search("oldterm")), 2)
        self.assertEqual(self.r.index.search("newterm"), [])
        self.assertEqual(self.r.vault.sync_index()["updated"], 2)

    def test_duplicate_check_detects_external_citekey_change(self):
        card, path = self.r.vault.create_paper_card(title="original", citekey="one2020x")
        card.citekey = "other2020y"
        (self.v / path).write_text(render_paper_card(card))
        result = self.t.create_paper_card(title="second", citekey=card.citekey)
        self.assertEqual(result["error"]["code"], "DUPLICATE_OBJECT")

    def test_backfill_racing_new_edit(self):
        r = self.runtime(SHARDMIND_EMBEDDING_BACKEND="hash")
        n, _ = r.vault.create_note("oldword", title="item")
        writer = self.runtime(SHARDMIND_EMBEDDING_BACKEND="hash")
        provider = r.index.embedding_provider
        orig = provider.embed_documents

        def concurrent_edit(texts):
            self.assertTrue(writer.tools.edit_note(n.id, sections={"content": "newword"})["ok"])
            return orig(texts)

        with patch.object(provider, "embed_documents", concurrent_edit):
            self.assertTrue(r.tools.reindex_all()["ok"])
        results = r.tools.search("oldword", search_mode="semantic")["result"]["results"]
        self.assertFalse(any("oldword" in h["snippet"] for h in results), results)

    def test_prefix_change_requires_reembedding(self):
        r, _ = self.fake_http("v1")
        r.vault.create_note("example")
        second, mock = self.fake_http("v2")
        second.vault.sync_index()
        self.assertTrue(mock.called)

    def test_hybrid_pagination(self):
        r = self.runtime(SHARDMIND_EMBEDDING_BACKEND="hash")
        rng = random.Random(50)
        words = (
            "green blue red orange gold silver teal pink "
            "black white brown gray violet purple yellow"
        ).split()
        for i in range(60):
            s = " ".join(rng.choices(words, k=7))
            with patch("shardmind.vault.service.note_id", return_value=f"note-{i:032x}"):
                r.vault.create_note("query " + s, title=f"title{i}")

        def page(k, o=0):
            return [
                h["note_title"]
                for h in r.tools.search("query", top_k=k, offset=o)["result"]["results"]
            ]

        self.assertEqual(page(1) + page(1, 1), page(2))

    def test_edges_between_outer_neighbors(self):
        def note(stem, text):
            return self.r.vault.create_note(
                text, title=stem, relative_path="notes/" + stem + ".md"
            )[0]

        a, b, c = note("a", "[[b]] [[c]]"), note("b", "[[c]]"), note("c", "Hello")
        _, edges, _ = self.r.index.get_ego_graph([a.id], max_hops=1)
        self.assertIn((b.id, c.id), edges)

    def test_publish_new_fallback_closes_fd_and_unlinks_when_fstat_fails(self):
        import errno

        from shardmind.vault.writes import publish_new

        source = self.root / "src.md"
        target = self.root / "dst.md"
        source.write_text("payload", encoding="utf-8")

        real_fstat = os.fstat
        real_close = os.close
        calls = 0
        closed_fds: list[int] = []

        def fail_second_fstat(fd: int):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise OSError("fstat failed")
            return real_fstat(fd)

        def track_close(fd: int):
            closed_fds.append(fd)
            return real_close(fd)

        with (
            patch("shardmind.vault.writes.os.link", side_effect=OSError(errno.ENOTSUP, "no link")),
            patch("shardmind.vault.writes.os.fstat", side_effect=fail_second_fstat),
            patch("shardmind.vault.writes.os.close", side_effect=track_close),
            self.assertRaises(OSError),
        ):
            with publish_new(source, target):
                pass
        self.assertFalse(target.exists())
        self.assertTrue(closed_fds)

    def test_remove_object_prunes_duplicate_ids(self):
        note, _ = self.r.vault.create_note("body", title="Dup Owner")
        self.r.index.remember_copy(note.id, "notes/inbox/copy.md")
        self.assertEqual(self.r.index.duplicate_paths(note.id), ["notes/inbox/copy.md"])
        self.r.index.remove_object(note.id)
        self.assertEqual(self.r.index.duplicate_paths(note.id), [])

    def test_lexical_rows_chunks_large_restrict_ids(self):
        from shardmind.index.search import collapse_search_results, lexical_rows

        # Put the higher-scoring title match in a later batch than the body-only match.
        n_low, _ = self.r.vault.create_note("uniquebatchtoken alpha", title="Batch Low")
        n_high, _ = self.r.vault.create_note(
            "uniquebatchtoken beta", title="uniquebatchtoken Batch High"
        )
        assert self.r.index.connection is not None
        padded = [n_low.id, *[f"pad-{i:04d}" for i in range(1100)], n_high.id, n_low.id]
        rows = lexical_rows(
            self.r.index.connection,
            "uniquebatchtoken",
            top_k=10,
            restrict_ids=padded,
        )
        hits = collapse_search_results(rows, 10)
        self.assertEqual([h.id for h in hits], [n_high.id, n_low.id])

        # Verify global ordering + top_k/offset pagination across batches.
        paged = lexical_rows(
            self.r.index.connection,
            "uniquebatchtoken",
            top_k=1,
            offset=1,
            restrict_ids=padded,
        )
        self.assertEqual([h.id for h in collapse_search_results(paged, 10)], [n_low.id])

        id_rows = lexical_rows(
            self.r.index.connection,
            "uniquebatchtoken",
            top_k=1,
            offset=0,
            ids_only=True,
            restrict_ids=padded,
        )
        self.assertEqual([str(row[0]) for row in id_rows], [n_high.id])

    def test_search_restarts_offset_when_later_page_refreshes_paper_claims(self):
        from shardmind.models import PaperCard, SearchResult

        def make_hit(doc_id: str, path: str) -> SearchResult:
            return SearchResult(
                id=doc_id,
                type="paper-card",
                title=doc_id,
                path=path,
                score=1.0,
                matched_sections=["Summary"],
                snippet="snippet",
                tags=[],
            )

        card = PaperCard(id="paper-" + "a" * 32, title="Conflicting")
        refreshed = False

        def fake_live_page(fetch, _cache, **_kwargs):
            # Pull current page_offset by probing fetch() closure via search_with_mode mock.
            rows = fetch()
            out = []
            for row in rows:
                doc_id = str(row["id"])
                if not refreshed and doc_id == "p-drop":
                    out.append((row, (None, str(row["path"]))))
                elif not refreshed and doc_id == "p-conf":
                    out.append((row, (card, str(row["path"]))))
                else:
                    out.append((row, None))
            return out

        def fake_search(**kwargs):
            off = kwargs["offset"]
            k = kwargs["top_k"]
            if not refreshed:
                all_hits = [
                    make_hit("p-drop", "notes/drop.md"),
                    make_hit("p-keep", "notes/keep.md"),
                    make_hit("p-conf", "library/papers/conf.md"),
                    make_hit("p-shift", "library/papers/shift.md"),
                ]
            else:
                # Evicting p-drop shifts p-shift from index 3 -> index 1.
                all_hits = [
                    make_hit("p-keep", "notes/keep.md"),
                    make_hit("p-shift", "library/papers/shift.md"),
                ]
            return all_hits[off : off + k], "lexical"

        def fake_refresh():
            nonlocal refreshed
            refreshed = True

        with (
            patch.object(self.r.index, "search_with_mode", side_effect=fake_search),
            patch.object(self.r.index, "get_document_stats_by_ids", return_value={}),
            patch.object(self.r.tools.live, "_live_page", side_effect=fake_live_page),
            patch.object(self.r.vault, "refresh_paper_claims", side_effect=fake_refresh),
        ):
            hits = self.r.tools.live.search_live_results(
                query="anything",
                object_types=None,
                path_scope=None,
                top_k=2,
                tags=None,
            )
        self.assertEqual([h.id for h in hits], ["p-keep", "p-shift"])

    def test_patch_rejects_unterminated_frontmatter_variants(self):
        from shardmind.errors import InvalidInputError
        from shardmind.models import Note, NoteSections
        from shardmind.vault.patches import patch_document

        note = Note(id="external-" + "a" * 32, title="Updated", sections=NoteSections(content="x"))
        for original in ("---   \nfoo: bar\n", "---\nfoo: bar\r\nbaz\r\n"):
            with self.assertRaises(InvalidInputError):
                patch_document(original, note, ["metadata.title"])

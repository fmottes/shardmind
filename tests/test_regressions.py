"""Regression scenarios using disposable vaults and SQLite indexes."""

import http.client
import os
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
from shardmind.index.service import IndexService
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
        self.t.append_to_note(n.id, "appended")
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

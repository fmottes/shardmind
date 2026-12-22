"""Regression scenarios using disposable vaults and SQLite indexes."""

import os
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from shardmind.bootstrap import build_runtime
from shardmind.index.service import IndexService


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

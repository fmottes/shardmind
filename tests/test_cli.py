from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from shardmind.cli import main

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class CLITest(unittest.TestCase):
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

    def test_reindex_all_rebuilds_index_from_vault(self) -> None:
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["invoke", "shardmind_create_note", '{"title":"one","content":"body"}']),
                0,
            )
            self.assertEqual(
                main(["invoke", "shardmind_create_note", '{"title":"two","content":"body"}']),
                0,
            )
        out = io.StringIO()
        with redirect_stdout(out):
            result = main(["reindex-all"])
        self.assertEqual(result, 0)
        self.assertEqual(out.getvalue().strip(), "2")

    def test_reindex_all_skips_malformed_files(self) -> None:
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["invoke", "shardmind_create_note", '{"title":"one","content":"body"}']),
                0,
            )
        broken = self.root / "vault" / "notes" / "inbox" / "broken.md"
        broken.write_text(
            "---\nid: paper-11111111111111111111111111111111\ntype: paper-card\n---\n",
            encoding="utf-8",
        )

        out = io.StringIO()
        err = io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            result = main(["reindex-all"])

        self.assertEqual(result, 0)
        self.assertEqual(out.getvalue().strip(), "1")
        self.assertIn("Skipped 1 malformed file(s)", err.getvalue())

    def test_reindex_all_discovers_nested_paths(self) -> None:
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(
                    [
                        "invoke",
                        "shardmind_create_note",
                        (
                            '{"title":"nested note","content":"body",'
                            '"relative_path":"archive/2026/reindex/nested-note.md"}'
                        ),
                    ]
                ),
                0,
            )
            self.assertEqual(
                main(
                    [
                        "invoke",
                        "shardmind_create_paper_card",
                        (
                            '{"title":"nested paper","sections":{"notes":"abstract"},'
                            '"relative_path":"library/papers/ml/reindex/nested-paper.md"}'
                        ),
                    ]
                ),
                0,
            )

        out = io.StringIO()
        with redirect_stdout(out):
            result = main(["reindex-all"])

        self.assertEqual(result, 0)
        self.assertEqual(out.getvalue().strip(), "2")

    def test_invoke_malformed_and_non_object_json_returns_structured_error(self) -> None:
        for raw_payload in ("{bad", "[]"):
            out = io.StringIO()
            err = io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                result = main(["invoke", "shardmind_list_objects", raw_payload])
            self.assertEqual(result, 1)
            self.assertNotIn("Traceback", err.getvalue())
            parsed = json.loads(out.getvalue())
            self.assertFalse(parsed["ok"])
            self.assertEqual(parsed["error"]["code"], "INVALID_INPUT")

    def test_sync_index_cli_prints_json_summary(self) -> None:
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["invoke", "shardmind_create_note", '{"title":"sync-one","content":"body"}']),
                0,
            )

        out = io.StringIO()
        with redirect_stdout(out):
            result = main(["sync-index"])

        self.assertEqual(result, 0)
        summary = json.loads(out.getvalue())
        self.assertEqual(
            set(summary.keys()),
            {
                "added",
                "updated",
                "removed",
                "unchanged",
                "skipped_paths",
                "skipped_count",
                "embedding_backend",
                "embedding_model",
                "embedded_documents",
                "embedded_chunks",
                "embedding_errors",
            },
        )
        self.assertEqual(summary["added"], 0)
        self.assertEqual(summary["updated"], 0)
        self.assertEqual(summary["removed"], 0)
        self.assertEqual(summary["unchanged"], 1)
        self.assertEqual(summary["skipped_count"], 0)
        self.assertEqual(summary["embedding_backend"], "none")
        self.assertEqual(summary["embedding_model"], "")
        self.assertEqual(summary["embedded_documents"], 0)
        self.assertEqual(summary["embedded_chunks"], 0)
        self.assertEqual(summary["embedding_errors"], 0)

    def test_reindex_all_reports_duplicate_citekey_skipped_file(self) -> None:
        out_create = io.StringIO()
        with redirect_stdout(out_create):
            self.assertEqual(
                main(
                    [
                        "invoke",
                        "shardmind_create_paper_card",
                        (
                            '{"title":"Original Card","citekey":"dup2026cite",'
                            '"sections":{"notes":"abstract"}}'
                        ),
                    ]
                ),
                0,
            )
        created = json.loads(out_create.getvalue())
        original_path = self.root / "vault" / created["result"]["path"]
        duplicate_path = self.root / "vault" / "library" / "papers" / "duplicate-card.md"
        duplicate_text = (
            original_path.read_text(encoding="utf-8")
            .replace(created["result"]["id"], "paper-dup2026cite-0001")
            .replace("Original Card", "Duplicate Card")
        )
        duplicate_path.write_text(duplicate_text, encoding="utf-8")

        out = io.StringIO()
        err = io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            result = main(["reindex-all"])

        self.assertEqual(result, 0)
        self.assertEqual(out.getvalue().strip(), "1")
        self.assertIn("Skipped 1 duplicate file(s)", err.getvalue())

from __future__ import annotations

import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch

from shardmind.bootstrap import build_runtime
from shardmind.errors import SchemaValidationError

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class SchemaValidationTest(unittest.TestCase):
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

    def test_note_validation_rejects_invalid_datetime(self) -> None:
        note, _ = self.runtime.vault.create_note(title="Invalid time", content="body")
        note.created_at = "not-a-date"
        with self.assertRaisesRegex(SchemaValidationError, "ISO 8601"):
            self.runtime.schema_store.validate_note(note)

    def test_note_validation_rejects_datetime_with_middle_z(self) -> None:
        note, _ = self.runtime.vault.create_note(title="Middle Z", content="body")
        for bad_ts in ("2026-03-18Z15:42:00", "2026-03-18T15:42:00Z+00:00"):
            with self.subTest(created_at=bad_ts):
                note.created_at = bad_ts
                with self.assertRaises(SchemaValidationError):
                    self.runtime.schema_store.validate_note(note)

    def test_paper_card_validation_rejects_invalid_uri(self) -> None:
        paper_card, _ = self.runtime.vault.create_paper_card(
            title="Bad URL",
            sections={"notes": "body"},
        )
        paper_card.url = "not a uri"
        with self.assertRaisesRegex(SchemaValidationError, "valid URI"):
            self.runtime.schema_store.validate_paper_card(paper_card)

    def test_paper_card_validation_rejects_uri_with_whitespace(self) -> None:
        paper_card, _ = self.runtime.vault.create_paper_card(
            title="Whitespace URL",
            sections={"notes": "body"},
        )
        for bad_url in ("https://example.com/a b", "https://example.com/a\nb"):
            with self.subTest(url=bad_url):
                paper_card.url = bad_url
                with self.assertRaisesRegex(SchemaValidationError, "valid URI"):
                    self.runtime.schema_store.validate_paper_card(paper_card)

    def test_paper_card_schema_rejects_missing_sections(self) -> None:
        paper_card, _ = self.runtime.vault.create_paper_card(
            title="Missing sections",
            sections={"notes": "body"},
        )
        payload = asdict(paper_card)
        del payload["sections"]
        with self.assertRaisesRegex(SchemaValidationError, "sections"):
            self.runtime.schema_store._validate_payload("paper_card", payload)  # noqa: SLF001

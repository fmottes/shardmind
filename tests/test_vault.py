from __future__ import annotations

import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from shardmind.bootstrap import build_runtime
from shardmind.config import Settings, default_vault_path
from shardmind.errors import DuplicateObjectError, InvalidInputError, NotFoundError
from shardmind.models import Note, NoteProvenance, NoteSections, PaperCard
from shardmind.vault.ids import slugify
from shardmind.vault.markdown import parse_note, parse_paper_card, render_note, render_paper_card

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class VaultServiceTest(unittest.TestCase):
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

    def test_slugify_normalizes_human_titles(self) -> None:
        self.assertEqual(slugify("Memory Architecture Idea!"), "memory-architecture-idea")

    def test_create_note_writes_canonical_markdown_and_log(self) -> None:
        note, relative_path = self.runtime.vault.create_note(
            title="Memory Architecture Idea",
            content="First line\nSecond line",
            tags=["memory", "agents"],
        )

        note_path = self.runtime.settings.vault_path / relative_path
        self.assertTrue(note_path.exists())
        saved_note = parse_note(note_path.read_text(encoding="utf-8"))
        self.assertEqual(saved_note.id, note.id)
        self.assertEqual(saved_note.sections.content, "First line\nSecond line")
        self.assertEqual(saved_note.tags, ["memory", "agents"])
        self.assertIn('title: "Memory Architecture Idea"', note_path.read_text(encoding="utf-8"))
        self.assertEqual(
            note_path.stem,
            f"memory-architecture-idea--{note.id.removeprefix('note-')[:8]}",
        )

        log_path = self.runtime.settings.vault_path / "system" / "logs" / "operations.log"
        event = json.loads(log_path.read_text(encoding="utf-8").strip().splitlines()[-1])
        self.assertEqual(event["tool_name"], "shardmind.create_note")

    def test_append_to_note_updates_content(self) -> None:
        note, _ = self.runtime.vault.create_note(content="Original", title="Scratch note")
        updated_note, _ = self.runtime.vault.append_to_note(note.id, "More context")
        self.assertEqual(updated_note.sections.content, "Original\n\nMore context")

    def test_move_note_updates_path_and_index(self) -> None:
        note, relative_path = self.runtime.vault.create_note(title="Movable", content="Body")

        moved, moved_path = self.runtime.vault.move_object(
            note.id,
            "archive/2026/reorg/movable.md",
        )

        self.assertEqual(moved.id, note.id)
        self.assertEqual(moved_path, "archive/2026/reorg/movable.md")
        self.assertFalse((self.runtime.settings.vault_path / relative_path).exists())
        self.assertTrue((self.runtime.settings.vault_path / moved_path).exists())
        self.assertEqual(self.runtime.index.get_path(note.id), moved_path)

    def test_move_object_rejects_crossing_into_protected_zone(self) -> None:
        note, _ = self.runtime.vault.create_note(title="Protected move", content="Body")

        with self.assertRaises(InvalidInputError):
            self.runtime.vault.move_object(note.id, "library/papers/protected.md")

    def test_delete_object_removes_file_and_index(self) -> None:
        note, relative_path = self.runtime.vault.create_note(title="Disposable", content="Body")

        deleted, deleted_path = self.runtime.vault.delete_object(note.id)

        self.assertEqual(deleted.id, note.id)
        self.assertEqual(deleted_path, relative_path)
        self.assertFalse((self.runtime.settings.vault_path / relative_path).exists())
        self.assertIsNone(self.runtime.index.get_path(note.id))

    def test_delete_object_prunes_empty_note_parent_dirs(self) -> None:
        note, relative_path = self.runtime.vault.create_note(
            title="Disposable nested",
            content="Body",
            relative_path="archive/2026/reorg/tmp/disposable.md",
        )

        self.runtime.vault.delete_object(note.id)

        self.assertFalse((self.runtime.settings.vault_path / relative_path).exists())
        self.assertFalse((self.runtime.settings.vault_path / "archive" / "2026").exists())
        self.assertTrue((self.runtime.settings.vault_path / "archive").exists())

    def test_delete_object_prunes_empty_paper_parent_dirs_but_keeps_paper_root(self) -> None:
        paper_card, relative_path = self.runtime.vault.create_paper_card(
            title="Disposable paper",
            sections={"notes": "abstract"},
            relative_path="library/papers/ml/tmp/disposable-paper.md",
        )

        self.runtime.vault.delete_object(paper_card.id)

        self.assertFalse((self.runtime.settings.vault_path / relative_path).exists())
        self.assertFalse((self.runtime.settings.vault_path / "library" / "papers" / "ml").exists())
        self.assertTrue((self.runtime.settings.vault_path / "library" / "papers").exists())

    def test_create_note_accepts_nested_relative_paths_in_allowed_roots(self) -> None:
        cases = [
            ("Notes nested", "notes/projects/ideas/nested-note.md"),
            ("Library nested", "library/references/agents/library-note.md"),
            ("Archive nested", "archive/2026/retrospective/archive-note.md"),
        ]
        for title, relative_path in cases:
            note, saved_path = self.runtime.vault.create_note(
                title=title,
                content="Body",
                relative_path=relative_path,
            )
            self.assertEqual(saved_path, relative_path)
            saved = parse_note(
                (self.runtime.settings.vault_path / saved_path).read_text(encoding="utf-8")
            )
            self.assertEqual(saved.id, note.id)
            self.assertEqual(saved.type, "note")

    def test_create_note_rejects_invalid_relative_paths(self) -> None:
        invalid_paths = [
            "system/logs/note.md",
            "assets/images/note.md",
            "library/papers/note.md",
            "/notes/absolute.md",
            "notes/../escape.md",
            "notes/no-markdown.txt",
        ]
        for relative_path in invalid_paths:
            with self.assertRaises(InvalidInputError):
                self.runtime.vault.create_note(
                    title="Invalid path",
                    content="Body",
                    relative_path=relative_path,
                )

    def test_create_note_rejects_destination_and_relative_path_together(self) -> None:
        with self.assertRaisesRegex(InvalidInputError, "mutually exclusive"):
            self.runtime.vault.create_note(
                title="Conflict",
                content="Body",
                destination="inbox",
                relative_path="notes/projects/conflict.md",
            )

    def test_update_note_refresh_updates_content_and_metadata(self) -> None:
        note, _ = self.runtime.vault.create_note(
            content="Original content",
            title="Original title",
            tags=["seed"],
        )
        updated, _ = self.runtime.vault.update_note(
            note.id,
            sections={"content": "Replaced content"},
            metadata={"title": "Updated title", "tags": ["memory", "agents"]},
            mode="refresh",
        )
        self.assertEqual(updated.sections.content, "Replaced content")
        self.assertEqual(updated.title, "Updated title")
        self.assertEqual(updated.tags, ["memory", "agents"])

    def test_update_note_defaults_to_refresh(self) -> None:
        note, _ = self.runtime.vault.create_note(
            content="Original content",
            title="Original title",
        )
        updated, _ = self.runtime.vault.update_note(
            note.id,
            sections={"content": "Updated content"},
            metadata={"title": "Updated title"},
        )
        self.assertEqual(updated.sections.content, "Updated content")
        self.assertEqual(updated.title, "Updated title")

    def test_update_note_rejects_unknown_section(self) -> None:
        note, _ = self.runtime.vault.create_note(content="Original", title="Scratch note")
        with self.assertRaisesRegex(InvalidInputError, "Unsupported note section 'summary'"):
            self.runtime.vault.update_note(
                note.id,
                sections={"summary": "invalid"},
                mode="fill-empty",
            )

    def test_render_and_parse_round_trip(self) -> None:
        note, _ = self.runtime.vault.create_note(content="Round trip", title="Round trip")
        rendered = render_note(note)
        parsed = parse_note(rendered)
        self.assertEqual(parsed.id, note.id)
        self.assertEqual(parsed.title, note.title)
        self.assertEqual(parsed.sections.content, note.sections.content)

    def test_frontmatter_parser_tolerates_obsidian_yaml_round_trip(self) -> None:
        markdown = """---
id: paper-attention
type: paper-card
title: "Attention Is All You Need: A Transformer Architecture"
authors:
  - A. Author
  - B. Author
year: 2025
source: arxiv
url: https://example.com/paper
citekey: attention-2025
tags:
  - memory
  - agents
status: reviewed
provenance:
  created_from: mcp
  source_type: zotero
  source_ref: doi:10.1000/test
created_at: 2026-03-18T15:42:00Z
updated_at: 2026-03-18T15:45:00Z
---

# Notes

Abstract here

# Summary

Summary here
"""
        parsed = parse_paper_card(markdown)
        self.assertEqual(parsed.title, "Attention Is All You Need: A Transformer Architecture")
        self.assertEqual(parsed.authors, ["A. Author", "B. Author"])
        self.assertEqual(parsed.tags, ["memory", "agents"])
        self.assertEqual(parsed.sections.notes, "Abstract here")
        self.assertEqual(parsed.sections.summary, "Summary here")

    def test_create_paper_card_writes_canonical_markdown_and_log(self) -> None:
        paper_card, relative_path = self.runtime.vault.create_paper_card(
            title="Memory Systems for Research Agents",
            authors=["A. Author"],
            year=2025,
            source="arxiv",
            url="https://example.com/paper",
            sections={
                "summary": "Typed long-term memory for research agents.",
                "main_claims": "Claim 1",
            },
            tags=["memory", "agents"],
            status="reviewed",
        )

        paper_path = self.runtime.settings.vault_path / relative_path
        self.assertTrue(paper_path.exists())
        saved = parse_paper_card(paper_path.read_text(encoding="utf-8"))
        self.assertEqual(saved.id, paper_card.id)
        self.assertEqual(saved.sections.notes, "")
        self.assertEqual(saved.sections.summary, "Typed long-term memory for research agents.")
        self.assertEqual(saved.sections.main_claims, "Claim 1")
        self.assertEqual(saved.source, "arxiv")
        self.assertEqual(saved.status, "reviewed")
        self.assertIn(
            'title: "Memory Systems for Research Agents"',
            paper_path.read_text(encoding="utf-8"),
        )
        self.assertEqual(
            paper_path.stem,
            f"memory-systems-for-research-agents--{paper_card.id.removeprefix('paper-')[:8]}",
        )

        log_path = self.runtime.settings.vault_path / "system" / "logs" / "operations.log"
        event = json.loads(log_path.read_text(encoding="utf-8").strip().splitlines()[-1])
        self.assertEqual(event["tool_name"], "shardmind.create_paper_card")

    def test_create_paper_card_accepts_nested_relative_path(self) -> None:
        paper_card, relative_path = self.runtime.vault.create_paper_card(
            title="Nested paper",
            sections={"notes": "abstract"},
            relative_path="library/papers/ml/transformers/nested-paper.md",
        )
        self.assertEqual(relative_path, "library/papers/ml/transformers/nested-paper.md")
        saved = parse_paper_card(
            (self.runtime.settings.vault_path / relative_path).read_text(encoding="utf-8")
        )
        self.assertEqual(saved.id, paper_card.id)

    def test_move_paper_card_stays_within_paper_zone(self) -> None:
        paper_card, relative_path = self.runtime.vault.create_paper_card(
            title="Movable paper",
            sections={"notes": "abstract"},
        )

        moved, moved_path = self.runtime.vault.move_object(
            paper_card.id,
            "library/papers/ml/reorg/movable-paper.md",
        )

        self.assertEqual(moved.id, paper_card.id)
        self.assertEqual(moved_path, "library/papers/ml/reorg/movable-paper.md")
        self.assertFalse((self.runtime.settings.vault_path / relative_path).exists())
        self.assertTrue((self.runtime.settings.vault_path / moved_path).exists())
        self.assertEqual(self.runtime.index.get_path(paper_card.id), moved_path)

    def test_create_paper_card_rejects_invalid_relative_paths(self) -> None:
        invalid_paths = [
            "notes/inbox/not-a-paper.md",
            "library/references/not-a-paper.md",
            "/library/papers/absolute.md",
            "library/papers/../escape.md",
            "library/papers/not-a-paper.txt",
        ]
        for relative_path in invalid_paths:
            with self.assertRaises(InvalidInputError):
                self.runtime.vault.create_paper_card(
                    title="Invalid paper path",
                    sections={"notes": "abstract"},
                    relative_path=relative_path,
                )

    def test_update_paper_card_sections_preserves_user_owned_fields(self) -> None:
        paper_card, relative_path = self.runtime.vault.create_paper_card(
            title="Deterministic Cards",
            sections={"notes": "raw abstract"},
        )
        paper_card.sections.user_notes = "keep this"
        self.runtime.vault._write_object(relative_path, render_paper_card(paper_card))  # noqa: SLF001

        updated, _ = self.runtime.vault.update_paper_card_sections(
            paper_card.id,
            sections={"summary": "new summary", "notes": "clean notes"},
            mode="fill-empty",
        )
        self.assertEqual(updated.sections.user_notes, "keep this")
        self.assertEqual(updated.sections.notes, "raw abstract")
        self.assertEqual(updated.sections.summary, "new summary")

    def test_edit_paper_card_updates_allowed_sections_only(self) -> None:
        paper_card, relative_path = self.runtime.vault.create_paper_card(
            title="Paper to Enrich",
            sections={"notes": "Original source"},
        )
        paper_card.sections.user_notes = "Do not overwrite"
        self.runtime.vault._write_object(relative_path, render_paper_card(paper_card))  # noqa: SLF001

        updated, _ = self.runtime.vault.update_paper_card_sections(
            paper_card.id,
            sections={
                "summary": "Summary",
                "notes": "Updated notes",
                "main_claims": "Claim 1",
                "related_links": "[[supporting-note--1234abcd]]",
            },
            metadata={"source": "conference"},
            mode="fill-empty",
        )
        self.assertEqual(updated.sections.summary, "Summary")
        self.assertEqual(updated.sections.main_claims, "Claim 1")
        self.assertEqual(updated.sections.notes, "Original source")
        self.assertEqual(updated.sections.related_links, "[[supporting-note--1234abcd]]")
        self.assertEqual(updated.sections.user_notes, "Do not overwrite")
        self.assertEqual(updated.source, "conference")

    def test_edit_rejects_user_owned_section(self) -> None:
        paper_card, _ = self.runtime.vault.create_paper_card(
            title="Metadata Only",
            sections={"notes": "Original source"},
        )
        with self.assertRaisesRegex(
            InvalidInputError,
            "Unsupported paper card section 'user_notes'",
        ):
            self.runtime.vault.update_paper_card_sections(
                paper_card.id,
                sections={"user_notes": "hands off"},
                mode="fill-empty",
            )

    def test_duplicate_paper_card_detection_uses_title_or_url(self) -> None:
        self.runtime.vault.create_paper_card(
            title="Duplicate Me",
            url="https://example.com/duplicate",
        )
        with self.assertRaisesRegex(DuplicateObjectError, "title, URL, or citekey"):
            self.runtime.vault.create_paper_card(
                title="Duplicate Me",
                url="https://example.com/another",
            )

    def test_duplicate_paper_card_detection_uses_citekey(self) -> None:
        self.runtime.vault.create_paper_card(
            title="One",
            citekey="smith2025memory",
        )
        with self.assertRaisesRegex(DuplicateObjectError, "title, URL, or citekey"):
            self.runtime.vault.create_paper_card(
                title="Two",
                citekey="smith2025memory",
            )

    def test_deleted_paper_card_does_not_block_recreation_from_stale_index(self) -> None:
        paper_card, relative_path = self.runtime.vault.create_paper_card(
            title="Duplicate Me",
            url="https://example.com/duplicate",
            citekey="mottes2026gradient",
            sections={"notes": "seed"},
        )
        self.runtime.index.reindex_object(paper_card, relative_path)
        (self.runtime.settings.vault_path / relative_path).unlink()

        recreated, recreated_path = self.runtime.vault.create_paper_card(
            title="Duplicate Me",
            url="https://example.com/duplicate",
            citekey="mottes2026gradient",
            sections={"notes": "seed"},
        )
        self.assertNotEqual(recreated.id, paper_card.id)
        self.assertEqual(self.runtime.index.get_path(paper_card.id), None)
        self.assertEqual(self.runtime.index.get_path(recreated.id), recreated_path)
        self.assertTrue((self.runtime.settings.vault_path / recreated_path).exists())

    def test_reconcile_indexes_replacement_object_at_stale_path(self) -> None:
        original, original_path = self.runtime.vault.create_note(title="Original", content="a")
        replacement, replacement_path = self.runtime.vault.create_note(
            title="Replacement",
            content="b",
        )
        (self.runtime.settings.vault_path / original_path).write_text(
            render_note(replacement),
            encoding="utf-8",
        )
        (self.runtime.settings.vault_path / replacement_path).unlink()

        resolved = self.runtime.vault.reconcile_index_entry(original.id, original_path)
        self.assertIsNone(resolved)
        self.assertIsNone(self.runtime.index.get_path(original.id))
        self.assertEqual(self.runtime.index.get_path(replacement.id), original_path)

    def test_duplicate_scan_skips_malformed_paper_card_file(self) -> None:
        malformed = self.runtime.settings.vault_path / "library" / "papers" / "broken.md"
        malformed.write_text("not frontmatter", encoding="utf-8")

        created, relative_path = self.runtime.vault.create_paper_card(
            title="Fresh paper",
            url="https://example.com/fresh",
            citekey="fresh2026paper",
            sections={"notes": "seed"},
        )
        self.assertTrue((self.runtime.settings.vault_path / relative_path).exists())
        self.assertEqual(created.title, "Fresh paper")

    def test_list_indexable_objects_skips_malformed_files(self) -> None:
        note, path = self.runtime.vault.create_note(title="Indexable", content="body")
        malformed = self.runtime.settings.vault_path / "notes" / "inbox" / "broken.md"
        malformed.write_text(
            "---\nid: paper-11111111111111111111111111111111\ntype: paper-card\n---\n",
            encoding="utf-8",
        )

        records, skipped = self.runtime.vault.list_indexable_objects()

        self.assertEqual(records, [(note, path)])
        self.assertEqual(skipped, ["notes/inbox/broken.md"])

    def test_list_indexable_objects_recurses_and_skips_wrong_zone_files(self) -> None:
        note, note_path = self.runtime.vault.create_note(
            title="Nested note",
            content="body",
            relative_path="archive/2026/deep/note.md",
        )
        paper_card, paper_path = self.runtime.vault.create_paper_card(
            title="Nested paper",
            sections={"notes": "abstract"},
            relative_path="library/papers/ml/deep/paper.md",
        )
        wrong_zone = self.runtime.settings.vault_path / "library" / "papers" / "wrong-zone-note.md"
        wrong_zone.parent.mkdir(parents=True, exist_ok=True)
        wrong_zone.write_text(render_note(note), encoding="utf-8")

        records, skipped = self.runtime.vault.list_indexable_objects()

        self.assertEqual({relative_path for _, relative_path in records}, {note_path, paper_path})
        self.assertEqual(skipped, ["library/papers/wrong-zone-note.md"])
        with self.assertRaises(ValueError):
            self.runtime.vault.list_objects_strict()

    def test_invalid_citekey_format_is_rejected(self) -> None:
        with self.assertRaisesRegex(InvalidInputError, "mottes2026gradient"):
            self.runtime.vault.create_paper_card(
                title="Bad citekey",
                citekey="Mottes-2026-Gradient",
            )

    def test_default_settings_use_user_shardmind_vault(self) -> None:
        self.env.stop()
        home = self.root / "home"
        with patch.dict(
            "os.environ",
            {
                "HOME": str(home),
                "SHARDMIND_SHARED_PATH": str(PROJECT_ROOT / "shared"),
            },
            clear=True,
        ):
            settings = Settings.load()
        self.assertEqual(settings.vault_path, default_vault_path(home))

    def test_settings_fall_back_to_bundled_shared_assets(self) -> None:
        self.env.stop()
        bundled_root = self.root / "bundled"
        shutil.copytree(PROJECT_ROOT / "shared", bundled_root)
        home = self.root / "home"
        with patch.dict(
            "os.environ",
            {
                "HOME": str(home),
            },
            clear=True,
        ):
            with patch("shardmind.config.find_project_root", side_effect=RuntimeError("missing")):
                with patch("shardmind.config.bundled_shared_path", return_value=bundled_root):
                    settings = Settings.load()
        self.assertIsNone(settings.project_root)
        self.assertEqual(settings.shared_path, bundled_root)

    def test_rendered_paper_card_round_trips_bracket_like_strings(self) -> None:
        card = PaperCard(
            id="paper-brackets",
            title="Lists [not tags]",
            source="arxiv:2501.12345",
            url="https://example.com/paper",
            citekey="brackets",
        )
        rendered = render_paper_card(card)
        parsed = parse_paper_card(rendered)
        self.assertEqual(parsed.title, "Lists [not tags]")
        self.assertEqual(parsed.source, "arxiv:2501.12345")

    def test_create_note_rejects_pure_numeric_tag(self) -> None:
        with self.assertRaisesRegex(InvalidInputError, "non-numerical"):
            self.runtime.vault.create_note(content="body", title="t", tags=["1984"])

    def test_create_note_rejects_spaces_and_double_slash_nesting(self) -> None:
        with self.assertRaisesRegex(InvalidInputError, "spaces"):
            self.runtime.vault.create_note(content="body", title="t", tags=["bad tag"])
        with self.assertRaisesRegex(InvalidInputError, "spaces"):
            self.runtime.vault.create_note(content="body", title="t", tags=["# my-tag"])
        with self.assertRaisesRegex(InvalidInputError, "empty nested"):
            self.runtime.vault.create_note(content="body", title="t", tags=["foo//bar"])

    def test_create_note_rejects_illegal_characters(self) -> None:
        with self.assertRaisesRegex(InvalidInputError, "only contain"):
            self.runtime.vault.create_note(content="body", title="t", tags=["foo.bar"])

    def test_create_note_strips_hash_prefix_and_nested_tags_ok(self) -> None:
        note, _ = self.runtime.vault.create_note(
            content="body",
            title="Tagged",
            tags=["#my-tag", "topic/subtopic"],
        )
        self.assertEqual(note.tags, ["my-tag", "topic/subtopic"])

    def test_create_note_dedupes_tags_case_insensitively_first_spelling_wins(self) -> None:
        note, _ = self.runtime.vault.create_note(
            content="body",
            title="Dedupe",
            tags=["Tag", "tag", "TAG"],
        )
        self.assertEqual(note.tags, ["Tag"])

    def test_update_note_tags_validated(self) -> None:
        note, _ = self.runtime.vault.create_note(content="body", title="n", tags=["ok"])
        with self.assertRaisesRegex(InvalidInputError, "non-numerical"):
            self.runtime.vault.update_note(note.id, metadata={"tags": ["999"]}, mode="refresh")

    def test_paper_card_round_trip_preserves_fenced_hash_and_user_subheading(self) -> None:
        fenced_notes = "Before code\n\n```python\n# comment\nx = 1\n```\n\nAfter code"
        user_notes = "Intro\n\n# Subheading\n\nKeep this user detail"
        paper_card, relative_path = self.runtime.vault.create_paper_card(
            title="Fenced Hash Card",
            sections={"notes": fenced_notes},
        )
        paper_card.sections.user_notes = user_notes
        self.runtime.vault._write_object(relative_path, render_paper_card(paper_card))  # noqa: SLF001

        updated, _ = self.runtime.vault.update_paper_card_sections(
            paper_card.id,
            sections={"summary": "Concise summary"},
            mode="refresh",
        )
        disk_card = parse_paper_card(
            (self.runtime.settings.vault_path / relative_path).read_text(encoding="utf-8")
        )
        self.assertEqual(updated.sections.notes, fenced_notes)
        self.assertEqual(updated.sections.user_notes, user_notes)
        self.assertEqual(disk_card.sections.notes, fenced_notes)
        self.assertEqual(disk_card.sections.user_notes, user_notes)
        self.assertEqual(disk_card.sections.summary, "Concise summary")

    def test_list_indexable_objects_includes_plain_obsidian_note_with_frontmatter(self) -> None:
        note, note_path = self.runtime.vault.create_note(title="Tracked", content="body")
        obsidian_note = self.runtime.settings.vault_path / "notes" / "inbox" / "daily-plain.md"
        obsidian_note.write_text("---\ntags: [daily]\n---\n\nHello Obsidian\n", encoding="utf-8")

        records, skipped = self.runtime.vault.list_indexable_objects()

        self.assertIn((note, note_path), records)
        self.assertEqual(skipped, [])
        external = next(item for item, path in records if path == "notes/inbox/daily-plain.md")
        self.assertTrue(external.id.startswith("external-"))
        self.assertEqual(external.tags, ["daily"])

    def test_frontmatter_null_values_parse_to_empty_strings(self) -> None:
        markdown = """---
id: note-00000000000000000000000000000001
type: note
title: null
tags: []
provenance:
  created_from: null
created_at: 2026-03-18T15:42:00Z
updated_at: 2026-03-18T15:45:00Z
---

# Content

Hello
"""
        parsed = parse_note(markdown)
        self.assertEqual(parsed.title, "")
        self.assertEqual(parsed.provenance.created_from, "")

    def test_frontmatter_zero_indent_list_followed_by_sibling_key(self) -> None:
        markdown = """---
id: note-00000000000000000000000000000002
type: note
tags:
- a
- b
title: Foo
provenance:
  created_from: mcp
created_at: 2026-03-18T15:42:00Z
updated_at: 2026-03-18T15:45:00Z
---

# Content

Body
"""
        parsed = parse_note(markdown)
        self.assertEqual(parsed.tags, ["a", "b"])
        self.assertEqual(parsed.title, "Foo")

    def test_frontmatter_four_space_indented_list_and_mapping(self) -> None:
        markdown = """---
id: note-00000000000000000000000000000003
type: note
title: Indented
tags:
    - alpha
    - beta
provenance:
    created_from: obsidian
created_at: 2026-03-18T15:42:00Z
updated_at: 2026-03-18T15:45:00Z
---

# Content

Body
"""
        parsed = parse_note(markdown)
        self.assertEqual(parsed.tags, ["alpha", "beta"])
        self.assertEqual(parsed.provenance.created_from, "obsidian")

    def test_frontmatter_double_quoted_edge_scalar_does_not_crash(self) -> None:
        markdown = """---
id: note-00000000000000000000000000000004
type: note
title: "A" and "B"
tags: []
provenance:
  created_from: mcp
created_at: 2026-03-18T15:42:00Z
updated_at: 2026-03-18T15:45:00Z
---

# Content

Body
"""
        parsed = parse_note(markdown)
        self.assertEqual(parsed.title, '"A" and "B"')

    def test_frontmatter_closing_delimiter_at_eof_without_trailing_newline(self) -> None:
        markdown = (
            "---\n"
            "id: note-00000000000000000000000000000005\n"
            "type: note\n"
            "title: EOF Close\n"
            "tags: []\n"
            "created_at: 2026-03-18T15:42:00Z\n"
            "updated_at: 2026-03-18T15:45:00Z\n"
            "---"
        )
        parsed = parse_note(markdown)
        self.assertEqual(parsed.title, "EOF Close")
        self.assertEqual(parsed.sections.content, "")

    def test_note_empty_content_without_trailing_newline(self) -> None:
        markdown = (
            "---\n"
            "id: note-00000000000000000000000000000006\n"
            "type: note\n"
            "title: Empty\n"
            "tags: []\n"
            "created_at: 2026-03-18T15:42:00Z\n"
            "updated_at: 2026-03-18T15:45:00Z\n"
            "---\n\n"
            "# Content"
        )
        parsed = parse_note(markdown)
        self.assertEqual(parsed.sections.content, "")

    def test_paper_card_year_bool_rejected_on_write_and_parsed_as_none(self) -> None:
        with self.assertRaises(InvalidInputError):
            self.runtime.vault.create_paper_card(title="Bool year", year=True)  # type: ignore[arg-type]

        card, _ = self.runtime.vault.create_paper_card(title="Valid year", year=2025)
        with self.assertRaises(InvalidInputError):
            self.runtime.vault.update_paper_card_sections(
                card.id,
                metadata={"year": True},
                mode="refresh",
            )

        markdown = """---
id: paper-00000000000000000000000000000007
type: paper-card
title: Bool Year Raw
year: true
created_at: 2026-03-18T15:42:00Z
updated_at: 2026-03-18T15:45:00Z
---

# Notes
"""
        parsed = parse_paper_card(markdown)
        self.assertIsNone(parsed.year)

    def test_utf8_non_ascii_title_and_authors_round_trip_unescaped(self) -> None:
        paper_card, relative_path = self.runtime.vault.create_paper_card(
            title="Schrödinger Equation Notes",
            authors=["Paul Erdős", "Erwin Schrödinger"],
            sections={"notes": "Non-ASCII check"},
        )
        raw = (self.runtime.settings.vault_path / relative_path).read_text(encoding="utf-8")
        self.assertIn("Schrödinger", raw)
        self.assertIn("Paul Erdős", raw)
        self.assertNotIn("\\u00", raw)
        parsed = parse_paper_card(raw)
        self.assertEqual(parsed.title, paper_card.title)
        self.assertEqual(parsed.authors, ["Paul Erdős", "Erwin Schrödinger"])

    def test_delete_object_last_note_in_inbox_keeps_inbox_dir(self) -> None:
        note, relative_path = self.runtime.vault.create_note(
            title="Only inbox note",
            content="Body",
            destination="inbox",
        )
        self.runtime.vault.delete_object(note.id)

        self.assertFalse((self.runtime.settings.vault_path / relative_path).exists())
        self.assertTrue((self.runtime.settings.vault_path / "notes" / "inbox").is_dir())

    def test_move_object_prunes_empty_nested_source_dirs(self) -> None:
        note, old_path = self.runtime.vault.create_note(
            title="Nested move source",
            content="Body",
            relative_path="archive/2026/reorg/tmp/n.md",
        )
        _, new_path = self.runtime.vault.move_object(note.id, "notes/inbox/n.md")

        self.assertEqual(new_path, "notes/inbox/n.md")
        self.assertFalse((self.runtime.settings.vault_path / old_path).exists())
        self.assertFalse((self.runtime.settings.vault_path / "archive" / "2026" / "reorg").exists())
        self.assertFalse((self.runtime.settings.vault_path / "archive" / "2026").exists())
        self.assertTrue((self.runtime.settings.vault_path / "archive").is_dir())

    def test_move_object_case_only_rename_succeeds(self) -> None:
        note, old_path = self.runtime.vault.create_note(
            title="Case test",
            content="Body",
            relative_path="notes/inbox/CaseTest.md",
        )
        moved, new_path = self.runtime.vault.move_object(note.id, "notes/inbox/casetest.md")

        self.assertEqual(moved.id, note.id)
        self.assertEqual(old_path, "notes/inbox/CaseTest.md")
        self.assertEqual(new_path, "notes/inbox/casetest.md")
        self.assertTrue((self.runtime.settings.vault_path / new_path).exists())
        self.assertEqual(self.runtime.index.get_path(note.id), new_path)

    def test_create_note_rejects_case_variant_protected_paper_dir(self) -> None:
        with self.assertRaises(InvalidInputError):
            self.runtime.vault.create_note(
                title="Case bypass",
                content="Body",
                relative_path="library/Papers/note.md",
            )

    def test_create_note_rejects_backslash_relative_path(self) -> None:
        with self.assertRaises(InvalidInputError):
            self.runtime.vault.create_note(
                title="Backslash path",
                content="Body",
                relative_path="notes\\inbox\\bad.md",
            )

    def test_symlink_escaping_vault_is_rejected(self) -> None:
        outside_file = self.root / "outside.md"
        outside_file.write_text("outside", encoding="utf-8")
        link_file = self.runtime.settings.vault_path / "notes" / "inbox" / "escape.md"
        link_file.symlink_to(outside_file)
        with self.assertRaises(InvalidInputError):
            self.runtime.vault.read_object_by_path("notes/inbox/escape.md")

        outside_dir = self.root / "outside-dir"
        outside_dir.mkdir()
        link_dir = self.runtime.settings.vault_path / "notes" / "escape-dir"
        link_dir.symlink_to(outside_dir)
        with self.assertRaises(InvalidInputError):
            self.runtime.vault.create_note(
                title="Escape",
                content="Body",
                relative_path="notes/escape-dir/bad.md",
            )

    def test_edit_paper_card_duplicate_citekey_fails_before_writing_disk(self) -> None:
        first, _ = self.runtime.vault.create_paper_card(
            title="First Paper",
            citekey="alpha2025one",
        )
        second, second_path = self.runtime.vault.create_paper_card(
            title="Second Paper",
            citekey="beta2025two",
        )
        disk_path = self.runtime.settings.vault_path / second_path
        before_text = disk_path.read_text(encoding="utf-8")

        with self.assertRaises(DuplicateObjectError):
            self.runtime.vault.update_paper_card_sections(
                second.id,
                metadata={"citekey": first.citekey},
                mode="refresh",
            )

        self.assertEqual(disk_path.read_text(encoding="utf-8"), before_text)
        records = self.runtime.vault.list_objects_strict()
        self.assertEqual(len(records), 2)
        skipped = self.runtime.index.rebuild(records)
        self.assertEqual(skipped, [])
        self.assertEqual(self.runtime.index.get_path(second.id), second_path)

    def test_stale_duplicate_candidate_reindexes_and_does_not_block_create(self) -> None:
        original, original_path = self.runtime.vault.create_paper_card(
            title="Original Old Title",
            citekey="old2025paper",
        )
        original.title = "Manually Renamed Title"
        (self.runtime.settings.vault_path / original_path).write_text(
            render_paper_card(original),
            encoding="utf-8",
        )

        created, created_path = self.runtime.vault.create_paper_card(
            title="Original Old Title",
            citekey="new2025paper",
        )

        self.assertNotEqual(created.id, original.id)
        self.assertTrue((self.runtime.settings.vault_path / created_path).exists())
        indexed = {
            str(item["id"]): str(item["title"]) for item in self.runtime.index.list_objects()
        }
        self.assertEqual(indexed[original.id], "Manually Renamed Title")
        self.assertEqual(indexed[created.id], "Original Old Title")

    def test_read_object_stale_deleted_id_scans_at_most_once(self) -> None:
        note, relative_path = self.runtime.vault.create_note(title="Gone", content="Body")
        (self.runtime.settings.vault_path / relative_path).unlink()

        with patch.object(
            self.runtime.vault,
            "_scan_for_object",
            wraps=self.runtime.vault._scan_for_object,  # noqa: SLF001
        ) as scan_mock:
            with self.assertRaises(NotFoundError):
                self.runtime.vault.read_object(note.id)

        self.assertLessEqual(scan_mock.call_count, 1)
        self.assertIsNone(self.runtime.index.get_path(note.id))

    def test_env_default_note_destination_scratch_honored(self) -> None:
        self.env.stop()
        with patch.dict(
            "os.environ",
            {
                "SHARDMIND_VAULT_PATH": str(self.root / "vault-scratch"),
                "SHARDMIND_SQLITE_PATH": str(self.root / "var" / "scratch.sqlite3"),
                "SHARDMIND_SHARED_PATH": str(PROJECT_ROOT / "shared"),
                "SHARDMIND_DEFAULT_NOTE_DESTINATION": "scratch",
                "SHARDMIND_EMBEDDING_BACKEND": "none",
                "SHARDMIND_EMBEDDING_MODEL": "",
                "SHARDMIND_EMBEDDING_URL": "",
                "SHARDMIND_EMBEDDING_DIMENSIONS": "",
                "SHARDMIND_EMBEDDING_IDLE_SECONDS": "",
                "SHARDMIND_MIN_SEMANTIC_SCORE": "",
            },
            clear=False,
        ):
            runtime = build_runtime()
            self.addCleanup(runtime.close)
            _, relative_path = runtime.vault.create_note(title="Scratch", content="Hello")
        self.assertTrue(relative_path.startswith("notes/scratch/"))

    def test_env_empty_vault_and_sqlite_paths_fall_back_to_defaults(self) -> None:
        self.env.stop()
        home = self.root / "home-empty"
        with patch.dict(
            "os.environ",
            {
                "HOME": str(home),
                "SHARDMIND_VAULT_PATH": "",
                "SHARDMIND_SQLITE_PATH": "",
                "SHARDMIND_SHARED_PATH": str(PROJECT_ROOT / "shared"),
            },
            clear=True,
        ):
            settings = Settings.load()
        self.assertEqual(settings.vault_path, default_vault_path(home))
        self.assertNotEqual(settings.sqlite_path, Path("."))
        self.assertEqual(settings.sqlite_path.name, "shardmind.sqlite3")
        self.assertTrue(settings.sqlite_path.is_relative_to(home))

    def test_update_paper_card_with_report_title_and_fill_empty_skip(self) -> None:
        card, path = self.runtime.vault.create_paper_card(
            title="Initial Title",
            sections={"summary": "Already filled"},
        )
        updated, updated_path, changed, updated_fields, skipped_fields = (
            self.runtime.vault.update_paper_card_with_report(
                card.id,
                metadata={"title": "Renamed Title"},
                mode="refresh",
            )
        )
        self.assertEqual(updated.title, "Renamed Title")
        self.assertEqual(updated_path, path)
        self.assertTrue(changed)
        self.assertEqual(updated_fields, ["metadata.title"])
        self.assertEqual(skipped_fields, [])

        _, _, changed_skip, updated_skip, skipped = (
            self.runtime.vault.update_paper_card_with_report(
                card.id,
                sections={"summary": "Should not overwrite"},
                mode="fill-empty",
            )
        )
        self.assertFalse(changed_skip)
        self.assertEqual(updated_skip, [])
        self.assertEqual(skipped, ["sections.summary"])

    def test_update_paper_card_add_and_remove_tags_and_conflict(self) -> None:
        card, _ = self.runtime.vault.create_paper_card(
            title="Tagged Paper",
            tags=["Memory", "agents"],
        )
        updated, _, changed, updated_fields, skipped_fields = (
            self.runtime.vault.update_paper_card_with_report(
                card.id,
                add_tags=["memory", "RAG"],
                remove_tags=["AGENTS"],
                mode="refresh",
            )
        )
        self.assertTrue(changed)
        self.assertEqual(updated.tags, ["Memory", "RAG"])
        self.assertEqual(updated_fields, ["metadata.tags"])
        self.assertEqual(skipped_fields, [])

        with self.assertRaises(InvalidInputError):
            self.runtime.vault.update_paper_card_sections(
                card.id,
                metadata={"tags": ["one"]},
                add_tags=["two"],
                mode="refresh",
            )
        with self.assertRaises(InvalidInputError):
            self.runtime.vault.update_paper_card_sections(
                card.id,
                metadata={"tags": ["one"]},
                remove_tags=["one"],
                mode="refresh",
            )

    def test_sync_index_incremental_and_skips_malformed_and_duplicate_citekey(self) -> None:
        unchanged, unchanged_path = self.runtime.vault.create_note(
            title="Unchanged",
            content="stays untouched",
        )
        modified, modified_path = self.runtime.vault.create_note(
            title="Modified",
            content="before",
        )
        deleted, deleted_path = self.runtime.vault.create_note(
            title="Deleted",
            content="will be deleted",
        )
        existing_card, existing_card_path = self.runtime.vault.create_paper_card(
            title="Original Citekey Card",
            citekey="dup2026citekey",
        )

        # Modify one file on disk (different length guarantees stat change).
        modified.sections.content = "after with significantly longer content"
        (self.runtime.settings.vault_path / modified_path).write_text(
            render_note(modified),
            encoding="utf-8",
        )
        # Delete one file on disk.
        (self.runtime.settings.vault_path / deleted_path).unlink()
        # Add one valid note directly on disk.
        added_path = "notes/inbox/manual-added.md"
        added = Note(
            id="note-11111111111111111111111111111111",
            title="Manual Added",
            tags=[],
            provenance=NoteProvenance(created_from="manual"),
            created_at="2026-03-18T15:42:00Z",
            updated_at="2026-03-18T15:42:00Z",
            sections=NoteSections(content="Added directly on disk"),
        )
        (self.runtime.settings.vault_path / added_path).write_text(
            render_note(added),
            encoding="utf-8",
        )
        # Add one malformed file.
        malformed_path = "notes/inbox/broken-sync.md"
        (self.runtime.settings.vault_path / malformed_path).write_text(
            "---\nid: paper-11111111111111111111111111111111\ntype: paper-card\n---\n",
            encoding="utf-8",
        )
        # Add one duplicate-citekey paper card directly on disk.
        dup_path = "library/papers/dup-sync.md"
        dup_card = PaperCard(
            id="paper-22222222222222222222222222222222",
            title="Duplicate Citekey Card",
            citekey="dup2026citekey",
            created_at="2026-03-18T15:42:00Z",
            updated_at="2026-03-18T15:42:00Z",
        )
        (self.runtime.settings.vault_path / dup_path).write_text(
            render_paper_card(dup_card),
            encoding="utf-8",
        )

        parsed_paths: list[str] = []
        original_parse = self.runtime.vault._safe_parse_object_path  # noqa: SLF001

        def tracking_parse(path: Path, *, strict_io: bool = False) -> object:
            parsed_paths.append(path.relative_to(self.runtime.settings.vault_path).as_posix())
            return original_parse(path, strict_io=strict_io)

        with patch.object(
            self.runtime.vault, "_safe_parse_object_path", side_effect=tracking_parse
        ):
            report = self.runtime.vault.sync_index()

        self.assertEqual(report["added"], 1)
        self.assertEqual(report["updated"], 1)
        self.assertEqual(report["removed"], 1)
        self.assertEqual(report["unchanged"], 2)
        self.assertEqual(set(report["skipped_paths"]), {malformed_path, dup_path})
        self.assertEqual(report["skipped_count"], 2)
        self.assertNotIn(unchanged_path, parsed_paths)
        self.assertNotIn(existing_card_path, parsed_paths)
        self.assertIn(modified_path, parsed_paths)
        self.assertIn(added_path, parsed_paths)
        self.assertIsNotNone(self.runtime.index.get_path(unchanged.id))
        self.assertIsNotNone(self.runtime.index.get_path(existing_card.id))
        self.assertIsNotNone(self.runtime.index.get_path(added.id))
        self.assertIsNone(self.runtime.index.get_path(deleted.id))
        self.assertIsNone(self.runtime.index.get_path(dup_card.id))

    def test_external_symlink_skipped_by_discovery_and_sync(self) -> None:
        outside_note = Note(
            id="note-33333333333333333333333333333333",
            title="External Symlink Note",
            tags=[],
            provenance=NoteProvenance(created_from="manual"),
            created_at="2026-03-18T15:42:00Z",
            updated_at="2026-03-18T15:42:00Z",
            sections=NoteSections(content="Outside vault body"),
        )
        outside_file = self.root / "external-sym.md"
        outside_file.write_text(render_note(outside_note), encoding="utf-8")
        sym_path = self.runtime.settings.vault_path / "notes" / "inbox" / "sym.md"
        sym_path.symlink_to(outside_file)

        records, skipped = self.runtime.vault.list_indexable_objects()
        self.assertEqual(records, [])
        self.assertEqual(skipped, ["notes/inbox/sym.md"])

        report = self.runtime.vault.sync_index()
        self.assertEqual(report["added"], 0)
        self.assertEqual(report["skipped_paths"], ["notes/inbox/sym.md"])
        self.assertIsNone(self.runtime.index.get_path(outside_note.id))

        with self.assertRaises(ValueError):
            self.runtime.vault.list_objects_strict()

    def test_create_note_through_symlink_to_existing_external_file_raises_invalid_input(
        self,
    ) -> None:
        outside_dir = self.root / "ext-dir"
        outside_dir.mkdir()
        (outside_dir / "exists.md").write_text("existing", encoding="utf-8")
        link_dir = self.runtime.settings.vault_path / "notes" / "extlink"
        link_dir.symlink_to(outside_dir)

        with self.assertRaises(InvalidInputError):
            self.runtime.vault.create_note(
                title="Escape existing",
                content="hi",
                relative_path="notes/extlink/exists.md",
            )

    def test_sync_index_skips_duplicate_id_without_clobbering_or_pingpong(self) -> None:
        n1, original_path = self.runtime.vault.create_note(
            title="Original Duplicate Source",
            content="Unique body for duplicate test",
        )
        copy_rel = "notes/inbox/copy.md"
        source_file = self.runtime.settings.vault_path / original_path
        copy_file = self.runtime.settings.vault_path / copy_rel
        shutil.copy2(source_file, copy_file)

        first = self.runtime.vault.sync_index()
        self.assertIn(copy_rel, first["skipped_paths"])
        self.assertEqual(self.runtime.index.get_path(n1.id), original_path)

        second = self.runtime.vault.sync_index()
        self.assertIn(copy_rel, second["skipped_paths"])
        self.assertEqual(self.runtime.index.get_path(n1.id), original_path)
        self.assertEqual(second["added"], 0)
        self.assertEqual(second["updated"], 0)

    def test_read_object_refreshes_index_after_external_edit(self) -> None:
        n1, rel_path = self.runtime.vault.create_note(
            title="Editable Externally",
            content="Initial content before edit",
        )
        disk_path = self.runtime.settings.vault_path / rel_path
        updated_text = disk_path.read_text(encoding="utf-8").replace(
            "Initial content before edit",
            "Updated content with brandnewkeyword123",
        )
        disk_path.write_text(updated_text, encoding="utf-8")
        st = disk_path.stat()
        os.utime(disk_path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        fetched, fetched_path = self.runtime.vault.read_object(n1.id)
        self.assertEqual(fetched.id, n1.id)
        self.assertEqual(fetched_path, rel_path)
        results = self.runtime.index.search("brandnewkeyword123")
        self.assertEqual([item.id for item in results], [n1.id])

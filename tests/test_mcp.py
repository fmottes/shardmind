from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import anyio
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError

from shardmind.bootstrap import build_runtime
from shardmind.mcp.main import SERVER_INSTRUCTIONS, create_server, register_tools

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class MCPToolsTest(unittest.TestCase):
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

    def test_create_and_get_note_via_mcp_envelope(self) -> None:
        created = self.runtime.tools.create_note(
            title="Memory Architecture Idea",
            content="Typed long-term memory",
            destination="inbox",
            tags=["memory"],
        )
        self.assertTrue(created["ok"])
        note_id = created["result"]["id"]

        fetched = self.runtime.tools.get_object(note_id)
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["id"], note_id)
        self.assertEqual(fetched["result"]["note_title"], "Memory Architecture Idea")
        self.assertEqual(
            fetched["result"]["wikilink"],
            Path(fetched["result"]["path"]).stem,
        )
        self.assertEqual(fetched["result"]["sections"]["content"], "Typed long-term memory")

    def test_append_and_search_note_via_mcp_envelope(self) -> None:
        created = self.runtime.tools.create_note(
            title="Search Target",
            content="Original body",
        )
        note_id = created["result"]["id"]
        appended = self.runtime.tools.append_to_note(id=note_id, content="Semantic memory")
        self.assertTrue(appended["ok"])

        searched = self.runtime.tools.search(
            query="memory",
            object_types=["note"],
            top_k=5,
        )
        self.assertTrue(searched["ok"])
        self.assertEqual(searched["result"]["results"][0]["id"], note_id)
        self.assertEqual(searched["result"]["results"][0]["note_title"], "Search Target")
        self.assertEqual(
            searched["result"]["results"][0]["wikilink"],
            Path(searched["result"]["results"][0]["path"]).stem,
        )

    def test_create_note_with_relative_path_under_library(self) -> None:
        created = self.runtime.tools.create_note(
            title="Library Note",
            content="Nested body",
            relative_path="library/references/agents/library-note.md",
            tags=["memory"],
        )
        self.assertTrue(created["ok"])
        self.assertEqual(
            created["result"]["path"],
            "library/references/agents/library-note.md",
        )

        fetched = self.runtime.tools.get_object(created["result"]["id"])
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["type"], "note")
        self.assertEqual(fetched["result"]["path"], "library/references/agents/library-note.md")

        listed = self.runtime.tools.list_objects(path_scope="library/references/", limit=10)
        self.assertTrue(listed["ok"])
        self.assertEqual(
            listed["result"]["objects"][0]["path"],
            "library/references/agents/library-note.md",
        )

    def test_edit_note_via_mcp_envelope(self) -> None:
        created = self.runtime.tools.create_note(
            title="Draft Note",
            content="Seed note body",
            tags=["draft"],
        )
        self.assertTrue(created["ok"])
        note_id = created["result"]["id"]

        edited = self.runtime.tools.edit_note(
            id=note_id,
            sections={"content": "Refined note body"},
            metadata={"title": "Refined Note", "tags": ["final"]},
            mode="refresh",
        )
        self.assertTrue(edited["ok"])

        fetched = self.runtime.tools.get_object(note_id)
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["note_title"], "Refined Note")
        self.assertEqual(fetched["result"]["sections"]["content"], "Refined note body")
        self.assertEqual(fetched["result"]["frontmatter"]["tags"], ["final"])

    def test_edit_note_defaults_to_refresh_mode(self) -> None:
        created = self.runtime.tools.create_note(
            title="Original Note",
            content="Original content",
            tags=["draft"],
        )
        self.assertTrue(created["ok"])

        edited = self.runtime.tools.edit_note(
            id=created["result"]["id"],
            sections={"content": "Updated content"},
            metadata={"title": "Updated Note"},
        )
        self.assertTrue(edited["ok"])
        self.assertEqual(edited["result"]["mode"], "refresh")

        fetched = self.runtime.tools.get_object(created["result"]["id"])
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["note_title"], "Updated Note")
        self.assertEqual(fetched["result"]["sections"]["content"], "Updated content")

    def test_move_object_note_via_mcp_envelope(self) -> None:
        created = self.runtime.tools.create_note(
            title="Movable Note",
            content="Seed body",
        )
        self.assertTrue(created["ok"])

        moved = self.runtime.tools.move_object(
            id=created["result"]["id"],
            relative_path="archive/2026/reorg/movable-note.md",
        )
        self.assertTrue(moved["ok"])
        self.assertEqual(moved["result"]["path"], "archive/2026/reorg/movable-note.md")
        self.assertEqual(moved["result"]["note_title"], "Movable Note")

        fetched = self.runtime.tools.get_object(created["result"]["id"])
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["path"], "archive/2026/reorg/movable-note.md")

    def test_delete_object_via_mcp_envelope(self) -> None:
        created = self.runtime.tools.create_paper_card(
            title="Disposable card",
            sections={"notes": "abstract"},
        )
        self.assertTrue(created["ok"])

        deleted = self.runtime.tools.delete_object(id=created["result"]["id"])
        self.assertTrue(deleted["ok"])
        self.assertTrue(deleted["result"]["deleted"])
        self.assertEqual(deleted["result"]["type"], "paper-card")

        fetched = self.runtime.tools.get_object(created["result"]["id"])
        self.assertFalse(fetched["ok"])
        self.assertEqual(fetched["error"]["code"], "OBJECT_NOT_FOUND")

    def test_reindex_all_via_mcp_envelope_rebuilds_missing_index_rows(self) -> None:
        created = self.runtime.tools.create_note(
            title="Reindex Me",
            content="repair target",
        )
        self.assertTrue(created["ok"])
        object_id = created["result"]["id"]
        self.runtime.index.remove_object(object_id)

        rebuilt = self.runtime.tools.reindex_all()
        self.assertTrue(rebuilt["ok"])
        self.assertEqual(rebuilt["result"]["indexed_count"], 1)
        self.assertEqual(rebuilt["result"]["skipped_count"], 0)

        listed = self.runtime.tools.list_objects(object_type="note", limit=10)
        self.assertTrue(listed["ok"])
        self.assertEqual(listed["result"]["objects"][0]["id"], object_id)

    def test_reindex_all_reports_skipped_malformed_paths(self) -> None:
        created = self.runtime.tools.create_note(
            title="Kept",
            content="body",
        )
        self.assertTrue(created["ok"])
        bad = self.runtime.settings.vault_path / "notes" / "inbox" / "broken.md"
        bad.write_text(
            "---\nid: paper-11111111111111111111111111111111\ntype: paper-card\n---\n",
            encoding="utf-8",
        )

        rebuilt = self.runtime.tools.reindex_all()
        self.assertTrue(rebuilt["ok"])
        self.assertEqual(rebuilt["result"]["indexed_count"], 1)
        self.assertEqual(rebuilt["result"]["skipped_count"], 1)
        self.assertEqual(rebuilt["result"]["skipped_paths"], ["notes/inbox/broken.md"])

    def test_move_object_rejects_crossing_type_boundary(self) -> None:
        created = self.runtime.tools.create_note(
            title="Protected Note",
            content="body",
        )
        self.assertTrue(created["ok"])

        moved = self.runtime.tools.move_object(
            id=created["result"]["id"],
            relative_path="library/papers/protected-note.md",
        )
        self.assertFalse(moved["ok"])
        self.assertEqual(moved["error"]["code"], "INVALID_INPUT")

    def test_create_and_edit_paper_card_via_mcp_envelope(self) -> None:
        created = self.runtime.tools.create_paper_card(
            title="Memory Systems for Research Agents",
            citekey="smith2025memory",
            sections={"notes": "raw abstract"},
            tags=["memory"],
        )
        self.assertTrue(created["ok"])
        paper_id = created["result"]["id"]

        edited = self.runtime.tools.edit_paper_card(
            id=paper_id,
            sections={
                "summary": "Typed long-term memory",
                "notes": "clean notes",
                "why_relevant": "Relevant to agent memory",
                "related_links": "[[other-paper--1234abcd]]",
            },
            metadata={"source": "arxiv"},
            mode="refresh",
        )
        self.assertTrue(edited["ok"])

        fetched = self.runtime.tools.get_object(paper_id)
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["type"], "paper-card")
        self.assertEqual(fetched["result"]["paper_title"], "Memory Systems for Research Agents")
        self.assertEqual(fetched["result"]["sections"]["summary"], "Typed long-term memory")
        self.assertEqual(fetched["result"]["sections"]["notes"], "clean notes")
        self.assertEqual(
            fetched["result"]["sections"]["related_links"],
            "[[other-paper--1234abcd]]",
        )
        self.assertEqual(fetched["result"]["frontmatter"]["source"], "arxiv")

    def test_create_paper_card_can_seed_structured_sections(self) -> None:
        created = self.runtime.tools.create_paper_card(
            title="Equilibrium Limits of Molecular Computation",
            source="arxiv",
            status="reviewed",
            sections={
                "summary": (
                    "Equilibrium self-assembly cannot scale as a general computing substrate."
                ),
                "main_claims": "Required specificity grows with competing assemblies.",
                "limitations": "Analysis is restricted to the modeled assembly regime.",
            },
            tags=["molecular-computing"],
        )
        self.assertTrue(created["ok"])

        fetched = self.runtime.tools.get_object(created["result"]["id"])
        self.assertTrue(fetched["ok"])
        self.assertEqual(
            fetched["result"]["sections"]["summary"],
            "Equilibrium self-assembly cannot scale as a general computing substrate.",
        )
        self.assertEqual(
            fetched["result"]["sections"]["main_claims"],
            "Required specificity grows with competing assemblies.",
        )
        self.assertEqual(
            fetched["result"]["sections"]["limitations"],
            "Analysis is restricted to the modeled assembly regime.",
        )
        self.assertEqual(fetched["result"]["frontmatter"]["source"], "arxiv")
        self.assertEqual(fetched["result"]["frontmatter"]["status"], "reviewed")

    def test_create_paper_card_with_nested_relative_path(self) -> None:
        created = self.runtime.tools.create_paper_card(
            title="Nested card",
            sections={"notes": "abstract"},
            relative_path="library/papers/ml/transformers/nested-card.md",
        )
        self.assertTrue(created["ok"])
        self.assertEqual(
            created["result"]["path"],
            "library/papers/ml/transformers/nested-card.md",
        )

        fetched = self.runtime.tools.get_object(created["result"]["id"])
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["type"], "paper-card")
        self.assertEqual(
            fetched["result"]["path"],
            "library/papers/ml/transformers/nested-card.md",
        )

    def test_create_note_rejects_protected_relative_path(self) -> None:
        response = self.runtime.tools.create_note(
            title="Protected",
            content="body",
            relative_path="library/papers/protected.md",
        )
        self.assertFalse(response["ok"])
        self.assertEqual(response["error"]["code"], "INVALID_INPUT")

    def test_duplicate_paper_card_returns_structured_error(self) -> None:
        first = self.runtime.tools.create_paper_card(
            title="Duplicate Card",
            url="https://example.com/dup",
        )
        self.assertTrue(first["ok"])

        duplicate = self.runtime.tools.invoke(
            "shardmind_create_paper_card",
            {"title": "Duplicate Card", "url": "https://example.com/another"},
        )
        self.assertFalse(duplicate["ok"])
        self.assertEqual(duplicate["error"]["code"], "DUPLICATE_OBJECT")

    def test_invalid_payload_returns_structured_error(self) -> None:
        response = self.runtime.tools.invoke("shardmind.create_note", {"content": ""})
        self.assertFalse(response["ok"])
        self.assertEqual(response["error"]["code"], "INVALID_INPUT")

    def test_unexpected_errors_return_internal_error(self) -> None:
        with patch.object(self.runtime.vault, "create_note", side_effect=RuntimeError("boom")):
            response = self.runtime.tools.create_note(content="body")
        self.assertFalse(response["ok"])
        self.assertEqual(response["error"]["code"], "INTERNAL_ERROR")

    def test_removed_fields_are_rejected_by_invoke(self) -> None:
        response = self.runtime.tools.invoke(
            "shardmind_create_paper_card",
            {
                "title": "Legacy card",
                "notes": "hello",
            },
        )
        self.assertFalse(response["ok"])
        self.assertEqual(response["error"]["code"], "INVALID_INPUT")
        self.assertIn("unexpected keyword", response["error"]["message"])

    def test_claude_safe_tool_aliases_resolve(self) -> None:
        response = self.runtime.tools.invoke(
            "shardmind_create_note",
            {"title": "Alias note", "content": "hello from Claude"},
        )
        self.assertTrue(response["ok"])
        note_id = response["result"]["id"]

        fetched = self.runtime.tools.invoke("shardmind_get_object", {"id": note_id})
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["id"], note_id)

    def test_claude_safe_paper_card_aliases_resolve(self) -> None:
        response = self.runtime.tools.invoke(
            "shardmind_create_paper_card",
            {"title": "Alias card", "sections": {"notes": "hello from Claude"}},
        )
        self.assertTrue(response["ok"])
        paper_id = response["result"]["id"]

        fetched = self.runtime.tools.invoke("shardmind_get_object", {"id": paper_id})
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["type"], "paper-card")

    def test_registered_tools_expose_typed_parameters(self) -> None:
        server = register_tools(FastMCP("ShardMind"), self.runtime.tools)
        create_note = server._tool_manager._tools["shardmind_create_note"]  # noqa: SLF001
        parameters = create_note.parameters
        self.assertIn("content", parameters["properties"])
        self.assertNotIn("payload", parameters["properties"])
        self.assertIn("content", parameters["required"])
        self.assertIn("wikilink", parameters["properties"]["content"]["description"].lower())
        self.assertIn("relative_path", parameters["properties"])
        self.assertIn(
            "Prefer existing tags",
            parameters["properties"]["tags"]["description"],
        )
        self.assertIn(
            "shardmind_list_tags",
            parameters["properties"]["tags"]["description"],
        )
        create_paper = server._tool_manager._tools["shardmind_create_paper_card"]  # noqa: SLF001
        self.assertIn("citekey", create_paper.parameters["properties"])
        self.assertIn("sections", create_paper.parameters["properties"])
        self.assertIn("source", create_paper.parameters["properties"])
        self.assertIn("status", create_paper.parameters["properties"])
        self.assertIn("relative_path", create_paper.parameters["properties"])
        self.assertNotIn("notes", create_paper.parameters["properties"])
        self.assertIn(
            "mottes2026gradient",
            create_paper.parameters["properties"]["citekey"]["description"],
        )
        self.assertIn(
            "Use sections.notes for raw source capture only",
            create_paper.parameters["properties"]["sections"]["description"],
        )
        self.assertIn(
            "Do not include duplicate headings",
            create_paper.parameters["properties"]["sections"]["description"],
        )
        self.assertIn(
            "shardmind_edit_paper_card",
            create_paper.parameters["properties"]["sections"]["description"],
        )
        self.assertIn(
            "Do not put a synthesized paper summary",
            create_paper.parameters["properties"]["sections"]["description"],
        )
        self.assertIn(
            "usable in one tool call",
            create_paper.parameters["properties"]["sections"]["description"],
        )
        self.assertIn(
            "Prefer existing tags",
            create_paper.parameters["properties"]["tags"]["description"],
        )
        self.assertIn(
            "shardmind_list_tags",
            create_paper.parameters["properties"]["tags"]["description"],
        )
        edit_note = server._tool_manager._tools["shardmind_edit_note"]  # noqa: SLF001
        self.assertIn("id", edit_note.parameters["required"])
        self.assertIn("sections", edit_note.parameters["properties"])
        self.assertIn(
            "Supported key: content",
            edit_note.parameters["properties"]["sections"]["description"],
        )
        self.assertIn(
            "refresh replaces existing values",
            edit_note.parameters["properties"]["mode"]["description"],
        )
        edit_paper = server._tool_manager._tools["shardmind_edit_paper_card"]  # noqa: SLF001
        self.assertIn(
            "summary=high-level takeaway in 2-4 sentences",
            edit_paper.parameters["properties"]["sections"]["description"],
        )
        self.assertIn(
            "Use these structured sections for synthesized content",
            edit_paper.parameters["properties"]["sections"]["description"],
        )
        move_object = server._tool_manager._tools["shardmind_move_object"]  # noqa: SLF001
        self.assertIn("id", move_object.parameters["required"])
        self.assertIn("relative_path", move_object.parameters["required"])
        delete_object = server._tool_manager._tools["shardmind_delete_object"]  # noqa: SLF001
        self.assertIn("id", delete_object.parameters["required"])
        reindex_all = server._tool_manager._tools["shardmind_reindex_all"]  # noqa: SLF001
        self.assertEqual(reindex_all.parameters["properties"], {})

    def test_registered_tools_reject_unknown_fields(self) -> None:
        server = register_tools(FastMCP("ShardMind"), self.runtime.tools)
        create_note = server._tool_manager._tools["shardmind_create_note"]  # noqa: SLF001
        with self.assertRaises(ToolError):
            anyio.run(
                create_note.run,
                {"title": "Strict", "content": "body", "normalize": True},
            )

    def test_list_tags_returns_indexed_tags(self) -> None:
        note = self.runtime.tools.create_note(
            title="Tagged list",
            content="body for search",
            tags=["list-smoke", "shared-tag"],
        )
        paper = self.runtime.tools.create_paper_card(
            title="Tagged paper",
            sections={"notes": "abstract for search"},
            tags=["shared-tag", "paper-tag"],
        )
        self.assertTrue(note["ok"])
        self.assertTrue(paper["ok"])

        listed = self.runtime.tools.list_tags(limit=50)
        self.assertTrue(listed["ok"])
        self.assertEqual(
            set(listed["result"]["tags"]),
            {"list-smoke", "shared-tag", "paper-tag"},
        )

        notes_only = self.runtime.tools.list_tags(object_type="note", limit=50)
        self.assertTrue(notes_only["ok"])
        self.assertEqual(set(notes_only["result"]["tags"]), {"list-smoke", "shared-tag"})

    def test_list_tags_prunes_deleted_ghosts(self) -> None:
        kept = self.runtime.tools.create_note(
            title="Live tag note",
            content="body",
            tags=["live-tag"],
        )
        ghost = self.runtime.tools.create_note(
            title="Ghost tag note",
            content="body",
            tags=["ghost-tag"],
        )
        self.assertTrue(kept["ok"])
        self.assertTrue(ghost["ok"])

        deleted_path = self.runtime.settings.vault_path / ghost["result"]["path"]
        deleted_path.unlink()

        listed = self.runtime.tools.list_tags(limit=50)
        self.assertTrue(listed["ok"])
        self.assertEqual(set(listed["result"]["tags"]), {"live-tag"})
        self.assertIsNone(self.runtime.index.get_path(ghost["result"]["id"]))

    def test_list_objects_includes_wikilink_fields(self) -> None:
        created = self.runtime.tools.create_paper_card(
            title="Listable card",
            sections={"notes": "alpha"},
        )
        self.assertTrue(created["ok"])

        listed = self.runtime.tools.list_objects(object_type="paper-card", limit=10)
        self.assertTrue(listed["ok"])
        item = listed["result"]["objects"][0]
        self.assertEqual(item["id"], created["result"]["id"])
        self.assertEqual(item["paper_title"], "Listable card")
        self.assertEqual(item["wikilink"], Path(item["path"]).stem)

    def test_list_objects_prunes_deleted_ghosts_and_refills(self) -> None:
        first = self.runtime.tools.create_note(title="First", content="alpha")
        second = self.runtime.tools.create_note(title="Second", content="beta")
        third = self.runtime.tools.create_note(title="Third", content="gamma")
        self.assertTrue(first["ok"])
        self.assertTrue(second["ok"])
        self.assertTrue(third["ok"])

        deleted_path = self.runtime.settings.vault_path / third["result"]["path"]
        deleted_path.unlink()

        listed = self.runtime.tools.list_objects(object_type="note", limit=2)
        self.assertTrue(listed["ok"])
        objects = listed["result"]["objects"]
        self.assertEqual(len(objects), 2)
        ids = {item["id"] for item in objects}
        self.assertEqual(ids, {first["result"]["id"], second["result"]["id"]})
        self.assertIsNone(self.runtime.index.get_path(third["result"]["id"]))

    def test_list_objects_drains_more_than_three_stale_rows(self) -> None:
        created = [
            self.runtime.tools.create_note(title=f"Note {index}", content="alpha")
            for index in range(5)
        ]
        for response in created:
            self.assertTrue(response["ok"])

        for response in created[1:]:
            deleted_path = self.runtime.settings.vault_path / response["result"]["path"]
            deleted_path.unlink()

        listed = self.runtime.tools.list_objects(object_type="note", limit=1)
        self.assertTrue(listed["ok"])
        self.assertEqual(len(listed["result"]["objects"]), 1)
        self.assertEqual(listed["result"]["objects"][0]["id"], created[0]["result"]["id"])

    def test_search_repairs_moved_paths(self) -> None:
        created = self.runtime.tools.create_note(
            title="Moved note",
            content="delta repair target",
        )
        self.assertTrue(created["ok"])
        original_path = created["result"]["path"]
        source = self.runtime.settings.vault_path / original_path
        destination = self.runtime.settings.vault_path / "notes" / "scratch" / "2026" / source.name
        destination.parent.mkdir(parents=True, exist_ok=True)
        source.replace(destination)

        searched = self.runtime.tools.search(query="delta", object_types=["note"], top_k=5)
        self.assertTrue(searched["ok"])
        result = searched["result"]["results"][0]
        self.assertEqual(result["id"], created["result"]["id"])
        self.assertEqual(
            result["path"],
            destination.relative_to(self.runtime.settings.vault_path).as_posix(),
        )
        self.assertEqual(
            self.runtime.index.get_path(created["result"]["id"]),
            result["path"],
        )
        self.assertEqual(result["note_title"], "Moved note")
        self.assertEqual(result["wikilink"], Path(result["path"]).stem)

    def test_search_prunes_deleted_ghosts(self) -> None:
        created = self.runtime.tools.create_paper_card(
            title="Ghost card",
            sections={"notes": "epsilon spectral trace"},
        )
        self.assertTrue(created["ok"])
        deleted_path = self.runtime.settings.vault_path / created["result"]["path"]
        deleted_path.unlink()

        searched = self.runtime.tools.search(
            query="spectral",
            object_types=["paper-card"],
            top_k=5,
        )
        self.assertTrue(searched["ok"])
        self.assertEqual(searched["result"]["results"], [])
        self.assertIsNone(self.runtime.index.get_path(created["result"]["id"]))
        connection = self.runtime.index.connection
        self.assertIsNotNone(connection)
        chunk_count = connection.execute(
            "SELECT COUNT(*) FROM chunks_fts WHERE document_id = ?",
            (created["result"]["id"],),
        ).fetchone()[0]
        self.assertEqual(chunk_count, 0)

    def test_get_object_tolerates_unrelated_malformed_file_during_repair(self) -> None:
        created = self.runtime.tools.create_note(title="Moved note", content="delta repair target")
        self.assertTrue(created["ok"])
        source = self.runtime.settings.vault_path / created["result"]["path"]
        destination = self.runtime.settings.vault_path / "notes" / "scratch" / "2026" / source.name
        destination.parent.mkdir(parents=True, exist_ok=True)
        source.replace(destination)
        bad = self.runtime.settings.vault_path / "notes" / "inbox" / "broken.md"
        bad.write_text(
            "---\nid: paper-11111111111111111111111111111111\ntype: paper-card\n---\n",
            encoding="utf-8",
        )

        fetched = self.runtime.tools.get_object(created["result"]["id"])
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["id"], created["result"]["id"])

    def test_user_notes_remain_rejected_from_edit(self) -> None:
        created = self.runtime.tools.create_paper_card(
            title="Protected notes",
            sections={"notes": "seed"},
        )
        self.assertTrue(created["ok"])

        response = self.runtime.tools.edit_paper_card(
            id=created["result"]["id"],
            sections={"user_notes": "hands off"},
            mode="fill-empty",
        )
        self.assertFalse(response["ok"])
        self.assertEqual(response["error"]["code"], "INVALID_INPUT")

    def test_all_registered_tools_have_descriptions_and_annotations(self) -> None:
        server = register_tools(FastMCP("ShardMind"), self.runtime.tools)
        tools = server._tool_manager._tools  # noqa: SLF001
        expected_names = {
            "shardmind_append_to_note",
            "shardmind_create_note",
            "shardmind_create_paper_card",
            "shardmind_delete_object",
            "shardmind_edit_note",
            "shardmind_edit_paper_card",
            "shardmind_get_context",
            "shardmind_get_links",
            "shardmind_get_object",
            "shardmind_list_objects",
            "shardmind_list_tags",
            "shardmind_move_object",
            "shardmind_reindex_all",
            "shardmind_search",
            "shardmind_sync_index",
        }
        self.assertEqual(set(tools.keys()), expected_names)
        self.assertEqual(len(tools), 15)

        read_only_tools = {
            "shardmind_get_context",
            "shardmind_get_links",
            "shardmind_get_object",
            "shardmind_list_objects",
            "shardmind_list_tags",
            "shardmind_search",
        }
        destructive_tools = {"shardmind_delete_object"}
        idempotent_tools = {"shardmind_reindex_all", "shardmind_sync_index"}

        for name, tool in tools.items():
            self.assertTrue(
                tool.description and tool.description.strip(), f"Empty docstring: {name}"
            )
            annotations = tool.annotations
            self.assertIsNotNone(annotations, f"Missing annotations on {name}")
            self.assertIs(annotations.openWorldHint, False, f"openWorldHint on {name}")
            self.assertIs(
                annotations.readOnlyHint,
                name in read_only_tools,
                f"readOnlyHint on {name}",
            )
            self.assertIs(
                annotations.destructiveHint,
                name in destructive_tools,
                f"destructiveHint on {name}",
            )
            self.assertIs(
                annotations.idempotentHint,
                name in idempotent_tools,
                f"idempotentHint on {name}",
            )

    def test_create_paper_card_exposes_status_enum_and_strict_sections_defs(self) -> None:
        server = register_tools(FastMCP("ShardMind"), self.runtime.tools)
        create_paper = server._tool_manager._tools["shardmind_create_paper_card"]  # noqa: SLF001
        params = create_paper.parameters
        status_schema = params["properties"]["status"]
        enum_values: list[str] = []
        if "enum" in status_schema:
            enum_values = list(status_schema["enum"])
        else:
            for variant in status_schema.get("anyOf", []):
                if "enum" in variant:
                    enum_values = list(variant["enum"])
                    break
        self.assertEqual(
            set(enum_values),
            {"unread", "queued", "reading", "reviewed", "archived"},
        )

        self.assertIn("$defs", params)
        sections_def = params["$defs"]["PaperCardSectionsPatch"]
        self.assertIs(sections_def.get("additionalProperties"), False)
        self.assertNotIn("user_notes", sections_def.get("properties", {}))

        with self.assertRaises(ToolError):
            anyio.run(
                create_paper.run,
                {
                    "title": "Strict sections",
                    "sections": {"user_notes": "forbidden"},
                },
            )

    def test_invoke_validates_bounds_types_and_bools(self) -> None:
        bad_top_k = self.runtime.tools.invoke("shardmind_search", {"query": "test", "top_k": -1})
        self.assertFalse(bad_top_k["ok"])
        self.assertEqual(bad_top_k["error"]["code"], "INVALID_INPUT")

        bad_limit = self.runtime.tools.invoke("shardmind_list_objects", {"limit": 999})
        self.assertFalse(bad_limit["ok"])
        self.assertEqual(bad_limit["error"]["code"], "INVALID_INPUT")

        bad_tags = self.runtime.tools.invoke(
            "shardmind_create_note",
            {"title": "Bad tags", "content": "body", "tags": "not-a-list"},
        )
        self.assertFalse(bad_tags["ok"])
        self.assertEqual(bad_tags["error"]["code"], "INVALID_INPUT")

        bool_top_k = self.runtime.tools.invoke("shardmind_search", {"query": "test", "top_k": True})
        self.assertFalse(bool_top_k["ok"])
        self.assertEqual(bool_top_k["error"]["code"], "INVALID_INPUT")

        bool_limit = self.runtime.tools.invoke("shardmind_list_objects", {"limit": False})
        self.assertFalse(bool_limit["ok"])
        self.assertEqual(bool_limit["error"]["code"], "INVALID_INPUT")

        unknown = self.runtime.tools.invoke(
            "shardmind_create_note",
            {"title": "Unknown", "content": "body", "bogus": 1},
        )
        self.assertFalse(unknown["ok"])
        self.assertEqual(unknown["error"]["code"], "INVALID_INPUT")
        self.assertIn("unexpected keyword", unknown["error"]["message"])

    def test_unified_write_responses_include_wikilink_titles_and_edit_reports(self) -> None:
        created_note = self.runtime.tools.create_note(
            title="Unified Note",
            content="Initial body",
        )
        self.assertTrue(created_note["ok"])
        note_res = created_note["result"]
        self.assertEqual(note_res["wikilink"], Path(note_res["path"]).stem)
        self.assertEqual(note_res["note_title"], "Unified Note")

        appended = self.runtime.tools.append_to_note(id=note_res["id"], content="More text")
        self.assertTrue(appended["ok"])
        append_res = appended["result"]
        self.assertEqual(append_res["wikilink"], Path(append_res["path"]).stem)
        self.assertEqual(append_res["note_title"], "Unified Note")

        edited_note = self.runtime.tools.edit_note(
            id=note_res["id"],
            sections={"content": "Should be skipped"},
            mode="fill-empty",
        )
        self.assertTrue(edited_note["ok"])
        edit_note_res = edited_note["result"]
        self.assertEqual(edit_note_res["wikilink"], Path(edit_note_res["path"]).stem)
        self.assertEqual(edit_note_res["note_title"], "Unified Note")
        self.assertFalse(edit_note_res["changed"])
        self.assertEqual(edit_note_res["updated_fields"], [])
        self.assertEqual(edit_note_res["skipped_fields"], ["sections.content"])

        created_paper = self.runtime.tools.create_paper_card(
            title="Unified Paper",
            sections={"summary": "Existing summary"},
        )
        self.assertTrue(created_paper["ok"])
        paper_res = created_paper["result"]
        self.assertEqual(paper_res["wikilink"], Path(paper_res["path"]).stem)
        self.assertEqual(paper_res["paper_title"], "Unified Paper")

        edited_paper = self.runtime.tools.edit_paper_card(
            id=paper_res["id"],
            sections={"summary": "Ignored summary", "why_relevant": "Added relevance"},
            mode="fill-empty",
        )
        self.assertTrue(edited_paper["ok"])
        edit_paper_res = edited_paper["result"]
        self.assertEqual(edit_paper_res["wikilink"], Path(edit_paper_res["path"]).stem)
        self.assertEqual(edit_paper_res["paper_title"], "Unified Paper")
        self.assertTrue(edit_paper_res["changed"])
        self.assertEqual(edit_paper_res["updated_fields"], ["sections.why_relevant"])
        self.assertEqual(edit_paper_res["skipped_fields"], ["sections.summary"])

        noop_paper = self.runtime.tools.edit_paper_card(
            id=paper_res["id"],
            sections={"summary": "Still ignored"},
            mode="fill-empty",
        )
        self.assertTrue(noop_paper["ok"])
        self.assertFalse(noop_paper["result"]["changed"])
        self.assertEqual(noop_paper["result"]["updated_fields"], [])
        self.assertEqual(noop_paper["result"]["skipped_fields"], ["sections.summary"])

    def test_get_object_by_relative_path_and_argument_validation(self) -> None:
        created = self.runtime.tools.create_note(
            title="Path Lookup",
            content="Find me by path",
            relative_path="notes/projects/path-lookup.md",
        )
        self.assertTrue(created["ok"])

        fetched = self.runtime.tools.get_object(relative_path="notes/projects/path-lookup.md")
        self.assertTrue(fetched["ok"])
        self.assertEqual(fetched["result"]["id"], created["result"]["id"])
        self.assertEqual(fetched["result"]["path"], "notes/projects/path-lookup.md")

        neither = self.runtime.tools.get_object()
        self.assertFalse(neither["ok"])
        self.assertEqual(neither["error"]["code"], "INVALID_INPUT")

        both = self.runtime.tools.get_object(
            id=created["result"]["id"],
            relative_path="notes/projects/path-lookup.md",
        )
        self.assertFalse(both["ok"])
        self.assertEqual(both["error"]["code"], "INVALID_INPUT")

    def test_edit_paper_card_title_tag_deltas_and_duplicate_citekey(self) -> None:
        first = self.runtime.tools.create_paper_card(
            title="First Paper",
            citekey="smith2025first",
            tags=["alpha", "beta"],
        )
        second = self.runtime.tools.create_paper_card(
            title="Second Paper",
            citekey="jones2026second",
            tags=["gamma"],
        )
        self.assertTrue(first["ok"])
        self.assertTrue(second["ok"])

        edited = self.runtime.tools.edit_paper_card(
            id=first["result"]["id"],
            metadata={"title": "First Paper Revised"},
            add_tags=["delta"],
            remove_tags=["alpha"],
            mode="refresh",
        )
        self.assertTrue(edited["ok"])
        self.assertTrue(edited["result"]["changed"])
        self.assertEqual(edited["result"]["paper_title"], "First Paper Revised")
        self.assertIn("metadata.title", edited["result"]["updated_fields"])
        self.assertIn("metadata.tags", edited["result"]["updated_fields"])

        fetched_first = self.runtime.tools.get_object(id=first["result"]["id"])
        self.assertTrue(fetched_first["ok"])
        self.assertEqual(fetched_first["result"]["paper_title"], "First Paper Revised")
        self.assertEqual(fetched_first["result"]["frontmatter"]["tags"], ["beta", "delta"])

        dup = self.runtime.tools.edit_paper_card(
            id=second["result"]["id"],
            metadata={"citekey": "smith2025first"},
            mode="refresh",
        )
        self.assertFalse(dup["ok"])
        self.assertEqual(dup["error"]["code"], "DUPLICATE_OBJECT")

        fetched_second = self.runtime.tools.get_object(id=second["result"]["id"])
        self.assertTrue(fetched_second["ok"])
        self.assertEqual(fetched_second["result"]["frontmatter"]["citekey"], "jones2026second")

        rebuilt = self.runtime.tools.reindex_all()
        self.assertTrue(rebuilt["ok"])
        self.assertEqual(rebuilt["result"]["indexed_count"], 2)
        self.assertEqual(rebuilt["result"]["skipped_count"], 0)

    def test_list_tags_returns_tag_counts_and_drops_externally_removed_tags(self) -> None:
        first = self.runtime.tools.create_note(
            title="Tag One",
            content="body one",
            tags=["shared", "only-first"],
        )
        second = self.runtime.tools.create_note(
            title="Tag Two",
            content="body two",
            tags=["shared"],
        )
        self.assertTrue(first["ok"])
        self.assertTrue(second["ok"])

        listed = self.runtime.tools.list_tags(limit=50)
        self.assertTrue(listed["ok"])
        self.assertEqual(listed["result"]["tags"], ["only-first", "shared"])
        self.assertEqual(listed["result"]["tag_counts"], {"only-first": 1, "shared": 2})

        first_path = self.runtime.settings.vault_path / first["result"]["path"]
        original = first_path.read_text(encoding="utf-8")
        updated = original.replace("only-first", "replacement-tag")
        self.assertNotEqual(original, updated)
        first_path.write_text(updated, encoding="utf-8")
        st = first_path.stat()
        os.utime(first_path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        after = self.runtime.tools.list_tags(limit=50)
        self.assertTrue(after["ok"])
        self.assertNotIn("only-first", after["result"]["tags"])
        self.assertNotIn("only-first", after["result"]["tag_counts"])
        self.assertEqual(after["result"]["tag_counts"]["shared"], 2)
        self.assertEqual(after["result"]["tag_counts"]["replacement-tag"], 1)

    def test_list_objects_and_search_respect_scope_refresh_tags_and_filters(self) -> None:
        moved = self.runtime.tools.create_note(
            title="Scoped Note",
            content="quasar beacon",
            relative_path="notes/inbox/scoped-note.md",
            tags=["old-tag"],
        )
        staying = self.runtime.tools.create_note(
            title="Staying Note",
            content="quasar anchor",
            relative_path="notes/inbox/staying-note.md",
            tags=["old-tag"],
        )
        paper_2023 = self.runtime.tools.create_paper_card(
            title="Paper 2023",
            year=2023,
            status="reading",
            sections={"summary": "quasar cosmology review"},
        )
        paper_2025 = self.runtime.tools.create_paper_card(
            title="Paper 2025",
            year=2025,
            status="reviewed",
            sections={"summary": "quasar observations"},
        )
        paper_2026 = self.runtime.tools.create_paper_card(
            title="Paper 2026",
            year=2026,
            status="reviewed",
            sections={"summary": "quasar outlook"},
        )
        for resp in (moved, staying, paper_2023, paper_2025, paper_2026):
            self.assertTrue(resp["ok"])

        # Externally edit staying note tags.
        staying_path = self.runtime.settings.vault_path / staying["result"]["path"]
        staying_text = staying_path.read_text(encoding="utf-8").replace("old-tag", "fresh-tag")
        staying_path.write_text(staying_text, encoding="utf-8")
        st = staying_path.stat()
        os.utime(staying_path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        # Externally move scoped note outside notes/inbox.
        source = self.runtime.settings.vault_path / moved["result"]["path"]
        destination = self.runtime.settings.vault_path / "archive" / "2026" / source.name
        destination.parent.mkdir(parents=True, exist_ok=True)
        source.replace(destination)

        listed_scoped = self.runtime.tools.list_objects(
            object_type="note",
            path_scope="notes/inbox",
            limit=10,
        )
        self.assertTrue(listed_scoped["ok"])
        self.assertEqual(
            [item["id"] for item in listed_scoped["result"]["objects"]],
            [staying["result"]["id"]],
        )

        searched_scoped = self.runtime.tools.search(
            query="quasar",
            object_types=["note"],
            path_scope="notes/inbox",
            top_k=10,
        )
        self.assertTrue(searched_scoped["ok"])
        self.assertEqual(len(searched_scoped["result"]["results"]), 1)
        self.assertEqual(searched_scoped["result"]["results"][0]["id"], staying["result"]["id"])
        self.assertEqual(searched_scoped["result"]["results"][0]["tags"], ["fresh-tag"])

        # Filter by status, exact year, year range, and offset in list_objects and search.
        listed_reviewed = self.runtime.tools.list_objects(
            object_type="paper-card",
            status="reviewed",
            year_min=2025,
            year_max=2026,
            limit=10,
        )
        self.assertTrue(listed_reviewed["ok"])
        reviewed_ids = {item["id"] for item in listed_reviewed["result"]["objects"]}
        self.assertEqual(reviewed_ids, {paper_2025["result"]["id"], paper_2026["result"]["id"]})

        listed_year = self.runtime.tools.list_objects(object_type="paper-card", year=2023)
        self.assertTrue(listed_year["ok"])
        self.assertEqual(
            [item["id"] for item in listed_year["result"]["objects"]],
            [paper_2023["result"]["id"]],
        )

        listed_offset = self.runtime.tools.list_objects(
            object_type="paper-card",
            status="reviewed",
            limit=1,
            offset=1,
        )
        self.assertTrue(listed_offset["ok"])
        self.assertEqual(len(listed_offset["result"]["objects"]), 1)

        searched_filtered = self.runtime.tools.search(
            query="quasar",
            object_types=["paper-card"],
            status="reviewed",
            year_min=2025,
            year_max=2025,
            top_k=10,
        )
        self.assertTrue(searched_filtered["ok"])
        self.assertEqual(
            [item["id"] for item in searched_filtered["result"]["results"]],
            [paper_2025["result"]["id"]],
        )

        searched_year = self.runtime.tools.search(
            query="quasar",
            object_types=["paper-card"],
            year=2023,
            top_k=10,
        )
        self.assertTrue(searched_year["ok"])
        self.assertEqual(
            [item["id"] for item in searched_year["result"]["results"]],
            [paper_2023["result"]["id"]],
        )

        searched_offset = self.runtime.tools.search(
            query="quasar",
            object_types=["paper-card"],
            status="reviewed",
            top_k=1,
            offset=1,
        )
        self.assertTrue(searched_offset["ok"])
        self.assertEqual(len(searched_offset["result"]["results"]), 1)

    def test_list_objects_walks_vault_at_most_once_for_multiple_ghosts(self) -> None:
        created = [
            self.runtime.tools.create_note(title=f"Ghost {i}", content="body") for i in range(4)
        ]
        for resp in created:
            self.assertTrue(resp["ok"])
        for resp in created[:3]:
            (self.runtime.settings.vault_path / resp["result"]["path"]).unlink()

        with patch.object(
            self.runtime.vault,
            "build_vault_id_map",
            wraps=self.runtime.vault.build_vault_id_map,
        ) as spy:
            listed = self.runtime.tools.list_objects(object_type="note", limit=10)

        self.assertTrue(listed["ok"])
        self.assertEqual(
            [item["id"] for item in listed["result"]["objects"]],
            [created[3]["result"]["id"]],
        )
        self.assertLessEqual(spy.call_count, 1)

    def test_sync_index_reports_add_modify_remove_and_unchanged(self) -> None:
        kept = self.runtime.tools.create_note(title="Kept", content="stable text")
        modified = self.runtime.tools.create_note(title="Modified", content="before edit")
        removed = self.runtime.tools.create_note(title="Removed", content="goodbye")
        for resp in (kept, modified, removed):
            self.assertTrue(resp["ok"])

        (self.runtime.settings.vault_path / removed["result"]["path"]).unlink()

        mod_path = self.runtime.settings.vault_path / modified["result"]["path"]
        mod_path.write_text(
            mod_path.read_text(encoding="utf-8").replace("before edit", "after external edit"),
            encoding="utf-8",
        )
        st = mod_path.stat()
        os.utime(mod_path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        # Add an unindexed valid note directly on disk.
        new_note = self.runtime.tools.create_note(title="Added External", content="new body")
        self.assertTrue(new_note["ok"])
        self.runtime.index.remove_object(new_note["result"]["id"])

        synced = self.runtime.tools.invoke("shardmind_sync_index", {})
        self.assertTrue(synced["ok"])
        self.assertEqual(synced["result"]["added"], 1)
        self.assertEqual(synced["result"]["updated"], 1)
        self.assertEqual(synced["result"]["removed"], 1)
        self.assertEqual(synced["result"]["unchanged"], 1)
        self.assertEqual(synced["result"]["skipped_count"], 0)

        searched = self.runtime.tools.search(query="external", object_types=["note"], top_k=10)
        self.assertTrue(searched["ok"])
        self.assertEqual(
            {item["id"] for item in searched["result"]["results"]},
            {modified["result"]["id"], new_note["result"]["id"]},
        )

    def test_search_handles_punctuation_queries_without_internal_error(self) -> None:
        note = self.runtime.tools.create_note(
            title="Long-term Memory",
            content="Long-term memory referencing arxiv:2501.00001.",
        )
        self.assertTrue(note["ok"])

        hyphen_res = self.runtime.tools.search(query="long-term", object_types=["note"], top_k=5)
        self.assertTrue(hyphen_res["ok"])
        self.assertEqual(hyphen_res["result"]["results"][0]["id"], note["result"]["id"])

        colon_res = self.runtime.tools.search(query="arxiv:2501", object_types=["note"], top_k=5)
        self.assertTrue(colon_res["ok"])
        self.assertEqual(colon_res["result"]["results"][0]["id"], note["result"]["id"])

    def test_search_excludes_removed_term_and_refreshes_snippet_after_external_edit(self) -> None:
        note_a = self.runtime.tools.create_note(
            title="Physics Note A",
            content="quantum entanglement study",
        )
        self.assertTrue(note_a["ok"])
        path_a = self.runtime.settings.vault_path / note_a["result"]["path"]
        path_a.write_text(
            path_a.read_text(encoding="utf-8").replace(
                "quantum entanglement study",
                "classical mechanics only",
            ),
            encoding="utf-8",
        )
        st_a = path_a.stat()
        os.utime(path_a, ns=(st_a.st_atime_ns, st_a.st_mtime_ns + 1_000_000_000))

        res_a = self.runtime.tools.search(query="quantum")
        self.assertTrue(res_a["ok"])
        self.assertEqual(res_a["result"]["results"], [])

        note_b = self.runtime.tools.create_note(
            title="Physics Note B",
            content="quantum old phrase",
        )
        self.assertTrue(note_b["ok"])
        path_b = self.runtime.settings.vault_path / note_b["result"]["path"]
        path_b.write_text(
            path_b.read_text(encoding="utf-8").replace(
                "quantum old phrase",
                "quantum new phrase",
            ),
            encoding="utf-8",
        )
        st_b = path_b.stat()
        os.utime(path_b, ns=(st_b.st_atime_ns, st_b.st_mtime_ns + 1_000_000_000))

        res_b = self.runtime.tools.search(query="quantum")
        self.assertTrue(res_b["ok"])
        self.assertEqual(len(res_b["result"]["results"]), 1)
        snippet = res_b["result"]["results"][0]["snippet"]
        self.assertIn("new phrase", snippet)
        self.assertNotIn("old phrase", snippet)

    def test_external_duplicate_citekey_does_not_crash_read_tools(self) -> None:
        pc1 = self.runtime.tools.create_paper_card(
            title="First Citekey Paper",
            citekey="alpha2025dup",
            tags=["dupcheck"],
            sections={"summary": "sharedduptoken first paper"},
        )
        pc2 = self.runtime.tools.create_paper_card(
            title="Second Citekey Paper",
            citekey="beta2026dup",
            tags=["dupcheck"],
            sections={"summary": "sharedduptoken second paper"},
        )
        self.assertTrue(pc1["ok"])
        self.assertTrue(pc2["ok"])
        pc2_id = pc2["result"]["id"]
        pp2 = pc2["result"]["path"]

        disk_path = self.runtime.settings.vault_path / pp2
        disk_path.write_text(
            disk_path.read_text(encoding="utf-8").replace("beta2026dup", "alpha2025dup"),
            encoding="utf-8",
        )
        st = disk_path.stat()
        os.utime(disk_path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        self.assertTrue(self.runtime.tools.list_objects()["ok"])
        self.assertTrue(self.runtime.tools.search(query="sharedduptoken")["ok"])
        self.assertTrue(self.runtime.tools.list_tags()["ok"])
        self.assertTrue(self.runtime.tools.get_object(id=pc2_id)["ok"])
        self.assertTrue(self.runtime.tools.get_object(relative_path=pp2)["ok"])

    def test_fastmcp_rejects_bool_for_top_level_int_parameters(self) -> None:
        server = register_tools(FastMCP("ShardMind"), self.runtime.tools)
        tools = server._tool_manager._tools  # noqa: SLF001
        cases = [
            ("shardmind_get_context", {"query": "x", "max_objects": True}),
            ("shardmind_get_context", {"query": "x", "max_tokens": True}),
            ("shardmind_get_context", {"query": "x", "max_hops": True}),
            ("shardmind_get_links", {"id": "note-1", "limit": True}),
            ("shardmind_list_objects", {"limit": True}),
            ("shardmind_search", {"query": "x", "top_k": True}),
            ("shardmind_create_paper_card", {"title": "T", "year": True}),
        ]
        for tool_name, payload in cases:
            with self.subTest(tool=tool_name, payload=payload):
                with self.assertRaises(ToolError):
                    anyio.run(tools[tool_name].run, payload)

    def test_list_objects_replaced_file_walks_vault_at_most_once(self) -> None:
        n1 = self.runtime.tools.create_note(title="Note One", content="first body")
        n2 = self.runtime.tools.create_note(title="Note Two", content="second body longer")
        n3 = self.runtime.tools.create_note(title="Note Three", content="third body")
        n4 = self.runtime.tools.create_note(title="Note Four", content="fourth body longer")
        for resp in (n1, n2, n3, n4):
            self.assertTrue(resp["ok"])

        p1 = self.runtime.settings.vault_path / n1["result"]["path"]
        p2 = self.runtime.settings.vault_path / n2["result"]["path"]
        p3 = self.runtime.settings.vault_path / n3["result"]["path"]
        p4 = self.runtime.settings.vault_path / n4["result"]["path"]

        p1.write_text(p2.read_text(encoding="utf-8"), encoding="utf-8")
        st1 = p1.stat()
        os.utime(p1, ns=(st1.st_atime_ns, st1.st_mtime_ns + 1_000_000_000))
        p2.unlink()

        p3.write_text(p4.read_text(encoding="utf-8"), encoding="utf-8")
        st3 = p3.stat()
        os.utime(p3, ns=(st3.st_atime_ns, st3.st_mtime_ns + 1_000_000_000))
        p4.unlink()

        with patch.object(
            self.runtime.vault,
            "build_vault_id_map",
            wraps=self.runtime.vault.build_vault_id_map,
        ) as spy:
            listed = self.runtime.tools.list_objects(limit=50)

        self.assertTrue(listed["ok"])
        self.assertLessEqual(spy.call_count, 1)

    def test_get_links_directions_filters_limit_and_alias(self) -> None:
        paper = self.runtime.tools.create_paper_card(
            title="Attention Paper",
            relative_path="library/papers/attention-paper.md",
        )
        related_note = self.runtime.tools.create_note(
            title="Related Note",
            content="Mentions [[hub-note]] back.",
            relative_path="notes/inbox/related-note.md",
        )
        hub = self.runtime.tools.create_note(
            title="Hub Note",
            content=(
                "Cites [[attention-paper|Vaswani et al.]], references [[related-note]], "
                "and points to [[missing-target]]."
            ),
            relative_path="notes/inbox/hub-note.md",
        )
        for resp in (paper, related_note, hub):
            self.assertTrue(resp["ok"])

        both = self.runtime.tools.invoke("shardmind.get_links", {"id": hub["result"]["id"]})
        self.assertTrue(both["ok"])
        res = both["result"]
        self.assertEqual(res["id"], hub["result"]["id"])
        self.assertEqual(res["note_title"], "Hub Note")
        self.assertEqual(res["wikilink"], "hub-note")
        self.assertEqual(res["direction"], "both")
        self.assertEqual(
            {item["id"] for item in res["outgoing"]},
            {paper["result"]["id"], related_note["result"]["id"]},
        )
        self.assertEqual(
            [item["id"] for item in res["incoming"]],
            [related_note["result"]["id"]],
        )
        self.assertEqual(
            res["unresolved"],
            [{"target": "missing-target", "sections": ["Content"]}],
        )

        papers_only = self.runtime.tools.get_links(
            id=hub["result"]["id"],
            direction="outgoing",
            object_types=["paper-card"],
        )
        self.assertTrue(papers_only["ok"])
        self.assertEqual(len(papers_only["result"]["outgoing"]), 1)
        self.assertEqual(papers_only["result"]["outgoing"][0]["id"], paper["result"]["id"])
        self.assertEqual(papers_only["result"]["outgoing"][0]["paper_title"], "Attention Paper")
        self.assertEqual(papers_only["result"]["outgoing"][0]["wikilink"], "attention-paper")
        self.assertEqual(papers_only["result"]["outgoing"][0]["sections"], ["Content"])
        self.assertEqual(papers_only["result"]["incoming"], [])
        self.assertEqual(
            papers_only["result"]["unresolved"],
            [{"target": "missing-target", "sections": ["Content"]}],
        )

        paper_citations = self.runtime.tools.get_links(
            id=paper["result"]["id"],
            direction="incoming",
            object_types=["note"],
        )
        self.assertTrue(paper_citations["ok"])
        self.assertEqual(paper_citations["result"]["outgoing"], [])
        self.assertEqual(paper_citations["result"]["unresolved"], [])
        self.assertEqual(
            [item["id"] for item in paper_citations["result"]["incoming"]],
            [hub["result"]["id"]],
        )
        self.assertEqual(paper_citations["result"]["incoming"][0]["note_title"], "Hub Note")

        limited = self.runtime.tools.get_links(
            id=hub["result"]["id"],
            direction="outgoing",
            limit=1,
        )
        self.assertTrue(limited["ok"])
        self.assertEqual(len(limited["result"]["outgoing"]), 1)

    def test_get_links_validation_and_not_found(self) -> None:
        missing = self.runtime.tools.get_links(id="note-does-not-exist")
        self.assertFalse(missing["ok"])
        self.assertEqual(missing["error"]["code"], "OBJECT_NOT_FOUND")

        empty = self.runtime.tools.get_links(id="   ")
        self.assertFalse(empty["ok"])
        self.assertEqual(empty["error"]["code"], "INVALID_INPUT")

        bad_cases = [
            {"id": "note-1", "direction": "sideways"},
            {"id": "note-1", "limit": 0},
            {"id": "note-1", "limit": 201},
            {"id": "note-1", "limit": True},
            {"id": "note-1", "extra": 1},
        ]
        for payload in bad_cases:
            with self.subTest(payload=payload):
                resp = self.runtime.tools.invoke("shardmind_get_links", payload)
                self.assertFalse(resp["ok"])
                self.assertEqual(resp["error"]["code"], "INVALID_INPUT")

    def test_get_links_tracks_move_and_delete(self) -> None:
        target = self.runtime.tools.create_note(
            title="Target",
            content="Target body",
            relative_path="notes/inbox/target-stem.md",
        )
        source = self.runtime.tools.create_note(
            title="Source",
            content="See [[target-stem]].",
            relative_path="notes/inbox/source.md",
        )
        self.assertTrue(target["ok"])
        self.assertTrue(source["ok"])

        # Move keeping same stem preserves link with updated path.
        moved_same = self.runtime.tools.move_object(
            id=target["result"]["id"],
            relative_path="archive/2026/target-stem.md",
        )
        self.assertTrue(moved_same["ok"])
        links_same = self.runtime.tools.get_links(id=source["result"]["id"])
        self.assertTrue(links_same["ok"])
        self.assertEqual(
            links_same["result"]["outgoing"][0]["path"],
            "archive/2026/target-stem.md",
        )
        self.assertEqual(links_same["result"]["unresolved"], [])

        # Move to a new stem turns the reference unresolved and drops incoming backlink.
        moved_renamed = self.runtime.tools.move_object(
            id=target["result"]["id"],
            relative_path="archive/2026/renamed-stem.md",
        )
        self.assertTrue(moved_renamed["ok"])
        links_renamed = self.runtime.tools.get_links(id=source["result"]["id"])
        self.assertTrue(links_renamed["ok"])
        self.assertEqual(links_renamed["result"]["outgoing"], [])
        self.assertEqual(
            links_renamed["result"]["unresolved"],
            [{"target": "target-stem", "sections": ["Content"]}],
        )
        target_incoming = self.runtime.tools.get_links(
            id=target["result"]["id"],
            direction="incoming",
        )
        self.assertTrue(target_incoming["ok"])
        self.assertEqual(target_incoming["result"]["incoming"], [])

        # Delete target moves outgoing link to unresolved; delete source removes incoming.
        target_two = self.runtime.tools.create_note(
            title="Target Two",
            content="Target two body",
            relative_path="notes/inbox/target-two.md",
        )
        source_two = self.runtime.tools.create_note(
            title="Source Two",
            content="See [[target-two]].",
            relative_path="notes/inbox/source-two.md",
        )
        self.assertTrue(target_two["ok"])
        self.assertTrue(source_two["ok"])

        self.assertTrue(self.runtime.tools.delete_object(id=target_two["result"]["id"])["ok"])
        after_target_del = self.runtime.tools.get_links(id=source_two["result"]["id"])
        self.assertTrue(after_target_del["ok"])
        self.assertEqual(after_target_del["result"]["outgoing"], [])
        self.assertEqual(
            after_target_del["result"]["unresolved"],
            [{"target": "target-two", "sections": ["Content"]}],
        )

        # Deleting source removes incoming link.
        target_three = self.runtime.tools.create_note(
            title="Target Three",
            content="body",
            relative_path="notes/inbox/target-three.md",
        )
        source_three = self.runtime.tools.create_note(
            title="Source Three",
            content="Points to [[target-three]].",
            relative_path="notes/inbox/source-three.md",
        )
        self.assertTrue(target_three["ok"])
        self.assertTrue(source_three["ok"])
        self.assertTrue(self.runtime.tools.delete_object(id=source_three["result"]["id"])["ok"])
        after_source_del = self.runtime.tools.get_links(
            id=target_three["result"]["id"],
            direction="incoming",
        )
        self.assertTrue(after_source_del["ok"])
        self.assertEqual(after_source_del["result"]["incoming"], [])

    def test_get_links_reconciles_external_edits_and_deletes_with_single_scan(self) -> None:
        focal = self.runtime.tools.create_note(
            title="Focal",
            content="Initial body",
            relative_path="notes/inbox/focal.md",
        )
        ghost_targets = [
            self.runtime.tools.create_note(
                title=f"Ghost {idx}",
                content="body",
                relative_path=f"notes/inbox/ghost-{idx}.md",
            )
            for idx in range(3)
        ]
        linker = self.runtime.tools.create_note(
            title="Linker",
            content="Links to [[focal]].",
            relative_path="notes/inbox/linker.md",
        )
        for resp in (focal, linker, *ghost_targets):
            self.assertTrue(resp["ok"])

        # Externally edit focal to add links to all three ghosts.
        focal_path = self.runtime.settings.vault_path / focal["result"]["path"]
        focal_path.write_text(
            focal_path.read_text(encoding="utf-8").replace(
                "Initial body",
                "Now links [[ghost-0]] [[ghost-1]] [[ghost-2]].",
            ),
            encoding="utf-8",
        )
        st_focal = focal_path.stat()
        os.utime(focal_path, ns=(st_focal.st_atime_ns, st_focal.st_mtime_ns + 1_000_000_000))

        # Delete all three ghosts externally before calling get_links.
        for resp in ghost_targets:
            (self.runtime.settings.vault_path / resp["result"]["path"]).unlink()

        with patch.object(
            self.runtime.vault,
            "build_vault_id_map",
            wraps=self.runtime.vault.build_vault_id_map,
        ) as spy:
            focal_links = self.runtime.tools.get_links(id=focal["result"]["id"])

        self.assertTrue(focal_links["ok"])
        self.assertEqual(focal_links["result"]["outgoing"], [])
        self.assertEqual(
            [item["target"] for item in focal_links["result"]["unresolved"]],
            ["ghost-0", "ghost-1", "ghost-2"],
        )
        self.assertEqual(
            [item["id"] for item in focal_links["result"]["incoming"]],
            [linker["result"]["id"]],
        )
        self.assertLessEqual(spy.call_count, 1)

        # Externally remove the link from linker; get_links(focal, incoming) drops it.
        linker_path = self.runtime.settings.vault_path / linker["result"]["path"]
        linker_path.write_text(
            linker_path.read_text(encoding="utf-8").replace(
                "Links to [[focal]].",
                "No links here.",
            ),
            encoding="utf-8",
        )
        st_linker = linker_path.stat()
        os.utime(linker_path, ns=(st_linker.st_atime_ns, st_linker.st_mtime_ns + 1_000_000_000))

        after_edit = self.runtime.tools.get_links(
            id=focal["result"]["id"],
            direction="incoming",
        )
        self.assertTrue(after_edit["ok"])
        self.assertEqual(after_edit["result"]["incoming"], [])

    def test_get_links_tolerates_external_duplicate_citekey_and_syncs_forward_links(self) -> None:
        pc1 = self.runtime.tools.create_paper_card(
            title="Dup One",
            citekey="one2025dup",
            relative_path="library/papers/dup-one.md",
        )
        pc2 = self.runtime.tools.create_paper_card(
            title="Dup Two",
            citekey="two2026dup",
            relative_path="library/papers/dup-two.md",
        )
        note = self.runtime.tools.create_note(
            title="Citer",
            content="Cites [[dup-two]] and [[external-future]].",
            relative_path="notes/inbox/citer.md",
        )
        for resp in (pc1, pc2, note):
            self.assertTrue(resp["ok"])

        disk_pc2 = self.runtime.settings.vault_path / pc2["result"]["path"]
        disk_pc2.write_text(
            disk_pc2.read_text(encoding="utf-8").replace("two2026dup", "one2025dup"),
            encoding="utf-8",
        )
        st = disk_pc2.stat()
        os.utime(disk_pc2, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        links = self.runtime.tools.get_links(id=note["result"]["id"])
        self.assertTrue(links["ok"])
        self.assertEqual(
            [item["id"] for item in links["result"]["outgoing"]],
            [pc2["result"]["id"]],
        )

        # Create an unindexed note on disk and confirm sync_index resolves the forward link.
        ext = self.runtime.tools.create_note(
            title="External Future",
            content="Added externally",
            relative_path="notes/inbox/external-future.md",
        )
        self.assertTrue(ext["ok"])
        self.runtime.index.remove_object(ext["result"]["id"])

        synced = self.runtime.tools.sync_index()
        self.assertTrue(synced["ok"])
        self.assertEqual(synced["result"]["added"], 1)

        resolved = self.runtime.tools.get_links(id=note["result"]["id"])
        self.assertTrue(resolved["ok"])
        self.assertEqual(
            {item["id"] for item in resolved["result"]["outgoing"]},
            {ext["result"]["id"]},
        )
        # Explicit sync must evict the skipped card's stale row and its indexed text.
        self.assertIn(pc2["result"]["path"], synced["result"]["skipped_paths"])
        self.assertEqual(
            resolved["result"]["unresolved"], [{"target": "dup-two", "sections": ["Content"]}]
        )

    def test_get_links_incoming_reconciles_deleted_shadowing_sibling(self) -> None:
        shallow = self.runtime.tools.create_note(
            title="Shallow Collide",
            content="shadows deeper file",
            relative_path="archive/collide.md",
        )
        deep = self.runtime.tools.create_note(
            title="Deep Collide",
            content="shadowed initially",
            relative_path="notes/sub/collide.md",
        )
        linker = self.runtime.tools.create_note(
            title="Linker",
            content="Links to [[collide]].",
            relative_path="notes/inbox/collide-linker.md",
        )
        for resp in (shallow, deep, linker):
            self.assertTrue(resp["ok"])

        initial = self.runtime.tools.get_links(id=deep["result"]["id"], direction="incoming")
        self.assertTrue(initial["ok"])
        self.assertEqual(initial["result"]["incoming"], [])

        # Delete the shadowing sibling externally; get_links(deep) should immediately uncover it.
        (self.runtime.settings.vault_path / shallow["result"]["path"]).unlink()

        after_delete = self.runtime.tools.get_links(
            id=deep["result"]["id"],
            direction="incoming",
        )
        self.assertTrue(after_delete["ok"])
        self.assertEqual(
            [item["id"] for item in after_delete["result"]["incoming"]],
            [linker["result"]["id"]],
        )

    def test_get_links_incoming_drops_removed_link_from_conflicting_paper_card(self) -> None:
        focal = self.runtime.tools.create_note(
            title="Focal Target",
            content="Target note",
            relative_path="notes/inbox/focal-target.md",
        )
        pc1 = self.runtime.tools.create_paper_card(
            title="Primary Citekey",
            citekey="prim2025key",
            relative_path="library/papers/primary-key.md",
        )
        pc2 = self.runtime.tools.create_paper_card(
            title="Conflicting Citer",
            citekey="conf2026key",
            sections={"related_links": "References [[focal-target]]."},
            relative_path="library/papers/conflicting-citer.md",
        )
        for resp in (focal, pc1, pc2):
            self.assertTrue(resp["ok"])

        initial = self.runtime.tools.get_links(id=focal["result"]["id"], direction="incoming")
        self.assertTrue(initial["ok"])
        self.assertEqual(
            [item["id"] for item in initial["result"]["incoming"]],
            [pc2["result"]["id"]],
        )

        # Externally introduce a duplicate citekey AND remove the [[focal-target]] link.
        disk_pc2 = self.runtime.settings.vault_path / pc2["result"]["path"]
        updated_text = (
            disk_pc2.read_text(encoding="utf-8")
            .replace("conf2026key", "prim2025key")
            .replace("References [[focal-target]].", "No links anymore.")
        )
        disk_pc2.write_text(updated_text, encoding="utf-8")
        st = disk_pc2.stat()
        os.utime(disk_pc2, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        after = self.runtime.tools.get_links(id=focal["result"]["id"], direction="incoming")
        self.assertTrue(after["ok"])
        self.assertEqual(after["result"]["incoming"], [])

    def test_fastmcp_get_links_rejects_invalid_direction_limit_and_extra_fields(self) -> None:
        server = register_tools(FastMCP("ShardMind"), self.runtime.tools)
        get_links_tool = server._tool_manager._tools["shardmind_get_links"]  # noqa: SLF001
        invalid_payloads = [
            {"id": "note-1", "direction": "sideways"},
            {"id": "note-1", "limit": 0},
            {"id": "note-1", "limit": 201},
            {"id": "note-1", "unknown": "value"},
        ]
        for payload in invalid_payloads:
            with self.subTest(payload=payload):
                with self.assertRaises(ToolError):
                    anyio.run(get_links_tool.run, payload)

    def test_get_links_resolves_nfd_filename_from_nfc_wikilink(self) -> None:
        nfd_target = self.runtime.tools.create_note(
            title="Cafe NFD",
            content="Espresso",
            relative_path="notes/inbox/Cafe\u0301.md",
        )
        nfc_source = self.runtime.tools.create_note(
            title="Source NFC",
            content="References [[Caf\u00e9]].",
            relative_path="notes/inbox/source-nfc.md",
        )
        self.assertTrue(nfd_target["ok"])
        self.assertTrue(nfc_source["ok"])

        source_links = self.runtime.tools.get_links(id=nfc_source["result"]["id"])
        self.assertTrue(source_links["ok"])
        self.assertEqual(
            [item["id"] for item in source_links["result"]["outgoing"]],
            [nfd_target["result"]["id"]],
        )
        self.assertEqual(source_links["result"]["unresolved"], [])

        target_links = self.runtime.tools.get_links(
            id=nfd_target["result"]["id"],
            direction="incoming",
        )
        self.assertTrue(target_links["ok"])
        self.assertEqual(
            [item["id"] for item in target_links["result"]["incoming"]],
            [nfc_source["result"]["id"]],
        )

    def test_get_context_query_ppr_ranks_convergence_above_hub_leaf(self) -> None:
        # Shared paper cited by both search seeds should outrank a leaf behind a large MOC hub.
        shared_paper = self.runtime.tools.create_paper_card(
            title="Shared Core Paper",
            sections={"summary": "Foundational retrieval framework."},
            relative_path="library/papers/shared-core.md",
        )
        bridge_paper = self.runtime.tools.create_paper_card(
            title="Two Hop Bridge",
            sections={"summary": "Bridges both seed concepts."},
            relative_path="library/papers/bridge-paper.md",
        )
        mid_a = self.runtime.tools.create_note(
            title="Mid A",
            content="Supports [[bridge-paper]].",
            relative_path="notes/inbox/mid-a.md",
        )
        mid_b = self.runtime.tools.create_note(
            title="Mid B",
            content="Also supports [[bridge-paper]].",
            relative_path="notes/inbox/mid-b.md",
        )
        moc_leaves = [
            self.runtime.tools.create_note(
                title=f"Hub Leaf {idx}",
                content="Unrelated leaf.",
                relative_path=f"notes/inbox/hub-leaf-{idx}.md",
            )
            for idx in range(12)
        ]
        moc = self.runtime.tools.create_note(
            title="Giant MOC",
            content=" ".join(f"[[hub-leaf-{idx}]]" for idx in range(12)),
            relative_path="notes/inbox/giant-moc.md",
        )
        seed_a = self.runtime.tools.create_note(
            title="Seed Note A",
            content="pprtoken note referencing [[shared-core]], [[mid-a]], and [[giant-moc]].",
            relative_path="notes/inbox/seed-a.md",
        )
        seed_b = self.runtime.tools.create_note(
            title="Seed Note B",
            content="pprtoken note referencing [[shared-core]] and [[mid-b]].",
            relative_path="notes/inbox/seed-b.md",
        )
        for resp in (shared_paper, bridge_paper, mid_a, mid_b, moc, seed_a, seed_b, *moc_leaves):
            self.assertTrue(resp["ok"])

        ctx = self.runtime.tools.invoke(
            "shardmind.get_context",
            {"query": "pprtoken", "max_objects": 7, "max_hops": 2},
        )
        self.assertTrue(ctx["ok"])
        result = ctx["result"]
        included = result["objects_included"]
        ids = [item["id"] for item in included]
        self.assertEqual(set(ids[0:2]), {seed_a["result"]["id"], seed_b["result"]["id"]})
        self.assertEqual(ids[2], shared_paper["result"]["id"])
        self.assertIn(bridge_paper["result"]["id"], ids)
        self.assertNotIn(moc_leaves[0]["result"]["id"], ids)
        self.assertLessEqual(result["tokens_estimated"], result["max_tokens"])
        self.assertIn("## [Paper Card] Shared Core Paper", result["assembled"])
        self.assertGreater(result["objects_truncated"], 0)

    def test_get_context_seed_ids_unconditional_with_type_tag_path_and_no_expand(self) -> None:
        paper_in = self.runtime.tools.create_paper_card(
            title="Tagged Paper",
            tags=["ml"],
            sections={"summary": "Core ML paper."},
            relative_path="library/papers/tagged-paper.md",
        )
        paper_out = self.runtime.tools.create_paper_card(
            title="Untagged Paper",
            sections={"summary": "Other paper."},
            relative_path="library/papers/untagged-paper.md",
        )
        note_neighbor = self.runtime.tools.create_note(
            title="Neighbor Note",
            content="Linked note",
            tags=["ml"],
            relative_path="archive/neighbor-note.md",
        )
        synthesis_note = self.runtime.tools.create_note(
            title="Synthesis Note",
            content="Connects [[tagged-paper]], [[untagged-paper]], and [[neighbor-note]].",
            relative_path="notes/inbox/synthesis-note.md",
        )
        for resp in (paper_in, paper_out, note_neighbor, synthesis_note):
            self.assertTrue(resp["ok"])

        # Explicit seed_id is unconditional even though object_types/tags/path_scope exclude it.
        filtered = self.runtime.tools.get_context(
            seed_ids=[synthesis_note["result"]["id"]],
            object_types=["paper-card"],
            tags=["ML"],
            path_scope="library/papers",
        )
        self.assertTrue(filtered["ok"])
        included = filtered["result"]["objects_included"]
        self.assertEqual(
            [item["id"] for item in included],
            [synthesis_note["result"]["id"], paper_in["result"]["id"]],
        )
        self.assertEqual(included[0]["source"], "seed")
        self.assertEqual(included[0]["hops"], 0)
        self.assertEqual(included[1]["source"], "link")
        self.assertEqual(included[1]["hops"], 1)

        # expand_links=False returns seeds only.
        no_expand = self.runtime.tools.get_context(
            seed_ids=[synthesis_note["result"]["id"]],
            expand_links=False,
        )
        self.assertTrue(no_expand["ok"])
        self.assertEqual(
            [item["id"] for item in no_expand["result"]["objects_included"]],
            [synthesis_note["result"]["id"]],
        )

    def test_get_context_truncates_oversized_first_object_and_enforces_budget(self) -> None:
        huge = self.runtime.tools.create_note(
            title="Huge Note",
            content="paragraph " * 400,
            relative_path="notes/inbox/huge-note.md",
        )
        second = self.runtime.tools.create_note(
            title="Second Note",
            content="Small neighbor",
            relative_path="notes/inbox/second-note.md",
        )
        self.assertTrue(huge["ok"])
        self.assertTrue(second["ok"])

        ctx = self.runtime.tools.get_context(
            seed_ids=[huge["result"]["id"], second["result"]["id"]],
            max_tokens=200,
            expand_links=False,
        )
        self.assertTrue(ctx["ok"])
        res = ctx["result"]
        self.assertEqual(len(res["objects_included"]), 1)
        self.assertEqual(res["objects_included"][0]["id"], huge["result"]["id"])
        self.assertEqual(res["objects_truncated"], 1)
        self.assertLessEqual(res["tokens_estimated"], 200)
        self.assertTrue(res["assembled"].endswith("...[truncated]"))

    def test_get_context_validation_empty_search_and_fastmcp_checks(self) -> None:
        neither = self.runtime.tools.get_context()
        self.assertFalse(neither["ok"])
        self.assertEqual(neither["error"]["code"], "INVALID_INPUT")

        blank_query = self.runtime.tools.get_context(query="   ")
        self.assertFalse(blank_query["ok"])
        self.assertEqual(blank_query["error"]["code"], "INVALID_INPUT")

        blank_seed = self.runtime.tools.get_context(seed_ids=["   "])
        self.assertFalse(blank_seed["ok"])
        self.assertEqual(blank_seed["error"]["code"], "INVALID_INPUT")

        missing_seed = self.runtime.tools.get_context(seed_ids=["note-does-not-exist"])
        self.assertFalse(missing_seed["ok"])
        self.assertEqual(missing_seed["error"]["code"], "OBJECT_NOT_FOUND")

        no_hits = self.runtime.tools.get_context(query="zzznomatchtokenzzz")
        self.assertTrue(no_hits["ok"])
        self.assertEqual(no_hits["result"]["assembled"], "")
        self.assertEqual(no_hits["result"]["objects_included"], [])
        self.assertEqual(no_hits["result"]["tokens_estimated"], 0)
        self.assertEqual(no_hits["result"]["objects_truncated"], 0)

        server = register_tools(FastMCP("ShardMind"), self.runtime.tools)
        ctx_tool = server._tool_manager._tools["shardmind_get_context"]  # noqa: SLF001
        for payload in (
            {"query": "x", "max_objects": 0},
            {"query": "x", "max_objects": 51},
            {"query": "x", "max_tokens": 199},
            {"query": "x", "max_tokens": 100001},
            {"query": "x", "max_hops": 0},
            {"query": "x", "max_hops": 4},
            {"query": "x", "extra": 1},
        ):
            with self.subTest(payload=payload):
                with self.assertRaises(ToolError):
                    anyio.run(ctx_tool.run, payload)

    def test_get_context_reconciles_external_deletes_edits_and_dup_citekey(self) -> None:
        seed = self.runtime.tools.create_note(
            title="Context Seed",
            content="References [[ghost-1]] [[ghost-2]] [[edited-nbr]] [[dup-nbr]].",
            relative_path="notes/inbox/ctx-seed.md",
        )
        ghost_1 = self.runtime.tools.create_note(
            title="Ghost 1",
            content="gone soon",
            relative_path="notes/inbox/ghost-1.md",
        )
        ghost_2 = self.runtime.tools.create_note(
            title="Ghost 2",
            content="also gone",
            relative_path="notes/inbox/ghost-2.md",
        )
        edited = self.runtime.tools.create_note(
            title="Edited Neighbor",
            content="old body",
            tags=["keep"],
            relative_path="notes/inbox/edited-nbr.md",
        )
        pc1 = self.runtime.tools.create_paper_card(
            title="Dup One",
            citekey="ctx2025dup",
            relative_path="library/papers/dup-one-ctx.md",
        )
        pc2 = self.runtime.tools.create_paper_card(
            title="Dup Neighbor",
            citekey="other2026ctx",
            sections={"summary": "Paper neighbor"},
            relative_path="library/papers/dup-nbr.md",
        )
        for resp in (seed, ghost_1, ghost_2, edited, pc1, pc2):
            self.assertTrue(resp["ok"])

        (self.runtime.settings.vault_path / ghost_1["result"]["path"]).unlink()
        (self.runtime.settings.vault_path / ghost_2["result"]["path"]).unlink()

        edited_path = self.runtime.settings.vault_path / edited["result"]["path"]
        edited_path.write_text(
            edited_path.read_text(encoding="utf-8").replace("old body", "fresh disk body"),
            encoding="utf-8",
        )
        st_ed = edited_path.stat()
        os.utime(edited_path, ns=(st_ed.st_atime_ns, st_ed.st_mtime_ns + 1_000_000_000))

        pc2_path = self.runtime.settings.vault_path / pc2["result"]["path"]
        pc2_path.write_text(
            pc2_path.read_text(encoding="utf-8").replace("other2026ctx", "ctx2025dup"),
            encoding="utf-8",
        )
        st_pc = pc2_path.stat()
        os.utime(pc2_path, ns=(st_pc.st_atime_ns, st_pc.st_mtime_ns + 1_000_000_000))

        with patch.object(
            self.runtime.vault,
            "build_vault_id_map",
            wraps=self.runtime.vault.build_vault_id_map,
        ) as spy:
            ctx = self.runtime.tools.get_context(seed_ids=[seed["result"]["id"]])

        self.assertTrue(ctx["ok"])
        included_ids = {item["id"] for item in ctx["result"]["objects_included"]}
        self.assertEqual(
            included_ids,
            {seed["result"]["id"], edited["result"]["id"], pc2["result"]["id"]},
        )
        self.assertIn("fresh disk body", ctx["result"]["assembled"])
        self.assertNotIn("old body", ctx["result"]["assembled"])
        self.assertLessEqual(spy.call_count, 1)

    def test_create_server_sets_instructions_and_registers_tools(self) -> None:
        server = create_server(self.runtime.tools)
        self.assertEqual(server.instructions, SERVER_INSTRUCTIONS)
        self.assertIn("research memory", server.instructions or "")
        self.assertIn("shardmind_get_links", server.instructions or "")
        self.assertIn("shardmind_get_context", server.instructions or "")
        self.assertEqual(len(server._tool_manager._tools), 15)  # noqa: SLF001

        for name, tool in server._tool_manager._tools.items():  # noqa: SLF001
            schema_text = f"{tool.description}\n{tool.parameters}"
            self.assertNotIn("Milestone 2", schema_text, f"Stale milestone wording in {name}")
            self.assertNotIn("Obsidian", schema_text, f"Obsidian branding leaked in {name}")

        move_desc = server._tool_manager._tools["shardmind_move_object"].parameters["properties"][  # noqa: SLF001
            "relative_path"
        ]["description"]
        self.assertEqual(move_desc.lower().count("vault-relative markdown path"), 1)

        edit_note_mode = server._tool_manager._tools["shardmind_edit_note"].parameters[  # noqa: SLF001
            "properties"
        ]["mode"]["description"]
        self.assertIn("Defaults to refresh.", edit_note_mode)

        edit_paper_mode = server._tool_manager._tools["shardmind_edit_paper_card"].parameters[  # noqa: SLF001
            "properties"
        ]["mode"]["description"]
        self.assertIn("Defaults to fill-empty.", edit_paper_mode)

        create_paper_sections = server._tool_manager._tools[  # noqa: SLF001
            "shardmind_create_paper_card"
        ].parameters["properties"]["sections"]["description"]
        self.assertNotIn("summary=high-level", create_paper_sections)
        self.assertEqual(create_paper_sections.count("main_claims"), 1)

    def test_get_context_drops_removed_incoming_renamed_target_and_refreshes_tags(self) -> None:
        seed = self.runtime.tools.create_note(
            title="Seed Node",
            content="Points to [[renamed-target]] and [[tagged-nbr]].",
            relative_path="notes/inbox/rev-seed.md",
        )
        incoming = self.runtime.tools.create_note(
            title="Incoming Linker",
            content="Links to [[rev-seed]].",
            relative_path="notes/inbox/rev-incoming.md",
        )
        renamed = self.runtime.tools.create_note(
            title="Target To Rename",
            content="Will be renamed on disk.",
            relative_path="notes/inbox/renamed-target.md",
        )
        tagged = self.runtime.tools.create_note(
            title="Tagged Neighbor",
            content="Will gain a fresh tag externally.",
            tags=["old-tag"],
            relative_path="notes/inbox/tagged-nbr.md",
        )
        for resp in (seed, incoming, renamed, tagged):
            self.assertTrue(resp["ok"])

        # Externally remove [[rev-seed]] from incoming neighbor.
        incoming_path = self.runtime.settings.vault_path / incoming["result"]["path"]
        incoming_path.write_text(
            incoming_path.read_text(encoding="utf-8").replace("[[rev-seed]]", "nothing"),
            encoding="utf-8",
        )
        st_in = incoming_path.stat()
        os.utime(incoming_path, ns=(st_in.st_atime_ns, st_in.st_mtime_ns + 1_000_000_000))

        # Externally rename outgoing target to a different stem.
        old_target = self.runtime.settings.vault_path / renamed["result"]["path"]
        new_target = self.runtime.settings.vault_path / "notes/inbox/different-stem.md"
        old_target.replace(new_target)

        # Externally add fresh-tag to tagged neighbor.
        tagged_path = self.runtime.settings.vault_path / tagged["result"]["path"]
        tagged_path.write_text(
            tagged_path.read_text(encoding="utf-8").replace("old-tag", "fresh-tag"),
            encoding="utf-8",
        )
        st_tag = tagged_path.stat()
        os.utime(tagged_path, ns=(st_tag.st_atime_ns, st_tag.st_mtime_ns + 1_000_000_000))

        ctx = self.runtime.tools.get_context(seed_ids=[seed["result"]["id"]])
        self.assertTrue(ctx["ok"])
        ids = {item["id"] for item in ctx["result"]["objects_included"]}
        self.assertEqual(ids, {seed["result"]["id"], tagged["result"]["id"]})

        tag_ctx = self.runtime.tools.get_context(
            seed_ids=[seed["result"]["id"]],
            tags=["fresh-tag"],
        )
        self.assertTrue(tag_ctx["ok"])
        self.assertEqual(
            [item["id"] for item in tag_ctx["result"]["objects_included"]],
            [seed["result"]["id"], tagged["result"]["id"]],
        )

    def test_get_context_drops_conflicting_paper_that_removed_link(self) -> None:
        seed = self.runtime.tools.create_note(
            title="Seed Conflict",
            content="Anchor note",
            relative_path="notes/inbox/seed-conflict.md",
        )
        pc1 = self.runtime.tools.create_paper_card(
            title="Base Paper",
            citekey="base2025conf",
            relative_path="library/papers/base-conf.md",
        )
        pc2 = self.runtime.tools.create_paper_card(
            title="Conflicting Citer",
            citekey="other2026conf",
            sections={"related_links": "Cites [[seed-conflict]]."},
            relative_path="library/papers/citer-conf.md",
        )
        for resp in (seed, pc1, pc2):
            self.assertTrue(resp["ok"])

        disk_pc2 = self.runtime.settings.vault_path / pc2["result"]["path"]
        disk_pc2.write_text(
            disk_pc2.read_text(encoding="utf-8")
            .replace("other2026conf", "base2025conf")
            .replace("Cites [[seed-conflict]].", "No links."),
            encoding="utf-8",
        )
        st = disk_pc2.stat()
        os.utime(disk_pc2, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        ctx = self.runtime.tools.get_context(seed_ids=[seed["result"]["id"]])
        self.assertTrue(ctx["ok"])
        self.assertEqual(
            [item["id"] for item in ctx["result"]["objects_included"]],
            [seed["result"]["id"]],
        )

    def test_get_context_skips_oversized_second_candidate_to_pack_smaller_match(self) -> None:
        concise_paper = self.runtime.tools.create_paper_card(
            title="Concise Paper",
            sections={"summary": "Short summary."},
            relative_path="library/papers/concise-paper.md",
        )
        giant_note = self.runtime.tools.create_note(
            title="Giant Note",
            content="verbose " * 300,
            relative_path="notes/inbox/giant-note.md",
        )
        small_seed = self.runtime.tools.create_note(
            title="Small Seed",
            content="Links [[giant-note]] and [[concise-paper]].",
            relative_path="notes/inbox/small-seed.md",
        )
        for resp in (concise_paper, giant_note, small_seed):
            self.assertTrue(resp["ok"])

        ctx = self.runtime.tools.get_context(
            seed_ids=[small_seed["result"]["id"]],
            max_tokens=300,
        )
        self.assertTrue(ctx["ok"])
        res = ctx["result"]
        ids = [item["id"] for item in res["objects_included"]]
        self.assertIn(small_seed["result"]["id"], ids)
        self.assertIn(concise_paper["result"]["id"], ids)
        self.assertNotIn(giant_note["result"]["id"], ids)
        self.assertEqual(res["objects_truncated"], 1)
        self.assertLessEqual(res["tokens_estimated"], 300)

    def test_get_context_filters_stale_links_on_conflicting_explicit_seed_and_caps_seed_ids(
        self,
    ) -> None:
        too_many = self.runtime.tools.get_context(seed_ids=[f"note-{i}" for i in range(51)])
        self.assertFalse(too_many["ok"])
        self.assertEqual(too_many["error"]["code"], "INVALID_INPUT")

        neighbor = self.runtime.tools.create_note(
            title="Removed Neighbor",
            content="Should not appear after conflicting seed drops link.",
            relative_path="notes/inbox/removed-from-seed.md",
        )
        base = self.runtime.tools.create_paper_card(
            title="Base Seed Dup",
            citekey="seed2025dup",
            relative_path="library/papers/base-seed-dup.md",
        )
        seed_card = self.runtime.tools.create_paper_card(
            title="Conflicting Explicit Seed",
            citekey="exp2026dup",
            sections={"related_links": "Links [[removed-from-seed]]."},
            relative_path="library/papers/conflicting-explicit-seed.md",
        )
        for resp in (neighbor, base, seed_card):
            self.assertTrue(resp["ok"])

        disk_seed = self.runtime.settings.vault_path / seed_card["result"]["path"]
        disk_seed.write_text(
            disk_seed.read_text(encoding="utf-8")
            .replace("exp2026dup", "seed2025dup")
            .replace("Links [[removed-from-seed]].", "No links anymore."),
            encoding="utf-8",
        )
        st = disk_seed.stat()
        os.utime(disk_seed, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        ctx = self.runtime.tools.get_context(seed_ids=[seed_card["result"]["id"]])
        self.assertTrue(ctx["ok"])
        self.assertEqual(
            [item["id"] for item in ctx["result"]["objects_included"]],
            [seed_card["result"]["id"]],
        )

    def test_append_to_note_rejects_unsupported_section_without_milestone_jargon(self) -> None:
        created = self.runtime.tools.create_note(title="Append Target", content="Body")
        self.assertTrue(created["ok"])
        response = self.runtime.tools.append_to_note(
            id=created["result"]["id"],
            content="More text",
            section="Summary",
        )
        self.assertFalse(response["ok"])
        self.assertEqual(response["error"]["code"], "INVALID_INPUT")
        self.assertNotIn("Milestone", response["error"]["message"])

    def test_get_context_skips_candidate_on_read_verified_path_symlink_race(self) -> None:
        from shardmind.errors import InvalidInputError

        seed = self.runtime.tools.create_note(
            title="Seed Note",
            content="References [[raced-target]].",
            relative_path="notes/inbox/seed-race.md",
        )
        raced = self.runtime.tools.create_note(
            title="Raced Target",
            content="Target body.",
            relative_path="notes/inbox/raced-target.md",
        )
        self.assertTrue(seed["ok"])
        self.assertTrue(raced["ok"])

        real_read = self.runtime.vault.read_object

        def selective_read(obj_id: str) -> object:
            if obj_id == raced["result"]["id"]:
                raise InvalidInputError("symlink escape")
            return real_read(obj_id)

        with (
            patch.object(
                self.runtime.vault,
                "read_verified_path",
                side_effect=InvalidInputError("symlink escape"),
            ),
            patch.object(
                self.runtime.vault,
                "read_object",
                side_effect=selective_read,
            ),
        ):
            ctx = self.runtime.tools.get_context(seed_ids=[seed["result"]["id"]])

        self.assertTrue(ctx["ok"])
        self.assertEqual(
            [item["id"] for item in ctx["result"]["objects_included"]],
            [seed["result"]["id"]],
        )

    def test_run_server_syncs_and_backfills_embeddings_on_startup(self) -> None:
        from collections.abc import Sequence

        from shardmind.embeddings import HashEmbeddingProvider
        from shardmind.index.vectors import has_embeddings_for_model
        from shardmind.mcp.main import run_server
        from shardmind.models import Note, NoteProvenance, NoteSections
        from shardmind.vault.markdown import render_note

        class _TrackingProvider:
            def __init__(self, *, model_id: str = "startup-v1") -> None:
                self._inner = HashEmbeddingProvider(dimensions=64, model_id=model_id)
                self.doc_batches: list[list[str]] = []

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
                return self._inner.embed_documents(batch)

            def embed_query(self, text: str) -> list[float]:
                return self._inner.embed_query(text)

            def close(self) -> None:
                self._inner.close()

        # Seed one indexed note without embeddings, plus one unindexed note on disk.
        indexed_note, _ = self.runtime.vault.create_note(
            title="Indexed Unembedded",
            content="Needs backfill on MCP startup.",
        )
        disk_note = Note(
            id="note-cccccccccccccccccccccccccccccccc",
            title="Manual Disk Note",
            tags=[],
            provenance=NoteProvenance(created_from="manual"),
            created_at="2026-03-20T12:00:00Z",
            updated_at="2026-03-20T12:00:00Z",
            sections=NoteSections(content="Added on disk before server launch."),
        )
        (self.runtime.settings.vault_path / "notes/inbox/disk-startup.md").write_text(
            render_note(disk_note),
            encoding="utf-8",
        )

        provider1 = _TrackingProvider(model_id="startup-v1")
        with patch("shardmind.bootstrap.create_embedding_provider", return_value=provider1):
            rt1 = build_runtime()
        assert rt1.index.connection is not None
        self.assertFalse(has_embeddings_for_model(rt1.index.connection, "startup-v1"))

        observed: dict[str, bool] = {}

        def fake_run(_server_self: object) -> None:
            assert rt1.index.connection is not None
            observed["disk_indexed"] = rt1.index.get_path(disk_note.id) is not None
            observed["existing_indexed"] = rt1.index.get_path(indexed_note.id) is not None
            observed["has_vectors"] = has_embeddings_for_model(rt1.index.connection, "startup-v1")
            observed["embedded_both"] = sum(len(b) for b in provider1.doc_batches) == 2

        with patch("mcp.server.fastmcp.FastMCP.run", new=fake_run):
            rc1 = run_server(rt1.tools)

        self.assertEqual(rc1, 0)
        self.assertEqual(
            observed,
            {
                "disk_indexed": True,
                "existing_indexed": True,
                "has_vectors": True,
                "embedded_both": True,
            },
        )
        self.assertIsNone(rt1.index.connection)

        # Second startup with the same model_id must NOT call embed_documents at all.
        provider2 = _TrackingProvider(model_id="startup-v1")
        with patch("shardmind.bootstrap.create_embedding_provider", return_value=provider2):
            rt2 = build_runtime()
        with patch("mcp.server.fastmcp.FastMCP.run", return_value=None):
            rc2 = run_server(rt2.tools)

        self.assertEqual(rc2, 0)
        self.assertEqual(provider2.doc_batches, [])
        self.assertIsNone(rt2.index.connection)

    def test_run_server_continues_when_embedding_backend_is_offline(self) -> None:
        from collections.abc import Sequence

        from shardmind.embeddings import EmbeddingError
        from shardmind.mcp.main import run_server

        class _FailingProvider:
            @property
            def backend_name(self) -> str:
                return "failing"

            @property
            def model_id(self) -> str:
                return "fail-v1"

            @property
            def dimensions(self) -> int | None:
                return 64

            def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
                _ = texts
                raise EmbeddingError("backend offline")

            def embed_query(self, text: str) -> list[float]:
                _ = text
                raise EmbeddingError("backend offline")

            def close(self) -> None:
                return None

        self.runtime.vault.create_note(title="Offline Startup", content="Still runs.")
        with patch(
            "shardmind.bootstrap.create_embedding_provider",
            return_value=_FailingProvider(),
        ):
            rt = build_runtime()
        ran = False

        def fake_run(_server_self: object) -> None:
            nonlocal ran
            ran = True

        with patch("mcp.server.fastmcp.FastMCP.run", new=fake_run):
            rc = run_server(rt.tools)

        self.assertEqual(rc, 0)
        self.assertTrue(ran)
        self.assertIsNone(rt.index.connection)

    def test_run_server_closes_index_when_create_server_fails(self) -> None:
        from shardmind.mcp.main import run_server

        with (
            patch("shardmind.mcp.main.create_server", side_effect=RuntimeError("boom")),
            self.assertRaisesRegex(RuntimeError, "boom"),
        ):
            run_server(self.runtime.tools)
        self.assertIsNone(self.runtime.index.connection)

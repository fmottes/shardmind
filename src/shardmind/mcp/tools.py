"""Tool implementations with MCP-style response envelopes."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator

from shardmind.errors import InternalError, InvalidInputError, ShardMindError
from shardmind.index.service import IndexService, SearchMode
from shardmind.mcp.live import LiveReconciler, PaperStatus, ScanCacheHolder
from shardmind.mcp.registry import invoke_registered_tool, tool_spec
from shardmind.models import (
    path_reference_fields,
    titled_fields,
)
from shardmind.vault.service import VaultService
from shardmind.vault.writes import collect_warnings, revision

Revision = Annotated[
    str | None,
    Field(description="Revision from get_object. Required for external Markdown."),
]

WIKILINK_GUIDANCE = (
    "When another vault file is relevant or mentioned, reference it inline with a Markdown "
    "[[wikilink]] using the file stem returned by retrieval, for example "
    "[[memory-architecture-idea--1a2b3c4d]]. Do not use frontmatter title as the link target."
)
OBJECT_ID_GUIDANCE = (
    "Object id returned by create, list, search, or get tools. Use note-... for notes and "
    "paper-... for paper cards and external-... for external Markdown."
)
OBJECT_PATH_RULES = (
    "Notes may live under notes/, archive/, or library/ except library/papers/. "
    "Paper cards must stay under library/papers/. Paths under assets/ and system/ are rejected."
)
OBJECT_PATH_GUIDANCE = f"Vault-relative Markdown path. {OBJECT_PATH_RULES}"
NOTE_CONTENT_GUIDANCE = (
    "Main note body for the # Content section. Use complete prose or bullets that should live "
    "in the note. "
    f"{WIKILINK_GUIDANCE}"
)
TAG_CREATION_GUIDANCE = (
    "Prefer existing tags and existing casing when known instead of inventing near-duplicate "
    "spellings. If you need to inspect the current tag vocabulary first, call shardmind_list_tags."
)
PAPER_CARD_SECTION_PATCH_GUIDANCE = (
    "Section patch object keyed by any of: summary, main_claims, why_relevant, limitations, "
    "notes, related_links. Intended use: summary=high-level takeaway in 2-4 sentences, "
    "main_claims=distinct core claims or findings, why_relevant=why this matters to your work, "
    "limitations=known caveats or missing evidence, notes=raw source snippets only, "
    "related_links=wikilinks or URLs. Use these structured sections for synthesized content "
    "instead of dumping everything into notes."
)
PAPER_CARD_CREATE_SECTIONS_GUIDANCE = (
    "Optional initial section object matching shardmind_edit_paper_card keys (summary, "
    "main_claims, why_relevant, limitations, notes, related_links). Prefer putting "
    "synthesized content here during creation so the card is usable in one tool call. "
    "Use sections.notes for raw source capture only (abstract text, direct excerpts, "
    "bibliographic scraps). Do not put a synthesized paper summary or claim list in "
    "sections.notes. Do not include duplicate headings such as # Summary."
)
PAPER_CARD_METADATA_PATCH_GUIDANCE = (
    "Metadata patch object using: title (str), authors (list[str]), year (int or null), "
    "source (str), url (str), citekey (str), tags (list[str]), status (str). If citekey is "
    "provided, use lowercase authorYearTitleword format such as mottes2026gradient."
)
NOTE_SECTION_PATCH_GUIDANCE = (
    "Section patch object for notes. Supported key: content. Use this to replace or seed the "
    "main # Content section. For external Markdown, content replaces the entire body after YAML."
)
NOTE_METADATA_PATCH_GUIDANCE = (
    "Metadata patch object for notes. Supported keys: title (str), tags (list[str])."
)
EDIT_MODE_GUIDANCE = (
    "Patch mode. fill-empty only writes into empty fields and preserves existing non-empty "
    "values. refresh replaces existing values."
)
LOGGER = logging.getLogger(__name__)


def _reject_bool_int(value: Any) -> Any:
    if isinstance(value, bool):
        raise ValueError("Expected an integer, not a boolean.")
    return value


StrictInt = Annotated[int, BeforeValidator(_reject_bool_int)]


class PaperCardSectionsPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    summary: str = Field(
        default="",
        description="High-level takeaway in 2-4 sentences.",
    )
    main_claims: str = Field(
        default="",
        description="Distinct core claims or findings.",
    )
    why_relevant: str = Field(
        default="",
        description="Why this paper matters to your work.",
    )
    limitations: str = Field(
        default="",
        description="Known caveats or missing evidence.",
    )
    notes: str = Field(
        default="",
        description="Raw source capture only (abstract text, excerpts, bibliographic scraps).",
    )
    related_links: str = Field(
        default="",
        description="Markdown [[wikilinks]] using file stems (not titles) or related URLs.",
    )


class PaperCardMetadataPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: str = Field(
        default="",
        description="Canonical published paper title.",
    )
    authors: list[str] = Field(
        default_factory=list,
        description="Ordered author list preserving publication order.",
    )
    year: int | None = Field(
        default=None,
        description="Publication year as a four-digit integer, or null to clear.",
    )
    source: str = Field(
        default="",
        description="Source label such as arxiv, doi, conference, or journal.",
    )
    url: str = Field(
        default="",
        description="Canonical URL (publisher, DOI resolver, or stable preprint URL).",
    )
    citekey: str = Field(
        default="",
        description="Lowercase authorYearTitleword citekey such as mottes2026gradient.",
    )
    tags: list[str] = Field(
        default_factory=list,
        description="Replacement tag list. Cannot be combined with add_tags or remove_tags.",
    )
    status: PaperStatus = Field(
        default="unread",
        description="Reading status: unread, queued, reading, reviewed, or archived.",
    )

    @field_validator("year", mode="before")
    @classmethod
    def _reject_bool_year(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("year must be an integer or null, not a boolean.")
        return value


class NoteSectionsPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    content: str = Field(
        default="",
        description=(
            "Body after YAML for external Markdown or # Content for managed notes. "
            "Use [[file-stem]] wikilinks for "
            "internal links."
        ),
    )


class NoteMetadataPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: str = Field(
        default="",
        description="Note title.",
    )
    tags: list[str] = Field(
        default_factory=list,
        description="Replacement tag list. Cannot be combined with add_tags or remove_tags.",
    )


class KnowledgeTools:
    def __init__(self, vault: VaultService, index: IndexService):
        self.vault = vault
        self.index = index
        self.live = LiveReconciler(vault=vault, index=index)

    @tool_spec("shardmind_create_note", "shardmind.create_note", open_world=False)
    def create_note(
        self,
        content: Annotated[str, Field(description=NOTE_CONTENT_GUIDANCE)],
        title: Annotated[
            str | None,
            Field(
                description=(
                    "Optional note title. If omitted, the server derives one from the first "
                    "non-empty content line."
                )
            ),
        ] = None,
        destination: Annotated[
            Literal["inbox", "scratch", "daily"] | None,
            Field(
                description=(
                    "Optional note folder under notes/ (defaults to inbox when relative_path "
                    "is omitted; cannot be combined with relative_path). Use inbox for captured "
                    "ideas, scratch for temporary work, and daily for day-specific notes."
                )
            ),
        ] = None,
        relative_path: Annotated[
            str | None,
            Field(
                description=(
                    "Optional vault-relative Markdown path for the new note, such as "
                    "notes/projects/ideas/memory.md, library/references/topic.md, or "
                    "archive/2026/retrospective.md. Must not be used together with destination. "
                    "Notes may live under notes/, archive/, or library/ except library/papers/. "
                    "Paths under assets/ and system/ are rejected."
                )
            ),
        ] = None,
        tags: Annotated[
            list[str] | None,
            Field(
                description=(
                    f"Optional note tags for filtering and retrieval. {TAG_CREATION_GUIDANCE}"
                )
            ),
        ] = None,
    ) -> dict[str, object]:
        """Create a deterministic note from freeform text."""

        def run() -> dict[str, object]:
            self._require_non_empty_string(content, "content")
            note, path = self.vault.create_note(
                title=title,
                content=content,
                destination=destination,
                relative_path=relative_path,
                tags=tags,
            )
            return {
                "ok": True,
                "result": {
                    "id": note.id,
                    "type": note.type,
                    "path": path,
                    "note_title": note.title,
                    "created_at": note.created_at,
                    **path_reference_fields(path, note.id),
                },
            }

        return self._execute_tool("shardmind.create_note", run)

    @tool_spec(
        "shardmind_create_paper_card",
        "shardmind.create_paper_card",
        open_world=False,
    )
    def create_paper_card(
        self,
        title: Annotated[
            str | None,
            Field(
                description=(
                    "Optional human-readable paper title. Prefer the canonical published title "
                    "when available."
                )
            ),
        ] = None,
        authors: Annotated[
            list[str] | None,
            Field(
                description=(
                    "Optional ordered author list from first author to last author, preserving "
                    "publication order."
                )
            ),
        ] = None,
        year: Annotated[
            StrictInt | None,
            Field(description="Optional publication year as a four-digit integer."),
        ] = None,
        source: Annotated[
            str | None,
            Field(description="Optional source label such as arxiv, doi, conference, or journal."),
        ] = None,
        url: Annotated[
            str | None,
            Field(
                description=(
                    "Optional canonical URL (publisher, DOI resolver, or stable preprint URL)."
                )
            ),
        ] = None,
        citekey: Annotated[
            str | None,
            Field(
                description=(
                    "Optional Better BibTeX-style citekey in lowercase authorYearTitleword "
                    "format, for example mottes2026gradient."
                )
            ),
        ] = None,
        sections: Annotated[
            PaperCardSectionsPatch | None,
            Field(description=PAPER_CARD_CREATE_SECTIONS_GUIDANCE),
        ] = None,
        tags: Annotated[
            list[str] | None,
            Field(
                description=(
                    "Optional paper tags for thematic grouping, e.g. memory, planning, or "
                    f"evaluation. {TAG_CREATION_GUIDANCE}"
                )
            ),
        ] = None,
        status: Annotated[
            PaperStatus | None,
            Field(
                description=(
                    "Optional reading status such as unread, queued, reading, reviewed, "
                    "or archived."
                )
            ),
        ] = None,
        relative_path: Annotated[
            str | None,
            Field(
                description=(
                    "Optional vault-relative Markdown path for the new paper card, such as "
                    "library/papers/ml/transformers/attention-card.md. Must stay under "
                    "library/papers/ and end in .md."
                )
            ),
        ] = None,
    ) -> dict[str, object]:
        """Create a paper card with metadata and/or canonical sections in one call.

        Requires at least one of title, url, or sections; rejects duplicates by title, url,
        or citekey.
        """

        def run() -> dict[str, object]:
            next_sections = self._optional_dict(sections, "sections")
            if not any((title, url, next_sections)):
                raise InvalidInputError("At least one of title, url, or sections must be provided.")
            paper_card, path = self.vault.create_paper_card(
                title=title,
                authors=authors,
                year=year,
                source=source,
                url=url,
                citekey=citekey,
                sections=next_sections,
                tags=tags,
                status=status,
                relative_path=relative_path,
            )
            return {
                "ok": True,
                "result": {
                    "id": paper_card.id,
                    "type": paper_card.type,
                    "path": path,
                    "paper_title": paper_card.title,
                    "created_at": paper_card.created_at,
                    "duplicate_of": None,
                    **path_reference_fields(path, paper_card.id),
                },
            }

        return self._execute_tool("shardmind.create_paper_card", run)

    @tool_spec("shardmind_append_to_note", "shardmind.append_to_note", open_world=False)
    def append_to_note(
        self,
        id: Annotated[str, Field(description=OBJECT_ID_GUIDANCE)],  # noqa: A002
        content: Annotated[
            str,
            Field(
                description=(
                    "Text to append to a managed note or external Markdown without replacing "
                    "current text. "
                    f"{WIKILINK_GUIDANCE}"
                )
            ),
        ],
        section: Annotated[
            str | None,
            Field(
                description="Optional section selector (currently supports only Content/content)."
            ),
        ] = None,
        expected_revision: Revision = None,
    ) -> dict[str, object]:
        """Append to # Content on a managed note or the end of an external Markdown file."""

        def run() -> dict[str, object]:
            self._require_non_empty_string(id, "id")
            self._require_non_empty_string(content, "content")
            note, path = self.vault.append_to_note(
                note_id_value=id,
                content=content,
                section=section,
                expected_revision=expected_revision,
            )
            return {
                "ok": True,
                "result": {
                    "id": note.id,
                    "type": note.type,
                    "path": path,
                    "updated_at": note.updated_at,
                    **titled_fields(note.type, note.title),
                    **path_reference_fields(path, note.id),
                },
            }

        return self._execute_tool("shardmind.append_to_note", run)

    @tool_spec("shardmind_edit_note", "shardmind.edit_note", open_world=False)
    def edit_note(
        self,
        id: Annotated[str, Field(description=OBJECT_ID_GUIDANCE)],  # noqa: A002
        sections: Annotated[
            NoteSectionsPatch | None,
            Field(description=NOTE_SECTION_PATCH_GUIDANCE),
        ] = None,
        metadata: Annotated[
            NoteMetadataPatch | None,
            Field(description=NOTE_METADATA_PATCH_GUIDANCE),
        ] = None,
        add_tags: Annotated[
            list[str] | None,
            Field(
                description=(
                    "Optional tags to add incrementally without replacing existing tags. "
                    f"Cannot be combined with metadata.tags. {TAG_CREATION_GUIDANCE}"
                )
            ),
        ] = None,
        remove_tags: Annotated[
            list[str] | None,
            Field(
                description=(
                    "Optional tags to remove incrementally without replacing remaining tags. "
                    "Cannot be combined with metadata.tags."
                )
            ),
        ] = None,
        mode: Annotated[
            Literal["fill-empty", "refresh"] | None,
            Field(description=f"{EDIT_MODE_GUIDANCE} Defaults to refresh."),
        ] = None,
        expected_revision: Revision = None,
    ) -> dict[str, object]:
        """Edit supported sections, metadata, and tags on an existing note."""

        def run() -> dict[str, object]:
            self._require_non_empty_string(id, "id")
            next_mode = mode or "refresh"
            next_sections = self._optional_dict(sections, "sections")
            next_metadata = self._optional_dict(metadata, "metadata")
            if not next_sections and not next_metadata and not add_tags and not remove_tags:
                raise InvalidInputError(
                    "At least one of sections, metadata, add_tags, or remove_tags must be provided."
                )
            note, path, changed, updated_fields, skipped_fields = (
                self.vault.update_note_with_report(
                    id,
                    sections=next_sections,
                    metadata=next_metadata,
                    add_tags=add_tags,
                    remove_tags=remove_tags,
                    mode=next_mode,
                    expected_revision=expected_revision,
                )
            )
            return {
                "ok": True,
                "result": {
                    "id": note.id,
                    "type": note.type,
                    "path": path,
                    "updated_at": note.updated_at,
                    "mode": next_mode,
                    "changed": changed,
                    "updated_fields": updated_fields,
                    "skipped_fields": skipped_fields,
                    **titled_fields(note.type, note.title),
                    **path_reference_fields(path, note.id),
                },
            }

        return self._execute_tool("shardmind.edit_note", run)

    @tool_spec("shardmind_edit_paper_card", "shardmind.edit_paper_card", open_world=False)
    def edit_paper_card(
        self,
        id: Annotated[str, Field(description=OBJECT_ID_GUIDANCE)],  # noqa: A002
        sections: Annotated[
            PaperCardSectionsPatch | None,
            Field(description=PAPER_CARD_SECTION_PATCH_GUIDANCE),
        ] = None,
        metadata: Annotated[
            PaperCardMetadataPatch | None,
            Field(description=PAPER_CARD_METADATA_PATCH_GUIDANCE),
        ] = None,
        add_tags: Annotated[
            list[str] | None,
            Field(
                description=(
                    "Optional tags to add incrementally without replacing existing tags. "
                    f"Cannot be combined with metadata.tags. {TAG_CREATION_GUIDANCE}"
                )
            ),
        ] = None,
        remove_tags: Annotated[
            list[str] | None,
            Field(
                description=(
                    "Optional tags to remove incrementally without replacing remaining tags. "
                    "Cannot be combined with metadata.tags."
                )
            ),
        ] = None,
        mode: Annotated[
            Literal["fill-empty", "refresh"] | None,
            Field(description=f"{EDIT_MODE_GUIDANCE} Defaults to fill-empty."),
        ] = None,
        expected_revision: Revision = None,
    ) -> dict[str, object]:
        """Edit canonical sections, metadata, and tags on an existing paper card."""

        def run() -> dict[str, object]:
            self._require_non_empty_string(id, "id")
            next_mode = mode or "fill-empty"
            next_sections = self._optional_dict(sections, "sections")
            next_metadata = self._optional_dict(metadata, "metadata")
            if not next_sections and not next_metadata and not add_tags and not remove_tags:
                raise InvalidInputError(
                    "At least one of sections, metadata, add_tags, or remove_tags must be provided."
                )
            paper_card, path, changed, updated_fields, skipped_fields = (
                self.vault.update_paper_card_with_report(
                    id,
                    sections=next_sections,
                    metadata=next_metadata,
                    add_tags=add_tags,
                    remove_tags=remove_tags,
                    mode=next_mode,
                    expected_revision=expected_revision,
                )
            )
            return {
                "ok": True,
                "result": {
                    "id": paper_card.id,
                    "type": paper_card.type,
                    "path": path,
                    "updated_at": paper_card.updated_at,
                    "mode": next_mode,
                    "changed": changed,
                    "updated_fields": updated_fields,
                    "skipped_fields": skipped_fields,
                    **titled_fields(paper_card.type, paper_card.title),
                    **path_reference_fields(path, paper_card.id),
                },
            }

        return self._execute_tool("shardmind.edit_paper_card", run)

    @tool_spec(
        "shardmind_get_object",
        "shardmind.get_object",
        read_only=True,
        open_world=False,
    )
    def get_object(
        self,
        id: Annotated[str | None, Field(description=OBJECT_ID_GUIDANCE)] = None,  # noqa: A002
        relative_path: Annotated[
            str | None,
            Field(description=OBJECT_PATH_GUIDANCE),
        ] = None,
    ) -> dict[str, object]:
        """Fetch a single note or paper card by id or vault-relative path (provide exactly one)."""

        def run() -> dict[str, object]:
            if (id is None) == (relative_path is None):
                raise InvalidInputError("Provide exactly one of 'id' or 'relative_path'.")
            if id is not None:
                self._require_non_empty_string(id, "id")
                record, path = self.vault.read_object(id)
            else:
                assert relative_path is not None
                self._require_non_empty_string(relative_path, "relative_path")
                record, path = self.vault.read_object_by_path(relative_path)
            result = record.to_document(path)
            result["revision"] = revision(self.vault.source_text(record, path))
            return {"ok": True, "result": result}

        return self._execute_tool("shardmind.get_object", run)

    @tool_spec(
        "shardmind_get_links",
        "shardmind.get_links",
        read_only=True,
        open_world=False,
    )
    def get_links(
        self,
        id: Annotated[str, Field(description=OBJECT_ID_GUIDANCE)],  # noqa: A002
        direction: Annotated[
            Literal["both", "outgoing", "incoming"],
            Field(
                description=(
                    "Link traversal direction: 'outgoing' for objects referenced by this object, "
                    "'incoming' for backlinks and citations pointing to this object, or 'both'."
                )
            ),
        ] = "both",
        object_types: Annotated[
            list[Literal["note", "paper-card"]] | None,
            Field(
                description=(
                    "Optional object-type filter for resolved linked neighbors, for example "
                    "['paper-card'] to list cited papers or ['note'] to list citing notes. "
                    "Does not filter unresolved outgoing targets."
                )
            ),
        ] = None,
        limit: Annotated[
            StrictInt,
            Field(
                ge=1,
                le=200,
                description="Maximum number of resolved links to return per direction.",
            ),
        ] = 100,
    ) -> dict[str, object]:
        """Traverse outgoing wikilinks, incoming backlinks/citations, and unresolved targets."""

        def run() -> dict[str, object]:
            self._require_non_empty_string(id, "id")
            record, path = self.vault.read_object(id)
            scan_cache_holder: ScanCacheHolder = [None]
            if direction in {"outgoing", "both"}:
                outgoing, unresolved = self.live.get_live_outgoing_links(
                    record.id,
                    object_types=object_types,
                    limit=limit,
                    scan_cache_holder=scan_cache_holder,
                )
            else:
                outgoing, unresolved = [], []
            if direction in {"incoming", "both"}:
                incoming = self.live.get_live_incoming_links(
                    record.id,
                    object_types=object_types,
                    limit=limit,
                    scan_cache_holder=scan_cache_holder,
                )
            else:
                incoming = []
            return {
                "ok": True,
                "result": {
                    "id": record.id,
                    "type": record.type,
                    "path": path,
                    **titled_fields(record.type, record.title),
                    **path_reference_fields(path, record.id),
                    "direction": direction,
                    "outgoing": outgoing,
                    "incoming": incoming,
                    "unresolved": unresolved,
                },
            }

        return self._execute_tool("shardmind.get_links", run)

    @tool_spec(
        "shardmind_get_context",
        "shardmind.get_context",
        read_only=True,
        open_world=False,
    )
    def get_context(
        self,
        query: Annotated[
            str | None,
            Field(
                description=(
                    "Optional search query used to collect seed objects "
                    "(hybrid semantic + lexical when embeddings are enabled)."
                )
            ),
        ] = None,
        seed_ids: Annotated[
            list[str] | None,
            Field(
                description=(
                    "Optional explicit object IDs (up to 50) included unconditionally as seeds "
                    "and ranked first before expanded neighbors."
                )
            ),
        ] = None,
        max_objects: Annotated[
            StrictInt,
            Field(
                ge=1,
                le=50,
                description="Maximum number of objects to include in the assembled context.",
            ),
        ] = 10,
        max_tokens: Annotated[
            StrictInt,
            Field(
                ge=200,
                le=100000,
                description="Approximate maximum token budget (~4 chars/token) for assembled text.",
            ),
        ] = 8000,
        expand_links: Annotated[
            bool,
            Field(
                description=(
                    "If true, expand the seed neighborhood via the wikilink graph and rank "
                    "candidates with Personalized PageRank."
                )
            ),
        ] = True,
        max_hops: Annotated[
            StrictInt,
            Field(
                ge=1,
                le=3,
                description=(
                    "Maximum graph hop distance for link expansion when expand_links is true."
                ),
            ),
        ] = 2,
        object_types: Annotated[
            list[Literal["note", "paper-card"]] | None,
            Field(
                description=(
                    "Optional object-type filter for search seeds and expanded neighbors. "
                    "Explicit seed_ids are always kept."
                )
            ),
        ] = None,
        path_scope: Annotated[
            str | None,
            Field(
                description=(
                    "Optional path prefix filter for search seeds and expanded neighbors. "
                    "Explicit seed_ids are always kept."
                )
            ),
        ] = None,
        tags: Annotated[
            list[str] | None,
            Field(
                description=(
                    "Optional tag filter (all tags required, case-insensitive) for search seeds "
                    "and expanded neighbors. Explicit seed_ids are always kept."
                )
            ),
        ] = None,
        search_mode: Annotated[
            SearchMode | None,
            Field(
                description=(
                    "Optional retrieval mode for query seeding: 'hybrid' (default, fuses "
                    "semantic + BM25 and degrades to lexical when embeddings are disabled), "
                    "'lexical' (FTS5/BM25 only), or 'semantic' (embeddings only; errors if "
                    "unavailable)."
                )
            ),
        ] = None,
    ) -> dict[str, object]:
        """Assemble token-budgeted full context ranked by Personalized PageRank.

        Prefer over search + multiple get_object calls. Requires query, seed_ids, or both.
        """

        def run() -> dict[str, object]:
            if query is not None:
                self._require_non_empty_string(query, "query")
            if seed_ids is not None and len(seed_ids) > 50:
                raise InvalidInputError("seed_ids must contain at most 50 object ids.")
            explicit_seed_ids: list[str] = []
            seen_explicit: set[str] = set()
            for raw_id in seed_ids or []:
                self._require_non_empty_string(raw_id, "seed_ids")
                clean_id = raw_id.strip()
                if clean_id not in seen_explicit:
                    seen_explicit.add(clean_id)
                    explicit_seed_ids.append(clean_id)
            if query is None and not explicit_seed_ids:
                raise InvalidInputError("Provide at least one of 'query' or 'seed_ids'.")

            result = self.live.assemble_live_context(
                query=query,
                explicit_seed_ids=explicit_seed_ids,
                max_objects=max_objects,
                max_tokens=max_tokens,
                expand_links=expand_links,
                max_hops=max_hops,
                object_types=object_types,
                path_scope=path_scope,
                tags=tags,
                search_mode=search_mode,
            )
            return {"ok": True, "result": result}

        return self._execute_tool("shardmind.get_context", run)

    @tool_spec("shardmind_move_object", "shardmind.move_object", open_world=False)
    def move_object(
        self,
        id: Annotated[str, Field(description=OBJECT_ID_GUIDANCE)],  # noqa: A002
        relative_path: Annotated[
            str,
            Field(
                description=(
                    f"New vault-relative Markdown path for the existing object. {OBJECT_PATH_RULES}"
                )
            ),
        ],
        expected_revision: Revision = None,
    ) -> dict[str, object]:
        """Move an existing object to a new allowed path without changing its id.

        Renaming the file stem can break incoming [[old-stem]] wikilinks.
        """

        def run() -> dict[str, object]:
            self._require_non_empty_string(id, "id")
            self._require_non_empty_string(relative_path, "relative_path")
            record, path = self.vault.move_object(
                id, relative_path, expected_revision=expected_revision
            )
            return {
                "ok": True,
                "result": {
                    "id": record.id,
                    "type": record.type,
                    "path": path,
                    **titled_fields(record.type, record.title),
                    **path_reference_fields(path, record.id),
                },
            }

        return self._execute_tool("shardmind.move_object", run)

    @tool_spec(
        "shardmind_delete_object",
        "shardmind.delete_object",
        destructive=True,
        open_world=False,
    )
    def delete_object(
        self,
        id: Annotated[str, Field(description=OBJECT_ID_GUIDANCE)],  # noqa: A002
        expected_revision: Revision = None,
    ) -> dict[str, object]:
        """Delete an existing object by id and remove it from the derived index."""

        def run() -> dict[str, object]:
            self._require_non_empty_string(id, "id")
            record, path = self.vault.delete_object(id, expected_revision=expected_revision)
            return {
                "ok": True,
                "result": {
                    "id": record.id,
                    "type": record.type,
                    "path": path,
                    "deleted": True,
                    **titled_fields(record.type, record.title),
                    **path_reference_fields(path, record.id),
                },
            }

        return self._execute_tool("shardmind.delete_object", run)

    @tool_spec(
        "shardmind_reindex_all",
        "shardmind.reindex_all",
        idempotent=True,
        open_world=False,
    )
    def reindex_all(self) -> dict[str, object]:
        """Rebuild the derived SQLite index from scratch.

        Use only for full repair when sync_index is insufficient.
        """

        def run() -> dict[str, object]:
            count, skipped_paths, duplicate_paths = self.vault.rebuild_index()
            embed_report = self.index.backfill_embeddings()
            all_skipped = [*skipped_paths, *duplicate_paths]
            return {
                "ok": True,
                "result": {
                    "indexed_count": count,
                    "skipped_paths": all_skipped,
                    "skipped_count": len(all_skipped),
                    **embed_report.to_dict(),
                },
            }

        return self._execute_tool("shardmind.reindex_all", run)

    @tool_spec(
        "shardmind_sync_index",
        "shardmind.sync_index",
        idempotent=True,
        open_world=False,
    )
    def sync_index(self) -> dict[str, object]:
        """Incrementally sync the SQLite index with added, modified, or deleted vault files.

        Preferred routine refresh after external edits.
        """

        def run() -> dict[str, object]:
            return {"ok": True, "result": self.vault.sync_index()}

        return self._execute_tool("shardmind.sync_index", run)

    @tool_spec(
        "shardmind_list_objects",
        "shardmind.list_objects",
        read_only=True,
        open_world=False,
    )
    def list_objects(
        self,
        object_type: Annotated[
            Literal["note", "paper-card"] | None,
            Field(description="Optional type filter. Omit to include both object types."),
        ] = None,
        path_scope: Annotated[
            str | None,
            Field(
                description=("Optional path prefix filter such as notes/inbox or library/papers.")
            ),
        ] = None,
        limit: Annotated[
            StrictInt,
            Field(ge=1, le=200, description="Maximum number of objects to return."),
        ] = 50,
        offset: Annotated[
            StrictInt,
            Field(ge=0, description="Number of matching objects to skip for pagination."),
        ] = 0,
        status: Annotated[
            PaperStatus | None,
            Field(description="Optional paper-card reading status filter."),
        ] = None,
        year: Annotated[
            StrictInt | None,
            Field(description="Optional paper-card exact publication year filter."),
        ] = None,
        year_min: Annotated[
            StrictInt | None,
            Field(description="Optional paper-card minimum publication year filter (inclusive)."),
        ] = None,
        year_max: Annotated[
            StrictInt | None,
            Field(description="Optional paper-card maximum publication year filter (inclusive)."),
        ] = None,
    ) -> dict[str, object]:
        """List indexed notes and paper cards (most recently updated first).

        Supports optional type, path, and paper-card metadata filters.
        """

        def run() -> dict[str, object]:
            objects = self.live.list_live_objects(
                object_type=object_type,
                path_scope=path_scope,
                limit=limit,
                offset=offset,
                status=status,
                year=year,
                year_min=year_min,
                year_max=year_max,
            )
            return {"ok": True, "result": {"objects": objects}}

        return self._execute_tool("shardmind.list_objects", run)

    @tool_spec(
        "shardmind_list_tags",
        "shardmind.list_tags",
        read_only=True,
        open_world=False,
    )
    def list_tags(
        self,
        object_type: Annotated[
            Literal["note", "paper-card"] | None,
            Field(description="Optional type filter. Omit to include tags from both object types."),
        ] = None,
        path_scope: Annotated[
            str | None,
            Field(
                description=(
                    "Optional path prefix filter such as notes/inbox or library/papers; "
                    "limits tags to documents under that path."
                )
            ),
        ] = None,
        limit: Annotated[
            StrictInt,
            Field(
                ge=1,
                le=200,
                description="Maximum number of distinct tag strings to return (index-backed).",
            ),
        ] = 200,
    ) -> dict[str, object]:
        """List distinct tags and per-tag document counts from the live index."""

        def run() -> dict[str, object]:
            tags, tag_counts = self.live.list_live_tags(
                object_type=object_type,
                path_scope=path_scope,
                limit=limit,
            )
            return {"ok": True, "result": {"tags": tags, "tag_counts": tag_counts}}

        return self._execute_tool("shardmind.list_tags", run)

    @tool_spec(
        "shardmind_search",
        "shardmind.search",
        read_only=True,
        open_world=False,
    )
    def search(
        self,
        query: Annotated[
            str,
            Field(
                description=(
                    "Search query string (hybrid semantic + lexical when embeddings are enabled)."
                )
            ),
        ],
        object_types: Annotated[
            list[Literal["note", "paper-card"]] | None,
            Field(description="Optional object-type filter list."),
        ] = None,
        path_scope: Annotated[
            str | None,
            Field(description="Optional path prefix filter."),
        ] = None,
        top_k: Annotated[
            StrictInt,
            Field(ge=1, le=50, description="Maximum number of ranked results to return."),
        ] = 10,
        tags: Annotated[
            list[str] | None,
            Field(description="Optional tag filter (all tags required, case-insensitive)."),
        ] = None,
        status: Annotated[
            PaperStatus | None,
            Field(description="Optional paper-card reading status filter."),
        ] = None,
        year: Annotated[
            StrictInt | None,
            Field(description="Optional paper-card exact publication year filter."),
        ] = None,
        year_min: Annotated[
            StrictInt | None,
            Field(description="Optional paper-card minimum publication year filter (inclusive)."),
        ] = None,
        year_max: Annotated[
            StrictInt | None,
            Field(description="Optional paper-card maximum publication year filter (inclusive)."),
        ] = None,
        offset: Annotated[
            StrictInt,
            Field(ge=0, description="Number of ranked results to skip for pagination."),
        ] = 0,
        search_mode: Annotated[
            SearchMode | None,
            Field(
                description=(
                    "Optional retrieval mode: 'hybrid' (default, fuses semantic + BM25 and "
                    "degrades to lexical when embeddings are disabled), 'lexical' (FTS5/BM25 "
                    "only), or 'semantic' (embeddings only; errors if unavailable)."
                )
            ),
        ] = None,
    ) -> dict[str, object]:
        """Run hybrid semantic + lexical search returning lightweight metadata and snippets.

        Uses Reciprocal Rank Fusion when embeddings are enabled; supports multi-term AND across
        sections, quoted phrases, and Porter stemming.
        """

        def run() -> dict[str, object]:
            self._require_non_empty_string(query, "query")
            results, effective_mode = self.live.search_live_results_with_mode(
                query=query,
                object_types=object_types,
                path_scope=path_scope,
                top_k=top_k,
                tags=tags,
                status=status,
                year=year,
                year_min=year_min,
                year_max=year_max,
                offset=offset,
                search_mode=search_mode,
            )
            return {
                "ok": True,
                "result": {
                    "query": query,
                    "results": [result.to_dict() for result in results],
                    "top_k": top_k,
                    "search_mode": effective_mode,
                },
            }

        return self._execute_tool("shardmind.search", run)

    def invoke(self, tool_name: str, payload: dict[str, Any]) -> dict[str, object]:
        def run() -> dict[str, object]:
            return invoke_registered_tool(self, tool_name, payload)

        return self._execute_tool(tool_name, run)

    def _execute_tool(
        self,
        tool_name: str,
        operation: Callable[[], dict[str, object]],
    ) -> dict[str, object]:
        try:
            with collect_warnings() as warnings:
                response = operation()
                if warnings:
                    response["warnings"] = warnings
                return response
        except ShardMindError as exc:
            return exc.to_response()
        except Exception:
            LOGGER.exception("Unexpected error while executing %s", tool_name)
            return InternalError().to_response()

    def _require_non_empty_string(self, value: object, field_name: str) -> None:
        if not isinstance(value, str) or not value.strip():
            raise InvalidInputError(f"{field_name} must be a non-empty string.")

    def _optional_dict(self, value: object, field_name: str) -> dict[str, Any]:
        if value is None:
            return {}
        if isinstance(value, BaseModel):
            return value.model_dump(exclude_unset=True)
        if isinstance(value, dict):
            return value
        raise InvalidInputError(f"{field_name} must be an object.")

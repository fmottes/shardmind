"""Tool implementations with MCP-style response envelopes."""

from __future__ import annotations

import logging
import unicodedata
from collections.abc import Callable
from pathlib import PurePosixPath
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator

from shardmind.errors import InternalError, InvalidInputError, ShardMindError
from shardmind.index.service import IndexService
from shardmind.mcp.context import (
    CONTEXT_SEPARATOR,
    estimate_tokens,
    format_object_for_context,
    personalized_pagerank,
    truncate_block_to_tokens,
)
from shardmind.mcp.registry import invoke_registered_tool, tool_spec
from shardmind.models import (
    ObjectRecord,
    PaperCard,
    SearchResult,
    path_reference_fields,
    titled_fields,
)
from shardmind.vault.service import VaultService

WIKILINK_GUIDANCE = (
    "When another vault file is relevant or mentioned, reference it inline with a Markdown "
    "[[wikilink]] using the file stem returned by retrieval, for example "
    "[[memory-architecture-idea--1a2b3c4d]]. Do not use frontmatter title as the link target."
)
OBJECT_ID_GUIDANCE = (
    "Object id returned by create, list, search, or get tools. Use note-... for notes and "
    "paper-... for paper cards."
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
    "Optional initial section object for shardmind_create_paper_card using the same keys as "
    "shardmind_edit_paper_card: summary, main_claims, why_relevant, limitations, notes, "
    "related_links. Prefer putting synthesized content here during creation so the card is "
    "usable in one tool call. Use sections.notes for raw source capture only, such as abstract "
    "text, direct excerpts, bibliographic scraps, or stray observations. Do not put a "
    "synthesized paper summary, claim list, relevance rationale, limitations list, or a second "
    "mini-card in sections.notes. Do not include duplicate headings such as # Summary or ## Main "
    "Claims inside sections.notes. " + PAPER_CARD_SECTION_PATCH_GUIDANCE
)
PAPER_CARD_METADATA_PATCH_GUIDANCE = (
    "Metadata patch object using: title (str), authors (list[str]), year (int or null), "
    "source (str), url (str), citekey (str), tags (list[str]), status (str). If citekey is "
    "provided, use lowercase authorYearTitleword format such as mottes2026gradient."
)
NOTE_SECTION_PATCH_GUIDANCE = (
    "Section patch object for notes. Supported key: content. Use this to replace or seed the "
    "main # Content section."
)
NOTE_METADATA_PATCH_GUIDANCE = (
    "Metadata patch object for notes. Supported keys: title (str), tags (list[str])."
)
EDIT_MODE_GUIDANCE = (
    "Patch mode. fill-empty only writes into empty fields and preserves existing non-empty "
    "values. refresh replaces existing values."
)
LOGGER = logging.getLogger(__name__)

PaperStatus = Literal["unread", "queued", "reading", "reviewed", "archived"]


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
        description="Markdown [[wikilinks]] or related URLs.",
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
        description="Main note body for the # Content section.",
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
                    "Optional note folder under notes/. Use inbox for captured ideas, scratch "
                    "for temporary work, and daily for day-specific notes."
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
                    **path_reference_fields(path),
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
        """Create a paper card with metadata plus optional canonical sections in one request."""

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
                    **path_reference_fields(path),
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
                    "Content to append to the existing # Content section without replacing "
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
    ) -> dict[str, object]:
        """Append content to the canonical Content section of an existing note."""

        def run() -> dict[str, object]:
            self._require_non_empty_string(id, "id")
            self._require_non_empty_string(content, "content")
            note, path = self.vault.append_to_note(
                note_id_value=id,
                content=content,
                section=section,
            )
            return {
                "ok": True,
                "result": {
                    "id": note.id,
                    "type": note.type,
                    "path": path,
                    "updated_at": note.updated_at,
                    **titled_fields(note.type, note.title),
                    **path_reference_fields(path),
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
            Field(description=EDIT_MODE_GUIDANCE),
        ] = None,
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
                    **path_reference_fields(path),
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
            Field(description=EDIT_MODE_GUIDANCE),
        ] = None,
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
                    **path_reference_fields(path),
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
            return {"ok": True, "result": record.to_document(path)}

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
            scan_cache_holder: list[dict[str, tuple[ObjectRecord, str]] | None] = [None]
            if direction in {"outgoing", "both"}:
                outgoing, unresolved = self._get_live_outgoing_links(
                    record.id,
                    object_types=object_types,
                    limit=limit,
                    scan_cache_holder=scan_cache_holder,
                )
            else:
                outgoing, unresolved = [], []
            if direction in {"incoming", "both"}:
                incoming = self._get_live_incoming_links(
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
                    **path_reference_fields(path),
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
            Field(description="Optional lexical search query used to collect seed objects."),
        ] = None,
        seed_ids: Annotated[
            list[str] | None,
            Field(
                description=(
                    "Optional explicit object IDs included unconditionally as seeds and ranked "
                    "first before expanded neighbors."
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
    ) -> dict[str, object]:
        """Assemble a token-budgeted context block ranked by Personalized PageRank."""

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

            explicit_records: dict[str, tuple[ObjectRecord, str]] = {}
            for seed_id in explicit_seed_ids:
                explicit_records[seed_id] = self.vault.read_object(seed_id)

            search_hits: list[SearchResult] = []
            if query is not None:
                search_hits = self._search_live_results(
                    query=query,
                    object_types=object_types,
                    path_scope=path_scope,
                    top_k=min(50, max(max_objects, 10)),
                    tags=tags,
                )

            seed_weights: dict[str, float] = {}
            for seed_id in explicit_seed_ids:
                seed_weights[seed_id] = seed_weights.get(seed_id, 0.0) + 1.0
            max_bm25 = max((hit.score for hit in search_hits), default=0.0)
            search_id_set: set[str] = set()
            for hit in search_hits:
                search_id_set.add(hit.id)
                bm25_weight = 1.0 if max_bm25 <= 0.0 else (0.3 + 0.7 * (hit.score / max_bm25))
                seed_weights[hit.id] = seed_weights.get(hit.id, 0.0) + bm25_weight

            if not seed_weights:
                return {
                    "ok": True,
                    "result": {
                        "assembled": "",
                        "objects_included": [],
                        "tokens_estimated": 0,
                        "max_tokens": max_tokens,
                        "objects_truncated": 0,
                    },
                }

            scan_cache_holder: list[dict[str, tuple[ObjectRecord, str]] | None] = [None]
            conflict_records: dict[str, tuple[ObjectRecord, str]] = {}

            if expand_links:
                reindexed_ids: set[str] = set()
                ego_nodes: dict[str, dict[str, object]] = {}
                directed_edges: list[tuple[str, str]] = []
                hops_by_id: dict[str, int] = {}
                for _ in range(8):
                    stale_found = False
                    conflict_records = {}
                    for seed_id in seed_weights:
                        for sibling in self.index.get_same_stem_documents(seed_id):
                            sib_id = str(sibling["id"])
                            if sib_id in reindexed_ids:
                                continue
                            raw_mtime = sibling.get("mtime_ns")
                            raw_size = sibling.get("size")
                            status_tag, _ = self._reconcile_with_cache(
                                sib_id,
                                str(sibling["path"]),
                                raw_mtime if isinstance(raw_mtime, int) else 0,
                                raw_size if isinstance(raw_size, int) else 0,
                                scan_cache_holder,
                            )
                            if status_tag == "deleted":
                                stale_found = True
                            elif status_tag in {"updated", "moved"}:
                                reindexed_ids.add(sib_id)
                                stale_found = True
                    if stale_found:
                        continue

                    ego_nodes, directed_edges, hops_by_id = self.index.get_ego_graph(
                        list(seed_weights.keys()),
                        max_hops=max_hops,
                    )
                    for node_id, node in ego_nodes.items():
                        if node_id in reindexed_ids:
                            continue
                        raw_mtime = node.get("mtime_ns")
                        raw_size = node.get("size")
                        status_tag, resolved = self._reconcile_with_cache(
                            node_id,
                            str(node["path"]),
                            raw_mtime if isinstance(raw_mtime, int) else 0,
                            raw_size if isinstance(raw_size, int) else 0,
                            scan_cache_holder,
                        )
                        if status_tag == "deleted":
                            stale_found = True
                        elif status_tag in {"updated", "moved"}:
                            reindexed_ids.add(node_id)
                            stale_found = True
                        elif status_tag == "conflict" and resolved is not None:
                            conflict_records[node_id] = resolved
                    if not stale_found:
                        break

                if conflict_records:
                    renamed_conflicts = {
                        cid
                        for cid, (_, live_path) in conflict_records.items()
                        if cid in ego_nodes
                        and unicodedata.normalize("NFC", PurePosixPath(live_path).stem).casefold()
                        != unicodedata.normalize(
                            "NFC", PurePosixPath(str(ego_nodes[cid]["path"])).stem
                        ).casefold()
                    }
                    filtered_edges: list[tuple[str, str]] = []
                    for source_id, target_id in directed_edges:
                        if target_id in renamed_conflicts:
                            continue
                        if source_id in conflict_records:
                            live_sections = self.index.live_incoming_sections_for_record(
                                conflict_records[source_id][0],
                                target_id,
                            )
                            if not live_sections:
                                continue
                        filtered_edges.append((source_id, target_id))
                    directed_edges = filtered_edges
                    for cid, (live_record, live_path) in conflict_records.items():
                        if cid in ego_nodes:
                            ego_nodes[cid]["type"] = live_record.type
                            ego_nodes[cid]["path"] = live_path
                            ego_nodes[cid]["tags"] = list(live_record.tags)

                ppr_scores = personalized_pagerank(
                    list(ego_nodes.keys()),
                    directed_edges,
                    seed_weights,
                )
            else:
                ego_nodes = {}
                hops_by_id = {doc_id: 0 for doc_id in seed_weights}
                total_weight = sum(seed_weights.values())
                ppr_scores = {
                    doc_id: weight / total_weight for doc_id, weight in seed_weights.items()
                }

            requested_tags = [tag.casefold() for tag in (tags or [])]
            explicit_set = set(explicit_seed_ids)

            candidates: list[tuple[str, str, int, float, bool]] = []
            for seed_id in explicit_seed_ids:
                candidates.append((seed_id, "seed", 0, ppr_scores.get(seed_id, 0.0), True))

            secondary_ids: list[str] = []
            for doc_id in ppr_scores:
                if doc_id in explicit_set:
                    continue
                if doc_id not in search_id_set and ppr_scores[doc_id] <= 0.0:
                    continue
                if doc_id not in search_id_set and doc_id in ego_nodes:
                    node = ego_nodes[doc_id]
                    node_type = str(node["type"])
                    node_path = str(node["path"])
                    raw_tags = node["tags"]
                    node_tags = (
                        {str(tag).casefold() for tag in raw_tags}
                        if isinstance(raw_tags, list)
                        else set()
                    )
                    if object_types and node_type not in object_types:
                        continue
                    if not self._matches_path_scope(node_path, path_scope):
                        continue
                    if requested_tags and not all(tag in node_tags for tag in requested_tags):
                        continue
                secondary_ids.append(doc_id)

            secondary_ids.sort(
                key=lambda doc_id: (
                    -ppr_scores[doc_id],
                    hops_by_id.get(doc_id, max_hops),
                    doc_id,
                )
            )
            for doc_id in secondary_ids:
                source = "search" if doc_id in search_id_set else "link"
                candidates.append(
                    (
                        doc_id,
                        source,
                        hops_by_id.get(doc_id, max_hops),
                        ppr_scores[doc_id],
                        False,
                    )
                )

            blocks: list[str] = []
            objects_included: list[dict[str, object]] = []
            current_chars = 0
            budget_exhausted = False
            budget_skips = 0
            max_budget_skips = 5
            min_remaining_tokens = 40
            objects_truncated = 0

            for doc_id, source, hops, score, is_explicit in candidates:
                if len(objects_included) >= max_objects or budget_exhausted:
                    objects_truncated += 1
                    continue

                if is_explicit:
                    record, path = explicit_records[doc_id]
                elif doc_id in conflict_records:
                    record, path = conflict_records[doc_id]
                    live_tag_set = {tag.casefold() for tag in record.tags}
                    if (
                        (object_types and record.type not in object_types)
                        or not self._matches_path_scope(path, path_scope)
                        or (
                            requested_tags
                            and not all(tag in live_tag_set for tag in requested_tags)
                        )
                    ):
                        continue
                else:
                    stat = self.index.get_document_stat(doc_id)
                    if stat is None:
                        continue
                    doc_path, mtime_ns, size = stat
                    status_tag, resolved = self._reconcile_with_cache(
                        doc_id,
                        doc_path,
                        mtime_ns,
                        size,
                        scan_cache_holder,
                    )
                    if status_tag == "deleted":
                        continue
                    if status_tag == "fresh":
                        try:
                            record, path = self.vault.read_object(doc_id)
                        except ShardMindError:
                            continue
                    else:
                        assert resolved is not None
                        record, path = resolved

                    live_tag_set = {tag.casefold() for tag in record.tags}
                    if (
                        (object_types and record.type not in object_types)
                        or not self._matches_path_scope(path, path_scope)
                        or (
                            requested_tags
                            and not all(tag in live_tag_set for tag in requested_tags)
                        )
                    ):
                        continue

                block = format_object_for_context(
                    record,
                    path,
                    source=source,
                    score=score,
                    hops=hops,
                )
                if not blocks:
                    if estimate_tokens(block) > max_tokens:
                        block = truncate_block_to_tokens(block, max_tokens)
                        budget_exhausted = True
                    blocks.append(block)
                    current_chars = len(block)
                else:
                    candidate_chars = current_chars + len(CONTEXT_SEPARATOR) + len(block)
                    if max(1, (candidate_chars + 3) // 4) <= max_tokens:
                        blocks.append(block)
                        current_chars = candidate_chars
                    else:
                        objects_truncated += 1
                        budget_skips += 1
                        remaining_tokens = max_tokens - max(1, (current_chars + 3) // 4)
                        if remaining_tokens < min_remaining_tokens or (
                            budget_skips >= max_budget_skips
                        ):
                            budget_exhausted = True
                        continue

                objects_included.append(
                    {
                        "id": record.id,
                        "type": record.type,
                        "path": path,
                        **titled_fields(record.type, record.title),
                        **path_reference_fields(path),
                        "source": source,
                        "hops": hops,
                        "score": round(score, 6),
                    }
                )

            assembled = CONTEXT_SEPARATOR.join(blocks)
            return {
                "ok": True,
                "result": {
                    "assembled": assembled,
                    "objects_included": objects_included,
                    "tokens_estimated": estimate_tokens(assembled),
                    "max_tokens": max_tokens,
                    "objects_truncated": objects_truncated,
                },
            }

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
    ) -> dict[str, object]:
        """Move an existing object to a new allowed path without changing its id."""

        def run() -> dict[str, object]:
            self._require_non_empty_string(id, "id")
            self._require_non_empty_string(relative_path, "relative_path")
            record, path = self.vault.move_object(id, relative_path)
            return {
                "ok": True,
                "result": {
                    "id": record.id,
                    "type": record.type,
                    "path": path,
                    **titled_fields(record.type, record.title),
                    **path_reference_fields(path),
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
    ) -> dict[str, object]:
        """Delete an existing object by id and remove it from the derived index."""

        def run() -> dict[str, object]:
            self._require_non_empty_string(id, "id")
            record, path = self.vault.delete_object(id)
            return {
                "ok": True,
                "result": {
                    "id": record.id,
                    "type": record.type,
                    "path": path,
                    "deleted": True,
                    **titled_fields(record.type, record.title),
                    **path_reference_fields(path),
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
        """Rebuild the derived SQLite index from the current vault contents."""

        def run() -> dict[str, object]:
            records, skipped_paths = self.vault.list_indexable_objects_with_stats()
            duplicate_paths = self.index.rebuild(records)
            all_skipped = [*skipped_paths, *duplicate_paths]
            return {
                "ok": True,
                "result": {
                    "indexed_count": len(records) - len(duplicate_paths),
                    "skipped_paths": all_skipped,
                    "skipped_count": len(all_skipped),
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
        """Incrementally synchronize the derived SQLite index with changed vault files."""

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
            Field(description="Optional exact publication year filter."),
        ] = None,
        year_min: Annotated[
            StrictInt | None,
            Field(description="Optional minimum publication year filter (inclusive)."),
        ] = None,
        year_max: Annotated[
            StrictInt | None,
            Field(description="Optional maximum publication year filter (inclusive)."),
        ] = None,
    ) -> dict[str, object]:
        """List indexed notes and paper cards with optional type, path, and metadata filters."""

        def run() -> dict[str, object]:
            objects = self._list_live_objects(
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
            tags, tag_counts = self._list_live_tags(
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
            Field(description="Lexical search query string."),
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
            Field(
                description=("Optional tag filter; only objects matching these tags are returned.")
            ),
        ] = None,
        status: Annotated[
            PaperStatus | None,
            Field(description="Optional paper-card reading status filter."),
        ] = None,
        year: Annotated[
            StrictInt | None,
            Field(description="Optional exact publication year filter."),
        ] = None,
        year_min: Annotated[
            StrictInt | None,
            Field(description="Optional minimum publication year filter (inclusive)."),
        ] = None,
        year_max: Annotated[
            StrictInt | None,
            Field(description="Optional maximum publication year filter (inclusive)."),
        ] = None,
        offset: Annotated[
            StrictInt,
            Field(ge=0, description="Number of ranked results to skip for pagination."),
        ] = 0,
    ) -> dict[str, object]:
        """Run lexical search over indexed notes and paper cards with optional filters."""

        def run() -> dict[str, object]:
            self._require_non_empty_string(query, "query")
            results = self._search_live_results(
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
            )
            return {
                "ok": True,
                "result": {
                    "query": query,
                    "results": [result.to_dict() for result in results],
                    "top_k": top_k,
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
            return operation()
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

    def _matches_path_scope(self, path: str, path_scope: str | None) -> bool:
        if not path_scope:
            return True
        normalized = path_scope.strip().rstrip("/")
        if not normalized:
            return True
        return path == normalized or path.startswith(f"{normalized}/")

    def _matches_paper_filters(
        self,
        record: ObjectRecord,
        *,
        status: str | None,
        year: int | None,
        year_min: int | None,
        year_max: int | None,
    ) -> bool:
        if status is None and year is None and year_min is None and year_max is None:
            return True
        if not isinstance(record, PaperCard):
            return False
        if status is not None and record.status != status:
            return False
        if year is not None and record.year != year:
            return False
        if year_min is not None and (record.year is None or record.year < year_min):
            return False
        if year_max is not None and (record.year is None or record.year > year_max):
            return False
        return True

    def _reconcile_with_cache(
        self,
        doc_id: str,
        doc_path: str,
        mtime_ns: int,
        size: int,
        scan_cache_holder: list[dict[str, tuple[ObjectRecord, str]] | None],
    ) -> tuple[str, tuple[ObjectRecord, str] | None]:
        def get_scan_cache() -> dict[str, tuple[ObjectRecord, str]]:
            if scan_cache_holder[0] is None:
                scan_cache_holder[0] = self.vault.build_vault_id_map()
            return scan_cache_holder[0]

        return self.vault.reconcile_index_entry_fast(
            doc_id,
            doc_path,
            mtime_ns,
            size,
            scan_cache=scan_cache_holder[0],
            scan_cache_loader=get_scan_cache,
        )

    def _list_live_objects(
        self,
        *,
        object_type: Literal["note", "paper-card"] | None,
        path_scope: str | None,
        limit: int,
        offset: int = 0,
        status: PaperStatus | None = None,
        year: int | None = None,
        year_min: int | None = None,
        year_max: int | None = None,
    ) -> list[dict[str, object]]:
        scan_cache_holder: list[dict[str, tuple[ObjectRecord, str]] | None] = [None]
        reindexed_ids: set[str] = set()
        live_objects: list[dict[str, object]] = []
        for _ in range(64):
            stale_found = False
            live_objects = []
            indexed_objects = self.index.list_objects(
                object_type=object_type,
                path_scope=path_scope,
                limit=limit,
                offset=offset,
                status=status,
                year=year,
                year_min=year_min,
                year_max=year_max,
            )
            for candidate in indexed_objects:
                doc_id = str(candidate["id"])
                doc_path = str(candidate["path"])
                raw_mtime = candidate.get("mtime_ns")
                raw_size = candidate.get("size")
                mtime_ns = raw_mtime if isinstance(raw_mtime, int) else 0
                size = raw_size if isinstance(raw_size, int) else 0
                status_tag, resolved = self._reconcile_with_cache(
                    doc_id,
                    doc_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    stale_found = True
                    continue
                if status_tag == "fresh":
                    obj_type = str(candidate["type"])
                    title = str(candidate["title"])
                    live_objects.append(
                        {
                            "id": doc_id,
                            "type": obj_type,
                            "path": doc_path,
                            "updated_at": str(candidate["updated_at"]),
                            **titled_fields(obj_type, title),
                            **path_reference_fields(doc_path),
                        }
                    )
                    continue
                if status_tag in {"updated", "moved"} and doc_id not in reindexed_ids:
                    reindexed_ids.add(doc_id)
                    stale_found = True
                    continue
                assert resolved is not None
                record, path = resolved
                if (
                    (object_type is not None and record.type != object_type)
                    or not self._matches_path_scope(path, path_scope)
                    or not self._matches_paper_filters(
                        record,
                        status=status,
                        year=year,
                        year_min=year_min,
                        year_max=year_max,
                    )
                ):
                    continue
                live_objects.append(
                    {
                        "id": record.id,
                        "type": record.type,
                        "path": path,
                        "updated_at": record.updated_at,
                        **titled_fields(record.type, record.title),
                        **path_reference_fields(path),
                    }
                )
            if not stale_found:
                return live_objects[:limit]
        return live_objects[:limit]

    def _search_live_results(
        self,
        *,
        query: str,
        object_types: list[Literal["note", "paper-card"]] | None,
        path_scope: str | None,
        top_k: int,
        tags: list[str] | None,
        status: PaperStatus | None = None,
        year: int | None = None,
        year_min: int | None = None,
        year_max: int | None = None,
        offset: int = 0,
    ) -> list[SearchResult]:
        scan_cache_holder: list[dict[str, tuple[ObjectRecord, str]] | None] = [None]
        requested_tags = [tag.casefold() for tag in (tags or [])]
        reindexed_ids: set[str] = set()
        live_results: list[SearchResult] = []
        for _ in range(64):
            stale_found = False
            live_results = []
            indexed_results = self.index.search(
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
            )
            for candidate in indexed_results:
                stat = self.index.get_document_stat(candidate.id)
                mtime_ns = stat[1] if stat is not None else 0
                size = stat[2] if stat is not None else 0
                status_tag, resolved = self._reconcile_with_cache(
                    candidate.id,
                    candidate.path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    stale_found = True
                    continue
                if status_tag == "fresh":
                    live_results.append(candidate)
                    continue
                if status_tag in {"updated", "moved"} and candidate.id not in reindexed_ids:
                    reindexed_ids.add(candidate.id)
                    stale_found = True
                    continue
                assert resolved is not None
                record, path = resolved
                candidate.path = path
                candidate.title = record.title
                candidate.type = record.type
                candidate.tags = list(record.tags)
                live_tag_set = {tag.casefold() for tag in candidate.tags}
                if (
                    (object_types and record.type not in object_types)
                    or not self._matches_path_scope(path, path_scope)
                    or (requested_tags and not all(tag in live_tag_set for tag in requested_tags))
                    or not self._matches_paper_filters(
                        record,
                        status=status,
                        year=year,
                        year_min=year_min,
                        year_max=year_max,
                    )
                ):
                    continue
                live_results.append(candidate)
            if not stale_found:
                return live_results[:top_k]
        return live_results[:top_k]

    def _format_link_node(
        self,
        *,
        doc_id: str,
        obj_type: str,
        title: str,
        path: str,
        sections: list[str],
    ) -> dict[str, object]:
        return {
            "id": doc_id,
            "type": obj_type,
            "path": path,
            **titled_fields(obj_type, title),
            **path_reference_fields(path),
            "sections": list(sections),
        }

    def _get_live_outgoing_links(
        self,
        document_id: str,
        *,
        object_types: list[Literal["note", "paper-card"]] | None,
        limit: int,
        scan_cache_holder: list[dict[str, tuple[ObjectRecord, str]] | None],
    ) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
        reindexed_ids: set[str] = set()
        live_outgoing: list[dict[str, object]] = []
        unresolved: list[dict[str, object]] = []
        for _ in range(64):
            stale_found = False
            live_outgoing = []
            indexed_outgoing, unresolved = self.index.get_outgoing_links(
                document_id,
                object_types=object_types,
                limit=limit,
            )
            for candidate in indexed_outgoing:
                doc_id = str(candidate["id"])
                doc_path = str(candidate["path"])
                raw_mtime = candidate.get("mtime_ns")
                raw_size = candidate.get("size")
                mtime_ns = raw_mtime if isinstance(raw_mtime, int) else 0
                size = raw_size if isinstance(raw_size, int) else 0
                status_tag, resolved = self._reconcile_with_cache(
                    doc_id,
                    doc_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    stale_found = True
                    continue
                sections = candidate["sections"]
                assert isinstance(sections, list)
                if status_tag == "fresh":
                    live_outgoing.append(
                        self._format_link_node(
                            doc_id=doc_id,
                            obj_type=str(candidate["type"]),
                            title=str(candidate["title"]),
                            path=doc_path,
                            sections=sections,
                        )
                    )
                    continue
                if status_tag in {"updated", "moved"} and doc_id not in reindexed_ids:
                    reindexed_ids.add(doc_id)
                    stale_found = True
                    continue
                assert resolved is not None
                live_record, live_path = resolved
                if status_tag == "conflict" and (
                    unicodedata.normalize("NFC", PurePosixPath(live_path).stem).casefold()
                    != unicodedata.normalize("NFC", PurePosixPath(doc_path).stem).casefold()
                ):
                    continue
                if object_types and live_record.type not in object_types:
                    continue
                live_outgoing.append(
                    self._format_link_node(
                        doc_id=live_record.id,
                        obj_type=live_record.type,
                        title=live_record.title,
                        path=live_path,
                        sections=sections,
                    )
                )
            if not stale_found:
                return live_outgoing[:limit], unresolved
        return live_outgoing[:limit], unresolved

    def _get_live_incoming_links(
        self,
        document_id: str,
        *,
        object_types: list[Literal["note", "paper-card"]] | None,
        limit: int,
        scan_cache_holder: list[dict[str, tuple[ObjectRecord, str]] | None],
    ) -> list[dict[str, object]]:
        reindexed_ids: set[str] = set()
        live_incoming: list[dict[str, object]] = []
        for _ in range(64):
            stale_found = False
            live_incoming = []
            for sibling in self.index.get_same_stem_documents(document_id):
                sib_id = str(sibling["id"])
                if sib_id in reindexed_ids:
                    continue
                sib_path = str(sibling["path"])
                raw_mtime = sibling.get("mtime_ns")
                raw_size = sibling.get("size")
                mtime_ns = raw_mtime if isinstance(raw_mtime, int) else 0
                size = raw_size if isinstance(raw_size, int) else 0
                status_tag, _ = self._reconcile_with_cache(
                    sib_id,
                    sib_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    stale_found = True
                elif status_tag in {"updated", "moved"}:
                    reindexed_ids.add(sib_id)
                    stale_found = True
            if stale_found:
                continue
            indexed_incoming = self.index.get_incoming_links(
                document_id,
                object_types=object_types,
                limit=limit,
            )
            for candidate in indexed_incoming:
                doc_id = str(candidate["id"])
                doc_path = str(candidate["path"])
                raw_mtime = candidate.get("mtime_ns")
                raw_size = candidate.get("size")
                mtime_ns = raw_mtime if isinstance(raw_mtime, int) else 0
                size = raw_size if isinstance(raw_size, int) else 0
                status_tag, resolved = self._reconcile_with_cache(
                    doc_id,
                    doc_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    stale_found = True
                    continue
                sections = candidate["sections"]
                assert isinstance(sections, list)
                if status_tag == "fresh":
                    live_incoming.append(
                        self._format_link_node(
                            doc_id=doc_id,
                            obj_type=str(candidate["type"]),
                            title=str(candidate["title"]),
                            path=doc_path,
                            sections=sections,
                        )
                    )
                    continue
                if status_tag in {"updated", "moved"} and doc_id not in reindexed_ids:
                    reindexed_ids.add(doc_id)
                    stale_found = True
                    continue
                assert resolved is not None
                live_record, live_path = resolved
                if object_types and live_record.type not in object_types:
                    continue
                node_sections = list(sections)
                if status_tag == "conflict":
                    live_sections = self.index.live_incoming_sections_for_record(
                        live_record,
                        document_id,
                    )
                    if not live_sections:
                        continue
                    node_sections = live_sections
                live_incoming.append(
                    self._format_link_node(
                        doc_id=live_record.id,
                        obj_type=live_record.type,
                        title=live_record.title,
                        path=live_path,
                        sections=node_sections,
                    )
                )
            if not stale_found:
                return live_incoming[:limit]
        return live_incoming[:limit]

    def _list_live_tags(
        self,
        *,
        object_type: Literal["note", "paper-card"] | None,
        path_scope: str | None,
        limit: int,
    ) -> tuple[list[str], dict[str, int]]:
        stale_found = False
        scan_cache_holder: list[dict[str, tuple[ObjectRecord, str]] | None] = [None]
        checked_docs: dict[str, tuple[list[str] | None, str] | None] = {}
        conflict_docs: set[str] = set()
        doc_tags_seen: dict[str, set[str]] = {}
        counts: dict[str, int] = {}
        tag_references = self.index.list_tag_references(
            object_type=object_type,
            path_scope=path_scope,
        )
        for candidate in tag_references:
            doc_id = str(candidate["id"])
            doc_path = str(candidate["path"])
            tag = str(candidate["tag"])
            if doc_id not in checked_docs:
                raw_mtime = candidate.get("mtime_ns")
                raw_size = candidate.get("size")
                mtime_ns = raw_mtime if isinstance(raw_mtime, int) else 0
                size = raw_size if isinstance(raw_size, int) else 0
                status_tag, resolved = self._reconcile_with_cache(
                    doc_id,
                    doc_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    checked_docs[doc_id] = None
                    stale_found = True
                elif status_tag == "fresh":
                    checked_docs[doc_id] = (None, doc_path)
                else:
                    assert resolved is not None
                    record, live_path = resolved
                    if status_tag == "conflict":
                        conflict_docs.add(doc_id)
                    else:
                        stale_found = True
                    if (
                        object_type is not None and record.type != object_type
                    ) or not self._matches_path_scope(live_path, path_scope):
                        checked_docs[doc_id] = None
                    else:
                        checked_docs[doc_id] = (list(record.tags), live_path)
            entry = checked_docs[doc_id]
            if entry is None:
                continue
            live_tags, _ = entry
            if live_tags is not None and tag not in live_tags:
                if doc_id not in conflict_docs:
                    stale_found = True
                continue
            seen = doc_tags_seen.setdefault(tag, set())
            if doc_id not in seen:
                seen.add(doc_id)
                counts[tag] = counts.get(tag, 0) + 1
        if stale_found:
            rows = self.index.list_tag_counts(
                object_type=object_type,
                path_scope=path_scope,
                limit=limit,
            )
            tags = [str(row["tag"]) for row in rows]
            tag_counts = {str(row["tag"]): int(row["count"]) for row in rows}
            return tags, tag_counts
        tags = sorted(counts, key=lambda t: (t.casefold(), t))[:limit]
        return tags, {tag: counts[tag] for tag in tags}

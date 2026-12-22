"""Canonical typed-object storage service."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from tempfile import NamedTemporaryFile
from typing import cast
from uuid import uuid4

from filelock import FileLock

from shardmind.errors import (
    DuplicateObjectError,
    InvalidInputError,
    NotFoundError,
    WriteConflictError,
    WriteFailedError,
)
from shardmind.index.service import IndexService
from shardmind.models import (
    Note,
    NoteProvenance,
    NoteSections,
    ObjectRecord,
    PaperCard,
    PaperCardProvenance,
    PaperCardSections,
)
from shardmind.paper_cards import ENRICHABLE_PAPER_CARD_SECTIONS
from shardmind.schemas import SchemaStore
from shardmind.tags import normalize_tag_list
from shardmind.vault.bootstrap import VAULT_DIRS, bootstrap_vault
from shardmind.vault.external import external_id, identity_path, read_external
from shardmind.vault.ids import note_id, paper_card_id, short_id, slugify, title_key
from shardmind.vault.markdown import (
    object_from_parts,
    parse_frontmatter,
    render_note,
    render_paper_card,
    split_document,
)
from shardmind.vault.patches import patch_document, validate_paper_text
from shardmind.vault.writes import after_commit, publish_new, revision, serialized, warn

DESTINATIONS = {"inbox", "scratch", "daily"}
NOTE_OBJECT_ROOTS = {"archive", "library", "notes"}
NON_OBJECT_ROOTS = {"assets", "system"}
PAPER_CARD_ROOT = PurePosixPath("library/papers")
CITEKEY_PATTERN = re.compile(r"^[a-z]+[0-9]{4}[a-z0-9]+$")
SAFE_PAPER_CARD_METADATA_FIELDS = {
    "title",
    "authors",
    "year",
    "source",
    "url",
    "citekey",
    "tags",
    "status",
}
SAFE_NOTE_METADATA_FIELDS = {"title", "tags"}
EDIT_MODES = {"fill-empty", "refresh"}


class VaultService:
    def __init__(
        self,
        vault_path: Path,
        schema_store: SchemaStore,
        index: IndexService | None = None,
        default_note_destination: str = "inbox",
    ):
        candidate = (default_note_destination or "inbox").strip().lower()
        if candidate not in DESTINATIONS:
            raise InvalidInputError(f"Unsupported note destination '{candidate}'.")
        self.vault_path = vault_path
        self.schema_store = schema_store
        self.index = index
        self.default_note_destination = candidate
        bootstrap_vault(vault_path)
        self._resolved_vault_path = self.vault_path.resolve()
        lock_path = vault_path / "system" / "vault.lock"
        self._ensure_within_vault(lock_path, "system/vault.lock")
        self.write_lock = FileLock(str(lock_path), timeout=15)

    @serialized
    def create_note(
        self,
        content: str,
        title: str | None = None,
        destination: str | None = None,
        relative_path: str | None = None,
        tags: list[str] | None = None,
        created_from: str = "mcp",
    ) -> tuple[Note, str]:
        if not content.strip():
            raise InvalidInputError("Note content must not be empty.")
        if destination is not None and relative_path is not None:
            raise InvalidInputError("destination and relative_path are mutually exclusive.")
        destination_name = self._normalize_destination(destination)
        now = self._now()
        normalized_title = (title or "").strip() or self._title_from_content(content)
        object_id = note_id()
        note = Note(
            id=object_id,
            title=normalized_title,
            tags=normalize_tag_list(list(tags or [])),
            provenance=NoteProvenance(created_from=created_from),
            created_at=self._timestamp(now),
            updated_at=self._timestamp(now),
            sections=NoteSections(content=content.strip()),
        )
        self.schema_store.validate_note(note)
        target_relative_path = self._note_create_path(
            title=normalized_title,
            object_id=object_id,
            destination=destination_name,
            relative_path=relative_path,
        )
        self._write_new_object(target_relative_path, render_note(note))
        self._index_after_write(note, target_relative_path)
        self.log_write("shardmind.create_note", note.id, "create", True, target_relative_path)
        return note, target_relative_path

    @serialized
    def create_paper_card(
        self,
        *,
        title: str | None = None,
        authors: list[str] | None = None,
        year: int | None = None,
        source: str | None = None,
        url: str | None = None,
        citekey: str | None = None,
        sections: dict[str, str] | None = None,
        tags: list[str] | None = None,
        status: str | None = None,
        relative_path: str | None = None,
        created_from: str = "mcp",
    ) -> tuple[PaperCard, str]:
        normalized_sections = self._normalize_created_paper_card_sections(sections)
        clean_title = (title or "").strip()
        clean_url = (url or "").strip()
        if not any(
            value
            for value in (
                clean_title,
                clean_url,
                normalized_sections.summary,
                normalized_sections.main_claims,
                normalized_sections.why_relevant,
                normalized_sections.limitations,
                normalized_sections.notes,
                normalized_sections.related_links,
            )
        ):
            raise InvalidInputError("At least one of title, url, or sections must be provided.")
        canonical_title = clean_title or self._paper_card_title(normalized_sections, clean_url)
        normalized_citekey = self._normalize_citekey(citekey)
        now = self._now()
        object_id = paper_card_id()
        paper_card = PaperCard(
            id=object_id,
            title=canonical_title,
            authors=cast(
                list[str], self._normalize_paper_card_metadata_value("authors", authors or [])
            ),
            year=cast(int | None, self._normalize_paper_card_metadata_value("year", year)),
            source=str(self._normalize_paper_card_metadata_value("source", source or "")),
            url=str(self._normalize_paper_card_metadata_value("url", clean_url)),
            citekey=normalized_citekey,
            tags=cast(list[str], self._normalize_paper_card_metadata_value("tags", tags or [])),
            status=str(self._normalize_paper_card_metadata_value("status", status or "unread")),
            provenance=PaperCardProvenance(created_from=created_from),
            created_at=self._timestamp(now),
            updated_at=self._timestamp(now),
            sections=normalized_sections,
        )
        self.schema_store.validate_paper_card(paper_card)
        duplicate_of = self._duplicate_paper_card_id(
            paper_card.title,
            paper_card.url,
            paper_card.citekey,
        )
        if duplicate_of is not None:
            raise DuplicateObjectError(
                "A paper card with matching title, URL, or citekey already exists."
            )
        target_relative_path = self._paper_card_create_path(
            title=normalized_citekey or canonical_title,
            object_id=object_id,
            relative_path=relative_path,
        )
        payload = render_paper_card(paper_card)
        validate_paper_text(payload, paper_card)
        self._write_new_object(target_relative_path, payload)
        self._index_after_write(paper_card, target_relative_path)
        self.log_write(
            "shardmind.create_paper_card",
            paper_card.id,
            "create",
            True,
            target_relative_path,
        )
        return paper_card, target_relative_path

    @serialized
    def append_to_note(
        self,
        note_id_value: str,
        content: str,
        section: str | None = None,
        expected_revision: str | None = None,
    ) -> tuple[Note, str]:
        if section not in (None, "", "content", "Content"):
            raise InvalidInputError("Appending currently supports only the Content section.")
        note, relative_path = self.read_note(note_id_value)
        source_text = self._mutation_source(note, relative_path, expected_revision)
        appended = content if note.id.startswith("external-") else content.strip()
        if not appended.strip():
            raise InvalidInputError("Append content must not be empty.")
        note.updated_at = self._timestamp(self._now())
        self._patch(note, relative_path, source_text, [], append=appended)
        self._index_after_write(note, relative_path)
        self.log_write("shardmind.append_to_note", note.id, "append", True, relative_path)
        return note, relative_path

    @serialized
    def update_note_with_report(
        self,
        note_id_value: str,
        *,
        sections: dict[str, str] | None = None,
        metadata: dict[str, object] | None = None,
        add_tags: list[str] | None = None,
        remove_tags: list[str] | None = None,
        mode: str = "refresh",
        expected_revision: str | None = None,
    ) -> tuple[Note, str, bool, list[str], list[str]]:
        if mode not in EDIT_MODES:
            raise InvalidInputError("mode must be one of: fill-empty, refresh.")
        if metadata and "tags" in metadata and (add_tags is not None or remove_tags is not None):
            raise InvalidInputError("Cannot combine metadata.tags with add_tags or remove_tags.")
        note, relative_path = self.read_note(note_id_value)
        source_text = self._mutation_source(note, relative_path, expected_revision)
        changed = False
        updated_fields: list[str] = []
        skipped_fields: list[str] = []
        for section_name, value in (sections or {}).items():
            if section_name != "content":
                raise InvalidInputError(f"Unsupported note section '{section_name}'.")
            if not isinstance(value, str):
                raise InvalidInputError("Note section patches must be strings.")
            current_value = note.sections.content
            field_label = f"sections.{section_name}"
            if mode == "fill-empty" and not self._is_empty(current_value):
                skipped_fields.append(field_label)
                continue
            next_value = value if note.id.startswith("external-") else value.strip()
            if next_value != current_value:
                note.sections.content = next_value
                changed = True
                updated_fields.append(field_label)
        for field_name, meta_value in (metadata or {}).items():
            if field_name not in SAFE_NOTE_METADATA_FIELDS:
                raise InvalidInputError(f"Unsupported note metadata field '{field_name}'.")
            normalized_value = self._normalize_note_metadata_value(
                field_name, meta_value, external=note.id.startswith("external-")
            )
            current_meta_value = getattr(note, field_name)
            field_label = f"metadata.{field_name}"
            if mode == "fill-empty" and not self._is_empty(current_meta_value):
                skipped_fields.append(field_label)
                continue
            if normalized_value != current_meta_value:
                setattr(note, field_name, normalized_value)
                changed = True
                updated_fields.append(field_label)
        if add_tags is not None or remove_tags is not None:
            next_tags = self._apply_tag_deltas(
                note.tags,
                external=note.id.startswith("external-"),
                add_tags=add_tags,
                remove_tags=remove_tags,
            )
            if next_tags != note.tags:
                note.tags = next_tags
                changed = True
                if "metadata.tags" not in updated_fields:
                    updated_fields.append("metadata.tags")
        if changed:
            note.updated_at = self._timestamp(self._now())
            self._patch(note, relative_path, source_text, updated_fields)
            self._index_after_write(note, relative_path)
            self.log_write(
                "shardmind.edit_note",
                note.id,
                "update",
                True,
                relative_path,
            )
        return note, relative_path, changed, updated_fields, skipped_fields

    def update_note(
        self,
        note_id_value: str,
        *,
        sections: dict[str, str] | None = None,
        metadata: dict[str, object] | None = None,
        add_tags: list[str] | None = None,
        remove_tags: list[str] | None = None,
        mode: str = "refresh",
        expected_revision: str | None = None,
    ) -> tuple[Note, str]:
        note, relative_path, _, _, _ = self.update_note_with_report(
            note_id_value,
            sections=sections,
            metadata=metadata,
            add_tags=add_tags,
            remove_tags=remove_tags,
            mode=mode,
            expected_revision=expected_revision,
        )
        return note, relative_path

    @serialized
    def update_paper_card_with_report(
        self,
        paper_card_id_value: str,
        *,
        sections: dict[str, str] | None = None,
        metadata: dict[str, object] | None = None,
        add_tags: list[str] | None = None,
        remove_tags: list[str] | None = None,
        mode: str = "fill-empty",
        expected_revision: str | None = None,
    ) -> tuple[PaperCard, str, bool, list[str], list[str]]:
        if mode not in EDIT_MODES:
            raise InvalidInputError("mode must be one of: fill-empty, refresh.")
        if metadata and "tags" in metadata and (add_tags is not None or remove_tags is not None):
            raise InvalidInputError("Cannot combine metadata.tags with add_tags or remove_tags.")
        paper_card, relative_path = self.read_paper_card(paper_card_id_value)
        source_text = self._mutation_source(paper_card, relative_path, expected_revision)
        changed = False
        identity_changed = False
        updated_fields: list[str] = []
        skipped_fields: list[str] = []
        for section_name, value in (sections or {}).items():
            if section_name not in ENRICHABLE_PAPER_CARD_SECTIONS:
                raise InvalidInputError(f"Unsupported paper card section '{section_name}'.")
            if not isinstance(value, str):
                raise InvalidInputError("Paper card section patches must be strings.")
            current_value = getattr(paper_card.sections, section_name)
            field_label = f"sections.{section_name}"
            if mode == "fill-empty" and not self._is_empty(current_value):
                skipped_fields.append(field_label)
                continue
            next_value = value.strip()
            if next_value != current_value:
                setattr(paper_card.sections, section_name, next_value)
                changed = True
                updated_fields.append(field_label)
        for field_name, meta_value in (metadata or {}).items():
            if field_name not in SAFE_PAPER_CARD_METADATA_FIELDS:
                raise InvalidInputError(f"Unsupported paper card metadata field '{field_name}'.")
            normalized_value = self._normalize_paper_card_metadata_value(field_name, meta_value)
            current_meta_value = getattr(paper_card, field_name)
            field_label = f"metadata.{field_name}"
            if mode == "fill-empty" and not self._is_empty(current_meta_value):
                skipped_fields.append(field_label)
                continue
            if normalized_value != current_meta_value:
                setattr(paper_card, field_name, normalized_value)
                changed = True
                updated_fields.append(field_label)
                if field_name in {"title", "url", "citekey"}:
                    identity_changed = True
        if add_tags is not None or remove_tags is not None:
            next_tags = self._apply_tag_deltas(
                paper_card.tags,
                add_tags=add_tags,
                remove_tags=remove_tags,
            )
            if next_tags != paper_card.tags:
                paper_card.tags = next_tags
                changed = True
                if "metadata.tags" not in updated_fields:
                    updated_fields.append("metadata.tags")
        if changed:
            paper_card.updated_at = self._timestamp(self._now())
            self.schema_store.validate_paper_card(paper_card)
            if identity_changed:
                duplicate_of = self._duplicate_paper_card_id(
                    paper_card.title,
                    paper_card.url,
                    paper_card.citekey,
                    exclude_id=paper_card.id,
                )
                if duplicate_of is not None:
                    raise DuplicateObjectError(
                        "A paper card with matching title, URL, or citekey already exists."
                    )
            self._patch(paper_card, relative_path, source_text, updated_fields)
            self._index_after_write(paper_card, relative_path)
            self.log_write(
                "shardmind.edit_paper_card",
                paper_card.id,
                "update",
                True,
                relative_path,
            )
        return paper_card, relative_path, changed, updated_fields, skipped_fields

    def update_paper_card_sections(
        self,
        paper_card_id_value: str,
        *,
        sections: dict[str, str] | None = None,
        metadata: dict[str, object] | None = None,
        add_tags: list[str] | None = None,
        remove_tags: list[str] | None = None,
        mode: str = "fill-empty",
        expected_revision: str | None = None,
    ) -> tuple[PaperCard, str]:
        paper_card, relative_path, _, _, _ = self.update_paper_card_with_report(
            paper_card_id_value,
            sections=sections,
            metadata=metadata,
            add_tags=add_tags,
            remove_tags=remove_tags,
            mode=mode,
            expected_revision=expected_revision,
        )
        return paper_card, relative_path

    def read_object(self, object_id: str) -> tuple[ObjectRecord, str]:
        if self.index is not None:
            indexed_path = self.index.get_path(object_id)
            if indexed_path:
                reconciled = self.reconcile_index_entry(object_id, indexed_path)
                if reconciled is not None:
                    return reconciled
                raise NotFoundError(f"No object found for id '{object_id}'.")
        scanned = self._scan_for_object(object_id)
        if scanned is not None:
            self._try_reindex_if_available(scanned[0], scanned[1])
            return scanned
        raise NotFoundError(f"No object found for id '{object_id}'.")

    def read_object_by_path(self, relative_path: str) -> tuple[ObjectRecord, str]:
        record, path, _ = self.read_snapshot(relative_path=relative_path)
        return record, path

    def read_snapshot(
        self, *, object_id: str | None = None, relative_path: str | None = None
    ) -> tuple[ObjectRecord, str, str]:
        """Read the document and revision from the same bytes, avoiding writes on fresh hits."""
        path: str | None
        if relative_path is not None:
            path = self._normalize_relative_path(relative_path)
            if self._classify_relative_path(path) is None:
                raise InvalidInputError("Path must be under notes/, archive/, or library/.")
        else:
            assert object_id is not None
            path = self.index.get_path(object_id) if self.index else None
        if path is not None:
            target = self.vault_path / path
            self._ensure_within_vault(target, path)
            try:
                with target.open("rb") as handle:
                    stat = os.fstat(handle.fileno())
                    text = handle.read().decode("utf-8")
                record = self._parse_text(target, text)
            except (OSError, ValueError):
                if object_id is None:
                    raise NotFoundError(f"No object found at path '{path}'.") from None
            else:
                if object_id is None or object_id == record.id:
                    if self.index and self.index.get_document_stat(record.id) != (
                        path,
                        stat.st_mtime_ns,
                        stat.st_size,
                    ):
                        self._try_reindex_if_available(
                            record, path, mtime_ns=stat.st_mtime_ns, size=stat.st_size
                        )
                    return record, path, revision(text)
        # Only missing or moved IDs require the full reconciliation path.
        assert object_id is not None
        record, path = self.read_object(object_id)
        return record, path, revision(self.source_text(record, path))

    def read_verified_path(self, relative_path: str) -> tuple[ObjectRecord, str] | None:
        """Read an object directly from a vault-relative path with symlink checks."""
        return self._read_from_relative_path(relative_path)

    def read_note(self, note_id_value: str) -> tuple[Note, str]:
        record, relative_path = self.read_object(note_id_value)
        if isinstance(record, Note):
            return record, relative_path
        raise NotFoundError(f"No object found for id '{note_id_value}'.")

    def read_paper_card(self, paper_card_id_value: str) -> tuple[PaperCard, str]:
        record, relative_path = self.read_object(paper_card_id_value)
        if isinstance(record, PaperCard):
            return record, relative_path
        raise NotFoundError(f"No object found for id '{paper_card_id_value}'.")

    @serialized
    def delete_object(
        self, object_id: str, *, expected_revision: str | None = None
    ) -> tuple[ObjectRecord, str]:
        record, relative_path = self.read_object(object_id)
        source_text = self._mutation_source(record, relative_path, expected_revision)
        target = self.vault_path / relative_path
        self._ensure_within_vault(target, relative_path)
        try:
            with self._prepare_identity_change(record, relative_path):
                self._verify_source(target, source_text)
                target.unlink()
        except OSError as exc:
            raise WriteFailedError(f"Could not delete object at '{relative_path}'.") from exc
        self._prune_empty_parent_dirs(target.parent, stop_dir=self._prune_stop_dir(relative_path))
        if self.index is not None:
            with after_commit(relative_path):
                self.index.remove_object(record.id)
        self.log_write("shardmind.delete_object", record.id, "delete", True, relative_path)
        return record, relative_path

    @serialized
    def move_object(
        self, object_id: str, new_relative_path: str, *, expected_revision: str | None = None
    ) -> tuple[ObjectRecord, str]:
        record, current_relative_path = self.read_object(object_id)
        source_text = self._mutation_source(record, current_relative_path, expected_revision)
        target_relative_path = self._validate_relative_path(
            new_relative_path,
            expected_type=record.type,
        )
        if target_relative_path == current_relative_path:
            return record, current_relative_path
        source = self.vault_path / current_relative_path
        target = self.vault_path / target_relative_path
        self._ensure_within_vault(source, current_relative_path)
        self._ensure_within_vault(target, target_relative_path)
        if target.exists() and not (source.exists() and source.samefile(target)):
            raise DuplicateObjectError(f"An object already exists at '{target_relative_path}'.")
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            with self._prepare_identity_change(record, current_relative_path, target_relative_path):
                self._verify_source(source, source_text)
                if target.exists() and source.samefile(target):
                    if (
                        target.name.casefold() != source.name.casefold()
                        or not target.parent.samefile(source.parent)
                    ):
                        raise DuplicateObjectError("Destination is a hard link to the source.")
                    source.rename(target)
                else:
                    with publish_new(source, target):
                        self._verify_source(source, source_text)
                        self._verify_source(target, source_text)
                        source.unlink()
        except FileExistsError as exc:
            raise DuplicateObjectError(
                f"An object already exists at '{target_relative_path}'."
            ) from exc
        except OSError as exc:
            raise WriteFailedError(
                f"Could not move object from '{current_relative_path}' to '{target_relative_path}'."
            ) from exc
        self._prune_empty_parent_dirs(
            source.parent,
            stop_dir=self._prune_stop_dir(current_relative_path),
        )
        if record.id.startswith("external-"):
            with after_commit(target_relative_path):
                moved = self._parse_text(target, source_text)
                record.title = moved.title
                record.updated_at = moved.updated_at
        self._index_after_write(record, target_relative_path)
        self.log_write("shardmind.move_object", record.id, "move", True, target_relative_path)
        return record, target_relative_path

    def build_vault_id_map(self) -> dict[str, tuple[ObjectRecord, str]]:
        id_map: dict[str, tuple[ObjectRecord, str]] = {}
        for path in self._object_paths():
            parsed = self._safe_parse_object_path(path)
            if parsed is None:
                continue
            record, rel_path = parsed
            id_map.setdefault(record.id, (record, rel_path))
        return id_map

    def reconcile_index_entry_fast(
        self,
        object_id: str,
        relative_path: str,
        mtime_ns: int = 0,
        size: int = 0,
        *,
        scan_cache: dict[str, tuple[ObjectRecord, str]] | None = None,
        scan_cache_loader: Callable[[], dict[str, tuple[ObjectRecord, str]]] | None = None,
    ) -> tuple[str, tuple[ObjectRecord, str] | None]:
        target = self.vault_path / relative_path
        resolved = target.resolve()
        within_vault = (
            resolved.is_relative_to(self._resolved_vault_path)
            and resolved == self._resolved_vault_path / relative_path
        )
        if within_vault:
            try:
                st = target.stat()
            except OSError:
                st = None
            if st is not None:
                if mtime_ns > 0 and st.st_mtime_ns == mtime_ns and st.st_size == size:
                    return ("fresh", None)
                parsed = self._safe_parse_object_path(target)
                if parsed is not None:
                    record, rel_path = parsed
                    if record.id == object_id:
                        reindexed = self._try_reindex_if_available(
                            record,
                            rel_path,
                            mtime_ns=st.st_mtime_ns,
                            size=st.st_size,
                        )
                        return ("updated" if reindexed else "conflict", (record, rel_path))
                    self._try_reindex_if_available(
                        record,
                        rel_path,
                        mtime_ns=st.st_mtime_ns,
                        size=st.st_size,
                    )
        if scan_cache is None and scan_cache_loader is not None:
            scan_cache = scan_cache_loader()
        if scan_cache is not None:
            scanned = scan_cache.get(object_id)
        else:
            scanned = self._scan_for_object(object_id)
        if scanned is not None:
            reindexed = self._try_reindex_if_available(scanned[0], scanned[1])
            return ("moved" if reindexed else "conflict", scanned)
        self._remove_missing_entry(object_id, relative_path)
        return ("deleted", None)

    def reconcile_index_entry(
        self,
        object_id: str,
        relative_path: str,
    ) -> tuple[ObjectRecord, str] | None:
        indexed_record = self._read_from_relative_path(relative_path)
        if indexed_record is not None:
            if indexed_record[0].id == object_id:
                if self.index is not None:
                    stat = self.index.get_document_stat(object_id)
                    cur_mtime, cur_size = self._stat_relative_path(relative_path)
                    if (
                        stat is None
                        or stat[0] != relative_path
                        or stat[1] != cur_mtime
                        or stat[2] != cur_size
                    ):
                        self._try_reindex_if_available(
                            indexed_record[0],
                            relative_path,
                            mtime_ns=cur_mtime,
                            size=cur_size,
                        )
                return indexed_record
            self._try_reindex_if_available(indexed_record[0], indexed_record[1])
        scanned = self._scan_for_object(object_id)
        if scanned is not None:
            self._try_reindex_if_available(scanned[0], scanned[1])
            return scanned
        self._remove_missing_entry(object_id, relative_path)
        return None

    @serialized
    def _remove_missing_entry(self, object_id: str, relative_path: str) -> None:
        if self.index is None or self.index.get_path(object_id) != relative_path:
            return
        current = self._safe_parse_object_path(self.vault_path / relative_path)
        if current is None or current[0].id != object_id:
            self.index.remove_object(object_id)

    def list_objects_strict(self) -> list[tuple[ObjectRecord, str]]:
        """List all vault objects and fail fast on malformed files."""
        return [
            (
                self._parse_object_path(path),
                path.relative_to(self.vault_path).as_posix(),
            )
            for path in self._object_paths()
        ]

    def list_objects(self) -> list[tuple[ObjectRecord, str]]:
        """Backward-compatible alias for strict full-vault parsing."""
        return self.list_objects_strict()

    def list_indexable_objects(self) -> tuple[list[tuple[ObjectRecord, str]], list[str]]:
        records: list[tuple[ObjectRecord, str]] = []
        skipped_paths: list[str] = []
        for path in self._object_paths():
            parsed = self._safe_parse_object_path(path)
            if parsed is None:
                skipped_paths.append(path.relative_to(self.vault_path).as_posix())
                continue
            records.append(parsed)
        return records, skipped_paths

    def _index_stat(self, path: Path, relative: str) -> os.stat_result | None:
        """Ignore links and vanishing files, but surface genuine scan errors."""
        try:
            info = path.lstat()
            if (
                stat.S_ISREG(info.st_mode)
                and path.resolve() == self._resolved_vault_path / relative
            ):
                return info
        except (FileNotFoundError, RuntimeError):
            pass
        return None

    def list_indexable_objects_with_stats(
        self,
    ) -> tuple[list[tuple[ObjectRecord, str, int, int]], list[str]]:
        records: list[tuple[ObjectRecord, str, int, int]] = []
        skipped_paths: list[str] = []
        for path in self._object_paths():
            rel_path = path.relative_to(self.vault_path).as_posix()
            st = self._index_stat(path, rel_path)
            if st is None:
                skipped_paths.append(rel_path)
                continue
            parsed = self._safe_parse_object_path(path, strict_io=True)
            if parsed is None:
                skipped_paths.append(rel_path)
                continue
            record, parsed_rel_path = parsed
            records.append((record, parsed_rel_path, st.st_mtime_ns, st.st_size))
        return records, skipped_paths

    def sync_index(self) -> dict[str, object]:
        if self.index is None:
            raise RuntimeError("IndexService is required for sync_index.")
        summary = self._sync_documents()
        return {**summary, **self.index.backfill_embeddings().to_dict()}

    @serialized
    def _sync_documents(self, *, papers_only: bool = False) -> dict[str, object]:
        assert self.index is not None
        indexed = self.index.sync_state(papers_only=papers_only)
        existing = {row[0] for row in indexed.values()}
        active: set[str] = set()
        citekeys: set[str] = set()
        changed = []
        skipped = []
        for path in self._paper_card_paths() if papers_only else self._object_paths():
            rel = path.relative_to(self.vault_path).as_posix()
            st = self._index_stat(path, rel)
            if st is None:
                skipped.append(rel)
                continue
            old = indexed.get(rel)
            if old and old[1:3] == (st.st_mtime_ns, st.st_size):
                active.add(old[0])
                if old[3]:
                    citekeys.add(old[3])
            else:
                changed.append((path, rel, st.st_mtime_ns, st.st_size))

        unchanged = len(active)
        duplicates: set[tuple[str, str]] = set()
        changes = []
        # Prefer existing owners over copies, regardless of their filename order.
        changed.sort(key=lambda entry: entry[1] not in indexed)
        for path, rel, mtime, size in changed:
            parsed = self._safe_parse_object_path(path, strict_io=True)
            if not parsed:
                skipped.append(rel)
                continue
            record, _ = parsed
            key = record.citekey if isinstance(record, PaperCard) else ""
            if record.id in active:
                duplicates.add((record.id, rel))
                skipped.append(rel)
                continue
            if key and key in citekeys:
                skipped.append(rel)
                continue
            active.add(record.id)
            if key:
                citekeys.add(key)
            changes.append((record, rel, mtime, size))
        self.index.apply_changes(changes, existing - active, duplicates, papers_only=papers_only)
        added = len(active - existing)
        return {
            "added": added,
            "updated": len(changes) - added,
            "removed": len(existing - active),
            "unchanged": unchanged,
            "skipped_paths": sorted(skipped),
            "skipped_count": len(skipped),
        }

    @serialized
    def rebuild_index(self) -> tuple[int, list[str], list[str]]:
        if self.index is None:
            raise RuntimeError("IndexService is required for rebuild.")
        records, skipped = self.list_indexable_objects_with_stats()
        duplicates = self.index.rebuild(records, embed=False)
        return len(records) - len(duplicates), skipped, duplicates

    def log_write(
        self,
        tool_name: str,
        object_id: str,
        operation: str,
        success: bool,
        path: str,
    ) -> None:
        log_path = self.vault_path / "system" / "logs" / "operations.log"
        event = {
            "timestamp": self._timestamp(self._now()),
            "tool_name": tool_name,
            "object_id": object_id,
            "operation": operation,
            "success": success,
            "path": path,
        }
        try:
            if log_path.resolve() != self._resolved_vault_path / "system/logs/operations.log":
                return
            with log_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(event, sort_keys=True) + "\n")
        except OSError:
            # Logging is best-effort; a log failure must not turn a completed write into an error.
            return

    def _paper_card_paths(self) -> list[Path]:
        return self._markdown_paths(self.vault_path / PAPER_CARD_ROOT)

    def _object_paths(self) -> list[Path]:
        return self._markdown_paths(
            *(self.vault_path / root for root in ("archive", "library", "notes"))
        )

    def _markdown_paths(self, *roots: Path) -> list[Path]:
        # Path.rglob can silently swallow directory errors. An incomplete scan
        # must not be applied as deletions to the previous index.
        paths: list[Path] = []
        pending = list(roots)
        while pending:
            folder = pending.pop()
            try:
                if (
                    folder.is_symlink()
                    or folder.resolve()
                    != self._resolved_vault_path / folder.relative_to(self.vault_path)
                ):
                    continue
                entries = os.scandir(folder)
            except FileNotFoundError:
                continue
            with entries:
                for entry in entries:
                    if entry.is_dir(follow_symlinks=False):
                        pending.append(Path(entry.path))
                    elif entry.name.endswith(".md") and (
                        entry.is_symlink() or entry.is_file(follow_symlinks=False)
                    ):
                        paths.append(Path(entry.path))
        return sorted(paths)

    def _scan_for_object(self, object_id: str) -> tuple[ObjectRecord, str] | None:
        for path in self._object_paths():
            parsed = self._safe_parse_object_path(path)
            if parsed is None:
                continue
            record, relative_path = parsed
            if record.id == object_id:
                return record, relative_path
        return None

    def _read_from_relative_path(self, relative_path: str) -> tuple[ObjectRecord, str] | None:
        target = self.vault_path / relative_path
        self._ensure_within_vault(target, relative_path)
        try:
            record = self._parse_object_path(target)
        except OSError:
            return None
        except ValueError:
            return None
        return record, relative_path

    def _ensure_within_vault(self, target: Path, relative_path: str) -> None:
        resolved = target.resolve()
        if (
            not resolved.is_relative_to(self._resolved_vault_path)
            or resolved != self._resolved_vault_path / relative_path
        ):
            raise InvalidInputError(
                f"Path '{relative_path}' is a symlink or resolves outside the vault."
            )

    def _stat_relative_path(self, relative_path: str) -> tuple[int, int]:
        target = self.vault_path / relative_path
        self._ensure_within_vault(target, relative_path)
        try:
            st = target.stat()
        except OSError:
            return (0, 0)
        return (st.st_mtime_ns, st.st_size)

    def _paper_card_records(self) -> list[tuple[PaperCard, str]]:
        results: list[tuple[PaperCard, str]] = []
        for path in self._paper_card_paths():
            parsed = self._safe_parse_paper_card_path(path)
            if parsed is not None:
                results.append(parsed)
        return results

    def refresh_paper_claims(self) -> None:
        """Reconcile conflicting paper identities without running embedding backfill."""
        self._sync_documents(papers_only=True)

    def _papers_changed(self) -> bool:
        """Cheap drift check before using the indexed paper uniqueness constraints.

        In-place edits need a stat even if the directory timestamp hasn't changed.
        Avoid resolving paths, loading YAML or updating SQLite for clean cards.
        """
        assert self.index
        root = self.vault_path / PAPER_CARD_ROOT
        self._ensure_within_vault(root, PAPER_CARD_ROOT.as_posix())
        known = self.index.sync_state(papers_only=True)
        pending = [(root, PAPER_CARD_ROOT.as_posix())]
        try:
            while pending:
                folder, rel = pending.pop()
                with os.scandir(folder) as entries:
                    for entry in entries:
                        path = f"{rel}/{entry.name}"
                        if entry.is_dir(follow_symlinks=False):
                            pending.append((Path(entry.path), path))
                        elif entry.name.endswith(".md") and entry.is_file(follow_symlinks=False):
                            old = known.pop(path, None)
                            if old is None:
                                return True
                            stat = entry.stat(follow_symlinks=False)
                            if old[1:3] != (stat.st_mtime_ns, stat.st_size):
                                return True
        except OSError:
            return True
        return bool(known)

    def _duplicate_paper_card_id(
        self,
        title: str,
        url: str,
        citekey: str,
        *,
        exclude_id: str | None = None,
    ) -> str | None:
        normalized_title = title_key(title)
        if self.index is not None:
            if self._papers_changed():
                self.refresh_paper_claims()
            return self.index.find_duplicate_paper_card(
                normalized_title=normalized_title, url=url, citekey=citekey, exclude_id=exclude_id
            )
        for paper_card, _ in self._paper_card_records():
            if exclude_id is not None and paper_card.id == exclude_id:
                continue
            if normalized_title and title_key(paper_card.title) == normalized_title:
                return paper_card.id
            if url and paper_card.url and paper_card.url == url:
                return paper_card.id
            if citekey and paper_card.citekey and paper_card.citekey == citekey:
                return paper_card.id
        return None

    def _safe_parse_object_path(
        self, path: Path, *, strict_io: bool = False
    ) -> tuple[ObjectRecord, str] | None:
        try:
            record = self._parse_object_path(path)
        except (FileNotFoundError, ValueError):
            return None
        except OSError:
            if strict_io:
                raise
            return None
        return record, path.relative_to(self.vault_path).as_posix()

    def _safe_parse_paper_card_path(self, path: Path) -> tuple[PaperCard, str] | None:
        try:
            record = self._parse_object_path(path)
        except OSError:
            return None
        except ValueError:
            return None
        if not isinstance(record, PaperCard):
            return None
        return record, path.relative_to(self.vault_path).as_posix()

    def _index_after_write(self, record: ObjectRecord, path: str) -> None:
        with after_commit(path):
            self._reindex_if_available(record, path)

    def _reindex_if_available(
        self,
        record: ObjectRecord,
        relative_path: str,
        *,
        mtime_ns: int | None = None,
        size: int | None = None,
    ) -> None:
        if self.index is None:
            return
        if mtime_ns is None or size is None:
            mtime_ns, size = self._stat_relative_path(relative_path)
        report = self.index.reindex_object(record, relative_path, mtime_ns=mtime_ns, size=size)
        if report and report.embedding_errors:
            warn("Embeddings unavailable. Run shardmind_sync_index when the backend recovers.")

    @serialized
    def _try_reindex_if_available(
        self,
        record: ObjectRecord,
        relative_path: str,
        *,
        mtime_ns: int | None = None,
        size: int | None = None,
    ) -> bool:
        if self.index is None:
            return True
        # A stale read must not undo a newer write or reattach a moved ID.
        current_stat = self._stat_relative_path(relative_path)
        if mtime_ns is not None and current_stat != (mtime_ns, size):
            return False
        if self._read_from_relative_path(relative_path) != (record, relative_path):
            return False
        mtime_ns, size = current_stat
        previous = self.index.get_path(record.id)
        if previous and previous != relative_path:
            existing = self._safe_parse_object_path(self.vault_path / previous)
            if existing and existing[0].id == record.id:
                self.index.remember_copy(record.id, relative_path)
                return False
        try:
            self._reindex_if_available(record, relative_path, mtime_ns=mtime_ns, size=size)
        except sqlite3.IntegrityError:
            return False
        return True

    def _normalize_destination(self, destination: str | None) -> str:
        candidate = (destination or self.default_note_destination).strip().lower()
        if candidate not in DESTINATIONS:
            raise InvalidInputError(f"Unsupported note destination '{candidate}'.")
        return candidate

    def _note_create_path(
        self,
        *,
        title: str,
        object_id: str,
        destination: str,
        relative_path: str | None,
    ) -> str:
        if relative_path is None:
            return f"notes/{destination}/{self._object_stem(title, object_id)}.md"
        return self._validate_relative_path(relative_path, expected_type="note")

    def _paper_card_create_path(
        self,
        *,
        title: str,
        object_id: str,
        relative_path: str | None,
    ) -> str:
        if relative_path is None:
            return f"library/papers/{self._object_stem(title, object_id)}.md"
        return self._validate_relative_path(relative_path, expected_type="paper-card")

    def _title_from_content(self, content: str) -> str:
        first_line = next(
            (line.strip() for line in content.splitlines() if line.strip()), "Untitled note"
        )
        return first_line[:80]

    def _paper_card_title(self, sections: PaperCardSections, url: str | None) -> str:
        for text in (
            sections.notes,
            sections.summary,
            sections.main_claims,
            sections.why_relevant,
            sections.limitations,
            sections.related_links,
        ):
            if text and text.strip():
                return self._title_from_content(text)
        if url and url.strip():
            return url.strip()
        return "Untitled paper card"

    def _normalize_citekey(self, value: object) -> str:
        if value is None:
            return ""
        if not isinstance(value, str):
            raise InvalidInputError("citekey must be a string.")
        normalized = value.strip()
        if normalized == "":
            return ""
        if not CITEKEY_PATTERN.fullmatch(normalized):
            raise InvalidInputError(
                "citekey must use lowercase authorYearTitleword format, for example "
                "'mottes2026gradient'."
            )
        return normalized

    def _object_stem(self, label: str, object_id: str) -> str:
        return f"{slugify(label)}--{short_id(object_id)}"

    def _validate_relative_path(self, relative_path: str, *, expected_type: str) -> str:
        normalized = self._normalize_relative_path(relative_path)
        actual_type = self._classify_relative_path(normalized)
        if actual_type is None:
            raise InvalidInputError(
                "relative_path must stay under notes/, archive/, or library/ for notes, "
                "or under library/papers/ for paper cards."
            )
        if actual_type != expected_type:
            if expected_type == "note":
                raise InvalidInputError(
                    "Note relative_path must stay under notes/, archive/, or library/ but not "
                    "library/papers/."
                )
            raise InvalidInputError("Paper card relative_path must stay under library/papers/.")
        return normalized

    def _normalize_relative_path(self, relative_path: str) -> str:
        if not isinstance(relative_path, str) or not relative_path.strip():
            raise InvalidInputError("relative_path must be a non-empty string.")
        if "\\" in relative_path:
            raise InvalidInputError("relative_path must use forward slashes '/'.")
        candidate = PurePosixPath(relative_path.strip())
        if candidate.is_absolute():
            raise InvalidInputError("relative_path must be vault-relative, not absolute.")
        if any(part in {"", ".", ".."} for part in candidate.parts):
            raise InvalidInputError(
                "relative_path must be normalized and must not contain '.' or '..'."
            )
        if candidate.suffix != ".md":
            raise InvalidInputError("relative_path must point to a Markdown .md file.")
        if len(candidate.parts) < 2:
            raise InvalidInputError(
                "relative_path must include at least a root folder and filename."
            )
        return candidate.as_posix()

    def _classify_relative_path(self, relative_path: str) -> str | None:
        candidate = PurePosixPath(relative_path)
        root = candidate.parts[0]
        if root.casefold() in NON_OBJECT_ROOTS:
            return None
        if root not in NOTE_OBJECT_ROOTS:
            return None
        if (
            len(candidate.parts) >= 2
            and candidate.parts[0].casefold() == "library"
            and candidate.parts[1].casefold() == "papers"
        ):
            if candidate.parts[1] != "papers":
                return None
            return "paper-card"
        return "note"

    def _expected_object_type(self, path: Path) -> str | None:
        try:
            relative_path = path.relative_to(self.vault_path).as_posix()
        except ValueError as exc:
            raise ValueError(f"Path '{path}' is outside the vault.") from exc
        return self._classify_relative_path(relative_path)

    def _parse_object_path(self, path: Path) -> ObjectRecord:
        if path.is_symlink() or path.resolve() != self._resolved_vault_path / path.relative_to(
            self.vault_path
        ):
            raise ValueError(f"Path '{path}' is a symlink or resolves outside the vault.")
        return self._parse_text(path, path.read_bytes().decode("utf-8"))

    def _parse_text(self, path: Path, payload: str) -> ObjectRecord:
        expected_type = self._expected_object_type(path)
        if expected_type is None:
            raise ValueError(f"Path '{path}' is outside the indexable vault roots.")
        if "\0" in payload:
            raise ValueError("Binary file.")
        raw, body = split_document(payload)
        # Never turn a damaged managed header into a new, writable external note.
        header = raw if raw is not None else ""
        if raw is None and payload.removeprefix("\ufeff").startswith("---"):
            header = payload[:2048]
        identity_marker = re.search(
            r"""(?m)^[ \t]*["']?id["']?[ \t]*:[ \t]*["']?(?:note|paper)-[\w.-]+""", header
        )
        try:
            values = (
                parse_frontmatter(raw, tolerate_legacy_quotes=bool(identity_marker)) if raw else {}
            )
        except ValueError:
            if identity_marker or ("provenance:" in header and "created_at:" in header):
                raise
            values = {}
        object_id = str(values.get("id", ""))
        typed = values.get("type") in ("note", "paper-card")
        canonical = re.fullmatch(r"(note|paper)-[0-9a-f]{32}", object_id)
        # Recognize historical prefixed IDs only in the protected paper subtree
        # or with the managed frontmatter, never an arbitrary third-party ID.
        legacy = re.fullmatch(r"(note|paper)-[\w.-]+", object_id) and (
            expected_type == "paper-card"
            or {"created_at", "updated_at", "provenance"} <= values.keys()
        )
        if typed and (canonical or legacy):
            record = object_from_parts(values, body.replace("\r\n", "\n").replace("\r", "\n"))
            prefix = "paper-" if expected_type == "paper-card" else "note-"
            if record.type != expected_type or not record.id.startswith(prefix):
                raise ValueError("Managed document is in the wrong vault subtree.")
            if (
                isinstance(record, PaperCard)
                and record.year is not None
                and not 1000 <= record.year <= 3000
            ):
                raise ValueError("Invalid publication year.")
            return record
        if (
            canonical
            or (raw is None and identity_marker)
            or ("provenance" in values and "created_at" in values and (typed or identity_marker))
        ):
            raise ValueError("Incomplete managed frontmatter.")
        if expected_type == "paper-card":
            raise ValueError("Only paper cards are supported in library/papers.")
        relative_path = path.relative_to(self.vault_path).as_posix()
        return read_external(
            body,
            external_id(self._resolved_vault_path, relative_path),
            path.stem,
            self._timestamp(datetime.fromtimestamp(path.stat().st_mtime, UTC)),
            values,
        )

    @contextmanager
    def _prepare_identity_change(
        self, record: ObjectRecord, source: str, destination: str | None = None
    ) -> Iterator[None]:
        """Prepare external IDs under the vault lock before committing a move or deletion."""
        if not record.id.startswith("external-"):
            yield
            return

        changes = []
        if destination is not None:
            changes.append((destination, record.id))
        changes.append((source, "external-" + uuid4().hex))
        rollback: list[tuple[str, str | None]] = []
        try:
            for path, value in changes:
                marker = identity_path(path)
                target = self.vault_path / marker
                self._ensure_within_vault(target, marker)
                previous = target.read_text(encoding="ascii") if target.exists() else None
                self._write_object(marker, value)
                rollback.append((marker, previous))
            yield
        except BaseException:
            for marker, previous in reversed(rollback):
                if previous is None:
                    (self.vault_path / marker).unlink(missing_ok=True)
                else:
                    self._write_object(marker, previous)
            raise

    def _mutation_source(
        self, record: ObjectRecord, path: str, expected_revision: str | None
    ) -> str:
        if record.id.startswith("external-") and expected_revision is None:
            raise InvalidInputError("External Markdown requires expected_revision from get_object.")
        # Discovery tracks copies across processes. Only recheck known conflicts here.
        if self.index:
            candidates = [self.vault_path / rel for rel in self.index.duplicate_paths(record.id)]
        else:
            candidates = self._object_paths()
        for other in candidates:
            rel = other.relative_to(self.vault_path).as_posix()
            if rel != path:
                parsed = self._safe_parse_object_path(other)
                if parsed and parsed[0].id == record.id:
                    raise WriteConflictError(f"Duplicate ID in '{path}' and '{rel}'.")
        return self.source_text(record, path, expected_revision)

    def _patch(
        self,
        record: ObjectRecord,
        path: str,
        source: str,
        fields: list[str],
        *,
        append: str | None = None,
    ) -> None:
        if isinstance(record, Note) and not record.id.startswith("external-"):
            self.schema_store.validate_note(record)
        text = patch_document(source, record, fields, append=append)
        try:
            parsed = self._parse_text(self.vault_path / path, text)
        except ValueError as exc:
            raise InvalidInputError("Patch would create malformed Markdown.") from exc
        if append is not None and isinstance(record, Note) and isinstance(parsed, Note):
            # Parse the actual result so Markdown hard breaks and blank lines survive.
            record.sections = parsed.sections
        if parsed.id != record.id or (not record.id.startswith("external-") and parsed != record):
            raise InvalidInputError("Cannot apply this edit without altering unrelated fields.")
        self._write_object(path, text, original=source)
        if (
            isinstance(record, Note)
            and isinstance(parsed, Note)
            and record.id.startswith("external-")
        ):
            record.sections = parsed.sections
            record.title = parsed.title
            record.tags = parsed.tags
            with after_commit(path):
                record.updated_at = self._timestamp(
                    datetime.fromtimestamp((self.vault_path / path).stat().st_mtime, UTC)
                )

    def _protected_dirs(self) -> set[Path]:
        return {
            self.vault_path,
            self.vault_path / "notes",
            self.vault_path / "library",
            self.vault_path / "archive",
            *(self.vault_path / rel for rel in VAULT_DIRS),
        }

    def _prune_stop_dir(self, relative_path: str) -> Path:
        candidate = PurePosixPath(relative_path)
        if candidate.is_relative_to(PAPER_CARD_ROOT):
            return self.vault_path / PAPER_CARD_ROOT
        return self.vault_path / candidate.parts[0]

    def _prune_empty_parent_dirs(self, directory: Path, *, stop_dir: Path | None = None) -> None:
        protected = self._protected_dirs()
        if stop_dir is not None:
            protected.add(stop_dir)
        current = directory
        while current not in protected and current != self.vault_path:
            try:
                current.rmdir()
            except OSError:
                break
            current = current.parent

    def source_text(
        self, record: ObjectRecord, path: str, expected_revision: str | None = None
    ) -> str:
        target = self.vault_path / path
        self._ensure_within_vault(target, path)
        try:
            text = target.read_bytes().decode("utf-8")
            if self._parse_text(target, text) != record or (
                expected_revision is not None and revision(text) != expected_revision
            ):
                raise WriteConflictError("File changed. Read the object again before editing.")
        except (OSError, ValueError) as exc:
            raise WriteConflictError("File no longer readable at the expected path.") from exc
        return text

    def _verify_source(self, target: Path, original: str) -> None:
        self._ensure_within_vault(target, target.relative_to(self.vault_path).as_posix())
        try:
            if target.read_bytes() == original.encode("utf-8"):
                return
        except OSError:
            pass
        raise WriteConflictError("File changed during the operation. Read it again.")

    def _write_object(
        self, relative_path: str, payload: str, *, original: str | None = None, create: bool = False
    ) -> None:
        target = self.vault_path / relative_path
        self._ensure_within_vault(target, relative_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp_path: Path | None = None
        try:
            with NamedTemporaryFile(
                "w", encoding="utf-8", newline="", dir=target.parent, delete=False
            ) as tmp:
                tmp_path = Path(tmp.name)
                tmp.write(payload)
            self._ensure_within_vault(target, relative_path)
            if create:
                with publish_new(tmp_path, target):
                    pass
            else:
                if original is not None:
                    tmp_path.chmod(target.stat().st_mode & 0o777)
                    self._verify_source(target, original)
                tmp_path.replace(target)
                tmp_path = None
        except FileExistsError as exc:
            raise DuplicateObjectError(f"An object already exists at '{relative_path}'.") from exc
        except OSError as exc:
            raise WriteFailedError(f"Could not write object to '{relative_path}'.") from exc
        finally:
            if tmp_path is not None:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    warn("Unable to remove temporary file after writing " + relative_path)

    def _write_new_object(self, relative_path: str, payload: str) -> None:
        target = self.vault_path / relative_path
        self._ensure_within_vault(target, relative_path)
        if target.exists():
            raise DuplicateObjectError(f"An object already exists at '{relative_path}'.")
        self._write_object(relative_path, payload, create=True)

    def _timestamp(self, value: datetime) -> str:
        return value.isoformat().replace("+00:00", "Z")

    def _normalize_note_metadata_value(
        self, field_name: str, value: object, *, external: bool
    ) -> object:
        if field_name == "title":
            if not isinstance(value, str):
                raise InvalidInputError("title must be a string.")
            return value.strip()
        if field_name == "tags":
            if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
                raise InvalidInputError("tags must be a list of strings.")
            return normalize_tag_list(value, external=external)
        raise InvalidInputError(f"Unsupported note metadata field '{field_name}'.")

    def _apply_tag_deltas(
        self,
        current_tags: list[str],
        *,
        add_tags: list[str] | None,
        remove_tags: list[str] | None,
        external: bool = False,
    ) -> list[str]:
        if add_tags is not None and (
            not isinstance(add_tags, list) or any(not isinstance(item, str) for item in add_tags)
        ):
            raise InvalidInputError("add_tags must be a list of strings.")
        if remove_tags is not None and (
            not isinstance(remove_tags, list)
            or any(not isinstance(item, str) for item in remove_tags)
        ):
            raise InvalidInputError("remove_tags must be a list of strings.")
        normalized_add = normalize_tag_list(add_tags or [], external=external)
        normalized_remove = normalize_tag_list(remove_tags or [], external=external)
        remove_keys = {tag.casefold() for tag in normalized_remove}
        next_tags = [tag for tag in current_tags if tag.casefold() not in remove_keys]
        existing_keys = {tag.casefold() for tag in next_tags}
        for tag in normalized_add:
            key = tag.casefold()
            if key not in existing_keys:
                next_tags.append(tag)
                existing_keys.add(key)
        return next_tags

    def _normalize_paper_card_metadata_value(self, field_name: str, value: object) -> object:
        if field_name == "title":
            if not isinstance(value, str) or not value.strip():
                raise InvalidInputError("title must be a non-empty string.")
            return value.strip()
        if field_name == "tags":
            if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
                raise InvalidInputError("tags must be a list of strings.")
            return normalize_tag_list(value)
        if field_name == "authors":
            if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
                raise InvalidInputError("authors must be a list of strings.")
            cleaned_authors: list[str] = []
            for item in value:
                stripped = item.strip()
                if not stripped:
                    raise InvalidInputError("authors entries must be non-empty strings.")
                cleaned_authors.append(stripped)
            return cleaned_authors
        if field_name == "year":
            if value is None or (isinstance(value, int) and not isinstance(value, bool)):
                return value
            raise InvalidInputError("year must be an integer or null.")
        if field_name == "status":
            if not isinstance(value, str):
                raise InvalidInputError("status must be a string.")
            return value.strip()
        if field_name == "citekey":
            return self._normalize_citekey(value)
        if not isinstance(value, str):
            raise InvalidInputError(f"{field_name} must be a string.")
        return value.strip()

    def _normalize_created_paper_card_sections(
        self,
        sections: dict[str, str] | None,
    ) -> PaperCardSections:
        if sections is not None and not isinstance(sections, dict):
            raise InvalidInputError("sections must be an object when provided.")
        normalized = PaperCardSections()
        for section_name, value in (sections or {}).items():
            if section_name not in ENRICHABLE_PAPER_CARD_SECTIONS:
                raise InvalidInputError(f"Unsupported paper card section '{section_name}'.")
            if not isinstance(value, str):
                raise InvalidInputError("Paper card section payloads must be strings.")
            setattr(normalized, section_name, value.strip())
        return normalized

    def _is_empty(self, value: object) -> bool:
        if value is None:
            return True
        if isinstance(value, str):
            return value.strip() == ""
        if isinstance(value, list):
            return len(value) == 0
        return False

    def _now(self) -> datetime:
        return datetime.now(UTC)

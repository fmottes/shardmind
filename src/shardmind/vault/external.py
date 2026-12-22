"""External Markdown identity without injecting fields into user files."""

from __future__ import annotations

import re
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from shardmind.models import Note, NoteSections
from shardmind.vault.markdown import heading_spans


def identity_path(relative_path: str) -> str:
    key = uuid5(NAMESPACE_URL, relative_path).hex
    return f"system/external-ids/{key}"


def external_id(resolved_vault: Path, relative_path: str) -> str:
    # The default needs no writes on discovery. Only explicit moves and deletes
    # need overrides, which survive deletion of the derived SQLite database.
    marker = identity_path(relative_path)
    path = resolved_vault / marker
    if path.resolve() != resolved_vault / marker:
        raise ValueError("Unsafe external identity path.")
    try:
        value = path.read_text(encoding="ascii").strip()
    except FileNotFoundError:
        return "external-" + path.name
    if not re.fullmatch(r"external-[0-9a-f]{32}", value):
        raise ValueError("Invalid external identity.")
    return value


def read_external(
    body: str, object_id: str, stem: str, modified: str, values: dict[str, object]
) -> Note:
    tags = values.get("tags")
    if isinstance(tags, str):
        tags = [tags]
    clean_tags: dict[str, str] = {}
    if isinstance(tags, list):
        for item in tags:
            if isinstance(item, str) and (tag := item.strip().removeprefix("#").strip()):
                clean_tags.setdefault(tag.casefold(), tag)
    value = values.get("title")
    title = value.strip() if isinstance(value, str) else ""
    if not title:
        title = next((label for label, _, _ in heading_spans(body, None) if label), stem)
    return Note(
        id=object_id,
        title=title,
        tags=list(clean_tags.values()),
        updated_at=modified,
        sections=NoteSections(content=body),
    )

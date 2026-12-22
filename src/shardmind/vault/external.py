"""External Markdown identity without injecting fields into user files."""

from __future__ import annotations

import re
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from shardmind.models import Note, NoteSections
from shardmind.vault.markdown import split_document


def identity_path(relative_path: str) -> str:
    key = uuid5(NAMESPACE_URL, relative_path).hex
    return f"system/external-ids/{key}"


def external_id(vault: Path, relative_path: str) -> str:
    # The default needs no writes on discovery. Only explicit moves and deletes
    # need overrides, which survive deletion of the derived SQLite database.
    marker = identity_path(relative_path)
    path = vault / marker
    if path.resolve() != vault.resolve() / marker:
        raise ValueError("Unsafe external identity path.")
    try:
        value = path.read_text(encoding="ascii").strip()
    except FileNotFoundError:
        return "external-" + path.name
    if not re.fullmatch(r"external-[0-9a-f]{32}", value):
        raise ValueError("Invalid external identity.")
    return value


def read_external(
    text: str, object_id: str, stem: str, modified: str, values: dict[str, object]
) -> Note:
    _, body = split_document(text)
    tags = values.get("tags")
    if isinstance(tags, str):
        tags = [tags]
    title = values.get("title")
    heading = re.search(r"^# +(.+)$", body, re.MULTILINE)
    return Note(
        id=object_id,
        title=str(title or (heading[1].strip() if heading else stem)),
        tags=[str(tag).removeprefix("#") for tag in tags if tag] if isinstance(tags, list) else [],
        updated_at=modified,
        sections=NoteSections(content=body),
    )

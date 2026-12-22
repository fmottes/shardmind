"""Hierarchical tag normalization and validation (Obsidian-compatible syntax)."""

from __future__ import annotations

import string

from shardmind.errors import InvalidInputError

_ALLOWED_IN_SEGMENT = frozenset(string.ascii_letters + string.digits + "_-")


def normalize_and_validate_tag(raw: str) -> str:
    """Strip, optional leading #, validate charset and nesting; return stored form (no #)."""
    tag = raw.strip()
    if not tag:
        raise InvalidInputError("Tag must not be empty.")
    if tag.startswith("#"):
        tag = tag[1:]
        if not tag:
            raise InvalidInputError("Tag must not be only '#'.")
        if tag != tag.strip():
            raise InvalidInputError(
                f"Tag {raw!r} must not contain spaces; use kebab-case or underscores."
            )
    if any(c.isspace() for c in tag):
        raise InvalidInputError(
            f"Tag {raw!r} must not contain spaces; use kebab-case or underscores."
        )
    if any(ord(c) > 127 for c in tag):
        raise InvalidInputError(f"Tag {raw!r} must use ASCII letters, digits, _, -, and / only.")
    if any(c not in _ALLOWED_IN_SEGMENT and c != "/" for c in tag):
        raise InvalidInputError(
            f"Tag {raw!r} may only contain letters, numbers, underscore, hyphen, and /."
        )
    segments = tag.split("/")
    if "" in segments:
        raise InvalidInputError(f"Tag {raw!r} must not have empty nested segments.")
    compact = tag.replace("/", "")
    if compact and all(c in string.digits for c in compact):
        raise InvalidInputError(
            f"Tag {raw!r} must contain at least one non-numerical character (e.g. a letter)."
        )
    return tag


def normalize_tag_list(tags: list[str], *, external: bool = False) -> list[str]:
    """Validate each tag, dedupe case-insensitively; first spelling wins."""
    seen_lower: set[str] = set()
    out: list[str] = []
    for raw in tags:
        if external:
            normalized = raw.strip().removeprefix("#").strip()
            if not normalized or any(c in normalized for c in "\r\n\0"):
                raise InvalidInputError("External tags must be non-empty single lines.")
        else:
            normalized = normalize_and_validate_tag(raw)
        key = normalized.casefold()
        if key in seen_lower:
            continue
        seen_lower.add(key)
        out.append(normalized)
    return out

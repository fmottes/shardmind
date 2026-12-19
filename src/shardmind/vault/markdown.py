"""Deterministic frontmatter rendering with tolerant parsing."""

from __future__ import annotations

import json
import re
from dataclasses import asdict

from shardmind.models import (
    Note,
    NoteProvenance,
    NoteSections,
    ObjectRecord,
    PaperCard,
    PaperCardProvenance,
    PaperCardSections,
)
from shardmind.paper_cards import PAPER_CARD_SECTION_HEADINGS, PAPER_CARD_SECTION_TITLES

_INTEGER_RE = re.compile(r"^-?\d+$")
_FENCE_OPEN_RE = re.compile(r"^( {0,3})(`{3,}|~{3,})")


def parse_frontmatter(raw: str) -> dict[str, object]:
    lines = raw.splitlines()
    parsed, _ = _parse_mapping(lines, 0, 0)
    return parsed


def _parse_mapping(
    lines: list[str], start_index: int, indent: int
) -> tuple[dict[str, object], int]:
    data: dict[str, object] = {}
    index = start_index
    while index < len(lines):
        line = lines[index]
        if not line.strip():
            index += 1
            continue
        current_indent = _indent_level(line)
        if current_indent < indent:
            break
        if current_indent > indent:
            raise ValueError("Invalid frontmatter indentation.")
        stripped = line[indent:]
        key, separator, remainder = stripped.partition(":")
        if separator == "":
            raise ValueError(f"Invalid frontmatter line: {line}")
        key = key.strip()
        value = remainder.lstrip()
        if value:
            data[key] = _parse_scalar(value)
            index += 1
            continue
        next_index = _next_non_empty(lines, index + 1)
        if next_index is None:
            data[key] = ""
            index += 1
            continue
        next_indent = _indent_level(lines[next_index])
        if next_indent == indent and lines[next_index][indent:].startswith("- "):
            data[key], index = _parse_list(lines, next_index, indent, allow_sibling_key=True)
            continue
        if next_indent <= indent:
            data[key] = ""
            index += 1
            continue
        if lines[next_index][next_indent:].startswith("- "):
            data[key], index = _parse_list(lines, next_index, next_indent)
            continue
        data[key], index = _parse_mapping(lines, next_index, next_indent)
    return data, index


def _parse_list(
    lines: list[str],
    start_index: int,
    indent: int,
    *,
    allow_sibling_key: bool = False,
) -> tuple[list[object], int]:
    items: list[object] = []
    index = start_index
    while index < len(lines):
        line = lines[index]
        if not line.strip():
            index += 1
            continue
        current_indent = _indent_level(line)
        if current_indent < indent:
            break
        if allow_sibling_key and current_indent == indent and not line[indent:].startswith("- "):
            break
        if current_indent != indent or not line[indent:].startswith("- "):
            raise ValueError("Invalid list indentation in frontmatter.")
        items.append(_parse_scalar(line[indent + 2 :].strip()))
        index += 1
    return items, index


def _parse_scalar(value: str) -> object:
    stripped = value.strip()
    if stripped == "":
        return ""
    if len(stripped) >= 2 and stripped.startswith('"') and stripped.endswith('"'):
        try:
            return json.loads(stripped)
        except json.JSONDecodeError:
            return stripped
    if len(stripped) >= 2 and stripped.startswith("'") and stripped.endswith("'"):
        return stripped[1:-1].replace("''", "'")
    lowered = stripped.lower()
    if lowered in {"true", "false"}:
        return lowered == "true"
    if lowered in {"null", "~"}:
        return None
    if _INTEGER_RE.match(stripped):
        return int(stripped)
    if stripped.startswith("[") and stripped.endswith("]"):
        inline_list = _parse_inline_list(stripped)
        if inline_list is not None:
            return inline_list
    return stripped


def _parse_inline_list(value: str) -> list[object] | None:
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError:
        parsed = None
    if isinstance(parsed, list):
        return parsed
    inner = value[1:-1].strip()
    if inner == "":
        return []
    return [_parse_scalar(item) for item in _split_inline_list(inner)]


def _split_inline_list(value: str) -> list[str]:
    items: list[str] = []
    current: list[str] = []
    quote: str | None = None
    escaped = False
    for char in value:
        if escaped:
            current.append(char)
            escaped = False
            continue
        if quote is not None:
            current.append(char)
            if quote == '"' and char == "\\":
                escaped = True
            elif char == quote:
                quote = None
            continue
        if char in {"'", '"'}:
            quote = char
            current.append(char)
            continue
        if char == ",":
            items.append("".join(current).strip())
            current = []
            continue
        current.append(char)
    items.append("".join(current).strip())
    return items


def _next_non_empty(lines: list[str], start_index: int) -> int | None:
    for index in range(start_index, len(lines)):
        if lines[index].strip():
            return index
    return None


def _indent_level(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _split_frontmatter(markdown_text: str) -> tuple[dict[str, object], str]:
    normalized = markdown_text.replace("\r\n", "\n").replace("\r", "\n")
    if not normalized.startswith("---\n"):
        raise ValueError("Markdown object is missing frontmatter.")
    lines = normalized.split("\n")
    closing_index: int | None = None
    for index in range(1, len(lines)):
        if lines[index] == "---":
            closing_index = index
            break
    if closing_index is None:
        raise ValueError("Markdown object is missing frontmatter.")
    frontmatter_raw = "\n".join(lines[1:closing_index])
    body = "\n".join(lines[closing_index + 1 :])
    return parse_frontmatter(frontmatter_raw), body


def parse_note(markdown_text: str) -> Note:
    frontmatter, body = _split_frontmatter(markdown_text)
    return _note_from_parts(frontmatter, body)


def parse_sections(
    markdown_body: str,
    *,
    allowed_headings: set[str] | frozenset[str] | None = None,
) -> dict[str, str]:
    sections: dict[str, str] = {}
    current_heading: str | None = None
    current_lines: list[str] = []
    fence_char: str | None = None
    fence_len = 0
    for raw_line in markdown_body.lstrip("\n").splitlines():
        if fence_char is not None:
            current_lines.append(raw_line)
            if _is_closing_fence(raw_line, fence_char, fence_len):
                fence_char = None
                fence_len = 0
            continue
        fence_match = _FENCE_OPEN_RE.match(raw_line)
        if fence_match is not None:
            fence = fence_match.group(2)
            if not (fence[0] == "`" and "`" in raw_line[fence_match.end() :]):
                fence_char = fence[0]
                fence_len = len(fence)
                current_lines.append(raw_line)
                continue
        if raw_line.startswith("# "):
            heading = raw_line[2:].strip()
            if allowed_headings is None or heading in allowed_headings:
                if current_heading is not None:
                    sections[current_heading] = "\n".join(current_lines).strip()
                current_heading = heading
                current_lines = []
                continue
        current_lines.append(raw_line)
    if current_heading is not None:
        sections[current_heading] = "\n".join(current_lines).strip()
    return sections


def _is_closing_fence(line: str, fence_char: str, fence_len: int) -> bool:
    stripped_leading = line.lstrip(" ")
    if len(line) - len(stripped_leading) > 3:
        return False
    stripped = stripped_leading.rstrip()
    return len(stripped) >= fence_len and set(stripped) == {fence_char}


def parse_paper_card(markdown_text: str) -> PaperCard:
    frontmatter, body = _split_frontmatter(markdown_text)
    return _paper_card_from_parts(frontmatter, body)


def parse_object(markdown_text: str) -> ObjectRecord:
    frontmatter, body = _split_frontmatter(markdown_text)
    object_type = str(frontmatter.get("type", ""))
    if object_type == "paper-card":
        return _paper_card_from_parts(frontmatter, body)
    return _note_from_parts(frontmatter, body)


def _note_from_parts(frontmatter: dict[str, object], body: str) -> Note:
    content = body.lstrip("\n")
    if content == "# Content":
        content = ""
    elif content.startswith("# Content\n"):
        content = content[len("# Content\n") :]
    content = content.lstrip("\n").rstrip()
    provenance = frontmatter.get("provenance") or {}
    if not isinstance(provenance, dict):
        provenance = {}
    return Note(
        id=_coerce_optional_string(frontmatter.get("id")),
        type=_coerce_optional_string(frontmatter.get("type")),
        title=_coerce_optional_string(frontmatter.get("title")),
        tags=_coerce_list_of_strings(frontmatter.get("tags")),
        provenance=NoteProvenance(
            created_from=_coerce_optional_string(provenance.get("created_from"))
        ),
        created_at=_coerce_optional_string(frontmatter.get("created_at")),
        updated_at=_coerce_optional_string(frontmatter.get("updated_at")),
        sections=NoteSections(content=content),
    )


def _paper_card_from_parts(frontmatter: dict[str, object], body: str) -> PaperCard:
    provenance = frontmatter.get("provenance") or {}
    if not isinstance(provenance, dict):
        provenance = {}
    raw_sections = parse_sections(body, allowed_headings=set(PAPER_CARD_SECTION_HEADINGS))
    sections = PaperCardSections(
        **{
            field_name: raw_sections.get(heading, "")
            for heading, field_name in PAPER_CARD_SECTION_HEADINGS.items()
        }
    )
    year = frontmatter.get("year")
    return PaperCard(
        id=_coerce_optional_string(frontmatter.get("id")),
        type=_coerce_optional_string(frontmatter.get("type")),
        title=_coerce_optional_string(frontmatter.get("title")),
        authors=_coerce_list_of_strings(frontmatter.get("authors")),
        year=year if isinstance(year, int) and not isinstance(year, bool) else None,
        source=_coerce_optional_string(frontmatter.get("source")),
        url=_coerce_optional_string(frontmatter.get("url")),
        citekey=_coerce_optional_string(frontmatter.get("citekey")),
        tags=_coerce_list_of_strings(frontmatter.get("tags")),
        status=_coerce_optional_string(frontmatter.get("status")) or "unread",
        provenance=PaperCardProvenance(
            created_from=_coerce_optional_string(provenance.get("created_from")),
            source_type=_coerce_optional_string(provenance.get("source_type")),
            source_ref=_coerce_optional_string(provenance.get("source_ref")),
        ),
        created_at=_coerce_optional_string(frontmatter.get("created_at")),
        updated_at=_coerce_optional_string(frontmatter.get("updated_at")),
        sections=sections,
    )


def _coerce_list_of_strings(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [str(item) for item in value]


def _coerce_optional_string(value: object) -> str:
    if value is None:
        return ""
    return str(value)


def render_note(note: Note) -> str:
    frontmatter = asdict(note)
    lines = ["---"]
    lines.extend(
        (
            _frontmatter_line("id", frontmatter["id"]),
            _frontmatter_line("type", frontmatter["type"]),
            _frontmatter_line("title", frontmatter["title"]),
            _frontmatter_line("tags", frontmatter["tags"]),
            "provenance:",
            _nested_frontmatter_line("created_from", frontmatter["provenance"]["created_from"]),
            _frontmatter_line("created_at", frontmatter["created_at"]),
            _frontmatter_line("updated_at", frontmatter["updated_at"]),
        )
    )
    lines.append("---")
    lines.append("")
    lines.append("# Content")
    content = note.sections.content.rstrip()
    if content:
        lines.append("")
        lines.append(content)
    return "\n".join(lines) + "\n"


def render_paper_card(paper_card: PaperCard) -> str:
    frontmatter = asdict(paper_card)
    lines = ["---"]
    lines.extend(
        (
            _frontmatter_line("id", frontmatter["id"]),
            _frontmatter_line("type", frontmatter["type"]),
            _frontmatter_line("title", frontmatter["title"]),
            _frontmatter_line("authors", frontmatter["authors"]),
            _frontmatter_line("year", frontmatter["year"]),
            _frontmatter_line("source", frontmatter["source"]),
            _frontmatter_line("url", frontmatter["url"]),
            _frontmatter_line("citekey", frontmatter["citekey"]),
            _frontmatter_line("tags", frontmatter["tags"]),
            _frontmatter_line("status", frontmatter["status"]),
            "provenance:",
            _nested_frontmatter_line("created_from", frontmatter["provenance"]["created_from"]),
            _nested_frontmatter_line("source_type", frontmatter["provenance"]["source_type"]),
            _nested_frontmatter_line("source_ref", frontmatter["provenance"]["source_ref"]),
            _frontmatter_line("created_at", frontmatter["created_at"]),
            _frontmatter_line("updated_at", frontmatter["updated_at"]),
        )
    )
    lines.append("---")
    lines.append("")
    for field_name, heading in PAPER_CARD_SECTION_TITLES.items():
        lines.append(f"# {heading}")
        content = getattr(paper_card.sections, field_name).rstrip()
        if content:
            lines.append("")
            lines.append(content)
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def _frontmatter_line(key: str, value: object) -> str:
    return f"{key}: {_format_frontmatter_value(value)}"


def _nested_frontmatter_line(key: str, value: object) -> str:
    return f"  {key}: {_format_frontmatter_value(value)}"


def _format_frontmatter_value(value: object) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, list):
        return json.dumps(value, ensure_ascii=False)
    return json.dumps(str(value), ensure_ascii=False)

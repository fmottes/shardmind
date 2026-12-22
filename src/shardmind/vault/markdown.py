"""Deterministic frontmatter rendering with tolerant parsing."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from dataclasses import asdict

import yaml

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

_FENCE_OPEN_RE = re.compile(r"^( {0,3})(`{3,}|~{3,})")
_HEADER = re.compile(r"\A\ufeff?---[ \t]*\r?\n(.*?)^---[ \t]*(?:\r?\n|\Z)", re.S | re.M)


def split_document(text: str) -> tuple[str | None, str]:
    """Return exact YAML (excluding delimiters) and body, retaining line endings."""
    match = _HEADER.match(text)
    if match is None:
        return None, text.removeprefix("\ufeff")
    return match[1], text[match.end() :]


def compose_frontmatter(raw: str, *, tolerate_legacy_quotes: bool) -> yaml.Node | None:
    """Compose YAML while keeping every node's offsets in the original text."""
    try:
        return yaml.compose(raw, Loader=yaml.BaseLoader)
    except yaml.MarkedYAMLError as exc:
        if not tolerate_legacy_quotes or exc.problem_mark is None:
            raise
        lines = raw.splitlines(keepends=True)
        i = exc.problem_mark.line
        if i >= len(lines):
            raise
        # One malformed, single-line quoted scalar in an older header. Mask
        # only the inner quotes so later metadata patches keep exact offsets.
        match = re.fullmatch(r'([\w-]+):[ \t]*(".*")[ \t]*', lines[i].rstrip("\r\n"))
        if not match or match[1] in {"id", "type"}:
            raise
        literal = match[2]
        if literal.count('"') < 4 or literal.count('"') % 2 or "\\" in literal:
            raise
        start, end = match.span(2)
        lines[i] = lines[i][: start + 1] + literal[1:-1].replace('"', " ") + lines[i][end - 1 :]
        root = yaml.compose("".join(lines), Loader=yaml.BaseLoader)
        if isinstance(root, yaml.MappingNode):
            for _, value in root.value:
                if (
                    isinstance(value, yaml.ScalarNode)
                    and value.start_mark.line == i
                    and value.start_mark.column == start
                    and value.end_mark.line == i
                    and value.end_mark.column == end
                ):
                    # Keep the literal spelling used by the older parser.
                    value.value = literal
                    return root
        raise


def parse_frontmatter(raw: str, *, tolerate_legacy_quotes: bool = True) -> dict[str, object]:
    # Read scalars as strings, including ISO timestamps and tags like 'yes'.
    # Only the publication year has integer semantics.
    try:
        node = compose_frontmatter(raw, tolerate_legacy_quotes=tolerate_legacy_quotes)
    except (yaml.YAMLError, RecursionError) as exc:
        raise ValueError("Invalid YAML frontmatter.") from exc
    if node is None:
        return {}
    if not isinstance(node, yaml.MappingNode):
        raise ValueError("Expected YAML frontmatter mapping.")

    def scalar(item: object) -> str:
        if not isinstance(item, yaml.ScalarNode):
            return ""
        if item.style is None and item.value.lower() in {"null", "~"}:
            return ""
        # YAML escapes can decode into lone surrogates that SQLite cannot store.
        value = str(item.value)
        value.encode("utf-8")
        return value

    values: dict[str, object] = {}
    for key, value in node.value:
        name = scalar(key)
        if isinstance(value, yaml.SequenceNode):
            values[name] = [scalar(item) for item in value.value]
        elif isinstance(value, yaml.MappingNode):
            values[name] = {scalar(k): scalar(v) for k, v in value.value}
        elif name == "year" and re.fullmatch(r"-?\d+", scalar(value)):
            values[name] = int(scalar(value))
        else:
            values[name] = scalar(value)
    return values


def _split_frontmatter(markdown_text: str) -> tuple[dict[str, object], str]:
    raw, body = split_document(markdown_text)
    if raw is None:
        raise ValueError("Markdown object is missing frontmatter.")
    return parse_frontmatter(raw), body.replace("\r\n", "\n").replace("\r", "\n")


def parse_note(markdown_text: str) -> Note:
    frontmatter, body = _split_frontmatter(markdown_text)
    return _note_from_parts(frontmatter, body)


def parse_sections(
    markdown_body: str,
    *,
    allowed_headings: set[str] | frozenset[str] | None = None,
) -> dict[str, str]:
    spans = list(heading_spans(markdown_body, allowed_headings))
    result = {}
    for i, (label, _, start) in enumerate(spans):
        end = spans[i + 1][1] if i + 1 < len(spans) else len(markdown_body)
        if label in result:
            raise ValueError(f"Repeated paper heading '{label}'.")
        result[label] = markdown_body[start:end].strip()
    return result


def heading_spans(
    body: str, allowed: set[str] | frozenset[str] | None = frozenset(PAPER_CARD_SECTION_HEADINGS)
) -> Iterator[tuple[str, int, int]]:
    offset = 0
    fence = ""
    for line in body.splitlines(keepends=True):
        start = offset
        offset += len(line)
        raw = line.rstrip("\r\n")
        if fence:
            if _is_closing_fence(raw, fence[0], len(fence)):
                fence = ""
            continue
        match = _FENCE_OPEN_RE.match(raw)
        if match:
            marker = match[2]
            if marker[0] != "`" or "`" not in raw[match.end() :]:
                fence = marker
        if raw.startswith("# "):
            label = raw[2:].strip()
            if allowed is None or label in allowed:
                yield label, start, start + len(raw)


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
    return object_from_parts(frontmatter, body)


def object_from_parts(frontmatter: dict[str, object], body: str) -> ObjectRecord:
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

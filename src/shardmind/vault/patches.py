"""Apply typed changes to original Markdown, retaining all unrelated bytes."""

from __future__ import annotations

import json
import re

import yaml

from shardmind.errors import InvalidInputError
from shardmind.models import Note, ObjectRecord, PaperCard
from shardmind.paper_cards import PAPER_CARD_SECTION_TITLES
from shardmind.vault.markdown import (
    compose_frontmatter,
    heading_spans,
    parse_paper_card,
    split_document,
)


def _patch_header(raw: str, changes: dict[str, object], newline: str, *, managed: bool) -> str:
    if not changes:
        return raw
    try:
        root = compose_frontmatter(raw, tolerate_legacy_quotes=managed)
    except (yaml.YAMLError, RecursionError) as exc:
        raise InvalidInputError("Cannot safely patch malformed frontmatter.") from exc
    if root is not None and (not isinstance(root, yaml.MappingNode) or root.flow_style):
        raise InvalidInputError("Metadata edits require a YAML block mapping.")
    replacements: list[tuple[int, int, str]] = []
    found: set[str] = set()
    for key, node in root.value if root else []:
        if not isinstance(key, yaml.ScalarNode) or key.value not in changes:
            continue
        field = key.value
        if field in found or node.start_mark.index < key.end_mark.index:
            raise InvalidInputError(f"Ambiguous frontmatter field '{field}'.")
        found.add(field)
        # YAML ranges of block sequences can extend into comments belonging
        # to the next key. Stop at the last value token instead.
        start = node.start_mark.index
        end = node.end_mark.index
        if isinstance(node, yaml.SequenceNode) and any(
            not isinstance(item, yaml.ScalarNode)
            or item.start_mark.index < start
            or raw[item.start_mark.index : item.end_mark.index].startswith(("&", "*", "!"))
            for item in node.value
        ):
            raise InvalidInputError(f"Cannot safely replace complex YAML field '{field}'.")
        if isinstance(node, yaml.SequenceNode) and not node.flow_style:
            end = node.value[-1].end_mark.index
        if isinstance(node, yaml.MappingNode) or raw[start:end].startswith(("&", "*", "!")):
            raise InvalidInputError(f"Cannot safely replace complex YAML field '{field}'.")
        encoded = json.dumps(changes[field], ensure_ascii=False)
        if start == end:
            encoded = " " + encoded
        if raw[start:end].endswith("\n"):
            encoded += newline
        if "\n" in raw[start:end] and re.search(r"(?:^|\s)#", raw[start:end]):
            raise InvalidInputError(f"Cannot preserve comments inside '{field}'.")
        if node.start_mark.column == 0 and node.start_mark.line > key.start_mark.line:
            encoded = "  " + encoded
        replacements.append((start, end, encoded))
    for start, end, replacement in sorted(replacements, reverse=True):
        raw = raw[:start] + replacement + raw[end:]
    for field, value in changes.items():
        if field not in found:
            raw += f"{field}: {json.dumps(value, ensure_ascii=False)}{newline}"
    return raw


def validate_paper_text(text: str, card: PaperCard) -> None:
    _, body = split_document(text)
    labels = [name for name, _, _ in heading_spans(body)]
    if len(labels) != len(set(labels)) or parse_paper_card(text).sections != card.sections:
        raise InvalidInputError(
            "Ambiguous paper sections. Check repeated headings and unclosed code fences."
        )


def patch_document(
    original: str, record: ObjectRecord, fields: list[str], *, append: str | None = None
) -> str:
    newline = "\r\n" if "\r\n" in original else "\n"
    raw, body = split_document(original)
    prefix = original[: len(original) - len(body)]
    changes = {
        f.split(".", 1)[1]: getattr(record, f.split(".", 1)[1])
        for f in fields
        if f.startswith("metadata.")
    }
    external = record.id.startswith("external-")
    if not external:
        if (
            isinstance(record, Note)
            and (append is not None or "sections.content" in fields)
            and not re.match(r"\A(?:\r?\n)*# Content(?:\r?\n|\Z)", body)
        ):
            raise InvalidInputError("Restore the managed note's # Content heading before editing.")
        changes["updated_at"] = record.updated_at
    if changes:
        header = _patch_header(raw or "", changes, newline, managed=not external)
        if raw is None:
            if re.match(r"\A---[ \t]*\r?\n", body):
                raise InvalidInputError("Cannot safely patch unterminated frontmatter.")
            prefix += "---" + newline + header + "---" + newline
        else:
            start = prefix.index("\n") + 1
            prefix = prefix[:start] + header + prefix[start + len(raw) :]
    if append is not None:
        separator = (
            ""
            if not body or body.endswith(newline * 2)
            else newline
            if body.endswith(newline)
            else newline * 2
        )
        addition = append.replace("\r\n", "\n").replace("\n", newline)
        body += separator + addition
        if not body.endswith(newline):
            body += newline
    elif isinstance(record, Note):
        if "sections.content" in fields:
            content = record.sections.content.replace("\r\n", "\n").replace("\n", newline)
            body = content if external else "# Content" + newline * 2 + content + newline
    else:
        spans = list(heading_spans(body))
        sections = {f.split(".", 1)[1] for f in fields if f.startswith("sections.")}
        for field in sorted(sections):
            label = PAPER_CARD_SECTION_TITLES[field]
            content = getattr(record.sections, field).replace("\r\n", "\n").replace("\n", newline)
            matches = [i for i, (name, _, _) in enumerate(spans) if name == label]
            if not matches:
                body += newline + f"# {label}" + newline * 2 + content + newline
            elif len(matches) == 1:
                i = matches[0]
                end = spans[i + 1][1] if i + 1 < len(spans) else len(body)
                body = body[: spans[i][2]] + newline * 2 + content + newline * 2 + body[end:]
            else:
                raise InvalidInputError(f"Ambiguous section '{label}'.")
            spans = list(heading_spans(body))
    if prefix and prefix != "\ufeff" and not prefix.endswith("\n") and body:
        prefix += newline
    text = prefix + body
    if external and split_document(text)[1] != body:
        raise InvalidInputError("Changing frontmatter via a body edit is unsupported.")
    if isinstance(record, PaperCard):
        validate_paper_text(text, record)
    return text

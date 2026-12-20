"""Deterministic Markdown wikilink extraction (Obsidian-compatible syntax)."""

from __future__ import annotations

import re
from dataclasses import dataclass

_FENCE_OPEN_RE = re.compile(r"^( {0,3})(`{3,}|~{3,})")
WIKILINK_RE = re.compile(r"(?<![!\\])\[\[([^\[\]\r\n]+?)\]\]")


@dataclass(frozen=True, slots=True)
class ExtractedLink:
    """Normalized Markdown wikilink target extracted from body sections."""

    target_ref: str
    target_stem: str
    target_path: str


def _strip_inline_code(line: str) -> str:
    """Replace inline code spans (matching exact backtick run lengths) with spaces."""
    if "`" not in line:
        return line
    out: list[str] = []
    length = len(line)
    index = 0
    while index < length:
        if line[index] != "`":
            out.append(line[index])
            index += 1
            continue
        run_end = index
        while run_end < length and line[run_end] == "`":
            run_end += 1
        tick_len = run_end - index
        search_pos = run_end
        close_start = -1
        while search_pos < length:
            next_tick = line.find("`", search_pos)
            if next_tick == -1:
                break
            close_end = next_tick
            while close_end < length and line[close_end] == "`":
                close_end += 1
            if close_end - next_tick == tick_len:
                close_start = next_tick
                break
            search_pos = close_end
        if close_start != -1:
            span_end = close_start + tick_len
            out.append(" " * (span_end - index))
            index = span_end
        else:
            out.append(line[index:run_end])
            index = run_end
    return "".join(out)


def _strip_code(text: str) -> str:
    """Remove fenced code blocks and inline code spans while preserving line boundaries."""
    output_lines: list[str] = []
    close_pattern: re.Pattern[str] | None = None
    for line in text.splitlines():
        if close_pattern is not None:
            if close_pattern.match(line):
                close_pattern = None
            output_lines.append("")
            continue
        match = _FENCE_OPEN_RE.match(line)
        if match is not None:
            marker = match.group(2)
            fence_char = marker[0]
            if fence_char != "`" or "`" not in line[match.end() :]:
                fence_len = len(marker)
                close_pattern = re.compile(
                    rf"^ {{0,3}}{re.escape(fence_char)}{{{fence_len},}}[ \t]*$"
                )
                output_lines.append("")
                continue
        output_lines.append(_strip_inline_code(line))
    return "\n".join(output_lines)


def _normalize_wikilink(inner: str) -> ExtractedLink | None:
    raw_link = inner.split("|", 1)[0].removesuffix("\\")
    raw_target = raw_link.split("#", 1)[0].strip()
    if not raw_target or "\\" in raw_target:
        return None
    raw_target = raw_target.lstrip("/")
    if not raw_target or raw_target.endswith("/"):
        return None
    if raw_target.lower().endswith(".md"):
        raw_target = raw_target[:-3]
    if not raw_target.strip() or raw_target.endswith("/"):
        return None
    if "/" in raw_target:
        parts = raw_target.split("/")
        if any(not part.strip() or part in {".", ".."} for part in parts):
            return None
        normalized_ref = "/".join(parts)
        return ExtractedLink(
            target_ref=normalized_ref,
            target_stem=parts[-1],
            target_path=f"{normalized_ref}.md",
        )
    if raw_target in {".", ".."}:
        return None
    return ExtractedLink(
        target_ref=raw_target,
        target_stem=raw_target,
        target_path="",
    )


def extract_wikilinks(text: str) -> list[ExtractedLink]:
    """Extract deduplicated normalized Markdown wikilinks from Markdown text."""
    if not text or "[[" not in text:
        return []
    stripped = _strip_code(text)
    links: list[ExtractedLink] = []
    seen: set[str] = set()
    for match in WIKILINK_RE.finditer(stripped):
        link = _normalize_wikilink(match.group(1))
        if link is None:
            continue
        if link.target_ref in seen:
            continue
        seen.add(link.target_ref)
        links.append(link)
    return links


def extract_wikilink_stems(text: str) -> list[str]:
    """Extract unique wikilink target stems in first-occurrence order."""
    stems: list[str] = []
    seen: set[str] = set()
    for link in extract_wikilinks(text):
        key = link.target_stem.casefold()
        if key in seen:
            continue
        seen.add(key)
        stems.append(link.target_stem)
    return stems

"""SQLite FTS5 lexical search and query-building helpers."""

from __future__ import annotations

import sqlite3

from shardmind.models import SearchResult


def path_scope_clause(
    path_scope: str,
    column: str = "path",
) -> tuple[str, list[object]] | None:
    """Build a parameterized SQL clause matching a path prefix on directory boundaries."""
    normalized = path_scope.strip().rstrip("/")
    if not normalized:
        return None
    escaped = normalized.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return (f"({column} = ? OR {column} LIKE ? ESCAPE '\\')", [normalized, f"{escaped}/%"])


def build_fts_query(raw_query: str) -> str:
    """Convert raw user query text into a safe FTS5 MATCH expression."""
    terms: list[str] = []
    length = len(raw_query)
    i = 0
    while i < length:
        if raw_query[i].isspace():
            i += 1
            continue
        if raw_query[i] == '"':
            close_idx = raw_query.find('"', i + 1)
            if close_idx == -1:
                i += 1
                continue
            phrase = raw_query[i + 1 : close_idx].strip()
            if phrase:
                terms.append(phrase)
            i = close_idx + 1
            continue
        start = i
        while i < length and not raw_query[i].isspace() and raw_query[i] != '"':
            i += 1
        token = raw_query[start:i].strip()
        if token:
            terms.append(token)
    if not terms:
        return ""
    parts: list[str] = []
    for term in terms:
        escaped = term.replace('"', '""')
        parts.append(f'"{escaped}"')
    return " ".join(parts)


def encode_tags(tags: list[str]) -> str:
    if not tags:
        return ""
    return "|" + "|".join(tags) + "|"


def decode_tags(encoded: str) -> list[str]:
    return [tag for tag in encoded.strip("|").split("|") if tag]


def bm25_score(rank: float) -> float:
    magnitude = max(0.0, -rank)
    return magnitude / (1.0 + magnitude)


def collapse_search_results(rows: list[sqlite3.Row], top_k: int) -> list[SearchResult]:
    collapsed: dict[str, SearchResult] = {}
    best_ranks: dict[str, float] = {}
    for row in rows:
        document_id = str(row["id"])
        rank = float(row["rank"])
        snippet = str(row["snippet"] or row["content"][:200])
        section_name = str(row["section_name"])
        if document_id not in collapsed:
            collapsed[document_id] = SearchResult(
                id=document_id,
                type=str(row["type"]),
                title=str(row["title"]),
                path=str(row["path"]),
                score=bm25_score(rank),
                matched_sections=[section_name],
                snippet=snippet,
                tags=decode_tags(str(row["tags"])),
            )
            best_ranks[document_id] = rank
            continue
        result = collapsed[document_id]
        if section_name not in result.matched_sections:
            result.matched_sections.append(section_name)
        if rank < best_ranks[document_id]:
            result.score = bm25_score(rank)
            result.snippet = snippet
            best_ranks[document_id] = rank
    ordered_ids = sorted(best_ranks, key=best_ranks.__getitem__)
    return [collapsed[document_id] for document_id in ordered_ids[:top_k]]


def search_documents(
    connection: sqlite3.Connection,
    query: str,
    *,
    object_types: list[str] | None = None,
    path_scope: str | None = None,
    top_k: int = 10,
    tags: list[str] | None = None,
    status: str | None = None,
    year: int | None = None,
    year_min: int | None = None,
    year_max: int | None = None,
    offset: int = 0,
) -> list[SearchResult]:
    """Run section-weighted FTS5 BM25 search with optional metadata filters."""
    fts_query = build_fts_query(query)
    if not fts_query:
        return []
    filters: list[str] = []
    params: list[object] = [fts_query]
    if object_types:
        placeholders = ", ".join(["?"] * len(object_types))
        filters.append(f"d.type IN ({placeholders})")
        params.extend(object_types)
    if path_scope:
        scoped = path_scope_clause(path_scope, column="d.path")
        if scoped is not None:
            clause, scope_params = scoped
            filters.append(clause)
            params.extend(scope_params)
    for index, tag in enumerate(tags or []):
        alias = f"t{index}"
        filters.append(
            "EXISTS ("
            f"SELECT 1 FROM tags {alias} "
            f"WHERE {alias}.document_id = d.id "
            f"AND {alias}.tag = ? COLLATE NOCASE"
            ")"
        )
        params.append(tag)
    if status is not None:
        filters.append("d.status = ?")
        params.append(status)
    if year is not None:
        filters.append("d.year = ?")
        params.append(year)
    if year_min is not None:
        filters.append("d.year >= ?")
        params.append(year_min)
    if year_max is not None:
        filters.append("d.year <= ?")
        params.append(year_max)
    where_clause = f"AND {' AND '.join(filters)}" if filters else ""
    sql = f"""
        WITH matched AS MATERIALIZED (
            SELECT
                d.id,
                d.type,
                d.title,
                d.path,
                d.tags,
                chunks_fts.section_name AS section_name,
                chunks_fts.content AS content,
                snippet(chunks_fts, 2, '', '', '...', 24) AS snippet,
                bm25(chunks_fts) * CASE chunks_fts.section_name
                    WHEN 'Title' THEN 2.0
                    WHEN 'Citekey' THEN 2.0
                    WHEN 'Authors' THEN 1.5
                    WHEN 'Summary' THEN 1.3
                    ELSE 1.0
                END AS rank
            FROM chunks_fts
            JOIN documents d ON d.id = chunks_fts.document_id
            WHERE chunks_fts MATCH ?
            {where_clause}
        ),
        top_docs AS (
            SELECT id, MIN(rank) AS best_rank
            FROM matched
            GROUP BY id
            ORDER BY best_rank ASC
            LIMIT ? OFFSET ?
        )
        SELECT m.*
        FROM matched m
        JOIN top_docs td ON td.id = m.id
        ORDER BY td.best_rank ASC, m.rank ASC
    """
    params.extend([top_k, offset])
    try:
        rows = connection.execute(sql, params).fetchall()
    except sqlite3.OperationalError as exc:
        message = str(exc).lower()
        if "fts5" in message or "malformed match" in message:
            return []
        raise
    return collapse_search_results(rows, top_k)

"""SQLite FTS5 lexical search and query-building helpers."""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence

from shardmind.models import SearchResult

RRF_K = 30
RRF_LEXICAL_WEIGHT = 1.15
RRF_SEMANTIC_WEIGHT = 1.0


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


def parse_fts_terms(raw_query: str) -> list[str]:
    """Parse raw user query text into deduplicated quoted phrases and tokens."""
    terms: list[str] = []
    seen: set[str] = set()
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
            if phrase and any(ch.isalnum() for ch in phrase):
                key = phrase.casefold()
                if key not in seen:
                    seen.add(key)
                    terms.append(phrase)
            i = close_idx + 1
            continue
        start = i
        while i < length and not raw_query[i].isspace() and raw_query[i] != '"':
            i += 1
        token = raw_query[start:i].strip()
        if token and any(ch.isalnum() for ch in token):
            key = token.casefold()
            if key not in seen:
                seen.add(key)
                terms.append(token)
    return terms


def _quote_fts_term(term: str) -> str:
    escaped = term.replace('"', '""')
    return f'"{escaped}"'


def build_fts_query(raw_query: str) -> str:
    """Convert raw user query text into a safe FTS5 MATCH expression."""
    terms = parse_fts_terms(raw_query)
    if not terms:
        return ""
    return " ".join(_quote_fts_term(term) for term in terms)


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
    doc_ranks: dict[str, float] = {}
    best_chunk_ranks: dict[str, float] = {}
    for row in rows:
        document_id = str(row["id"])
        chunk_rank = float(row["rank"])
        doc_rank = float(row["doc_rank"]) if "doc_rank" in row.keys() else chunk_rank
        snippet = str(row["snippet"] or row["content"][:200])
        section_name = str(row["section_name"])
        if document_id not in collapsed:
            collapsed[document_id] = SearchResult(
                id=document_id,
                type=str(row["type"]),
                title=str(row["title"]),
                path=str(row["path"]),
                score=bm25_score(doc_rank),
                matched_sections=[section_name],
                snippet=snippet,
                tags=decode_tags(str(row["tags"])),
            )
            doc_ranks[document_id] = doc_rank
            best_chunk_ranks[document_id] = chunk_rank
            continue
        result = collapsed[document_id]
        if section_name not in result.matched_sections:
            result.matched_sections.append(section_name)
        if chunk_rank < best_chunk_ranks[document_id]:
            result.snippet = snippet
            best_chunk_ranks[document_id] = chunk_rank
    ordered_ids = sorted(doc_ranks, key=lambda doc_id: (doc_ranks[doc_id], doc_id))
    return [collapsed[document_id] for document_id in ordered_ids[:top_k]]


def build_document_filter_clauses(
    *,
    object_types: list[str] | None = None,
    path_scope: str | None = None,
    tags: list[str] | None = None,
    status: str | None = None,
    year: int | None = None,
    year_min: int | None = None,
    year_max: int | None = None,
) -> tuple[list[str], list[object]]:
    """Build parameterized SQL WHERE clauses against documents alias `d`."""
    filters: list[str] = []
    filter_params: list[object] = []
    if object_types:
        placeholders = ", ".join(["?"] * len(object_types))
        filters.append(f"d.type IN ({placeholders})")
        filter_params.extend(object_types)
    if path_scope:
        scoped = path_scope_clause(path_scope, column="d.path")
        if scoped is not None:
            clause, scope_params = scoped
            filters.append(clause)
            filter_params.extend(scope_params)
    for index, tag in enumerate(tags or []):
        alias = f"t{index}"
        filters.append(
            "EXISTS ("
            f"SELECT 1 FROM tags {alias} "
            f"WHERE {alias}.document_id = d.id "
            f"AND {alias}.tag = ? COLLATE NOCASE"
            ")"
        )
        filter_params.append(tag)
    if status is not None:
        filters.append("d.status = ?")
        filter_params.append(status)
    if year is not None:
        filters.append("d.year = ?")
        filter_params.append(year)
    if year_min is not None:
        filters.append("d.year >= ?")
        filter_params.append(year_min)
    if year_max is not None:
        filters.append("d.year <= ?")
        filter_params.append(year_max)
    return filters, filter_params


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
    """Run section-weighted document-level FTS5 BM25 search with optional metadata filters."""
    terms = parse_fts_terms(query)
    if not terms:
        return []
    filters, filter_params = build_document_filter_clauses(
        object_types=object_types,
        path_scope=path_scope,
        tags=tags,
        status=status,
        year=year,
        year_min=year_min,
        year_max=year_max,
    )
    where_clause = f"AND {' AND '.join(filters)}" if filters else ""
    quoted_terms = [_quote_fts_term(term) for term in terms]
    if len(quoted_terms) == 1:
        params: list[object] = [quoted_terms[0], *filter_params, top_k, offset]
        cte_prefix = "WITH "
        candidate_join = ""
    else:
        intersect_sql = " INTERSECT ".join(
            "SELECT document_id AS id FROM chunks_fts WHERE chunks_fts MATCH ?"
            for _ in quoted_terms
        )
        or_match_expr = " OR ".join(quoted_terms)
        params = [*quoted_terms, or_match_expr, *filter_params, top_k, offset]
        cte_prefix = f"WITH candidate_docs AS MATERIALIZED ({intersect_sql}),\n        "
        candidate_join = "JOIN candidate_docs cd ON cd.id = chunks_fts.document_id\n            "
    sql = f"""
        {cte_prefix}matched AS MATERIALIZED (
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
            {candidate_join}JOIN documents d ON d.id = chunks_fts.document_id
            WHERE chunks_fts MATCH ?
            {where_clause}
        ),
        top_docs AS (
            SELECT
                id,
                MIN(rank) + 0.25 * (SUM(rank) - MIN(rank)) AS doc_rank
            FROM matched
            GROUP BY id
            ORDER BY doc_rank ASC, id ASC
            LIMIT ? OFFSET ?
        )
        SELECT m.*, td.doc_rank
        FROM matched m
        JOIN top_docs td ON td.id = m.id
        ORDER BY td.doc_rank ASC, m.id ASC, m.rank ASC
    """
    try:
        rows = connection.execute(sql, params).fetchall()
    except sqlite3.OperationalError as exc:
        message = str(exc).lower()
        if (
            "fts5" in message
            or "malformed match" in message
            or "too many terms in compound select" in message
        ):
            return []
        raise
    return collapse_search_results(rows, top_k)


def fuse_hybrid_results(
    lexical_results: Sequence[SearchResult],
    semantic_results: Sequence[SearchResult],
    *,
    k: int = RRF_K,
    lexical_weight: float = RRF_LEXICAL_WEIGHT,
    semantic_weight: float = RRF_SEMANTIC_WEIGHT,
) -> list[SearchResult]:
    """Fuse ranked lexical and semantic lists using normalized Reciprocal Rank Fusion."""
    lex_ranks: dict[str, tuple[int, SearchResult]] = {
        result.id: (rank, result) for rank, result in enumerate(lexical_results, start=1)
    }
    sem_ranks: dict[str, tuple[int, SearchResult]] = {
        result.id: (rank, result) for rank, result in enumerate(semantic_results, start=1)
    }
    all_ids = set(lex_ranks) | set(sem_ranks)
    if not all_ids:
        return []

    max_raw = (lexical_weight + semantic_weight) / (k + 1)
    fused: list[tuple[float, int, int, str, SearchResult]] = []
    for doc_id in all_ids:
        lex_entry = lex_ranks.get(doc_id)
        sem_entry = sem_ranks.get(doc_id)
        r_lex = lex_entry[0] if lex_entry is not None else 0
        r_sem = sem_entry[0] if sem_entry is not None else 0
        raw = (lexical_weight / (k + r_lex) if r_lex else 0.0) + (
            semantic_weight / (k + r_sem) if r_sem else 0.0
        )
        score = raw / max_raw if max_raw > 0.0 else 0.0
        if lex_entry is not None and sem_entry is not None:
            lex_res = lex_entry[1]
            sem_res = sem_entry[1]
            merged_sections = list(lex_res.matched_sections)
            for section in sem_res.matched_sections:
                if section not in merged_sections:
                    merged_sections.append(section)
            chosen = SearchResult(
                id=lex_res.id,
                type=lex_res.type,
                title=lex_res.title,
                path=lex_res.path,
                score=score,
                matched_sections=merged_sections,
                snippet=lex_res.snippet,
                tags=list(lex_res.tags),
            )
        elif lex_entry is not None:
            lex_res = lex_entry[1]
            chosen = SearchResult(
                id=lex_res.id,
                type=lex_res.type,
                title=lex_res.title,
                path=lex_res.path,
                score=score,
                matched_sections=list(lex_res.matched_sections),
                snippet=lex_res.snippet,
                tags=list(lex_res.tags),
            )
        else:
            assert sem_entry is not None
            sem_res = sem_entry[1]
            chosen = SearchResult(
                id=sem_res.id,
                type=sem_res.type,
                title=sem_res.title,
                path=sem_res.path,
                score=score,
                matched_sections=list(sem_res.matched_sections),
                snippet=sem_res.snippet,
                tags=list(sem_res.tags),
            )
        fused.append((score, r_lex or 10**9, r_sem or 10**9, doc_id, chosen))

    fused.sort(key=lambda item: (-item[0], item[1], item[2], item[3]))
    return [item[4] for item in fused]

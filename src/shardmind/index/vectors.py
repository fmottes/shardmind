"""Per-section embedding chunking, content-hash sync, and vector similarity search."""

from __future__ import annotations

import hashlib
import logging
import math
import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, NamedTuple

from shardmind.embeddings.base import (
    EmbeddingError,
    EmbeddingProvider,
    dot_product,
    normalize_vector_batch,
    pack_vector,
    unpack_vector,
)
from shardmind.index.search import build_document_filter_clauses, decode_tags
from shardmind.models import SearchResult
from shardmind.paper_cards import PAPER_CARD_SECTION_LABELS

LOGGER = logging.getLogger(__name__)

SEMANTIC_NOTE_SECTIONS = frozenset({"Content"})
SEMANTIC_PAPER_CARD_SECTIONS = frozenset(
    PAPER_CARD_SECTION_LABELS[key]
    for key in ("summary", "main_claims", "why_relevant", "limitations", "notes", "user_notes")
)
_ALL_SEMANTIC_SECTIONS = tuple(sorted(SEMANTIC_NOTE_SECTIONS | SEMANTIC_PAPER_CARD_SECTIONS))
EMBEDDING_CHUNK_MAX_CHARS = 1500
EMBEDDING_CHUNK_OVERLAP_CHARS = 200
EMBEDDING_MAX_CHUNKS_PER_SECTION = 32
EMBEDDING_BATCH_SIZE = 64
_SNIPPET_MAX_CHARS = 240
_SECONDARY_SECTION_MARGIN = 0.05
_SQL_IN_BATCH_SIZE = 500


@dataclass(frozen=True, slots=True)
class EmbeddingChunkSpec:
    section_name: str
    chunk_index: int
    embed_text: str
    chunk_text: str
    content_hash: str


@dataclass(slots=True)
class EmbeddingSyncReport:
    embedding_backend: str
    embedding_model: str
    embedded_documents: int = 0
    embedded_chunks: int = 0
    embedding_errors: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            "embedding_backend": self.embedding_backend,
            "embedding_model": self.embedding_model,
            "embedded_documents": self.embedded_documents,
            "embedded_chunks": self.embedded_chunks,
            "embedding_errors": self.embedding_errors,
        }


def _content_hash(embed_text: str) -> str:
    return hashlib.sha256(embed_text.encode("utf-8")).hexdigest()[:32]


def _make_snippet(text: str, max_chars: int = _SNIPPET_MAX_CHARS) -> str:
    collapsed = " ".join(text.split())
    if len(collapsed) <= max_chars:
        return collapsed
    return collapsed[: max_chars - 3].rstrip() + "..."


def _find_missing_specs(
    specs: Sequence[EmbeddingChunkSpec],
    existing_map: dict[tuple[str, int], tuple[str, int]],
    expected_dims: int | None,
) -> list[EmbeddingChunkSpec]:
    missing: list[EmbeddingChunkSpec] = []
    for spec in specs:
        existing = existing_map.get((spec.section_name, spec.chunk_index))
        if existing is None:
            missing.append(spec)
            continue
        existing_hash, existing_dims = existing
        if existing_hash != spec.content_hash:
            missing.append(spec)
        elif expected_dims is not None and existing_dims != expected_dims:
            missing.append(spec)
    return missing


def _embed_and_pack(
    provider: EmbeddingProvider,
    specs: Sequence[EmbeddingChunkSpec],
    *,
    error_context: str,
) -> list[tuple[int, bytes]]:
    vectors = provider.embed_documents([spec.embed_text for spec in specs])
    if len(vectors) != len(specs):
        raise EmbeddingError(
            f"{error_context} count mismatch: expected {len(specs)}, got {len(vectors)}."
        )
    normalized_batch = normalize_vector_batch(vectors)
    return [(len(vec), pack_vector(vec)) for vec in normalized_batch]


def embedding_profile(provider: EmbeddingProvider) -> str:
    """Only document-side settings affect stored vectors. Never persist a URL or key."""
    return _content_hash(
        repr(
            (
                provider.backend_name,
                getattr(provider, "document_prefix", ""),
                getattr(provider, "endpoint", ""),
                getattr(provider, "requested_dimensions", None),
            )
        )
    )


def _current_specs(connection: sqlite3.Connection, doc_id: str) -> list[EmbeddingChunkSpec]:
    rows = connection.execute(
        """
        SELECT d.title,d.type,c.section_name,c.content FROM documents d
        JOIN chunks c ON c.document_id=d.id WHERE d.id=? ORDER BY c.chunk_id
    """,
        (doc_id,),
    ).fetchall()
    if not rows:
        return []
    return build_embedding_chunks(rows[0][0], rows[0][1], [(r[2], r[3]) for r in rows])


def chunk_version(connection: sqlite3.Connection, document_id: str) -> int | None:
    # Each document replacement reinserts all chunks, including Title. AUTOINCREMENT
    # keeps this token distinct even across a full delete/rebuild on this index.
    row = connection.execute(
        "SELECT max(chunk_id) FROM chunks WHERE document_id=?", (document_id,)
    ).fetchone()
    return int(row[0]) if row[0] is not None else None


def _upsert_embedding_rows(
    connection: sqlite3.Connection,
    provider: EmbeddingProvider,
    items: Sequence[tuple[str, EmbeddingChunkSpec]],
    packed_vectors: Sequence[tuple[int, bytes]],
    versions: dict[str, int | None],
) -> tuple[set[str], int]:
    profile = embedding_profile(provider)
    embedded_doc_ids: set[str] = set()
    with connection:
        # Inference runs outside the transaction. Lock only while checking the
        # current indexed text and committing vectors that still match.
        if not connection.in_transaction:
            connection.execute("BEGIN IMMEDIATE")
        current = {
            doc_id
            for doc_id in {i[0] for i in items}
            if versions[doc_id] is not None
            and chunk_version(connection, doc_id) == versions[doc_id]
        }
        rows_to_upsert: list[tuple[str, str, int, str, int, str, str, bytes, str]] = []
        for (doc_id, spec), (dims, blob) in zip(items, packed_vectors, strict=True):
            if doc_id not in current:
                continue
            rows_to_upsert.append(
                (
                    doc_id,
                    spec.section_name,
                    spec.chunk_index,
                    provider.model_id,
                    dims,
                    spec.content_hash,
                    spec.chunk_text,
                    blob,
                    profile,
                )
            )
            embedded_doc_ids.add(doc_id)
        if rows_to_upsert:
            connection.executemany(
                """
                INSERT OR REPLACE INTO embeddings(
                    document_id, section_name, chunk_index, model_id,
                    dims, content_hash, chunk_text, vector, profile
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows_to_upsert,
            )
    return embedded_doc_ids, len(rows_to_upsert)


def split_section_text(
    text: str,
    *,
    max_chars: int = EMBEDDING_CHUNK_MAX_CHARS,
    overlap: int = EMBEDDING_CHUNK_OVERLAP_CHARS,
    max_chunks: int = EMBEDDING_MAX_CHUNKS_PER_SECTION,
) -> list[str]:
    """Split a long section into overlapping windows, preferring natural boundaries."""
    cleaned = text.strip()
    if not cleaned:
        return []
    if max_chars <= 0 or max_chunks <= 0:
        return []
    if len(cleaned) <= max_chars:
        return [cleaned]

    effective_overlap = min(max(0, overlap), max(0, max_chars - 1))
    windows: list[str] = []
    start = 0
    length = len(cleaned)
    while start < length and len(windows) < max_chunks:
        end = min(length, start + max_chars)
        if end < length:
            search_start = start + int(max_chars * 0.7)
            best_break = -1
            for sep in ("\n\n", "\n", ". ", " "):
                pos = cleaned.rfind(sep, search_start, end)
                if pos != -1:
                    best_break = pos + len(sep)
                    break
            if best_break > start:
                end = best_break
        chunk = cleaned[start:end].strip()
        if chunk:
            windows.append(chunk)
        if end >= length:
            break
        next_start = end - effective_overlap
        if next_start <= start:
            next_start = end
        start = next_start
    return windows


def build_embedding_chunks(
    title: str,
    doc_type: str,
    chunks: Sequence[tuple[str, str]],
) -> list[EmbeddingChunkSpec]:
    """Build deterministic per-section embedding chunk specs from document chunks."""
    clean_title = title.strip()
    allowed_sections = (
        SEMANTIC_NOTE_SECTIONS if doc_type == "note" else SEMANTIC_PAPER_CARD_SECTIONS
    )
    specs: list[EmbeddingChunkSpec] = []
    for section_name, raw_content in chunks:
        if section_name not in allowed_sections:
            continue
        windows = split_section_text(raw_content)
        for chunk_index, window in enumerate(windows):
            if clean_title:
                embed_text = f"{clean_title}\n{section_name}: {window}"
            else:
                embed_text = f"{section_name}: {window}"
            specs.append(
                EmbeddingChunkSpec(
                    section_name=section_name,
                    chunk_index=chunk_index,
                    embed_text=embed_text,
                    chunk_text=window,
                    content_hash=_content_hash(embed_text),
                )
            )
    if not specs and clean_title:
        specs.append(
            EmbeddingChunkSpec(
                section_name="Title",
                chunk_index=0,
                embed_text=clean_title,
                chunk_text=clean_title,
                content_hash=_content_hash(clean_title),
            )
        )
    return specs


def prune_stale_embeddings(
    connection: sqlite3.Connection,
    document_id: str,
    specs: Sequence[EmbeddingChunkSpec],
) -> None:
    """Delete embedding rows for document_id whose content hash is no longer valid."""
    valid_keys = {(spec.section_name, spec.chunk_index, spec.content_hash) for spec in specs}
    rows = connection.execute(
        """
        SELECT section_name, chunk_index, model_id, content_hash,profile
        FROM embeddings
        WHERE document_id = ?
        """,
        (document_id,),
    ).fetchall()
    stale_params: list[tuple[str, str, int, str, str]] = []
    for row in rows:
        key = (str(row["section_name"]), int(row["chunk_index"]), str(row["content_hash"]))
        if key not in valid_keys:
            stale_params.append(
                (
                    document_id,
                    str(row["section_name"]),
                    int(row["chunk_index"]),
                    str(row["model_id"]),
                    str(row["profile"]),
                )
            )
    if stale_params:
        connection.executemany(
            """
            DELETE FROM embeddings
            WHERE document_id = ? AND section_name = ? AND chunk_index = ?
              AND model_id = ? AND profile=?
            """,
            stale_params,
        )


def sync_document_embeddings(
    connection: sqlite3.Connection,
    provider: EmbeddingProvider,
    document_id: str,
    specs: Sequence[EmbeddingChunkSpec],
    version: int | None,
) -> EmbeddingSyncReport:
    """Embed missing or changed chunks for a single document without holding a write lock."""
    report = EmbeddingSyncReport(
        embedding_backend=provider.backend_name,
        embedding_model=provider.model_id,
    )
    if not specs:
        return report

    existing_rows = connection.execute(
        """
        SELECT section_name, chunk_index, content_hash, dims
        FROM embeddings
        WHERE document_id = ? AND model_id = ? AND profile = ?
        """,
        (document_id, provider.model_id, embedding_profile(provider)),
    ).fetchall()
    existing_map = {(str(row[0]), int(row[1])): (str(row[2]), int(row[3])) for row in existing_rows}
    missing = _find_missing_specs(specs, existing_map, provider.dimensions)
    if not missing:
        return report

    try:
        packed_vectors = _embed_and_pack(provider, missing, error_context="Embedding")
    except EmbeddingError as exc:
        LOGGER.warning("Embedding failed for document %s: %s", document_id, exc)
        report.embedding_errors = 1
        return report

    embedded_doc_ids, chunk_count = _upsert_embedding_rows(
        connection,
        provider,
        [(document_id, spec) for spec in missing],
        packed_vectors,
        {document_id: version},
    )
    report.embedded_documents = len(embedded_doc_ids)
    report.embedded_chunks = chunk_count
    return report


def backfill_embeddings(
    connection: sqlite3.Connection,
    provider: EmbeddingProvider | None,
    *,
    batch_size: int = EMBEDDING_BATCH_SIZE,
) -> EmbeddingSyncReport:
    """Batch-backfill missing or stale embeddings across all indexed documents."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive.")
    if provider is None:
        return EmbeddingSyncReport(embedding_backend="none", embedding_model="")

    report = EmbeddingSyncReport(
        embedding_backend=provider.backend_name,
        embedding_model=provider.model_id,
    )
    doc_rows = connection.execute("""
        SELECT id, type, title, (SELECT max(chunk_id) FROM chunks WHERE document_id=d.id)
        FROM documents d ORDER BY id
    """).fetchall()
    versions = {str(row[0]): row[3] for row in doc_rows}
    chunks_by_doc: dict[str, list[tuple[str, str]]] = {}
    section_placeholders = ", ".join(["?"] * len(_ALL_SEMANTIC_SECTIONS))
    for row in connection.execute(
        f"""
        SELECT document_id, section_name, content
        FROM chunks
        WHERE section_name IN ({section_placeholders})
        ORDER BY chunk_id
        """,
        _ALL_SEMANTIC_SECTIONS,
    ).fetchall():
        chunks_by_doc.setdefault(str(row[0]), []).append((str(row[1]), str(row[2])))

    existing_by_doc: dict[str, dict[tuple[str, int], tuple[str, int]]] = {}
    for row in connection.execute(
        """
        SELECT document_id, section_name, chunk_index, content_hash, dims
        FROM embeddings
        WHERE model_id = ? AND profile = ?
        """,
        (provider.model_id, embedding_profile(provider)),
    ).fetchall():
        existing_by_doc.setdefault(str(row[0]), {})[(str(row[1]), int(row[2]))] = (
            str(row[3]),
            int(row[4]),
        )

    expected_dims = provider.dimensions
    stale_docs: set[str] = set()
    missing_items: list[tuple[str, EmbeddingChunkSpec]] = []

    for doc_row in doc_rows:
        doc_id = str(doc_row[0])
        specs = build_embedding_chunks(
            str(doc_row[2]), str(doc_row[1]), chunks_by_doc.get(doc_id, [])
        )
        valid_keys = {(spec.section_name, spec.chunk_index, spec.content_hash) for spec in specs}
        existing_map = existing_by_doc.get(doc_id, {})
        for (sec_name, chunk_idx), (existing_hash, _) in existing_map.items():
            if (sec_name, chunk_idx, existing_hash) not in valid_keys:
                stale_docs.add(doc_id)
        for spec in _find_missing_specs(specs, existing_map, expected_dims):
            missing_items.append((doc_id, spec))

    if stale_docs:
        with connection:
            if not connection.in_transaction:
                connection.execute("BEGIN IMMEDIATE")
            for stale_id in stale_docs:
                prune_stale_embeddings(connection, stale_id, _current_specs(connection, stale_id))

    if not missing_items:
        return report

    embedded_doc_ids: set[str] = set()
    for start in range(0, len(missing_items), batch_size):
        batch = missing_items[start : start + batch_size]
        try:
            packed_vectors = _embed_and_pack(
                provider,
                [spec for _, spec in batch],
                error_context="Embedding backfill",
            )
        except EmbeddingError as exc:
            LOGGER.warning("Embedding backfill failed at offset %d: %s", start, exc)
            report.embedding_errors += 1
            break

        batch_doc_ids, chunk_count = _upsert_embedding_rows(
            connection,
            provider,
            batch,
            packed_vectors,
            versions,
        )
        embedded_doc_ids.update(batch_doc_ids)
        report.embedded_chunks += chunk_count

    report.embedded_documents = len(embedded_doc_ids)
    return report


def has_embeddings_for_model(
    connection: sqlite3.Connection,
    model_id: str,
    dims: int | None = None,
    profile: str | None = None,
) -> bool:
    sql = "SELECT 1 FROM embeddings WHERE model_id=?"
    params: list[object] = [model_id]
    if dims is not None:
        sql += " AND dims=?"
        params.append(dims)
    if profile is not None:
        sql += " AND profile=?"
        params.append(profile)
    return connection.execute(sql + " LIMIT 1", params).fetchone() is not None


def _score_blobs_against_query(
    blobs: Sequence[bytes],
    query_vector: Sequence[float],
) -> list[float]:
    if not blobs:
        return []
    dims = len(query_vector)
    try:
        import numpy as np

        matrix = np.frombuffer(b"".join(blobs), dtype="<f4").reshape(len(blobs), dims)
        q_arr = np.asarray(query_vector, dtype="<f4")
        scores: Any = matrix @ q_arr
        scores_list: list[float] = scores.tolist()
        return scores_list
    except ImportError:
        return [dot_product(unpack_vector(blob, dims), query_vector) for blob in blobs]


class VectorHit(NamedTuple):
    score: float
    id: str
    rowid: int
    sections: list[str]


def search_vectors(
    connection: sqlite3.Connection,
    query_vector: Sequence[float],
    model_id: str,
    *,
    object_types: list[str] | None = None,
    path_scope: str | None = None,
    top_k: int = 10,
    tags: list[str] | None = None,
    status: str | None = None,
    year: int | None = None,
    year_min: int | None = None,
    year_max: int | None = None,
    min_score: float = 0.0,
    profile: str | None = None,
) -> list[SearchResult]:
    if top_k <= 0:
        return []
    ranked = rank_vectors(
        connection,
        query_vector,
        model_id,
        object_types=object_types,
        path_scope=path_scope,
        tags=tags,
        status=status,
        year=year,
        year_min=year_min,
        year_max=year_max,
        min_score=min_score,
        profile=profile,
    )
    return hydrate_vectors(connection, ranked[:top_k], model_id, len(query_vector), profile)


def rank_vectors(
    connection: sqlite3.Connection,
    query_vector: Sequence[float],
    model_id: str,
    *,
    object_types: list[str] | None = None,
    path_scope: str | None = None,
    tags: list[str] | None = None,
    status: str | None = None,
    year: int | None = None,
    year_min: int | None = None,
    year_max: int | None = None,
    min_score: float = 0.0,
    profile: str | None = None,
) -> list[VectorHit]:
    """Run SQL-prefiltered exact cosine (normalized dot-product) search over embeddings."""
    if not query_vector:
        return []
    dims = len(query_vector)
    filters, filter_params = build_document_filter_clauses(
        object_types=object_types,
        path_scope=path_scope,
        tags=tags,
        status=status,
        year=year,
        year_min=year_min,
        year_max=year_max,
    )
    if filters:
        where_clause = " AND ".join(filters)
        sql = f"""
            SELECT e.document_id, e.section_name, e.rowid, e.vector, e.chunk_index
            FROM embeddings e
            JOIN documents d ON d.id = e.document_id
            WHERE e.model_id = ? AND e.dims = ? AND {where_clause}
        """
    else:
        sql = """
            SELECT e.document_id, e.section_name, e.rowid, e.vector, e.chunk_index
            FROM embeddings e
            WHERE e.model_id = ? AND e.dims = ?
        """
    if profile is not None:
        sql += " AND e.profile=?"
        filter_params.append(profile)
    # Bound peak vector memory even when every document passes the filters.
    cursor = connection.execute(sql, [model_id, dims, *filter_params])
    per_doc_hits: dict[str, dict[str, tuple[float, int, int]]] = {}
    while batch := cursor.fetchmany(2048):
        valid = [
            row
            for row in batch
            if isinstance(row[3], (bytes, bytearray)) and len(row[3]) == dims * 4
        ]
        scores = _score_blobs_against_query([bytes(row[3]) for row in valid], query_vector)
        for row, score in zip(valid, scores, strict=True):
            if math.isfinite(score) and score >= min_score:
                sections = per_doc_hits.setdefault(str(row[0]), {})
                section = str(row[1])
                # Prefer the first chunk on ties, independent of insertion order.
                hit = (score, -int(row[4]), int(row[2]))
                if section not in sections or hit > sections[section]:
                    sections[section] = hit
    if not per_doc_hits:
        return []

    ranked_docs: list[VectorHit] = []
    for doc_id, sections in per_doc_hits.items():
        hits = sorted(
            ((score, section, rowid) for section, (score, _, rowid) in sections.items()),
            key=lambda item: (-item[0], item[1]),
        )
        best_score, _, best_rowid = hits[0]
        section_cutoff = max(min_score, best_score - _SECONDARY_SECTION_MARGIN)
        matched_sections: list[str] = []
        for score, sec, _ in hits:
            if score < section_cutoff:
                break
            if sec not in matched_sections:
                matched_sections.append(sec)
        ranked_docs.append(VectorHit(best_score, doc_id, best_rowid, matched_sections))
    ranked_docs.sort(key=lambda item: (-item[0], item[1]))
    return ranked_docs


def hydrate_vectors(
    connection: sqlite3.Connection,
    top_docs: Sequence[VectorHit],
    model_id: str,
    dims: int,
    profile: str | None,
) -> list[SearchResult]:

    # Fetch only the winning window, not every chunk in each matching paper.
    metadata: dict[tuple[str, int], sqlite3.Row] = {}
    for start in range(0, len(top_docs), _SQL_IN_BATCH_SIZE):
        rowids = [item.rowid for item in top_docs[start : start + _SQL_IN_BATCH_SIZE]]
        placeholders = ", ".join("?" for _ in rowids)
        for row in connection.execute(
            f"""
            SELECT d.id,e.rowid,d.type,d.title,d.path,d.tags,e.chunk_text
            FROM embeddings e JOIN documents d ON d.id=e.document_id
            WHERE e.model_id=? AND e.dims=? AND (? IS NULL OR e.profile=?)
                AND e.rowid IN ({placeholders})
        """,
            [model_id, dims, profile, profile, *rowids],
        ):
            metadata[(str(row[0]), int(row[1]))] = row

    results: list[SearchResult] = []
    for best_score, doc_id, best_rowid, matched_sections in top_docs:
        meta = metadata.get((doc_id, best_rowid))
        if meta is None:
            continue
        doc_type, title, path, tags_encoded, snippet_text = meta[2:]
        results.append(
            SearchResult(
                id=doc_id,
                type=doc_type,
                title=title,
                path=path,
                score=float(best_score),
                matched_sections=matched_sections,
                snippet=_make_snippet(snippet_text),
                tags=decode_tags(tags_encoded),
            )
        )
    return results

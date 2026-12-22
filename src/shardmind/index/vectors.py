"""Per-section embedding chunking, content-hash sync, and vector similarity search."""

from __future__ import annotations

import hashlib
import logging
import math
import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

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


def _upsert_embedding_rows(
    connection: sqlite3.Connection,
    model_id: str,
    items: Sequence[tuple[str, EmbeddingChunkSpec]],
    packed_vectors: Sequence[tuple[int, bytes]],
) -> tuple[set[str], int]:
    candidate_doc_ids = sorted({doc_id for doc_id, _ in items})
    live_docs: set[str] = set()
    embedded_doc_ids: set[str] = set()
    with connection:
        for start in range(0, len(candidate_doc_ids), _SQL_IN_BATCH_SIZE):
            id_batch = candidate_doc_ids[start : start + _SQL_IN_BATCH_SIZE]
            placeholders = ", ".join(["?"] * len(id_batch))
            live_docs.update(
                str(row[0])
                for row in connection.execute(
                    f"SELECT id FROM documents WHERE id IN ({placeholders})",
                    id_batch,
                ).fetchall()
            )
        rows_to_upsert: list[tuple[str, str, int, str, int, str, str, bytes]] = []
        for (doc_id, spec), (dims, blob) in zip(items, packed_vectors, strict=True):
            if doc_id not in live_docs:
                continue
            rows_to_upsert.append(
                (
                    doc_id,
                    spec.section_name,
                    spec.chunk_index,
                    model_id,
                    dims,
                    spec.content_hash,
                    spec.chunk_text,
                    blob,
                )
            )
            embedded_doc_ids.add(doc_id)
        if rows_to_upsert:
            connection.executemany(
                """
                INSERT OR REPLACE INTO embeddings(
                    document_id, section_name, chunk_index, model_id,
                    dims, content_hash, chunk_text, vector
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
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
        SELECT section_name, chunk_index, model_id, content_hash
        FROM embeddings
        WHERE document_id = ?
        """,
        (document_id,),
    ).fetchall()
    stale_params: list[tuple[str, str, int, str]] = []
    for row in rows:
        key = (str(row["section_name"]), int(row["chunk_index"]), str(row["content_hash"]))
        if key not in valid_keys:
            stale_params.append(
                (
                    document_id,
                    str(row["section_name"]),
                    int(row["chunk_index"]),
                    str(row["model_id"]),
                )
            )
    if stale_params:
        connection.executemany(
            """
            DELETE FROM embeddings
            WHERE document_id = ? AND section_name = ? AND chunk_index = ? AND model_id = ?
            """,
            stale_params,
        )


def sync_document_embeddings(
    connection: sqlite3.Connection,
    provider: EmbeddingProvider,
    document_id: str,
    specs: Sequence[EmbeddingChunkSpec],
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
        WHERE document_id = ? AND model_id = ?
        """,
        (document_id, provider.model_id),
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
        provider.model_id,
        [(document_id, spec) for spec in missing],
        packed_vectors,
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
    doc_rows = connection.execute("SELECT id, type, title FROM documents ORDER BY id").fetchall()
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
        WHERE model_id = ?
        """,
        (provider.model_id,),
    ).fetchall():
        existing_by_doc.setdefault(str(row[0]), {})[(str(row[1]), int(row[2]))] = (
            str(row[3]),
            int(row[4]),
        )

    expected_dims = provider.dimensions
    stale_deletes: list[tuple[str, str, int, str]] = []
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
                stale_deletes.append((doc_id, sec_name, chunk_idx, provider.model_id))
        for spec in _find_missing_specs(specs, existing_map, expected_dims):
            missing_items.append((doc_id, spec))

    if stale_deletes:
        with connection:
            connection.executemany(
                """
                DELETE FROM embeddings
                WHERE document_id = ? AND section_name = ? AND chunk_index = ? AND model_id = ?
                """,
                stale_deletes,
            )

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
            provider.model_id,
            batch,
            packed_vectors,
        )
        embedded_doc_ids.update(batch_doc_ids)
        report.embedded_chunks += chunk_count

    report.embedded_documents = len(embedded_doc_ids)
    return report


def has_embeddings_for_model(
    connection: sqlite3.Connection,
    model_id: str,
    dims: int | None = None,
) -> bool:
    """Return True if at least one embedding row exists for model_id (and dims when given)."""
    if dims is not None:
        row = connection.execute(
            "SELECT 1 FROM embeddings WHERE model_id = ? AND dims = ? LIMIT 1",
            (model_id, dims),
        ).fetchone()
    else:
        row = connection.execute(
            "SELECT 1 FROM embeddings WHERE model_id = ? LIMIT 1",
            (model_id,),
        ).fetchone()
    return row is not None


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
) -> list[SearchResult]:
    """Run SQL-prefiltered exact cosine (normalized dot-product) search over embeddings."""
    if not query_vector or top_k <= 0:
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
            SELECT e.document_id, e.section_name, e.chunk_index, e.vector
            FROM embeddings e
            JOIN documents d ON d.id = e.document_id
            WHERE e.model_id = ? AND e.dims = ? AND {where_clause}
        """
    else:
        sql = """
            SELECT e.document_id, e.section_name, e.chunk_index, e.vector
            FROM embeddings e
            WHERE e.model_id = ? AND e.dims = ?
        """
    rows = connection.execute(sql, [model_id, dims, *filter_params]).fetchall()
    if not rows:
        return []

    expected_bytes = dims * 4
    valid_meta: list[tuple[str, str, int]] = []
    valid_blobs: list[bytes] = []
    for row in rows:
        blob = row[3]
        if type(blob) is bytes and len(blob) == expected_bytes:
            valid_meta.append((str(row[0]), str(row[1]), int(row[2])))
            valid_blobs.append(blob)
        elif isinstance(blob, bytearray) and len(blob) == expected_bytes:
            valid_meta.append((str(row[0]), str(row[1]), int(row[2])))
            valid_blobs.append(bytes(blob))
    if not valid_meta:
        return []

    scores = _score_blobs_against_query(valid_blobs, query_vector)

    per_doc_hits: dict[str, list[tuple[float, str, int]]] = {}
    for (doc_id, sec_name, chunk_idx), score in zip(valid_meta, scores, strict=True):
        if not math.isfinite(score) or score < min_score:
            continue
        per_doc_hits.setdefault(doc_id, []).append((score, sec_name, chunk_idx))
    if not per_doc_hits:
        return []

    ranked_docs: list[tuple[float, str, str, int, list[str]]] = []
    for doc_id, hits in per_doc_hits.items():
        hits.sort(key=lambda item: (-item[0], item[1], item[2]))
        best_score, best_section, best_chunk_idx = hits[0]
        section_cutoff = max(min_score, best_score - _SECONDARY_SECTION_MARGIN)
        matched_sections: list[str] = []
        for score, sec, _ in hits:
            if score < section_cutoff:
                break
            if sec not in matched_sections:
                matched_sections.append(sec)
        ranked_docs.append((best_score, doc_id, best_section, best_chunk_idx, matched_sections))
    ranked_docs.sort(key=lambda item: (-item[0], item[1]))
    top_docs = ranked_docs[:top_k]

    top_doc_ids = [item[1] for item in top_docs]
    doc_meta: dict[str, tuple[str, str, str, str]] = {}
    chunk_texts: dict[tuple[str, str, int], str] = {}
    for start in range(0, len(top_doc_ids), _SQL_IN_BATCH_SIZE):
        id_batch = top_doc_ids[start : start + _SQL_IN_BATCH_SIZE]
        placeholders = ", ".join(["?"] * len(id_batch))
        for row in connection.execute(
            f"SELECT id, type, title, path, tags FROM documents WHERE id IN ({placeholders})",
            id_batch,
        ).fetchall():
            doc_meta[str(row[0])] = (str(row[1]), str(row[2]), str(row[3]), str(row[4]))
        for row in connection.execute(
            f"""
            SELECT document_id, section_name, chunk_index, chunk_text
            FROM embeddings
            WHERE model_id = ? AND dims = ? AND document_id IN ({placeholders})
            """,
            [model_id, dims, *id_batch],
        ).fetchall():
            chunk_texts[(str(row[0]), str(row[1]), int(row[2]))] = str(row[3])

    results: list[SearchResult] = []
    for best_score, doc_id, best_section, best_chunk_idx, matched_sections in top_docs:
        meta = doc_meta.get(doc_id)
        if meta is None:
            continue
        doc_type, title, path, tags_encoded = meta
        snippet_text = chunk_texts.get((doc_id, best_section, best_chunk_idx), "")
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

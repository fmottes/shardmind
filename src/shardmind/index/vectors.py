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
    normalize_vector,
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
EMBEDDING_CHUNK_MAX_CHARS = 1500
EMBEDDING_CHUNK_OVERLAP_CHARS = 200
EMBEDDING_MAX_CHUNKS_PER_SECTION = 32
EMBEDDING_BATCH_SIZE = 64
_SNIPPET_MAX_CHARS = 240
_SECONDARY_SECTION_MARGIN = 0.05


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


def _prepare_packed_vectors(vectors: Sequence[Sequence[float]]) -> list[tuple[int, bytes]]:
    packed: list[tuple[int, bytes]] = []
    expected_dims: int | None = None
    for vector in vectors:
        normalized = normalize_vector(vector)
        dims = len(normalized)
        if expected_dims is None:
            expected_dims = dims
        elif dims != expected_dims:
            raise EmbeddingError(
                f"Embedding vector length mismatch: expected {expected_dims}, got {dims}."
            )
        packed.append((dims, pack_vector(normalized)))
    return packed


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
    existing_map = {
        (str(row["section_name"]), int(row["chunk_index"])): (
            str(row["content_hash"]),
            int(row["dims"]),
        )
        for row in existing_rows
    }
    expected_dims = provider.dimensions
    missing: list[EmbeddingChunkSpec] = []
    for spec in specs:
        key = (spec.section_name, spec.chunk_index)
        existing = existing_map.get(key)
        if existing is None:
            missing.append(spec)
            continue
        existing_hash, existing_dims = existing
        if existing_hash != spec.content_hash:
            missing.append(spec)
        elif expected_dims is not None and existing_dims != expected_dims:
            missing.append(spec)

    if not missing:
        return report

    try:
        vectors = provider.embed_documents([spec.embed_text for spec in missing])
        if len(vectors) != len(missing):
            raise EmbeddingError(
                f"Embedding count mismatch: expected {len(missing)}, got {len(vectors)}."
            )
        packed_vectors = _prepare_packed_vectors(vectors)
    except EmbeddingError as exc:
        LOGGER.warning("Embedding failed for document %s: %s", document_id, exc)
        report.embedding_errors = 1
        return report

    rows_to_upsert: list[tuple[str, str, int, str, int, str, str, bytes]] = []
    for spec, (dims, blob) in zip(missing, packed_vectors, strict=True):
        rows_to_upsert.append(
            (
                document_id,
                spec.section_name,
                spec.chunk_index,
                provider.model_id,
                dims,
                spec.content_hash,
                spec.chunk_text,
                blob,
            )
        )

    with connection:
        still_exists = connection.execute(
            "SELECT 1 FROM documents WHERE id = ?",
            (document_id,),
        ).fetchone()
        if still_exists is None:
            return report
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
    report.embedded_documents = 1
    report.embedded_chunks = len(rows_to_upsert)
    return report


def backfill_embeddings(
    connection: sqlite3.Connection,
    provider: EmbeddingProvider | None,
    *,
    batch_size: int = EMBEDDING_BATCH_SIZE,
) -> EmbeddingSyncReport:
    """Batch-backfill missing or stale embeddings across all indexed documents."""
    if provider is None:
        return EmbeddingSyncReport(embedding_backend="none", embedding_model="")

    report = EmbeddingSyncReport(
        embedding_backend=provider.backend_name,
        embedding_model=provider.model_id,
    )
    doc_rows = connection.execute("SELECT id, type, title FROM documents ORDER BY id").fetchall()
    chunks_by_doc: dict[str, list[tuple[str, str]]] = {}
    for row in connection.execute(
        "SELECT document_id, section_name, content FROM chunks ORDER BY chunk_id"
    ).fetchall():
        chunks_by_doc.setdefault(str(row["document_id"]), []).append(
            (str(row["section_name"]), str(row["content"]))
        )

    existing_by_doc: dict[str, dict[tuple[str, int], tuple[str, int]]] = {}
    for row in connection.execute(
        """
        SELECT document_id, section_name, chunk_index, content_hash, dims
        FROM embeddings
        WHERE model_id = ?
        """,
        (provider.model_id,),
    ).fetchall():
        doc_id = str(row["document_id"])
        existing_by_doc.setdefault(doc_id, {})[
            (str(row["section_name"]), int(row["chunk_index"]))
        ] = (str(row["content_hash"]), int(row["dims"]))

    expected_dims = provider.dimensions
    stale_deletes: list[tuple[str, str, int, str]] = []
    missing_items: list[tuple[str, EmbeddingChunkSpec]] = []

    for doc_row in doc_rows:
        doc_id = str(doc_row["id"])
        doc_type = str(doc_row["type"])
        title = str(doc_row["title"])
        specs = build_embedding_chunks(title, doc_type, chunks_by_doc.get(doc_id, []))
        valid_keys = {(spec.section_name, spec.chunk_index, spec.content_hash) for spec in specs}
        existing_map = existing_by_doc.get(doc_id, {})
        for (sec_name, chunk_idx), (existing_hash, _) in existing_map.items():
            if (sec_name, chunk_idx, existing_hash) not in valid_keys:
                stale_deletes.append((doc_id, sec_name, chunk_idx, provider.model_id))
        for spec in specs:
            existing = existing_map.get((spec.section_name, spec.chunk_index))
            if existing is None:
                missing_items.append((doc_id, spec))
                continue
            existing_hash, existing_dims = existing
            if existing_hash != spec.content_hash:
                missing_items.append((doc_id, spec))
            elif expected_dims is not None and existing_dims != expected_dims:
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
            vectors = provider.embed_documents([spec.embed_text for _, spec in batch])
            if len(vectors) != len(batch):
                raise EmbeddingError(
                    f"Embedding backfill count mismatch: expected {len(batch)}, got {len(vectors)}."
                )
            packed_vectors = _prepare_packed_vectors(vectors)
        except EmbeddingError as exc:
            LOGGER.warning("Embedding backfill failed at offset %d: %s", start, exc)
            report.embedding_errors += 1
            break

        batch_doc_ids = sorted({doc_id for doc_id, _ in batch})
        placeholders = ", ".join(["?"] * len(batch_doc_ids))
        with connection:
            live_docs = {
                str(row["id"])
                for row in connection.execute(
                    f"SELECT id FROM documents WHERE id IN ({placeholders})",
                    batch_doc_ids,
                ).fetchall()
            }
            rows_to_upsert: list[tuple[str, str, int, str, int, str, str, bytes]] = []
            for (doc_id, spec), (dims, blob) in zip(batch, packed_vectors, strict=True):
                if doc_id not in live_docs:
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
                report.embedded_chunks += len(rows_to_upsert)

    report.embedded_documents = len(embedded_doc_ids)
    return report


def has_embeddings_for_model(connection: sqlite3.Connection, model_id: str) -> bool:
    """Return True if at least one embedding row exists for model_id."""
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
        return [float(val) for val in scores.tolist()]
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
    where_clause = f"AND {' AND '.join(filters)}" if filters else ""
    sql = f"""
        SELECT
            d.id,
            d.type,
            d.title,
            d.path,
            d.tags,
            e.section_name,
            e.chunk_index,
            e.chunk_text,
            e.vector
        FROM embeddings e
        JOIN documents d ON d.id = e.document_id
        WHERE e.model_id = ? AND e.dims = ?
        {where_clause}
    """
    rows = connection.execute(sql, [model_id, dims, *filter_params]).fetchall()
    if not rows:
        return []

    expected_bytes = dims * 4
    valid_rows: list[sqlite3.Row] = []
    valid_blobs: list[bytes] = []
    for row in rows:
        blob = row["vector"]
        if isinstance(blob, (bytes, bytearray)) and len(blob) == expected_bytes:
            valid_rows.append(row)
            valid_blobs.append(bytes(blob))
    if not valid_rows:
        return []

    scores = _score_blobs_against_query(valid_blobs, query_vector)

    per_doc_hits: dict[str, list[tuple[float, sqlite3.Row]]] = {}
    for row, score in zip(valid_rows, scores, strict=True):
        if not math.isfinite(score) or score < min_score:
            continue
        doc_id = str(row["id"])
        per_doc_hits.setdefault(doc_id, []).append((score, row))

    results: list[SearchResult] = []
    for doc_id, hits in per_doc_hits.items():
        hits.sort(
            key=lambda item: (
                -item[0],
                str(item[1]["section_name"]),
                int(item[1]["chunk_index"]),
            )
        )
        best_score, best_row = hits[0]
        section_cutoff = max(min_score, best_score - _SECONDARY_SECTION_MARGIN)
        matched_sections: list[str] = []
        for score, hit_row in hits:
            if score < section_cutoff:
                continue
            sec = str(hit_row["section_name"])
            if sec not in matched_sections:
                matched_sections.append(sec)
        results.append(
            SearchResult(
                id=doc_id,
                type=str(best_row["type"]),
                title=str(best_row["title"]),
                path=str(best_row["path"]),
                score=float(best_score),
                matched_sections=matched_sections,
                snippet=_make_snippet(str(best_row["chunk_text"])),
                tags=decode_tags(str(best_row["tags"])),
            )
        )
    results.sort(key=lambda item: (-item.score, item.id))
    return results[:top_k]

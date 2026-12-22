"""SQLite-backed typed-object index."""

from __future__ import annotations

import logging
import sqlite3
from collections import OrderedDict
from collections.abc import Sequence
from pathlib import Path, PurePosixPath
from typing import Literal

from shardmind.embeddings.base import (
    EmbeddingError,
    EmbeddingProvider,
    EmbeddingUnavailableError,
    default_min_semantic_score,
)
from shardmind.errors import EmbeddingsUnavailableError
from shardmind.index.graph import (
    fold_text,
    links_for_object,
)
from shardmind.index.graph import (
    get_ego_graph as _get_ego_graph,
)
from shardmind.index.graph import (
    get_incoming_links as _get_incoming_links,
)
from shardmind.index.graph import (
    get_outgoing_links as _get_outgoing_links,
)
from shardmind.index.graph import (
    get_same_stem_documents as _get_same_stem_documents,
)
from shardmind.index.graph import (
    live_incoming_sections_for_record as _live_incoming_sections_for_record,
)
from shardmind.index.schema import SCHEMA_VERSION, initialize_schema
from shardmind.index.search import (
    encode_tags,
    fuse_hybrid_results,
    path_scope_clause,
    search_documents,
)
from shardmind.index.vectors import (
    EmbeddingChunkSpec,
    EmbeddingSyncReport,
    build_embedding_chunks,
    has_embeddings_for_model,
    prune_stale_embeddings,
    search_vectors,
    sync_document_embeddings,
)
from shardmind.index.vectors import (
    backfill_embeddings as _backfill_embeddings,
)
from shardmind.models import Note, ObjectRecord, PaperCard, SearchResult
from shardmind.paper_cards import PAPER_CARD_SECTION_LABELS
from shardmind.vault.ids import slugify

LOGGER = logging.getLogger(__name__)
SearchMode = Literal["hybrid", "lexical", "semantic"]
_QUERY_VECTOR_CACHE_MAX = 32

__all__ = ["SCHEMA_VERSION", "IndexService", "SearchMode"]


class IndexService:
    def __init__(
        self,
        sqlite_path: Path,
        *,
        embedding_provider: EmbeddingProvider | None = None,
        min_semantic_score: float | None = None,
    ):
        self.sqlite_path = sqlite_path
        self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        self.embedding_provider = embedding_provider
        self.min_semantic_score = min_semantic_score
        self._query_vector_cache: OrderedDict[tuple[int, str, str], list[float]] = OrderedDict()
        self.needs_rebuild: bool = False
        self.connection: sqlite3.Connection | None = self._connect()
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.sqlite_path)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute("PRAGMA busy_timeout = 5000")
        return connection

    def close(self) -> None:
        self._query_vector_cache.clear()
        if self.embedding_provider is not None:
            self.embedding_provider.close()
        if self.connection is None:
            return
        self.connection.close()
        self.connection = None

    def _initialize(self) -> None:
        self.needs_rebuild = initialize_schema(self._require_connection())

    def reindex_note(
        self,
        note: Note,
        path: str,
        *,
        mtime_ns: int = 0,
        size: int = 0,
        embed: bool = True,
    ) -> None:
        self.reindex_object(note, path, mtime_ns=mtime_ns, size=size, embed=embed)

    def reindex_object(
        self,
        record: ObjectRecord,
        path: str,
        *,
        mtime_ns: int = 0,
        size: int = 0,
        embed: bool = True,
    ) -> None:
        tags = list(record.tags)
        chunks = self._chunks_for_object(record)
        links = links_for_object(record)
        metadata = self._document_metadata(record)
        embedding_specs = build_embedding_chunks(record.title, record.type, chunks)
        connection = self._require_connection()
        with connection:
            self._upsert_object(
                connection,
                record,
                path,
                tags,
                chunks,
                metadata,
                links=links,
                mtime_ns=mtime_ns,
                size=size,
                preserve_embeddings=True,
                embedding_specs=embedding_specs,
            )
        if embed and self.embedding_provider is not None:
            sync_document_embeddings(
                connection,
                self.embedding_provider,
                record.id,
                embedding_specs,
            )

    def rebuild(
        self,
        records: Sequence[tuple[ObjectRecord, str] | tuple[ObjectRecord, str, int, int]],
        *,
        embed: bool = True,
    ) -> list[str]:
        connection = self._require_connection()
        seen_ids: set[str] = set()
        seen_citekeys: set[str] = set()
        skipped_duplicate_paths: list[str] = []
        with connection:
            connection.execute("DELETE FROM documents")
            for item in records:
                if len(item) == 2:
                    record, path = item
                    mtime_ns = 0
                    size = 0
                else:
                    record, path, mtime_ns, size = item
                if record.id in seen_ids:
                    skipped_duplicate_paths.append(path)
                    continue
                if isinstance(record, PaperCard) and record.citekey:
                    if record.citekey in seen_citekeys:
                        skipped_duplicate_paths.append(path)
                        continue
                    seen_citekeys.add(record.citekey)
                tags = list(record.tags)
                chunks = self._chunks_for_object(record)
                links = links_for_object(record)
                metadata = self._document_metadata(record)
                seen_ids.add(record.id)
                self._upsert_object(
                    connection,
                    record,
                    path,
                    tags,
                    chunks,
                    metadata,
                    links=links,
                    mtime_ns=mtime_ns,
                    size=size,
                    clear_existing=False,
                )
        self.needs_rebuild = False
        if embed and self.embedding_provider is not None:
            self.backfill_embeddings()
        return skipped_duplicate_paths

    def backfill_embeddings(self) -> EmbeddingSyncReport:
        return _backfill_embeddings(self._require_connection(), self.embedding_provider)

    def remove_object(self, document_id: str) -> None:
        connection = self._require_connection()
        with connection:
            self._delete_object_rows(connection, document_id)
            connection.execute("DELETE FROM documents WHERE id = ?", (document_id,))

    def get_path(self, document_id: str) -> str | None:
        row = (
            self._require_connection()
            .execute(
                "SELECT path FROM documents WHERE id = ?",
                (document_id,),
            )
            .fetchone()
        )
        if row is None:
            return None
        return str(row["path"])

    def get_document_stat(self, document_id: str) -> tuple[str, int, int] | None:
        row = (
            self._require_connection()
            .execute(
                "SELECT path, mtime_ns, size FROM documents WHERE id = ?",
                (document_id,),
            )
            .fetchone()
        )
        if row is None:
            return None
        return (str(row["path"]), int(row["mtime_ns"]), int(row["size"]))

    def get_id_by_path(self, path: str) -> str | None:
        row = (
            self._require_connection()
            .execute(
                "SELECT id FROM documents WHERE path = ?",
                (path,),
            )
            .fetchone()
        )
        if row is None:
            return None
        return str(row["id"])

    def get_all_document_stats(self) -> dict[str, tuple[str, int, int]]:
        rows = (
            self._require_connection()
            .execute("SELECT id, path, mtime_ns, size FROM documents")
            .fetchall()
        )
        return {
            str(row["path"]): (str(row["id"]), int(row["mtime_ns"]), int(row["size"]))
            for row in rows
        }

    def find_duplicate_paper_cards(
        self,
        *,
        normalized_title: str = "",
        url: str = "",
        citekey: str = "",
        exclude_id: str | None = None,
    ) -> list[str]:
        clauses: list[str] = []
        params: list[object] = []
        if normalized_title:
            clauses.append("normalized_title = ?")
            params.append(normalized_title)
        if url:
            clauses.append("url = ?")
            params.append(url)
        if citekey:
            clauses.append("citekey = ?")
            params.append(citekey)
        if not clauses:
            return []
        exclude_clause = ""
        if exclude_id is not None:
            exclude_clause = "AND id != ?"
            params.append(exclude_id)
        rows = (
            self._require_connection()
            .execute(
                f"""
                SELECT id
                FROM documents
                WHERE type = 'paper-card' AND ({" OR ".join(clauses)})
                {exclude_clause}
                ORDER BY updated_at DESC
                """,
                params,
            )
            .fetchall()
        )
        return [str(row["id"]) for row in rows]

    def find_duplicate_paper_card(
        self,
        *,
        normalized_title: str = "",
        url: str = "",
        citekey: str = "",
        exclude_id: str | None = None,
    ) -> str | None:
        matches = self.find_duplicate_paper_cards(
            normalized_title=normalized_title,
            url=url,
            citekey=citekey,
            exclude_id=exclude_id,
        )
        return matches[0] if matches else None

    def list_objects(
        self,
        object_type: str | None = None,
        path_scope: str | None = None,
        limit: int = 50,
        *,
        offset: int = 0,
        status: str | None = None,
        year: int | None = None,
        year_min: int | None = None,
        year_max: int | None = None,
    ) -> list[dict[str, object]]:
        clauses: list[str] = []
        params: list[object] = []
        if object_type:
            clauses.append("type = ?")
            params.append(object_type)
        if path_scope:
            scoped = path_scope_clause(path_scope)
            if scoped is not None:
                clause, scope_params = scoped
                clauses.append(clause)
                params.extend(scope_params)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if year is not None:
            clauses.append("year = ?")
            params.append(year)
        if year_min is not None:
            clauses.append("year >= ?")
            params.append(year_min)
        if year_max is not None:
            clauses.append("year <= ?")
            params.append(year_max)
        where_clause = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"""
            SELECT id, type, title, path, updated_at, status, year, mtime_ns, size
            FROM documents
            {where_clause}
            ORDER BY updated_at DESC
            LIMIT ? OFFSET ?
        """
        params.extend([limit, offset])
        rows = self._require_connection().execute(query, params).fetchall()
        return [dict(row) for row in rows]

    def list_tags(
        self,
        object_type: str | None = None,
        path_scope: str | None = None,
        limit: int = 200,
    ) -> list[str]:
        clauses: list[str] = []
        params: list[object] = []
        if object_type:
            clauses.append("d.type = ?")
            params.append(object_type)
        if path_scope:
            scoped = path_scope_clause(path_scope, column="d.path")
            if scoped is not None:
                clause, scope_params = scoped
                clauses.append(clause)
                params.extend(scope_params)
        where_clause = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"""
            SELECT DISTINCT t.tag AS tag
            FROM tags t
            JOIN documents d ON d.id = t.document_id
            {where_clause}
            ORDER BY t.tag COLLATE NOCASE, t.tag
            LIMIT ?
        """
        params.append(limit)
        rows = self._require_connection().execute(query, params).fetchall()
        return [str(row["tag"]) for row in rows]

    def list_tag_counts(
        self,
        object_type: str | None = None,
        path_scope: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, object]]:
        clauses: list[str] = []
        params: list[object] = []
        if object_type:
            clauses.append("d.type = ?")
            params.append(object_type)
        if path_scope:
            scoped = path_scope_clause(path_scope, column="d.path")
            if scoped is not None:
                clause, scope_params = scoped
                clauses.append(clause)
                params.extend(scope_params)
        where_clause = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"""
            SELECT t.tag AS tag, COUNT(DISTINCT t.document_id) AS count
            FROM tags t
            JOIN documents d ON d.id = t.document_id
            {where_clause}
            GROUP BY t.tag
            ORDER BY t.tag COLLATE NOCASE, t.tag
            LIMIT ?
        """
        params.append(limit)
        rows = self._require_connection().execute(query, params).fetchall()
        return [{"tag": str(row["tag"]), "count": int(row["count"])} for row in rows]

    def list_tag_references(
        self,
        object_type: str | None = None,
        path_scope: str | None = None,
    ) -> list[dict[str, object]]:
        clauses: list[str] = []
        params: list[object] = []
        if object_type:
            clauses.append("d.type = ?")
            params.append(object_type)
        if path_scope:
            scoped = path_scope_clause(path_scope, column="d.path")
            if scoped is not None:
                clause, scope_params = scoped
                clauses.append(clause)
                params.extend(scope_params)
        where_clause = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"""
            SELECT
                t.tag AS tag,
                d.id AS id,
                d.path AS path,
                d.mtime_ns AS mtime_ns,
                d.size AS size
            FROM tags t
            JOIN documents d ON d.id = t.document_id
            {where_clause}
            ORDER BY t.tag COLLATE NOCASE, t.tag, d.updated_at DESC
        """
        rows = self._require_connection().execute(query, params).fetchall()
        return [dict(row) for row in rows]

    def effective_min_semantic_score(self) -> float:
        if self.min_semantic_score is not None:
            return self.min_semantic_score
        if self.embedding_provider is None:
            return 0.0
        return default_min_semantic_score(
            self.embedding_provider.model_id,
            self.embedding_provider.backend_name,
        )

    def _embed_query_cached(self, query: str) -> list[float]:
        if self.embedding_provider is None:
            raise EmbeddingUnavailableError("Embedding provider is not configured.")
        cache_key = (id(self.embedding_provider), self.embedding_provider.model_id, query)
        cached = self._query_vector_cache.get(cache_key)
        if cached is not None:
            self._query_vector_cache.move_to_end(cache_key)
            return cached
        vector = self.embedding_provider.embed_query(query)
        self._query_vector_cache[cache_key] = vector
        if len(self._query_vector_cache) > _QUERY_VECTOR_CACHE_MAX:
            self._query_vector_cache.popitem(last=False)
        return vector

    def search_with_mode(
        self,
        query: str,
        object_types: list[str] | None = None,
        path_scope: str | None = None,
        top_k: int = 10,
        tags: list[str] | None = None,
        *,
        status: str | None = None,
        year: int | None = None,
        year_min: int | None = None,
        year_max: int | None = None,
        offset: int = 0,
        search_mode: SearchMode | None = None,
    ) -> tuple[list[SearchResult], SearchMode]:
        connection = self._require_connection()
        requested: SearchMode = search_mode or "hybrid"
        if requested == "lexical":
            results = search_documents(
                connection,
                query,
                object_types=object_types,
                path_scope=path_scope,
                top_k=top_k,
                tags=tags,
                status=status,
                year=year,
                year_min=year_min,
                year_max=year_max,
                offset=offset,
            )
            return results, "lexical"

        if requested == "semantic":
            if self.embedding_provider is None:
                raise EmbeddingsUnavailableError(
                    "Semantic search requires an active embedding backend "
                    "(set SHARDMIND_EMBEDDING_BACKEND)."
                )
            if not query.strip():
                return [], "semantic"
            try:
                query_vector = self._embed_query_cached(query)
            except EmbeddingError as exc:
                raise EmbeddingsUnavailableError(f"Semantic search unavailable: {exc}") from exc
            candidate_k = max(50, top_k + offset)
            sem_hits = search_vectors(
                connection,
                query_vector,
                self.embedding_provider.model_id,
                object_types=object_types,
                path_scope=path_scope,
                top_k=candidate_k,
                tags=tags,
                status=status,
                year=year,
                year_min=year_min,
                year_max=year_max,
                min_score=self.effective_min_semantic_score(),
            )
            return sem_hits[offset : offset + top_k], "semantic"

        if self.embedding_provider is None:
            results = search_documents(
                connection,
                query,
                object_types=object_types,
                path_scope=path_scope,
                top_k=top_k,
                tags=tags,
                status=status,
                year=year,
                year_min=year_min,
                year_max=year_max,
                offset=offset,
            )
            return results, "lexical"

        if not query.strip():
            return [], "hybrid"

        if not has_embeddings_for_model(connection, self.embedding_provider.model_id):
            results = search_documents(
                connection,
                query,
                object_types=object_types,
                path_scope=path_scope,
                top_k=top_k,
                tags=tags,
                status=status,
                year=year,
                year_min=year_min,
                year_max=year_max,
                offset=offset,
            )
            return results, "lexical"

        candidate_k = max(top_k + offset, min(500, (top_k + offset) * 3))
        lexical_hits = search_documents(
            connection,
            query,
            object_types=object_types,
            path_scope=path_scope,
            top_k=candidate_k,
            tags=tags,
            status=status,
            year=year,
            year_min=year_min,
            year_max=year_max,
            offset=0,
        )
        try:
            query_vector = self._embed_query_cached(query)
            semantic_hits = search_vectors(
                connection,
                query_vector,
                self.embedding_provider.model_id,
                object_types=object_types,
                path_scope=path_scope,
                top_k=candidate_k,
                tags=tags,
                status=status,
                year=year,
                year_min=year_min,
                year_max=year_max,
                min_score=self.effective_min_semantic_score(),
            )
        except EmbeddingError as exc:
            LOGGER.warning("Semantic search unavailable; falling back to lexical: %s", exc)
            return lexical_hits[offset : offset + top_k], "lexical"

        if lexical_hits and semantic_hits:
            fused = fuse_hybrid_results(lexical_hits, semantic_hits)
            return fused[offset : offset + top_k], "hybrid"
        if lexical_hits:
            return lexical_hits[offset : offset + top_k], "hybrid"
        if semantic_hits:
            return semantic_hits[offset : offset + top_k], "hybrid"
        return [], "hybrid"

    def search(
        self,
        query: str,
        object_types: list[str] | None = None,
        path_scope: str | None = None,
        top_k: int = 10,
        tags: list[str] | None = None,
        *,
        status: str | None = None,
        year: int | None = None,
        year_min: int | None = None,
        year_max: int | None = None,
        offset: int = 0,
        search_mode: SearchMode | None = None,
    ) -> list[SearchResult]:
        results, _ = self.search_with_mode(
            query,
            object_types=object_types,
            path_scope=path_scope,
            top_k=top_k,
            tags=tags,
            status=status,
            year=year,
            year_min=year_min,
            year_max=year_max,
            offset=offset,
            search_mode=search_mode,
        )
        return results

    def get_outgoing_links(
        self,
        document_id: str,
        *,
        object_types: Sequence[str] | None = None,
        limit: int | None = None,
    ) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
        return _get_outgoing_links(
            self._require_connection(),
            document_id,
            object_types=object_types,
            limit=limit,
        )

    def get_incoming_links(
        self,
        document_id: str,
        *,
        object_types: Sequence[str] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, object]]:
        return _get_incoming_links(
            self._require_connection(),
            document_id,
            object_types=object_types,
            limit=limit,
        )

    def get_same_stem_documents(self, document_id: str) -> list[dict[str, object]]:
        return _get_same_stem_documents(self._require_connection(), document_id)

    def live_incoming_sections_for_record(
        self,
        source_record: ObjectRecord,
        target_id: str,
    ) -> list[str]:
        return _live_incoming_sections_for_record(
            self._require_connection(),
            source_record,
            target_id,
        )

    def get_ego_graph(
        self,
        seed_ids: Sequence[str],
        *,
        max_hops: int = 2,
        max_nodes: int = 500,
    ) -> tuple[dict[str, dict[str, object]], list[tuple[str, str]], dict[str, int]]:
        return _get_ego_graph(
            self._require_connection(),
            seed_ids,
            max_hops=max_hops,
            max_nodes=max_nodes,
        )

    def _delete_object_rows(
        self,
        connection: sqlite3.Connection,
        document_id: str,
        *,
        preserve_embeddings: bool = False,
    ) -> None:
        connection.execute("DELETE FROM chunks WHERE document_id = ?", (document_id,))
        connection.execute("DELETE FROM tags WHERE document_id = ?", (document_id,))
        if not preserve_embeddings:
            connection.execute("DELETE FROM embeddings WHERE document_id = ?", (document_id,))
        connection.execute("DELETE FROM links WHERE source_id = ?", (document_id,))

    def _upsert_object(
        self,
        connection: sqlite3.Connection,
        record: ObjectRecord,
        path: str,
        tags: list[str],
        chunks: list[tuple[str, str]],
        metadata: dict[str, object],
        *,
        links: Sequence[tuple[str, str, str, str]] = (),
        mtime_ns: int = 0,
        size: int = 0,
        clear_existing: bool = True,
        preserve_embeddings: bool = False,
        embedding_specs: Sequence[EmbeddingChunkSpec] | None = None,
    ) -> None:
        if clear_existing:
            self._delete_object_rows(
                connection,
                record.id,
                preserve_embeddings=preserve_embeddings,
            )
            if preserve_embeddings:
                specs = (
                    embedding_specs
                    if embedding_specs is not None
                    else build_embedding_chunks(record.title, record.type, chunks)
                )
                prune_stale_embeddings(connection, record.id, specs)
        stem = PurePosixPath(path).stem
        stem_fold = fold_text(stem)
        connection.execute(
            """
            INSERT INTO documents(
                id, type, title, path, tags, updated_at,
                normalized_title, url, citekey, status, year, mtime_ns, size, stem, stem_fold
            )
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                type = excluded.type,
                title = excluded.title,
                path = excluded.path,
                tags = excluded.tags,
                updated_at = excluded.updated_at,
                normalized_title = excluded.normalized_title,
                url = excluded.url,
                citekey = excluded.citekey,
                status = excluded.status,
                year = excluded.year,
                mtime_ns = excluded.mtime_ns,
                size = excluded.size,
                stem = excluded.stem,
                stem_fold = excluded.stem_fold
            """,
            (
                record.id,
                record.type,
                record.title,
                path,
                encode_tags(tags),
                record.updated_at,
                metadata["normalized_title"],
                metadata["url"],
                metadata["citekey"],
                metadata["status"],
                metadata["year"],
                mtime_ns,
                size,
                stem,
                stem_fold,
            ),
        )
        if tags:
            connection.executemany(
                "INSERT INTO tags(document_id, tag) VALUES (?, ?)",
                [(record.id, tag) for tag in tags],
            )
        if chunks:
            connection.executemany(
                "INSERT INTO chunks(document_id, section_name, content) VALUES (?, ?, ?)",
                [(record.id, section_name, content) for section_name, content in chunks],
            )
        if links:
            connection.executemany(
                """
                INSERT INTO links(
                    source_id, target_ref, target_stem, target_stem_fold, target_path, section_name
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        record.id,
                        target_ref,
                        target_stem,
                        fold_text(target_stem),
                        target_path,
                        section_name,
                    )
                    for target_ref, target_stem, target_path, section_name in links
                ],
            )

    def _require_connection(self) -> sqlite3.Connection:
        if self.connection is None:
            raise RuntimeError("IndexService connection is closed.")
        return self.connection

    def _document_metadata(self, record: ObjectRecord) -> dict[str, object]:
        if isinstance(record, PaperCard):
            return {
                "normalized_title": slugify(record.title),
                "url": record.url,
                "citekey": record.citekey,
                "status": record.status,
                "year": record.year,
            }
        return {
            "normalized_title": "",
            "url": "",
            "citekey": "",
            "status": "",
            "year": None,
        }

    def _chunks_for_object(self, record: ObjectRecord) -> list[tuple[str, str]]:
        chunks: list[tuple[str, str]] = [("Title", record.title)]
        if isinstance(record, Note):
            if record.sections.content.strip():
                chunks.append(("Content", record.sections.content.strip()))
            return chunks
        if record.citekey.strip():
            chunks.append(("Citekey", record.citekey.strip()))
        if record.authors:
            chunks.append(("Authors", ", ".join(record.authors)))
        if record.year is not None:
            chunks.append(("Year", str(record.year)))
        if record.source.strip():
            chunks.append(("Source", record.source.strip()))
        if record.url.strip():
            chunks.append(("URL", record.url.strip()))
        for field_name, section_label in PAPER_CARD_SECTION_LABELS.items():
            content = getattr(record.sections, field_name).strip()
            if content:
                chunks.append((section_label, content))
        return chunks

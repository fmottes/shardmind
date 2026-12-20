"""SQLite-backed typed-object index."""

from __future__ import annotations

import sqlite3
import unicodedata
from collections.abc import Sequence
from pathlib import Path, PurePosixPath

from shardmind.models import Note, ObjectRecord, PaperCard, SearchResult
from shardmind.paper_cards import PAPER_CARD_SECTION_LABELS
from shardmind.vault.ids import slugify
from shardmind.vault.links import extract_wikilinks

SCHEMA_VERSION = 3
_STEM_BATCH_SIZE = 500


def _nfc(value: str) -> str:
    return unicodedata.normalize("NFC", value)


def _fold_text(value: str) -> str:
    return _nfc(value).casefold()


def _matches_target_path(doc_path: str, target_path: str, *, case_sensitive: bool) -> bool:
    if not target_path:
        return True
    if case_sensitive:
        doc_norm = _nfc(doc_path)
        target_norm = _nfc(target_path)
        return doc_norm == target_norm or doc_norm.endswith(f"/{target_norm}")
    doc_cf = _fold_text(doc_path)
    target_cf = _fold_text(target_path)
    return doc_cf == target_cf or doc_cf.endswith(f"/{target_cf}")


def _resolve_target_document(
    target_stem: str,
    target_path: str,
    stem_candidates: Sequence[sqlite3.Row],
) -> sqlite3.Row | None:
    if not stem_candidates:
        return None
    if target_path:
        matching = [
            row
            for row in stem_candidates
            if _matches_target_path(str(row["path"]), target_path, case_sensitive=False)
        ]
    else:
        matching = list(stem_candidates)
    if not matching:
        return None
    if target_path:
        exact_case = [
            row
            for row in matching
            if _matches_target_path(str(row["path"]), target_path, case_sensitive=True)
        ]
    else:
        target_stem_nfc = _nfc(target_stem)
        exact_case = [row for row in matching if _nfc(str(row["stem"])) == target_stem_nfc]
    pool = exact_case or matching
    return min(
        pool,
        key=lambda row: (
            str(row["path"]).count("/"),
            _fold_text(str(row["path"])),
            str(row["path"]),
            str(row["id"]),
        ),
    )


def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _drop_existing_schema(connection: sqlite3.Connection) -> None:
    """Drop all non-internal SQLite objects so the derived index can be recreated cleanly."""
    for (name,) in connection.execute(
        "SELECT name FROM sqlite_master WHERE type = 'trigger'"
    ).fetchall():
        connection.execute(f"DROP TRIGGER IF EXISTS {_quote_identifier(str(name))}")
    for (name,) in connection.execute(
        "SELECT name FROM sqlite_master WHERE type = 'view'"
    ).fetchall():
        connection.execute(f"DROP VIEW IF EXISTS {_quote_identifier(str(name))}")
    for (name,) in connection.execute(
        "SELECT name FROM sqlite_master "
        "WHERE type = 'table' AND UPPER(COALESCE(sql, '')) LIKE 'CREATE VIRTUAL TABLE%'"
    ).fetchall():
        connection.execute(f"DROP TABLE IF EXISTS {_quote_identifier(str(name))}")
    for (name,) in connection.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
    ).fetchall():
        connection.execute(f"DROP TABLE IF EXISTS {_quote_identifier(str(name))}")


_CREATE_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS documents (
        id TEXT PRIMARY KEY,
        type TEXT NOT NULL,
        title TEXT NOT NULL,
        path TEXT NOT NULL,
        tags TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        normalized_title TEXT NOT NULL DEFAULT '',
        url TEXT NOT NULL DEFAULT '',
        citekey TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT '',
        year INTEGER,
        mtime_ns INTEGER NOT NULL DEFAULT 0,
        size INTEGER NOT NULL DEFAULT 0,
        stem TEXT NOT NULL DEFAULT '',
        stem_fold TEXT NOT NULL DEFAULT ''
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS documents_paper_citekey_unique
    ON documents(citekey)
    WHERE type = 'paper-card' AND citekey != ''
    """,
    """
    CREATE INDEX IF NOT EXISTS documents_type_updated_idx
    ON documents(type, updated_at DESC)
    """,
    """
    CREATE INDEX IF NOT EXISTS documents_updated_idx
    ON documents(updated_at DESC)
    """,
    """
    CREATE INDEX IF NOT EXISTS documents_path_idx
    ON documents(path)
    """,
    """
    CREATE INDEX IF NOT EXISTS documents_stem_fold_idx
    ON documents(stem_fold)
    """,
    """
    CREATE INDEX IF NOT EXISTS documents_paper_title_idx
    ON documents(normalized_title)
    WHERE type = 'paper-card' AND normalized_title != ''
    """,
    """
    CREATE INDEX IF NOT EXISTS documents_paper_url_idx
    ON documents(url)
    WHERE type = 'paper-card' AND url != ''
    """,
    """
    CREATE TABLE IF NOT EXISTS chunks (
        chunk_id INTEGER PRIMARY KEY AUTOINCREMENT,
        document_id TEXT NOT NULL,
        section_name TEXT NOT NULL,
        content TEXT NOT NULL,
        FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS chunks_document_id_idx
    ON chunks(document_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS tags (
        document_id TEXT NOT NULL,
        tag TEXT NOT NULL,
        FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS tags_document_id_idx
    ON tags(document_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS tags_tag_nocase_doc_idx
    ON tags(tag COLLATE NOCASE, document_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS embeddings (
        document_id TEXT NOT NULL,
        section_name TEXT NOT NULL,
        vector BLOB,
        FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS embeddings_document_id_idx
    ON embeddings(document_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS links (
        source_id TEXT NOT NULL,
        target_ref TEXT NOT NULL,
        target_stem TEXT NOT NULL,
        target_stem_fold TEXT NOT NULL DEFAULT '',
        target_path TEXT NOT NULL DEFAULT '',
        section_name TEXT NOT NULL DEFAULT '',
        FOREIGN KEY(source_id) REFERENCES documents(id) ON DELETE CASCADE,
        PRIMARY KEY(source_id, target_ref, section_name)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS links_source_id_idx
    ON links(source_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS links_target_stem_fold_idx
    ON links(target_stem_fold)
    """,
    """
    CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(
        document_id UNINDEXED,
        section_name UNINDEXED,
        content,
        content='chunks',
        content_rowid='chunk_id',
        tokenize='porter unicode61'
    )
    """,
    """
    CREATE TRIGGER IF NOT EXISTS chunks_ai AFTER INSERT ON chunks BEGIN
        INSERT INTO chunks_fts(rowid, document_id, section_name, content)
        VALUES (new.chunk_id, new.document_id, new.section_name, new.content);
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS chunks_ad AFTER DELETE ON chunks BEGIN
        INSERT INTO chunks_fts(chunks_fts, rowid, document_id, section_name, content)
        VALUES ('delete', old.chunk_id, old.document_id, old.section_name, old.content);
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS chunks_au AFTER UPDATE ON chunks BEGIN
        INSERT INTO chunks_fts(chunks_fts, rowid, document_id, section_name, content)
        VALUES ('delete', old.chunk_id, old.document_id, old.section_name, old.content);
        INSERT INTO chunks_fts(rowid, document_id, section_name, content)
        VALUES (new.chunk_id, new.document_id, new.section_name, new.content);
    END
    """,
)


class IndexService:
    def __init__(self, sqlite_path: Path):
        self.sqlite_path = sqlite_path
        self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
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
        if self.connection is None:
            return
        self.connection.close()
        self.connection = None

    def _initialize(self) -> None:
        connection = self._require_connection()
        prev_isolation_level = connection.isolation_level
        needs_rebuild = False
        fk_disabled = False
        pre_version = int(connection.execute("PRAGMA user_version").fetchone()[0])
        connection.isolation_level = None
        try:
            if pre_version < SCHEMA_VERSION:
                connection.execute("PRAGMA foreign_keys = OFF")
                fk_disabled = True
            connection.execute("BEGIN IMMEDIATE")
            current_version = int(connection.execute("PRAGMA user_version").fetchone()[0])
            documents_exists = (
                connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='documents'"
                ).fetchone()
                is not None
            )
            if current_version < SCHEMA_VERSION:
                if documents_exists:
                    row_count = int(
                        connection.execute("SELECT COUNT(*) FROM documents").fetchone()[0]
                    )
                    needs_rebuild = row_count > 0
                _drop_existing_schema(connection)
            for statement in _CREATE_SCHEMA_STATEMENTS:
                connection.execute(statement)
            connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            connection.execute("COMMIT")
        except BaseException:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            raise
        finally:
            connection.isolation_level = prev_isolation_level
            if fk_disabled:
                connection.execute("PRAGMA foreign_keys = ON")
        self.needs_rebuild = needs_rebuild

    def reindex_note(
        self,
        note: Note,
        path: str,
        *,
        mtime_ns: int = 0,
        size: int = 0,
    ) -> None:
        self.reindex_object(note, path, mtime_ns=mtime_ns, size=size)

    def reindex_object(
        self,
        record: ObjectRecord,
        path: str,
        *,
        mtime_ns: int = 0,
        size: int = 0,
    ) -> None:
        tags = list(record.tags)
        chunks = self._chunks_for_object(record)
        links = self._links_for_object(record)
        metadata = self._document_metadata(record)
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
            )

    def rebuild(
        self,
        records: Sequence[tuple[ObjectRecord, str] | tuple[ObjectRecord, str, int, int]],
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
                links = self._links_for_object(record)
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
        return skipped_duplicate_paths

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
            scoped = self._path_scope_clause(path_scope)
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
            scoped = self._path_scope_clause(path_scope, column="d.path")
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
            scoped = self._path_scope_clause(path_scope, column="d.path")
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
            scoped = self._path_scope_clause(path_scope, column="d.path")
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
    ) -> list[SearchResult]:
        fts_query = self._build_fts_query(query)
        if not fts_query:
            return []
        filters: list[str] = []
        params: list[object] = [fts_query]
        if object_types:
            placeholders = ", ".join(["?"] * len(object_types))
            filters.append(f"d.type IN ({placeholders})")
            params.extend(object_types)
        if path_scope:
            scoped = self._path_scope_clause(path_scope, column="d.path")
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
            rows = self._require_connection().execute(sql, params).fetchall()
        except sqlite3.OperationalError as exc:
            message = str(exc).lower()
            if "fts5" in message or "malformed match" in message:
                return []
            raise
        return self._collapse_results(rows, top_k)

    def _path_scope_clause(
        self,
        path_scope: str,
        column: str = "path",
    ) -> tuple[str, list[object]] | None:
        normalized = path_scope.strip().rstrip("/")
        if not normalized:
            return None
        escaped = normalized.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        return (f"({column} = ? OR {column} LIKE ? ESCAPE '\\')", [normalized, f"{escaped}/%"])

    def _build_fts_query(self, raw_query: str) -> str:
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

    def get_outgoing_links(
        self,
        document_id: str,
        *,
        object_types: Sequence[str] | None = None,
        limit: int | None = None,
    ) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
        connection = self._require_connection()
        raw_links = connection.execute(
            """
            SELECT target_ref, target_stem, target_path, section_name
            FROM links
            WHERE source_id = ?
            ORDER BY rowid ASC
            """,
            (document_id,),
        ).fetchall()
        if not raw_links:
            return ([], [])

        unique_stems: list[str] = []
        seen_stems: set[str] = set()
        for row in raw_links:
            stem_fold = _fold_text(str(row["target_stem"]))
            if stem_fold not in seen_stems:
                seen_stems.add(stem_fold)
                unique_stems.append(stem_fold)

        candidates_by_stem: dict[str, list[sqlite3.Row]] = {}
        for start in range(0, len(unique_stems), _STEM_BATCH_SIZE):
            batch = unique_stems[start : start + _STEM_BATCH_SIZE]
            placeholders = ", ".join(["?"] * len(batch))
            candidate_rows = connection.execute(
                f"""
                SELECT id, type, title, path, stem, updated_at, mtime_ns, size
                FROM documents
                WHERE stem_fold IN ({placeholders})
                """,
                batch,
            ).fetchall()
            for candidate in candidate_rows:
                candidates_by_stem.setdefault(_fold_text(str(candidate["stem"])), []).append(
                    candidate
                )

        allowed_types = set(object_types) if object_types else None
        resolved_by_id: dict[str, dict[str, object]] = {}
        unresolved_by_key: dict[str, dict[str, object]] = {}

        for row in raw_links:
            target_ref = str(row["target_ref"])
            target_stem = str(row["target_stem"])
            target_path = str(row["target_path"])
            section_name = str(row["section_name"])
            resolved = _resolve_target_document(
                target_stem,
                target_path,
                candidates_by_stem.get(_fold_text(target_stem), ()),
            )
            if resolved is not None:
                target_id = str(resolved["id"])
                if target_id == document_id:
                    continue
                target_type = str(resolved["type"])
                if allowed_types is not None and target_type not in allowed_types:
                    continue
                entry = resolved_by_id.get(target_id)
                if entry is None:
                    resolved_by_id[target_id] = {
                        "id": target_id,
                        "type": target_type,
                        "title": str(resolved["title"]),
                        "path": str(resolved["path"]),
                        "updated_at": str(resolved["updated_at"]),
                        "sections": [section_name] if section_name else [],
                        "mtime_ns": int(resolved["mtime_ns"]),
                        "size": int(resolved["size"]),
                    }
                elif section_name:
                    sections = entry["sections"]
                    assert isinstance(sections, list)
                    if section_name not in sections:
                        sections.append(section_name)
                continue

            unresolved_key = _fold_text(target_ref)
            unresolved_entry = unresolved_by_key.get(unresolved_key)
            if unresolved_entry is None:
                unresolved_by_key[unresolved_key] = {
                    "target": target_ref,
                    "sections": [section_name] if section_name else [],
                }
            elif section_name:
                sections = unresolved_entry["sections"]
                assert isinstance(sections, list)
                if section_name not in sections:
                    sections.append(section_name)

        resolved_items = sorted(resolved_by_id.values(), key=lambda item: str(item["id"]))
        resolved_items.sort(key=lambda item: str(item["updated_at"]), reverse=True)
        if limit is not None:
            resolved_items = resolved_items[:limit]

        unresolved_items = sorted(
            unresolved_by_key.values(),
            key=lambda item: (_fold_text(str(item["target"])), _nfc(str(item["target"]))),
        )
        return (resolved_items, unresolved_items)

    def get_incoming_links(
        self,
        document_id: str,
        *,
        object_types: Sequence[str] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, object]]:
        connection = self._require_connection()
        target_row = connection.execute(
            "SELECT id, path, stem, stem_fold FROM documents WHERE id = ?",
            (document_id,),
        ).fetchone()
        if target_row is None:
            return []
        target_stem_fold = str(target_row["stem_fold"])
        same_stem_docs = connection.execute(
            "SELECT id, path, stem FROM documents WHERE stem_fold = ?",
            (target_stem_fold,),
        ).fetchall()

        params: list[object] = [target_stem_fold, document_id]
        type_clause = ""
        if object_types:
            placeholders = ", ".join(["?"] * len(object_types))
            type_clause = f"AND d.type IN ({placeholders})"
            params.extend(object_types)

        rows = connection.execute(
            f"""
            SELECT
                l.source_id,
                l.target_stem,
                l.target_path,
                l.section_name,
                d.type,
                d.title,
                d.path,
                d.updated_at,
                d.mtime_ns,
                d.size
            FROM links l
            JOIN documents d ON d.id = l.source_id
            WHERE l.target_stem_fold = ?
              AND l.source_id != ?
              {type_clause}
            ORDER BY d.updated_at DESC, l.source_id ASC, l.rowid ASC
            """,
            params,
        ).fetchall()

        incoming_by_id: dict[str, dict[str, object]] = {}
        for row in rows:
            resolved = _resolve_target_document(
                str(row["target_stem"]),
                str(row["target_path"]),
                same_stem_docs,
            )
            if resolved is None or str(resolved["id"]) != document_id:
                continue
            source_id = str(row["source_id"])
            section_name = str(row["section_name"])
            entry = incoming_by_id.get(source_id)
            if entry is None:
                incoming_by_id[source_id] = {
                    "id": source_id,
                    "type": str(row["type"]),
                    "title": str(row["title"]),
                    "path": str(row["path"]),
                    "updated_at": str(row["updated_at"]),
                    "sections": [section_name] if section_name else [],
                    "mtime_ns": int(row["mtime_ns"]),
                    "size": int(row["size"]),
                }
            elif section_name:
                sections = entry["sections"]
                assert isinstance(sections, list)
                if section_name not in sections:
                    sections.append(section_name)

        results = list(incoming_by_id.values())
        if limit is not None:
            return results[:limit]
        return results

    def get_same_stem_documents(self, document_id: str) -> list[dict[str, object]]:
        connection = self._require_connection()
        target_row = connection.execute(
            "SELECT stem_fold FROM documents WHERE id = ?",
            (document_id,),
        ).fetchone()
        if target_row is None:
            return []
        target_stem_fold = str(target_row["stem_fold"])
        rows = connection.execute(
            "SELECT id, path, mtime_ns, size FROM documents WHERE stem_fold = ? AND id != ?",
            (target_stem_fold, document_id),
        ).fetchall()
        return [dict(row) for row in rows]

    def live_incoming_sections_for_record(
        self,
        source_record: ObjectRecord,
        target_id: str,
    ) -> list[str]:
        if source_record.id == target_id:
            return []
        connection = self._require_connection()
        target_row = connection.execute(
            "SELECT id, path, stem, stem_fold FROM documents WHERE id = ?",
            (target_id,),
        ).fetchone()
        if target_row is None:
            return []
        target_stem_fold = str(target_row["stem_fold"])
        same_stem_docs = connection.execute(
            "SELECT id, path, stem FROM documents WHERE stem_fold = ?",
            (target_stem_fold,),
        ).fetchall()
        sections: list[str] = []
        for _, target_stem, target_path, section_name in self._links_for_object(source_record):
            if _fold_text(target_stem) != target_stem_fold:
                continue
            resolved = _resolve_target_document(target_stem, target_path, same_stem_docs)
            if resolved is not None and str(resolved["id"]) == target_id:
                if section_name and section_name not in sections:
                    sections.append(section_name)
        return sections

    def get_ego_graph(
        self,
        seed_ids: Sequence[str],
        *,
        max_hops: int = 2,
        max_nodes: int = 500,
    ) -> tuple[dict[str, dict[str, object]], list[tuple[str, str]], dict[str, int]]:
        unique_seeds: list[str] = []
        seen_seeds: set[str] = set()
        for raw_id in seed_ids:
            seed_id = raw_id.strip()
            if seed_id and seed_id not in seen_seeds:
                seen_seeds.add(seed_id)
                unique_seeds.append(seed_id)
        if not unique_seeds or max_nodes <= 0:
            return ({}, [], {})

        connection = self._require_connection()
        nodes_by_id: dict[str, dict[str, object]] = {}
        doc_rows: dict[str, dict[str, object]] = {}
        hops_by_id: dict[str, int] = {}
        frontier: list[str] = []

        def _row_to_node(row: sqlite3.Row | dict[str, object]) -> dict[str, object]:
            return {
                "id": str(row["id"]),
                "type": str(row["type"]),
                "title": str(row["title"]),
                "path": str(row["path"]),
                "tags": self._decode_tags(str(row["tags"])),
                "updated_at": str(row["updated_at"]),
                "mtime_ns": int(row["mtime_ns"]),
                "size": int(row["size"]),
            }

        def _row_to_doc(row: sqlite3.Row | dict[str, object]) -> dict[str, object]:
            return {
                "id": str(row["id"]),
                "path": str(row["path"]),
                "stem": str(row["stem"]),
                "stem_fold": str(row["stem_fold"]),
            }

        for start in range(0, len(unique_seeds), _STEM_BATCH_SIZE):
            batch = unique_seeds[start : start + _STEM_BATCH_SIZE]
            placeholders = ", ".join(["?"] * len(batch))
            rows = connection.execute(
                f"""
                SELECT id, type, title, path, stem, stem_fold, tags, updated_at, mtime_ns, size
                FROM documents
                WHERE id IN ({placeholders})
                """,
                batch,
            ).fetchall()
            rows_by_id = {str(row["id"]): row for row in rows}
            for doc_id in batch:
                row = rows_by_id.get(doc_id)
                if row is None or doc_id in nodes_by_id or len(nodes_by_id) >= max_nodes:
                    continue
                nodes_by_id[doc_id] = _row_to_node(row)
                doc_rows[doc_id] = _row_to_doc(row)
                hops_by_id[doc_id] = 0
                frontier.append(doc_id)

        if not frontier:
            return ({}, [], {})

        edge_set: set[tuple[str, str]] = set()

        for hop in range(1, max(0, max_hops) + 1):
            if not frontier:
                break
            frontier_set = set(frontier)
            hop_edges: list[tuple[str, str]] = []
            discovered_rows: dict[str, sqlite3.Row | dict[str, object]] = {}

            # Outgoing batch from frontier
            out_raw_links: list[sqlite3.Row] = []
            for start in range(0, len(frontier), _STEM_BATCH_SIZE):
                batch = frontier[start : start + _STEM_BATCH_SIZE]
                placeholders = ", ".join(["?"] * len(batch))
                out_raw_links.extend(
                    connection.execute(
                        f"""
                        SELECT source_id, target_stem, target_stem_fold, target_path
                        FROM links
                        WHERE source_id IN ({placeholders})
                        ORDER BY source_id ASC, rowid ASC
                        """,
                        batch,
                    ).fetchall()
                )
            out_folds: list[str] = []
            seen_out_folds: set[str] = set()
            for link_row in out_raw_links:
                fold = str(link_row["target_stem_fold"])
                if fold not in seen_out_folds:
                    seen_out_folds.add(fold)
                    out_folds.append(fold)
            out_candidates_by_fold: dict[str, list[sqlite3.Row]] = {}
            for start in range(0, len(out_folds), _STEM_BATCH_SIZE):
                batch = out_folds[start : start + _STEM_BATCH_SIZE]
                placeholders = ", ".join(["?"] * len(batch))
                cand_rows = connection.execute(
                    f"""
                    SELECT
                        id, type, title, path, stem, stem_fold, tags, updated_at, mtime_ns, size
                    FROM documents
                    WHERE stem_fold IN ({placeholders})
                    """,
                    batch,
                ).fetchall()
                for cand in cand_rows:
                    out_candidates_by_fold.setdefault(str(cand["stem_fold"]), []).append(cand)
            for link_row in out_raw_links:
                source_id = str(link_row["source_id"])
                resolved = _resolve_target_document(
                    str(link_row["target_stem"]),
                    str(link_row["target_path"]),
                    out_candidates_by_fold.get(str(link_row["target_stem_fold"]), ()),
                )
                if resolved is None:
                    continue
                target_id = str(resolved["id"])
                if target_id == source_id:
                    continue
                hop_edges.append((source_id, target_id))
                if target_id not in nodes_by_id and target_id not in discovered_rows:
                    discovered_rows[target_id] = resolved

            # Incoming batch into frontier
            frontier_folds: list[str] = []
            seen_frontier_folds: set[str] = set()
            for doc_id in frontier:
                fold = str(doc_rows[doc_id]["stem_fold"])
                if fold not in seen_frontier_folds:
                    seen_frontier_folds.add(fold)
                    frontier_folds.append(fold)
            same_stem_by_fold: dict[str, list[sqlite3.Row]] = {}
            for start in range(0, len(frontier_folds), _STEM_BATCH_SIZE):
                batch = frontier_folds[start : start + _STEM_BATCH_SIZE]
                placeholders = ", ".join(["?"] * len(batch))
                sib_rows = connection.execute(
                    f"""
                    SELECT id, path, stem, stem_fold
                    FROM documents
                    WHERE stem_fold IN ({placeholders})
                    """,
                    batch,
                ).fetchall()
                for sib in sib_rows:
                    same_stem_by_fold.setdefault(str(sib["stem_fold"]), []).append(sib)
            in_raw_links: list[sqlite3.Row] = []
            for start in range(0, len(frontier_folds), _STEM_BATCH_SIZE):
                batch = frontier_folds[start : start + _STEM_BATCH_SIZE]
                placeholders = ", ".join(["?"] * len(batch))
                in_raw_links.extend(
                    connection.execute(
                        f"""
                        SELECT
                            l.source_id,
                            l.target_stem,
                            l.target_stem_fold,
                            l.target_path,
                            d.type,
                            d.title,
                            d.path,
                            d.stem,
                            d.stem_fold,
                            d.tags,
                            d.updated_at,
                            d.mtime_ns,
                            d.size
                        FROM links l
                        JOIN documents d ON d.id = l.source_id
                        WHERE l.target_stem_fold IN ({placeholders})
                        ORDER BY d.updated_at DESC, l.source_id ASC, l.rowid ASC
                        """,
                        batch,
                    ).fetchall()
                )
            for link_row in in_raw_links:
                resolved = _resolve_target_document(
                    str(link_row["target_stem"]),
                    str(link_row["target_path"]),
                    same_stem_by_fold.get(str(link_row["target_stem_fold"]), ()),
                )
                if resolved is None:
                    continue
                target_id = str(resolved["id"])
                source_id = str(link_row["source_id"])
                if target_id not in frontier_set or source_id == target_id:
                    continue
                hop_edges.append((source_id, target_id))
                if source_id not in nodes_by_id and source_id not in discovered_rows:
                    discovered_rows[source_id] = {
                        "id": source_id,
                        "type": str(link_row["type"]),
                        "title": str(link_row["title"]),
                        "path": str(link_row["path"]),
                        "stem": str(link_row["stem"]),
                        "stem_fold": str(link_row["stem_fold"]),
                        "tags": str(link_row["tags"]),
                        "updated_at": str(link_row["updated_at"]),
                        "mtime_ns": int(link_row["mtime_ns"]),
                        "size": int(link_row["size"]),
                    }

            # Deterministic admission up to max_nodes: updated_at DESC, id ASC
            new_ids = sorted(discovered_rows.keys())
            new_ids.sort(key=lambda nid: str(discovered_rows[nid]["updated_at"]), reverse=True)
            next_frontier: list[str] = []
            for doc_id in new_ids:
                if len(nodes_by_id) >= max_nodes:
                    break
                row = discovered_rows[doc_id]
                nodes_by_id[doc_id] = _row_to_node(row)
                doc_rows[doc_id] = _row_to_doc(row)
                hops_by_id[doc_id] = hop
                next_frontier.append(doc_id)

            for source_id, target_id in hop_edges:
                if source_id in nodes_by_id and target_id in nodes_by_id:
                    edge_set.add((source_id, target_id))

            frontier = next_frontier

        return (nodes_by_id, sorted(edge_set), hops_by_id)

    def _delete_object_rows(self, connection: sqlite3.Connection, document_id: str) -> None:
        connection.execute("DELETE FROM chunks WHERE document_id = ?", (document_id,))
        connection.execute("DELETE FROM tags WHERE document_id = ?", (document_id,))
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
    ) -> None:
        if clear_existing:
            self._delete_object_rows(connection, record.id)
        stem = PurePosixPath(path).stem
        stem_fold = _fold_text(stem)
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
                self._encode_tags(tags),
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
                        _fold_text(target_stem),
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

    def _links_for_object(self, record: ObjectRecord) -> list[tuple[str, str, str, str]]:
        sections: list[tuple[str, str]]
        if isinstance(record, Note):
            sections = [("Content", record.sections.content)]
        else:
            sections = [
                (section_label, getattr(record.sections, field_name))
                for field_name, section_label in PAPER_CARD_SECTION_LABELS.items()
            ]
        links: list[tuple[str, str, str, str]] = []
        for section_label, text in sections:
            if not text.strip():
                continue
            for link in extract_wikilinks(text):
                links.append((link.target_ref, link.target_stem, link.target_path, section_label))
        return links

    def _collapse_results(self, rows: list[sqlite3.Row], top_k: int) -> list[SearchResult]:
        collapsed: dict[str, SearchResult] = {}
        best_ranks: dict[str, float] = {}
        for row in rows:
            document_id = row["id"]
            rank = float(row["rank"])
            snippet = row["snippet"] or row["content"][:200]
            if document_id not in collapsed:
                collapsed[document_id] = SearchResult(
                    id=document_id,
                    type=row["type"],
                    title=row["title"],
                    path=row["path"],
                    score=self._score(rank),
                    matched_sections=[row["section_name"]],
                    snippet=snippet,
                    tags=self._decode_tags(row["tags"]),
                )
                best_ranks[document_id] = rank
                continue
            result = collapsed[document_id]
            if row["section_name"] not in result.matched_sections:
                result.matched_sections.append(row["section_name"])
            if rank < best_ranks[document_id]:
                result.score = self._score(rank)
                result.snippet = snippet
                best_ranks[document_id] = rank
        ordered_ids = sorted(best_ranks, key=best_ranks.get)
        return [collapsed[document_id] for document_id in ordered_ids[:top_k]]

    def _encode_tags(self, tags: list[str]) -> str:
        if not tags:
            return ""
        return "|" + "|".join(tags) + "|"

    def _decode_tags(self, encoded: str) -> list[str]:
        return [tag for tag in encoded.strip("|").split("|") if tag]

    def _score(self, rank: float) -> float:
        magnitude = max(0.0, -rank)
        return magnitude / (1.0 + magnitude)

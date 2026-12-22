"""SQLite index schema definitions and initialization."""

from __future__ import annotations

import sqlite3

SCHEMA_VERSION = 6
APPLICATION_ID = 0x53484D44  # SHMD
_LEGACY_COLUMNS = ("id", "type", "title", "path", "tags", "updated_at")
_METADATA_COLUMNS = ("normalized_title", "url", "citekey", "status", "year", "mtime_ns", "size")


def _check_database(connection: sqlite3.Connection, version: int, vault: str | None) -> str | None:
    app_id = connection.execute("PRAGMA application_id").fetchone()[0]
    if version > SCHEMA_VERSION or version < 0:
        raise ValueError(f"Unsupported ShardMind index version {version}.")
    if app_id == APPLICATION_ID:
        row = connection.execute("SELECT vault FROM shardmind_settings").fetchone()
        if row and vault and row[0] != vault:
            raise ValueError("This index belongs to another vault. Set SHARDMIND_SQLITE_PATH.")
        return str(row[0]) if row else vault
    if app_id or version >= 5:
        raise ValueError("SQLite database is not a ShardMind index.")
    tables = {
        r[0]
        for r in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        )
    }
    if tables or version or connection.execute("SELECT 1 FROM sqlite_master").fetchone():
        # Legacy indexes predate application_id. Require the exact historical layout.
        cols = list(connection.execute("PRAGMA table_info(documents)"))
        names = tuple(row[1] for row in cols)
        v2 = _LEGACY_COLUMNS + _METADATA_COLUMNS
        if (
            names not in (_LEGACY_COLUMNS, v2, v2 + ("stem", "stem_fold"))
            or cols[0][5] != 1
            or any(row[2].upper() != "TEXT" for row in cols[:6])
            or any(not row[3] for row in cols[1:6])
            or any(
                name
                not in {
                    "documents",
                    "chunks",
                    "embeddings",
                    "links",
                    "tags",
                    "embedding_jobs",
                    "chunks_fts",
                    "chunks_fts_data",
                    "chunks_fts_idx",
                    "chunks_fts_docsize",
                    "chunks_fts_config",
                    "chunks_fts_content",
                }
                and not any(
                    fk[2] in {"documents", "chunks"}
                    for fk in connection.execute(
                        f"PRAGMA foreign_key_list({_quote_identifier(name)})"
                    )
                )
                for name in tables
            )
        ):
            raise ValueError("Refusing to migrate an unrecognized SQLite database.")
    return vault


def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def drop_existing_schema(connection: sqlite3.Connection) -> None:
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


CREATE_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS shardmind_settings (vault TEXT PRIMARY KEY NOT NULL)
    """,
    """
    CREATE TABLE IF NOT EXISTS duplicate_ids (
        document_id TEXT NOT NULL,
        path TEXT NOT NULL,
        PRIMARY KEY (document_id, path)
    )
    """,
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
    CREATE UNIQUE INDEX IF NOT EXISTS documents_path_idx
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
        chunk_index INTEGER NOT NULL,
        model_id TEXT NOT NULL,
        dims INTEGER NOT NULL,
        content_hash TEXT NOT NULL,
        chunk_text TEXT NOT NULL DEFAULT '',
        profile TEXT NOT NULL DEFAULT '',
        vector BLOB NOT NULL,
        PRIMARY KEY (document_id, section_name, chunk_index, model_id, profile),
        FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS embeddings_document_id_idx
    ON embeddings(document_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS embeddings_model_dims_doc_idx
    ON embeddings(model_id, dims, profile, document_id)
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


def initialize_schema(connection: sqlite3.Connection, vault: str | None = None) -> bool:
    """Initialize or migrate the SQLite index schema; return True if rebuild is needed."""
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
        vault = _check_database(connection, current_version, vault)
        documents_exists = (
            connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='documents'"
            ).fetchone()
            is not None
        )
        if current_version == 5:
            # v5 already has profiles. Retain all vectors while extending their key.
            connection.execute("ALTER TABLE embeddings RENAME TO embeddings_v5")
            connection.execute("DROP INDEX IF EXISTS embeddings_document_id_idx")
            connection.execute("DROP INDEX IF EXISTS embeddings_model_dims_doc_idx")
        elif current_version < SCHEMA_VERSION:
            if documents_exists:
                row_count = int(connection.execute("SELECT COUNT(*) FROM documents").fetchone()[0])
                needs_rebuild = row_count > 0
            drop_existing_schema(connection)
        for statement in CREATE_SCHEMA_STATEMENTS:
            connection.execute(statement)
        if current_version == 5:
            columns = (
                "document_id,section_name,chunk_index,model_id,dims,"
                "content_hash,chunk_text,profile,vector"
            )
            connection.execute(
                f"INSERT INTO embeddings({columns}) SELECT {columns} FROM embeddings_v5"
            )
            connection.execute("DROP TABLE embeddings_v5")
            # Reclassify previously external files and refresh inferred headings
            # and tags on the next sync, retaining valid vectors by content hash.
            connection.execute("UPDATE documents SET mtime_ns=-1 WHERE id GLOB 'external-*'")
        if vault:
            connection.execute("INSERT OR IGNORE INTO shardmind_settings VALUES (?)", (vault,))
        connection.execute(f"PRAGMA application_id = {APPLICATION_ID}")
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
    return needs_rebuild

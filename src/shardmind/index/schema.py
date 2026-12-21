"""SQLite index schema definitions and initialization."""

from __future__ import annotations

import sqlite3

SCHEMA_VERSION = 4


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
        chunk_index INTEGER NOT NULL,
        model_id TEXT NOT NULL,
        dims INTEGER NOT NULL,
        content_hash TEXT NOT NULL,
        chunk_text TEXT NOT NULL DEFAULT '',
        vector BLOB NOT NULL,
        PRIMARY KEY (document_id, section_name, chunk_index, model_id),
        FOREIGN KEY(document_id) REFERENCES documents(id) ON DELETE CASCADE
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS embeddings_document_id_idx
    ON embeddings(document_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS embeddings_model_dims_doc_idx
    ON embeddings(model_id, dims, document_id)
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


def initialize_schema(connection: sqlite3.Connection) -> bool:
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
        documents_exists = (
            connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='documents'"
            ).fetchone()
            is not None
        )
        if current_version < SCHEMA_VERSION:
            if documents_exists:
                row_count = int(connection.execute("SELECT COUNT(*) FROM documents").fetchone()[0])
                needs_rebuild = row_count > 0
            drop_existing_schema(connection)
        for statement in CREATE_SCHEMA_STATEMENTS:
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
    return needs_rebuild

# ShardMind Agent Guide

## Purpose

This repo builds ShardMind as an MCP-first local research memory and citation graph backed by
canonical Markdown files and a derived SQLite index. The primary product surface is the MCP
server; the local CLI exists to bootstrap the vault and exercise tools during development.

Current runtime capabilities cover typed notes, structured paper cards, section-weighted
FTS5/BM25 lexical search with metadata filtering, wikilink/citation graph traversal, incremental
index sync, and live drift reconciliation. Semantic retrieval and server-side LLM generation are
intentionally deferred.

## Source Of Truth

- Runtime code must not depend on `dev-docs/`.
- Tracked runtime schemas and templates live in `shared/`.
- The Markdown vault on disk is canonical. The SQLite index is derived and rebuildable.
- The default runtime vault is a user-level `~/Documents/ShardMind` directory, not a repo-local
  one.
- Treat the vault as a shared, user-owned Markdown workspace (compatible with Obsidian and other
  Markdown editors), not an exclusively owned application directory—tolerate manual edits and skip
  non-ShardMind files cleanly.

## Vault Path Policy

- `system/**` is reserved for ShardMind internals and is non-indexable.
- `assets/**` is attachment storage and is non-indexable.
- `library/papers/**` is a protected paper-card-only subtree, including nested subfolders.
- Notes may live under `notes/**`, `archive/**`, and `library/**` except `library/papers/**`.
- ShardMind object discovery and reindexing are recursive across supported Markdown subfolders.
- Exported MCP tool names use underscores (`shardmind_*`); dotted aliases (`shardmind.*`) remain
  accepted by `shardmind invoke` for backward compatibility.
- `shardmind_create_note` accepts optional `relative_path` for explicit placement in allowed note
  roots.
- `shardmind_create_paper_card` accepts optional `relative_path` constrained to
  `library/papers/**`.
- `shardmind_move_object` moves an existing object by ID to a new allowed `relative_path` while
  preserving object type and ID.
- `shardmind_delete_object` deletes an existing object by ID and removes it from the derived index.
- `shardmind_reindex_all` rebuilds the derived index from the vault and reports skipped malformed
  or duplicate paths.
- `shardmind_sync_index` incrementally synchronizes the derived index with changed, added, or
  removed vault files.
- `shardmind_get_object` accepts either `id` or `relative_path` (mutually exclusive).
- `shardmind_get_links` traverses resolved outgoing wikilinks, incoming backlinks/citations, and
  unresolved outgoing wikilinks by object `id`.
- `shardmind_get_context` assembles a token-budgeted Markdown context payload from `query` and/or
  explicit `seed_ids`, ranked via query-time Personalized PageRank over the wikilink graph.
- `destination` remains supported for note creation as a backward-compatible shortcut, but it is
  mutually exclusive with `relative_path`.

## Working Rules

- Use `uv` for dependency management and Python commands.
- Use `ruff` for linting and formatting.
- Commit after every meaningful unit of work once lint and tests pass.
- Keep implementations stdlib-first unless a dependency is needed for the product surface.
- The MCP surface is the main interface. Prefer changes that improve the server contract, tool
  registration, and runtime behavior before adding local-only helpers.
- Preserve typed write paths through the vault/index/tool layers. Do not add arbitrary file edits.
- Keep repo structure aligned with the current layering:
  - `src/shardmind/vault/`
  - `src/shardmind/index/`
  - `src/shardmind/mcp/`
  - `shared/`

## Commands

```bash
UV_CACHE_DIR=.uv-cache uv run ruff check .
UV_CACHE_DIR=.uv-cache uv run ruff format .
UV_CACHE_DIR=.uv-cache uv run mypy src
UV_CACHE_DIR=.uv-cache uv run python -m unittest discover -s tests -v
UV_CACHE_DIR=.uv-cache uv run shardmind-mcp
UV_CACHE_DIR=.uv-cache uv run shardmind serve-mcp
UV_CACHE_DIR=.uv-cache uv run shardmind init-vault
UV_CACHE_DIR=.uv-cache uv run shardmind sync-index
UV_CACHE_DIR=.uv-cache uv run shardmind invoke shardmind_create_note '{"title":"Example","content":"Hello"}'
```

## Current Constraints

- `shardmind_search` is lexical-only (SQLite FTS5/BM25); semantic ranking is deferred to a later
  milestone.
- `shardmind_create_paper_card` writes deterministic paper cards with metadata and optional
  canonical sections in one call (no server-side LLM generation).
- `shardmind_create_note` and `shardmind_create_paper_card` support explicit nested placement via
  `relative_path`, but edits remain ID-based after creation.
- `shardmind_move_object` and `shardmind_delete_object` are the intended MCP tools for
  reorganization agents; do not bypass them with arbitrary file edits.
- `shardmind_reindex_all` is the intended MCP repair tool when the derived index must be rebuilt
  from vault state.
- `shardmind_edit_paper_card` applies structured section and metadata patches (including `title`)
  from the MCP client; it does not generate LLM content server-side.
- `shardmind_edit_note` and `shardmind_edit_paper_card` support incremental `add_tags` and
  `remove_tags` (mutually exclusive with `metadata.tags`).
- `shardmind_append_to_note` currently appends only to the note `Content` section.

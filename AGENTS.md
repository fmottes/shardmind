# ShardMind Agent Guide

## Purpose

This repo builds ShardMind as an MCP-first local research memory and citation graph backed by
canonical Markdown files and a derived SQLite index. The primary product surface is the MCP
server; the local CLI exists to bootstrap the vault and exercise tools during development.

Current runtime capabilities cover typed notes, structured paper cards, section-weighted
FTS5/BM25 lexical search with optional hybrid semantic + BM25 retrieval (RRF fusion, cosine noise
cutoff, and graceful lexical fallback), metadata filtering, wikilink/citation graph traversal,
query-time Personalized PageRank context assembly, incremental index sync and embedding backfill,
and live drift reconciliation. Server-side LLM generation remains intentionally deferred.

## Source Of Truth

- Runtime code must not depend on `dev-docs/` (which is scratch/reference material only).
- Tracked runtime schemas and templates live in `shared/`.
- The Markdown vault on disk is canonical. The SQLite index is derived and rebuildable.
- The default runtime vault is a user-level `~/Documents/ShardMind` directory, not a repo-local
  one.
- Treat the vault as a shared, user-owned Markdown workspace (compatible with Obsidian and other
  Markdown editors), not an exclusively owned application directory—tolerate manual edits. Index external
  Markdown in note roots without imposing the managed note schema or rewriting files on discovery.

## Vault Path Policy

- `system/**` is reserved for ShardMind internals and is non-indexable.
- `assets/**` is attachment storage and is non-indexable.
- `library/papers/**` is a protected paper-card-only subtree, including nested subfolders.
- Notes may live under `notes/**`, `archive/**`, and `library/**` except `library/papers/**`.
- ShardMind object discovery and reindexing are recursive across supported Markdown subfolders.
- Object-returning tools expose `note_title` or `paper_title` plus a `wikilink` file stem so MCP
  clients link using `[[file-stem]]` rather than frontmatter titles.

## MCP transports

- Both `shardmind-mcp` and `shardmind serve-mcp` default to `--transport stdio`.
- `src/shardmind/mcp/http.py` implements `--transport streamable-http`. Reserve
  `127.0.0.1:<port>` before opening the vault. Default endpoint is `http://127.0.0.1:38457/mcp`.
  Keep SQLite creation, sync, tool calls and shutdown on one executor thread. Clients may
  discover tools during startup sync. Vault operations queue behind it.
- `--sync-interval` defaults to 60 seconds. Zero disables periodic HTTP sync.
  Set `SHARDMIND_HTTP_TOKEN` for bearer authentication. Never log or commit the token.
- `--transport stdio-bridge` forwards to the local HTTP server using the same port and
  token. It opens no vault. Never automatically retry writes after a transport error.
- See [HTTP setup](docs/http.md) and [service configuration](docs/services.md).

## MCP Tool Surface

- Exported MCP tool names use underscores (`shardmind_*`); dotted aliases (`shardmind.*`) remain
  accepted by `shardmind invoke` for backward compatibility.
- 15 tools are registered with strict Pydantic schemas (`extra="forbid"`).
- `shardmind_create_note` accepts optional `relative_path` for explicit placement in allowed note
  roots; `destination` remains supported as a backward-compatible shortcut, mutually exclusive
  with `relative_path`.
- `shardmind_create_paper_card` accepts optional `relative_path` constrained to
  `library/papers/**`.
- `shardmind_move_object` moves an existing object by ID to a new allowed `relative_path` while
  preserving object type and ID.
- `shardmind_delete_object` deletes an existing object by ID and removes it from the derived index.
- `shardmind_reindex_all` rebuilds the derived index from the vault and reports skipped malformed,
  duplicate-ID, or duplicate-citekey paths, plus embedding backfill counts.
- `shardmind_sync_index` incrementally synchronizes the derived index with changed, added, or
  removed vault files and backfills missing or stale embeddings for the active model.
- `shardmind_get_object` accepts either `id` or `relative_path` (mutually exclusive).
- `shardmind_get_links` traverses resolved outgoing wikilinks, incoming backlinks/citations, and
  unresolved outgoing wikilinks by object `id`.
- `shardmind_get_context` assembles a token-budgeted Markdown context payload from `query` and/or
  explicit `seed_ids`, ranked via query-time Personalized PageRank over the wikilink graph.
- `shardmind_search` and `shardmind_get_context` accept optional `search_mode` (`"hybrid"`,
  `"lexical"`, or `"semantic"`). Default `"hybrid"` degrades cleanly to lexical when embeddings
  are disabled or offline; explicit `"semantic"` returns `EMBEDDINGS_UNAVAILABLE`.

## Embeddings & Retrieval Internals

- **Schema v6 (`src/shardmind/index/schema.py`, `vectors.py`):** `embeddings` is keyed by
  `(document_id, section_name, chunk_index, model_id, profile)` with `dims`, `content_hash`,
  `chunk_text` and float32 little-endian `vector BLOB`, indexed on `document_id` and
  `(model_id, dims, profile, document_id)`. The v5 migration retains existing vectors.
- **Chunking:** Per-section with `Title` prepended (`Content` for notes; `Summary`, `Main claims`,
  `Why relevant`, `Limitations`, `Notes`, `User notes` for paper cards; skipping `Citekey`,
  `Authors`, `Year`, `Source`, `URL`, `Related links`), 1,500-char windows with 200-char overlap,
  and a `Title`-only fallback for empty/unread paper cards.
- **Incremental diffing & backfill:** Metadata edits and moves preserve existing vectors via
  `content_hash`. Automatic startup migration in `bootstrap.py` calls
  `index.rebuild(records, embed=False)` to keep `build_runtime()` fast for CLI commands and tests;
  the stdio entry point in `mcp/main.py` (`run_server`) automatically runs `vault.sync_index()` synchronously before
  `server.run()` so MCP users get zero-touch disk sync and embedding backfill on launch (no-op when
  embeddings are already current). `sync_index` and `reindex_all` batch-backfill missing/stale
  vectors directly from SQLite without re-parsing unchanged files.
- **FastEmbed worker & prefixes (`src/shardmind/embeddings/`):**
  - `fastembed`'s `OnnxTextEmbedding` does not prepend asymmetric query/document prompts (nor do
    local OpenAI-compatible servers), so `default_model_prefixes()` applies trained defaults for
    `bge-`, `nomic-embed`, `qwen3-embedding`, `embeddinggemma`, and `e5-` on both `fastembed` and
    `openai-compat` (override via env vars; `""` disables).
  - In-process ONNX Runtime teardown retains 50–99.8% of loaded RSS on macOS, so when
    `SHARDMIND_EMBEDDING_IDLE_SECONDS > 0` (default `300`), `FastEmbedEmbeddingProvider` runs
    lazily inside `fastembed_worker.py` (JSON lines over redirected fd 1) and exits on idle to
    reclaim 100% of model RAM.
- **Backends & full env vars:** `SHARDMIND_EMBEDDING_BACKEND` (`none`, `fastembed`,
  `openai-compat`, `hash`), `SHARDMIND_EMBEDDING_MODEL`, `SHARDMIND_EMBEDDING_URL`,
  `SHARDMIND_EMBEDDING_API_KEY`, `SHARDMIND_EMBEDDING_CACHE_DIR`,
  `SHARDMIND_EMBEDDING_IDLE_SECONDS`, `SHARDMIND_EMBEDDING_TIMEOUT_SECONDS`,
  `SHARDMIND_EMBEDDING_DIMENSIONS`,
  `SHARDMIND_EMBEDDING_QUERY_PREFIX`, `SHARDMIND_EMBEDDING_DOCUMENT_PREFIX`, and
  `SHARDMIND_MIN_SEMANTIC_SCORE`.
- **Scoring & fusion (`search.py`, `service.py`, `live.py`):**
  - SQL pre-filtered exact cosine scoring (NumPy when installed, stdlib fallback).
  - Calibrated `default_min_semantic_score` thresholds: `bge-`: `0.62`, `nomic-embed`: `0.54`,
    `qwen3-embedding`: `0.40`, `embeddinggemma`: `0.42`, `hash`: `0.15`, fallback: `0.45`.
  - Hybrid RRF (`RRF_K = 30`, `RRF_LEXICAL_WEIGHT = 1.15`, `RRF_SEMANTIC_WEIGHT = 1.0`),
    single-list pass-through to preserve score spread, bounded query-vector LRU cache (32 entries)
    across live-reconciliation retries, and rank+score-decayed PPR seed weighting
    (`max(0.05, (score_ratio**2) / (1.0 + 0.25 * (rank - 1)))`).
- **35-case eval baseline (`evals/retrieval_eval.py`, 0 FP / 0 Excl):**
  - `none` (lexical): overall R@5 `0.657`, MRR@5 `0.524` (`lexical` 1.000/1.000, `context_graph` 1.000/0.417).
  - `BAAI/bge-small-en-v1.5` (FastEmbed default): overall R@5 `0.931`, MRR@5 `0.808`, margin `+0.0474` (~6 ms/query, 342 MB → 38 MB idle).
  - `Qwen/Qwen3-Embedding-0.6B-Q`: overall R@5 `0.943`, MRR@5 `0.843`, margin `+0.0649` (`sem_para` MRR@5 `0.938`, `ctx_sem` R@K `0.938`, ~215 ms/query, 1.4 GB → 23 MB idle).
  - `nomic-ai/nomic-embed-text-v1.5-Q`: overall R@5 `0.917`, MRR@5 `0.791`, margin `-0.0149` (~7 ms/query, 374 MB → 38 MB idle).

## Working Rules

- Use `uv` for dependency management and Python commands.
- Use `ruff` for linting and formatting, and `mypy src` for static type checking.
- Commit after every meaningful unit of work once lint, type-check, and tests pass.
- Keep implementations stdlib-first unless a dependency is needed for the product surface.
- The MCP surface is the main interface. Prefer changes that improve the server contract, tool
  registration, and runtime behavior before adding local-only helpers.
- Preserve typed write paths through the vault/index/tool layers. Do not add arbitrary file edits.
- Keep repo structure aligned with the current layering:
  - `src/shardmind/embeddings/`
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
UV_CACHE_DIR=.uv-cache uv run python -m evals.retrieval_eval --verbose
UV_CACHE_DIR=.uv-cache uv build
UV_CACHE_DIR=.uv-cache uv run shardmind-mcp
UV_CACHE_DIR=.uv-cache uv run shardmind serve-mcp
UV_CACHE_DIR=.uv-cache uv run shardmind init-vault
UV_CACHE_DIR=.uv-cache uv run shardmind sync-index
UV_CACHE_DIR=.uv-cache uv run shardmind invoke shardmind_create_note '{"title":"Example","content":"Hello"}'
```

## Current Constraints

- `shardmind_search` defaults to lexical-only (`SHARDMIND_EMBEDDING_BACKEND=none`) with zero
  mandatory ML dependencies; enable `fastembed` (`uv sync --extra semantic`) or `openai-compat`
  for hybrid semantic + BM25 search via RRF fusion. Canonical writes never fail when an embedding
  backend is offline or errors.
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
- `shardmind_append_to_note` appends to managed `Content` or to the external Markdown body.
- External notes have `external-` IDs and require `expected_revision` from `shardmind_get_object`
  for mutations. Preserve unrelated YAML and body text. Keep move and delete identity overrides
  in `system/external-ids/` independent of SQLite.

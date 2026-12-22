# ShardMind

ShardMind is an MCP-first local research memory and citation graph for AI clients. It stores
notes and paper cards as plain, schema-validated Markdown files on disk and pairs them with a
rebuildable SQLite index for search, metadata filtering, wikilink traversal, and context assembly.

Core capabilities:
- **Canonical Markdown storage**: typed notes and structured paper cards with YAML frontmatter,
  nested subfolders, and optional Obsidian / Markdown editor interoperability
- **Hybrid semantic + lexical search**: section-weighted SQLite FTS5/BM25 search by default, with
  optional local ONNX (`fastembed`) or OpenAI-compatible HTTP embeddings fused via Reciprocal Rank
  Fusion (RRF) and graceful lexical fallback
- **Citation graph & context assembly**: deterministic `[[wikilink]]` graph traversal
  (`shardmind_get_links`) and token-budgeted Personalized PageRank context packs
  (`shardmind_get_context`)
- **Strict MCP control plane**: 15 typed, schema-validated tools for creating, editing,
  organizing, syncing, and querying research objects from any MCP client
- **Drift-resilient indexing**: live reconciliation on reads plus incremental sync
  (`shardmind_sync_index`) and full rebuild (`shardmind_reindex_all`)

## Quick Start

Requirements: Python 3.11+ and `uv`.

```bash
# Core install (lexical-only, zero ML dependencies)
uv sync

# Optional: include local ONNX semantic search support
uv sync --extra semantic
```

By default, ShardMind stores canonical Markdown files in `~/Documents/ShardMind` and creates the
folder layout on first run.

```bash
uv run shardmind init-vault
uv run shardmind sync-index
uv run shardmind reindex-all
uv run shardmind-mcp
```

## MCP Client Setup

Any MCP client supporting local stdio servers (Claude Desktop, Cursor, Claude Code, Codex, etc.)
can launch `shardmind-mcp` directly. Merge this entry into your client's `mcpServers` config:

```json
{
  "mcpServers": {
    "ShardMind": {
      "type": "stdio",
      "command": "uv",
      "args": [
        "--directory",
        "/absolute/path/to/shardmind",
        "run",
        "--frozen",
        "--extra",
        "semantic",
        "shardmind-mcp"
      ],
      "env": {
        "SHARDMIND_VAULT_PATH": "/Users/yourname/Documents/ShardMind",
        "SHARDMIND_SQLITE_PATH": "/Users/yourname/Library/Application Support/shardmind/shardmind.sqlite3",
        "SHARDMIND_EMBEDDING_BACKEND": "fastembed",
        "SHARDMIND_EMBEDDING_MODEL": "BAAI/bge-small-en-v1.5"
      }
    }
  }
}
```

If a desktop client does not inherit your shell `PATH`, set `"command"` to the full path to `uv`
(e.g., `/opt/homebrew/bin/uv`). To run lexical-only with zero ML dependencies, omit `"--extra",
"semantic"` and the `SHARDMIND_EMBEDDING_*` variables (and use `uv sync`). Reload or restart your
client after saving.

### Example Prompts

- `Summarize this conversation and save it as a note titled "memory architecture recap", linking related paper cards.`
- `Find [paper] online and save a structured paper card for it.`
- `Search my notes and paper cards about memory systems published since 2024.`
- `Show all notes that cite [paper] and any unresolved wikilinks in my recent notes.`
- `List my current tags and reorganize unread paper cards under library/papers/.`

## Optional Hybrid Semantic Search

Out of the box, `SHARDMIND_EMBEDDING_BACKEND` defaults to `none` (lexical FTS5/BM25 only, zero ML
dependencies, instant startup). Enabling a backend fuses dense vector similarity with BM25 via
RRF and automatically degrades to lexical search if the backend is offline. Canonical Markdown
writes never fail if embeddings error.

### Option A: Local ONNX (`fastembed`)

```bash
uv sync --extra semantic
export SHARDMIND_EMBEDDING_BACKEND=fastembed
# Optional upgrade (defaults to BAAI/bge-small-en-v1.5):
# export SHARDMIND_EMBEDDING_MODEL=Qwen/Qwen3-Embedding-0.6B-Q
```

FastEmbed loads lazily in an isolated worker process that exits after
`SHARDMIND_EMBEDDING_IDLE_SECONDS` (default `300`), releasing 100% of model RAM while
`shardmind-mcp` sits idle. `BAAI/bge-small-en-v1.5` is the fast, lightweight default, and
`Qwen/Qwen3-Embedding-0.6B-Q` is the recommended upgrade for scientific, multilingual, code, or
long notes (32K context). Switching models only requires changing `SHARDMIND_EMBEDDING_MODEL` and
restarting `shardmind-mcp`—stored vectors are scoped by model ID.

### Option B: OpenAI-Compatible HTTP (Ollama / LM Studio / MLX)

Requires no extra Python dependencies. Point ShardMind at any `/v1/embeddings` endpoint (for
example, Ollama running `qwen3-embedding:0.6b` or `embeddinggemma-2`):

```bash
export SHARDMIND_EMBEDDING_BACKEND=openai-compat
export SHARDMIND_EMBEDDING_URL=http://127.0.0.1:11434/v1
export SHARDMIND_EMBEDDING_MODEL=qwen3-embedding:0.6b
```

### Configuration

| Variable | Default | Description |
|---|---|---|
| `SHARDMIND_VAULT_PATH` | `~/Documents/ShardMind` | Canonical Markdown vault directory |
| `SHARDMIND_SQLITE_PATH` | OS app-state dir | Derived SQLite index file path |
| `SHARDMIND_EMBEDDING_BACKEND` | `none` | `none`, `fastembed`, or `openai-compat` |
| `SHARDMIND_EMBEDDING_MODEL` | `BAAI/bge-small-en-v1.5` | Model ID (`fastembed` default; required for `openai-compat`) |
| `SHARDMIND_EMBEDDING_URL` | — | Base URL or `/embeddings` endpoint (`openai-compat`) |
| `SHARDMIND_EMBEDDING_API_KEY` | — | Optional bearer token (`openai-compat`) |
| `SHARDMIND_EMBEDDING_IDLE_SECONDS` | `300` | Worker idle shutdown timeout (`0` keeps model in-process) |
| `SHARDMIND_MIN_SEMANTIC_SCORE` | per-model | Override cosine similarity cutoff (`-1.0` to `1.0`) |

On startup, `shardmind-mcp` automatically syncs disk changes and backfills missing or stale
embeddings for the active model—no manual CLI or tool call is required. The first startup after
enabling embeddings or switching models waits once while vectors are computed; subsequent startups
are instant and skip loading the model when embeddings are already current. `shardmind_sync_index`
(or `uv run shardmind sync-index`) remains available for explicit mid-session refreshes.
`shardmind_search` and `shardmind_get_context` accept an optional `search_mode` parameter:
`"hybrid"` (default; falls back to lexical), `"lexical"`, or `"semantic"` (returns
`EMBEDDINGS_UNAVAILABLE` if disabled/offline).

## MCP Tools

| Tool | Purpose |
|---|---|
| `shardmind_create_note` | Create a typed note (optional `destination` or `relative_path`) |
| `shardmind_append_to_note` | Append text to a note's `Content` section |
| `shardmind_edit_note` | Patch note content, metadata, or incremental tags |
| `shardmind_create_paper_card` | Create a structured paper card under `library/papers/` |
| `shardmind_edit_paper_card` | Patch paper-card sections, metadata, or incremental tags |
| `shardmind_get_object` | Read one object by `id` or `relative_path` |
| `shardmind_list_objects` | List indexed objects with type, path, status, and year filters |
| `shardmind_list_tags` | List distinct tags and document counts |
| `shardmind_search` | Hybrid semantic + BM25 search with metadata filters |
| `shardmind_get_context` | Assemble token-budgeted PPR-ranked context in one call |
| `shardmind_get_links` | Traverse outgoing wikilinks, backlinks, and unresolved links |
| `shardmind_move_object` | Move an object to a new allowed path while preserving its ID |
| `shardmind_delete_object` | Delete an object from disk and the derived index |
| `shardmind_sync_index` | Incrementally sync disk changes and backfill embeddings |
| `shardmind_reindex_all` | Full rebuild of the derived SQLite index from the vault |

## Vault Layout & Interoperability

- The Markdown vault on disk is canonical; the SQLite index is derived and rebuildable.
- `notes/**`, `archive/**`, and `library/**` (except `library/papers/**`) hold notes.
- `library/papers/**` is reserved for paper cards.
- `assets/**` (attachments) and `system/**` (ShardMind internals) are non-indexable.
- Internal references use Markdown `[[wikilinks]]` with file stems (not frontmatter titles);
  object-returning tools include a `wikilink` field for this.
- Because files are standard Markdown with YAML frontmatter and hierarchical `tag/subtag` tags,
  you can open the vault directly in [Obsidian](https://obsidian.md) or any Markdown editor.
  ShardMind tolerates manual edits and skips non-ShardMind files cleanly.

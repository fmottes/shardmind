# ShardMind

ShardMind is an MCP-first local research memory and citation graph for AI clients. It stores
typed notes and paper cards alongside ordinary Markdown files. A rebuildable SQLite index
supports search, metadata filtering, wikilink traversal, and context assembly.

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
| `SHARDMIND_SQLITE_PATH` | Per-vault app-state path | Derived SQLite index file path |
| `SHARDMIND_EMBEDDING_BACKEND` | `none` | `none`, `fastembed`, or `openai-compat` |
| `SHARDMIND_EMBEDDING_MODEL` | `BAAI/bge-small-en-v1.5` | Model ID (`fastembed` default; required for `openai-compat`) |
| `SHARDMIND_EMBEDDING_URL` | — | Base URL or `/embeddings` endpoint (`openai-compat`) |
| `SHARDMIND_EMBEDDING_API_KEY` | — | Optional bearer token (`openai-compat`) |
| `SHARDMIND_EMBEDDING_IDLE_SECONDS` | `300` | Worker idle shutdown timeout (`0` keeps model in-process) |
| `SHARDMIND_EMBEDDING_TIMEOUT_SECONDS` | Backend-specific | Positive override in seconds for FastEmbed worker requests and OpenAI-compatible HTTP timeouts |
| `SHARDMIND_MIN_SEMANTIC_SCORE` | per-model | Override cosine similarity cutoff (`-1.0` to `1.0`) |

On startup, `shardmind-mcp` automatically syncs disk changes and backfills missing or stale
embeddings for the active model before serving requests. Changing the backend, document prefix,
endpoint or requested vector dimensions can trigger a new backfill. Vectors for previous
profiles remain available if you switch back. Startup skips model loading when vectors are current.

FastEmbed workers allow 120 seconds per group of up to 16 texts, plus 900 seconds on the
first request to a new worker for model download and loading. The HTTP backend defaults to
a 30-second socket timeout. Setting `SHARDMIND_EMBEDDING_TIMEOUT_SECONDS` replaces these
defaults with a fixed value, including during model startup. In-process FastEmbed has no
worker deadline.

Use `shardmind_sync_index` (or `uv run shardmind sync-index`) for mid-session refreshes.
`shardmind_search` and `shardmind_get_context` accept an optional `search_mode` parameter:
`"hybrid"` (default; falls back to lexical), `"lexical"`, or `"semantic"` (returns
`EMBEDDINGS_UNAVAILABLE` if disabled/offline).

## MCP Tools

| Tool | Purpose |
|---|---|
| `shardmind_create_note` | Create a typed note (optional `destination` or `relative_path`) |
| `shardmind_append_to_note` | Append to a managed note’s `Content` section or an external file’s body |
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

- The Markdown vault on disk is canonical. The SQLite index is derived and rebuildable.
- `notes/**`, `archive/**`, and `library/**` (except `library/papers/**`) hold notes.
- `library/papers/**` is reserved for paper cards.
- `assets/**` (attachments) and `system/**` (ShardMind internals) are non-indexable.
- Use the returned `wikilink` file stem for Markdown `[[wikilinks]]`.
- Use real directories and files within the vault. ShardMind rejects symlinks below the vault root.

### Working with existing Markdown

Sync discovers UTF-8 `.md` files recursively in the note folders. Ordinary files appear as
`type: note` with `ownership: external`. They participate in search, tag filters, wikilinks,
embeddings and context assembly. Discovery leaves the files unchanged. The title comes from
YAML, the first top-level heading, or the filename. `sections.content` contains the body after
any YAML header. Editing this field replaces the body. Appending adds text at the end. Only
an explicit metadata edit can add a YAML header.

If you configure an OpenAI-compatible endpoint, ShardMind sends text from indexed files,
including external notes, to that endpoint for embedding during sync. Keep the default
`none` backend or use local inference for a vault that must remain on your machine.

ShardMind recognizes managed files by their frontmatter type and ID (`note-` or `paper-`
followed by 32 lowercase hexadecimal characters). Older prefixed IDs remain discoverable for
paper cards in the protected folder and notes with creation and update timestamps and
provenance. Content and metadata edits still require a schema-valid managed ID. ShardMind can read a
legacy managed header with one line of unescaped inner double quotes. Unrelated edits preserve
that line. Editing the affected field writes valid YAML. Sync skips other recognizable damage
to managed headers. Restore the YAML and sync again to recover the original ID.

A managed note with a missing `# Content` heading still accepts metadata changes. Restore the
heading before appending or replacing the body. Ambiguous section or YAML edits can return
`INVALID_INPUT` to protect unrelated content.

1. Call `shardmind_get_object` with `relative_path` or `id` and read `ownership` and `revision`.
2. Pass the returned `id` and `expected_revision` equal to that revision when appending, editing,
   moving or deleting external Markdown. Revision checks are optional for managed objects.
3. Read again after a change. On `WRITE_CONFLICT`, review the current file and any duplicate
   IDs before retrying. A successful response with `warnings` means the file change was saved.
   Follow the repair guidance in the warning. Repeating a saved append will duplicate it.

External IDs initially derive from the relative path. A manual rename can change the ID, and
a new file at an old path can inherit its ID. Use `shardmind_move_object` to retain identity.
Keep `system/external-ids/` with your vault backups. It stores identity overrides for tool
moves and deletes. Cooperating ShardMind processes share a vault lock. Other editors can
still write between the last revision check and the filesystem operation. On volumes without
hard links, creates and moves use an exclusive copy. A competing file is protected, though a
reader could see a copy in progress.

After copying files by hand, run sync before editing by ID. Sync, rebuilds and reads of
duplicate paths record conflicts. Edits recheck those known copies. A new copy that ShardMind
has yet to discover will not block a write to the indexed original. Creating a paper or
changing its title, URL or citekey also checks paper file timestamps and sizes to catch
manual changes before enforcing uniqueness.

### Index maintenance

Schema v6 binds each index to a resolved vault path. An upgrade from v5 preserves vectors
and refreshes external metadata on the next sync. Older recognized indexes are rebuilt
from Markdown and their vectors are recomputed on the next sync. For an unrecognized database,
a newer schema, or an index bound to another vault, choose a fresh `SHARDMIND_SQLITE_PATH`.
Incremental sync compares size and modification time. Run `shardmind_reindex_all` after
restoring files with preserved timestamps and sizes.

Hybrid search ranks document IDs before fetching snippets and tags for the requested page.
Path filters match exact, case-sensitive folder boundaries. Run `uv run python -m evals.retrieval_eval --json` to check document
embedding coverage, effective modes and the `degraded` flag before comparing retrieval scores.
Context requests with only explicit seeds skip search and return a null `search_mode`.

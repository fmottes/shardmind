# Semantic search and environment settings

Out of the box, `SHARDMIND_EMBEDDING_BACKEND` defaults to `none` (lexical FTS5/BM25 only, zero ML
dependencies, instant startup). Enabling a backend fuses dense vector similarity with BM25 via
RRF and automatically degrades to lexical search if the backend is offline. Canonical Markdown
writes never fail if embeddings error.

## Option A: Local ONNX (`fastembed`)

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

## Option B: OpenAI-Compatible HTTP (Ollama / LM Studio / MLX)

Requires no extra Python dependencies. Point ShardMind at any `/v1/embeddings` endpoint (for
example, Ollama running `qwen3-embedding:0.6b` or `embeddinggemma-2`):

```bash
export SHARDMIND_EMBEDDING_BACKEND=openai-compat
export SHARDMIND_EMBEDDING_URL=http://127.0.0.1:11434/v1
export SHARDMIND_EMBEDDING_MODEL=qwen3-embedding:0.6b
```

## Configuration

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

Set these values on the process that opens the vault. For [stdio](stdio.md), put them
in the client's server environment. For [HTTP](http.md), configure the service once and
restart it. A service manager generally does not inherit your interactive shell settings.
Use `uv run --extra semantic shardmind-mcp --transport streamable-http` for a local
FastEmbed server, or the installed executable from the semantic environment.

An OpenAI-compatible backend receives text from your queries and indexed Markdown,
including external notes. Choose a trusted endpoint. The embedding API key and the
local MCP bearer token are independent.

Other controls include `SHARDMIND_EMBEDDING_CACHE_DIR`, `SHARDMIND_EMBEDDING_DIMENSIONS`,
`SHARDMIND_EMBEDDING_QUERY_PREFIX` and `SHARDMIND_EMBEDDING_DOCUMENT_PREFIX`. Leave
prefixes unset for model defaults. An empty string disables the corresponding prefix.

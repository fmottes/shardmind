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

## Quick start

From the checkout with Python 3.11+ and [uv](https://docs.astral.sh/uv/), run

```bash
uv sync --frozen
uv run shardmind init-vault
uv run shardmind sync-index
```

The default vault is `~/Documents/ShardMind`. Choose [stdio](docs/stdio.md) for a client
that starts its own server, or [Streamable HTTP](docs/http.md) to share a local server
and embedding worker across clients. Both expose the same 15 tools.

| Setup guide | What it covers |
|---|---|
| [Installation](docs/install.md) | Vault paths, initial sync and upgrades |
| [HTTP clients](docs/clients.md) | Codex, Claude Code, Cursor, VS Code and Claude Desktop |
| [Background services](docs/services.md) | macOS, Linux and Windows |
| [Search configuration](docs/embeddings.md) | Lexical search, FastEmbed and OpenAI-compatible backends |

### Example Prompts

- `Summarize this conversation and save it as a note titled "memory architecture recap", linking related paper cards.`
- `Find [paper] online and save a structured paper card for it.`
- `Search my notes and paper cards about memory systems published since 2024.`
- `Show all notes that cite [paper] and any unresolved wikilinks in my recent notes.`
- `List my current tags and reorganize unread paper cards under library/papers/.`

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
Incremental sync compares size and modification time. If directory enumeration or reading a
Markdown file fails due to permissions or an I/O error, sync and rebuild stop before applying
the incomplete scan. Restore access and retry. Missing files still count as deletions.
Run `shardmind_reindex_all` after
restoring files with preserved timestamps and sizes.

Hybrid search ranks document IDs before fetching snippets and tags for the requested page.
Path filters match exact, case-sensitive folder boundaries. Run `uv run python -m evals.retrieval_eval --json` to check document
embedding coverage, effective modes and the `degraded` flag before comparing retrieval scores.
Context requests with only explicit seeds skip search and return a null `search_mode`.

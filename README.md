# ShardMind

ShardMind is an MCP-first local research memory and citation graph for AI clients. It stores
notes and paper cards as canonical, schema-validated Markdown files on disk and pairs them with
a rebuildable SQLite index for full-text search, metadata filtering, and wikilink graph traversal.

Core capabilities:
- **Canonical local Markdown storage**: typed notes and structured paper cards with YAML
  frontmatter, nested subfolders, and strict write validation
- **Full-text search and filtering**: section-weighted SQLite FTS5/BM25 lexical search with tag,
  path, object-type, reading-status, and publication-year filters (semantic ranking is deferred)
- **Wikilink and citation graph**: deterministic extraction of Markdown `[[wikilinks]]` into a
  traversable graph (`shardmind_get_links`) covering outgoing links, incoming backlinks/citations,
  and unresolved targets
- **Strict MCP control plane**: 14 typed, schema-validated tools for creating, editing,
  reorganizing, syncing, and querying research objects from any MCP-capable client
- **Drift-resilient indexing**: live reconciliation on reads plus incremental sync
  (`shardmind_sync_index`) and full rebuild (`shardmind_reindex_all`)

## Markdown & Editor Interoperability

Because the vault is plain Markdown with YAML frontmatter, `[[wikilinks]]`, and hierarchical
`tag/subtag` syntax, it can optionally be opened directly in [Obsidian](https://obsidian.md) or
any Markdown editor. ShardMind is standalone—it does not depend on Obsidian—and treats the vault
as a shared user workspace, tolerating manual edits and skipping non-ShardMind Markdown files
without failing.

## Install

Requirements:
- Python 3.11+
- `uv`

Install the project and contributor tooling:

```bash
uv sync --extra dev
```

Run the supported local checks before opening a PR:

```bash
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run python -m unittest discover -s tests -v
uv build
```

## Run

By default, ShardMind uses `~/Documents/ShardMind` as its local Markdown vault if
`SHARDMIND_VAULT_PATH` is not set. On first startup, it creates the required folder structure
inside that vault.

Useful commands:

```bash
uv run shardmind init-vault
uv run shardmind reindex-all
uv run shardmind sync-index
uv run shardmind-mcp
```

You can also override paths explicitly:

```bash
export SHARDMIND_VAULT_PATH="$HOME/Documents/ShardMind"
export SHARDMIND_SQLITE_PATH="$HOME/Library/Application Support/shardmind/shardmind.sqlite3"
uv run shardmind-mcp
```

## MCP Client Setup

Any MCP-capable client that supports local stdio servers (Claude Desktop, Cursor, Claude Code,
Codex, etc.) can launch `shardmind-mcp` directly—you do not need to start it manually in a
separate terminal during normal use.

### Example: Claude Desktop

Note: MCPB-style packaging for the newer in-app installation flow can be added later. For now,
configure the stdio server via Claude Desktop's config file:

1. Open `Claude Desktop`.
2. Go to `Settings > Developer`.
3. Click `Edit Config`.
4. Add the `ShardMind` MCP server entry below to the config JSON.

```json
{
  "mcpServers": {
    "ShardMind": {
      "type": "stdio",
      "command": "/opt/homebrew/bin/uv",
      "args": [
        "--directory",
        "/absolute/path/to/shardmind",
        "run",
        "--frozen",
        "shardmind-mcp"
      ],
      "env": {
        "SHARDMIND_VAULT_PATH": "/Users/yourname/Documents/ShardMind",
        "SHARDMIND_SQLITE_PATH": "/Users/yourname/Library/Application Support/shardmind/shardmind.sqlite3"
      }
    }
  }
}
```

If your config already contains other top-level keys such as `preferences`, keep them and merge in
the `mcpServers.ShardMind` block.

After saving the config:

1. Quit Claude Desktop completely.
2. Reopen Claude Desktop.
3. Start a new chat.
4. Try prompts like:
   - `Use ShardMind to create a note titled "test note" with content "hello from MCP".`
   - `Use ShardMind to create a note with relative_path "archive/2026/test-note.md" and content "hello from MCP".`
   - `Use ShardMind to create a paper card titled "test paper" with sections.summary set to "example takeaway".`
   - `Use ShardMind to create a paper card with relative_path "library/papers/ml/test-paper.md" and sections.notes set to "example abstract".`
   - `Use ShardMind to search for "hello".`

## Exported MCP Tools

- `shardmind_create_note`
- `shardmind_append_to_note`
- `shardmind_edit_note`
- `shardmind_create_paper_card`
- `shardmind_edit_paper_card`
- `shardmind_get_context`
- `shardmind_get_links`
- `shardmind_get_object`
- `shardmind_move_object`
- `shardmind_delete_object`
- `shardmind_reindex_all`
- `shardmind_sync_index`
- `shardmind_list_objects`
- `shardmind_list_tags`
- `shardmind_search`

## Suggested Prompts

Once your MCP client is connected to `ShardMind`, prompts like these work well:

- `Summarize this conversation and save it as a note in ShardMind titled "memory architecture recap", linking any related paper cards.`
- `Find [relevant paper] online and save a structured paper card for it in ShardMind.`
- `Search ShardMind for my notes and paper cards about memory systems published since 2024.`
- `Show all notes that cite [paper] and any unresolved wikilinks in my recent notes.`
- `List my current ShardMind tags and reorganize unread paper cards under library/papers/.`

## Architecture & Vault Policy

- `dev-docs/` is scratch/reference material and not part of the runtime product surface.
- The Markdown vault on disk is canonical; the SQLite index is derived and rebuildable.
- `system/**` is non-indexable and reserved for ShardMind internals.
- `assets/**` is attachment storage, not note or paper-card storage.
- `library/papers/**` is reserved for paper cards and their subfolders.
- Notes may be created under `notes/**`, `archive/**`, or `library/**` except `library/papers/**`.
- `shardmind_create_note` and `shardmind_create_paper_card` accept optional `relative_path`
  parameters for explicit nested placement; edit, move, and delete flows remain ID-based after
  creation.
- `shardmind_move_object` moves an existing object by ID to a new allowed `relative_path` without
  changing its ID.
- `shardmind_delete_object` deletes an existing object by ID and removes it from the derived index.
- `shardmind_reindex_all` manually rebuilds the derived SQLite index from the vault and reports any
  skipped malformed, duplicate-ID, or duplicate-citekey paths, using the same rebuild pipeline as
  `uv run shardmind reindex-all` (the supported repair path after manual vault edits or index
  drift).
- `shardmind_sync_index` incrementally synchronizes the derived SQLite index with changed, added,
  or removed vault files.
- Object-returning tools (`shardmind_get_object`, `shardmind_list_objects`, `shardmind_search`,
  `shardmind_get_links`, and write tools) return `note_title` or `paper_title` plus a `wikilink`
  file stem so MCP clients can create valid `[[wikilink]]` references without confusing frontmatter
  title with link target.
- `shardmind_get_links` traverses resolved outgoing wikilinks, incoming backlinks/citations, and
  unresolved outgoing wikilink targets from the derived SQLite link graph.
- `shardmind_get_context` assembles a token-budgeted Markdown context payload from lexical search
  hits and/or explicit seed IDs, expanded over the wikilink graph and ranked with query-time
  Personalized PageRank.

# One stdio server per client

[Install ShardMind](install.md) first. The client launches a process when it needs the tools.
No background service or listening socket is required. Each process has its own cache and
can load its own embedding model. Choose [shared HTTP](http.md) to share those resources.

## Codex

Merge this into `~/.codex/config.toml` and replace the checkout path.

```toml
[mcp_servers.shardmind]
command = "uv"
args = ["--directory", "/absolute/path/to/shardmind", "run", "--frozen", "shardmind-mcp"]
```

## Claude Code

```bash
claude mcp add --scope user --transport stdio shardmind -- uv --directory /absolute/path/to/shardmind run --frozen shardmind-mcp
```

## Claude Desktop and Cursor

For lexical search use the following entry in Claude Desktop's developer configuration
or Cursor's `~/.cursor/mcp.json`. Preserve any other entries.

```json
{"mcpServers":{"shardmind":{"command":"uv","args":["--directory","/absolute/path/to/shardmind","run","--frozen","shardmind-mcp"]}}}
```

For VS Code use the `servers` key and set `"type": "stdio"` inside the server entry.

## Example with local semantic search on macOS

Use this alternative entry for clients with an `mcpServers` configuration. Adjust the paths for your account.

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

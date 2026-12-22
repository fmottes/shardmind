# Connect local clients to one HTTP server

Start [the server](http.md) first. Back up your settings and replace only the existing
ShardMind entry. Keep its name if other settings refer to it. Replace `YOUR_TOKEN` with
the server token. Store these examples in private user settings, outside version control.
For an unauthenticated server omit the authorization header or bridge environment entry.

## Codex

In `~/.codex/config.toml` replace the old command and remove its `.env` subsection.
[Codex configuration](https://developers.openai.com/codex/mcp/) also supports
`bearer_token_env_var` if the app inherits the token from its environment.

```toml
[mcp_servers.shardmind]
url = "http://127.0.0.1:38457/mcp"
http_headers = { Authorization = "Bearer YOUR_TOKEN" }
```

## Cursor

Merge into `~/.cursor/mcp.json`. See [Cursor's MCP guide](https://cursor.com/guides/coding-agent-mcp).

```json
{
  "mcpServers": {
    "ShardMind": {
      "url": "http://127.0.0.1:38457/mcp",
      "headers": {"Authorization": "Bearer YOUR_TOKEN"}
    }
  }
}
```

## Claude Code

Use the same JSON as Cursor with `"type": "http"` inside the ShardMind entry in
`~/.claude.json` under `mcpServers`. Close Claude Code before manually editing it.
For a new user entry, [the CLI](https://code.claude.com/docs/en/mcp) also supports

```bash
claude mcp add --transport http --scope user ShardMind http://127.0.0.1:38457/mcp \
  --header "Authorization: Bearer $SHARDMIND_HTTP_TOKEN"
```

Set the shell variable first. Check the connection with `/mcp`.

## VS Code

Run **MCP: Open User Configuration** and merge the following into your
[MCP configuration](https://code.visualstudio.com/docs/copilot/reference/mcp-configuration).

```json
{
  "servers": {
    "ShardMind": {
      "type": "http",
      "url": "http://127.0.0.1:38457/mcp",
      "headers": {"Authorization": "Bearer YOUR_TOKEN"}
    }
  }
}
```

## Claude Desktop and other stdio clients

Use the local developer configuration. A cloud connector cannot reach your laptop's
loopback address. This adapter starts a small process that forwards tool discovery and
calls to the shared server. It opens no index or embedding worker.

```json
{
  "mcpServers": {
    "ShardMind": {
      "command": "/absolute/path/to/shardmind/.venv/bin/shardmind-mcp",
      "args": ["--transport", "stdio-bridge", "--port", "38457"],
      "env": {"SHARDMIND_HTTP_TOKEN": "YOUR_TOKEN"}
    }
  }
}
```

On Windows use the full path to `.venv/Scripts/shardmind-mcp.exe`.
Start the HTTP service before opening the client. If the service restarts, the bridge
reconnects on the next request. Refresh the tool list if discovery failed. If a connection
drops during a write, check the object before retrying. The bridge never retries writes.

## Check the result

Fully restart each client. Confirm that 15 ShardMind tools appear once. Ask it to call
`shardmind_list_objects` and check that you recognize the vault. If this fails, see
[HTTP troubleshooting](http.md#access-and-troubleshooting).

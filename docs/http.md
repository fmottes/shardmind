# Shared Streamable HTTP

[Install](install.md) once. Run one server per vault. Each server shares a query cache,
SQLite connection and optional embedding provider across connected clients. Tool calls
and sync run serially on one worker thread. A long backfill can delay other calls.
The HTTP event loop remains available while that work runs.

When upgrading from port `8765`, change your client URLs to port `38457` and restart
the service and clients together. To keep the old URL, pass `--port 8765` to the HTTP
server and any stdio bridges.

## Start in a terminal

For a persistent setup, follow the [background service guide](services.md) instead.
For a foreground session, generate a token and keep the terminal open. On macOS or Linux

```bash
export SHARDMIND_HTTP_TOKEN="$(uv run python -c 'import secrets; print(secrets.token_urlsafe(32))')"
uv run shardmind-mcp --transport streamable-http
```

In PowerShell

```powershell
$env:SHARDMIND_HTTP_TOKEN = uv run python -c "import secrets; print(secrets.token_urlsafe(32))"
uv run shardmind-mcp --transport streamable-http
```

Copy the token privately to your [client settings](clients.md) before starting the server.
Generating a new token requires updating the clients. For repeated use, load a saved
secret from a private environment or service configuration. Never commit it.

| Setting | Default | Effect |
|---|---|---|
| `--transport` | `stdio` | `streamable-http` starts the listener. `stdio-bridge` forwards to it. |
| `--port` | `38457` | Port from 1 to 65535. Change it in every client and bridge too. |
| `--sync-interval` | `60` | Seconds after each HTTP sync before the next one. Zero disables periodic sync. |
| `SHARDMIND_HTTP_TOKEN` | Unset | When set, requires a bearer token. Empty values are rejected. |

`uv run shardmind serve-mcp` accepts the same options. Add `--extra semantic` after
`uv run` when using [FastEmbed](embeddings.md). Clients can connect and list tools during
startup sync. Vault operations wait until the initial sync finishes. Reconnecting a client does not trigger a sync. For immediate discovery
after manual edits, call `shardmind_sync_index`.

## Access and troubleshooting

Use exactly `http://127.0.0.1:38457/mcp`. Only loopback is supported. Clients inside
containers or remote IDE sessions may run on another host. Run the client locally.
Keep the token enabled on shared machines. Without a token, local processes can invoke
every tool, including writes and deletes. Host and Origin checks alone do not authenticate callers.

- **Address already in use** — Check for a running background service before launching
  another server. A port conflict stops startup before ShardMind opens the vault.
- **Connection refused** — Check the server log, port and startup sync progress.
- **401** — Check the bearer token. An unauthenticated `curl -i http://127.0.0.1:38457/mcp`
  should return 401 on a protected service.
- **421 or 403** — Use the exact numeric host and port. If supplied, Origin must match
  the server origin. Browser-based clients on other origins are unsupported.
- **Duplicate tools** — Disable the old stdio entry in that client.
- **Slow calls** — Check whether a sync or model load is in progress. After a timeout,
  verify the current object before retrying a write.

Stop with Ctrl+C. To return to [standalone stdio](stdio.md), restore the client command,
arguments and vault environment, then restart the client. The vault format stays the same.

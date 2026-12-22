# Install from source

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) and Git. Use Python 3.11
or later. Run the commands from a checkout that will stay in place if you install a service.

```bash
git clone https://github.com/fmottes/shardmind.git
cd shardmind
uv sync --frozen
```

For FastEmbed, use `uv sync --frozen --extra semantic` on every install or upgrade.
A plain `uv sync` or `uv run --exact` can remove optional packages from a shared
`.venv`. Use `uv run --no-sync shardmind ...` to run the installed CLI without changing it.

## Choose the vault

The default is `~/Documents/ShardMind`. To use a different directory, set
`SHARDMIND_VAULT_PATH` before initializing. Use absolute paths. For example, on macOS or Linux

```bash
export SHARDMIND_VAULT_PATH="$HOME/Documents/Research"
```

In PowerShell use `$env:SHARDMIND_VAULT_PATH = "$HOME\Documents\Research"`.

Set the same path in your stdio client or HTTP service. Each vault gets a separate derived
SQLite index by default. Reuse your existing `SHARDMIND_SQLITE_PATH` if you previously
specified one. Keep separate databases for distinct vaults.

```bash
uv run shardmind init-vault
uv run shardmind sync-index
uv run shardmind invoke shardmind_list_objects '{}'
```

An empty list is normal for a new vault. Put ordinary Markdown under `notes/`, `archive/`
or `library/`. Reserve `library/papers/` for paper cards. See the
[vault rules](../README.md#vault-layout--interoperability) before importing existing notes.

## Connect a client

- [Stdio](stdio.md) starts a private server for each client.
- [HTTP](http.md) runs one local server for several clients. Start it manually or
  [at login](services.md), then [connect the clients](clients.md).
- [Semantic search](embeddings.md) is optional. Lexical search works without model downloads.

## Upgrade

Back up the vault, including `system/`. Stop the service or close stdio clients, update the
checkout, then run `uv sync --frozen` again. Include `--extra semantic` if you use FastEmbed.
Restart the service or clients. The startup sync updates the index. Reserve
`shardmind_reindex_all` for [index repair](../README.md#index-maintenance).

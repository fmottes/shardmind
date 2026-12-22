# Run ShardMind at login

Complete [installation](install.md) first. Stop any foreground HTTP server on the same port.
Use a stable checkout path. Set vault, database and [embedding settings](embeddings.md) in
the service environment. After setup, [connect clients](clients.md).

If this checkout also serves FastEmbed, keep `--extra semantic` on `uv sync` and
use `uv run --no-sync` for CLI commands to leave the service environment intact.

## macOS LaunchAgent

From the checkout, run this once. It creates a private plist and generates a bearer token.
The example uses the default vault and index. For a custom vault, change the vault path and
omit the SQLite override or set its matching database. Adjust `env` before running.
The script refuses to overwrite an existing job file.

```bash
uv run --no-sync python - <<'PY'
import os, plistlib, secrets
from pathlib import Path

home = Path.home()
label = "local.shardmind.mcp"
agent = home / "Library/LaunchAgents" / f"{label}.plist"
agent.parent.mkdir(parents=True, exist_ok=True)
logs = home / "Library/Logs/ShardMind"
logs.mkdir(mode=0o700, parents=True, exist_ok=True)
binary = Path.cwd() / ".venv/bin/shardmind-mcp"
assert binary.is_file(), "Run uv sync in the ShardMind checkout first"
env = {
    "SHARDMIND_VAULT_PATH": str(home / "Documents/ShardMind"),
    "SHARDMIND_SQLITE_PATH": str(home / "Library/Application Support/shardmind/shardmind.sqlite3"),
    "SHARDMIND_EMBEDDING_BACKEND": "none",
    "SHARDMIND_HTTP_TOKEN": secrets.token_urlsafe(32),
}
job = {
    "Label": label,
    "ProgramArguments": [str(binary), "--transport", "streamable-http"],
    "EnvironmentVariables": env,
    "RunAtLoad": True,
    "KeepAlive": {"SuccessfulExit": False},
    "ThrottleInterval": 15,
    "StandardOutPath": str(logs / "stdout.log"),
    "StandardErrorPath": str(logs / "stderr.log"),
}
with os.fdopen(os.open(agent, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as out:
    plistlib.dump(job, out)
PY
agent="$HOME/Library/LaunchAgents/local.shardmind.mcp.plist"
plutil -lint "$agent" && launchctl bootstrap "gui/$(id -u)" "$agent"
```

Copy the generated token to the clipboard, paste into private client settings, then clear
the clipboard. Avoid clipboard managers that retain secrets.

```bash
agent="$HOME/Library/LaunchAgents/local.shardmind.mcp.plist"
/usr/libexec/PlistBuddy -c 'Print :EnvironmentVariables:SHARDMIND_HTTP_TOKEN' "$agent" | tr -d '\n' | pbcopy
```

Check the listener and logs. If macOS asks for Documents access, allow the service to read
the vault. Keep the checkout and virtual environment at their configured paths.

```bash
lsof -nP -iTCP:38457 -sTCP:LISTEN
tail -n 30 "$HOME/Library/Logs/ShardMind/stderr.log"
```

Restart after a code upgrade with `launchctl kickstart -k "gui/$(id -u)/local.shardmind.mcp"`
when no writes are running. To change the environment or executable, unload first, edit
the plist and bootstrap again. To uninstall, stop after unloading and move the plist out
of LaunchAgents. Keep the file private because it contains the token.

```bash
agent="$HOME/Library/LaunchAgents/local.shardmind.mcp.plist"
launchctl bootout "gui/$(id -u)/local.shardmind.mcp"
# After editing the plist, reload it
launchctl bootstrap "gui/$(id -u)" "$agent"
```

## Linux with systemd

Create `~/.config/systemd/user/shardmind.service` with an absolute executable path.

```ini
[Unit]
Description=ShardMind MCP

[Service]
ExecStart=/absolute/path/to/shardmind/.venv/bin/shardmind-mcp --transport streamable-http
EnvironmentFile=%h/.config/shardmind.env
Restart=on-failure
RestartSec=15

[Install]
WantedBy=default.target
```

Create a private `~/.config/shardmind.env` with mode 600 containing
`SHARDMIND_HTTP_TOKEN=YOUR_TOKEN` and any other settings, one assignment per line.
Use a random token as in the [HTTP guide](http.md). Then run

```bash
systemctl --user daemon-reload
systemctl --user enable --now shardmind.service
journalctl --user -u shardmind.service -n 30
```

Use `systemctl --user restart shardmind.service` after changing the environment.
Stop automatic startup with `systemctl --user disable --now shardmind.service`.

## Windows Task Scheduler

Create a task for your account with an **At log on** trigger. Choose **Run only when user
is logged on**. Configure the action to start the absolute path to
`.venv\Scripts\shardmind-mcp.exe` with arguments `--transport streamable-http`.
Set **Start in** to the checkout folder. Disable the execution time limit and configure
restart on failure. Choose **Do not start a new instance**.

Set `SHARDMIND_HTTP_TOKEN` and optional vault settings in the account environment before
signing in again. Keep secrets out of task arguments. Start the task and verify the
[HTTP connection](http.md#access-and-troubleshooting). End and disable the task to revert.

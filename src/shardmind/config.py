"""Configuration and project path helpers."""

from __future__ import annotations

import hashlib
import math
import os
import platform
from dataclasses import dataclass
from pathlib import Path


def find_project_root(start: Path | None = None) -> Path:
    current = (start or Path(__file__)).resolve()
    for candidate in [current, *current.parents]:
        if (candidate / "pyproject.toml").exists():
            return candidate
    raise RuntimeError("Could not locate project root from pyproject.toml.")


def bundled_shared_path() -> Path:
    return Path(__file__).resolve().parent / "_bundled" / "shared"


def resolve_shared_path(project_root: Path | None) -> Path:
    override = (os.environ.get("SHARDMIND_SHARED_PATH") or "").strip()
    if override:
        return Path(override).expanduser()
    if project_root is not None:
        repo_shared = project_root / "shared"
        if repo_shared.exists():
            return repo_shared
    bundled = bundled_shared_path()
    if bundled.exists():
        return bundled
    if project_root is not None:
        return project_root / "shared"
    raise RuntimeError("Could not locate shared runtime assets.")


def default_vault_path(home: Path | None = None) -> Path:
    return (home or Path.home()) / "Documents" / "ShardMind"


def default_state_dir(home: Path | None = None) -> Path:
    base_home = home or Path.home()
    system = platform.system()
    if system == "Darwin":
        return base_home / "Library" / "Application Support" / "shardmind"
    if system == "Windows":
        appdata = os.environ.get("APPDATA")
        if appdata:
            return Path(appdata) / "shardmind"
        return base_home / "AppData" / "Roaming" / "shardmind"
    xdg_state_home = os.environ.get("XDG_STATE_HOME")
    if xdg_state_home:
        return Path(xdg_state_home) / "shardmind"
    return base_home / ".local" / "state" / "shardmind"


def _parse_non_negative_float(name: str, raw: str, default: float) -> float:
    cleaned = raw.strip()
    if not cleaned:
        return default
    try:
        value = float(cleaned)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}.") from exc
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{name} must be a finite number >= 0, got {value}.")
    return value


def _parse_optional_positive_int(name: str, raw: str) -> int | None:
    cleaned = raw.strip()
    if not cleaned:
        return None
    try:
        value = int(cleaned)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer, got {raw!r}.") from exc
    if value <= 0:
        raise ValueError(f"{name} must be > 0, got {value}.")
    return value


def _parse_optional_score(name: str, raw: str) -> float | None:
    cleaned = raw.strip()
    if not cleaned:
        return None
    try:
        value = float(cleaned)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number between -1.0 and 1.0, got {raw!r}.") from exc
    if not math.isfinite(value) or not -1.0 <= value <= 1.0:
        raise ValueError(f"{name} must be a finite number between -1.0 and 1.0, got {value}.")
    return value


@dataclass(slots=True)
class Settings:
    project_root: Path | None
    vault_path: Path
    sqlite_path: Path
    shared_path: Path
    default_note_destination: str = "inbox"
    embedding_backend: str = "none"
    embedding_model: str = ""
    embedding_url: str = ""
    embedding_api_key: str = ""
    embedding_cache_dir: Path | None = None
    embedding_idle_seconds: float = 300.0
    embedding_timeout_seconds: float | None = None
    embedding_dimensions: int | None = None
    embedding_query_prefix: str | None = None
    embedding_document_prefix: str | None = None
    min_semantic_score: float | None = None

    @classmethod
    def load(cls) -> Settings:
        try:
            project_root = find_project_root()
        except RuntimeError:
            project_root = None
        vault_raw = (os.environ.get("SHARDMIND_VAULT_PATH") or "").strip()
        vault_path = Path(vault_raw).expanduser() if vault_raw else default_vault_path()
        state_dir = default_state_dir()
        if vault_path.resolve() != default_vault_path().resolve():
            key = hashlib.sha256(os.fsencode(vault_path.resolve())).hexdigest()[:24]
            state_dir = state_dir / "vaults" / key
        sqlite_raw = (os.environ.get("SHARDMIND_SQLITE_PATH") or "").strip()
        sqlite_path = (
            Path(sqlite_raw).expanduser() if sqlite_raw else state_dir / "shardmind.sqlite3"
        )
        shared_path = resolve_shared_path(project_root)
        default_note_destination = (
            os.environ.get("SHARDMIND_DEFAULT_NOTE_DESTINATION") or "inbox"
        ).strip().lower() or "inbox"
        embedding_backend = (
            os.environ.get("SHARDMIND_EMBEDDING_BACKEND") or "none"
        ).strip() or "none"
        embedding_model = (os.environ.get("SHARDMIND_EMBEDDING_MODEL") or "").strip()
        embedding_url = (os.environ.get("SHARDMIND_EMBEDDING_URL") or "").strip()
        embedding_api_key = (os.environ.get("SHARDMIND_EMBEDDING_API_KEY") or "").strip()
        cache_dir_raw = (os.environ.get("SHARDMIND_EMBEDDING_CACHE_DIR") or "").strip()
        embedding_cache_dir = Path(cache_dir_raw).expanduser() if cache_dir_raw else None
        embedding_idle_seconds = _parse_non_negative_float(
            "SHARDMIND_EMBEDDING_IDLE_SECONDS",
            os.environ.get("SHARDMIND_EMBEDDING_IDLE_SECONDS") or "",
            300.0,
        )
        timeout_key = "SHARDMIND_EMBEDDING_TIMEOUT_SECONDS"
        timeout_raw = os.environ.get(timeout_key, "").strip()
        embedding_timeout_seconds = (
            _parse_non_negative_float(timeout_key, timeout_raw, 0) if timeout_raw else None
        )
        if embedding_timeout_seconds == 0:
            raise ValueError("SHARDMIND_EMBEDDING_TIMEOUT_SECONDS must be positive.")
        embedding_dimensions = _parse_optional_positive_int(
            "SHARDMIND_EMBEDDING_DIMENSIONS",
            os.environ.get("SHARDMIND_EMBEDDING_DIMENSIONS") or "",
        )
        embedding_query_prefix = os.environ.get("SHARDMIND_EMBEDDING_QUERY_PREFIX")
        embedding_document_prefix = os.environ.get("SHARDMIND_EMBEDDING_DOCUMENT_PREFIX")
        min_semantic_score = _parse_optional_score(
            "SHARDMIND_MIN_SEMANTIC_SCORE",
            os.environ.get("SHARDMIND_MIN_SEMANTIC_SCORE") or "",
        )
        return cls(
            project_root=project_root,
            vault_path=vault_path,
            sqlite_path=sqlite_path,
            shared_path=shared_path,
            default_note_destination=default_note_destination,
            embedding_backend=embedding_backend,
            embedding_model=embedding_model,
            embedding_url=embedding_url,
            embedding_api_key=embedding_api_key,
            embedding_cache_dir=embedding_cache_dir,
            embedding_idle_seconds=embedding_idle_seconds,
            embedding_timeout_seconds=embedding_timeout_seconds,
            embedding_dimensions=embedding_dimensions,
            embedding_query_prefix=embedding_query_prefix,
            embedding_document_prefix=embedding_document_prefix,
            min_semantic_score=min_semantic_score,
        )

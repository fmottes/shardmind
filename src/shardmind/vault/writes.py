"""Cooperative vault locking, optimistic revisions and post-commit reporting."""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from typing import TYPE_CHECKING, Concatenate, ParamSpec, TypeVar

from filelock import Timeout

from shardmind.errors import WriteConflictError

if TYPE_CHECKING:
    from shardmind.vault.service import VaultService

_P = ParamSpec("_P")
_T = TypeVar("_T")
_warnings: ContextVar[list[str] | None] = ContextVar("write_warnings", default=None)


def revision(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def serialized(
    fn: Callable[Concatenate[VaultService, _P], _T],
) -> Callable[Concatenate[VaultService, _P], _T]:
    @wraps(fn)
    def locked(vault: VaultService, /, *args: _P.args, **kwargs: _P.kwargs) -> _T:
        try:
            with vault.write_lock:
                return fn(vault, *args, **kwargs)
        except Timeout as exc:
            raise WriteConflictError("Vault is busy. Refresh the object before retrying.") from exc

    return locked


@contextmanager
def collect_warnings() -> Iterator[list[str]]:
    messages: list[str] = []
    token = _warnings.set(messages)
    try:
        yield messages
    finally:
        _warnings.reset(token)


@contextmanager
def after_commit(path: str) -> Iterator[None]:
    """The Markdown change has committed. A retry could duplicate it."""
    try:
        yield
    except Exception:
        logging.getLogger(__name__).exception("Index maintenance failed after saving %s", path)
        warn("Vault change saved. Run shardmind_sync_index to repair the index.")


def warn(message: str) -> None:
    messages = _warnings.get()
    if messages is not None:
        messages.append(message)

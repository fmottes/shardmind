"""Cooperative vault locking, optimistic revisions and post-commit reporting."""

from __future__ import annotations

import errno
import hashlib
import logging
import os
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Concatenate, ParamSpec, TypeVar

from filelock import Timeout

from shardmind.errors import WriteConflictError

if TYPE_CHECKING:
    from shardmind.vault.service import VaultService

_P = ParamSpec("_P")
_T = TypeVar("_T")
_warnings: ContextVar[list[str] | None] = ContextVar("write_warnings", default=None)


_NO_LINK = {
    errno.EPERM,
    errno.EACCES,
    errno.EXDEV,
    errno.ENOTSUP,
    errno.EOPNOTSUPP,
    errno.ENOSYS,
    errno.EMLINK,
}


@contextmanager
def publish_new(source: Path, target: Path) -> Iterator[None]:
    """Create without overwriting, rolling back only the file we created."""
    try:
        os.link(source, target)
    except OSError as exc:
        if exc.errno not in _NO_LINK:
            raise
    else:
        try:
            yield
        except BaseException:
            if target.exists() and source.samefile(target):
                target.unlink()
            raise
        return

    # Some removable and network volumes lack hard links. Exclusive open
    # retains the no-clobber guarantee, but readers may see a partial copy.
    with source.open("rb") as reader:
        mode = os.fstat(reader.fileno()).st_mode & 0o777
        fd = os.open(
            target, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0), mode
        )
        created: os.stat_result | None = None
        writer = None
        try:
            created = os.fstat(fd)
            writer = os.fdopen(fd, "wb")
            with writer:
                shutil.copyfileobj(reader, writer)
        except BaseException:
            if writer is None:
                with suppress(OSError):
                    os.close(fd)
            with suppress(OSError):
                if created is None or os.path.samestat(created, target.lstat()):
                    target.unlink()
            raise
    try:
        yield
    except BaseException:
        with suppress(OSError):
            if created is not None and os.path.samestat(created, target.lstat()):
                target.unlink()
        raise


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

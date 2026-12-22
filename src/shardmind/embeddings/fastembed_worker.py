"""Isolated FastEmbed worker process communicating via JSON lines."""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
from collections.abc import Iterable
from typing import Any

from shardmind.embeddings.base import EmbeddingError, normalize_vector_batch, pack_vector


def _write_frame(protocol_out: Any, payload: dict[str, Any]) -> None:
    protocol_out.write(json.dumps(payload) + "\n")
    protocol_out.flush()


def _write_error(protocol_out: Any, message: str, *, error_type: str = "error") -> None:
    _write_frame(protocol_out, {"ok": False, "error_type": error_type, "message": message})


def main(argv: list[str] | None = None) -> int:
    # Reserve the original stdout fd exclusively for JSON-lines protocol frames;
    # redirect fd 1 -> fd 2 so library progress bars or logs cannot corrupt IPC.
    protocol_fd = os.dup(1)
    protocol_out = os.fdopen(protocol_fd, "w", encoding="utf-8", buffering=1)
    os.dup2(2, 1)
    sys.stdout = sys.stderr

    parser = argparse.ArgumentParser(description="ShardMind isolated FastEmbed worker.")
    parser.add_argument("--model", required=True)
    parser.add_argument("--cache-dir", default=None)
    args = parser.parse_args(argv)

    model: Any = None
    try:
        for line in sys.stdin:
            raw_line = line.strip()
            if not raw_line:
                continue
            try:
                request = json.loads(raw_line)
            except json.JSONDecodeError as exc:
                _write_error(protocol_out, f"Invalid JSON: {exc.msg}")
                continue
            if not isinstance(request, dict):
                _write_error(protocol_out, "Request must be a JSON object.")
                continue

            op = request.get("op")
            if op == "shutdown":
                break
            if op != "embed":
                _write_error(protocol_out, f"Unknown op: {op!r}")
                continue

            texts = request.get("texts")
            dimensions = request.get("dimensions")
            if not isinstance(texts, list) or not all(isinstance(item, str) for item in texts):
                _write_error(protocol_out, "'texts' must be a list of strings.")
                continue
            if dimensions is not None and (
                isinstance(dimensions, bool) or not isinstance(dimensions, int) or dimensions <= 0
            ):
                _write_error(protocol_out, "'dimensions' must be a positive integer or null.")
                continue
            if not texts:
                _write_frame(
                    protocol_out,
                    {"ok": True, "count": 0, "dims": dimensions or 0, "vectors_b64": ""},
                )
                continue

            try:
                if model is None:
                    from fastembed import TextEmbedding

                    kwargs: dict[str, Any] = {"model_name": args.model}
                    if args.cache_dir:
                        kwargs["cache_dir"] = args.cache_dir
                    model = TextEmbedding(**kwargs)
                raw_iter: Iterable[Any] = model.embed(texts)
                vectors = normalize_vector_batch(
                    list(raw_iter),
                    dimensions=dimensions,
                    truncate=True,
                )
                if len(vectors) != len(texts):
                    raise EmbeddingError(
                        f"FastEmbed returned {len(vectors)} vectors for {len(texts)} inputs."
                    )
                dims = len(vectors[0])
                packed = b"".join(pack_vector(vec) for vec in vectors)
                encoded = base64.b64encode(packed).decode("ascii")
                _write_frame(
                    protocol_out,
                    {"ok": True, "count": len(vectors), "dims": dims, "vectors_b64": encoded},
                )
            except ImportError:
                _write_error(
                    protocol_out,
                    (
                        "fastembed is not installed. "
                        "Install optional dependencies with: uv sync --extra semantic"
                    ),
                    error_type="unavailable",
                )
            except Exception as exc:
                _write_error(protocol_out, str(exc))
    except BrokenPipeError:
        return 0
    finally:
        try:
            protocol_out.close()
        except OSError:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

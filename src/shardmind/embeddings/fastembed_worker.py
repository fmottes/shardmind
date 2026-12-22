"""Isolated FastEmbed worker process communicating via JSON lines."""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
from collections.abc import Iterable, Sequence
from typing import Any

from shardmind.embeddings.base import EmbeddingError, normalize_vector, pack_vector


def _convert_vectors(raw_vectors: Sequence[Any], dimensions: int | None) -> list[list[float]]:
    converted: list[list[float]] = []
    expected_dims: int | None = dimensions
    for raw in raw_vectors:
        values = raw.tolist() if hasattr(raw, "tolist") else list(raw)
        if dimensions is not None:
            if len(values) < dimensions:
                raise EmbeddingError(
                    f"Requested dimensions ({dimensions}) exceed "
                    f"model output dimensions ({len(values)})."
                )
            values = values[:dimensions]
        normalized = normalize_vector(values)
        if expected_dims is None:
            expected_dims = len(normalized)
        elif len(normalized) != expected_dims:
            raise EmbeddingError(
                f"Embedding vector length mismatch: expected {expected_dims}, "
                f"got {len(normalized)}."
            )
        converted.append(normalized)
    return converted


def _write_frame(protocol_out: Any, payload: dict[str, Any]) -> None:
    protocol_out.write(json.dumps(payload) + "\n")
    protocol_out.flush()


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
                _write_frame(
                    protocol_out,
                    {"ok": False, "error_type": "error", "message": f"Invalid JSON: {exc.msg}"},
                )
                continue

            op = request.get("op")
            if op == "shutdown":
                break
            if op != "embed":
                _write_frame(
                    protocol_out,
                    {"ok": False, "error_type": "error", "message": f"Unknown op: {op!r}"},
                )
                continue

            texts = request.get("texts")
            dimensions = request.get("dimensions")
            if not isinstance(texts, list):
                _write_frame(
                    protocol_out,
                    {"ok": False, "error_type": "error", "message": "'texts' must be a list."},
                )
                continue
            if dimensions is not None and (
                isinstance(dimensions, bool) or not isinstance(dimensions, int) or dimensions <= 0
            ):
                _write_frame(
                    protocol_out,
                    {
                        "ok": False,
                        "error_type": "error",
                        "message": "'dimensions' must be a positive integer or null.",
                    },
                )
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
                vectors = _convert_vectors(list(raw_iter), dimensions)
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
            except ImportError as exc:
                _write_frame(
                    protocol_out,
                    {
                        "ok": False,
                        "error_type": "unavailable",
                        "message": (
                            "fastembed is not installed. "
                            "Install optional dependencies with: uv sync --extra semantic"
                        ),
                    },
                )
                _ = exc
            except Exception as exc:
                _write_frame(
                    protocol_out,
                    {"ok": False, "error_type": "error", "message": str(exc)},
                )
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

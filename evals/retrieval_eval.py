"""Offline retrieval and Personalized PageRank context evaluation runner."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import time
from collections import Counter
from pathlib import Path
from typing import Any, Literal
from unittest.mock import patch

from shardmind.bootstrap import build_runtime
from shardmind.index.service import SearchMode

DEFAULT_FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "research_corpus.json"


def _compute_case_metrics(
    ranked_ids: list[str],
    expected_ids: list[str],
    must_exclude_ids: list[str],
) -> dict[str, Any]:
    if not expected_ids:
        false_positives = len(ranked_ids)
        clean = 1.0 if false_positives == 0 else 0.0
        return {
            "recall_at_3": clean,
            "recall_at_5": clean,
            "recall_at_k": clean,
            "hit_at_5": clean,
            "mrr_at_5": clean,
            "false_positives": false_positives,
            "must_exclude_violations": [],
        }

    expected_set = set(expected_ids)
    top3 = ranked_ids[:3]
    top5 = ranked_ids[:5]
    hits_at_3 = sum(1 for doc_id in expected_ids if doc_id in top3)
    hits_at_5 = sum(1 for doc_id in expected_ids if doc_id in top5)
    hits_all = sum(1 for doc_id in expected_ids if doc_id in ranked_ids)
    denom = len(expected_ids)
    recall_at_3 = hits_at_3 / denom
    recall_at_5 = hits_at_5 / denom
    recall_at_k = hits_all / denom
    hit_at_5 = 1.0 if hits_at_5 > 0 else 0.0
    mrr_at_5 = 0.0
    for rank, doc_id in enumerate(top5, start=1):
        if doc_id in expected_set:
            mrr_at_5 = 1.0 / rank
            break
    violations = [doc_id for doc_id in must_exclude_ids if doc_id in ranked_ids]
    return {
        "recall_at_3": recall_at_3,
        "recall_at_5": recall_at_5,
        "recall_at_k": recall_at_k,
        "hit_at_5": hit_at_5,
        "mrr_at_5": mrr_at_5,
        "false_positives": 0,
        "must_exclude_violations": violations,
    }


def _aggregate(case_results: list[dict[str, Any]]) -> dict[str, Any]:
    count = len(case_results)
    if count == 0:
        return {
            "count": 0,
            "recall_at_3": 0.0,
            "recall_at_5": 0.0,
            "recall_at_k": 0.0,
            "hit_at_5": 0.0,
            "mrr_at_5": 0.0,
            "false_positives": 0,
            "must_exclude_violations": 0,
        }
    return {
        "count": count,
        "recall_at_3": round(sum(c["recall_at_3"] for c in case_results) / count, 4),
        "recall_at_5": round(sum(c["recall_at_5"] for c in case_results) / count, 4),
        "recall_at_k": round(sum(c["recall_at_k"] for c in case_results) / count, 4),
        "hit_at_5": round(sum(c["hit_at_5"] for c in case_results) / count, 4),
        "mrr_at_5": round(sum(c["mrr_at_5"] for c in case_results) / count, 4),
        "false_positives": sum(int(c["false_positives"]) for c in case_results),
        "must_exclude_violations": sum(len(c["must_exclude_violations"]) for c in case_results),
    }


def run_retrieval_eval(
    fixture_path: Path | None = None,
    *,
    embedding_backend: str = "none",
    embedding_model: str = "",
    embedding_url: str = "",
    min_semantic_score: float | None = None,
    search_mode: SearchMode | None = None,
) -> dict[str, Any]:
    """Materialize the evaluation fixture into a temp vault and score all cases."""
    path = fixture_path or DEFAULT_FIXTURE_PATH
    fixture = json.loads(path.read_text(encoding="utf-8"))
    objects: list[dict[str, Any]] = fixture["objects"]
    cases: list[dict[str, Any]] = fixture["cases"]

    index_seconds = 0.0
    query_seconds = 0.0
    with tempfile.TemporaryDirectory() as tempdir:
        root = Path(tempdir)
        clean_env = os.environ.copy()
        clean_env.pop("SHARDMIND_EMBEDDING_QUERY_PREFIX", None)
        clean_env.pop("SHARDMIND_EMBEDDING_DOCUMENT_PREFIX", None)
        clean_env.update(
            {
                "SHARDMIND_VAULT_PATH": str(root / "vault"),
                "SHARDMIND_SQLITE_PATH": str(root / "index.sqlite3"),
                "SHARDMIND_EMBEDDING_BACKEND": embedding_backend,
                "SHARDMIND_EMBEDDING_MODEL": embedding_model,
                "SHARDMIND_EMBEDDING_URL": embedding_url,
                "SHARDMIND_EMBEDDING_API_KEY": "",
                "SHARDMIND_EMBEDDING_CACHE_DIR": "",
                "SHARDMIND_EMBEDDING_IDLE_SECONDS": "",
                "SHARDMIND_EMBEDDING_TIMEOUT_SECONDS": "",
                "SHARDMIND_EMBEDDING_DIMENSIONS": "",
                "SHARDMIND_MIN_SEMANTIC_SCORE": (
                    "" if min_semantic_score is None else str(min_semantic_score)
                ),
            }
        )
        with patch.dict(os.environ, clean_env, clear=True):
            runtime = build_runtime()
            try:
                t_index_start = time.perf_counter()
                key_to_id: dict[str, str] = {}
                id_to_key: dict[str, str] = {}
                for obj in objects:
                    if obj["type"] == "note":
                        resp = runtime.tools.create_note(
                            title=obj["title"],
                            content=obj["content"],
                            relative_path=obj["relative_path"],
                            tags=obj.get("tags"),
                        )
                    else:
                        resp = runtime.tools.create_paper_card(
                            title=obj["title"],
                            authors=obj.get("authors"),
                            year=obj.get("year"),
                            source=obj.get("source"),
                            url=obj.get("url"),
                            citekey=obj.get("citekey"),
                            status=obj.get("status"),
                            tags=obj.get("tags"),
                            sections=obj.get("sections"),
                            relative_path=obj["relative_path"],
                        )
                    if not resp.get("ok"):
                        raise RuntimeError(f"Failed to seed fixture object {obj['key']}: {resp}")
                    result = resp["result"]
                    assert isinstance(result, dict)
                    doc_id = str(result["id"])
                    key_to_id[obj["key"]] = doc_id
                    id_to_key[doc_id] = obj["key"]
                index_seconds = time.perf_counter() - t_index_start

                # The fixture uses a fresh index with exactly one embedding configuration.
                connection = runtime.index.connection
                assert connection is not None
                embedded = connection.execute(
                    "SELECT COUNT(DISTINCT document_id) FROM embeddings"
                ).fetchone()[0]
                t_query_start = time.perf_counter()
                case_results: list[dict[str, Any]] = []
                for case in cases:
                    tool = case["tool"]
                    if tool == "search":
                        resp = runtime.tools.search(
                            query=case["query"],
                            object_types=case.get("object_types"),
                            path_scope=case.get("path_scope"),
                            top_k=case.get("top_k", 5),
                            tags=case.get("tags"),
                            search_mode=search_mode,
                        )
                        if not resp.get("ok"):
                            raise RuntimeError(f"Search failed for {case['id']}: {resp}")
                        raw_res = resp["result"]
                        assert isinstance(raw_res, dict)
                        ranked_ids = [str(item["id"]) for item in raw_res["results"]]
                    elif tool == "get_context":
                        seed_ids = [key_to_id[k] for k in case.get("seed_keys", [])]
                        resp = runtime.tools.get_context(
                            query=case.get("query"),
                            seed_ids=seed_ids or None,
                            max_objects=case.get("max_objects", 10),
                            max_tokens=case.get("max_tokens", 8000),
                            expand_links=case.get("expand_links", True),
                            max_hops=case.get("max_hops", 2),
                            object_types=case.get("object_types"),
                            path_scope=case.get("path_scope"),
                            tags=case.get("tags"),
                            search_mode=search_mode,
                        )
                        if not resp.get("ok"):
                            raise RuntimeError(f"get_context failed for {case['id']}: {resp}")
                        raw_res = resp["result"]
                        assert isinstance(raw_res, dict)
                        ranked_ids = [str(item["id"]) for item in raw_res["objects_included"]]
                    else:
                        raise ValueError(f"Unsupported eval tool: {tool}")

                    expected_ids = [key_to_id[k] for k in case["expected_keys"]]
                    must_exclude_ids = [key_to_id[k] for k in case.get("must_exclude_keys", [])]
                    metrics = _compute_case_metrics(ranked_ids, expected_ids, must_exclude_ids)
                    case_results.append(
                        {
                            "id": case["id"],
                            "category": case["category"],
                            "tool": tool,
                            "effective_mode": raw_res["search_mode"] or "seed_only",
                            "expected_keys": list(case["expected_keys"]),
                            "returned_keys": [id_to_key.get(i, i) for i in ranked_ids],
                            "false_positives": metrics["false_positives"],
                            "must_exclude_violations": [
                                id_to_key.get(i, i) for i in metrics["must_exclude_violations"]
                            ],
                            "recall_at_3": metrics["recall_at_3"],
                            "recall_at_5": metrics["recall_at_5"],
                            "recall_at_k": metrics["recall_at_k"],
                            "hit_at_5": metrics["hit_at_5"],
                            "mrr_at_5": metrics["mrr_at_5"],
                        }
                    )
                query_seconds = time.perf_counter() - t_query_start
            finally:
                runtime.close()

    by_category: dict[str, list[dict[str, Any]]] = {}
    for item in case_results:
        by_category.setdefault(item["category"], []).append(item)

    modes = Counter(item["effective_mode"] for item in case_results)
    requested = search_mode or "hybrid"
    degraded = embedding_backend != "none" and (
        embedded < len(objects) or (requested == "hybrid" and modes["lexical"] > 0)
    )
    return {
        "effective_modes": dict(modes),
        "embedding_coverage": {"documents": embedded, "total": len(objects)},
        "degraded": degraded,
        "embedding_backend": embedding_backend,
        "embedding_model": embedding_model,
        "min_semantic_score": min_semantic_score,
        "search_mode": requested,
        "index_seconds": round(index_seconds, 4),
        "query_seconds": round(query_seconds, 4),
        "overall": _aggregate(case_results),
        "categories": {cat: _aggregate(items) for cat, items in sorted(by_category.items())},
        "cases": case_results,
    }


def _format_table(report: dict[str, Any], *, verbose: bool) -> str:
    coverage = report["embedding_coverage"]
    modes = ", ".join(f"{name}={n}" for name, n in sorted(report["effective_modes"].items()))
    lines = [
        f"{'DEGRADED | ' if report['degraded'] else ''}"
        f"Embedded {coverage['documents']}/{coverage['total']} documents "
        f"| Effective {modes}",
        (
            f"Backend: {report['embedding_backend']} "
            f"| Model: {report['embedding_model'] or 'default'} "
            f"| Requested: {report['search_mode']} "
            f"| Index: {report['index_seconds']:.3f}s "
            f"| Queries: {report['query_seconds']:.3f}s"
        ),
        "",
        "| Category | Cases | Recall@3 | Recall@5 | Recall@K | Hit@5 | MRR@5 | FP | Excl. |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for category, stats in report["categories"].items():
        lines.append(
            f"| {category} | {stats['count']} | {stats['recall_at_3']:.3f} "
            f"| {stats['recall_at_5']:.3f} | {stats['recall_at_k']:.3f} | {stats['hit_at_5']:.3f} "
            f"| {stats['mrr_at_5']:.3f} | {stats['false_positives']} "
            f"| {stats['must_exclude_violations']} |"
        )
    overall = report["overall"]
    lines.append(
        f"| **overall** | {overall['count']} | {overall['recall_at_3']:.3f} "
        f"| {overall['recall_at_5']:.3f} | {overall['recall_at_k']:.3f} "
        f"| {overall['hit_at_5']:.3f} | {overall['mrr_at_5']:.3f} "
        f"| {overall['false_positives']} | {overall['must_exclude_violations']} |"
    )
    if verbose:
        lines.append("")
        lines.append("Case breakdown:")
        for case in report["cases"]:
            if case["must_exclude_violations"]:
                status = "EXCL_FAIL"
            elif case["false_positives"] > 0:
                status = "FP_FAIL"
            elif case["recall_at_5"] == 1.0:
                status = "OK"
            elif case["recall_at_k"] == 1.0:
                status = "OK@K"
            else:
                status = "MISS"
            lines.append(
                f"- [{status}] {case['category']}/{case['id']} "
                f"(R@5={case['recall_at_5']:.2f}, R@K={case['recall_at_k']:.2f}, "
                f"MRR@5={case['mrr_at_5']:.2f}, FP={case['false_positives']}) "
                f"expected={case['expected_keys']} got={case['returned_keys']}"
            )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run ShardMind offline retrieval eval.")
    parser.add_argument("--fixture", type=Path, default=DEFAULT_FIXTURE_PATH)
    parser.add_argument("--backend", default="none")
    parser.add_argument("--model", default="")
    parser.add_argument("--url", default="")
    parser.add_argument("--min-semantic-score", type=float, default=None)
    parser.add_argument(
        "--search-mode",
        choices=("hybrid", "lexical", "semantic"),
        default=None,
    )
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    mode: Literal["hybrid", "lexical", "semantic"] | None = args.search_mode
    report = run_retrieval_eval(
        args.fixture,
        embedding_backend=args.backend,
        embedding_model=args.model,
        embedding_url=args.url,
        min_semantic_score=args.min_semantic_score,
        search_mode=mode,
    )
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(_format_table(report, verbose=args.verbose))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

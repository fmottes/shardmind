"""Live vault-to-index reconciliation and context assembly orchestration."""

from __future__ import annotations

import unicodedata
from pathlib import PurePosixPath
from typing import Literal

from shardmind.errors import ShardMindError
from shardmind.index.service import IndexService, SearchMode
from shardmind.mcp.context import (
    CONTEXT_SEPARATOR,
    estimate_tokens,
    format_object_for_context,
    personalized_pagerank,
    truncate_block_to_tokens,
)
from shardmind.models import (
    ObjectRecord,
    PaperCard,
    SearchResult,
    path_reference_fields,
    titled_fields,
)
from shardmind.vault.service import VaultService

ObjectType = Literal["note", "paper-card"]
PaperStatus = Literal["unread", "queued", "reading", "reviewed", "archived"]
ScanCacheHolder = list[dict[str, tuple[ObjectRecord, str]] | None]

_MAX_BUDGET_SKIPS = 5
_MIN_REMAINING_TOKENS = 40


class LiveReconciler:
    """Reconciles index reads against canonical vault files and assembles PPR context."""

    def __init__(self, vault: VaultService, index: IndexService):
        self.vault = vault
        self.index = index

    def matches_path_scope(self, path: str, path_scope: str | None) -> bool:
        if not path_scope:
            return True
        normalized = path_scope.strip().rstrip("/")
        if not normalized:
            return True
        return path == normalized or path.startswith(f"{normalized}/")

    def matches_paper_filters(
        self,
        record: ObjectRecord,
        *,
        status: str | None,
        year: int | None,
        year_min: int | None,
        year_max: int | None,
    ) -> bool:
        if status is None and year is None and year_min is None and year_max is None:
            return True
        if not isinstance(record, PaperCard):
            return False
        if status is not None and record.status != status:
            return False
        if year is not None and record.year != year:
            return False
        if year_min is not None and (record.year is None or record.year < year_min):
            return False
        if year_max is not None and (record.year is None or record.year > year_max):
            return False
        return True

    def reconcile_with_cache(
        self,
        doc_id: str,
        doc_path: str,
        mtime_ns: int,
        size: int,
        scan_cache_holder: ScanCacheHolder,
    ) -> tuple[str, tuple[ObjectRecord, str] | None]:
        def get_scan_cache() -> dict[str, tuple[ObjectRecord, str]]:
            cached = scan_cache_holder[0]
            if cached is None:
                cached = self.vault.build_vault_id_map()
                scan_cache_holder[0] = cached
            return cached

        return self.vault.reconcile_index_entry_fast(
            doc_id,
            doc_path,
            mtime_ns,
            size,
            scan_cache=scan_cache_holder[0],
            scan_cache_loader=get_scan_cache,
        )

    def list_live_objects(
        self,
        *,
        object_type: ObjectType | None,
        path_scope: str | None,
        limit: int,
        offset: int = 0,
        status: PaperStatus | None = None,
        year: int | None = None,
        year_min: int | None = None,
        year_max: int | None = None,
    ) -> list[dict[str, object]]:
        scan_cache_holder: ScanCacheHolder = [None]
        reindexed_ids: set[str] = set()
        live_objects: list[dict[str, object]] = []
        for _ in range(64):
            stale_found = False
            live_objects = []
            indexed_objects = self.index.list_objects(
                object_type=object_type,
                path_scope=path_scope,
                limit=limit,
                offset=offset,
                status=status,
                year=year,
                year_min=year_min,
                year_max=year_max,
            )
            for candidate in indexed_objects:
                doc_id = str(candidate["id"])
                doc_path = str(candidate["path"])
                raw_mtime = candidate.get("mtime_ns")
                raw_size = candidate.get("size")
                mtime_ns = raw_mtime if isinstance(raw_mtime, int) else 0
                size = raw_size if isinstance(raw_size, int) else 0
                status_tag, resolved = self.reconcile_with_cache(
                    doc_id,
                    doc_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    stale_found = True
                    continue
                if status_tag == "fresh":
                    obj_type = str(candidate["type"])
                    title = str(candidate["title"])
                    live_objects.append(
                        {
                            "id": doc_id,
                            "type": obj_type,
                            "path": doc_path,
                            "updated_at": str(candidate["updated_at"]),
                            **titled_fields(obj_type, title),
                            **path_reference_fields(doc_path, doc_id),
                        }
                    )
                    continue
                if status_tag in {"updated", "moved"} and doc_id not in reindexed_ids:
                    reindexed_ids.add(doc_id)
                    stale_found = True
                    continue
                assert resolved is not None
                record, path = resolved
                if (
                    (object_type is not None and record.type != object_type)
                    or not self.matches_path_scope(path, path_scope)
                    or not self.matches_paper_filters(
                        record,
                        status=status,
                        year=year,
                        year_min=year_min,
                        year_max=year_max,
                    )
                ):
                    continue
                live_objects.append(
                    {
                        "id": record.id,
                        "type": record.type,
                        "path": path,
                        "updated_at": record.updated_at,
                        **titled_fields(record.type, record.title),
                        **path_reference_fields(path, doc_id),
                    }
                )
            if not stale_found:
                return live_objects[:limit]
        return live_objects[:limit]

    def search_live_results_with_mode(
        self,
        *,
        query: str,
        object_types: list[ObjectType] | None,
        path_scope: str | None,
        top_k: int,
        tags: list[str] | None,
        status: PaperStatus | None = None,
        year: int | None = None,
        year_min: int | None = None,
        year_max: int | None = None,
        offset: int = 0,
        search_mode: SearchMode | None = None,
    ) -> tuple[list[SearchResult], SearchMode]:
        scan_cache_holder: ScanCacheHolder = [None]
        requested_tags = [tag.casefold() for tag in (tags or [])]
        reindexed_ids: set[str] = set()
        live_results: list[SearchResult] = []
        effective_mode: SearchMode = search_mode or "hybrid"
        for _ in range(64):
            stale_found = False
            live_results = []
            indexed_results, effective_mode = self.index.search_with_mode(
                query=query,
                object_types=list(object_types) if object_types is not None else None,
                path_scope=path_scope,
                top_k=top_k,
                tags=tags,
                status=status,
                year=year,
                year_min=year_min,
                year_max=year_max,
                offset=offset,
                search_mode=search_mode,
            )
            stats_by_id = self.index.get_document_stats_by_ids(
                [candidate.id for candidate in indexed_results]
            )
            for candidate in indexed_results:
                stat = stats_by_id.get(candidate.id)
                mtime_ns = stat[1] if stat is not None else 0
                size = stat[2] if stat is not None else 0
                status_tag, resolved = self.reconcile_with_cache(
                    candidate.id,
                    candidate.path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    stale_found = True
                    continue
                if status_tag == "fresh":
                    live_results.append(candidate)
                    continue
                if status_tag in {"updated", "moved"} and candidate.id not in reindexed_ids:
                    reindexed_ids.add(candidate.id)
                    stale_found = True
                    continue
                assert resolved is not None
                record, path = resolved
                candidate.path = path
                candidate.title = record.title
                candidate.type = record.type
                candidate.tags = list(record.tags)
                live_tag_set = {tag.casefold() for tag in candidate.tags}
                if (
                    (object_types and record.type not in object_types)
                    or not self.matches_path_scope(path, path_scope)
                    or (requested_tags and not all(tag in live_tag_set for tag in requested_tags))
                    or not self.matches_paper_filters(
                        record,
                        status=status,
                        year=year,
                        year_min=year_min,
                        year_max=year_max,
                    )
                ):
                    continue
                live_results.append(candidate)
            if not stale_found:
                return live_results[:top_k], effective_mode
        return live_results[:top_k], effective_mode

    def search_live_results(
        self,
        *,
        query: str,
        object_types: list[ObjectType] | None,
        path_scope: str | None,
        top_k: int,
        tags: list[str] | None,
        status: PaperStatus | None = None,
        year: int | None = None,
        year_min: int | None = None,
        year_max: int | None = None,
        offset: int = 0,
        search_mode: SearchMode | None = None,
    ) -> list[SearchResult]:
        results, _ = self.search_live_results_with_mode(
            query=query,
            object_types=object_types,
            path_scope=path_scope,
            top_k=top_k,
            tags=tags,
            status=status,
            year=year,
            year_min=year_min,
            year_max=year_max,
            offset=offset,
            search_mode=search_mode,
        )
        return results

    def format_link_node(
        self,
        *,
        doc_id: str,
        obj_type: str,
        title: str,
        path: str,
        sections: list[str],
    ) -> dict[str, object]:
        return {
            "id": doc_id,
            "type": obj_type,
            "path": path,
            **titled_fields(obj_type, title),
            **path_reference_fields(path, doc_id),
            "sections": list(sections),
        }

    def get_live_outgoing_links(
        self,
        document_id: str,
        *,
        object_types: list[ObjectType] | None,
        limit: int,
        scan_cache_holder: ScanCacheHolder,
    ) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
        reindexed_ids: set[str] = set()
        live_outgoing: list[dict[str, object]] = []
        unresolved: list[dict[str, object]] = []
        for _ in range(64):
            stale_found = False
            live_outgoing = []
            indexed_outgoing, unresolved = self.index.get_outgoing_links(
                document_id,
                object_types=object_types,
                limit=limit,
            )
            for candidate in indexed_outgoing:
                doc_id = str(candidate["id"])
                doc_path = str(candidate["path"])
                raw_mtime = candidate.get("mtime_ns")
                raw_size = candidate.get("size")
                mtime_ns = raw_mtime if isinstance(raw_mtime, int) else 0
                size = raw_size if isinstance(raw_size, int) else 0
                status_tag, resolved = self.reconcile_with_cache(
                    doc_id,
                    doc_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    stale_found = True
                    continue
                sections = candidate["sections"]
                assert isinstance(sections, list)
                if status_tag == "fresh":
                    live_outgoing.append(
                        self.format_link_node(
                            doc_id=doc_id,
                            obj_type=str(candidate["type"]),
                            title=str(candidate["title"]),
                            path=doc_path,
                            sections=sections,
                        )
                    )
                    continue
                if status_tag in {"updated", "moved"} and doc_id not in reindexed_ids:
                    reindexed_ids.add(doc_id)
                    stale_found = True
                    continue
                assert resolved is not None
                live_record, live_path = resolved
                if status_tag == "conflict" and (
                    unicodedata.normalize("NFC", PurePosixPath(live_path).stem).casefold()
                    != unicodedata.normalize("NFC", PurePosixPath(doc_path).stem).casefold()
                ):
                    continue
                if object_types and live_record.type not in object_types:
                    continue
                live_outgoing.append(
                    self.format_link_node(
                        doc_id=live_record.id,
                        obj_type=live_record.type,
                        title=live_record.title,
                        path=live_path,
                        sections=sections,
                    )
                )
            if not stale_found:
                return live_outgoing[:limit], unresolved
        return live_outgoing[:limit], unresolved

    def get_live_incoming_links(
        self,
        document_id: str,
        *,
        object_types: list[ObjectType] | None,
        limit: int,
        scan_cache_holder: ScanCacheHolder,
    ) -> list[dict[str, object]]:
        reindexed_ids: set[str] = set()
        live_incoming: list[dict[str, object]] = []
        for _ in range(64):
            stale_found = False
            live_incoming = []
            for sibling in self.index.get_same_stem_documents(document_id):
                sib_id = str(sibling["id"])
                if sib_id in reindexed_ids:
                    continue
                sib_path = str(sibling["path"])
                raw_mtime = sibling.get("mtime_ns")
                raw_size = sibling.get("size")
                mtime_ns = raw_mtime if isinstance(raw_mtime, int) else 0
                size = raw_size if isinstance(raw_size, int) else 0
                status_tag, _ = self.reconcile_with_cache(
                    sib_id,
                    sib_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    stale_found = True
                elif status_tag in {"updated", "moved"}:
                    reindexed_ids.add(sib_id)
                    stale_found = True
            if stale_found:
                continue
            indexed_incoming = self.index.get_incoming_links(
                document_id,
                object_types=object_types,
                limit=limit,
            )
            for candidate in indexed_incoming:
                doc_id = str(candidate["id"])
                doc_path = str(candidate["path"])
                raw_mtime = candidate.get("mtime_ns")
                raw_size = candidate.get("size")
                mtime_ns = raw_mtime if isinstance(raw_mtime, int) else 0
                size = raw_size if isinstance(raw_size, int) else 0
                status_tag, resolved = self.reconcile_with_cache(
                    doc_id,
                    doc_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    stale_found = True
                    continue
                sections = candidate["sections"]
                assert isinstance(sections, list)
                if status_tag == "fresh":
                    live_incoming.append(
                        self.format_link_node(
                            doc_id=doc_id,
                            obj_type=str(candidate["type"]),
                            title=str(candidate["title"]),
                            path=doc_path,
                            sections=sections,
                        )
                    )
                    continue
                if status_tag in {"updated", "moved"} and doc_id not in reindexed_ids:
                    reindexed_ids.add(doc_id)
                    stale_found = True
                    continue
                assert resolved is not None
                live_record, live_path = resolved
                if object_types and live_record.type not in object_types:
                    continue
                node_sections = list(sections)
                if status_tag == "conflict":
                    live_sections = self.index.live_incoming_sections_for_record(
                        live_record,
                        document_id,
                    )
                    if not live_sections:
                        continue
                    node_sections = live_sections
                live_incoming.append(
                    self.format_link_node(
                        doc_id=live_record.id,
                        obj_type=live_record.type,
                        title=live_record.title,
                        path=live_path,
                        sections=node_sections,
                    )
                )
            if not stale_found:
                return live_incoming[:limit]
        return live_incoming[:limit]

    def list_live_tags(
        self,
        *,
        object_type: ObjectType | None,
        path_scope: str | None,
        limit: int,
    ) -> tuple[list[str], dict[str, int]]:
        stale_found = False
        scan_cache_holder: ScanCacheHolder = [None]
        checked_docs: dict[str, tuple[list[str] | None, str] | None] = {}
        conflict_docs: set[str] = set()
        doc_tags_seen: dict[str, set[str]] = {}
        counts: dict[str, int] = {}
        tag_references = self.index.list_tag_references(
            object_type=object_type,
            path_scope=path_scope,
        )
        for candidate in tag_references:
            doc_id = str(candidate["id"])
            doc_path = str(candidate["path"])
            tag = str(candidate["tag"])
            if doc_id not in checked_docs:
                raw_mtime = candidate.get("mtime_ns")
                raw_size = candidate.get("size")
                mtime_ns = raw_mtime if isinstance(raw_mtime, int) else 0
                size = raw_size if isinstance(raw_size, int) else 0
                status_tag, resolved = self.reconcile_with_cache(
                    doc_id,
                    doc_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    checked_docs[doc_id] = None
                    stale_found = True
                elif status_tag == "fresh":
                    checked_docs[doc_id] = (None, doc_path)
                else:
                    assert resolved is not None
                    record, live_path = resolved
                    if status_tag == "conflict":
                        conflict_docs.add(doc_id)
                    else:
                        stale_found = True
                    if (
                        object_type is not None and record.type != object_type
                    ) or not self.matches_path_scope(live_path, path_scope):
                        checked_docs[doc_id] = None
                    else:
                        checked_docs[doc_id] = (list(record.tags), live_path)
            entry = checked_docs[doc_id]
            if entry is None:
                continue
            live_tags, _ = entry
            if live_tags is not None and tag not in live_tags:
                if doc_id not in conflict_docs:
                    stale_found = True
                continue
            seen = doc_tags_seen.setdefault(tag, set())
            if doc_id not in seen:
                seen.add(doc_id)
                counts[tag] = counts.get(tag, 0) + 1
        if stale_found:
            rows = self.index.list_tag_counts(
                object_type=object_type,
                path_scope=path_scope,
                limit=limit,
            )
            tags = [str(row["tag"]) for row in rows]
            tag_counts = {
                str(row["tag"]): count if isinstance(count := row["count"], int) else 0
                for row in rows
            }
            return tags, tag_counts
        tags = sorted(counts, key=lambda t: (t.casefold(), t))[:limit]
        return tags, {tag: counts[tag] for tag in tags}

    def assemble_live_context(
        self,
        *,
        query: str | None,
        explicit_seed_ids: list[str],
        max_objects: int,
        max_tokens: int,
        expand_links: bool,
        max_hops: int,
        object_types: list[ObjectType] | None,
        path_scope: str | None,
        tags: list[str] | None,
        search_mode: SearchMode | None = None,
    ) -> dict[str, object]:
        explicit_records: dict[str, tuple[ObjectRecord, str]] = {}
        for seed_id in explicit_seed_ids:
            explicit_records[seed_id] = self.vault.read_object(seed_id)

        search_hits: list[SearchResult] = []
        if query is not None:
            search_hits = self.search_live_results(
                query=query,
                object_types=object_types,
                path_scope=path_scope,
                top_k=min(50, max(max_objects, 10)),
                tags=tags,
                search_mode=search_mode,
            )

        seed_weights: dict[str, float] = {}
        for seed_id in explicit_seed_ids:
            seed_weights[seed_id] = seed_weights.get(seed_id, 0.0) + 1.0
        max_hit_score = max((hit.score for hit in search_hits), default=0.0)
        search_id_set: set[str] = set()
        for rank, hit in enumerate(search_hits, start=1):
            search_id_set.add(hit.id)
            score_ratio = 1.0 if max_hit_score <= 0.0 else max(0.0, hit.score / max_hit_score)
            rank_decay = 1.0 / (1.0 + 0.25 * (rank - 1))
            seed_weight = max(0.05, (score_ratio**2) * rank_decay)
            seed_weights[hit.id] = seed_weights.get(hit.id, 0.0) + seed_weight

        if not seed_weights:
            return {
                "assembled": "",
                "objects_included": [],
                "tokens_estimated": 0,
                "max_tokens": max_tokens,
                "objects_truncated": 0,
            }

        scan_cache_holder: ScanCacheHolder = [None]
        conflict_records: dict[str, tuple[ObjectRecord, str]] = {}

        if expand_links:
            reindexed_ids: set[str] = set()
            ego_nodes: dict[str, dict[str, object]] = {}
            directed_edges: list[tuple[str, str]] = []
            hops_by_id: dict[str, int] = {}
            for _ in range(8):
                stale_found = False
                conflict_records = {}
                for seed_id in seed_weights:
                    for sibling in self.index.get_same_stem_documents(seed_id):
                        sib_id = str(sibling["id"])
                        if sib_id in reindexed_ids:
                            continue
                        raw_mtime = sibling.get("mtime_ns")
                        raw_size = sibling.get("size")
                        status_tag, _ = self.reconcile_with_cache(
                            sib_id,
                            str(sibling["path"]),
                            raw_mtime if isinstance(raw_mtime, int) else 0,
                            raw_size if isinstance(raw_size, int) else 0,
                            scan_cache_holder,
                        )
                        if status_tag == "deleted":
                            stale_found = True
                        elif status_tag in {"updated", "moved"}:
                            reindexed_ids.add(sib_id)
                            stale_found = True
                if stale_found:
                    continue

                ego_nodes, directed_edges, hops_by_id = self.index.get_ego_graph(
                    list(seed_weights.keys()),
                    max_hops=max_hops,
                )
                for node_id, node in ego_nodes.items():
                    if node_id in reindexed_ids:
                        continue
                    raw_mtime = node.get("mtime_ns")
                    raw_size = node.get("size")
                    status_tag, resolved = self.reconcile_with_cache(
                        node_id,
                        str(node["path"]),
                        raw_mtime if isinstance(raw_mtime, int) else 0,
                        raw_size if isinstance(raw_size, int) else 0,
                        scan_cache_holder,
                    )
                    if status_tag == "deleted":
                        stale_found = True
                    elif status_tag in {"updated", "moved"}:
                        reindexed_ids.add(node_id)
                        stale_found = True
                    elif status_tag == "conflict" and resolved is not None:
                        conflict_records[node_id] = resolved
                if not stale_found:
                    break

            if conflict_records:
                renamed_conflicts = {
                    cid
                    for cid, (_, live_path) in conflict_records.items()
                    if cid in ego_nodes
                    and unicodedata.normalize("NFC", PurePosixPath(live_path).stem).casefold()
                    != unicodedata.normalize(
                        "NFC", PurePosixPath(str(ego_nodes[cid]["path"])).stem
                    ).casefold()
                }
                filtered_edges: list[tuple[str, str]] = []
                for source_id, target_id in directed_edges:
                    if target_id in renamed_conflicts:
                        continue
                    if source_id in conflict_records:
                        live_sections = self.index.live_incoming_sections_for_record(
                            conflict_records[source_id][0],
                            target_id,
                        )
                        if not live_sections:
                            continue
                    filtered_edges.append((source_id, target_id))
                directed_edges = filtered_edges
                for cid, (live_record, live_path) in conflict_records.items():
                    if cid in ego_nodes:
                        ego_nodes[cid]["type"] = live_record.type
                        ego_nodes[cid]["path"] = live_path
                        ego_nodes[cid]["tags"] = list(live_record.tags)

            node_degrees = {
                doc_id: deg
                for doc_id, node in ego_nodes.items()
                if isinstance(deg := node.get("degree"), int)
            }
            ppr_scores = personalized_pagerank(
                list(ego_nodes.keys()),
                directed_edges,
                seed_weights,
                node_degrees=node_degrees,
            )
        else:
            ego_nodes = {}
            hops_by_id = {doc_id: 0 for doc_id in seed_weights}
            total_weight = sum(seed_weights.values())
            ppr_scores = {doc_id: weight / total_weight for doc_id, weight in seed_weights.items()}

        requested_tags = [tag.casefold() for tag in (tags or [])]
        explicit_set = set(explicit_seed_ids)

        candidates: list[tuple[str, str, int, float, bool]] = []
        for seed_id in explicit_seed_ids:
            candidates.append((seed_id, "seed", 0, ppr_scores.get(seed_id, 0.0), True))

        secondary_ids: list[str] = []
        for doc_id in ppr_scores:
            if doc_id in explicit_set:
                continue
            if doc_id not in search_id_set and ppr_scores[doc_id] <= 0.0:
                continue
            if doc_id not in search_id_set and doc_id in ego_nodes:
                node = ego_nodes[doc_id]
                node_type = str(node["type"])
                node_path = str(node["path"])
                raw_tags = node["tags"]
                node_tags = (
                    {str(tag).casefold() for tag in raw_tags}
                    if isinstance(raw_tags, list)
                    else set()
                )
                if object_types and node_type not in object_types:
                    continue
                if not self.matches_path_scope(node_path, path_scope):
                    continue
                if requested_tags and not all(tag in node_tags for tag in requested_tags):
                    continue
            secondary_ids.append(doc_id)

        secondary_ids.sort(
            key=lambda doc_id: (
                -ppr_scores[doc_id],
                hops_by_id.get(doc_id, max_hops),
                doc_id,
            )
        )
        for doc_id in secondary_ids:
            source = "search" if doc_id in search_id_set else "link"
            candidates.append(
                (
                    doc_id,
                    source,
                    hops_by_id.get(doc_id, max_hops),
                    ppr_scores[doc_id],
                    False,
                )
            )

        blocks: list[str] = []
        objects_included: list[dict[str, object]] = []
        current_chars = 0
        budget_exhausted = False
        budget_skips = 0
        objects_truncated = 0

        candidate_stats = self.index.get_document_stats_by_ids(
            [
                doc_id
                for doc_id, _, _, _, is_explicit in candidates
                if not is_explicit and doc_id not in conflict_records
            ]
        )

        for doc_id, source, hops, score, is_explicit in candidates:
            if len(objects_included) >= max_objects or budget_exhausted:
                objects_truncated += 1
                continue

            if is_explicit:
                record, path = explicit_records[doc_id]
            elif doc_id in conflict_records:
                record, path = conflict_records[doc_id]
                live_tag_set = {tag.casefold() for tag in record.tags}
                if (
                    (object_types and record.type not in object_types)
                    or not self.matches_path_scope(path, path_scope)
                    or (requested_tags and not all(tag in live_tag_set for tag in requested_tags))
                ):
                    continue
            else:
                stat = candidate_stats.get(doc_id)
                if stat is None:
                    continue
                doc_path, mtime_ns, size = stat
                status_tag, resolved = self.reconcile_with_cache(
                    doc_id,
                    doc_path,
                    mtime_ns,
                    size,
                    scan_cache_holder,
                )
                if status_tag == "deleted":
                    continue
                if status_tag == "fresh":
                    try:
                        fresh = self.vault.read_verified_path(doc_path)
                    except ShardMindError:
                        fresh = None
                    if fresh is not None and fresh[0].id == doc_id:
                        record, path = fresh
                    else:
                        try:
                            record, path = self.vault.read_object(doc_id)
                        except ShardMindError:
                            continue
                else:
                    assert resolved is not None
                    record, path = resolved

                live_tag_set = {tag.casefold() for tag in record.tags}
                if (
                    (object_types and record.type not in object_types)
                    or not self.matches_path_scope(path, path_scope)
                    or (requested_tags and not all(tag in live_tag_set for tag in requested_tags))
                ):
                    continue

            block = format_object_for_context(
                record,
                path,
                source=source,
                score=score,
                hops=hops,
            )
            if not blocks:
                if estimate_tokens(block) > max_tokens:
                    block = truncate_block_to_tokens(block, max_tokens)
                    budget_exhausted = True
                blocks.append(block)
                current_chars = len(block)
            else:
                candidate_chars = current_chars + len(CONTEXT_SEPARATOR) + len(block)
                if max(1, (candidate_chars + 3) // 4) <= max_tokens:
                    blocks.append(block)
                    current_chars = candidate_chars
                else:
                    objects_truncated += 1
                    budget_skips += 1
                    remaining_tokens = max_tokens - max(1, (current_chars + 3) // 4)
                    if (
                        remaining_tokens < _MIN_REMAINING_TOKENS
                        or budget_skips >= _MAX_BUDGET_SKIPS
                    ):
                        budget_exhausted = True
                    continue

            objects_included.append(
                {
                    "id": record.id,
                    "type": record.type,
                    "path": path,
                    **titled_fields(record.type, record.title),
                    **path_reference_fields(path, doc_id),
                    "source": source,
                    "hops": hops,
                    "score": round(score, 6),
                }
            )

        assembled = CONTEXT_SEPARATOR.join(blocks)
        return {
            "assembled": assembled,
            "objects_included": objects_included,
            "tokens_estimated": estimate_tokens(assembled),
            "max_tokens": max_tokens,
            "objects_truncated": objects_truncated,
        }

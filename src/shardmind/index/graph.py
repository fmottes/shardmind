"""Wikilink graph resolution, traversal, and batched ego-graph queries."""

from __future__ import annotations

import sqlite3
import unicodedata
from collections.abc import Sequence

from shardmind.index.search import decode_tags
from shardmind.models import Note, ObjectRecord
from shardmind.paper_cards import PAPER_CARD_SECTION_LABELS
from shardmind.vault.links import extract_wikilinks

STEM_BATCH_SIZE = 500


def nfc(value: str) -> str:
    return unicodedata.normalize("NFC", value)


def fold_text(value: str) -> str:
    return nfc(value).casefold()


def matches_target_path(doc_path: str, target_path: str, *, case_sensitive: bool) -> bool:
    if not target_path:
        return True
    if case_sensitive:
        doc_norm = nfc(doc_path)
        target_norm = nfc(target_path)
        return doc_norm == target_norm or doc_norm.endswith(f"/{target_norm}")
    doc_cf = fold_text(doc_path)
    target_cf = fold_text(target_path)
    return doc_cf == target_cf or doc_cf.endswith(f"/{target_cf}")


def resolve_target_document(
    target_stem: str,
    target_path: str,
    stem_candidates: Sequence[sqlite3.Row],
) -> sqlite3.Row | None:
    if not stem_candidates:
        return None
    if target_path:
        matching = [
            row
            for row in stem_candidates
            if matches_target_path(str(row["path"]), target_path, case_sensitive=False)
        ]
    else:
        matching = list(stem_candidates)
    if not matching:
        return None
    if target_path:
        exact_case = [
            row
            for row in matching
            if matches_target_path(str(row["path"]), target_path, case_sensitive=True)
        ]
    else:
        target_stem_nfc = nfc(target_stem)
        exact_case = [row for row in matching if nfc(str(row["stem"])) == target_stem_nfc]
    pool = exact_case or matching
    return min(
        pool,
        key=lambda row: (
            str(row["path"]).count("/"),
            fold_text(str(row["path"])),
            str(row["path"]),
            str(row["id"]),
        ),
    )


def links_for_object(record: ObjectRecord) -> list[tuple[str, str, str, str]]:
    sections: list[tuple[str, str]]
    if isinstance(record, Note):
        sections = [("Content", record.sections.content)]
    else:
        sections = [
            (section_label, getattr(record.sections, field_name))
            for field_name, section_label in PAPER_CARD_SECTION_LABELS.items()
        ]
    links: list[tuple[str, str, str, str]] = []
    for section_label, text in sections:
        if not text.strip():
            continue
        for link in extract_wikilinks(text):
            links.append((link.target_ref, link.target_stem, link.target_path, section_label))
    return links


def get_outgoing_links(
    connection: sqlite3.Connection,
    document_id: str,
    *,
    object_types: Sequence[str] | None = None,
    limit: int | None = None,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    raw_links = connection.execute(
        """
        SELECT target_ref, target_stem, target_path, section_name
        FROM links
        WHERE source_id = ?
        ORDER BY rowid ASC
        """,
        (document_id,),
    ).fetchall()
    if not raw_links:
        return ([], [])

    unique_stems: list[str] = []
    seen_stems: set[str] = set()
    for row in raw_links:
        stem_fold = fold_text(str(row["target_stem"]))
        if stem_fold not in seen_stems:
            seen_stems.add(stem_fold)
            unique_stems.append(stem_fold)

    candidates_by_stem: dict[str, list[sqlite3.Row]] = {}
    for start in range(0, len(unique_stems), STEM_BATCH_SIZE):
        batch = unique_stems[start : start + STEM_BATCH_SIZE]
        placeholders = ", ".join(["?"] * len(batch))
        candidate_rows = connection.execute(
            f"""
            SELECT id, type, title, path, stem, updated_at, mtime_ns, size
            FROM documents
            WHERE stem_fold IN ({placeholders})
            """,
            batch,
        ).fetchall()
        for candidate in candidate_rows:
            candidates_by_stem.setdefault(fold_text(str(candidate["stem"])), []).append(candidate)

    allowed_types = set(object_types) if object_types else None
    resolved_by_id: dict[str, dict[str, object]] = {}
    unresolved_by_key: dict[str, dict[str, object]] = {}

    for row in raw_links:
        target_ref = str(row["target_ref"])
        target_stem = str(row["target_stem"])
        target_path = str(row["target_path"])
        section_name = str(row["section_name"])
        resolved = resolve_target_document(
            target_stem,
            target_path,
            candidates_by_stem.get(fold_text(target_stem), ()),
        )
        if resolved is not None:
            target_id = str(resolved["id"])
            if target_id == document_id:
                continue
            target_type = str(resolved["type"])
            if allowed_types is not None and target_type not in allowed_types:
                continue
            entry = resolved_by_id.get(target_id)
            if entry is None:
                resolved_by_id[target_id] = {
                    "id": target_id,
                    "type": target_type,
                    "title": str(resolved["title"]),
                    "path": str(resolved["path"]),
                    "updated_at": str(resolved["updated_at"]),
                    "sections": [section_name] if section_name else [],
                    "mtime_ns": int(resolved["mtime_ns"]),
                    "size": int(resolved["size"]),
                }
            elif section_name:
                sections = entry["sections"]
                assert isinstance(sections, list)
                if section_name not in sections:
                    sections.append(section_name)
            continue

        unresolved_key = fold_text(target_ref)
        unresolved_entry = unresolved_by_key.get(unresolved_key)
        if unresolved_entry is None:
            unresolved_by_key[unresolved_key] = {
                "target": target_ref,
                "sections": [section_name] if section_name else [],
            }
        elif section_name:
            sections = unresolved_entry["sections"]
            assert isinstance(sections, list)
            if section_name not in sections:
                sections.append(section_name)

    resolved_items = sorted(resolved_by_id.values(), key=lambda item: str(item["id"]))
    resolved_items.sort(key=lambda item: str(item["updated_at"]), reverse=True)
    if limit is not None:
        resolved_items = resolved_items[:limit]

    unresolved_items = sorted(
        unresolved_by_key.values(),
        key=lambda item: (fold_text(str(item["target"])), nfc(str(item["target"]))),
    )
    return (resolved_items, unresolved_items)


def get_incoming_links(
    connection: sqlite3.Connection,
    document_id: str,
    *,
    object_types: Sequence[str] | None = None,
    limit: int | None = None,
) -> list[dict[str, object]]:
    target_row = connection.execute(
        "SELECT id, path, stem, stem_fold FROM documents WHERE id = ?",
        (document_id,),
    ).fetchone()
    if target_row is None:
        return []
    target_stem_fold = str(target_row["stem_fold"])
    same_stem_docs = connection.execute(
        "SELECT id, path, stem FROM documents WHERE stem_fold = ?",
        (target_stem_fold,),
    ).fetchall()

    params: list[object] = [target_stem_fold, document_id]
    type_clause = ""
    if object_types:
        placeholders = ", ".join(["?"] * len(object_types))
        type_clause = f"AND d.type IN ({placeholders})"
        params.extend(object_types)

    rows = connection.execute(
        f"""
        SELECT
            l.source_id,
            l.target_stem,
            l.target_path,
            l.section_name,
            d.type,
            d.title,
            d.path,
            d.updated_at,
            d.mtime_ns,
            d.size
        FROM links l
        JOIN documents d ON d.id = l.source_id
        WHERE l.target_stem_fold = ?
          AND l.source_id != ?
          {type_clause}
        ORDER BY d.updated_at DESC, l.source_id ASC, l.rowid ASC
        """,
        params,
    ).fetchall()

    incoming_by_id: dict[str, dict[str, object]] = {}
    for row in rows:
        resolved = resolve_target_document(
            str(row["target_stem"]),
            str(row["target_path"]),
            same_stem_docs,
        )
        if resolved is None or str(resolved["id"]) != document_id:
            continue
        source_id = str(row["source_id"])
        section_name = str(row["section_name"])
        entry = incoming_by_id.get(source_id)
        if entry is None:
            incoming_by_id[source_id] = {
                "id": source_id,
                "type": str(row["type"]),
                "title": str(row["title"]),
                "path": str(row["path"]),
                "updated_at": str(row["updated_at"]),
                "sections": [section_name] if section_name else [],
                "mtime_ns": int(row["mtime_ns"]),
                "size": int(row["size"]),
            }
        elif section_name:
            sections = entry["sections"]
            assert isinstance(sections, list)
            if section_name not in sections:
                sections.append(section_name)

    results = list(incoming_by_id.values())
    if limit is not None:
        return results[:limit]
    return results


def get_same_stem_documents(
    connection: sqlite3.Connection,
    document_id: str,
) -> list[dict[str, object]]:
    target_row = connection.execute(
        "SELECT stem_fold FROM documents WHERE id = ?",
        (document_id,),
    ).fetchone()
    if target_row is None:
        return []
    target_stem_fold = str(target_row["stem_fold"])
    rows = connection.execute(
        "SELECT id, path, mtime_ns, size FROM documents WHERE stem_fold = ? AND id != ?",
        (target_stem_fold, document_id),
    ).fetchall()
    return [dict(row) for row in rows]


def live_incoming_sections_for_record(
    connection: sqlite3.Connection,
    source_record: ObjectRecord,
    target_id: str,
) -> list[str]:
    if source_record.id == target_id:
        return []
    target_row = connection.execute(
        "SELECT id, path, stem, stem_fold FROM documents WHERE id = ?",
        (target_id,),
    ).fetchone()
    if target_row is None:
        return []
    target_stem_fold = str(target_row["stem_fold"])
    same_stem_docs = connection.execute(
        "SELECT id, path, stem FROM documents WHERE stem_fold = ?",
        (target_stem_fold,),
    ).fetchall()
    sections: list[str] = []
    for _, target_stem, target_path, section_name in links_for_object(source_record):
        if fold_text(target_stem) != target_stem_fold:
            continue
        resolved = resolve_target_document(target_stem, target_path, same_stem_docs)
        if resolved is not None and str(resolved["id"]) == target_id:
            if section_name and section_name not in sections:
                sections.append(section_name)
    return sections


def _fetch_frontier_edges(
    connection: sqlite3.Connection,
    frontier: Sequence[str],
    doc_rows: dict[str, dict[str, object]],
    *,
    include_metadata: bool = True,
) -> tuple[list[tuple[str, str]], dict[str, sqlite3.Row | dict[str, object]]]:
    """Fetch resolved outgoing and incoming edges incident to frontier nodes."""
    frontier_set = set(frontier)
    hop_edges: list[tuple[str, str]] = []
    discovered_rows: dict[str, sqlite3.Row | dict[str, object]] = {}

    # Outgoing batch from frontier
    out_raw_links: list[sqlite3.Row] = []
    out_order_clause = "ORDER BY source_id ASC, rowid ASC" if include_metadata else ""
    for start in range(0, len(frontier), STEM_BATCH_SIZE):
        batch = frontier[start : start + STEM_BATCH_SIZE]
        placeholders = ", ".join(["?"] * len(batch))
        out_raw_links.extend(
            connection.execute(
                f"""
                SELECT source_id, target_stem, target_stem_fold, target_path
                FROM links
                WHERE source_id IN ({placeholders})
                {out_order_clause}
                """,
                batch,
            ).fetchall()
        )
    out_folds: list[str] = []
    seen_out_folds: set[str] = set()
    for link_row in out_raw_links:
        fold = str(link_row["target_stem_fold"])
        if fold not in seen_out_folds:
            seen_out_folds.add(fold)
            out_folds.append(fold)
    out_candidates_by_fold: dict[str, list[sqlite3.Row]] = {}
    out_doc_columns = (
        "id, type, title, path, stem, stem_fold, tags, updated_at, mtime_ns, size"
        if include_metadata
        else "id, path, stem, stem_fold"
    )
    for start in range(0, len(out_folds), STEM_BATCH_SIZE):
        batch = out_folds[start : start + STEM_BATCH_SIZE]
        placeholders = ", ".join(["?"] * len(batch))
        cand_rows = connection.execute(
            f"""
            SELECT {out_doc_columns}
            FROM documents
            WHERE stem_fold IN ({placeholders})
            """,
            batch,
        ).fetchall()
        for cand in cand_rows:
            out_candidates_by_fold.setdefault(str(cand["stem_fold"]), []).append(cand)
    for link_row in out_raw_links:
        source_id = str(link_row["source_id"])
        resolved = resolve_target_document(
            str(link_row["target_stem"]),
            str(link_row["target_path"]),
            out_candidates_by_fold.get(str(link_row["target_stem_fold"]), ()),
        )
        if resolved is None:
            continue
        target_id = str(resolved["id"])
        if target_id == source_id:
            continue
        hop_edges.append((source_id, target_id))
        if include_metadata and target_id not in discovered_rows:
            discovered_rows[target_id] = resolved

    # Incoming batch into frontier
    frontier_folds: list[str] = []
    seen_frontier_folds: set[str] = set()
    for doc_id in frontier:
        fold = str(doc_rows[doc_id]["stem_fold"])
        if fold not in seen_frontier_folds:
            seen_frontier_folds.add(fold)
            frontier_folds.append(fold)
    same_stem_by_fold: dict[str, list[sqlite3.Row]] = {}
    for start in range(0, len(frontier_folds), STEM_BATCH_SIZE):
        batch = frontier_folds[start : start + STEM_BATCH_SIZE]
        placeholders = ", ".join(["?"] * len(batch))
        sib_rows = connection.execute(
            f"""
            SELECT id, path, stem, stem_fold
            FROM documents
            WHERE stem_fold IN ({placeholders})
            """,
            batch,
        ).fetchall()
        for sib in sib_rows:
            same_stem_by_fold.setdefault(str(sib["stem_fold"]), []).append(sib)
    in_raw_links: list[sqlite3.Row] = []
    for start in range(0, len(frontier_folds), STEM_BATCH_SIZE):
        batch = frontier_folds[start : start + STEM_BATCH_SIZE]
        placeholders = ", ".join(["?"] * len(batch))
        if include_metadata:
            in_sql = f"""
                SELECT
                    l.source_id,
                    l.target_stem,
                    l.target_stem_fold,
                    l.target_path,
                    d.type,
                    d.title,
                    d.path,
                    d.stem,
                    d.stem_fold,
                    d.tags,
                    d.updated_at,
                    d.mtime_ns,
                    d.size
                FROM links l
                JOIN documents d ON d.id = l.source_id
                WHERE l.target_stem_fold IN ({placeholders})
                ORDER BY d.updated_at DESC, l.source_id ASC, l.rowid ASC
            """
        else:
            in_sql = f"""
                SELECT source_id, target_stem, target_stem_fold, target_path
                FROM links
                WHERE target_stem_fold IN ({placeholders})
            """
        in_raw_links.extend(connection.execute(in_sql, batch).fetchall())
    for link_row in in_raw_links:
        resolved = resolve_target_document(
            str(link_row["target_stem"]),
            str(link_row["target_path"]),
            same_stem_by_fold.get(str(link_row["target_stem_fold"]), ()),
        )
        if resolved is None:
            continue
        target_id = str(resolved["id"])
        source_id = str(link_row["source_id"])
        if target_id not in frontier_set or source_id == target_id:
            continue
        hop_edges.append((source_id, target_id))
        if include_metadata and source_id not in discovered_rows:
            discovered_rows[source_id] = {
                "id": source_id,
                "type": str(link_row["type"]),
                "title": str(link_row["title"]),
                "path": str(link_row["path"]),
                "stem": str(link_row["stem"]),
                "stem_fold": str(link_row["stem_fold"]),
                "tags": str(link_row["tags"]),
                "updated_at": str(link_row["updated_at"]),
                "mtime_ns": int(link_row["mtime_ns"]),
                "size": int(link_row["size"]),
            }

    return hop_edges, discovered_rows


def get_ego_graph(
    connection: sqlite3.Connection,
    seed_ids: Sequence[str],
    *,
    max_hops: int = 2,
    max_nodes: int = 500,
) -> tuple[dict[str, dict[str, object]], list[tuple[str, str]], dict[str, int]]:
    unique_seeds: list[str] = []
    seen_seeds: set[str] = set()
    for raw_id in seed_ids:
        seed_id = raw_id.strip()
        if seed_id and seed_id not in seen_seeds:
            seen_seeds.add(seed_id)
            unique_seeds.append(seed_id)
    if not unique_seeds or max_nodes <= 0:
        return ({}, [], {})

    nodes_by_id: dict[str, dict[str, object]] = {}
    doc_rows: dict[str, dict[str, object]] = {}
    hops_by_id: dict[str, int] = {}
    neighbors_by_id: dict[str, set[str]] = {}
    frontier: list[str] = []

    def _row_to_node(row: sqlite3.Row | dict[str, object]) -> dict[str, object]:
        raw_mtime = row["mtime_ns"]
        raw_size = row["size"]
        return {
            "id": str(row["id"]),
            "type": str(row["type"]),
            "title": str(row["title"]),
            "path": str(row["path"]),
            "tags": decode_tags(str(row["tags"])),
            "updated_at": str(row["updated_at"]),
            "mtime_ns": raw_mtime if isinstance(raw_mtime, int) else 0,
            "size": raw_size if isinstance(raw_size, int) else 0,
        }

    def _row_to_doc(row: sqlite3.Row | dict[str, object]) -> dict[str, object]:
        return {
            "id": str(row["id"]),
            "path": str(row["path"]),
            "stem": str(row["stem"]),
            "stem_fold": str(row["stem_fold"]),
        }

    for start in range(0, len(unique_seeds), STEM_BATCH_SIZE):
        batch = unique_seeds[start : start + STEM_BATCH_SIZE]
        placeholders = ", ".join(["?"] * len(batch))
        rows = connection.execute(
            f"""
            SELECT id, type, title, path, stem, stem_fold, tags, updated_at, mtime_ns, size
            FROM documents
            WHERE id IN ({placeholders})
            """,
            batch,
        ).fetchall()
        rows_by_id = {str(row["id"]): row for row in rows}
        for doc_id in batch:
            row = rows_by_id.get(doc_id)
            if row is None or doc_id in nodes_by_id or len(nodes_by_id) >= max_nodes:
                continue
            nodes_by_id[doc_id] = _row_to_node(row)
            doc_rows[doc_id] = _row_to_doc(row)
            hops_by_id[doc_id] = 0
            neighbors_by_id[doc_id] = set()
            frontier.append(doc_id)

    if not frontier:
        return ({}, [], {})

    edge_set: set[tuple[str, str]] = set()
    queried_ids: set[str] = set()

    for hop in range(1, max(0, max_hops) + 1):
        if not frontier:
            break
        hop_edges, discovered_rows = _fetch_frontier_edges(connection, frontier, doc_rows)
        queried_ids.update(frontier)

        # Deterministic admission up to max_nodes: updated_at DESC, id ASC
        new_ids = sorted(doc_id for doc_id in discovered_rows if doc_id not in nodes_by_id)
        new_ids.sort(key=lambda nid: str(discovered_rows[nid]["updated_at"]), reverse=True)
        next_frontier: list[str] = []
        for doc_id in new_ids:
            if len(nodes_by_id) >= max_nodes:
                break
            row = discovered_rows[doc_id]
            nodes_by_id[doc_id] = _row_to_node(row)
            doc_rows[doc_id] = _row_to_doc(row)
            hops_by_id[doc_id] = hop
            neighbors_by_id[doc_id] = set()
            next_frontier.append(doc_id)

        for source_id, target_id in hop_edges:
            if source_id in neighbors_by_id:
                neighbors_by_id[source_id].add(target_id)
            if target_id in neighbors_by_id:
                neighbors_by_id[target_id].add(source_id)
            if source_id in nodes_by_id and target_id in nodes_by_id:
                edge_set.add((source_id, target_id))

        frontier = next_frontier

    unqueried = [doc_id for doc_id in nodes_by_id if doc_id not in queried_ids]
    if unqueried:
        extra_edges, _ = _fetch_frontier_edges(
            connection,
            unqueried,
            doc_rows,
            include_metadata=False,
        )
        for source_id, target_id in extra_edges:
            if source_id in nodes_by_id and target_id in nodes_by_id:
                edge_set.add((source_id, target_id))
            if source_id in neighbors_by_id:
                neighbors_by_id[source_id].add(target_id)
            if target_id in neighbors_by_id:
                neighbors_by_id[target_id].add(source_id)

    for doc_id in nodes_by_id:
        nodes_by_id[doc_id]["degree"] = len(neighbors_by_id[doc_id])

    return (nodes_by_id, sorted(edge_set), hops_by_id)

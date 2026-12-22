"""Query-time Personalized PageRank and Markdown context formatting helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from shardmind.models import Note, ObjectRecord, path_reference_fields
from shardmind.paper_cards import PAPER_CARD_SECTION_LABELS

FORWARD_EDGE_WEIGHT = 1.0
REVERSE_EDGE_WEIGHT = 0.7
TELEPORT_ALPHA = 0.30
PPR_HUB_DAMPING = 0.5
PPR_MAX_ITERATIONS = 25
PPR_CONVERGENCE_TOL = 1e-6
CONTEXT_SEPARATOR = "\n\n---\n\n"
TRUNCATION_MARKER = "\n...[truncated]"


def personalized_pagerank(
    nodes: Sequence[str],
    directed_edges: Sequence[tuple[str, str]],
    seed_weights: Mapping[str, float],
    *,
    alpha: float = TELEPORT_ALPHA,
    forward_weight: float = FORWARD_EDGE_WEIGHT,
    reverse_weight: float = REVERSE_EDGE_WEIGHT,
    hub_damping: float = PPR_HUB_DAMPING,
    node_degrees: Mapping[str, int] | None = None,
    max_iterations: int = PPR_MAX_ITERATIONS,
    tol: float = PPR_CONVERGENCE_TOL,
) -> dict[str, float]:
    """Compute deterministic Personalized PageRank over a weighted bidirectional graph."""
    node_list = sorted(set(nodes) | set(seed_weights.keys()))
    if not node_list:
        return {}
    node_set = set(node_list)

    positive_seeds = {node: float(weight) for node, weight in seed_weights.items() if weight > 0.0}
    seed_total = sum(positive_seeds.values())
    if seed_total <= 0.0:
        return {node: 0.0 for node in node_list}

    personalization = {node: weight / seed_total for node, weight in positive_seeds.items()}

    # Build weighted bidirectional adjacency; mutual directed edges accumulate both weights.
    raw_outgoing: dict[str, dict[str, float]] = {node: {} for node in node_list}
    seen_edges: set[tuple[str, str]] = set()
    for source, target in directed_edges:
        if source == target or source not in node_set or target not in node_set:
            continue
        edge = (source, target)
        if edge in seen_edges:
            continue
        seen_edges.add(edge)
        if forward_weight > 0.0:
            raw_outgoing[source][target] = raw_outgoing[source].get(target, 0.0) + forward_weight
        if reverse_weight > 0.0:
            raw_outgoing[target][source] = raw_outgoing[target].get(source, 0.0) + reverse_weight

    transitions: dict[str, list[tuple[str, float]]] = {}
    dangling_nodes: list[str] = []
    for node in node_list:
        adj = raw_outgoing[node]
        total_w = sum(adj.values())
        if total_w <= 0.0:
            transitions[node] = []
            dangling_nodes.append(node)
        else:
            transitions[node] = [(nbr, adj[nbr] / total_w) for nbr in sorted(adj.keys())]

    scores = {node: personalization.get(node, 0.0) for node in node_list}
    for _ in range(max_iterations):
        dangling_mass = sum(scores[node] for node in dangling_nodes)
        base_scale = alpha + (1.0 - alpha) * dangling_mass
        next_scores = {node: base_scale * personalization.get(node, 0.0) for node in node_list}
        walk_scale = 1.0 - alpha
        for node in node_list:
            mass = scores[node] * walk_scale
            if mass == 0.0:
                continue
            for neighbor, prob in transitions[node]:
                next_scores[neighbor] += mass * prob
        diff = sum(abs(next_scores[node] - scores[node]) for node in node_list)
        scores = next_scores
        if diff < tol:
            break

    if hub_damping > 0.0:
        for node in node_list:
            subgraph_degree = len(raw_outgoing[node])
            external_degree = node_degrees.get(node, 0) if node_degrees is not None else 0
            effective_degree = max(1, subgraph_degree, external_degree)
            scores[node] = scores[node] / (effective_degree**hub_damping)
        total = sum(scores.values())
        if total > 0.0:
            scores = {node: value / total for node, value in scores.items()}

    return scores


def estimate_tokens(text: str) -> int:
    """Estimate token count conservatively from character length (~4 chars/token)."""
    if not text:
        return 0
    return max(1, (len(text) + 3) // 4)


def truncate_block_to_tokens(block: str, max_tokens: int) -> str:
    """Truncate a formatted context block to fit within max_tokens."""
    if max_tokens <= 0:
        return ""
    if estimate_tokens(block) <= max_tokens:
        return block
    max_chars = max_tokens * 4
    if max_chars <= len(TRUNCATION_MARKER):
        return TRUNCATION_MARKER[:max_chars]
    keep = max_chars - len(TRUNCATION_MARKER)
    return block[:keep].rstrip() + TRUNCATION_MARKER


def format_object_for_context(
    record: ObjectRecord,
    path: str,
    *,
    source: str,
    score: float,
    hops: int,
) -> str:
    """Render a canonical ShardMind object as a compact Markdown context block."""
    wikilink = path_reference_fields(path, record.id)["wikilink"]
    display_title = record.title.strip() or wikilink
    if isinstance(record, Note):
        lines = [
            f"## [Note] {display_title}",
            f"- id: {record.id}",
            f"- path: {path}",
            f"- wikilink: [[{wikilink}]]",
        ]
        if record.tags:
            lines.append(f"- tags: {', '.join(record.tags)}")
        lines.append(f"- relevance: {source} (score={score:.4f}, hops={hops})")
        content = record.sections.content.strip()
        if content:
            lines.append("")
            lines.append("### Content")
            lines.append(content)
        return "\n".join(lines)

    lines = [
        f"## [Paper Card] {display_title}",
        f"- id: {record.id}",
        f"- path: {path}",
        f"- wikilink: [[{wikilink}]]",
    ]
    if record.authors:
        lines.append(f"- authors: {', '.join(record.authors)}")
    if record.year is not None:
        lines.append(f"- year: {record.year}")
    if record.citekey:
        lines.append(f"- citekey: {record.citekey}")
    if record.status:
        lines.append(f"- status: {record.status}")
    if record.url:
        lines.append(f"- url: {record.url}")
    if record.tags:
        lines.append(f"- tags: {', '.join(record.tags)}")
    lines.append(f"- relevance: {source} (score={score:.4f}, hops={hops})")

    for field_name, label in PAPER_CARD_SECTION_LABELS.items():
        value = getattr(record.sections, field_name).strip()
        if value:
            lines.append("")
            lines.append(f"### {label}")
            lines.append(value)
    return "\n".join(lines)

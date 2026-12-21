from __future__ import annotations

import unittest

from shardmind.mcp.context import (
    TRUNCATION_MARKER,
    estimate_tokens,
    format_object_for_context,
    personalized_pagerank,
    truncate_block_to_tokens,
)
from shardmind.models import Note, NoteSections, PaperCard, PaperCardSections


class PersonalizedPageRankTest(unittest.TestCase):
    def test_multi_seed_convergence_outranks_single_seed_leaf(self) -> None:
        nodes = ["s1", "s2", "shared_target", "leaf_from_s1", "leaf_from_s2"]
        edges = [
            ("s1", "shared_target"),
            ("s1", "leaf_from_s1"),
            ("s2", "shared_target"),
            ("s2", "leaf_from_s2"),
        ]
        scores = personalized_pagerank(nodes, edges, {"s1": 1.0, "s2": 1.0})
        self.assertGreater(scores["shared_target"], scores["leaf_from_s1"])
        self.assertGreater(scores["shared_target"], scores["leaf_from_s2"])
        self.assertAlmostEqual(sum(scores.values()), 1.0, places=5)

    def test_hub_damping_reduces_score_of_leaf_behind_large_moc(self) -> None:
        moc_leaves = [f"moc_leaf_{i}" for i in range(20)]
        nodes = ["seed", "direct", "moc", *moc_leaves]
        edges = [("seed", "direct"), ("seed", "moc")]
        edges.extend(("moc", leaf) for leaf in moc_leaves)
        scores = personalized_pagerank(nodes, edges, {"seed": 1.0})
        self.assertGreater(scores["direct"], scores["moc"])
        self.assertGreater(scores["moc"], scores["moc_leaf_0"])
        self.assertAlmostEqual(sum(scores.values()), 1.0, places=5)

    def test_hub_damping_supports_external_degrees_and_zero_disable(self) -> None:
        nodes = ["seed", "direct", "moc"]
        edges = [("seed", "direct"), ("seed", "moc")]
        damped = personalized_pagerank(
            nodes,
            edges,
            {"seed": 1.0},
            node_degrees={"direct": 1, "moc": 20},
        )
        self.assertGreater(damped["direct"], damped["moc"])
        self.assertAlmostEqual(sum(damped.values()), 1.0, places=5)

        undamped = personalized_pagerank(
            nodes,
            edges,
            {"seed": 1.0},
            hub_damping=0.0,
            node_degrees={"direct": 1, "moc": 20},
        )
        self.assertAlmostEqual(undamped["direct"], undamped["moc"], places=12)

    def test_two_hop_bridge_outranks_noisy_two_hop_leaf(self) -> None:
        nodes = ["s1", "s2", "mid1", "mid2", "bridge", "leaf"]
        edges = [
            ("s1", "mid1"),
            ("s2", "mid2"),
            ("mid1", "bridge"),
            ("mid2", "bridge"),
            ("mid1", "leaf"),
        ]
        scores = personalized_pagerank(nodes, edges, {"s1": 1.0, "s2": 1.0})
        self.assertGreater(scores["bridge"], scores["leaf"])
        self.assertAlmostEqual(sum(scores.values()), 1.0, places=5)

    def test_bidirectional_flow_asymmetry_and_mutual_link_boost(self) -> None:
        # Paper sink cited by citing_note: mass flows back to citing_note.
        sink_scores = personalized_pagerank(
            ["paper", "citing_note"],
            [("citing_note", "paper")],
            {"paper": 1.0},
        )
        self.assertGreater(sink_scores["citing_note"], 0.0)
        self.assertAlmostEqual(sum(sink_scores.values()), 1.0, places=5)

        # Forward edge (1.0) outranks reverse-only edge (0.7); mutual (1.7) outranks both.
        asym_scores = personalized_pagerank(
            ["seed", "fwd", "rev", "mutual"],
            [
                ("seed", "fwd"),
                ("rev", "seed"),
                ("seed", "mutual"),
                ("mutual", "seed"),
            ],
            {"seed": 1.0},
        )
        self.assertGreater(asym_scores["mutual"], asym_scores["fwd"])
        self.assertGreater(asym_scores["fwd"], asym_scores["rev"])
        self.assertAlmostEqual(sum(asym_scores.values()), 1.0, places=5)

    def test_dangling_node_mass_conservation_and_empty_inputs(self) -> None:
        isolated = personalized_pagerank(["a", "b"], [], {"a": 2.0, "b": 1.0})
        self.assertAlmostEqual(sum(isolated.values()), 1.0, places=6)
        self.assertAlmostEqual(isolated["a"], 2.0 / 3.0, places=6)
        self.assertAlmostEqual(isolated["b"], 1.0 / 3.0, places=6)

        self.assertEqual(personalized_pagerank([], [], {}), {})
        self.assertEqual(personalized_pagerank(["a"], [], {}), {"a": 0.0})

    def test_is_deterministic_across_input_orderings(self) -> None:
        edges = [("a", "b"), ("b", "c"), ("c", "a"), ("a", "d")]
        s1 = personalized_pagerank(["d", "c", "b", "a"], edges, {"a": 1.0, "d": 0.5})
        s2 = personalized_pagerank(
            ["a", "b", "c", "d"], list(reversed(edges)), {"d": 0.5, "a": 1.0}
        )
        for node in ("a", "b", "c", "d"):
            self.assertAlmostEqual(s1[node], s2[node], places=12)

    def test_duplicate_directed_edges_are_not_double_weighted(self) -> None:
        unique_scores = personalized_pagerank(
            ["seed", "a", "b"],
            [("seed", "a"), ("seed", "b")],
            {"seed": 1.0},
        )
        dup_scores = personalized_pagerank(
            ["seed", "a", "b"],
            [("seed", "a"), ("seed", "a"), ("seed", "a"), ("seed", "b")],
            {"seed": 1.0},
        )
        for node in ("seed", "a", "b"):
            self.assertAlmostEqual(unique_scores[node], dup_scores[node], places=12)


class ContextFormattingTest(unittest.TestCase):
    def test_format_note_and_sparse_paper_card(self) -> None:
        note = Note(
            id="note-1",
            title="Memory Idea",
            tags=["memory", "agents"],
            sections=NoteSections(content="Key idea body."),
        )
        rendered_note = format_object_for_context(
            note,
            "notes/inbox/memory-idea--1.md",
            source="seed",
            score=0.5,
            hops=0,
        )
        self.assertIn("## [Note] Memory Idea", rendered_note)
        self.assertIn("- id: note-1", rendered_note)
        self.assertIn("- wikilink: [[memory-idea--1]]", rendered_note)
        self.assertIn("- tags: memory, agents", rendered_note)
        self.assertIn("- relevance: seed (score=0.5000, hops=0)", rendered_note)
        self.assertIn("### Content\nKey idea body.", rendered_note)

        paper = PaperCard(
            id="paper-1",
            title="Attention Paper",
            authors=["A. Vaswani"],
            year=2017,
            citekey="vaswani2017attention",
            status="reviewed",
            tags=["transformers"],
            sections=PaperCardSections(
                summary="Introduces transformers.",
                related_links="See [[memory-idea--1]]",
            ),
        )
        rendered_paper = format_object_for_context(
            paper,
            "library/papers/attention--1.md",
            source="link",
            score=0.25,
            hops=1,
        )
        self.assertIn("## [Paper Card] Attention Paper", rendered_paper)
        self.assertIn("- authors: A. Vaswani", rendered_paper)
        self.assertIn("- year: 2017", rendered_paper)
        self.assertIn("- citekey: vaswani2017attention", rendered_paper)
        self.assertIn("- status: reviewed", rendered_paper)
        self.assertNotIn("- url:", rendered_paper)
        self.assertIn("### Summary\nIntroduces transformers.", rendered_paper)
        self.assertIn("### Related links\nSee [[memory-idea--1]]", rendered_paper)
        self.assertNotIn("### Main claims", rendered_paper)
        self.assertNotIn("### Limitations", rendered_paper)
        self.assertNotIn("### User notes", rendered_paper)
        self.assertLess(
            rendered_paper.index("### Summary"),
            rendered_paper.index("### Related links"),
        )

    def test_estimate_and_truncate_tokens(self) -> None:
        self.assertEqual(estimate_tokens(""), 0)
        self.assertEqual(estimate_tokens("abcd"), 1)
        self.assertEqual(estimate_tokens("abcde"), 2)

        long_block = "word " * 200
        truncated = truncate_block_to_tokens(long_block, max_tokens=50)
        self.assertTrue(truncated.endswith(TRUNCATION_MARKER))
        self.assertLessEqual(estimate_tokens(truncated), 50)

        short_block = "short text"
        self.assertEqual(truncate_block_to_tokens(short_block, max_tokens=50), short_block)
        self.assertEqual(truncate_block_to_tokens(long_block, max_tokens=0), "")
        tiny = truncate_block_to_tokens(long_block, max_tokens=2)
        self.assertLessEqual(estimate_tokens(tiny), 2)

    def test_format_object_falls_back_to_wikilink_when_title_is_blank(self) -> None:
        note = Note(
            id="note-blank",
            title="   ",
            sections=NoteSections(content="Body"),
        )
        rendered = format_object_for_context(
            note,
            "notes/inbox/fallback-stem.md",
            source="seed",
            score=1.0,
            hops=0,
        )
        self.assertIn("## [Note] fallback-stem", rendered)


if __name__ == "__main__":
    unittest.main()

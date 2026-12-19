from __future__ import annotations

import unittest

from shardmind.vault.links import ExtractedLink, extract_wikilink_stems, extract_wikilinks


class WikilinkExtractionTest(unittest.TestCase):
    def test_extracts_plain_aliased_anchored_and_md_links(self) -> None:
        text = "\n".join(
            [
                "See [[plain-note]] and [[aliased-note|Display Alias]].",
                "| Col | [[table-note\\|Table Alias]] |",
                "Also [[heading-note#Section Title]] and [[block-note#^abc123|Block Label]].",
                "And [[with-ext-lower.md]] plus [[with-ext-upper.MD|Upper]].",
            ]
        )
        self.assertEqual(
            extract_wikilinks(text),
            [
                ExtractedLink("plain-note", "plain-note", ""),
                ExtractedLink("aliased-note", "aliased-note", ""),
                ExtractedLink("table-note", "table-note", ""),
                ExtractedLink("heading-note", "heading-note", ""),
                ExtractedLink("block-note", "block-note", ""),
                ExtractedLink("with-ext-lower", "with-ext-lower", ""),
                ExtractedLink("with-ext-upper", "with-ext-upper", ""),
            ],
        )

    def test_extracts_path_qualified_and_subpath_links(self) -> None:
        text = (
            "[[library/papers/ml/paper--1234]] "
            "[[ml/sub-paper--5678.md|Sub Paper]] "
            "[[/notes/inbox/leading-slash]]"
        )
        self.assertEqual(
            extract_wikilinks(text),
            [
                ExtractedLink(
                    "library/papers/ml/paper--1234",
                    "paper--1234",
                    "library/papers/ml/paper--1234.md",
                ),
                ExtractedLink(
                    "ml/sub-paper--5678",
                    "sub-paper--5678",
                    "ml/sub-paper--5678.md",
                ),
                ExtractedLink(
                    "notes/inbox/leading-slash",
                    "leading-slash",
                    "notes/inbox/leading-slash.md",
                ),
            ],
        )

    def test_ignores_code_embeds_escaped_empty_and_invalid_paths(self) -> None:
        text = "\n".join(
            [
                "Inline code `[[inline-ignored]]` and ``[[double-ignored]]``.",
                "```markdown",
                "[[fenced-backtick-ignored]]",
                "```",
                "~~~",
                "[[fenced-tilde-ignored]]",
                "~~~",
                "````markdown",
                "```",
                "[[nested-fence-ignored]]",
                "```",
                "````",
                "Embeds ![[diagram.png]] and ![[embedded-note]] ignored.",
                r"Escaped \[[escaped-ignored]] ignored.",
                "Local heading [[#Only Heading]] and empty [[]] ignored.",
                "Traversal [[../secret]] and [[notes/../bad]] and [[bad\\path]] ignored.",
                "Only [[valid-after]] survives.",
            ]
        )
        self.assertEqual(
            extract_wikilinks(text),
            [ExtractedLink("valid-after", "valid-after", "")],
        )

    def test_handles_nested_brackets_unclosed_backtick_and_dedup(self) -> None:
        text = (
            "[[[nested-ok]]] "
            "and unclosed `tick before [[after-tick]] "
            "and duplicates [[nested-ok|exact-dup]] [[Nested-OK|case-diff]] "
            "[[notes/nested-ok]] and [[NOTES/nested-ok|case-path]]."
        )
        self.assertEqual(
            extract_wikilinks(text),
            [
                ExtractedLink("nested-ok", "nested-ok", ""),
                ExtractedLink("after-tick", "after-tick", ""),
                ExtractedLink("Nested-OK", "Nested-OK", ""),
                ExtractedLink("notes/nested-ok", "nested-ok", "notes/nested-ok.md"),
                ExtractedLink("NOTES/nested-ok", "nested-ok", "NOTES/nested-ok.md"),
            ],
        )
        self.assertEqual(
            extract_wikilink_stems(text),
            ["nested-ok", "after-tick"],
        )

    def test_handles_inline_triple_backtick_and_rejects_trailing_slash_or_empty_segments(
        self,
    ) -> None:
        text = "\n".join(
            [
                "```inline `[[ignored]]` code``` and [[real-after-triple]]",
                "Next line [[still-extracted]]",
                "Invalid: [[notes/inbox/]] [[notes/inbox/.md]] [[.md]] [[notes//inbox/foo]] "
                "[[notes/inbox/ .md]] [[notes/ /foo]]",
            ]
        )
        self.assertEqual(
            extract_wikilinks(text),
            [
                ExtractedLink("real-after-triple", "real-after-triple", ""),
                ExtractedLink("still-extracted", "still-extracted", ""),
            ],
        )


if __name__ == "__main__":
    unittest.main()

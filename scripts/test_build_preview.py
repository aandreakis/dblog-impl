from __future__ import annotations

import pathlib
import tempfile
import unittest
from unittest import mock

import sys

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import build_preview  # noqa: E402


class BuildPreviewTests(unittest.TestCase):
    def test_skip_dir_parts_includes_target_and_bin(self) -> None:
        self.assertIn("target", build_preview.SKIP_DIR_PARTS)
        self.assertIn("bin", build_preview.SKIP_DIR_PARTS)
        self.assertTrue(
            build_preview.should_skip(pathlib.Path("ops/tap-tui/target/debug/README.md"))
        )
        self.assertTrue(build_preview.should_skip(pathlib.Path("bin/README.md")))
        self.assertFalse(build_preview.should_skip(pathlib.Path("docs/target.md")))
        self.assertFalse(build_preview.should_skip(pathlib.Path("docs/bin.md")))

    def test_iter_markdown_files_skips_target_and_bin_directories(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "README.md").write_text("# Root\n", encoding="utf-8")
            (root / "docs").mkdir()
            (root / "docs" / "guide.md").write_text("# Guide\n", encoding="utf-8")
            (root / "ops" / "tap-tui" / "target" / "debug").mkdir(parents=True)
            (root / "ops" / "tap-tui" / "target" / "debug" / "README.md").write_text(
                "# Crate\n", encoding="utf-8"
            )
            (root / "bin").mkdir()
            (root / "bin" / "notes.md").write_text("# Bin\n", encoding="utf-8")

            with mock.patch.object(build_preview, "ROOT", root):
                found = build_preview.iter_markdown_files()

            self.assertEqual(
                found,
                [pathlib.Path("README.md"), pathlib.Path("docs/guide.md")],
            )

    def test_escape_for_script_is_case_insensitive_and_handles_variants(self) -> None:
        sample = (
            "lower </script> upper </SCRIPT> mixed </ScRiPt > "
            "whitespace </SCRIPT\t>"
        )
        escaped = build_preview.escape_for_script(sample)
        self.assertNotIn("</script", escaped.lower())
        self.assertEqual(
            escaped,
            "lower <\\/script> upper <\\/script> mixed <\\/script > "
            "whitespace <\\/script\t>",
        )

    def test_render_markdown_page_preserves_literal_template_tokens(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            out = root / "preview"
            doc = root / "docs" / "tokens.md"
            doc.parent.mkdir(parents=True)
            body = (
                "# Tokens\n\n"
                "Keep __SRC__ and __SCRIPTS__ and __TITLE__ and __CONTENT__ literal.\n"
            )
            doc.write_text(body, encoding="utf-8")

            rel = pathlib.Path("docs/tokens.md")
            with (
                mock.patch.object(build_preview, "ROOT", root),
                mock.patch.object(build_preview, "OUT", out),
            ):
                build_preview.render_markdown_page(rel, {rel.as_posix()})

            rendered = (out / "docs" / "tokens.html").read_text(encoding="utf-8")
            expected_source = (
                '<script type="text/markdown" id="md-source">'
                + body
                + "</script>"
            )
            self.assertIn(expected_source, rendered)
            self.assertIn("Rendered locally from docs/tokens.md", rendered)
            self.assertEqual(rendered.count("marked.min.js"), 1)

    def test_render_text_page_preserves_literal_template_tokens(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            out = root / "preview"
            license_file = root / "LICENSE"
            license_file.write_text(
                "Notice __SRC__ and __SCRIPTS__ verbatim.\n", encoding="utf-8"
            )

            with (
                mock.patch.object(build_preview, "ROOT", root),
                mock.patch.object(build_preview, "OUT", out),
            ):
                build_preview.render_text_page(pathlib.Path("LICENSE"))

            rendered = (out / "LICENSE.html").read_text(encoding="utf-8")
            self.assertIn(
                '<pre class="plain-text">Notice __SRC__ and __SCRIPTS__ verbatim.\n</pre>',
                rendered,
            )

    def test_md_scripts_sanitizes_html_before_dom_insertion(self) -> None:
        scripts = build_preview.MD_SCRIPTS
        self.assertNotIn(".innerHTML = marked.parse", scripts)
        self.assertIn("sanitizeHtml", scripts)
        self.assertIn("DOMParser", scripts)
        self.assertIn("replaceChildren", scripts)
        for blocked_tag in ("'script'", "'iframe'", "'object'", "'embed'", "'style'"):
            self.assertIn(blocked_tag, scripts)
        self.assertIn("startsWith('on')", scripts)
        self.assertIn("isSafeUrl", scripts)
        for safe_proto in ("'http:'", "'https:'", "'mailto:'"):
            self.assertIn(safe_proto, scripts)
        self.assertIn("srcset", scripts)


def load_tests(
    loader: unittest.TestLoader, tests: unittest.TestSuite, pattern: str | None
) -> unittest.TestSuite:
    if pattern is not None:
        demo_dir = SCRIPTS_DIR / "demo"
        if demo_dir.is_dir() and not (demo_dir / "__init__.py").exists():
            tests.addTests(
                loader.discover(
                    str(demo_dir), pattern=pattern, top_level_dir=str(demo_dir)
                )
            )
    return tests


if __name__ == "__main__":
    unittest.main()

"""Rich markdown sent to Telegram must not carry links it cannot open."""
import unittest

from starling.bot import _rich_safe_markdown


class RichSafeMarkdownTests(unittest.TestCase):
    def test_local_image_becomes_label_and_markup_survives(self):
        text = "### s · Claude\n\n![Обложка](/tmp/x/cover.jpg)\n\n**жирный**"
        self.assertEqual(_rich_safe_markdown(text), "### s · Claude\n\n🖼 Обложка\n\n**жирный**")

    def test_relative_and_empty_links_unwrap_web_links_stay(self):
        self.assertEqual(
            _rich_safe_markdown("[доку](https://e.com/x) [файл](docs/a.md) [пусто]() [почта](mailto:a@b.c)"),
            "[доку](https://e.com/x) файл пусто [почта](mailto:a@b.c)")

    def test_code_is_untouched(self):
        text = "`![x](/tmp/y)`\n```\n[a](/b)\n```\n[c](/d)"
        self.assertEqual(_rich_safe_markdown(text), "`![x](/tmp/y)`\n```\n[a](/b)\n```\nc")


if __name__ == "__main__":
    unittest.main()

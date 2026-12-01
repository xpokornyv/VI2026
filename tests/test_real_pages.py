import json
import unittest
from pathlib import Path

from crawler.parser import parse_recipe_html
from crawler.regex_extractor import extract_regex_fields


class RealSavedPageTests(unittest.TestCase):
    def test_twenty_saved_food_pages_parse_offline(self):
        pages = sorted(Path("data/raw_html").glob("*/*.html"))[:20]
        if len(pages) < 20:
            self.skipTest("At least 20 saved raw HTML pages are required")
        for page in pages:
            metadata = json.loads(page.with_suffix(".json").read_text(encoding="utf-8"))
            html = page.read_text(encoding="utf-8")
            record = parse_recipe_html(html, metadata["source_url"])
            self.assertTrue(record["recipe_id"])
            self.assertTrue(record["name"])
            self.assertEqual(record["source_url"], metadata["source_url"])
            self.assertIsInstance(extract_regex_fields(html), dict)

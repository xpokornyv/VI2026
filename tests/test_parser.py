import csv
import json
import tempfile
import unittest
from pathlib import Path

from crawler.parser import duration_to_minutes, extract_json_ld_blocks, parse_recipe_html
from crawler.storage import FIELDNAMES, TSVStorage
from crawler.url_manager import URLManager, normalize_url


FIXTURE = """<html><script type="application/ld+json">
{"@context":"http://schema.org","@graph":[{"@type":"BreadcrumbList"},{"@type":"Recipe","name":"Best Banana Bread","author":"lkadlec","prepTime":"PT10M","cookTime":"PT1H","totalTime":"PT1H10M","recipeIngredient":["2 bananas"],"recipeInstructions":[{"@type":"HowToStep","text":"Mix."}],"nutrition":{"calories":"272.8","proteinContent":"3.7"},"aggregateRating":{"ratingValue":"5.0","reviewCount":"2357"}}
]}
</script></html>"""


class CrawlerTests(unittest.TestCase):
    def test_json_ld_and_nested_recipe(self):
        self.assertEqual(len(extract_json_ld_blocks(FIXTURE)), 1)
        record = parse_recipe_html(FIXTURE, "https://www.food.com/recipe/banana-bread-2886")
        self.assertEqual(record["name"], "Best Banana Bread")
        self.assertEqual(record["prep_time_minutes"], 10)
        self.assertEqual(record["cook_time_minutes"], 60)
        self.assertEqual(record["ingredients"], ["2 bananas"])

    def test_missing_fields_are_empty(self):
        record = parse_recipe_html('<script type="application/ld+json">{"@type":"Recipe","name":"X"}</script>', "https://example.test/recipe/x")
        self.assertEqual(record["description"], "")
        self.assertEqual(record["fiber"], "")
        self.assertEqual(record["instructions"], [])

    def test_duration_conversion(self):
        self.assertEqual(duration_to_minutes("P1DT2H3M30S"), 1564)
        self.assertIsNone(duration_to_minutes("not-a-duration"))

    def test_tsv_serialization(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "recipes.tsv"
            TSVStorage(path).write([parse_recipe_html(FIXTURE, "https://example.test/recipe/1")])
            with path.open(encoding="utf-8", newline="") as handle:
                row = next(csv.DictReader(handle, delimiter="\t"))
            self.assertEqual(row["name"], "Best Banana Bread")
            self.assertEqual(json.loads(row["ingredients"]), ["2 bananas"])
            self.assertEqual(list(row), FIELDNAMES)

    def test_duplicate_urls(self):
        manager = URLManager(["HTTPS://Example.test:443/recipe/a", "https://example.test/recipe/a#reviews"])
        self.assertEqual(len(manager), 1)
        self.assertEqual(normalize_url(manager.pop()), "https://example.test/recipe/a")


if __name__ == "__main__":
    unittest.main()

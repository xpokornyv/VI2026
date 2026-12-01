import json
import math
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from crawler.indexer import IDF_METHODS, InvertedIndex, tokenize


PROJECT_ROOT = Path(__file__).resolve().parent.parent


class IndexerTests(unittest.TestCase):
    def setUp(self):
        self.index = InvertedIndex()
        self.index.add({"recipe_id": "1", "source_url": "u1", "name": "Chicken Pasta", "description": "chicken", "ingredients": '["chicken", "pasta", "salt"]', "instructions": "[]"})
        self.index.add({"recipe_id": "2", "source_url": "u2", "name": "Apple Pie", "description": "sweet", "ingredients": '["apple", "salt"]', "instructions": "[]"})

    def test_tokenization_and_postings(self):
        self.assertEqual(tokenize("Chicken, pasta!"), ["chicken", "pasta"])
        self.assertEqual(self.index.postings["chicken"]["1"], 3)
        self.assertEqual(len(self.index.postings["chicken"]), 1)

    def test_supported_idf_methods(self):
        self.assertEqual(IDF_METHODS, ("smoothed", "standard"))
        with self.assertRaises(ValueError):
            self.index.idf("chicken", "probabilistic")
        with self.assertRaises(ValueError):
            self.index.search("chicken", "probabilistic")

    def test_smoothed_idf(self):
        # N = 2, df = 1: ln(3 / 2) + 1
        self.assertAlmostEqual(self.index.idf("chicken", "smoothed"), math.log(3 / 2) + 1)
        self.assertAlmostEqual(self.index.idf("chicken", "smoothed"), 1.4054651081)
        # A term in every document still gets weight 1.
        self.assertAlmostEqual(self.index.idf("salt", "smoothed"), 1.0)

    def test_standard_idf(self):
        # N = 2, df = 1: ln(2 / 1)
        self.assertAlmostEqual(self.index.idf("chicken", "standard"), math.log(2))
        self.assertAlmostEqual(self.index.idf("chicken", "standard"), 0.6931471806)

    def test_standard_idf_is_zero_for_term_in_every_document(self):
        self.assertEqual(self.index.idf("salt", "standard"), 0.0)
        results = self.index.search("salt", "standard")
        self.assertEqual([item["score"] for item in results], [0.0, 0.0])

    def test_missing_terms_do_not_divide_by_zero(self):
        self.assertEqual(self.index.idf("missing", "standard"), 0.0)
        self.assertAlmostEqual(self.index.idf("missing", "smoothed"), math.log(3) + 1)
        for method in IDF_METHODS:
            self.assertEqual(self.index.search("missing", method), [])
            self.assertEqual(self.index.search("missing chicken", method), self.index.search("chicken", method))
        self.assertEqual(InvertedIndex().idf("anything", "standard"), 0.0)

    def test_standard_score_uses_log_tf_weighting(self):
        result = self.index.search("chicken pasta", "standard")[0]
        expected = (1 + math.log(3)) * math.log(2) + (1 + math.log(2)) * math.log(2)
        self.assertEqual(result["recipe_id"], "1")
        self.assertAlmostEqual(result["score"], expected)

    def test_ties_are_broken_by_recipe_id(self):
        self.index.add({"recipe_id": "0", "source_url": "u0", "name": "Apple", "description": "", "ingredients": '["apple"]', "instructions": "[]"})
        for method in IDF_METHODS:
            self.assertEqual([item["recipe_id"] for item in self.index.search("apple", method)], ["0", "2"])

    def test_compare_idf_methods(self):
        comparison = self.index.compare_idf_methods("chicken missing", top=5)
        self.assertEqual(set(comparison["terms"]), {"chicken"})
        self.assertEqual(set(comparison["rankings"]), set(IDF_METHODS))
        self.assertEqual(comparison["rankings"]["standard"][0]["rank"], 1)
        self.assertEqual(comparison["rankings"]["standard"][0]["tf"], {"chicken": 3})
        self.assertTrue(comparison["identical_ranking"])

    def test_ranking_and_persistence(self):
        self.assertEqual(self.index.search("chicken", top=1)[0]["recipe_id"], "1")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "index.json"
            self.index.save(path)
            loaded = InvertedIndex.load(path)
            self.assertEqual(loaded.search("pasta")[0]["recipe_id"], "1")

    def test_cli_search_with_both_idf_methods(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "index.json"
            self.index.save(path)
            for method in IDF_METHODS:
                completed = subprocess.run(
                    [sys.executable, "main.py", "search", "chicken pasta", "--index", str(path), "--idf", method, "--top", "10"],
                    cwd=PROJECT_ROOT, capture_output=True, text=True, encoding="utf-8", check=True,
                )
                results = json.loads(completed.stdout)
                self.assertEqual(results, self.index.search("chicken pasta", method, 10))
            rejected = subprocess.run(
                [sys.executable, "main.py", "search", "chicken", "--index", str(path), "--idf", "probabilistic"],
                cwd=PROJECT_ROOT, capture_output=True, text=True,
            )
            self.assertEqual(rejected.returncode, 2)
            self.assertIn("invalid choice", rejected.stderr)

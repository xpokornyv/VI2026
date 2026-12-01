"""Integration tests on the real project data and the real, fully built indexes.

Prerequisites (inside Docker):
    python main.py lucene build
    python main.py lucene build-enriched
Expected numbers are cross-checked against the Spark outputs (docs/consultation_3.md and
data/spark/*-statistics.json), not hard-coded from the Lucene run itself.
"""

import json
import unittest
from pathlib import Path

try:
    import lucene  # noqa: F401
    HAVE_LUCENE = True
except ImportError:
    HAVE_LUCENE = False

ROOT = Path(__file__).resolve().parent.parent
FOODCOM = ROOT / "data" / "lucene" / "foodcom"
ENRICHED = ROOT / "data" / "lucene" / "enriched"
TSV = ROOT / "data" / "recipes-live.tsv"
SPARK = ROOT / "data" / "spark"


def _tsv_recipe_count() -> int:
    import csv

    csv.field_size_limit(1 << 30)
    with TSV.open(encoding="utf-8", newline="") as handle:
        return len({row["recipe_id"] for row in csv.DictReader(handle, delimiter="\t") if row.get("recipe_id")})


@unittest.skipUnless(HAVE_LUCENE and ENRICHED.exists() and FOODCOM.exists(), "real Lucene indexes not built")
class RealDataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from lucene_index import engine

        cls.engine = engine
        cls.enriched = engine.LuceneSearcher(ENRICHED)
        cls.foodcom = engine.LuceneSearcher(FOODCOM)

    @classmethod
    def tearDownClass(cls):
        cls.enriched.close()
        cls.foodcom.close()

    def count(self, query, searcher=None):
        return (searcher or self.enriched).search(query, 1)["total_hits"]

    def test_document_counts_match_tsv(self):
        expected = _tsv_recipe_count()
        self.assertEqual(expected, 19990)
        self.assertEqual(self.foodcom.num_docs, expected)
        self.assertEqual(self.enriched.num_docs, expected)
        self.assertEqual(self.count("*:*"), expected)

    def test_unique_recipe_ids(self):
        # every recipe_id term matches exactly one document
        for recipe_id in ("527346", "535011", "8606", "89434"):
            self.assertEqual(self.count(f"recipe_id:{recipe_id}"), 1)

    def test_enrichment_counts_match_spark_statistics(self):
        dish_stats = json.loads((SPARK / "dish-join-statistics.json").read_text(encoding="utf-8"))
        text = json.dumps(dish_stats)
        self.assertIn("10469", text)  # linked recipes reported by the Spark dish JOIN
        self.assertEqual(self.count("has_dish_wiki:true"), 10469)
        self.assertEqual(self.count("has_dish_wiki:false"), 19990 - 10469)
        self.assertEqual(self.count("has_ingredient_wiki:true"), 19904)
        self.assertEqual(self.count("dish_match_level:specific"), 7769)
        self.assertEqual(self.count("dish_match_level:generic"), 2700)

    def test_most_frequent_dish_articles(self):
        # docs/consultation_3.md: Pizza 151, Cheesecake 142, Meatloaf 94 recipes
        self.assertEqual(self.count('dish_wiki_title_exact:"pizza"'), 151)
        self.assertEqual(self.count('dish_wiki_title_exact:"cheesecake"'), 142)
        self.assertEqual(self.count('dish_wiki_title_exact:"meatloaf"'), 94)

    def test_ingredient_join_most_linked_page(self):
        # docs/consultation_3.md: Salt linked to 9 026 recipe-ingredient lines; recipes <= lines
        salt = self.count('ing_wiki_title_exact:"salt"')
        self.assertGreater(salt, 5000)
        self.assertLessEqual(salt, 9026)

    def test_fulltext_and_phrase(self):
        hits = self.enriched.search('"chocolate cake"', 10)["hits"]
        self.assertTrue(hits)
        self.assertTrue(all("chocolate" in json.dumps(h).lower() for h in hits))
        self.assertGreater(self.count("chicken rice"), self.count("chicken AND rice"))
        self.assertEqual(self.count("chicken OR beef"), self.count("chicken") + self.count("beef") - self.count("chicken AND beef"))

    def test_fuzzy_finds_lasagna(self):
        hits = self.enriched.search("lasanga~2", 10)["hits"]
        self.assertTrue(any("lasagna" in h["name"].lower() for h in hits))
        # the corpus itself contains one misspelt recipe ("Vegetable Lasanga", id 528330)
        self.assertEqual(self.count("lasanga"), 1)
        self.assertGreater(self.count("lasanga~2"), 100)

    def test_numeric_ranges_and_sort(self):
        total = self.count("*:*")
        with_rating = self.count("rating:[0 TO 5]")
        self.assertEqual(total - with_rating, 4711)  # blank rating cells in the TSV
        self.assertEqual(self.count("missing_numeric:rating"), 4711)
        hits = self.enriched.search("chicken AND calories:[200 TO 500]", 50, fields=["calories"])["hits"]
        self.assertTrue(all(200 <= h["calories"] <= 500 for h in hits))
        top = self.enriched.search("", 20, sorts=[self.engine.SortSpec.parse("protein:desc")])["hits"]
        values = [h["protein"] for h in top]
        self.assertEqual(values, sorted(values, reverse=True))
        quick = self.enriched.search("soup", 20, filters=["total_time_minutes:<=30"], fields=["total_time_minutes"])["hits"]
        self.assertTrue(quick and all(h["total_time_minutes"] <= 30 for h in quick))

    def test_wikipedia_queries(self):
        self.assertGreater(self.count("dish_wiki_origin_country:italy"), 0)
        self.assertGreater(self.count('ing_wiki_categories:"root vegetables"'), 0)
        combined = self.enriched.search("ingredients:chicken AND dish_wiki_cuisines:mexican", 20,
                                        fields=["dish_wiki_cuisines", "ingredients"])["hits"]
        self.assertTrue(combined)
        for hit in combined:
            self.assertTrue(any("mexican" in c.lower() for c in hit["dish_wiki_cuisines"]))
            self.assertTrue(any("chicken" in i.lower() for i in hit["ingredients"]))

    def test_foodcom_index_has_no_wiki_fields(self):
        self.assertNotIn("dish_wiki_title", self.foodcom.field_names)
        self.assertIn("dish_wiki_title", self.enriched.field_names)


if __name__ == "__main__":
    unittest.main()

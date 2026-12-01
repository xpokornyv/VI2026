"""PyLucene index tests on small hand-made data (skipped where PyLucene is not installed).

Run in Docker:  docker compose run --rm tests
"""

import shutil
import tempfile
import unittest
from pathlib import Path

try:
    import lucene  # noqa: F401
    HAVE_LUCENE = True
except ImportError:  # e.g. the Windows venv - PyLucene lives in the Docker image
    HAVE_LUCENE = False

from lucene_index import sources
from tests.lucene_fixtures import ABSTRACTS, DISH_JOIN_ROWS, INGREDIENT_JOIN_ROWS, MAIN_INGREDIENTS, RECIPE_ROWS


def fixture_records(enriched=True):
    records = list(sources._dedupe(RECIPE_ROWS, sources.LoadStats()))
    if not enriched:
        return records
    ingredients = sources.aggregate_ingredient_links(INGREDIENT_JOIN_ROWS, ABSTRACTS)
    dishes = sources.dish_links(DISH_JOIN_ROWS, MAIN_INGREDIENTS, ABSTRACTS)
    return [sources.enrich_record(r, ingredients.get(r["recipe_id"]), dishes.get(r["recipe_id"])) for r in records]


@unittest.skipUnless(HAVE_LUCENE, "PyLucene not installed (run in the Docker image)")
class LuceneIndexTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from lucene_index import engine

        cls.engine = engine
        cls.tmp = Path(tempfile.mkdtemp(prefix="lucene-test-"))
        cls.index_dir = cls.tmp / "enriched"
        records = fixture_records()
        # Feed the duplicate record again: updateDocument must keep one document per recipe_id.
        cls.build_stats = engine.build_index(records + [dict(records[0], name="Chicken Fried Rice")], cls.index_dir, {"variant": "test"})
        cls.searcher = engine.LuceneSearcher(cls.index_dir)

    @classmethod
    def tearDownClass(cls):
        cls.searcher.close()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def ids(self, query, top=20, **kwargs):
        return [hit["recipe_id"] for hit in self.searcher.search(query, top, **kwargs)["hits"]]

    def count(self, query):
        return self.searcher.search(query, 1)["total_hits"]

    # -- creation / reopening -----------------------------------------------------------------
    def test_document_count_and_no_duplicates(self):
        self.assertEqual(self.build_stats["documents_added"], 7)  # 6 records + 1 re-added duplicate
        self.assertEqual(self.searcher.num_docs, 6)
        self.assertEqual(self.count("recipe_id:1"), 1)

    def test_reopen_existing_index(self):
        with self.engine.LuceneSearcher(self.index_dir) as reopened:
            self.assertEqual(reopened.num_docs, 6)
            self.assertEqual(reopened.commit_data()["variant"], "test")
            self.assertEqual(reopened.search("lasagna", 1)["hits"][0]["recipe_id"], "4")

    def test_rebuild_replaces_index(self):
        target = self.tmp / "rebuild"
        self.engine.build_index(fixture_records(False), target)
        self.engine.build_index(fixture_records(False)[:2], target)
        with self.engine.LuceneSearcher(target) as s:
            self.assertEqual(s.num_docs, 2)

    # -- query types ----------------------------------------------------------------------------
    def test_fulltext_bm25(self):
        hits = self.searcher.search("chicken rice", 10)["hits"]
        self.assertEqual(hits[0]["recipe_id"], "1")  # both terms, in the title
        self.assertEqual({h["recipe_id"] for h in hits}, {"1", "5", "6"})
        self.assertGreater(hits[0]["score"], hits[-1]["score"])

    def test_boolean_and_or_not(self):
        self.assertEqual(set(self.ids("chicken AND rice")), {"1"})
        self.assertEqual(set(self.ids("chicken OR beef")), {"1", "2", "4", "5"})
        self.assertEqual(set(self.ids("chicken AND NOT rice")), {"5"})
        self.assertEqual(set(self.ids("(chicken OR beef) AND (rice OR carrots)")), {"1", "2"})

    def test_default_operator_and(self):
        with self.engine.LuceneSearcher(self.index_dir, self.engine.ParserOptions(default_operator="AND")) as s:
            self.assertEqual([h["recipe_id"] for h in s.search("chicken rice", 10)["hits"]], ["1"])

    def test_phrase(self):
        self.assertEqual(self.ids('"chocolate cake"'), ["3"])
        self.assertEqual(self.ids('"cake chocolate"'), [])
        # no phrase match across two ingredient lines (position increment gap)
        self.assertEqual(self.ids('ingredients:"rice chicken"'), [])
        self.assertEqual(self.ids('ingredients:"chicken breast"'), ["1"])

    def test_fuzzy(self):
        self.assertEqual(self.ids("lasanga~2"), ["4"])
        self.assertEqual(self.ids("lasanga"), [])
        self.assertIn("1", self.ids("chiken~1"))

    def test_numeric_ranges(self):
        self.assertEqual(set(self.ids("calories:[200 TO 500]")), {"1", "3", "5"})
        self.assertEqual(set(self.ids("calories:{350.5 TO 500]")), {"3", "5"})
        self.assertEqual(set(self.ids("protein:>=35")), {"2", "4", "5"})
        self.assertEqual(set(self.ids("protein: >= 35")), {"2", "4", "5"})
        self.assertEqual(set(self.ids("prep_time_minutes:<=15")), {"1", "5"})
        self.assertEqual(set(self.ids("prep_time_minutes:<15")), {"1"})
        self.assertEqual(set(self.ids("calories:[500 TO *]")), {"2", "4"})
        self.assertEqual(set(self.ids("servings:4")), {"1", "5"})
        self.assertEqual(set(self.ids("rating:4.5")), {"1"})

    def test_combined_queries_and_filters(self):
        self.assertEqual(set(self.ids("chicken AND calories:[200 TO 500]")), {"1", "5"})
        self.assertEqual(set(self.ids("chicken", filters=["calories:<=400"])), {"1"})
        scored = self.searcher.search("chicken", 10)["hits"]
        filtered = self.searcher.search("chicken", 10, filters=["calories:<=400"])["hits"]
        self.assertAlmostEqual(filtered[0]["score"], next(h["score"] for h in scored if h["recipe_id"] == "1"), places=4)

    def test_field_specific(self):
        self.assertEqual(set(self.ids("name:chicken")), {"1", "5"})
        self.assertEqual(set(self.ids("category:dessert")), {"3"})
        self.assertEqual(set(self.ids('category_exact:"chicken"')), {"1"})
        self.assertEqual(set(self.ids('keyword_exact:"< 30 mins"')), {"1"})
        self.assertEqual(set(self.ids("ingredients:tortillas")), {"5"})

    def test_sorting_and_missing_values_last(self):
        sort = self.engine.SortSpec
        asc = self.ids("", sorts=[sort.parse("rating:asc")])
        desc = self.ids("", sorts=[sort.parse("rating:desc")])
        self.assertEqual(asc[:4], ["4", "1", "5", "2"])
        self.assertEqual(desc[:4], ["2", "5", "1", "4"])
        self.assertEqual(set(asc[4:]), {"3", "6"})  # missing ratings last in both directions
        self.assertEqual(set(desc[4:]), {"3", "6"})
        self.assertEqual(self.ids("chicken", sorts=[sort.parse("calories:desc")]), ["5", "1"])
        hit = self.searcher.search("", 1, sorts=[sort.parse("total_time_minutes:asc")])["hits"][0]
        self.assertEqual((hit["recipe_id"], hit["total_time_minutes"]), ("6", 20))
        with self.assertRaises(self.engine.QuerySyntaxError):
            sort.parse("name:asc")

    def test_missing_numeric_values_not_zero(self):
        self.assertNotIn("3", self.ids("rating:[0 TO 5]"))
        self.assertEqual(set(self.ids("missing_numeric:rating")), {"3", "6"})
        self.assertIn("6", self.ids("protein:0"))  # a real zero is indexed
        self.assertNotIn("6", self.ids("calories:[* TO 100000]"))  # negative calories -> missing
        stored = self.searcher.search("recipe_id:3", 1, fields=["rating", "calories"])["hits"][0]
        self.assertIsNone(stored["rating"])
        self.assertEqual(stored["calories"], 480.0)

    # -- Wikipedia ------------------------------------------------------------------------------
    def test_ingredient_join_fields(self):
        self.assertEqual(set(self.ids('ing_wiki_categories:"root vegetables"')), {"2"})
        self.assertEqual(set(self.ids('ing_wiki_title:"chicken as food"')), {"1", "5"})
        self.assertEqual(set(self.ids("ing_wiki_origin_country:peru")), {"2"})
        self.assertEqual(set(self.ids("ing_wiki_abstract:carrot")), {"2"})
        self.assertEqual(set(self.ids("ing_wiki_pages:[3 TO *]")), {"1"})

    def test_dish_join_fields(self):
        self.assertEqual(self.ids("dish_wiki_origin_country:italy"), ["4"])
        self.assertEqual(self.ids("dish_wiki_cuisines:mexican"), ["5"])
        self.assertEqual(self.ids('dish_wiki_history:"middle ages"'), ["3"])
        self.assertEqual(self.ids("dish_wiki_alternate_names:lasagne"), ["4"])
        self.assertEqual(self.ids("dish_wiki_main_ingredients:tortilla"), ["5"])
        self.assertEqual(set(self.ids("dish_match_level:generic")), {"3"})
        self.assertEqual(self.ids('dish_wiki_title_exact:"fried rice"'), ["1"])
        self.assertEqual(self.ids("dish_origin:naples"), ["4"])

    def test_recipes_without_wiki_remain_searchable(self):
        self.assertEqual(self.ids("plain"), ["6"])
        self.assertEqual(self.ids("has_dish_wiki:false"), ["6"])
        self.assertEqual(set(self.ids("has_ingredient_wiki:false")), {"3", "6"})

    def test_multiple_wiki_records_one_document(self):
        hit = self.searcher.search("recipe_id:1", 1, fields=["ing_wiki_title", "ing_wiki_json", "dish_wiki_title"])["hits"][0]
        self.assertEqual(hit["ing_wiki_title"], ["Rice", "Chicken as food", "Eggs as food"])
        self.assertEqual(len(hit["ing_wiki_json"]), 3)
        self.assertEqual(hit["dish_wiki_title"], "Fried rice")
        self.assertEqual(self.count("ing_wiki_title:rice AND ing_wiki_title:eggs AND dish_wiki_title:fried"), 1)

    def test_combined_foodcom_and_wikipedia(self):
        self.assertEqual(self.ids("ingredients:chicken AND dish_wiki_cuisines:mexican"), ["5"])
        self.assertEqual(self.ids("beef AND ing_wiki_categories:\"italian cheeses\""), ["4"])
        self.assertEqual(self.ids("calories:[400 TO 700] AND dish_wiki_origin_country:italy"), ["4"])
        self.assertEqual(self.ids("wiki_text:sui"), ["1"])
        with self.engine.LuceneSearcher(self.index_dir, self.engine.ParserOptions(include_wiki=True)) as s:
            self.assertIn("4", [h["recipe_id"] for h in s.search("italian", 10)["hits"]])
            self.assertIn("4", [h["recipe_id"] for h in s.search("lasagne", 10)["hits"]])
        self.assertEqual(self.ids("lasagne"), [])  # default fields = Food.com only

    # -- errors ---------------------------------------------------------------------------------
    def test_invalid_queries(self):
        with self.assertRaises(self.engine.QuerySyntaxError):
            self.searcher.search("nmae:chicken")
        with self.assertRaises(self.engine.QuerySyntaxError):
            self.searcher.search("calories:[abc TO 5]")
        with self.assertRaises(self.engine.QuerySyntaxError):
            self.searcher.search('chicken AND "unclosed')

    def test_index_info(self):
        info = self.engine.index_info(self.index_dir)
        self.assertEqual(info["documents"], 6)
        self.assertIn("dish_wiki_title", info["field_names"])
        self.assertIn("calories", info["field_names"])
        self.assertGreater(info["index_size_bytes"], 0)


if __name__ == "__main__":
    unittest.main()

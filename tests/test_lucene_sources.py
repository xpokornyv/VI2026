"""Plain-Python tests of the PyLucene data layer (no JVM needed; run on Windows and in Docker)."""

import unittest

from lucene_index import sources
from lucene_index.querytext import QuerySyntaxError, check_fields, normalize_query_text, referenced_fields
from lucene_index.schema import ALL_FIELDS, FIELDS_BY_NAME, NUMERIC_FIELDS, POINT_FIELDS
from lucene_index.wikitext import extract_lead
from tests.lucene_fixtures import (
    ABSTRACTS, DISH_JOIN_ROWS, INGREDIENT_JOIN_ROWS, MAIN_INGREDIENTS, RECIPE_ROWS,
)


class NumericParsingTests(unittest.TestCase):
    def test_missing_and_invalid_values_are_none_not_zero(self):
        self.assertIsNone(sources.parse_int(""))
        self.assertIsNone(sources.parse_int("abc"))
        self.assertIsNone(sources.parse_int("-3"))
        self.assertIsNone(sources.parse_int("2.5"))
        self.assertEqual(sources.parse_int("0"), 0)
        self.assertEqual(sources.parse_int("15"), 15)
        self.assertEqual(sources.parse_int("15.0"), 15)
        self.assertIsNone(sources.parse_float(""))
        self.assertIsNone(sources.parse_float("nan"))
        self.assertIsNone(sources.parse_float("inf"))
        self.assertEqual(sources.parse_float("0"), 0.0)
        self.assertIsNone(sources.parse_float("7", maximum=5.0))

    def test_servings_first_number_like_spark(self):
        self.assertEqual(sources.parse_servings("4 serving(s)"), 4)
        self.assertEqual(sources.parse_servings("4-6 serving(s)"), 4)
        self.assertIsNone(sources.parse_servings("a few"))
        self.assertEqual(sources.parse_servings(8), 8)


class RecipeLoadingTests(unittest.TestCase):
    def setUp(self):
        self.stats = sources.LoadStats()
        self.records = list(sources._dedupe(RECIPE_ROWS, self.stats))
        self.by_id = {r["recipe_id"]: r for r in self.records}

    def test_dedup_and_validation(self):
        self.assertEqual(len(self.records), 6)
        self.assertEqual(self.stats.duplicate_rows, 1)
        self.assertEqual(self.stats.invalid_rows, 1)
        self.assertEqual(self.by_id["1"]["name"], "Chicken Fried Rice")

    def test_mapping_and_lists(self):
        r = self.by_id["1"]
        self.assertEqual(r["ingredients"][1], "1 chicken breast, diced")
        self.assertEqual(r["keywords"], ["Chicken", "Asian", "< 30 Mins"])
        self.assertEqual(r["servings"], 4)
        self.assertEqual(r["servings_text"], "4 serving(s)")
        self.assertEqual(r["calories"], 350.5)
        self.assertEqual(r["review_count"], 12)
        self.assertEqual(r["date_published"], "2010-05-01")
        self.assertEqual(r["missing_numeric"], [])

    def test_missing_numeric_values(self):
        cake = self.by_id["3"]
        self.assertIsNone(cake["rating"])
        self.assertIsNone(cake["review_count"])
        self.assertEqual(cake["missing_numeric"], ["rating", "review_count"])
        rice = self.by_id["6"]
        self.assertIsNone(rice["prep_time_minutes"])  # "abc"
        self.assertIsNone(rice["calories"])  # negative
        self.assertIsNone(rice["rating"])  # > 5
        self.assertEqual(rice["protein"], 0.0)  # real zero stays zero
        self.assertEqual(rice["servings"], 2)
        self.assertEqual(self.stats.invalid_numeric["prep_time_minutes"], 1)
        self.assertGreaterEqual(self.stats.missing_numeric["cook_time_minutes"], 1)

    def test_html_entities_cleaned_like_spark(self):
        row = dict(RECIPE_ROWS[0], description="Mom&rsquo;s   rice &amp; chicken")
        self.assertEqual(sources.normalize_recipe(row)["description"], "Mom's rice & chicken")

    def test_parquet_column_names(self):
        row = {"recipe_id": "9", "source_url": "u", "recipe_title": "Parquet Pie", "servings": "4-6 serving(s)",
               "servings_count": 4, "keywords": ["Pie", "Easy"], "ingredients": ["1 apple"], "instructions": ["Bake"],
               "calories": 100.0, "rating": None, "date_published": "2004-04-19"}
        record = sources.normalize_recipe(row)
        self.assertEqual(record["name"], "Parquet Pie")
        self.assertEqual(record["servings"], 4)
        self.assertEqual(record["keywords"], ["Pie", "Easy"])
        self.assertIsNone(record["rating"])


class WikipediaAggregationTests(unittest.TestCase):
    def setUp(self):
        self.ingredients = sources.aggregate_ingredient_links(INGREDIENT_JOIN_ROWS, ABSTRACTS)
        self.dishes = sources.dish_links(DISH_JOIN_ROWS, MAIN_INGREDIENTS, ABSTRACTS)

    def test_multiple_wiki_links_aggregated_per_recipe(self):
        r1 = self.ingredients["1"]
        self.assertEqual(r1["ing_wiki_title"], ["Rice", "Chicken as food", "Eggs as food"])
        self.assertEqual(r1["ing_wiki_pages"], 3)
        self.assertEqual(r1["ing_wiki_links"], 3)
        self.assertEqual(r1["ingredient_count"], 3)
        self.assertEqual(r1["ing_wiki_match_type"], ["head_noun", "redirect", "synonym"])
        self.assertEqual(len(r1["ing_wiki_json"]), 3)

    def test_unlinked_ingredient_lines_and_dedup_by_page(self):
        r2 = self.ingredients["2"]
        self.assertEqual(r2["ingredient_count"], 3)
        self.assertEqual(r2["ing_wiki_links"], 2)
        self.assertAlmostEqual(r2["ing_wiki_coverage"], 0.6667)
        # "Root vegetables" appears on two pages but is stored once
        self.assertEqual(r2["ing_wiki_categories"], ["Root vegetables", "Andean cuisine"])
        self.assertIn("beef chuck", r2["ingredient_normalized"])
        self.assertEqual(r2["ing_wiki_abstract"], ["The carrot is a root vegetable."])
        duplicated = sources.aggregate_ingredient_links(INGREDIENT_JOIN_ROWS + INGREDIENT_JOIN_ROWS[:2])
        self.assertEqual(duplicated["1"]["ing_wiki_links"], 3)

    def test_dish_join_one_per_recipe(self):
        self.assertEqual(set(self.dishes), {"1", "2", "3", "4", "5"})  # recipe 6 has no dish article
        lasagna = self.dishes["4"]
        self.assertEqual(lasagna["dish_wiki_title"], "Lasagna")
        self.assertEqual(lasagna["dish_wiki_main_ingredients"], ["Pasta", "cheese", "ragù"])
        self.assertEqual(lasagna["dish_wiki_abstract"], ABSTRACTS[4000])
        # a second (generic) row for the same recipe does not replace the specific one
        extra = dict(DISH_JOIN_ROWS[3], wiki_page_id=1, wiki_title="Pasta", match_level="generic")
        self.assertEqual(sources.dish_links(DISH_JOIN_ROWS + [extra])["4"]["dish_wiki_title"], "Lasagna")

    def test_enrich_keeps_recipe_without_wiki(self):
        record = {"recipe_id": "6", "name": "Plain Rice"}
        enriched = sources.enrich_record(record, None, None)
        self.assertEqual(enriched["has_ingredient_wiki"], "false")
        self.assertEqual(enriched["has_dish_wiki"], "false")
        self.assertEqual(enriched["wiki_text"], [])
        self.assertEqual(enriched["name"], "Plain Rice")

    def test_enrich_separates_dish_and_ingredient_information(self):
        enriched = sources.enrich_record({"recipe_id": "4", "name": "Lasagna"}, self.ingredients["4"], self.dishes["4"])
        self.assertEqual(enriched["dish_wiki_origin_country"], "Italy")
        self.assertEqual(enriched["ing_wiki_origin_country"], ["Italy"])
        self.assertEqual(enriched["dish_origin"], ["Italy", "Naples"])
        self.assertIn("Italian pasta dish", enriched["wiki_text"])
        self.assertIn("Italian whey cheese", enriched["wiki_text"])


class SchemaTests(unittest.TestCase):
    def test_required_fields_exist_with_point_types(self):
        for name in ("recipe_id", "name", "description", "category", "ingredients", "instructions"):
            self.assertIn(name, FIELDS_BY_NAME)
        for name in NUMERIC_FIELDS:
            self.assertIn(name, POINT_FIELDS)
        self.assertEqual(len({spec.name for spec in ALL_FIELDS}), len(ALL_FIELDS))


class QueryTextTests(unittest.TestCase):
    def test_normalization(self):
        self.assertEqual(normalize_query_text(""), "*:*")
        self.assertEqual(normalize_query_text("protein:>=30"), "protein>=30")
        self.assertEqual(normalize_query_text("protein: >= 30"), "protein>=30")
        self.assertEqual(normalize_query_text("prep_time_minutes:<=30 AND x"), "prep_time_minutes<=30 AND x")
        self.assertEqual(normalize_query_text('"protein: >= 30" fat: <5'), '"protein: >= 30" fat<5')

    def test_field_validation(self):
        self.assertEqual(referenced_fields('name:chicken AND "x:y" calories:[1 TO 2]'), ["name", "calories"])
        check_fields("name:chicken AND calories:[200 TO 500]")
        with self.assertRaises(QuerySyntaxError):
            check_fields("nmae:chicken")
        with self.assertRaises(QuerySyntaxError):
            check_fields(normalize_query_text("protien:>=30"))


class WikitextTests(unittest.TestCase):
    def test_lead_extraction(self):
        text = (
            "{{Short description|Italian pasta dish}}\n{{Infobox prepared food\n| name = Lasagna\n| country = [[Italy]]\n}}\n"
            "'''Lasagna''' ({{IPA|it|laˈzaɲɲa}}) is a type of [[pasta]], possibly one of the oldest types,<ref>{{cite web|url=x}}</ref> "
            "made of very [[wide|wide]], flat sheets.<!-- note -->\n\n[[File:Lasagna.jpg|thumb|A [[dish]]]]\n"
            "Lasagna is a [[Naples|Neapolitan]] dish.\n\n== History ==\nOld text."
        )
        lead = extract_lead(text)
        self.assertEqual(lead, "Lasagna is a type of pasta, possibly one of the oldest types, made of very wide, flat sheets. Lasagna is a Neapolitan dish.")
        self.assertNotIn("History", lead)
        self.assertIsNone(extract_lead(None))
        long_lead = extract_lead("A sentence here. " * 100, max_chars=60)
        self.assertLessEqual(len(long_lead), 60)
        self.assertTrue(long_lead.endswith("."))


if __name__ == "__main__":
    unittest.main()

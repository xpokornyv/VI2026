import bz2
import csv
import json
import os
import tempfile
import unittest
from pathlib import Path

try:
    import pyspark  # noqa: F401
    HAVE_SPARK = bool(os.environ.get("JAVA_HOME"))
except ImportError:
    HAVE_SPARK = False

FIXTURE = Path(__file__).parent / "fixtures" / "wiki" / "enwiki-sample-pages-articles.xml"
spark = None
scratch = None


def setUpModule():
    global spark, scratch
    if HAVE_SPARK:
        from spark_pipeline.session import SparkSettings, build_session

        scratch = tempfile.TemporaryDirectory()
        spark = build_session(SparkSettings(master="local[2]", shuffle_partitions=2, app_name="vinf-tests"))


def tearDownModule():
    if spark is not None:
        spark.stop()
        scratch.cleanup()


def local_frame(rows, ddl):
    """DataFrame read from a JSON file, like the pipeline's file inputs.

    spark.createDataFrame(list) would run every query through Python worker processes, which on
    Windows costs seconds per task and made these tests take minutes.
    """
    names = [column.split()[0] for column in ddl.split(",")]
    handle, name = tempfile.mkstemp(suffix=".json", dir=scratch.name)
    os.close(handle)  # Windows cannot delete a file that still has an open handle
    path = Path(name)
    path.write_text("".join(json.dumps(dict(zip(names, row))) + "\n" for row in rows), encoding="utf-8")
    return spark.read.schema(ddl).json(str(path))


def recipe(recipe_id, name, ingredients, url=None):
    return {
        "recipe_id": recipe_id,
        "source_url": url or f"https://www.food.com/recipe/{name.lower().replace(' ', '-')}-{recipe_id}",
        "name": name,
        "description": "Line one\nline two with \"quotes\"",
        "ingredients": json.dumps(ingredients),
        "instructions": json.dumps(["Mix.", "Bake."]),
        "calories": "250.5",
        "total_time_minutes": "30",
        "servings": "4 serving(s)",
    }


@unittest.skipUnless(HAVE_SPARK, "PySpark and JAVA_HOME are required")
class FoodcomTests(unittest.TestCase):
    def process(self, rows):
        from crawler.storage import FIELDNAMES
        from spark_pipeline import foodcom

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "recipes.tsv"
            with path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=FIELDNAMES, delimiter="\t")
                writer.writeheader()
                for row in rows:
                    writer.writerow({field: row.get(field, "") for field in FIELDNAMES})
            raw = foodcom.read_recipes_tsv(spark, path, 2)
            recipes, ingredients, counts = foodcom.process(spark, raw)
            return recipes.collect(), ingredients.collect(), counts

    def test_tsv_loading_validation_and_duplicates(self):
        rows = [
            recipe("1", "Garlic Bread", ["2 cloves garlic", "1 loaf bread"]),
            recipe("1", "Garlic Bread", ["2 cloves garlic"]),  # duplicate recipe_id
            recipe("2", "Copy", ["salt"], url="https://www.food.com/recipe/garlic-bread-1"),  # duplicate URL
            recipe("3", "", ["salt"]),  # missing name
            recipe("x4", "Bad Id", ["salt"]),
            recipe("5", "Tomato Soup", ["3 fresh tomatoes", "salt, to taste"]),
        ]
        recipes, ingredients, counts = self.process(rows)
        self.assertEqual(counts["input_rows"], 6)
        self.assertEqual(counts["invalid_rows"], 2)
        self.assertEqual(counts["duplicate_rows_removed"], 2)
        self.assertEqual(sorted(r.recipe_id for r in recipes), ["1", "5"])
        soup = next(r for r in recipes if r.recipe_id == "5")
        self.assertEqual(soup.calories, 250.5)
        self.assertEqual(soup.servings_count, 4)
        self.assertIn("\n", rows[0]["description"])  # multi-line field survived the TSV reader
        self.assertEqual(
            sorted((r.recipe_id, r.ingredient_normalized) for r in ingredients),
            [("1", "garlic"), ("1", "loaf bread"), ("5", "salt"), ("5", "tomato")],
        )

    def test_html_mode_reuses_regex_extractor(self):
        from crawler.dataset import RawHTMLStore
        from crawler.parser import parse_recipe_html
        from spark_pipeline import foodcom

        BANANA_BREAD_HTML = (
            '<html><script type="application/ld+json">{"@context":"http://schema.org","@type":"Recipe",'
            '"name":"Best Banana Bread","recipeIngredient":["2 bananas"],"totalTime":"PT1H10M"}</script></html>'
        )
        with tempfile.TemporaryDirectory() as directory:
            store = RawHTMLStore(Path(directory))
            good_url = "https://www.food.com/recipe/best-banana-bread-2886"
            store.save(good_url, BANANA_BREAD_HTML)
            store.save("https://www.food.com/recipe/broken-page-99", "<html>no recipe here</html>")
            records, failures = foodcom.read_recipes_html(spark, Path(directory), "*/*.html", 2)
            rows = records.collect()
            errors = failures.collect()
        self.assertEqual(len(rows), 1)
        expected = parse_recipe_html(BANANA_BREAD_HTML, good_url)
        self.assertEqual((rows[0].recipe_id, rows[0].name, rows[0].source_url), (expected["recipe_id"], expected["name"], good_url))
        self.assertEqual(json.loads(rows[0].ingredients), ["2 bananas"])
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].source_url, "https://www.food.com/recipe/broken-page-99")
        self.assertIn("No Recipe JSON-LD", errors[0].extraction_error)

    def test_term_statistics_match_indexer_tokenization(self):
        from crawler.indexer import tokenize

        rows = [recipe("7", "Crème Brûlée", ["1 cup cream"])]
        _, _, counts = self.process(rows)
        text = " ".join([rows[0]["name"], rows[0]["description"], "1 cup cream", "Mix.", "Bake."])
        self.assertEqual(counts["total_term_occurrences"], len(tokenize(text)))
        self.assertEqual(counts["vocabulary_size"], len(set(tokenize(text))))


@unittest.skipUnless(HAVE_SPARK, "PySpark and JAVA_HOME are required")
class IngredientNormalizationTests(unittest.TestCase):
    def normalize(self, values):
        from pyspark.sql import functions as F
        from spark_pipeline.ingredients import apply_synonym, head_noun_suffixes, normalize_ingredient

        frame = local_frame([(v,) for v in values], "raw string").select(
            "raw",
            normalize_ingredient(F.col("raw")).alias("norm"),
        ).select("raw", "norm", apply_synonym(F.col("norm")).alias("synonym"), head_noun_suffixes(F.col("norm")).alias("suffixes"))
        return {row.raw: row for row in frame.collect()}

    def test_required_examples(self):
        result = self.normalize(["2 cloves garlic", "fresh tomatoes", "olive oil", "grated parmesan cheese", "chicken breasts"])
        self.assertEqual({k: v.norm for k, v in result.items()}, {
            "2 cloves garlic": "garlic",
            "fresh tomatoes": "tomato",
            "olive oil": "olive oil",
            "grated parmesan cheese": "parmesan cheese",
            "chicken breasts": "chicken breast",
        })

    def test_real_food_com_formats(self):
        cases = {
            "1 (8   ounce) can   crushed pineapple, drained well ": "pineapple",
            "2 garlic cloves, crushed": "garlic",
            "1   teaspoon    ground cloves": "ground clove",
            "1 cup fresh or frozen peas": "pea",
            "10 pieces , pink bubble gum (Dubble Bubble)": "pink bubble gum",
            "to taste butter": "butter",
            "1/2  cup    all-purpose flour": "all purpose flour",
            "2   cups    fresh blueberries": "blueberry",
            "1 cup cookies": "cookie",
            "for the glaze": None,
            "1 cup": None,
            "": None,
        }
        result = self.normalize(list(cases))
        self.assertEqual({k: v.norm for k, v in result.items()}, cases)

    def test_synonyms_and_head_noun_modifiers(self):
        result = self.normalize(["2 eggs", "1 cup heavy cream", "ground black pepper", "1 red onion", "peanut butter", "sweet potato"])
        self.assertEqual(result["2 eggs"].synonym, "egg as food")
        self.assertEqual(result["1 cup heavy cream"].synonym, "cream")
        self.assertEqual(result["ground black pepper"].suffixes, ["black pepper"])  # "black" is not a modifier
        self.assertEqual(result["1 red onion"].suffixes, ["onion"])
        self.assertEqual(result["peanut butter"].suffixes, [])  # "peanut" is a food, not a modifier
        self.assertEqual(result["sweet potato"].suffixes, [])


@unittest.skipUnless(HAVE_SPARK, "PySpark and JAVA_HOME are required")
class WikiExtractionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from spark_pipeline import wiki_extract, wiki_reader

        cls.extracted = wiki_extract.extract_attributes(wiki_reader.read_xml_pages(spark, FIXTURE, 0)).cache()
        cls.pages = {row.title: row for row in cls.extracted.drop("text").collect()}
        cls.articles = {row.title: row for row in wiki_extract.food_articles(cls.extracted).collect()}

    def test_reads_every_page_of_the_xml_sample(self):
        self.assertEqual(len(self.pages), 66)
        self.assertEqual(sum(1 for p in self.pages.values() if p.ns == 0), 62)
        self.assertEqual(self.pages["Talk:Garlic"].ns, 1)
        self.assertTrue(all(p.parse_error is None for p in self.pages.values()))

    def test_category_regex(self):
        self.assertEqual(self.pages["Garlic"].categories, ["Garlic", "Allium", "Root vegetables", "Medicinal plants", "Plants described in 1753"])
        self.assertEqual(self.pages["Category:Vegetables"].categories, ["Foods"])

    def test_redirect_regex_and_anchor(self):
        self.assertTrue(self.pages["Parmesan"].is_redirect)
        self.assertEqual(self.pages["Parmesan"].redirect_target, "Parmigiano Reggiano")
        self.assertEqual(self.pages["Lemon juice"].redirect_target, "Lemon")  # "#Culinary" dropped
        self.assertFalse(self.pages["Garlic"].is_redirect)

    def test_missing_attributes(self):
        kitchen = self.pages["Kitchen"]
        self.assertEqual(kitchen.categories, [])
        self.assertIsNone(kitchen.short_description)
        self.assertEqual(kitchen.infobox_types, [])
        self.assertFalse(kitchen.is_food)

    def test_food_classification(self):
        for title in ("Garlic", "Tomato", "Butter", "Parmigiano Reggiano", "Lemon", "Egg as food", "Sodium bicarbonate"):
            self.assertTrue(self.pages[title].is_food, title)
        # "Egg" (biology) counts as food through its category "Eggs"; the ingredient "egg" still
        # links to "Egg as food" through the explicit synonym, which is tried first.
        self.assertTrue(self.pages["Egg"].is_food)
        for title in ("Water", "Apple Inc.", "Pepper", "Stock", "Apple (disambiguation)", "Gordon Ramsay", "Parmesan", "Category:Vegetables"):
            self.assertFalse(self.pages[title].is_food, title)
        self.assertTrue(self.pages["Pepper"].is_disambiguation)

    def test_false_food_signals_seen_in_the_real_dump(self):
        from spark_pipeline import wiki_extract

        pages = [
            ("Berlin", "{{Infobox settlement}}\n[[Category:NUTS 2 statistical regions of Germany]]"),
            ("Aristaeus", "{{Infobox deity}}\n[[Category:Food deities]]"),
            ("Emerson, Lake & Palmer", "{{Infobox musical artist}}\n[[Category:Mushroom Records artists]]"),
            ("Inverness, Florida", "[[Category:Cities in Citrus County, Florida]]"),
            ("Bottle", "[[Category:Food storage containers]]\n[[Category:Food packaging]]"),
            ("Hazelnut", "[[Category:Edible nuts and seeds]]"),
            ("Bubble tea", "{{Infobox food}}\n[[Category:Food and drink introduced in the 1980s]]"),
            # Missed by the first full-dump run:
            ("Honey", "{{Nutritional value | kcal = 304}}\n[[Category:Honey]]\n[[Category:Beekeeping]]"),
            ("Worcestershire sauce", "{{Infobox food}}\n[[Category:Food brands of the United Kingdom]]\n[[Category:Fish sauces]]"),
            ("Tabasco sauce", "{{Infobox company}}\n[[Category:Hot sauces]]\n[[Category:Food and drink companies based in Louisiana]]"),
            ("Shortening", "{{Short description|Food ingredient}}\n[[Category:Cooking fats]]"),
            ("Lettuce", "[[Category:Crops originating from Egypt]]\n[[Category:Lactuca]]"),
            ("Kraft Heinz", "{{Infobox company}}\n[[Category:Food and drink companies of the United States]]"),
            ("Inn", "{{Short description|Establishment providing lodging, food, and drink}}"),
            ("Hyperglycemia", "{{Infobox medical condition}}\n[[Category:Toxic effect of noxious substances eaten as food]]"),
            ("Rolled oats", "{{Short description|Food made from oat groats}}\n[[Category:Porridges]]"),
        ]
        frame = local_frame(
            [(i, title, 0, None, text, None) for i, (title, text) in enumerate(pages)],
            "page_id long, title string, ns int, redirect_xml string, text string, parse_error string",
        )
        extracted = wiki_extract.extract_attributes(frame).cache()
        food = {r.title: r.is_food for r in extracted.collect()}
        self.assertEqual(food, {
            "Berlin": False, "Aristaeus": False, "Emerson, Lake & Palmer": False, "Inverness, Florida": False,
            "Bottle": False, "Hazelnut": True, "Bubble tea": True, "Honey": True, "Worcestershire sauce": True,
            "Tabasco sauce": True, "Shortening": True, "Lettuce": True, "Kraft Heinz": False,
            "Inn": False, "Hyperglycemia": False, "Rolled oats": True,
        })
        # The stored (compact) attributes are enough to recompute the classification.
        recomputed = {r.title: r.is_food for r in wiki_extract.classify(wiki_extract.compact(extracted).drop("is_food")).collect()}
        self.assertEqual(recomputed, food)
        candidates = {r.title for r in extracted.where("is_candidate").collect()}
        self.assertTrue({t for t, is_food in food.items() if is_food} <= candidates)

    def test_infobox_fields_with_nested_templates(self):
        alfredo = self.articles["Fettuccine Alfredo"]
        self.assertEqual(alfredo.infobox_type, "prepared food")
        self.assertEqual(alfredo.origin_country, "Italy")
        self.assertEqual(alfredo.origin_region, "Rome")  # <ref> with a nested template removed
        self.assertEqual(alfredo.course, "Primo")
        self.assertEqual(alfredo.alternate_names, ["Pasta Alfredo", "Fettuccine al burro"])
        self.assertEqual(alfredo.main_ingredients, ["Fettuccine", "butter", "Parmigiano Reggiano"])
        parmigiano = self.articles["Parmigiano Reggiano"]
        self.assertEqual((parmigiano.infobox_type, parmigiano.origin_country, parmigiano.alternate_names), ("cheese", "Italy", ["Parmesan"]))
        self.assertEqual(self.articles["Shakshouka"].origin_country, "Tunisia")  # HTML comment removed


class InfoboxParserTests(unittest.TestCase):
    @unittest.skipUnless(HAVE_SPARK, "PySpark is required to import the module")
    def test_parse_infobox_pure_python(self):
        from spark_pipeline.wiki_extract import parse_infobox, template_end

        text = "Intro {{Infobox food | name = X | country = {{flag|Peru}} [[Peru]] | type = [[Soup|soup]]}} after {{other}}"
        start = text.index("{{Infobox")
        self.assertEqual(text[template_end(text, start):], " after {{other}}")
        self.assertEqual(parse_infobox(text), {"infobox": "food", "name": "X", "country": "Peru", "type": "soup"})
        self.assertIsNone(parse_infobox("no infobox here"))
        self.assertIsNone(parse_infobox(None))


@unittest.skipUnless(HAVE_SPARK, "PySpark and JAVA_HOME are required")
class MultistreamTests(unittest.TestCase):
    def test_multistream_dump_matches_xml_reader(self):
        from spark_pipeline import wiki_reader

        with tempfile.TemporaryDirectory() as directory:
            dump = Path(directory) / "sample-pages-articles-multistream.xml.bz2"
            index = Path(directory) / "sample-pages-articles-multistream-index.txt.bz2"
            pages = wiki_reader.write_multistream(FIXTURE, dump, index, pages_per_stream=10)
            self.assertEqual(pages, 66)
            with bz2.open(index, "rt", encoding="utf-8") as handle:
                first = handle.readline().strip().split(":", 2)
            self.assertEqual(first[2], "Garlic")
            self.assertEqual(len(wiki_reader.stream_offsets(index)), 7)

            frame, streams = wiki_reader.read_multistream_pages(spark, dump, index, streams_per_task=2)
            self.assertEqual(streams, 7)
            self.assertEqual(frame.rdd.getNumPartitions(), 4)
            from_xml = {r.title for r in wiki_reader.read_xml_pages(spark, FIXTURE, 0).collect()}
            self.assertEqual({r.title for r in frame.collect()}, from_xml)

            partial, streams = wiki_reader.read_multistream_pages(spark, dump, index, streams_per_task=1, max_streams=2)
            self.assertEqual((streams, partial.count()), (2, 20))

    def test_byte_scan_finds_the_same_streams_as_the_index(self):
        from spark_pipeline import wiki_reader

        with tempfile.TemporaryDirectory() as directory:
            dump = Path(directory) / "sample-pages-articles-multistream.xml.bz2"
            index = Path(directory) / "sample-pages-articles-multistream-index.txt.bz2"
            wiki_reader.write_multistream(FIXTURE, dump, index, pages_per_stream=10)
            scanned = wiki_reader.scan_stream_offsets(spark, dump, chunk_bytes=1000)  # many small ranges
            indexed = wiki_reader.stream_offsets(index)
            # The scan also finds the header (siteinfo) and footer streams, which hold no pages.
            self.assertEqual(scanned[0], 0)
            self.assertEqual(scanned[1:-1], indexed)
            offsets = Path(directory) / "offsets.txt"
            wiki_reader.write_offsets(scanned, offsets)
            frame, streams = wiki_reader.read_multistream_pages(spark, dump, offsets, streams_per_task=3)
            self.assertEqual((streams, frame.count()), (9, 66))

    def test_parse_page_reports_malformed_xml(self):
        from spark_pipeline.wiki_reader import parse_page

        self.assertEqual(parse_page("<page><title>A &amp; B</title><ns>0</ns><id>5</id><revision><text>x</text></revision></page>")[:3], (5, "A & B", 0))
        broken = parse_page("<page><title>A</title>")
        self.assertIsNone(broken[0])
        self.assertIn("ParseError", broken[5])


@unittest.skipUnless(HAVE_SPARK, "PySpark and JAVA_HOME are required")
class JoinTests(unittest.TestCase):
    def run_join(self, ingredient_rows, articles, redirect_rows=()):
        from pyspark.sql import functions as F
        from spark_pipeline import join
        from spark_pipeline.ingredients import normalize_ingredient

        ingredients = local_frame(ingredient_rows, "recipe_id string, ingredient_original string").select(
            "recipe_id", F.concat(F.lit("Recipe "), "recipe_id").alias("recipe_title"), F.lit(1).alias("ingredient_position"),
            "ingredient_original", normalize_ingredient(F.col("ingredient_original")).alias("ingredient_normalized"),
        ).localCheckpoint()  # like the pipeline, which reads normalized ingredients from Parquet
        articles = local_frame(
            [(pid, title, [f"{title} foods"], None, None, [], None, None, None) for pid, title in articles],
            "page_id long, title string, categories array<string>, short_description string, infobox_type string, "
            "alternate_names array<string>, origin_country string, origin_region string, food_type string")
        redirects = local_frame(list(redirect_rows), "redirect_page_id long, redirect_title string, target_title string")
        lookup, ambiguous = join.build_lookup(articles, redirects)
        mapping = join.match_ingredients(ingredients, lookup)
        joined = join.join_recipes(ingredients, mapping, articles)
        return joined, {r.ingredient_original: r for r in joined.collect()}, ambiguous

    def test_exact_redirect_synonym_head_noun_and_unmatched(self):
        joined, rows, _ = self.run_join(
            [("1", "2 cloves garlic"), ("1", "grated parmesan cheese"), ("1", "1 cup cilantro"), ("2", "2 eggs"),
             ("2", "1 tsp ground cinnamon"), ("2", "1 cup water"), ("3", "peanut butter"), ("3", "1 lb ground chicken"),
             ("3", "1 green pepper")],
            [(10, "Garlic"), (20, "Parmigiano Reggiano"), (30, "Coriander"), (40, "Egg as food"), (50, "Cinnamon"), (60, "Butter"),
             (90, "Chicken"), (91, "Chicken as food"), (92, "Black pepper")],
            [(100, "Cilantro", "Coriander")],
        )
        self.assertEqual((rows["2 cloves garlic"].match_type, rows["2 cloves garlic"].wiki_title), ("exact", "Garlic"))
        self.assertEqual((rows["1 cup cilantro"].match_type, rows["1 cup cilantro"].wiki_page_id), ("synonym", 30))
        self.assertEqual(rows["grated parmesan cheese"].wiki_title, "Parmigiano Reggiano")
        self.assertEqual(rows["2 eggs"].wiki_title, "Egg as food")
        self.assertEqual((rows["1 tsp ground cinnamon"].match_type, rows["1 tsp ground cinnamon"].wiki_title), ("head_noun", "Cinnamon"))
        self.assertEqual(rows["1 lb ground chicken"].wiki_title, "Chicken as food")  # equivalence synonym on the head noun
        self.assertIsNone(rows["1 green pepper"].wiki_page_id)  # narrowing synonym "pepper" is not applied
        for unmatched in ("1 cup water", "peanut butter"):
            self.assertIsNone(rows[unmatched].wiki_page_id)
            self.assertIsNone(rows[unmatched].match_type)
        self.assertEqual(joined.count(), 9)  # unmatched links are kept

    def test_head_noun_does_not_use_qualifier_stripped_keys(self):
        # Seen in the full dump: the redirect "Pepper (spice)" normalizes to the key "pepper".
        _, rows, _ = self.run_join(
            [("1", "1 red pepper"), ("1", "1 tsp black pepper"), ("2", "1 green pepper"), ("2", "fresh mint")],
            [(1, "Black pepper"), (2, "Bell pepper"), (3, "Mentha"), (4, "Mint (candy)")],
            [(10, "Pepper (spice)", "Black pepper")],
        )
        self.assertIsNone(rows["1 red pepper"].wiki_page_id)
        self.assertEqual(rows["1 tsp black pepper"].wiki_title, "Black pepper")
        self.assertEqual((rows["1 green pepper"].match_type, rows["1 green pepper"].wiki_title), ("synonym", "Bell pepper"))
        self.assertEqual(rows["fresh mint"].wiki_title, "Mentha")

    def test_join_through_redirect(self):
        _, rows, _ = self.run_join([("1", "1 tsp vanillin")], [(70, "Vanilla extract")], [(101, "Vanillin", "Vanilla extract")])
        self.assertEqual((rows["1 tsp vanillin"].match_type, rows["1 tsp vanillin"].wiki_page_id), ("redirect", 70))

    def test_ambiguous_keys_are_dropped(self):
        _, rows, ambiguous = self.run_join([("1", "1 cup stock")], [(80, "Stock (food)"), (81, "Stock (soup)")])
        self.assertIsNone(rows["1 cup stock"].wiki_page_id)
        self.assertEqual([r.key for r in ambiguous.collect()], ["stock"])

    def test_unique_wiki_pages_are_counted_by_page_id(self):
        from spark_pipeline.join import join_statistics

        joined, _, _ = self.run_join(
            [(str(i), "1 tsp salt") for i in range(5)] + [("1", "1 cup sugar"), ("1", "1 cup water")],
            [(1, "Salt"), (2, "Sugar")],
        )
        stats = join_statistics(joined)
        self.assertEqual(stats["recipe_ingredient_links"], 7)
        self.assertEqual(stats["matched_links"], 6)
        self.assertEqual(stats["unique_ingredients"], 3)
        self.assertEqual(stats["matched_unique_ingredients"], 2)
        self.assertEqual(stats["unique_wiki_pages_joined"], 2)
        self.assertEqual(stats["recipes_with_match"], 5)
        self.assertEqual(stats["by_match_type"]["exact"], {"links": 6, "unique_ingredients": 2, "unique_wiki_pages": 2})


class CliTests(unittest.TestCase):
    @unittest.skipUnless(HAVE_SPARK, "PySpark is required to import the CLI")
    def test_missing_dump_fails_with_clear_message(self):
        from spark_pipeline.cli import main

        with self.assertRaises(SystemExit) as raised:
            main(["wiki", "--wiki-input", "data/wiki/does-not-exist.xml.bz2"])
        self.assertIn("Wikipedia dump not found", str(raised.exception.code))


ARTICLE_DDL = (
    "page_id long, title string, categories array<string>, infobox_types array<string>, short_description string, "
    "infobox_type string, alternate_names array<string>, origin_country string, origin_region string, food_type string, "
    "course string, main_ingredients array<string>"
)


def article(page_id, title, short_description=None, infobox_type=None, categories=(), country=None, alternate=()):
    return (page_id, title, list(categories), [infobox_type] if infobox_type else [], short_description, infobox_type,
            list(alternate), country, None, None, None, [])


class HistorySummaryTests(unittest.TestCase):
    @unittest.skipUnless(HAVE_SPARK, "PySpark is required to import the module")
    def test_history_summary_cleans_wikitext(self):
        from spark_pipeline.dishes import history_summary

        section = (
            "[[File:Lasagne.jpg|thumb|A [[lasagna]] dish]]\n{{Main|History of pasta}}\n"
            "'''Lasagna''' originated in [[Italy]] during the [[Middle Ages]].<ref>{{cite book|title=X}}</ref> "
            "The first recorded recipe appears in the 14th century {{lang|it|Liber de Coquina}}. A third sentence follows.\n\n"
            "Second paragraph is ignored."
        )
        summary = history_summary(section, max_chars=140)
        self.assertTrue(summary.startswith("Lasagna originated in Italy during the Middle Ages."))
        self.assertIn("Liber de Coquina", summary)
        self.assertNotIn("Second paragraph", summary)
        self.assertNotIn("[[", summary)
        self.assertLessEqual(len(summary), 140)
        self.assertIsNone(history_summary("{{Expand section}}"))
        self.assertIsNone(history_summary(None))


@unittest.skipUnless(HAVE_SPARK, "PySpark and JAVA_HOME are required")
class DishJoinTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from spark_pipeline import dishes

        articles = local_frame([
            article(1, "Lasagna", "Italian pasta dish", "prepared food", ["Italian cuisine", "Christmas food"], "Italy"),
            article(2, "Potato pancake", "Shallow-fried pancakes", "food", ["German cuisine"], alternate=["Kartoffelpuffer"]),
            article(3, "Cake", "Sweet baked dessert", "food", ["Cakes"]),
            article(4, "Pigs in a blanket", "Sausages wrapped in dough", None, ["Sausage dishes"]),
            article(5, "Chicken and dumplings", "American soup dish", "food", ["Soups"]),
            article(6, "Fried rice", "Dish of cooked rice", "food", ["Rice dishes"]),
            article(7, "Rice", "Cereal grain", None, ["Staple foods"]),  # not a dish article
            article(8, "Teem", "Brand of soft drink", None, ["Soft drinks"]),
            article(9, "List of pasta dishes", None, None, ["Pasta dishes"]),
            article(10, "Italian cuisine", "Culinary traditions of Italy", None, ["Italian cuisine"]),
            article(11, "Stew (Japanese)", "Japanese stew dish", "food", ["Japanese cuisine"]),
            article(12, "Stew (Irish)", "Irish stew dish", "food", ["Irish cuisine"]),
            article(13, "Paste (pasty)", "Mexican turnover", "prepared food", ["Mexican cuisine"]),
            article(14, "Beef stew", "Stew made with beef", "prepared food", ["Stews"]),
            article(15, "Chicken as food", "Meat of the chicken", "food", ["Poultry products"]),  # infobox food alone
            article(16, "Potato", "Starchy tuber", None, ["Irish cuisine", "Root vegetables"]),  # cuisine alone
            article(17, "Pizza", "Italian flatbread dish", "prepared food", ["Pizza"]),
            article(18, "French fries", "Deep-fried potato dish", "prepared food", ["Potato dishes"], alternate=["Fry"]),
            article(19, "Salmon as food", "Fish dish", None, ["Fish dishes"]),
            article(20, "Pork", "Meat from a pig", None, ["Pork dishes"]),  # also an ingredient target
            article(21, "Cheesecake", "Cheese-based dessert", "food", ["Cheese dishes"]),  # ingredient target, but a dish
            article(22, "Shepherds pie", "Meat pie with mashed potato", "prepared food", ["British pies"]),
            article(23, "Bread machine", "Home appliance for baking bread", None, ["Breads"]),
        ], ARTICLE_DDL)
        pages = local_frame([
            (1, True, "Intro.\n== History ==\nLasagna originated in [[Italy]] during the Middle Ages, according to food historians.\n== Recipe ==\nx"),
            (2, True, "No history section here."),
        ], "page_id long, is_food boolean, text string")
        redirects = local_frame([(100, "Lasagne", "Lasagna"), (101, "Pizza sauce", "Pizza")], "redirect_page_id long, redirect_title string, target_title string")
        recipes = local_frame([
            ("r1", "Grandma's Best Homemade Lasagna", "Pasta"),
            ("r2", "Lasagna Roll Ups", "Pasta"),
            ("r3", "Kartoffelpfannkuchen (Potato Pancakes)", "Breakfast"),
            ("r4", "Chocolate Potluck Cake", "Dessert"),
            ("r5", "Chicken Fried Rice", "Rice"),
            ("r6", "Pigs in a Blanket", "Snacks"),
            ("r7", "Chicken & Dumplings", "Soup"),
            ("r8", "Easy Vegetable Lasagne With Spinach", "Pasta"),
            ("r9", "Teem Punch", "Beverages"),
            ("r10", "Hearty Stew", "Stew"),
            ("r11", "Steamed Rice", "Rice"),
            ("r12", "Lamb Chops With Peppercorn & Garlic Paste", "Lamb"),
            ("r13", "Beef Stew Recipe", "Stew"),
            ("r14", "Yakitori Chicken", "Chicken"),
            ("r15", "Grilled Potatoes", "Potato"),
            ("r16", "Easy Pizza Sauce", "Sauces"),
            ("r17", "Shrimp Stir-Fry", "Asian"),
            ("r18", "Homemade Pizza", "Pizza"),
            ("r19", "Grilled Salmon", "Fish"),
            ("r20", "Oven-Smoked Kalua Pork", "Pork"),
            ("r21", "No-Bake Cheesecake", "Dessert"),
            ("r22", "Turkey Shepherd's Pie", "Turkey"),
            ("r23", "Cherry Almond Bread (bread Machine)", "Breads"),
        ], "recipe_id string, recipe_title string, category string")
        ingredient_pages = local_frame([(20,), (21,)], "wiki_page_id long")
        cls.dishes = dishes.dish_articles(articles, pages, 2, ingredient_pages).localCheckpoint()
        lookup, cls.ambiguous = dishes.dish_lookup(cls.dishes, redirects)
        cls.joined = dishes.join_dishes(recipes, dishes.match_recipes(recipes, lookup, cls.dishes), cls.dishes).localCheckpoint()
        cls.rows = {r.recipe_id: r for r in cls.joined.collect()}

    def test_dish_articles_exclude_ingredients_brands_lists_and_cuisines(self):
        titles = {r.title for r in self.dishes.collect()}
        self.assertTrue({"Lasagna", "Potato pancake", "Cake", "Pigs in a blanket", "Fried rice"} <= titles)
        self.assertFalse({"Rice", "Teem", "List of pasta dishes", "Italian cuisine", "Chicken as food", "Potato"} & titles)

    def test_dish_attributes(self):
        lasagna = self.rows["r1"]
        self.assertEqual((lasagna.wiki_title, lasagna.wiki_origin_country), ("Lasagna", "Italy"))
        self.assertEqual(lasagna.wiki_cuisines, ["Italian"])
        self.assertEqual(lasagna.wiki_cultural_categories, ["Christmas food"])
        self.assertTrue(lasagna.wiki_history_summary.startswith("Lasagna originated in Italy"))
        self.assertIsNone(self.rows["r3"].wiki_history_summary)

    def test_title_normalization_and_head_matching(self):
        self.assertEqual(self.rows["r1"].matched_phrase, "lasagna")  # possessive and filler words removed
        self.assertIsNone(self.rows["r2"].wiki_page_id)  # "lasagna" is not the head of "Lasagna Roll Ups"
        self.assertEqual((self.rows["r3"].wiki_title, self.rows["r3"].match_source), ("Potato pancake", "parenthetical"))
        self.assertEqual((self.rows["r5"].wiki_title, self.rows["r5"].matched_phrase), ("Fried rice", "fried rice"))  # longest wins
        self.assertEqual(self.rows["r6"].wiki_title, "Pigs in a blanket")  # "a" inside the name is kept
        self.assertEqual(self.rows["r7"].wiki_title, "Chicken and dumplings")
        self.assertEqual((self.rows["r8"].wiki_title, self.rows["r8"].match_type, self.rows["r8"].match_source), ("Lasagna", "redirect", "title_head"))

    def test_generic_ambiguous_and_unmatched(self):
        self.assertEqual((self.rows["r4"].wiki_title, self.rows["r4"].match_level), ("Cake", "generic"))
        self.assertEqual(self.rows["r1"].match_level, "specific")
        self.assertIsNone(self.rows["r9"].wiki_page_id)  # brand article excluded
        self.assertIsNone(self.rows["r10"].wiki_page_id)  # "stew" leads to two pages -> dropped
        self.assertIn("stew", {r.key for r in self.ambiguous.collect()})
        self.assertIsNone(self.rows["r11"].wiki_page_id)  # Rice is an ingredient article, not a dish
        self.assertIsNone(self.rows["r12"].wiki_page_id)  # "paste" lies entirely after "with"
        self.assertEqual(self.rows["r13"].wiki_title, "Beef stew")  # trailing "Recipe" removed
        self.assertIsNone(self.rows["r14"].wiki_page_id)
        self.assertIsNone(self.rows["r15"].wiki_page_id)
        self.assertIsNone(self.rows["r16"].wiki_page_id)  # redirect "Pizza sauce" -> Pizza changes the dish type
        self.assertIsNone(self.rows["r17"].wiki_page_id)  # one word via an alternate name is ambiguous
        self.assertEqual(self.rows["r18"].wiki_title, "Pizza")
        self.assertIsNone(self.rows["r19"].wiki_page_id)  # "X as food" articles are about ingredients
        self.assertIsNone(self.rows["r20"].wiki_page_id)  # Pork: ingredient target without dish evidence
        self.assertEqual(self.rows["r21"].wiki_title, "Cheesecake")
        self.assertEqual(self.rows["r22"].wiki_title, "Shepherds pie")  # possessive inside the name kept
        self.assertIsNone(self.rows["r23"].wiki_page_id)  # an appliance is not a dish

    def test_statistics_count_unique_pages(self):
        from spark_pipeline.dishes import dish_statistics

        stats = dish_statistics(self.joined)
        self.assertEqual(stats["recipes_processed"], 23)
        self.assertEqual(stats["recipes_matched"], 11)
        self.assertEqual(stats["unique_wiki_pages_joined"], 10)  # Lasagna is used twice
        self.assertEqual(stats["recipes_matched_specific_dish"], 10)

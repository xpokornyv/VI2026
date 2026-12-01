import unittest

from crawler.regex_extractor import extract_recipe_record, extract_regex_fields, regex_examples


class RegexExtractorTests(unittest.TestCase):
    def test_scalar_json_ld_fields(self):
        html = '<script type="application/ld+json">{"name":"X","prepTime":"PT5M","recipeYield":"2 servings"}</script>'
        fields = extract_regex_fields(html)
        self.assertEqual(fields["name"], "X")
        self.assertEqual(fields["prepTime"], "PT5M")
        self.assertEqual(len(regex_examples(html)), 3)

    def test_malformed_or_missing_content_is_safe(self):
        self.assertEqual(extract_regex_fields("<html>"), {})

    def test_repeated_nested_fields_and_escaped_unicode(self):
        html = r'''<script type="application/ld+json">
        {"@type":"Recipe","name":"Caf\u00e9 \u0026 Cake","recipeCategory":"Dessert",
        "recipeIngredient":["1 egg","2 cups flour"],
        "recipeInstructions":[{"@type":"HowToStep","text":"Mix \u0026 bake."}],
        "nutrition":{"calories":"100","proteinContent":"4","fatContent":"2",
        "carbohydrateContent":"15","sugarContent":"5","fiberContent":"1"},
        "aggregateRating":{"ratingValue":"4.5","reviewCount":"12"}}
        </script>'''
        record = extract_recipe_record(html, "https://www.food.com/recipe/cafe-cake-42")
        self.assertEqual(record["name"], "Café & Cake")
        self.assertEqual(record["ingredients"], ["1 egg", "2 cups flour"])
        self.assertEqual(record["instructions"], ["Mix & bake."])
        self.assertEqual(record["calories"], "100")
        self.assertEqual(record["fiber"], "1")
        self.assertEqual(record["rating"], "4.5")
        self.assertEqual(record["review_count"], "12")

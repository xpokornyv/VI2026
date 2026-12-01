"""Small hand-made Food.com rows + Spark JOIN rows for the PyLucene tests.

Rows use the real column names of data/recipes-live.tsv, joined_ingredients.parquet and
joined_dishes.parquet.
"""

import json


def tsv_row(recipe_id, name, ingredients, **extra):
    row = {
        "recipe_id": str(recipe_id),
        "source_url": f"https://www.food.com/recipe/test-{recipe_id}",
        "name": name,
        "author": "tester",
        "description": extra.pop("description", ""),
        "category": extra.pop("category", ""),
        "keywords": extra.pop("keywords", ""),
        "ingredients": json.dumps(ingredients),
        "instructions": json.dumps(extra.pop("instructions", ["Mix.", "Cook."])),
        "prep_time_minutes": "", "cook_time_minutes": "", "total_time_minutes": "", "servings": "",
        "calories": "", "protein": "", "fat": "", "carbohydrates": "", "sugar": "", "fiber": "",
        "rating": "", "review_count": "", "date_published": "2010-05-01T10:00Z",
    }
    row.update({k: str(v) for k, v in extra.items()})
    return row


RECIPE_ROWS = [
    tsv_row(1, "Chicken Fried Rice", ["2 cups cooked rice", "1 chicken breast, diced", "2 eggs"],
            category="Chicken", description="Quick weeknight fried rice.", keywords="Chicken,Asian,< 30 Mins",
            prep_time_minutes=10, cook_time_minutes=15, total_time_minutes=25, servings="4 serving(s)",
            calories=350.5, protein=32, fat=10, carbohydrates=40, sugar=2, fiber=1.5, rating=4.5, review_count=12),
    tsv_row(2, "Classic Beef Stew", ["2 lbs beef chuck", "4 carrots", "3 potatoes"],
            category="Stew", description="Hearty beef stew.", prep_time_minutes=20, cook_time_minutes=120,
            total_time_minutes=140, servings="6-8 serving(s)", calories=520, protein=45, fat=22,
            carbohydrates=30, sugar=6, fiber=5, rating=5, review_count=40),
    tsv_row(3, "Chocolate Cake", ["2 cups flour", "1 cup cocoa", "2 cups sugar"],
            category="Dessert", description="Rich chocolate cake for birthdays.", prep_time_minutes=30,
            cook_time_minutes=35, total_time_minutes=65, servings="12 serving(s)", calories=480,
            protein=6, fat=20, carbohydrates=70, sugar=50, fiber=3),  # rating/review_count missing
    tsv_row(4, "Grandma's Lasagna", ["1 lb lasagna noodles", "2 cups ricotta cheese", "1 lb ground beef"],
            category="Pasta", description="Layered Italian pasta.", prep_time_minutes=40,
            cook_time_minutes=60, total_time_minutes=100, servings="8 serving(s)", calories=610,
            protein=38, fat=30, carbohydrates=50, sugar=8, fiber=4, rating=4, review_count=7),
    tsv_row(5, "Chicken Tacos", ["1 lb chicken thighs", "8 corn tortillas", "1 cup salsa"],
            category="Mexican", description="Street style tacos.", prep_time_minutes=15,
            cook_time_minutes=20, total_time_minutes=35, servings="4 serving(s)", calories=420,
            protein=35, fat=12, carbohydrates=38, sugar=4, fiber=6, rating=4.8, review_count=3),
    # Invalid numerics -> missing, not 0; zero protein is a real value and must stay 0.
    tsv_row(6, "Plain Rice", ["1 cup rice", "2 cups water"], category="Rice",
            prep_time_minutes="abc", calories="-5", protein=0, rating="7", total_time_minutes=20,
            servings="about 2 serving(s)"),
    # Duplicate recipe_id: must not create a second document.
    tsv_row(1, "Chicken Fried Rice (duplicate row)", ["rice"], category="Chicken"),
    # Invalid row (no name): skipped.
    tsv_row(7, "", ["water"]),
]

INGREDIENT_JOIN_ROWS = [
    # recipe 1: rice + chicken linked, eggs linked -> 3 pages; two lines -> same page (dedup)
    {"recipe_id": "1", "ingredient_position": 1, "ingredient_original": "2 cups cooked rice", "ingredient_normalized": "cooked rice",
     "match_type": "head_noun", "wiki_page_id": 100, "wiki_title": "Rice", "wiki_categories": ["Staple foods", "Rice"],
     "wiki_short_description": "Cereal grain", "wiki_infobox_type": None, "wiki_alternate_names": [], "wiki_origin_country": None,
     "wiki_origin_region": None, "wiki_food_type": None},
    {"recipe_id": "1", "ingredient_position": 2, "ingredient_original": "1 chicken breast, diced", "ingredient_normalized": "chicken breast",
     "match_type": "redirect", "wiki_page_id": 200, "wiki_title": "Chicken as food", "wiki_categories": ["Chicken dishes", "Poultry"],
     "wiki_short_description": "Chicken meat", "wiki_infobox_type": None, "wiki_alternate_names": [], "wiki_origin_country": None,
     "wiki_origin_region": None, "wiki_food_type": None},
    {"recipe_id": "1", "ingredient_position": 3, "ingredient_original": "2 eggs", "ingredient_normalized": "egg",
     "match_type": "synonym", "wiki_page_id": 300, "wiki_title": "Eggs as food", "wiki_categories": ["Eggs (food)"],
     "wiki_short_description": "Eggs laid by birds", "wiki_infobox_type": None, "wiki_alternate_names": [], "wiki_origin_country": None,
     "wiki_origin_region": None, "wiki_food_type": None},
    # recipe 2: carrot (root vegetable) linked, beef chuck unlinked
    {"recipe_id": "2", "ingredient_position": 1, "ingredient_original": "2 lbs beef chuck", "ingredient_normalized": "beef chuck",
     "match_type": None, "wiki_page_id": None, "wiki_title": None, "wiki_categories": None, "wiki_short_description": None,
     "wiki_infobox_type": None, "wiki_alternate_names": None, "wiki_origin_country": None, "wiki_origin_region": None, "wiki_food_type": None},
    {"recipe_id": "2", "ingredient_position": 2, "ingredient_original": "4 carrots", "ingredient_normalized": "carrot",
     "match_type": "exact", "wiki_page_id": 400, "wiki_title": "Carrot", "wiki_categories": ["Root vegetables"],
     "wiki_short_description": "Root vegetable", "wiki_infobox_type": None, "wiki_alternate_names": [], "wiki_origin_country": None,
     "wiki_origin_region": None, "wiki_food_type": None},
    {"recipe_id": "2", "ingredient_position": 3, "ingredient_original": "3 potatoes", "ingredient_normalized": "potato",
     "match_type": "exact", "wiki_page_id": 500, "wiki_title": "Potato", "wiki_categories": ["Root vegetables", "Andean cuisine"],
     "wiki_short_description": "Starchy tuber", "wiki_infobox_type": None, "wiki_alternate_names": [], "wiki_origin_country": "Peru",
     "wiki_origin_region": "Andes", "wiki_food_type": None},
    # recipe 4: ricotta (Italian cheese)
    {"recipe_id": "4", "ingredient_position": 2, "ingredient_original": "2 cups ricotta cheese", "ingredient_normalized": "ricotta cheese",
     "match_type": "redirect", "wiki_page_id": 600, "wiki_title": "Ricotta", "wiki_categories": ["Italian cheeses"],
     "wiki_short_description": "Italian whey cheese", "wiki_infobox_type": "cheese", "wiki_alternate_names": [], "wiki_origin_country": "Italy",
     "wiki_origin_region": None, "wiki_food_type": None},
    # recipe 5: chicken (same page as recipe 1)
    {"recipe_id": "5", "ingredient_position": 1, "ingredient_original": "1 lb chicken thighs", "ingredient_normalized": "chicken thigh",
     "match_type": "redirect", "wiki_page_id": 200, "wiki_title": "Chicken as food", "wiki_categories": ["Chicken dishes", "Poultry"],
     "wiki_short_description": "Chicken meat", "wiki_infobox_type": None, "wiki_alternate_names": [], "wiki_origin_country": None,
     "wiki_origin_region": None, "wiki_food_type": None},
]


def dish_row(recipe_id, page_id=None, **extra):
    row = {"recipe_id": str(recipe_id), "matched_phrase": None, "match_source": None, "match_type": None, "match_level": None,
           "wiki_page_id": page_id, "wiki_title": None, "wiki_short_description": None, "wiki_infobox_type": None,
           "wiki_origin_country": None, "wiki_origin_region": None, "wiki_food_type": None, "wiki_course": None,
           "wiki_cuisines": [], "wiki_alternate_names": [], "wiki_cultural_categories": [], "wiki_history_summary": None,
           "wiki_categories": []}
    row.update(extra)
    return row


DISH_JOIN_ROWS = [
    dish_row(1, 1000, matched_phrase="chicken fried rice", match_source="title", match_type="redirect", match_level="specific",
             wiki_title="Fried rice", wiki_short_description="Dish of stir-fried rice", wiki_origin_country="China",
             wiki_cuisines=["Chinese"], wiki_history_summary="Fried rice was first developed during the Sui dynasty in China.",
             wiki_categories=["Fried rice", "Chinese rice dishes"]),
    dish_row(2, 2000, matched_phrase="beef stew", match_source="title", match_type="exact", match_level="specific",
             wiki_title="Beef stew", wiki_short_description="Stew made from beef", wiki_cuisines=["Irish"],
             wiki_categories=["Beef dishes", "Stews"]),
    dish_row(3, 3000, matched_phrase="cake", match_source="title", match_type="exact", match_level="generic",
             wiki_title="Cake", wiki_short_description="Flour-based baked sweet", wiki_cuisines=["World", "European"],
             wiki_history_summary="The oldest cakes were essentially breads with sweet ingredients added during the Middle Ages.",
             wiki_categories=["Cakes"]),
    dish_row(4, 4000, matched_phrase="lasagna", match_source="title", match_type="exact", match_level="specific",
             wiki_title="Lasagna", wiki_short_description="Italian pasta dish", wiki_origin_country="Italy",
             wiki_origin_region="Naples", wiki_course="Main", wiki_cuisines=["Italian"], wiki_alternate_names=["Lasagne"],
             wiki_cultural_categories=["Christmas food"], wiki_categories=["Italian cuisine", "Pasta dishes"]),
    dish_row(5, 5000, matched_phrase="tacos", match_source="title", match_type="exact", match_level="specific",
             wiki_title="Taco", wiki_short_description="Traditional Mexican dish", wiki_origin_country="Mexico",
             wiki_cuisines=["Mexican"], wiki_categories=["Mexican cuisine", "Street food"]),
    dish_row(6),  # unlinked (LEFT JOIN row)
]

MAIN_INGREDIENTS = {4000: ["Pasta", "cheese", "ragù"], 5000: ["Tortilla", "filling"]}
ABSTRACTS = {4000: "Lasagna is a type of pasta, made of very wide, flat sheets.", 400: "The carrot is a root vegetable."}

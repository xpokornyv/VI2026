"""Lucene field definitions and the mapping from the real project data to Lucene fields.

Field kinds and the Lucene types used for them (see ``engine.build_document``):

* ``id``      - StringField (indexed as one exact token, stored). Used as the unique key for
                ``IndexWriter.updateDocument``, so a recipe can never be indexed twice.
* ``text``    - TextField (analyzed, stored). Full-text search, phrases, fuzzy queries.
* ``keyword`` - StringField with a lower-cased value (not tokenized, stored). Exact filters.
* ``int``     - IntPoint (exact/range queries) + NumericDocValuesField (sorting)
                + StoredField (value shown in results).
* ``double``  - DoublePoint + DoubleDocValuesField + StoredField, same roles as ``int``.
* ``stored``  - StoredField only (displayed, not searchable).

A missing or invalid numeric value is *not* replaced by 0: the numeric fields are simply not
added to the document, and the field name is recorded in ``missing_numeric`` instead.
"""

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

FOODCOM = "foodcom"
INGREDIENT_JOIN = "ingredient_join"
DISH_JOIN = "dish_join"
DERIVED = "derived"


@dataclass(frozen=True)
class FieldSpec:
    name: str
    kind: str  # id | text | keyword | int | double | stored
    source: str
    origin: str  # column(s) of the real input data
    description: str
    multi: bool = False
    boost: Optional[float] = None  # set => part of the default (unqualified) Food.com search
    store: bool = True  # False only for derived copies whose values are already stored elsewhere


# Food.com recipe columns. Input column names are those written by crawler/storage.py
# (data/recipes-live.tsv) and by the Spark pipeline (data/spark/recipes.parquet).
FOODCOM_FIELDS: List[FieldSpec] = [
    FieldSpec("recipe_id", "id", FOODCOM, "recipe_id", "Food.com recipe ID (unique document key)"),
    FieldSpec("source_url", "stored", FOODCOM, "source_url", "Recipe URL"),
    FieldSpec("name", "text", FOODCOM, "TSV name / Parquet recipe_title", "Recipe title", boost=2.0),
    FieldSpec("author", "text", FOODCOM, "author", "Recipe author"),
    FieldSpec("description", "text", FOODCOM, "description", "Recipe description", boost=1.0),
    FieldSpec("category", "text", FOODCOM, "category", "Food.com category (analyzed)", boost=1.0),
    FieldSpec("category_exact", "keyword", FOODCOM, "category", "Food.com category, exact lower-cased value"),
    FieldSpec("keywords", "text", FOODCOM, "keywords (comma separated)", "Food.com keywords/tags", multi=True),
    FieldSpec("keyword_exact", "keyword", FOODCOM, "keywords", "One exact lower-cased value per keyword", multi=True),
    FieldSpec("ingredients", "text", FOODCOM, "ingredients (JSON array)", "Ingredient lines", multi=True, boost=1.5),
    FieldSpec("instructions", "text", FOODCOM, "instructions (JSON array)", "Instruction steps", multi=True, boost=1.0),
    FieldSpec("date_published", "keyword", FOODCOM, "date_published", "Publication date YYYY-MM-DD"),
    FieldSpec("servings_text", "stored", FOODCOM, "TSV servings / Parquet servings", "Original servings text, e.g. '4-6 serving(s)'"),
]

# name -> (kind, input column, description)
NUMERIC_FIELDS: Dict[str, Tuple[str, str, str]] = {
    "prep_time_minutes": ("int", "prep_time_minutes", "Preparation time [min]"),
    "cook_time_minutes": ("int", "cook_time_minutes", "Cooking time [min]"),
    "total_time_minutes": ("int", "total_time_minutes", "Total time [min]"),
    "servings": ("int", "TSV servings (first number) / Parquet servings_count", "Number of servings (first number of the servings text)"),
    "calories": ("double", "calories", "Calories per serving [kcal]"),
    "protein": ("double", "protein", "Protein [g]"),
    "fat": ("double", "fat", "Fat [g]"),
    "carbohydrates": ("double", "carbohydrates", "Carbohydrates [g]"),
    "sugar": ("double", "sugar", "Sugar [g]"),
    "fiber": ("double", "fiber", "Fiber [g]"),
    "rating": ("double", "rating", "Average rating 0-5"),
    "review_count": ("int", "review_count", "Number of reviews"),
}
NUMERIC_FIELDS_SPECS: List[FieldSpec] = [
    FieldSpec(name, kind, FOODCOM, column, description) for name, (kind, column, description) in NUMERIC_FIELDS.items()
]
MISSING_FIELD = FieldSpec(
    "missing_numeric", "keyword", DERIVED, "-", "Names of numeric fields whose value is missing/invalid", multi=True
)

# Ingredient JOIN: data/spark/joined_ingredients.parquet (one row per recipe-ingredient line),
# aggregated to one document per recipe; Wikipedia pages are de-duplicated by wiki_page_id.
INGREDIENT_JOIN_FIELDS: List[FieldSpec] = [
    FieldSpec("ingredient_normalized", "text", INGREDIENT_JOIN, "ingredient_normalized", "Normalized ingredient names (Spark normalization)", multi=True),
    FieldSpec("ing_wiki_page_id", "keyword", INGREDIENT_JOIN, "wiki_page_id", "Linked ingredient Wikipedia page IDs", multi=True),
    FieldSpec("ing_wiki_title", "text", INGREDIENT_JOIN, "wiki_title", "Linked ingredient article titles", multi=True),
    FieldSpec("ing_wiki_title_exact", "keyword", INGREDIENT_JOIN, "wiki_title", "Exact lower-cased ingredient article titles", multi=True),
    FieldSpec("ing_wiki_categories", "text", INGREDIENT_JOIN, "wiki_categories", "Wikipedia categories of the linked ingredients", multi=True),
    FieldSpec("ing_wiki_short_description", "text", INGREDIENT_JOIN, "wiki_short_description", "Short descriptions of the linked ingredients", multi=True),
    FieldSpec("ing_wiki_infobox_type", "text", INGREDIENT_JOIN, "wiki_infobox_type", "Infobox types of the linked ingredients", multi=True),
    FieldSpec("ing_wiki_alternate_names", "text", INGREDIENT_JOIN, "wiki_alternate_names", "Alternate names of the linked ingredients", multi=True),
    FieldSpec("ing_wiki_origin_country", "text", INGREDIENT_JOIN, "wiki_origin_country", "Origin country of the linked ingredients", multi=True),
    FieldSpec("ing_wiki_origin_region", "text", INGREDIENT_JOIN, "wiki_origin_region", "Origin region of the linked ingredients", multi=True),
    FieldSpec("ing_wiki_food_type", "text", INGREDIENT_JOIN, "wiki_food_type", "Food type of the linked ingredients", multi=True),
    FieldSpec("ing_wiki_match_type", "keyword", INGREDIENT_JOIN, "match_type", "JOIN match types used (exact, redirect, synonym, head_noun, normalized)", multi=True),
    FieldSpec("ing_wiki_abstract", "text", INGREDIENT_JOIN, "wiki_pages.parquet text (lead section)", "Lead paragraph of the linked ingredient articles (not stored: repeated in thousands of recipes; text is in wiki_abstracts.jsonl)", multi=True, store=False),
    FieldSpec("ingredient_count", "int", INGREDIENT_JOIN, "count of rows", "Ingredient lines in the ingredient JOIN"),
    FieldSpec("ing_wiki_links", "int", INGREDIENT_JOIN, "count of linked rows", "Ingredient lines linked to Wikipedia"),
    FieldSpec("ing_wiki_pages", "int", INGREDIENT_JOIN, "countDistinct(wiki_page_id)", "Unique linked ingredient articles"),
    FieldSpec("ing_wiki_coverage", "double", INGREDIENT_JOIN, "links / lines", "Share of linked ingredient lines (0-1)"),
    FieldSpec("ing_wiki_json", "stored", INGREDIENT_JOIN, "all columns", "JSON list of the ingredient links (display)"),
]

# Dish JOIN: data/spark/joined_dishes.parquet (exactly one row per recipe, LEFT JOIN);
# dish_wiki_main_ingredients is added from data/spark/wiki_dishes.parquet by wiki_page_id.
DISH_JOIN_FIELDS: List[FieldSpec] = [
    FieldSpec("dish_wiki_page_id", "keyword", DISH_JOIN, "wiki_page_id", "Linked dish Wikipedia page ID"),
    FieldSpec("dish_wiki_title", "text", DISH_JOIN, "wiki_title", "Linked dish article title"),
    FieldSpec("dish_wiki_title_exact", "keyword", DISH_JOIN, "wiki_title", "Exact lower-cased dish article title"),
    FieldSpec("dish_matched_phrase", "text", DISH_JOIN, "matched_phrase", "Recipe-title phrase that matched the article"),
    FieldSpec("dish_match_type", "keyword", DISH_JOIN, "match_type", "exact / redirect / alternate_name / normalized / redirect_normalized"),
    FieldSpec("dish_match_level", "keyword", DISH_JOIN, "match_level", "specific (concrete dish) / generic (Cake, Soup, ...)"),
    FieldSpec("dish_match_source", "keyword", DISH_JOIN, "match_source", "title / title_head / parenthetical"),
    FieldSpec("dish_wiki_short_description", "text", DISH_JOIN, "wiki_short_description", "Short description of the dish"),
    FieldSpec("dish_wiki_infobox_type", "text", DISH_JOIN, "wiki_infobox_type", "Infobox type of the dish article"),
    FieldSpec("dish_wiki_origin_country", "text", DISH_JOIN, "wiki_origin_country", "Country of origin (infobox)"),
    FieldSpec("dish_wiki_origin_region", "text", DISH_JOIN, "wiki_origin_region", "Region of origin (infobox)"),
    FieldSpec("dish_wiki_food_type", "text", DISH_JOIN, "wiki_food_type", "Dish type (infobox)"),
    FieldSpec("dish_wiki_course", "text", DISH_JOIN, "wiki_course", "Course (infobox)"),
    FieldSpec("dish_wiki_cuisines", "text", DISH_JOIN, "wiki_cuisines", "Cuisines from 'X cuisine' categories", multi=True),
    FieldSpec("dish_wiki_alternate_names", "text", DISH_JOIN, "wiki_alternate_names", "Alternate names of the dish", multi=True),
    FieldSpec("dish_wiki_cultural_categories", "text", DISH_JOIN, "wiki_cultural_categories", "Cultural context categories (Christmas, street food, ...)", multi=True),
    FieldSpec("dish_wiki_history", "text", DISH_JOIN, "wiki_history_summary", "Short history from the History/Origin section"),
    FieldSpec("dish_wiki_categories", "text", DISH_JOIN, "wiki_categories", "Wikipedia categories of the dish", multi=True),
    FieldSpec("dish_wiki_main_ingredients", "text", DISH_JOIN, "wiki_dishes.parquet main_ingredients", "Main ingredients (infobox)", multi=True),
    FieldSpec("dish_wiki_abstract", "text", DISH_JOIN, "wiki_pages.parquet text (lead section)", "Lead paragraph of the dish article"),
]

DERIVED_FIELDS: List[FieldSpec] = [
    FieldSpec("has_ingredient_wiki", "keyword", DERIVED, "-", "true if at least one ingredient is linked to Wikipedia"),
    FieldSpec("has_dish_wiki", "keyword", DERIVED, "-", "true if the recipe is linked to a dish article"),
    FieldSpec("dish_origin", "text", DERIVED, "dish origin country + region", "Origin of the dish (country and region together)", multi=True, store=False),
    FieldSpec("wiki_text", "text", DERIVED, "all Wikipedia text fields", "Catch-all field with all Wikipedia text of the recipe (not stored)", multi=True, store=False),
]

ALL_FIELDS: List[FieldSpec] = (
    FOODCOM_FIELDS + NUMERIC_FIELDS_SPECS + [MISSING_FIELD] + INGREDIENT_JOIN_FIELDS + DISH_JOIN_FIELDS + DERIVED_FIELDS
)
FIELDS_BY_NAME: Dict[str, FieldSpec] = {spec.name: spec for spec in ALL_FIELDS}
WIKI_FIELDS = [spec for spec in ALL_FIELDS if spec.source in (INGREDIENT_JOIN, DISH_JOIN)] + DERIVED_FIELDS

# keyword field -> text field whose value(s) it copies (lower-cased, not tokenized)
EXACT_COPIES: Dict[str, str] = {
    "category_exact": "category",
    "keyword_exact": "keywords",
    "ing_wiki_title_exact": "ing_wiki_title",
    "dish_wiki_title_exact": "dish_wiki_title",
}

INT_FIELDS = [spec.name for spec in ALL_FIELDS if spec.kind == "int"]
DOUBLE_FIELDS = [spec.name for spec in ALL_FIELDS if spec.kind == "double"]
POINT_FIELDS = INT_FIELDS + DOUBLE_FIELDS
KEYWORD_FIELDS = [spec.name for spec in ALL_FIELDS if spec.kind in ("keyword", "id")]
TEXT_FIELDS = [spec.name for spec in ALL_FIELDS if spec.kind == "text"]
SEARCHABLE_FIELDS = [spec.name for spec in ALL_FIELDS if spec.kind != "stored"]

# Default (unqualified) query fields = the same Food.com text the original index uses
# (name, description, category, ingredients, instructions), with boosts.
DEFAULT_FIELD_BOOSTS: Dict[str, float] = {spec.name: spec.boost for spec in FOODCOM_FIELDS if spec.boost}
# --include-wiki adds Wikipedia fields with a lower weight than the recipe's own text.
WIKI_DEFAULT_BOOSTS: Dict[str, float] = {
    "dish_wiki_title": 1.0,
    "dish_wiki_alternate_names": 0.8,
    "dish_wiki_cuisines": 0.8,
    "dish_origin": 0.8,
    "dish_wiki_short_description": 0.5,
    "dish_wiki_abstract": 0.3,
    "dish_wiki_history": 0.3,
    "ing_wiki_title": 0.5,
    "ing_wiki_categories": 0.3,
}


def field_table() -> List[Dict[str, object]]:
    """Human readable field list (used by `lucene fields` and the documentation)."""
    lucene_types = {
        "id": "StringField (stored)",
        "text": "TextField (stored)",
        "keyword": "StringField, lower-cased (stored)",
        "int": "IntPoint + NumericDocValuesField + StoredField",
        "double": "DoublePoint + DoubleDocValuesField + StoredField",
        "stored": "StoredField",
    }
    return [
        {
            "field": spec.name, "source": spec.source, "input": spec.origin, "kind": spec.kind,
            "lucene": lucene_types[spec.kind] if spec.store else lucene_types[spec.kind].replace(" (stored)", " (not stored)"),
            "multi_valued": spec.multi,
            "default_boost": spec.boost, "description": spec.description,
        }
        for spec in ALL_FIELDS
    ]

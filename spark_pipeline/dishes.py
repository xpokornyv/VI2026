"""Second join: Food.com recipes -> Wikipedia articles about the dish itself.

The ingredient join links "1 cup basmati rice" to *Basmati*; this join links the recipe
"Grandma's Best Homemade Lasagna" to *Lasagna* and brings in what Wikipedia says about the dish:
origin, type, cuisine, alternate names, short description, cultural categories and a short history.

Matching is deliberately conservative:

* only *dish articles* take part (food articles with a dish infobox, dish category or dish-like
  short description; brands, companies, lists and cuisine overviews are excluded);
* recipe titles are matched by their head: only word sequences that END the title (or the part
  before "with ..."), so "Lasagna Roll Ups" never links to *Lasagna* through its first word;
* the longest matching phrase wins; keys that lead to two pages are dropped (shared lookup code);
* one-word matches on generic dish types ("cake", "soup") are kept but labelled ``generic``.
"""
import re
from typing import Dict, Optional

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from spark_pipeline.ingredients import singularize_last_word
from spark_pipeline.join import build_lookup
from spark_pipeline.wiki_extract import (
    COMMENT_RE, EXTERNAL_LINK_RE, LANG_TEMPLATE_RE, LINK_RE, REF_RE, TAG_RE, template_end,
)

# "Infobox food" is also used by ingredients (Flour, Chicken as food); on its own it is not enough.
DISH_INFOBOXES = ["prepared food", "dish"]
DISH_CATEGORY_RE = (
    r"(?i)\b(?:dishes|desserts|soups|stews|salads|sandwiches|cakes|pies|breads|pastries|casseroles|"
    r"curries|cookies|biscuits|sauces|dips|snack foods|street food|appetizers|breakfast foods|"
    r"confectionery|puddings|dumplings|pancakes|porridges|cocktails|mixed drinks)\b"
)
# "X cuisine" categories are deliberately not a dish signal: ingredients carry them too ("Irish
# cuisine" on Potato, "Cuisine of Alaska" on Salmon).
DISH_DESCRIPTION_RE = (
    r"(?i)^\W*(?:\S+\s+){0,3}(?:dish|dishes|soup|stew|salad|sandwich|cake|pie|bread|flatbread|pastry|"
    r"dessert|casserole|curry|cookie|biscuit|dumpling|pudding|pancake|sauce|dip|snack|cocktail|"
    r"drink|beverage|porridge|sweet|confection|candy|appetizer|condiment|spread)(?:e?s)?\b"
)
# Not dishes even when food categories say so: producers, brands, outlets, lists, overviews.
NOT_DISH_DESCRIPTION_RE = (
    r"(?i)\b(?:brand|company|producer|manufacturer|wholesaler|restaurant|chain|franchise|"
    r"distillery|brewery|winery|bakery|shop|retailer|cuisine|culinary traditions|list|"
    r"appliance|machine|device|utensil|cookware|equipment)\b"  # "(bread Machine)" -> Bread machine
)
NOT_DISH_TITLE_RE = r"(?i)^(?:list of|lists of|outline of|history of)\b|\bcuisine\b|^cuisine of\b|\bas food$"
# One-word dish types: correct but carry little dish-specific information ("Chocolate Potluck
# Cake" -> *Cake*). Reported separately from specific dishes.
GENERIC_DISHES = [
    "cake", "pie", "soup", "salad", "bread", "stew", "casserole", "cookie", "sandwich", "sauce", "dip",
    "muffin", "pudding", "smoothie", "cocktail", "tea", "coffee", "punch", "dressing", "icing",
    "frosting", "jam", "pasta", "curry", "roll", "bar", "biscuit", "pancake", "tart", "chowder",
    "dessert", "snack", "drink", "appetizer", "spread", "candy", "glaze", "marinade", "seasoning",
    "rub", "relish", "salsa", "noodle", "rice", "dumpling", "porridge", "cracker", "fudge", "brownie",
    "loaf",
]
# Words that only advertise the recipe. They are removed only at the START of a title: inside a
# dish name they can be meaningful ("Pigs in a blanket"). Cooking methods are not listed because
# they are often part of the dish name ("Fried rice", "Baked beans").
TITLE_FILLER_RE = (
    r"^(?:(?:best|ever|easy|easiest|quick|quickest|simple|super|homemade|home made|authentic|classic|"
    r"traditional|famous|perfect|ultimate|favorite|favourite|delicious|yummy|tasty|amazing|awesome|"
    r"healthy|healthier|low fat|lowfat|low carb|fat free|gluten free|vegan|vegetarian|copycat|"
    r"my|our|the|a|an|mom|moms|mommy|mama|grandma|grandmas|granny|nana|aunt|auntie|uncle|"
    r"old fashioned|oldfashioned|real|original|world|worlds|no fail|foolproof|fool proof|"
    r"crock pot|crockpot|slow cooker|instant pot|microwave|leftover|mini|skinny|lighter)\s+)+"
)
MAX_PHRASE_WORDS = 6

CULTURAL_CATEGORY_RE = (
    r"(?i)\b(?:christmas|easter|passover|ramadan|eid|hanukkah|thanksgiving|lent|diwali|new year|"
    r"holiday|festival|festive|ceremonial|religious|wedding|national dishes|street food|"
    r"jewish|kosher|halal|buddhist|hindu|muslim|lenten)\b"
)
HISTORY_SECTION_RE = r"(?s)\n==\s*(?:History|Origins?|History and origins?|Origin and history|Etymology and history)\s*==[^\n]*\n(.*?)(?=\n==[^=]|$)"


def cuisines(categories: Column) -> Column:
    """'Italian cuisine' / 'Cuisine of Sicily' -> ['Italian', 'Sicily']."""
    names = F.transform(categories, lambda c: F.coalesce(
        F.nullif(F.regexp_extract(c, r"^(.+?) cuisine$", 1), F.lit("")),
        F.nullif(F.regexp_extract(c, r"^Cuisine of (?:the )?(.+)$", 1), F.lit("")),
    ))
    return F.array_distinct(F.filter(names, lambda n: n.isNotNull()))


SECTION_TABLE_RE = re.compile(r"\{\|.*?\|\}", re.S)
FILE_LINK_RE = re.compile(r"\[\[(?:File|Image):", re.I)
SENTENCE_END_RE = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(])")


def _block_end(text: str, start: int, opener: str, closer: str) -> int:
    """Index just after the ``closer`` matching the ``opener`` at ``start`` (blocks may nest)."""
    depth, position = 0, start
    while position < len(text) - 1:
        pair = text[position:position + 2]
        if pair == opener:
            depth += 1
            position += 2
        elif pair == closer:
            depth -= 1
            position += 2
            if depth == 0:
                return position
        else:
            position += 1
    return len(text)


def _strip_templates(text: str) -> str:
    """Remove every {{...}} template, including nested ones."""
    while True:
        start = text.find("{{")
        if start < 0:
            return text
        text = text[:start] + text[template_end(text, start):]


def history_summary(section: Optional[str], max_chars: int = 400) -> Optional[str]:
    """First sentences of a History/Origin section as plain text, or None if nothing usable remains."""
    if not section:
        return None
    text = COMMENT_RE.sub("", REF_RE.sub("", section))
    text = SECTION_TABLE_RE.sub("", text)
    match = FILE_LINK_RE.search(text)
    while match:  # [[File:...]] captions contain nested links, so remove each whole block
        text = text[:match.start()] + text[_block_end(text, match.start(), "[[", "]]"):]
        match = FILE_LINK_RE.search(text)
    text = LANG_TEMPLATE_RE.sub(r"\1", text)
    text = _strip_templates(text)
    text = LINK_RE.sub(r"\1", text)
    text = EXTERNAL_LINK_RE.sub(r"\1", text)
    text = TAG_RE.sub("", text).replace("'''", "").replace("''", "")
    paragraphs = [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip() and not p.strip().startswith(("*", "#", ":", "=", "|"))]
    if not paragraphs:
        return None
    paragraph = re.sub(r"\s+", " ", paragraphs[0])
    summary = ""
    for sentence in SENTENCE_END_RE.split(paragraph):
        if summary and len(summary) + len(sentence) + 1 > max_chars:
            break
        summary = f"{summary} {sentence}".strip()
    summary = summary[:max_chars].strip()
    return summary if len(summary) >= 40 else None  # shorter leftovers are template debris


history_udf = F.udf(history_summary, StringType())


def dish_articles(articles: DataFrame, pages: DataFrame, partitions: int, ingredient_pages: Optional[DataFrame] = None) -> DataFrame:
    """Food articles that describe a dish or drink, with cuisine, cultural and history attributes.

    ``ingredient_pages`` (column ``wiki_page_id``) are the pages the ingredient join links to. Such a
    page often carries an "X dishes" category (Pork, Cheese, Brown rice), so for it a category is not
    enough: it needs explicit dish evidence (dish infobox or dish short description), which keeps
    Cheesecake ("Cheese-based dessert") and Pizza but drops Pork ("Meat from a pig").
    """
    strong = F.col("infobox_type").isin(DISH_INFOBOXES) | F.coalesce(F.col("short_description").rlike(DISH_DESCRIPTION_RE), F.lit(False))
    is_dish = strong | F.exists("categories", lambda c: c.rlike(DISH_CATEGORY_RE))
    not_dish = F.col("title").rlike(NOT_DISH_TITLE_RE) | F.coalesce(F.col("short_description").rlike(NOT_DISH_DESCRIPTION_RE), F.lit(False))
    dishes = articles.where(is_dish & ~not_dish)
    if ingredient_pages is not None:
        used_as_ingredient = ingredient_pages.select(F.col("wiki_page_id").alias("page_id")).distinct().withColumn("_ingredient", F.lit(True))
        dishes = (
            dishes.join(F.broadcast(used_as_ingredient), "page_id", "left")
            .where(F.col("_ingredient").isNull() | strong)
            .drop("_ingredient")
        )
    texts = pages.where("is_food AND text IS NOT NULL").select(
        "page_id", F.regexp_extract("text", HISTORY_SECTION_RE, 1).alias("history_section"))
    return (
        dishes.join(texts, "page_id", "left")
        .coalesce(partitions)  # the history UDF needs a Python worker per partition
        .select(
            "page_id", "title", "short_description", "infobox_type", "origin_country", "origin_region",
            "food_type", "course", "main_ingredients", "alternate_names", "categories",
            cuisines(F.col("categories")).alias("cuisines"),
            F.filter("categories", lambda c: c.rlike(CULTURAL_CATEGORY_RE)).alias("cultural_categories"),
            history_udf(F.nullif(F.col("history_section"), F.lit(""))).alias("history_summary"),
        )
    )


def normalize_recipe_title(text: Column) -> Column:
    """Recipe title (or one part of it) -> lowercase words comparable with normalize_title keys."""
    text = F.lower(text)
    text = F.regexp_replace(text, r"&", " and ")
    # Possessives are kept as plain words, like in normalize_title ("Shepherd's pie" -> "shepherds pie").
    # An author's name in front ("Sandra's Key Lime Pie") does not matter: titles match by their end.
    text = F.regexp_replace(text, r"'s\b", "s")
    text = F.regexp_replace(text, r"[-‐–—/]", " ")
    text = F.regexp_replace(text, r"[^\p{L}\p{N}\s]", " ")
    text = F.trim(F.regexp_replace(text, r"\s+", " "))
    text = F.regexp_replace(text, TITLE_FILLER_RE, "")
    text = F.regexp_replace(text, r"\s+recipes?$", "")  # "Beef Stew Recipe"
    return F.when(text == "", F.lit(None)).otherwise(singularize_last_word(text))


def title_candidates(recipes: DataFrame) -> DataFrame:
    """Phrases a recipe may be matched on: suffixes (up to MAX_PHRASE_WORDS words) of
    (a) the whole title without parentheses, (b) the part before "with/in/on/over/served/topped",
    (c) the text in parentheses ("Kartoffelpfannkuchen (Potato Pancakes)")."""
    title = F.col("recipe_title")
    main = F.regexp_replace(title, r"\([^)]*\)", " ")
    connector = r"(?i)\s(?:with|in|on|over|served|topped|stuffed with|for)\s"
    head = F.regexp_replace(main, connector + ".*$", " ")
    # Words after the connector ("with peppercorn and garlic paste") describe side dishes; a phrase
    # from the whole title may only be used if it reaches back before the connector ("pigs in a blanket").
    tail_words = F.when(main.rlike(connector), F.size(F.split(F.trim(F.regexp_extract(main, connector + "(.*)$", 1)), r"\s+")) + 1).otherwise(0)
    parenthetical = F.regexp_extract(title, r"\(([^)]*)\)", 1)
    sources = recipes.select("recipe_id", "recipe_title", F.explode(F.array(
        F.struct(F.lit("title").alias("source"), F.lit(1).alias("source_rank"), normalize_recipe_title(main).alias("text"),
                 tail_words.alias("min_words")),
        F.struct(F.lit("title_head").alias("source"), F.lit(2).alias("source_rank"), normalize_recipe_title(head).alias("text"),
                 F.lit(0).alias("min_words")),
        F.struct(F.lit("parenthetical").alias("source"), F.lit(3).alias("source_rank"),
                 normalize_recipe_title(F.nullif(parenthetical, F.lit(""))).alias("text"), F.lit(0).alias("min_words")),
    )).alias("s")).select("recipe_id", "recipe_title", "s.*").where(F.col("text").isNotNull())
    words = F.split(F.col("text"), " ")
    count = F.size(words)
    suffixes = F.transform(
        F.sequence(F.greatest(F.lit(1), count - MAX_PHRASE_WORDS + 1), count),
        lambda start: F.array_join(F.slice(words, start, count - start + 1), " "),
    )
    return (
        sources.select("recipe_id", "recipe_title", "source", "source_rank", "min_words", F.col("text").alias("title_normalized"),
                       F.explode(suffixes).alias("phrase"))
        .withColumn("phrase_words", F.size(F.split("phrase", " ")))
        .where(F.col("phrase_words") > F.col("min_words"))
        .drop("min_words")
        .dropDuplicates(["recipe_id", "source", "phrase"])
    )


def match_recipes(recipes: DataFrame, lookup: DataFrame, dishes: DataFrame) -> DataFrame:
    """Best dish article per recipe (longest phrase, then title before parenthetical, then lookup priority).

    Two rules reject candidates that the review of the full data showed to be mostly wrong:
    * a one-word phrase may match only an exact title or a plain redirect - via an alternate name or
      a stripped "(qualifier)" a single word is ambiguous ("syrup" -> Lean (drug), "fry" -> French fries);
    * a non-exact match must not change the dish type: when the phrase ends with a generic dish word
      that the article title lacks, the redirect points elsewhere ("pizza sauce" -> Pizza, "rub" -> Date honey).
    """
    titles = dishes.select(F.col("page_id").alias("wiki_page_id"), F.lower("title").alias("_title"))
    head_word = F.element_at(F.split("phrase", " "), -1)
    candidates = (
        title_candidates(recipes).join(F.broadcast(lookup), F.col("phrase") == F.col("key"))
        .join(F.broadcast(titles), "wiki_page_id")
        .where((F.col("phrase_words") > 1) | F.col("lookup_type").isin("exact", "redirect"))
        .where((F.col("lookup_type") == "exact") | ~head_word.isin(GENERIC_DISHES) | F.col("_title").contains(head_word))
    )
    order = Window.partitionBy("recipe_id").orderBy(
        F.desc("phrase_words"), "source_rank", "lookup_priority", "wiki_page_id")
    best = candidates.withColumn("_rank", F.row_number().over(order)).where("_rank = 1")
    return best.select(
        "recipe_id", "title_normalized", F.col("phrase").alias("matched_phrase"), F.col("source").alias("match_source"),
        F.col("lookup_type").alias("match_type"),
        F.when((F.col("phrase_words") == 1) & F.col("phrase").isin(GENERIC_DISHES), "generic").otherwise("specific").alias("match_level"),
        "wiki_page_id",
    )


def join_dishes(recipes: DataFrame, matches: DataFrame, dishes: DataFrame) -> DataFrame:
    wiki = dishes.select(
        F.col("page_id").alias("wiki_page_id"), F.col("title").alias("wiki_title"),
        F.col("short_description").alias("wiki_short_description"), F.col("infobox_type").alias("wiki_infobox_type"),
        F.col("origin_country").alias("wiki_origin_country"), F.col("origin_region").alias("wiki_origin_region"),
        F.col("food_type").alias("wiki_food_type"), F.col("course").alias("wiki_course"),
        F.col("cuisines").alias("wiki_cuisines"), F.col("alternate_names").alias("wiki_alternate_names"),
        F.col("cultural_categories").alias("wiki_cultural_categories"), F.col("categories").alias("wiki_categories"),
        F.col("history_summary").alias("wiki_history_summary"),
    )
    return (
        recipes.select("recipe_id", "recipe_title", F.col("category").alias("foodcom_category"))
        .join(matches, "recipe_id", "left")
        .join(F.broadcast(wiki), "wiki_page_id", "left")
        .select("recipe_id", "recipe_title", "foodcom_category", "title_normalized", "matched_phrase", "match_source",
                "match_type", "match_level", "wiki_page_id", "wiki_title", "wiki_short_description", "wiki_infobox_type",
                "wiki_origin_country", "wiki_origin_region", "wiki_food_type", "wiki_course", "wiki_cuisines",
                "wiki_alternate_names", "wiki_cultural_categories", "wiki_history_summary", "wiki_categories")
    )


def dish_lookup(dishes: DataFrame, redirects: DataFrame):
    alternate = dishes.select(F.col("page_id").alias("wiki_page_id"), F.explode("alternate_names").alias("title"))
    return build_lookup(dishes.select("page_id", "title"), redirects, alternate)


def dish_statistics(joined: DataFrame) -> Dict[str, object]:
    matched = F.col("wiki_page_id").isNotNull()
    specific = matched & (F.col("match_level") == "specific")
    row = joined.agg(
        F.count("*").alias("recipes_processed"),
        F.sum(matched.cast("int")).alias("recipes_matched"),
        F.sum(specific.cast("int")).alias("recipes_matched_specific_dish"),
        F.countDistinct("wiki_page_id").alias("unique_wiki_pages_joined"),
        F.countDistinct(F.when(specific, F.col("wiki_page_id"))).alias("unique_specific_dish_pages"),
        F.sum((matched & F.col("wiki_origin_country").isNotNull()).cast("int")).alias("matched_with_origin_country"),
        F.sum((matched & (F.size("wiki_cuisines") > 0)).cast("int")).alias("matched_with_cuisine"),
        F.sum((matched & F.col("wiki_history_summary").isNotNull()).cast("int")).alias("matched_with_history"),
        F.sum((matched & (F.size("wiki_cultural_categories") > 0)).cast("int")).alias("matched_with_cultural_category"),
        F.sum((matched & F.col("wiki_short_description").isNotNull()).cast("int")).alias("matched_with_short_description"),
    ).first().asDict()
    total = row["recipes_processed"] or 1
    row["recipe_match_rate_percent"] = round(100.0 * row["recipes_matched"] / total, 2)
    row["specific_dish_match_rate_percent"] = round(100.0 * row["recipes_matched_specific_dish"] / total, 2)
    breakdown = joined.where(matched).groupBy("match_level", "match_type", "match_source").agg(
        F.count("*").alias("recipes"), F.countDistinct("wiki_page_id").alias("unique_wiki_pages"))
    row["by_level_type_source"] = [r.asDict() for r in breakdown.orderBy("match_level", F.desc("recipes")).toLocalIterator()]
    return row

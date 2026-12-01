"""REGEX extraction of Wikipedia page attributes and food-article classification."""
import re
from typing import Dict, List, Optional

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, MapType, StringType

ARTICLE_NAMESPACE = 0

# Java regexes evaluated by Spark SQL (regexp_extract / regexp_extract_all / rlike).
REDIRECT_RE = r"(?i)^\s*#REDIRECT\s*:?\s*\[\[\s*([^\]|#]+)"
CATEGORY_RE = r"\[\[\s*[Cc]ategory\s*:\s*([^\]|]+)"
INFOBOX_RE = r"\{\{\s*[Ii]nfobox[ _]+([^|}\n<]+)"
SHORT_DESCRIPTION_RE = r"(?i)\{\{\s*short description\s*\|\s*([^}|]+)"
DISAMBIGUATION_RE = r"(?i)\{\{\s*(?:disambiguation|disambig|dab|hndis|geodis|set index article)\s*(?:\||\}\})"

# The nutrition box is used both as "{{Infobox nutritional value" and as "{{Nutritional value"
# (e.g. Honey, Lettuce); it is a strong sign of a food or ingredient article.
NUTRITION_BOX_RE = r"(?i)\{\{\s*(?:infobox[ _]+)?nutritional[ _]value"
FOOD_INFOBOXES = ["food", "prepared food", "beverage", "drink", "cheese", "nutritional value", "dish", "bread", "cocktail", "wine"]
FOOD_CATEGORY_RE = (
    r"(?i)\b(?:foods?|ingredients?|vegetables?|fruits?|berries|citrus|spices?|herbs?|cheeses?|dishes|cuisine|"
    r"meats?|poultry|seafood|dairy|condiments?|sauces?|breads?|pasta|noodles|legumes?|grains?|"
    r"cereals?|flours?|sugars?|sweeteners?|cooking oils?|fats?|edible|culinary|beverages?|drinks?|desserts?|"
    r"confectionery|chocolate|soups?|salads?|cakes?|cookies|pastries|snack foods?|leavening agents?|"
    r"baking|mushrooms?|staple foods?|eggs?|crops?|cultivars?|oats|porridges?)\b"
)
# Categories that mention food but say nothing about the page being a food (checked against the
# full dump: "Food industry" on Agriculture, "Fruit of the Holy Spirit" on Chastity, "Food brands
# of the United Kingdom" on Worcestershire sauce, ...). They are not counted as a food signal, but
# unlike NON_FOOD_CATEGORY_RE they do not exclude the page.
WEAK_FOOD_CATEGORY_RE = (
    r"(?i)\b(?:industry|organi[sz]ations?|food system|terminology|nicknames|holy spirit|"
    r"agriculture organization|security|policy|politics|law|safety|scandals?|festivals?|awards?|museums?|"
    r"deit(?:y|ies)|gods?|goddess(?:es)?|metaphors?|packaging|containers?|storage|retailers?|artists|"
    r"coats? of arms|count(?:y|ies)|events?|science|processing|preparation|preservation|"
    r"companies|company|brands?|restaurants?|chefs|manufacturers?|franchises?|chains?|halls?|occupations?|"
    r"culture|fiction|microbiology|labell?ing|retailing|diseases?|toxic|threatened|observances?|cropping|"
    r"farming|non-food|administration)\b"
)
# A short description counts only when a food word is among its first three words, i.e. when it
# says what the page is ("Food ingredient", "Leaf vegetable", "Italian dish"), not when it merely
# mentions food ("Establishment providing lodging, food, and drink" on Inn).
FOOD_SHORT_DESCRIPTION_RE = (
    r"(?i)^\W*(?:\S+\s+){0,2}(?:foods?|dish(?:es)?|ingredients?|sauces?|condiments?|cheeses?|spices?|herbs?|"
    r"beverages?|drinks?|vegetables?|fruits?|desserts?|breads?|pastry|pastries|soups?|salads?|cakes?|"
    r"sweets?|snacks?|cocktails?|liqueurs?|wines?|beers?|cultivars?|meats?|sausages?|noodles?|pasta)\b"
)
# Infobox types of things that are not foods (people, places, organisations, works). A page with
# one of them is excluded unless it also has a food infobox. "company" is not listed: product pages
# such as Tabasco sauce use it.
NON_FOOD_INFOBOXES = [
    "settlement", "deity", "musical artist", "organization", "organisation", "person",
    "officeholder", "coat of arms", "scotus case", "court case", "dog breed", "film", "album", "song",
    "book", "video game", "military unit", "ipa", "country", "university", "football club",
    "medical condition", "disease", "holiday", "game", "french commune", "commune", "u.s. legislation",
    "legislation",
]
# Categories that identify people or works; such pages are excluded even when they mention food.
NON_FOOD_CATEGORY_RE = (
    r"(?i)\b(?:births|deaths|living people|people|albums?|songs?|films?|television|bands?|"
    r"video games?|novels?|disambiguation pages)\b"
)


def canonical_title(column: Column) -> Column:
    """MediaWiki title canonicalization: '_' -> ' ', squash spaces, first letter upper-case."""
    text = F.trim(F.regexp_replace(F.regexp_replace(column, "_", " "), r"\s+", " "))
    return F.when(text == "", F.lit(None)).otherwise(F.concat(F.upper(text.substr(F.lit(1), F.lit(1))), text.substr(F.lit(2), F.length(text))))


def _non_empty(column: Column) -> Column:
    return F.when(F.trim(column) == "", F.lit(None)).otherwise(F.trim(column))


def _food_text(column: Column) -> Column:
    return column.rlike(FOOD_CATEGORY_RE) & ~column.rlike(NON_FOOD_CATEGORY_RE) & ~column.rlike(WEAK_FOOD_CATEGORY_RE)


def classify(frame: DataFrame) -> DataFrame:
    """(Re)compute ``is_food`` from stored attributes, so the rules can change without rereading the dump.

    Food signal: a food infobox, the nutrition box, a food category or a food short description.
    Excluded: redirects, disambiguation pages, people/works categories, non-food infoboxes (unless
    there is also a food infobox).
    """
    has_food_infobox = F.exists("infobox_types", lambda name: name.isin(FOOD_INFOBOXES))
    food_signal = (
        has_food_infobox
        | F.col("has_nutrition_box")
        | F.exists("categories", _food_text)
        | F.coalesce(F.col("short_description").rlike(FOOD_SHORT_DESCRIPTION_RE), F.lit(False))
    )
    excluded = F.exists("categories", lambda c: c.rlike(NON_FOOD_CATEGORY_RE)) | (
        F.exists("infobox_types", lambda name: name.isin(NON_FOOD_INFOBOXES)) & ~has_food_infobox
    )
    is_food = (F.col("ns") == ARTICLE_NAMESPACE) & ~F.col("is_redirect") & ~F.col("is_disambiguation") & food_signal & ~excluded
    return frame.withColumn("is_food", F.coalesce(is_food, F.lit(False)))


def extract_attributes(pages: DataFrame) -> DataFrame:
    """Add regex-extracted attributes and the food classification.

    ``text`` is kept only for food *candidates*: articles with any food-related signal before the
    exclusion rules. Food articles are always candidates, so ``classify`` can later be rerun with
    changed rules and the infobox parser still finds the texts it needs.
    """
    text = F.coalesce(F.col("text"), F.lit(""))
    categories = F.array_distinct(F.transform(
        F.regexp_extract_all(text, F.lit(CATEGORY_RE), 1),
        lambda category: F.trim(F.regexp_replace(category, "_", " ")),
    ))
    infobox_types = F.array_distinct(F.transform(
        F.regexp_extract_all(text, F.lit(INFOBOX_RE), 1),
        lambda name: F.lower(F.trim(F.regexp_replace(name, "_", " "))),
    ))
    redirect = F.coalesce(_non_empty(F.regexp_extract(text, REDIRECT_RE, 1)), _non_empty(F.col("redirect_xml")))
    # Unparseable pages stay in the frame (is_food is false for them) so they can be counted
    # in the same pass over the dump.
    frame = (
        pages.select(
            "page_id", "title", "ns", "text", "parse_error",
            canonical_title(redirect).alias("redirect_target"),
            categories.alias("categories"),
            infobox_types.alias("infobox_types"),
            _non_empty(F.regexp_extract(text, SHORT_DESCRIPTION_RE, 1)).alias("short_description"),
        )
        .withColumn("is_redirect", F.col("redirect_target").isNotNull())
        .withColumn("is_disambiguation", ~F.col("is_redirect") & (
            F.coalesce(F.col("text"), F.lit("")).rlike(DISAMBIGUATION_RE)
            | F.exists("categories", lambda c: c.rlike(r"(?i)disambiguation pages"))
        ))
        .withColumn("has_nutrition_box", F.coalesce(F.col("text"), F.lit("")).rlike(NUTRITION_BOX_RE))
    )
    loose_signal = (
        F.col("has_nutrition_box")
        | F.exists("infobox_types", lambda name: name.isin(FOOD_INFOBOXES))
        | F.exists("categories", lambda c: c.rlike(FOOD_CATEGORY_RE))
        | F.coalesce(F.col("short_description").rlike(FOOD_CATEGORY_RE), F.lit(False))
        | F.coalesce(F.col("short_description").rlike(FOOD_SHORT_DESCRIPTION_RE), F.lit(False))
    )
    is_candidate = (F.col("ns") == ARTICLE_NAMESPACE) & ~F.col("is_redirect") & loose_signal
    return (
        classify(frame)
        .withColumn("is_candidate", F.coalesce(is_candidate, F.lit(False)))
        .withColumn("text", F.when(F.col("is_candidate"), F.col("text")))
    )


def compact(extracted: DataFrame) -> DataFrame:
    """Columns stored in wiki_pages.parquet.

    Attributes needed by ``classify`` are kept for all articles (namespace 0, not redirects), so the
    classification can be recomputed later; other pages keep only flags for statistics. Texts are
    kept only for candidates (see extract_attributes).
    """
    article = (F.col("ns") == ARTICLE_NAMESPACE) & ~F.col("is_redirect")
    keep = lambda column: F.when(article, F.col(column))  # noqa: E731
    return extracted.select(
        "page_id", "title", "ns", "parse_error", "redirect_target", "is_redirect", "is_disambiguation",
        "has_nutrition_box", "is_candidate", "is_food",
        (F.size("categories") > 0).alias("has_categories"),
        F.col("short_description").isNotNull().alias("has_short_description"),
        (F.size("infobox_types") > 0).alias("has_infobox"),
        keep("categories").alias("categories"),
        keep("infobox_types").alias("infobox_types"),
        keep("short_description").alias("short_description"),
        "text",
    )


# --- Infobox fields: brace-balanced scan (nested templates), regexes for the values. -----------

INFOBOX_START = re.compile(r"\{\{\s*Infobox[ _]+(" + "|".join(re.escape(name) for name in FOOD_INFOBOXES) + r")\s*(?=\||\}\}|\n|<!--)", re.I)
FIELD_ALIASES = {
    "name": "name",
    "alternate_name": "alternate_names", "alternative_name": "alternate_names", "alternative_names": "alternate_names",
    "alternate_names": "alternate_names", "other_name": "alternate_names", "othernames": "alternate_names",
    "country": "country", "region": "region", "type": "type", "course": "course",
    "main_ingredient": "main_ingredients", "main_ingredients": "main_ingredients",
    "served": "served", "source": "source",
}
REF_RE = re.compile(r"<ref[^>/]*/>|<ref[^>]*>.*?</ref>", re.S | re.I)
COMMENT_RE = re.compile(r"<!--.*?-->", re.S)
BR_RE = re.compile(r"<br\s*/?>", re.I)
TAG_RE = re.compile(r"<[^>]+>")
LINK_RE = re.compile(r"\[\[(?:[^\]|]*\|)?([^\]]*)\]\]")
EXTERNAL_LINK_RE = re.compile(r"\[https?://\S+\s*([^\]]*)\]")
LIST_TEMPLATE_RE = re.compile(r"\{\{\s*(?:hlist|flatlist|plainlist|ubl|unbulleted list|bulleted list|nowrap)\s*\|?([^{}]*)\}\}", re.I)
LANG_TEMPLATE_RE = re.compile(r"\{\{\s*(?:lang|transl|nobold)\s*\|[^|{}]*\|([^|{}]*)(?:\|[^{}]*)?\}\}", re.I)
TEMPLATE_RE = re.compile(r"\{\{[^{}]*\}\}")
LIST_SEPARATOR_RE = re.compile(r"\s*(?:,|;|\n\s*\*|\n)\s*")


def template_end(text: str, start: int) -> int:
    """Index just after the ``}}`` closing the template opened at ``start`` (or len(text))."""
    depth, position = 0, start
    while position < len(text) - 1:
        pair = text[position:position + 2]
        if pair == "{{":
            depth += 1
            position += 2
        elif pair == "}}":
            depth -= 1
            position += 2
            if depth == 0:
                return position
        else:
            position += 1
    return len(text)


def split_top_level(body: str) -> List[str]:
    """Split template parameters on '|' that are not inside nested {{...}} or [[...]]."""
    parts, depth, current, position = [], 0, [], 0
    while position < len(body):
        pair = body[position:position + 2]
        if pair in ("{{", "[["):
            depth += 1
            current.append(pair)
            position += 2
        elif pair in ("}}", "]]"):
            depth = max(0, depth - 1)
            current.append(pair)
            position += 2
        elif body[position] == "|" and depth == 0:
            parts.append("".join(current))
            current = []
            position += 1
        else:
            current.append(body[position])
            position += 1
    parts.append("".join(current))
    return parts


def clean_wikitext(value: str) -> str:
    value = COMMENT_RE.sub("", REF_RE.sub("", value))
    value = BR_RE.sub(", ", value)
    for _ in range(3):  # innermost templates first
        value = LIST_TEMPLATE_RE.sub(lambda m: ", ".join(p.strip() for p in m.group(1).split("|") if p.strip() and "=" not in p), value)
        value = LANG_TEMPLATE_RE.sub(r"\1", value)
        value = TEMPLATE_RE.sub("", value)
    value = LINK_RE.sub(r"\1", value)
    value = EXTERNAL_LINK_RE.sub(r"\1", value)
    value = TAG_RE.sub("", value).replace("'''", "").replace("''", "")
    value = re.sub(r"^\s*\*\s*", "", value, flags=re.M)
    value = re.sub(r"\s*\n\s*", ", ", value.strip())
    return re.sub(r"\s+", " ", value).strip(" ,")


def parse_infobox(text: Optional[str]) -> Optional[Dict[str, str]]:
    """Whitelisted fields of the first food infobox, or None when the page has none."""
    if not text:
        return None
    match = INFOBOX_START.search(text)
    if not match:
        return None
    end = template_end(text, match.start())
    body = text[match.end():end - 2]
    fields = {"infobox": match.group(1).lower()}
    for part in split_top_level(body)[1:]:
        key, separator, value = part.partition("=")
        name = FIELD_ALIASES.get(key.strip().lower().replace(" ", "_"))
        if not separator or not name or name in fields:
            continue
        cleaned = clean_wikitext(value)
        if cleaned:
            fields[name] = cleaned
    return fields


def split_list(value: Optional[str]) -> List[str]:
    return [item for item in (part.strip() for part in LIST_SEPARATOR_RE.split(value or "")) if item]


infobox_udf = F.udf(parse_infobox, MapType(StringType(), StringType()))


def food_articles(extracted: DataFrame, partitions: Optional[int] = None) -> DataFrame:
    """Food articles with infobox fields; the Python UDF runs only on this (small) subset.

    The subset is first merged into a few partitions: every partition that reaches a Python UDF
    needs a Python worker, and on Windows (no forking daemon) each worker is a new process. On the
    full dump, 2 600 input partitions with a handful of food articles each spent ~25 s per task just
    waiting for workers while using almost no CPU.
    """
    list_udf = F.udf(split_list, ArrayType(StringType()))
    food = extracted.where("is_food")
    if partitions:
        food = food.coalesce(partitions)
    frame = food.withColumn("infobox", infobox_udf("text"))
    return frame.select(
        "page_id", "title", "categories", "infobox_types", "short_description",
        F.col("infobox")["infobox"].alias("infobox_type"),
        list_udf(F.col("infobox")["alternate_names"]).alias("alternate_names"),
        F.col("infobox")["country"].alias("origin_country"),
        F.col("infobox")["region"].alias("origin_region"),
        F.col("infobox")["type"].alias("food_type"),
        F.col("infobox")["course"].alias("course"),
        list_udf(F.col("infobox")["main_ingredients"]).alias("main_ingredients"),
        "infobox",
    )


def redirects(extracted: DataFrame) -> DataFrame:
    return extracted.where((F.col("ns") == ARTICLE_NAMESPACE) & F.col("is_redirect")).select(
        F.col("page_id").alias("redirect_page_id"),
        F.col("title").alias("redirect_title"),
        F.col("redirect_target").alias("target_title"),
    )

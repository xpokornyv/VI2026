"""Joining Food.com recipe ingredients with Wikipedia food articles.

1. A lookup table ``key -> wiki_page_id`` is built from food articles (exact and normalized title)
   and from redirects that point to a food article. A key that leads to two different pages at the
   same priority is ambiguous and dropped instead of guessing.
2. Every distinct normalized ingredient gets ordered candidate keys: explicit synonym, the
   ingredient itself, then head-noun suffixes after dropping plain modifiers ("ground cinnamon"
   -> "cinnamon"). The best candidate that exists in the lookup wins.
3. The ingredient -> page mapping is joined back to all recipe-ingredient links (left join, so
   unmatched ingredients stay in the result).
"""
from typing import Dict, Optional, Tuple

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from spark_pipeline.ingredients import apply_synonym, exact_title_key, head_noun_suffixes, normalize_title

LOOKUP_PRIORITY = {"exact": 1, "redirect": 2, "alternate_name": 3, "normalized": 4, "redirect_normalized": 5}


def build_lookup(articles: DataFrame, redirects: DataFrame, alternate_names: Optional[DataFrame] = None) -> Tuple[DataFrame, DataFrame]:
    """Return (lookup, ambiguous_keys).

    ``alternate_names`` (columns ``wiki_page_id``, ``title``) adds keys from infobox alternate names;
    the ingredient join does not use it.
    """
    pages = articles.select(F.col("page_id").alias("wiki_page_id"), F.col("title"))
    via_redirect = redirects.join(
        pages.withColumnRenamed("title", "target_title"), "target_title"
    ).select("wiki_page_id", F.col("redirect_title").alias("title"))

    def keyed(frame: DataFrame, key, kind: str) -> DataFrame:
        return frame.select(
            key.alias("key"), "wiki_page_id",
            F.lit(kind).alias("lookup_type"), F.lit(LOOKUP_PRIORITY[kind]).alias("lookup_priority"),
        )

    candidates = (
        keyed(pages, exact_title_key(F.col("title")), "exact")
        .unionByName(keyed(via_redirect, exact_title_key(F.col("title")), "redirect"))
        .unionByName(keyed(pages, normalize_title(F.col("title")), "normalized"))
        .unionByName(keyed(via_redirect, normalize_title(F.col("title")), "redirect_normalized"))
    )
    if alternate_names is not None:
        candidates = candidates.unionByName(keyed(alternate_names, normalize_title(F.col("title")), "alternate_name"))
    candidates = candidates.where(F.col("key").isNotNull())
    best = candidates.withColumn(
        "_best", F.min("lookup_priority").over(Window.partitionBy("key"))
    ).where(F.col("lookup_priority") == F.col("_best"))
    grouped = best.groupBy("key").agg(
        F.countDistinct("wiki_page_id").alias("pages"),
        F.min("wiki_page_id").alias("wiki_page_id"),
        F.first("lookup_type").alias("lookup_type"),
        F.first("lookup_priority").alias("lookup_priority"),
    )
    lookup = grouped.where("pages = 1").drop("pages")
    ambiguous = grouped.where("pages > 1").select("key", "pages")
    return lookup, ambiguous


def ingredient_candidates(ingredients: DataFrame) -> DataFrame:
    distinct = ingredients.where(F.col("ingredient_normalized").isNotNull()).select("ingredient_normalized").distinct()
    norm = F.col("ingredient_normalized")
    synonym = distinct.where(apply_synonym(norm) != norm).select(
        norm, apply_synonym(norm).alias("key"), F.lit("synonym").alias("attempt"), F.lit(0).alias("suffix_rank"))
    direct = distinct.select(norm, norm.alias("key"), F.lit("direct").alias("attempt"), F.lit(0).alias("suffix_rank"))
    # Narrowing synonyms are skipped for suffixes: "red bell pepper" must not become "black pepper".
    head = distinct.select(norm, F.posexplode(head_noun_suffixes(norm)).alias("suffix_rank", "suffix")).select(
        norm, apply_synonym(F.col("suffix"), head_noun=True).alias("key"), F.lit("head_noun").alias("attempt"), "suffix_rank")
    return synonym.unionByName(direct).unionByName(head).withColumn(
        "attempt_rank", F.when(F.col("attempt") == "synonym", 1).when(F.col("attempt") == "direct", 2).otherwise(3))


def match_ingredients(ingredients: DataFrame, lookup: DataFrame) -> DataFrame:
    """Distinct normalized ingredient -> (matched_key, wiki_page_id, match_type)."""
    # The head-noun fallback is already a weaker match, so it may only use a real title or redirect,
    # not a key obtained by stripping a "(qualifier)": "red pepper" -> "pepper" would otherwise reach
    # Black pepper through the redirect "Pepper (spice)".
    matched = ingredient_candidates(ingredients).join(F.broadcast(lookup), "key").where(
        (F.col("attempt") != "head_noun") | F.col("lookup_type").isin("exact", "redirect")
    )
    order = Window.partitionBy("ingredient_normalized").orderBy("attempt_rank", "suffix_rank", "lookup_priority", "wiki_page_id")
    return (
        matched.withColumn("_rank", F.row_number().over(order)).where("_rank = 1")
        .select(
            "ingredient_normalized",
            F.col("key").alias("matched_key"),
            "wiki_page_id",
            F.when(F.col("attempt") == "direct", F.regexp_replace("lookup_type", "_normalized$", "")).otherwise(F.col("attempt")).alias("match_type"),
            F.col("lookup_type").alias("lookup_via"),
        )
    )


def join_recipes(ingredients: DataFrame, mapping: DataFrame, articles: DataFrame) -> DataFrame:
    wiki = articles.select(
        F.col("page_id").alias("wiki_page_id"), F.col("title").alias("wiki_title"),
        F.col("categories").alias("wiki_categories"), F.col("short_description").alias("wiki_short_description"),
        F.col("infobox_type").alias("wiki_infobox_type"), F.col("alternate_names").alias("wiki_alternate_names"),
        F.col("origin_country").alias("wiki_origin_country"), F.col("origin_region").alias("wiki_origin_region"),
        F.col("food_type").alias("wiki_food_type"),
    )
    return (
        ingredients.join(F.broadcast(mapping), "ingredient_normalized", "left")
        .join(wiki, "wiki_page_id", "left")
        .select(
            "recipe_id", "recipe_title", "ingredient_position", "ingredient_original", "ingredient_normalized",
            "matched_key", "match_type", "lookup_via", "wiki_page_id", "wiki_title", "wiki_categories",
            "wiki_short_description", "wiki_infobox_type", "wiki_alternate_names",
            "wiki_origin_country", "wiki_origin_region", "wiki_food_type",
        )
    )


def join_statistics(joined: DataFrame) -> Dict[str, object]:
    """Link, ingredient and page counts are kept apart: one page can serve thousands of links."""
    matched = F.col("wiki_page_id").isNotNull()
    has_ingredient = F.col("ingredient_normalized").isNotNull()
    row = joined.agg(
        F.countDistinct("recipe_id").alias("recipes_with_ingredients"),
        F.count("*").alias("recipe_ingredient_links"),
        F.sum(has_ingredient.cast("int")).alias("links_with_normalized_ingredient"),
        F.sum(matched.cast("int")).alias("matched_links"),
        F.countDistinct("ingredient_normalized").alias("unique_ingredients"),
        F.countDistinct(F.when(matched, F.col("ingredient_normalized"))).alias("matched_unique_ingredients"),
        F.countDistinct(F.when(matched, F.col("recipe_id"))).alias("recipes_with_match"),
        F.countDistinct("wiki_page_id").alias("unique_wiki_pages_joined"),
    ).first().asDict()
    row["unmatched_links"] = row["recipe_ingredient_links"] - row["matched_links"]
    row["unmatched_unique_ingredients"] = row["unique_ingredients"] - row["matched_unique_ingredients"]
    row["link_match_rate_percent"] = _percent(row["matched_links"], row["links_with_normalized_ingredient"])
    row["unique_ingredient_match_rate_percent"] = _percent(row["matched_unique_ingredients"], row["unique_ingredients"])
    row["recipe_match_rate_percent"] = _percent(row["recipes_with_match"], row["recipes_with_ingredients"])
    by_type = joined.where(matched).groupBy("match_type").agg(
        F.count("*").alias("links"),
        F.countDistinct("ingredient_normalized").alias("unique_ingredients"),
        F.countDistinct("wiki_page_id").alias("unique_wiki_pages"),
    )
    row["by_match_type"] = {
        r["match_type"]: {"links": r["links"], "unique_ingredients": r["unique_ingredients"], "unique_wiki_pages": r["unique_wiki_pages"]}
        for r in by_type.orderBy("match_type").toLocalIterator()
    }
    return row


def _percent(part: int, whole: int) -> float:
    return round(100.0 * part / whole, 2) if whole else 0.0


def mapping_report(joined: DataFrame) -> DataFrame:
    """Per normalized ingredient: link count and matched page (small: one row per distinct ingredient)."""
    return (
        joined.where(F.col("ingredient_normalized").isNotNull())
        .groupBy("ingredient_normalized", "match_type", "matched_key", "wiki_page_id", "wiki_title")
        .agg(F.count("*").alias("links"), F.countDistinct("recipe_id").alias("recipes"),
             F.first("ingredient_original").alias("example_original"))
        .orderBy(F.desc("links"), "ingredient_normalized")
    )

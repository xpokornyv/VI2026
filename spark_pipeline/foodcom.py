"""Food.com recipes in Spark: load (TSV or raw HTML), validate, deduplicate, normalize, explode ingredients."""
import json
from pathlib import Path
from typing import Dict, Iterator, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from crawler.storage import FIELDNAMES
from spark_pipeline.ingredients import normalize_ingredient

# The TSV is read as text and typed afterwards, so a malformed number never drops a row silently.
RAW_SCHEMA = StructType([StructField(field, StringType()) for field in FIELDNAMES])
STRING_ARRAY = ArrayType(StringType())
HTML_ENTITIES = {
    "&amp;": "&", "&quot;": '"', "&#39;": "'", "&apos;": "'", "&nbsp;": " ", "&ndash;": "-",
    "&mdash;": "-", "&rsquo;": "'", "&lsquo;": "'", "&rdquo;": '"', "&ldquo;": '"', "&hellip;": "...",
}


def read_recipes_tsv(spark: SparkSession, path: Path, partitions: int) -> DataFrame:
    # Fields may contain quoted newlines, so the reader needs multiLine; that makes one TSV file a
    # single input split, and the rows are redistributed afterwards.
    frame = spark.read.csv(
        str(path), schema=RAW_SCHEMA, sep="\t", header=True, quote='"', escape='"',
        multiLine=True, encoding="UTF-8", mode="PERMISSIVE",
    )
    return frame.repartition(partitions)


def _extract_partition(files: Iterator[Tuple[str, str]]) -> Iterator[Tuple]:
    """(file URI, HTML) -> RAW_SCHEMA row + extraction_error, using the existing REGEX extractor."""
    # Imported inside the task so the project code runs unchanged on every worker.
    from urllib.parse import urlparse
    from urllib.request import url2pathname

    from crawler.parser import parse_recipe_html
    from crawler.storage import serialize_record
    from crawler.validation import validate_record

    for uri, html in files:
        source_url = None
        try:
            # The sidecar written by RawHTMLStore lies next to the HTML file, so it is read in the
            # same task: no join and no shuffle of the HTML.
            sidecar = Path(url2pathname(urlparse(uri).path)).with_suffix(".json")
            source_url = json.loads(sidecar.read_text(encoding="utf-8"))["source_url"]
            parsed = urlparse(source_url)
            if parsed.hostname != "www.food.com" or not parsed.path.startswith("/recipe/"):
                # Same filter as crawler.reextract: not a Food.com recipe page.
                raise ValueError(f"skipped: not a Food.com recipe URL: {source_url}")
            record = serialize_record(validate_record(parse_recipe_html(html, source_url)))
            yield tuple(str(record[field]) for field in FIELDNAMES) + (None,)
        except (ValueError, OSError, KeyError) as exc:
            yield tuple(source_url or uri if field == "source_url" else None for field in FIELDNAMES) + (f"{type(exc).__name__}: {exc}",)


EXTRACTED_SCHEMA = StructType(RAW_SCHEMA.fields + [StructField("extraction_error", StringType())])


def read_recipes_html(spark: SparkSession, raw_root: Path, pattern: str, partitions: int) -> Tuple[DataFrame, DataFrame]:
    """Distributed re-extraction of saved HTML with the project's REGEX extractor.

    Returns (records, failures). Requires raw_root on storage visible to all workers (local disk
    or a shared/mounted filesystem), because each task also opens the HTML file's JSON sidecar.
    """
    files = spark.sparkContext.wholeTextFiles(f"{raw_root.resolve().as_uri()}/{pattern}", minPartitions=partitions)
    # Persisted: records and failures are two filters over one (expensive) extraction pass.
    extracted = spark.createDataFrame(files.mapPartitions(_extract_partition), EXTRACTED_SCHEMA).persist()
    failures = extracted.where(F.col("extraction_error").isNotNull()).select("source_url", "extraction_error")
    return extracted.where(F.col("extraction_error").isNull()).drop("extraction_error"), failures


def _blank_to_null(column: str):
    value = F.trim(F.col(column))
    return F.when(value == "", F.lit(None)).otherwise(value)


def clean_text(column) -> "F.Column":
    text = column
    for entity, replacement in HTML_ENTITIES.items():
        text = F.regexp_replace(text, entity, replacement)
    text = F.trim(F.regexp_replace(text, r"\s+", " "))
    return F.when(text == "", F.lit(None)).otherwise(text)


def type_recipes(raw: DataFrame) -> DataFrame:
    """Cast the raw string columns; list fields are the JSON arrays written by crawler.storage."""
    return raw.select(
        _blank_to_null("recipe_id").alias("recipe_id"),
        _blank_to_null("source_url").alias("source_url"),
        F.col("name"), F.col("author"), F.col("description"), F.col("category"), F.col("keywords"),
        F.coalesce(F.from_json("ingredients", STRING_ARRAY), F.array().cast(STRING_ARRAY)).alias("ingredients"),
        F.coalesce(F.from_json("instructions", STRING_ARRAY), F.array().cast(STRING_ARRAY)).alias("instructions"),
        *[F.col(field).cast("int").alias(field) for field in ("prep_time_minutes", "cook_time_minutes", "total_time_minutes", "review_count")],
        F.col("servings"),
        *[F.col(field).cast("double").alias(field) for field in ("calories", "protein", "fat", "carbohydrates", "sugar", "fiber", "rating")],
        F.col("date_published"),
    )


def validity_condition():
    """Mirrors crawler.validation.validate_record plus the ID/URL shape the crawler produces."""
    return (
        F.col("recipe_id").rlike(r"^\d+$")
        & F.col("source_url").rlike(r"^https://www\.food\.com/recipe/")
        & (F.trim(F.coalesce(F.col("name"), F.lit(""))) != "")
    )


def deduplicate(frame: DataFrame) -> DataFrame:
    """Keep one row per recipe_id and per source_url (deterministically the smallest URL / ID)."""
    by_id = Window.partitionBy("recipe_id").orderBy("source_url")
    by_url = Window.partitionBy("source_url").orderBy("recipe_id")
    return (
        frame.withColumn("_rank", F.row_number().over(by_id)).where("_rank = 1")
        .withColumn("_rank", F.row_number().over(by_url)).where("_rank = 1")
        .drop("_rank")
    )


def finalize_recipes(frame: DataFrame) -> DataFrame:
    return frame.select(
        "recipe_id", "source_url",
        clean_text(F.col("name")).alias("recipe_title"),
        clean_text(F.col("author")).alias("author"),
        clean_text(F.col("description")).alias("description"),
        clean_text(F.col("category")).alias("category"),
        F.filter(F.transform(F.split(F.coalesce("keywords", F.lit("")), ","), lambda k: F.trim(k)), lambda k: k != "").alias("keywords"),
        "ingredients", "instructions",
        "prep_time_minutes", "cook_time_minutes", "total_time_minutes",
        clean_text(F.col("servings")).alias("servings"),
        F.regexp_extract("servings", r"(\d+)", 1).cast("int").alias("servings_count"),
        "calories", "protein", "fat", "carbohydrates", "sugar", "fiber", "rating", "review_count",
        F.to_date(F.substring("date_published", 1, 10)).alias("date_published"),
    )


def explode_ingredients(recipes: DataFrame) -> DataFrame:
    """One row per recipe-ingredient link; empty normalizations are kept (as NULL) for analysis."""
    return (
        recipes.select("recipe_id", "recipe_title", F.posexplode("ingredients").alias("position", "ingredient_line"))
        .select(
            "recipe_id", "recipe_title",
            (F.col("position") + 1).alias("ingredient_position"),
            F.trim(F.regexp_replace("ingredient_line", r"\s+", " ")).alias("ingredient_original"),
        )
        .where(F.col("ingredient_original") != "")
        .withColumn("ingredient_normalized", normalize_ingredient(F.col("ingredient_original")))
    )


def term_statistics(frame: DataFrame) -> Dict[str, int]:
    """Same text and tokenization as crawler.indexer (lowercase, Unicode letter/digit runs)."""
    text = F.concat_ws(" ", "name", "description", "category", F.array_join("ingredients", " "), F.array_join("instructions", " "))
    tokens = frame.select(F.explode(F.split(F.lower(text), r"[^\p{L}\p{N}]+")).alias("term")).where("term != ''")
    row = tokens.agg(F.count("*").alias("occurrences"), F.countDistinct("term").alias("vocabulary")).first()
    return {"total_term_occurrences": row["occurrences"], "vocabulary_size": row["vocabulary"]}


def process(spark: SparkSession, raw: DataFrame) -> Tuple[DataFrame, DataFrame, Dict[str, int]]:
    """raw rows -> (recipes, recipe_ingredients, quality counts)."""
    typed = type_recipes(raw).persist()
    valid = typed.where(validity_condition())
    unique = deduplicate(valid).persist()
    counts = {
        "input_rows": typed.count(),
        "invalid_rows": typed.where(~validity_condition() | validity_condition().isNull()).count(),
    }
    counts["valid_rows"] = counts["input_rows"] - counts["invalid_rows"]
    counts["recipes"] = unique.count()
    counts["duplicate_rows_removed"] = counts["valid_rows"] - counts["recipes"]
    counts.update(term_statistics(unique))
    recipes = finalize_recipes(unique)
    return recipes, explode_ingredients(recipes), counts

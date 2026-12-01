"""Read-only loaders: Food.com recipes and the Spark Wikipedia JOIN outputs.

Nothing here writes to the input files. Parquet is read with pyarrow (no Spark cluster is
needed to build the Lucene index); the aggregation functions take plain dicts so they can be
tested without pyarrow.
"""

import csv
import json
import math
import re
from collections import Counter, OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, Tuple

from lucene_index.schema import NUMERIC_FIELDS

# Same entity table as spark_pipeline/foodcom.py (HTML_ENTITIES), so TSV text is cleaned the
# same way as in data/spark/recipes.parquet. Duplicated to avoid importing PySpark.
HTML_ENTITIES = {
    "&amp;": "&", "&quot;": '"', "&#39;": "'", "&apos;": "'", "&nbsp;": " ", "&ndash;": "-",
    "&mdash;": "-", "&rsquo;": "'", "&lsquo;": "'", "&rdquo;": '"', "&ldquo;": '"', "&hellip;": "...",
}
_WS = re.compile(r"\s+")
_ID = re.compile(r"^\d+$")
_FIRST_INT = re.compile(r"(\d+)")


def clean_text(value: object) -> Optional[str]:
    if value is None:
        return None
    text = str(value)
    for entity, replacement in HTML_ENTITIES.items():
        text = text.replace(entity, replacement)
    text = _WS.sub(" ", text).strip()
    return text or None


def parse_int(value: object) -> Optional[int]:
    """Integer or None for blank/invalid/negative input (never 0 as a stand-in)."""
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    text = str(value).strip()
    if not text:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    if not math.isfinite(number) or number < 0 or number != int(number):
        return None
    return int(number)


def parse_float(value: object, maximum: Optional[float] = None) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(str(value).strip()) if not isinstance(value, (int, float)) else float(value)
    except ValueError:
        return None
    if not math.isfinite(number) or number < 0 or (maximum is not None and number > maximum):
        return None
    return number


def parse_servings(value: object) -> Optional[int]:
    """First number of e.g. '4-6 serving(s)' - the same rule as servings_count in Spark."""
    if value is None:
        return None
    if isinstance(value, int) and not isinstance(value, bool):
        return value if value > 0 else None
    match = _FIRST_INT.search(str(value))
    if not match:
        return None
    number = int(match.group(1))
    return number if number > 0 else None


def _json_list(value: object) -> List[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        items = value
    else:
        try:
            items = json.loads(str(value) or "[]")
        except json.JSONDecodeError:
            return []
        if not isinstance(items, list):
            return []
    return [text for text in (clean_text(item) for item in items) if text]


def _keywords(value: object) -> List[str]:
    if value is None:
        return []
    items = value if isinstance(value, (list, tuple)) else str(value).split(",")
    return [text for text in (clean_text(item) for item in items) if text]


NUMERIC_PARSERS = {
    "prep_time_minutes": parse_int,
    "cook_time_minutes": parse_int,
    "total_time_minutes": parse_int,
    "review_count": parse_int,
    "calories": parse_float,
    "protein": parse_float,
    "fat": parse_float,
    "carbohydrates": parse_float,
    "sugar": parse_float,
    "fiber": parse_float,
    "rating": lambda value: parse_float(value, maximum=5.0),
}


@dataclass
class LoadStats:
    source: str = ""
    rows_read: int = 0
    invalid_rows: int = 0
    duplicate_rows: int = 0
    recipes: int = 0
    missing_numeric: Counter = field(default_factory=Counter)
    invalid_numeric: Counter = field(default_factory=Counter)

    def as_dict(self) -> Dict[str, object]:
        return {
            "source": self.source, "rows_read": self.rows_read, "invalid_rows": self.invalid_rows,
            "duplicate_rows": self.duplicate_rows, "recipes": self.recipes,
            "missing_numeric": dict(sorted(self.missing_numeric.items())),
            "invalid_numeric": dict(sorted(self.invalid_numeric.items())),
        }


def normalize_recipe(row: Dict[str, object], stats: Optional[LoadStats] = None) -> Optional[Dict[str, object]]:
    """Map one TSV/Parquet row to the Lucene record (see schema.py for the column mapping)."""
    recipe_id = str(row.get("recipe_id") or "").strip()
    source_url = str(row.get("source_url") or "").strip()
    name = clean_text(row.get("name") if row.get("name") is not None else row.get("recipe_title"))
    if not _ID.match(recipe_id) or not source_url or not name:
        return None
    record: Dict[str, object] = {
        "recipe_id": recipe_id,
        "source_url": source_url,
        "name": name,
        "author": clean_text(row.get("author")),
        "description": clean_text(row.get("description")),
        "category": clean_text(row.get("category")),
        "keywords": _keywords(row.get("keywords")),
        "ingredients": _json_list(row.get("ingredients")),
        "instructions": _json_list(row.get("instructions")),
        "date_published": (str(row.get("date_published"))[:10] if row.get("date_published") else None),
    }
    servings_text = row.get("servings")
    record["servings_text"] = clean_text(servings_text)
    servings = row.get("servings_count") if "servings_count" in row else servings_text
    numeric: Dict[str, object] = {"servings": parse_servings(servings)}
    for name_, parser in NUMERIC_PARSERS.items():
        numeric[name_] = parser(row.get(name_))
    missing = []
    for name_ in NUMERIC_FIELDS:
        value = numeric[name_]
        record[name_] = value
        if value is None:
            missing.append(name_)
            if stats is not None:
                raw = row.get(name_ if name_ != "servings" else "servings")
                if raw is None or str(raw).strip() == "":
                    stats.missing_numeric[name_] += 1
                else:
                    stats.invalid_numeric[name_] += 1
    record["missing_numeric"] = missing
    return record


def _dedupe(rows: Iterable[Dict[str, object]], stats: LoadStats) -> Iterator[Dict[str, object]]:
    seen = set()
    for row in rows:
        stats.rows_read += 1
        record = normalize_recipe(row, stats)
        if record is None:
            stats.invalid_rows += 1
            continue
        if record["recipe_id"] in seen:
            stats.duplicate_rows += 1
            continue
        seen.add(record["recipe_id"])
        stats.recipes += 1
        yield record


def read_tsv_rows(path: Path) -> Iterator[Dict[str, str]]:
    csv.field_size_limit(1 << 30)
    with path.open(encoding="utf-8", newline="") as handle:
        yield from csv.DictReader(handle, delimiter="\t")


def read_parquet_rows(path: Path, columns: Optional[List[str]] = None) -> List[Dict[str, object]]:
    import pyarrow.parquet as pq  # only needed for Parquet inputs

    return pq.read_table(str(path), columns=columns).to_pylist()


def load_recipes(path: Path) -> Tuple[List[Dict[str, object]], LoadStats]:
    """Food.com recipes from data/recipes-live.tsv (crawler) or data/spark/recipes.parquet."""
    stats = LoadStats(source=str(path))
    is_parquet = path.suffix == ".parquet" or path.is_dir()
    rows = read_parquet_rows(path) if is_parquet else read_tsv_rows(path)
    return list(_dedupe(rows, stats)), stats


# ---------------------------------------------------------------------------------------------
# Wikipedia enrichment
# ---------------------------------------------------------------------------------------------

INGREDIENT_COLUMNS = [
    "recipe_id", "ingredient_position", "ingredient_original", "ingredient_normalized", "match_type",
    "wiki_page_id", "wiki_title", "wiki_categories", "wiki_short_description", "wiki_infobox_type",
    "wiki_alternate_names", "wiki_origin_country", "wiki_origin_region", "wiki_food_type",
]
DISH_COLUMNS = [
    "recipe_id", "matched_phrase", "match_source", "match_type", "match_level", "wiki_page_id", "wiki_title",
    "wiki_short_description", "wiki_infobox_type", "wiki_origin_country", "wiki_origin_region", "wiki_food_type",
    "wiki_course", "wiki_cuisines", "wiki_alternate_names", "wiki_cultural_categories", "wiki_history_summary",
    "wiki_categories",
]


def _unique(values: Iterable[object]) -> List[str]:
    """Order-preserving, case-insensitive de-duplication of non-empty strings."""
    result: "OrderedDict[str, str]" = OrderedDict()
    for value in values:
        text = clean_text(value)
        if text and text.lower() not in result:
            result[text.lower()] = text
    return list(result.values())


def aggregate_ingredient_links(
    rows: Iterable[Dict[str, object]], abstracts: Optional[Dict[int, str]] = None
) -> Dict[str, Dict[str, object]]:
    """joined_ingredients rows -> one aggregate per recipe (pages de-duplicated by wiki_page_id)."""
    abstracts = abstracts or {}
    grouped: Dict[str, List[Dict[str, object]]] = {}
    for row in rows:
        recipe_id = str(row.get("recipe_id") or "").strip()
        if recipe_id:
            grouped.setdefault(recipe_id, []).append(row)
    result: Dict[str, Dict[str, object]] = {}
    for recipe_id, items in grouped.items():
        items.sort(key=lambda r: (r.get("ingredient_position") is None, r.get("ingredient_position") or 0))
        # The same ingredient line can only appear once per position; guard against duplicates.
        lines = OrderedDict()
        for row in items:
            lines.setdefault((row.get("ingredient_position"), row.get("ingredient_original")), row)
        linked = [row for row in lines.values() if row.get("wiki_page_id") is not None]
        pages: "OrderedDict[int, Dict[str, object]]" = OrderedDict()
        for row in linked:
            pages.setdefault(int(row["wiki_page_id"]), row)
        page_rows = list(pages.values())
        result[recipe_id] = {
            "ingredient_normalized": _unique(row.get("ingredient_normalized") for row in lines.values()),
            "ing_wiki_page_id": [str(page_id) for page_id in pages],
            "ing_wiki_title": _unique(row.get("wiki_title") for row in page_rows),
            "ing_wiki_categories": _unique(c for row in page_rows for c in (row.get("wiki_categories") or [])),
            "ing_wiki_short_description": _unique(row.get("wiki_short_description") for row in page_rows),
            "ing_wiki_infobox_type": _unique(row.get("wiki_infobox_type") for row in page_rows),
            "ing_wiki_alternate_names": _unique(a for row in page_rows for a in (row.get("wiki_alternate_names") or [])),
            "ing_wiki_origin_country": _unique(row.get("wiki_origin_country") for row in page_rows),
            "ing_wiki_origin_region": _unique(row.get("wiki_origin_region") for row in page_rows),
            "ing_wiki_food_type": _unique(row.get("wiki_food_type") for row in page_rows),
            "ing_wiki_match_type": _unique(row.get("match_type") for row in linked),
            "ing_wiki_abstract": _unique(abstracts.get(page_id) for page_id in pages),
            "ingredient_count": len(lines),
            "ing_wiki_links": len(linked),
            "ing_wiki_pages": len(pages),
            "ing_wiki_coverage": round(len(linked) / len(lines), 4) if lines else None,
            "ing_wiki_json": [
                {
                    "ingredient": row.get("ingredient_original"),
                    "normalized": row.get("ingredient_normalized"),
                    "match_type": row.get("match_type"),
                    "wiki_page_id": int(row["wiki_page_id"]),
                    "wiki_title": row.get("wiki_title"),
                }
                for row in linked
            ],
        }
    return result


def dish_links(
    rows: Iterable[Dict[str, object]],
    main_ingredients: Optional[Dict[int, List[str]]] = None,
    abstracts: Optional[Dict[int, str]] = None,
) -> Dict[str, Dict[str, object]]:
    """joined_dishes rows -> recipe_id -> dish fields (only recipes with a linked article)."""
    main_ingredients = main_ingredients or {}
    abstracts = abstracts or {}
    result: Dict[str, Dict[str, object]] = {}
    for row in rows:
        recipe_id = str(row.get("recipe_id") or "").strip()
        if not recipe_id or row.get("wiki_page_id") is None:
            continue
        page_id = int(row["wiki_page_id"])
        candidate = {
            "dish_wiki_page_id": str(page_id),
            "dish_wiki_title": clean_text(row.get("wiki_title")),
            "dish_matched_phrase": clean_text(row.get("matched_phrase")),
            "dish_match_type": clean_text(row.get("match_type")),
            "dish_match_level": clean_text(row.get("match_level")),
            "dish_match_source": clean_text(row.get("match_source")),
            "dish_wiki_short_description": clean_text(row.get("wiki_short_description")),
            "dish_wiki_infobox_type": clean_text(row.get("wiki_infobox_type")),
            "dish_wiki_origin_country": clean_text(row.get("wiki_origin_country")),
            "dish_wiki_origin_region": clean_text(row.get("wiki_origin_region")),
            "dish_wiki_food_type": clean_text(row.get("wiki_food_type")),
            "dish_wiki_course": clean_text(row.get("wiki_course")),
            "dish_wiki_cuisines": _unique(row.get("wiki_cuisines") or []),
            "dish_wiki_alternate_names": _unique(row.get("wiki_alternate_names") or []),
            "dish_wiki_cultural_categories": _unique(row.get("wiki_cultural_categories") or []),
            "dish_wiki_history": clean_text(row.get("wiki_history_summary")),
            "dish_wiki_categories": _unique(row.get("wiki_categories") or []),
            "dish_wiki_main_ingredients": _unique(main_ingredients.get(page_id) or []),
            "dish_wiki_abstract": abstracts.get(page_id),
        }
        previous = result.get(recipe_id)
        # joined_dishes has one row per recipe; if a future output had more, keep the specific
        # match (then the smaller page id) deterministically instead of creating a duplicate.
        if previous is None or (
            (previous["dish_match_level"] != "specific", int(previous["dish_wiki_page_id"]))
            > (candidate["dish_match_level"] != "specific", page_id)
        ):
            result[recipe_id] = candidate
    return result


def enrich_record(
    record: Dict[str, object],
    ingredients: Optional[Dict[str, object]],
    dish: Optional[Dict[str, object]],
) -> Dict[str, object]:
    """Return a copy of the recipe record with the Wikipedia fields (recipe stays searchable without them)."""
    enriched = dict(record)
    has_ingredient = bool(ingredients and ingredients.get("ing_wiki_pages"))
    if ingredients:
        enriched.update(ingredients)
    if dish:
        enriched.update(dish)
    enriched["has_ingredient_wiki"] = "true" if has_ingredient else "false"
    enriched["has_dish_wiki"] = "true" if dish else "false"
    if dish:
        enriched["dish_origin"] = _unique([dish.get("dish_wiki_origin_country"), dish.get("dish_wiki_origin_region")])
    wiki_text: List[str] = []
    for key, value in enriched.items():
        if (key.startswith("ing_wiki_") or key.startswith("dish_wiki_")) and not key.endswith(("_json", "_page_id", "_exact")):
            if isinstance(value, str):
                wiki_text.append(value)
            elif isinstance(value, list):
                wiki_text.extend(v for v in value if isinstance(v, str))
    enriched["wiki_text"] = _unique(wiki_text)
    return enriched


@dataclass
class WikiData:
    ingredients: Dict[str, Dict[str, object]]
    dishes: Dict[str, Dict[str, object]]
    stats: Dict[str, object]


def load_abstracts(path: Optional[Path]) -> Dict[int, str]:
    if not path or not path.exists():
        return {}
    result = {}
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            if line.strip():
                item = json.loads(line)
                if item.get("abstract"):
                    result[int(item["page_id"])] = item["abstract"]
    return result


def load_wiki(spark_dir: Path, abstracts_path: Optional[Path] = None) -> WikiData:
    """Read the Spark JOIN outputs (Parquet) and aggregate them per recipe."""
    ingredient_path = spark_dir / "joined_ingredients.parquet"
    dish_path = spark_dir / "joined_dishes.parquet"
    wiki_dishes_path = spark_dir / "wiki_dishes.parquet"
    for path in (ingredient_path, dish_path):
        if not path.exists():
            raise FileNotFoundError(f"{path} not found - run `python main.py spark join` / `spark dish-join` first")
    abstracts = load_abstracts(abstracts_path)
    main_ingredients: Dict[int, List[str]] = {}
    if wiki_dishes_path.exists():
        for row in read_parquet_rows(wiki_dishes_path, ["page_id", "main_ingredients"]):
            if row.get("main_ingredients"):
                main_ingredients[int(row["page_id"])] = list(row["main_ingredients"])
    ingredient_rows = read_parquet_rows(ingredient_path, INGREDIENT_COLUMNS)
    dish_rows = read_parquet_rows(dish_path, DISH_COLUMNS)
    ingredients = aggregate_ingredient_links(ingredient_rows, abstracts)
    dishes = dish_links(dish_rows, main_ingredients, abstracts)
    stats = {
        "joined_ingredients_rows": len(ingredient_rows),
        "joined_dishes_rows": len(dish_rows),
        "recipes_in_ingredient_join": len(ingredients),
        "recipes_with_ingredient_wiki": sum(1 for item in ingredients.values() if item["ing_wiki_pages"]),
        "unique_ingredient_pages": len({p for item in ingredients.values() for p in item["ing_wiki_page_id"]}),
        "recipes_with_dish_wiki": len(dishes),
        "unique_dish_pages": len({item["dish_wiki_page_id"] for item in dishes.values()}),
        "wiki_dishes_with_main_ingredients": len(main_ingredients),
        "abstracts_loaded": len(abstracts),
    }
    return WikiData(ingredients, dishes, stats)

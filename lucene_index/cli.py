"""`python main.py lucene <command>` - PyLucene index commands (Consultation 4).

The original commands (`index`, `search`, `compare`, ...) and data/index.json are untouched.
"""

import argparse
import json
import sys
import time
from pathlib import Path
from typing import List, Optional

DEFAULT_TSV = Path("data/recipes-live.tsv")
DEFAULT_SPARK_DIR = Path("data/spark")
DEFAULT_LUCENE_DIR = Path("data/lucene")
DEFAULT_FOODCOM_INDEX = DEFAULT_LUCENE_DIR / "foodcom"
DEFAULT_ENRICHED_INDEX = DEFAULT_LUCENE_DIR / "enriched"
DEFAULT_ABSTRACTS = DEFAULT_LUCENE_DIR / "wiki_abstracts.jsonl"
DEFAULT_OLD_INDEX = Path("data/index.json")
DEFAULT_EVALUATION_DIR = Path("data/evaluation")


def _print(payload) -> None:
    text = json.dumps(payload, ensure_ascii=False, indent=2)
    try:
        print(text)
    except UnicodeEncodeError:  # Windows console code pages
        sys.stdout.buffer.write((text + "\n").encode("utf-8"))


def _write_json(path: Optional[Path], payload) -> None:
    if path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def _default_search_index() -> Path:
    return DEFAULT_ENRICHED_INDEX if DEFAULT_ENRICHED_INDEX.exists() else DEFAULT_FOODCOM_INDEX


def build_records(recipes: Path, spark_dir: Optional[Path], abstracts: Optional[Path]):
    """Load recipes (+ Wikipedia aggregates) -> (records, statistics). Inputs are only read."""
    from lucene_index.sources import enrich_record, load_recipes, load_wiki

    started = time.monotonic()
    records, load_stats = load_recipes(recipes)
    stats = {"recipes": load_stats.as_dict(), "load_seconds": None}
    if spark_dir is not None:
        wiki = load_wiki(spark_dir, abstracts)
        records = [
            enrich_record(record, wiki.ingredients.get(record["recipe_id"]), wiki.dishes.get(record["recipe_id"]))
            for record in records
        ]
        stats["wikipedia"] = wiki.stats
        stats["wikipedia"]["indexed_recipes_with_ingredient_wiki"] = sum(r["has_ingredient_wiki"] == "true" for r in records)
        stats["wikipedia"]["indexed_recipes_with_dish_wiki"] = sum(r["has_dish_wiki"] == "true" for r in records)
        stats["wikipedia"]["indexed_recipes_with_any_wiki"] = sum(
            r["has_ingredient_wiki"] == "true" or r["has_dish_wiki"] == "true" for r in records
        )
        stats["wikipedia"]["indexed_recipes_without_wiki"] = sum(
            r["has_ingredient_wiki"] == "false" and r["has_dish_wiki"] == "false" for r in records
        )
        known = {r["recipe_id"] for r in records}
        stats["wikipedia"]["join_recipes_not_in_foodcom_input"] = len(
            (set(wiki.ingredients) | set(wiki.dishes)) - known
        )
    stats["load_seconds"] = round(time.monotonic() - started, 3)
    return records, stats


def cmd_build(args: argparse.Namespace, enriched: bool) -> None:
    from lucene_index import engine

    started = time.monotonic()
    engine.init_jvm()
    jvm_seconds = time.monotonic() - started
    spark_dir = args.spark_dir if enriched else None
    abstracts = args.abstracts if enriched and args.abstracts and args.abstracts.exists() else None
    records, stats = build_records(args.recipes, spark_dir, abstracts)
    metadata = {
        "variant": "enriched" if enriched else "foodcom",
        "recipes_source": str(args.recipes),
        "spark_dir": str(spark_dir) if spark_dir else "",
        "abstracts": str(abstracts) if abstracts else "",
        "similarity": "BM25Similarity(k1=1.2,b=0.75)",
    }
    build = engine.build_index(records, args.index, metadata, force_merge=not args.no_force_merge)
    info = engine.index_info(args.index)
    result = {
        "variant": metadata["variant"],
        "lucene_version": info["lucene_version"],
        "jvm_init_seconds": round(jvm_seconds, 3),
        **stats,
        "build": build,
        "documents_in_index": info["documents"],
        "fields_in_index": info["fields_in_index"],
        "total_seconds": round(time.monotonic() - started, 3),
    }
    _write_json(args.stats_output, result)
    _print(result)


def cmd_wiki_abstracts(args: argparse.Namespace) -> None:
    from lucene_index.wikitext import extract_abstracts

    _print(extract_abstracts(args.spark_dir, args.output))


def cmd_search(args: argparse.Namespace) -> None:
    from lucene_index.engine import LuceneSearcher, ParserOptions, QuerySyntaxError, SortSpec

    try:
        sorts = [SortSpec.parse(text) for text in args.sort]
        options = ParserOptions(default_operator=args.operator, include_wiki=args.include_wiki)
        with LuceneSearcher(args.index or _default_search_index(), options) as searcher:
            result = searcher.search(
                args.query, args.top, args.filter, sorts,
                [f.strip() for f in args.fields.split(",")] if args.fields else None, args.explain,
            )
            result["index"] = str(searcher.index_dir)
    except QuerySyntaxError as error:
        raise SystemExit(f"error: {error}")
    _print(result)


def cmd_info(args: argparse.Namespace) -> None:
    from lucene_index.engine import index_info

    _print(index_info(args.index or _default_search_index()))


def cmd_fields(args: argparse.Namespace) -> None:
    from lucene_index.schema import field_table

    rows = field_table()
    if args.format == "json":
        _print(rows)
        return
    print("| Field | Source | Input column | Lucene type | Multi | Boost |")
    print("|---|---|---|---|---|---|")
    for row in rows:
        print(f"| `{row['field']}` | {row['source']} | {row['input']} | {row['lucene']} | {'yes' if row['multi_valued'] else ''} | {row['default_boost'] or ''} |")


def cmd_compare(args: argparse.Namespace) -> None:
    from lucene_index.benchmark import compare_query
    from crawler.indexer import InvertedIndex
    from lucene_index.engine import LuceneSearcher

    old = InvertedIndex.load(args.old_index)
    with LuceneSearcher(args.index or DEFAULT_FOODCOM_INDEX) as searcher:
        result = [compare_query(old, searcher, query, args.top, args.idf) for query in args.query]
    _write_json(args.output, result)
    _print(result)


def cmd_benchmark(args: argparse.Namespace) -> None:
    from lucene_index.benchmark import run_benchmark

    result = run_benchmark(
        old_index_path=args.old_index, tsv=args.recipes, lucene_index=args.index,
        enriched_index=args.enriched_index, output_json=args.output_json, output_csv=args.output_csv,
        repeat=args.repeat, warmup=args.warmup, top=args.top, rebuild=not args.no_rebuild,
        enriched_stats=args.enriched_stats,
    )
    _print(result["summary"])


def cmd_evaluate(args: argparse.Namespace) -> None:
    from lucene_index.evaluation import run

    _print(run(args.old_index, args.foodcom_index, args.enriched_index, args.output_dir,
               repeat=args.repeat, warmup=args.warmup))


def cmd_evaluate_score(args: argparse.Namespace) -> None:
    from lucene_index.evaluation import score

    _print(score(args.output_dir))


def main(argv: List[str]) -> None:
    parser = argparse.ArgumentParser(prog="main.py lucene", description="Apache PyLucene index over Food.com (+ Wikipedia)")
    sub = parser.add_subparsers(dest="command", required=True)

    def add_build(name: str, enriched: bool, help_text: str):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--recipes", type=Path, default=DEFAULT_TSV, help="Food.com TSV (crawler) or data/spark/recipes.parquet")
        p.add_argument("--index", type=Path, default=DEFAULT_ENRICHED_INDEX if enriched else DEFAULT_FOODCOM_INDEX)
        p.add_argument("--stats-output", type=Path, default=DEFAULT_LUCENE_DIR / f"build-{'enriched' if enriched else 'foodcom'}.json")
        p.add_argument("--no-force-merge", action="store_true", help="Keep several segments (faster build, larger index)")
        if enriched:
            p.add_argument("--spark-dir", type=Path, default=DEFAULT_SPARK_DIR, help="Directory with joined_ingredients/joined_dishes Parquet")
            p.add_argument("--abstracts", type=Path, default=DEFAULT_ABSTRACTS, help="Cache from `lucene wiki-abstracts` (used if present)")
        p.set_defaults(func=lambda a: cmd_build(a, enriched))

    add_build("build", False, "Build the Food.com-only Lucene index")
    add_build("build-enriched", True, "Build the Food.com + Wikipedia (ingredient & dish JOIN) index")

    p = sub.add_parser("wiki-abstracts", help="Extract lead paragraphs of linked articles from wiki_pages.parquet")
    p.add_argument("--spark-dir", type=Path, default=DEFAULT_SPARK_DIR)
    p.add_argument("--output", type=Path, default=DEFAULT_ABSTRACTS)
    p.set_defaults(func=cmd_wiki_abstracts)

    p = sub.add_parser("search", help="Search the Lucene index")
    p.add_argument("query", help='e.g. "chicken AND calories:[200 TO 500]" ; empty string = all documents')
    p.add_argument("--index", type=Path, default=None, help="Default: data/lucene/enriched if it exists, else data/lucene/foodcom")
    p.add_argument("--top", type=int, default=10)
    p.add_argument("--filter", action="append", default=[], help="Extra non-scoring filter query (repeatable), e.g. 'protein:>=30'")
    p.add_argument("--sort", action="append", default=[], help="Numeric sort FIELD[:asc|desc] (repeatable); missing values last")
    p.add_argument("--fields", default=None, help="Comma separated stored fields to show")
    p.add_argument("--operator", choices=("OR", "AND"), default="OR", help="Default operator between unqualified terms")
    p.add_argument("--include-wiki", action="store_true", help="Unqualified terms also search the main Wikipedia fields")
    p.add_argument("--explain", action="store_true", help="Add Lucene's BM25 score explanation to each hit")
    p.set_defaults(func=cmd_search)

    p = sub.add_parser("info", help="Index statistics")
    p.add_argument("--index", type=Path, default=None)
    p.set_defaults(func=cmd_info)

    p = sub.add_parser("fields", help="List all indexed fields and their Lucene types")
    p.add_argument("--format", choices=("markdown", "json"), default="markdown")
    p.set_defaults(func=cmd_fields)

    p = sub.add_parser("compare", help="Compare TOP-N of the original index and the Lucene index")
    p.add_argument("query", nargs="+")
    p.add_argument("--old-index", type=Path, default=DEFAULT_OLD_INDEX)
    p.add_argument("--index", type=Path, default=None, help="Lucene index (default data/lucene/foodcom)")
    p.add_argument("--idf", choices=("smoothed", "standard"), default="smoothed")
    p.add_argument("--top", type=int, default=10)
    p.add_argument("--output", type=Path, default=None)
    p.set_defaults(func=cmd_compare)

    p = sub.add_parser("benchmark", help="Benchmark the original index against PyLucene (CSV + JSON)")
    p.add_argument("--old-index", type=Path, default=DEFAULT_OLD_INDEX)
    p.add_argument("--recipes", type=Path, default=DEFAULT_TSV)
    p.add_argument("--index", type=Path, default=DEFAULT_FOODCOM_INDEX, help="Food.com-only Lucene index (same corpus as the old index)")
    p.add_argument("--enriched-index", type=Path, default=DEFAULT_ENRICHED_INDEX)
    p.add_argument("--enriched-stats", type=Path, default=DEFAULT_LUCENE_DIR / "build-enriched.json")
    p.add_argument("--output-json", type=Path, default=DEFAULT_LUCENE_DIR / "benchmark.json")
    p.add_argument("--output-csv", type=Path, default=DEFAULT_LUCENE_DIR / "benchmark-queries.csv")
    p.add_argument("--repeat", type=int, default=30)
    p.add_argument("--warmup", type=int, default=5)
    p.add_argument("--top", type=int, default=10)
    p.add_argument("--no-rebuild", action="store_true", help="Skip timing fresh builds of both indexes")
    p.set_defaults(func=cmd_benchmark)

    p = sub.add_parser("evaluate", help="TOP-10 of old index, Lucene Food.com and Lucene enriched (--include-wiki) for the evaluation queries")
    p.add_argument("--old-index", type=Path, default=DEFAULT_OLD_INDEX)
    p.add_argument("--foodcom-index", type=Path, default=DEFAULT_FOODCOM_INDEX)
    p.add_argument("--enriched-index", type=Path, default=DEFAULT_ENRICHED_INDEX)
    p.add_argument("--output-dir", type=Path, default=DEFAULT_EVALUATION_DIR)
    p.add_argument("--repeat", type=int, default=20)
    p.add_argument("--warmup", type=int, default=3)
    p.set_defaults(func=cmd_evaluate)

    p = sub.add_parser("evaluate-score", help="Precision@5/@10 and DokuWiki tables from the manual judgments (no JVM)")
    p.add_argument("--output-dir", type=Path, default=DEFAULT_EVALUATION_DIR)
    p.set_defaults(func=cmd_evaluate_score)

    args = parser.parse_args(argv)
    args.func(args)

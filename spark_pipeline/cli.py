"""``python main.py spark <command>``: Food.com processing, Wikipedia extraction and their join."""
import argparse
import json
from pathlib import Path
from typing import Dict, List, Optional

DEFAULT_OUTPUT = Path("data/spark")


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("value must be at least 1")
    return parsed


def _add_foodcom_arguments(parser: argparse.ArgumentParser) -> None:
    group = parser.add_argument_group("Food.com input")
    group.add_argument("--source", choices=("tsv", "html"), default="tsv", help="tsv = data/recipes-live.tsv, html = re-extract saved HTML with the REGEX extractor")
    group.add_argument("--tsv", type=Path, default=Path("data/recipes-live.tsv"))
    group.add_argument("--raw-html", type=Path, default=Path("data/raw_html"))
    group.add_argument("--html-pattern", default="*/*.html", help="Glob under --raw-html, e.g. '0*/*.html' for a dev subset")
    group.add_argument("--recipe-partitions", type=_positive_int, default=8)


def _add_wiki_arguments(parser: argparse.ArgumentParser) -> None:
    group = parser.add_argument_group("Wikipedia input")
    group.add_argument("--wiki-input", type=Path, required=True, help="MediaWiki XML dump (.xml, .xml.bz2 or pages-articles-multistream.xml.bz2)")
    group.add_argument("--wiki-format", choices=("auto", "xml", "multistream"), default="auto")
    group.add_argument("--wiki-index", type=Path, help="multistream index (defaults to the dump name with -index.txt.bz2)")
    group.add_argument("--streams-per-task", type=_positive_int, default=100, help="multistream: bz2 streams (100 pages each) per Spark task")
    group.add_argument("--max-streams", type=_positive_int, help="multistream dev mode: process only the first N streams")
    group.add_argument("--max-pages", type=_positive_int, help="dev mode: keep only the first N pages")
    group.add_argument("--wiki-partitions", type=int, default=0, help="xml: repartition page records (0 = keep input splits)")
    group.add_argument("--reuse-pages", action="store_true", help="reuse <output-dir>/wiki_pages.parquet from a finished pass over the dump")


def _parser() -> argparse.ArgumentParser:
    from spark_pipeline.session import add_spark_arguments

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    add_spark_arguments(common)
    parser = argparse.ArgumentParser(prog="main.py spark", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    _add_foodcom_arguments(commands.add_parser("foodcom", parents=[common], help="Load, validate and normalize Food.com recipes"))
    _add_wiki_arguments(commands.add_parser("wiki", parents=[common], help="Extract pages, redirects and food articles from a Wikipedia dump"))
    commands.add_parser("join", parents=[common], help="Join recipe ingredients with Wikipedia food articles and write statistics")
    commands.add_parser("dish-join", parents=[common], help="Join recipes with Wikipedia articles about the dish (uses stored Parquet outputs)")
    everything = commands.add_parser("all", parents=[common], help="foodcom + wiki + join + dish-join in one Spark session")
    _add_foodcom_arguments(everything)
    _add_wiki_arguments(everything)
    sample = commands.add_parser("make-multistream", help="Re-pack a small XML dump into multistream .bz2 + index (dev/test data)")
    sample.add_argument("--xml", type=Path, required=True)
    sample.add_argument("--dump", type=Path, required=True)
    sample.add_argument("--index", type=Path, required=True)
    sample.add_argument("--pages-per-stream", type=_positive_int, default=100)
    return parser


def resolve_wiki_input(args: argparse.Namespace) -> Dict[str, Optional[Path]]:
    """Validate the dump paths before Spark starts; never download anything."""
    dump = args.wiki_input
    if not dump.exists():
        raise SystemExit(
            f"Wikipedia dump not found: {dump}\n"
            "Download it manually (e.g. enwiki-YYYYMMDD-pages-articles-multistream.xml.bz2 and "
            "...-multistream-index.txt.bz2 from https://dumps.wikimedia.org/enwiki/) or use the dev sample "
            "tests/fixtures/wiki/enwiki-sample-pages-articles.xml."
        )
    fmt = args.wiki_format
    index = args.wiki_index
    if index is not None and not index.exists():
        raise SystemExit(f"Multistream index not found: {index}")
    is_multistream = dump.name.endswith("multistream.xml.bz2")
    if index is None and is_multistream:
        official = dump.with_name(dump.name.replace("multistream.xml.bz2", "multistream-index.txt.bz2"))
        scanned = args.output_dir / f"{dump.name}.stream-offsets.txt"
        index = official if official.exists() else scanned if scanned.exists() else None
    if fmt == "auto":
        fmt = "multistream" if is_multistream or index is not None else "xml"
    if fmt == "multistream" and index is None:
        # No official index: stream offsets are found by a distributed byte scan of the dump
        # (spark_pipeline.wiki_reader.scan_stream_offsets) and cached here.
        index = args.output_dir / f"{dump.name}.stream-offsets.txt"
        return {"dump": dump, "index": index, "format": fmt, "scan_offsets": True}
    return {"dump": dump, "index": index if fmt == "multistream" else None, "format": fmt, "scan_offsets": False}


def run_foodcom(spark, args: argparse.Namespace) -> Dict:
    from spark_pipeline import foodcom
    from spark_pipeline.reporting import StageTimer, write_json, write_single_tsv

    timer = StageTimer()
    out = args.output_dir
    failures = None
    with timer.stage("load_and_process"):
        if args.source == "tsv":
            if not args.tsv.exists():
                raise SystemExit(f"Food.com TSV not found: {args.tsv}")
            raw = foodcom.read_recipes_tsv(spark, args.tsv, args.recipe_partitions)
            source = str(args.tsv)
        else:
            if not args.raw_html.exists():
                raise SystemExit(f"Raw HTML directory not found: {args.raw_html}")
            raw, failures = foodcom.read_recipes_html(spark, args.raw_html, args.html_pattern, args.recipe_partitions)
            source = f"{args.raw_html}/{args.html_pattern}"
        recipes, ingredients, counts = foodcom.process(spark, raw)
    with timer.stage("write_recipes"):
        recipes.write.mode("overwrite").parquet(str(out / "recipes.parquet"))
    with timer.stage("write_ingredients"):
        ingredients.write.mode("overwrite").parquet(str(out / "recipe_ingredients.parquet"))
    with timer.stage("ingredient_statistics"):
        written = spark.read.parquet(str(out / "recipe_ingredients.parquet"))
        from pyspark.sql import functions as F
        row = written.agg(
            F.count("*").alias("links"),
            F.sum(F.col("ingredient_normalized").isNull().cast("int")).alias("empty"),
            F.countDistinct("ingredient_original").alias("unique_original"),
            F.countDistinct("ingredient_normalized").alias("unique_normalized"),
        ).first()
    if failures is not None:
        counts["extraction_failures"] = failures.count()
        if counts["extraction_failures"]:
            write_single_tsv(failures, out / "foodcom-extraction-failures.tsv")
    stats = {
        "source": args.source,
        "input": source,
        "spark_master": args.master,
        "recipe_partitions": args.recipe_partitions,
        **counts,
        "recipe_ingredient_links": row["links"],
        "links_without_normalized_ingredient": row["empty"],
        "unique_ingredient_lines": row["unique_original"],
        "unique_normalized_ingredients": row["unique_normalized"],
        "timings_seconds": timer.seconds,
    }
    write_json(out / "foodcom-statistics.json", stats)
    return stats


def run_wiki(spark, args: argparse.Namespace) -> Dict:
    from pyspark.sql import functions as F

    from spark_pipeline import wiki_extract, wiki_reader
    from spark_pipeline.reporting import StageTimer, read_json, write_json

    wiki = resolve_wiki_input(args)
    timer = StageTimer()
    out = args.output_dir
    pages_path = out / "wiki_pages.parquet"
    pages_info_path = out / "wiki-pages-run.json"
    streams = None
    if args.reuse_pages and (pages_path / "_SUCCESS").exists():
        # The expensive pass over the dump already finished; only the cheap steps are repeated.
        previous = read_json(pages_info_path)
        streams = previous.get("bz2_streams_processed")
        timer.seconds.update(previous.get("timings_seconds", {}))
    else:
        if wiki.get("scan_offsets"):
            with timer.stage("scan_stream_offsets"):
                wiki_reader.write_offsets(wiki_reader.scan_stream_offsets(spark, wiki["dump"]), wiki["index"])
        with timer.stage("plan_input"):
            if wiki["format"] == "multistream":
                pages, streams = wiki_reader.read_multistream_pages(spark, wiki["dump"], wiki["index"], args.streams_per_task, args.max_streams)
            else:
                pages = wiki_reader.read_xml_pages(spark, wiki["dump"], args.wiki_partitions)
            if args.max_pages:
                pages = pages.limit(args.max_pages)
        # One pass over the dump, materialized on disk: later steps (and reruns after a failure in
        # them, with --reuse-pages) read this compact Parquet instead of decompressing the dump again.
        with timer.stage("read_parse_extract"):
            wiki_extract.compact(wiki_extract.extract_attributes(pages)).write.mode("overwrite").parquet(str(pages_path))
        write_json(pages_info_path, {"input": str(wiki["dump"]), "bz2_streams_processed": streams, "timings_seconds": dict(timer.seconds)})
    # Classification is recomputed from the stored attributes, so rule changes apply with --reuse-pages.
    extracted = wiki_extract.classify(spark.read.parquet(str(pages_path)))
    with timer.stage("page_statistics"):
        is_article = (F.col("ns") == 0)
        row = extracted.agg(
            F.count("*").alias("pages_read"),
            F.sum(F.col("parse_error").isNotNull().cast("int")).alias("parse_errors"),
            F.sum(is_article.cast("int")).alias("namespace_0_pages"),
            F.sum((is_article & F.col("is_redirect")).cast("int")).alias("redirects"),
            F.sum((is_article & ~F.col("is_redirect")).cast("int")).alias("articles"),
            F.sum((is_article & F.col("is_disambiguation")).cast("int")).alias("disambiguation_pages"),
            F.sum((is_article & ~F.col("is_redirect") & F.col("has_categories")).cast("int")).alias("articles_with_categories"),
            F.sum((is_article & F.col("has_short_description")).cast("int")).alias("articles_with_short_description"),
            F.sum((is_article & F.col("has_infobox")).cast("int")).alias("articles_with_infobox"),
            F.sum(F.col("is_food").cast("int")).alias("food_articles"),
            F.sum(F.col("is_candidate").cast("int")).alias("food_candidates_with_text"),
        ).first().asDict()
        # multistream: one Spark task per byte range of --streams-per-task streams
        row["dump_read_tasks"] = -(-streams // args.streams_per_task) if streams else None
    with timer.stage("write_food_articles"):
        wiki_extract.food_articles(extracted, spark.sparkContext.defaultParallelism * 2).write.mode("overwrite").parquet(str(out / "wiki_articles.parquet"))
    with timer.stage("write_redirects"):
        wiki_extract.redirects(extracted).write.mode("overwrite").parquet(str(out / "wiki_redirects.parquet"))
    articles = spark.read.parquet(str(out / "wiki_articles.parquet"))
    coverage = articles.agg(*[
        F.sum(condition.cast("int")).alias(name) for name, condition in {
            "with_food_infobox": F.col("infobox_type").isNotNull(),
            "with_short_description": F.col("short_description").isNotNull(),
            "with_alternate_names": F.size("alternate_names") > 0,
            "with_origin_country": F.col("origin_country").isNotNull(),
            "with_origin_region": F.col("origin_region").isNotNull(),
            "with_food_type": F.col("food_type").isNotNull(),
            "with_main_ingredients": F.size("main_ingredients") > 0,
        }.items()
    ]).first().asDict()
    stats = {
        "input": str(wiki["dump"]),
        "input_bytes": wiki["dump"].stat().st_size,
        "format": wiki["format"],
        "index": str(wiki["index"]) if wiki["index"] else None,
        "index_source": ("byte scan of the dump" if wiki.get("scan_offsets") else "file") if wiki["index"] else None,
        "bz2_streams_processed": streams,
        "streams_per_task": args.streams_per_task if streams is not None else None,
        "max_pages": args.max_pages,
        "spark_master": args.master,
        **row,
        "food_article_attributes": coverage,
        "timings_seconds": timer.seconds,
    }
    write_json(out / "wiki-statistics.json", stats)
    return stats


def run_join(spark, args: argparse.Namespace) -> Dict:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from spark_pipeline import join
    from spark_pipeline.reporting import StageTimer, read_json, write_json, write_single_tsv

    out = args.output_dir
    required = ["recipes.parquet", "recipe_ingredients.parquet", "wiki_articles.parquet", "wiki_redirects.parquet"]
    missing = [name for name in required if not (out / name).exists()]
    if missing:
        raise SystemExit(f"Missing inputs in {out}: {', '.join(missing)}. Run the foodcom and wiki commands first.")
    timer = StageTimer()
    recipes = spark.read.parquet(str(out / "recipes.parquet"))
    ingredients = spark.read.parquet(str(out / "recipe_ingredients.parquet"))
    articles = spark.read.parquet(str(out / "wiki_articles.parquet"))
    redirects = spark.read.parquet(str(out / "wiki_redirects.parquet"))
    with timer.stage("build_lookup"):
        lookup, ambiguous = join.build_lookup(articles, redirects)
        lookup = lookup.persist()
        lookup_size = lookup.count()
    with timer.stage("match_ingredients"):
        mapping = join.match_ingredients(ingredients, lookup).persist()
        mapping.count()
    with timer.stage("join_and_write"):
        join.join_recipes(ingredients, mapping, articles).write.mode("overwrite").parquet(str(out / "joined_ingredients.parquet"))
    joined = spark.read.parquet(str(out / "joined_ingredients.parquet"))
    with timer.stage("statistics"):
        stats = join.join_statistics(joined)
    with timer.stage("reports"):
        report = join.mapping_report(joined).persist()
        write_single_tsv(report, out / "ingredient-wiki-mapping.tsv")
        matched = report.where(F.col("wiki_page_id").isNotNull())
        top_per_type = Window.partitionBy("match_type").orderBy(F.desc("links"), "ingredient_normalized")
        write_single_tsv(
            matched.withColumn("rank_in_type", F.row_number().over(top_per_type)).where("rank_in_type <= 10")
            .orderBy("match_type", "rank_in_type"),
            out / "join-examples.tsv",
        )
        write_single_tsv(
            report.where(F.col("wiki_page_id").isNull()).select("ingredient_normalized", "links", "recipes", "example_original"),
            out / "unmatched-ingredients.tsv",
        )
        write_single_tsv(ambiguous.orderBy("key"), out / "wiki-ambiguous-keys.tsv")
    wiki_stats = read_json(out / "wiki-statistics.json")
    result = {
        "recipes_processed": recipes.count(),
        "wiki_input": wiki_stats.get("input"),
        "wiki_pages_processed": wiki_stats.get("pages_read"),
        "wiki_food_articles": articles.count(),
        "wiki_redirects": redirects.count(),
        "lookup_keys": lookup_size,
        "ambiguous_keys_dropped": ambiguous.count(),
        **stats,
        "timings_seconds": timer.seconds,
    }
    write_json(out / "join-statistics.json", result)
    return result


def run_dish_join(spark, args: argparse.Namespace) -> Dict:
    """Recipe -> Wikipedia dish article, from the stored Parquet outputs (the dump is not reread)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from spark_pipeline import dishes
    from spark_pipeline.reporting import StageTimer, write_json, write_single_tsv

    out = args.output_dir
    required = ["recipes.parquet", "wiki_articles.parquet", "wiki_pages.parquet", "wiki_redirects.parquet"]
    missing = [name for name in required if not (out / name).exists()]
    if missing:
        raise SystemExit(f"Missing inputs in {out}: {', '.join(missing)}. Run the foodcom and wiki commands first.")
    timer = StageTimer()
    recipes = spark.read.parquet(str(out / "recipes.parquet"))
    redirects = spark.read.parquet(str(out / "wiki_redirects.parquet"))
    with timer.stage("dish_articles"):
        # Pages already linked as ingredients by the ingredient join need explicit dish evidence.
        ingredient_pages = None
        if (out / "joined_ingredients.parquet").exists():
            ingredient_pages = spark.read.parquet(str(out / "joined_ingredients.parquet")).where("wiki_page_id IS NOT NULL")
        dishes.dish_articles(
            spark.read.parquet(str(out / "wiki_articles.parquet")), spark.read.parquet(str(out / "wiki_pages.parquet")),
            spark.sparkContext.defaultParallelism * 2, ingredient_pages,
        ).write.mode("overwrite").parquet(str(out / "wiki_dishes.parquet"))
    dish_frame = spark.read.parquet(str(out / "wiki_dishes.parquet"))
    with timer.stage("build_lookup"):
        lookup, ambiguous = dishes.dish_lookup(dish_frame, redirects)
        lookup = lookup.persist()
        lookup_size = lookup.count()
        # Counted here, while the lookup inputs are cached; counting it at the end recomputed the
        # whole lookup and once stalled for over an hour on a single task.
        ambiguous = ambiguous.persist()
        ambiguous_count = ambiguous.count()
    with timer.stage("match_and_write"):
        matches = dishes.match_recipes(recipes, lookup, dish_frame)
        dishes.join_dishes(recipes, matches, dish_frame).write.mode("overwrite").parquet(str(out / "joined_dishes.parquet"))
    joined = spark.read.parquet(str(out / "joined_dishes.parquet")).persist()
    with timer.stage("statistics"):
        stats = dishes.dish_statistics(joined)
    with timer.stage("reports"):
        matched = joined.where(F.col("wiki_page_id").isNotNull())
        per_page = matched.groupBy("match_level", "wiki_page_id", "wiki_title", "wiki_origin_country", "wiki_cuisines").agg(
            F.count("*").alias("recipes"), F.first("recipe_title").alias("example_recipe"),
            F.first("matched_phrase").alias("matched_phrase"), F.first("match_type").alias("match_type"))
        top = Window.partitionBy("match_level").orderBy(F.desc("recipes"), "wiki_title")
        write_single_tsv(per_page.withColumn("rank", F.row_number().over(top)).where("rank <= 25").orderBy("match_level", "rank"),
                         out / "dish-join-examples.tsv")
        write_single_tsv(per_page.orderBy(F.desc("recipes"), "wiki_title"), out / "dish-wiki-mapping.tsv")
        review_columns = ["recipe_id", "recipe_title", "matched_phrase", "match_type", "match_level", "wiki_title",
                          "wiki_short_description", "wiki_origin_country", "wiki_cuisines", "wiki_history_summary"]
        write_single_tsv(matched.orderBy(F.xxhash64("recipe_id")).limit(150).select(*review_columns), out / "dish-review-sample.tsv")
        write_single_tsv(joined.where(F.col("wiki_page_id").isNull()).select("recipe_id", "recipe_title", "foodcom_category", "title_normalized")
                         .orderBy("recipe_title"), out / "dish-unmatched-recipes.tsv")
        write_single_tsv(ambiguous.orderBy("key"), out / "dish-ambiguous-keys.tsv")
    result = {
        "wiki_dish_articles": dish_frame.count(),
        "dish_articles_with_history": dish_frame.where(F.col("history_summary").isNotNull()).count(),
        "lookup_keys": lookup_size,
        "ambiguous_keys_dropped": ambiguous_count,
        **stats,
        "timings_seconds": timer.seconds,
    }
    write_json(out / "dish-join-statistics.json", result)
    return result


def main(argv: List[str]) -> None:
    args = _parser().parse_args(argv)
    if args.command == "make-multistream":
        from spark_pipeline.wiki_reader import write_multistream

        pages = write_multistream(args.xml, args.dump, args.index, args.pages_per_stream)
        print(json.dumps({"pages": pages, "dump": str(args.dump), "index": str(args.index)}, indent=2))
        return
    if args.command in ("wiki", "all"):
        resolve_wiki_input(args)  # fail before starting Spark
    from spark_pipeline.session import build_session, settings_from_args

    spark = build_session(settings_from_args(args))
    try:
        results = {}
        if args.command in ("foodcom", "all"):
            results["foodcom"] = run_foodcom(spark, args)
        if args.command in ("wiki", "all"):
            results["wiki"] = run_wiki(spark, args)
        if args.command in ("join", "all"):
            results["join"] = run_join(spark, args)
        if args.command in ("dish-join", "all"):
            results["dish_join"] = run_dish_join(spark, args)
        print(json.dumps(results, indent=2, ensure_ascii=False))
    finally:
        spark.stop()

"""Benchmark: original JSON inverted index (crawler/indexer.py) vs. the PyLucene index.

Rules:
* the same corpus (data/recipes-live.tsv, 19 990 recipes) and the same TOP-N;
* one-time overheads (JVM start, opening the Lucene index, loading index.json) are measured
  separately from the per-query time;
* warm-up runs are excluded; each query is repeated and mean/median are reported;
* only bag-of-words queries, which the old index supports, enter the direct time comparison.
  Lucene-only query types (Boolean, phrase, fuzzy, ranges, sorting, Wikipedia) are timed in a
  separate table.
"""

import csv
import json
import math
import shutil
import statistics
import tempfile
import time
from pathlib import Path
from typing import Dict, List, Optional, Sequence

from crawler.indexer import InvertedIndex, tokenize

# Bag-of-words queries supported by both implementations (the first eight are the queries of
# the original `compare` command).
COMPARABLE_QUERIES = [
    "chicken pasta", "chocolate cake", "italian tomato mozzarella", "rice chicken", "banana bread",
    "vegetarian soup", "high protein breakfast", "quick pasta dinner", "garlic shrimp", "beef stew",
    "lemon cheesecake", "spicy black bean soup",
]

# Query types only Lucene supports (time measured on the enriched index; not compared).
LUCENE_ONLY_QUERIES = [
    ("boolean_and", "chicken AND rice", []),
    ("boolean_or", "chicken OR beef", []),
    ("boolean_not", "pasta AND NOT cheese", []),
    ("phrase", '"chocolate cake"', []),
    ("fuzzy", "lasanga~2", []),
    ("range_closed", "calories:[200 TO 500]", []),
    ("range_open_ge", "protein:>=30", []),
    ("range_open_le", "prep_time_minutes:<=30", []),
    ("combined", "chicken AND calories:[200 TO 500]", []),
    ("field", "name:chicken", []),
    ("filter_and_sort", "soup", ["total_time_minutes:<=30"]),
    ("wiki_dish_origin", "dish_wiki_origin_country:italy", []),
    ("wiki_ingredient_category", 'ing_wiki_categories:"root vegetables"', []),
    ("wiki_plus_foodcom", 'ingredients:chicken AND dish_wiki_cuisines:mexican', []),
    ("wiki_history_phrase", 'dish_wiki_history:"middle ages"', []),
]
LUCENE_ONLY_SORTS = {"filter_and_sort": ["calories:asc"]}

OLD_INDEX_FIELDS = ["name", "description", "category", "ingredients", "instructions"]


def _stats(samples_ms: Sequence[float]) -> Dict[str, float]:
    return {
        "mean_ms": round(statistics.fmean(samples_ms), 4),
        "median_ms": round(statistics.median(samples_ms), 4),
        "min_ms": round(min(samples_ms), 4),
        "max_ms": round(max(samples_ms), 4),
    }


def _time(function, repeat: int, warmup: int) -> List[float]:
    for _ in range(warmup):
        function()
    samples = []
    for _ in range(repeat):
        started = time.perf_counter()
        function()
        samples.append((time.perf_counter() - started) * 1000)
    return samples


def rank_biased_overlap(a: Sequence[str], b: Sequence[str], p: float = 0.9) -> float:
    """RBO (Webber et al., 2010) truncated at depth len(a) - 1 = identical rankings."""
    depth = max(len(a), len(b))
    if depth == 0:
        return 1.0
    score = 0.0
    seen_a, seen_b = set(), set()
    for d in range(1, depth + 1):
        if d <= len(a):
            seen_a.add(a[d - 1])
        if d <= len(b):
            seen_b.add(b[d - 1])
        score += (p ** (d - 1)) * len(seen_a & seen_b) / d
    return round((1 - p) * score / (1 - p ** depth), 4)


def kendall_tau(a: Sequence[str], b: Sequence[str]) -> Optional[float]:
    common = [x for x in a if x in set(b)]
    if len(common) < 2:
        return None
    pos_b = {x: i for i, x in enumerate(b)}
    concordant = discordant = 0
    for i in range(len(common)):
        for k in range(i + 1, len(common)):
            if pos_b[common[i]] < pos_b[common[k]]:
                concordant += 1
            else:
                discordant += 1
    return round((concordant - discordant) / (concordant + discordant), 4)


def ranking_agreement(old_ids: Sequence[str], new_ids: Sequence[str]) -> Dict[str, object]:
    common = set(old_ids) & set(new_ids)
    union = set(old_ids) | set(new_ids)
    return {
        "overlap": len(common),
        "jaccard": round(len(common) / len(union), 4) if union else 1.0,
        "same_top1": bool(old_ids and new_ids and old_ids[0] == new_ids[0]),
        "kendall_tau_common": kendall_tau(old_ids, new_ids),
        "rbo_p09": rank_biased_overlap(old_ids, new_ids),
    }


def _lucene_ids(searcher, query: str, top: int) -> List[str]:
    top_docs = searcher.run(searcher.parse(query), top)
    return [searcher.stored.document(sd.doc).get("recipe_id") for sd in top_docs.scoreDocs]


def compare_query(old: InvertedIndex, searcher, query: str, top: int = 10, idf: str = "smoothed") -> Dict[str, object]:
    old_hits = old.search(query, idf, top)
    result = searcher.search(query, top)
    old_ids = [h["recipe_id"] for h in old_hits]
    new_ids = [h["recipe_id"] for h in result["hits"]]
    rows = []
    for rank in range(max(len(old_ids), len(new_ids))):
        rows.append({
            "rank": rank + 1,
            "old": f"{old_hits[rank]['recipe_id']} {old_hits[rank]['title']}" if rank < len(old_hits) else None,
            "lucene": f"{result['hits'][rank]['recipe_id']} {result['hits'][rank]['name']}" if rank < len(new_ids) else None,
        })
    return {
        "query": query,
        "old_idf": idf,
        "lucene_query": result["lucene_query"],
        "old_matches": len({d for t in tokenize(query) for d in old.postings.get(t, {})}),
        "lucene_total_hits": result["total_hits"],
        "agreement": ranking_agreement(old_ids, new_ids),
        "ranking": rows,
    }


def _dir_size(path: Path) -> int:
    return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())


def run_benchmark(
    old_index_path: Path,
    tsv: Path,
    lucene_index: Path,
    enriched_index: Optional[Path],
    output_json: Path,
    output_csv: Path,
    repeat: int = 30,
    warmup: int = 5,
    top: int = 10,
    rebuild: bool = True,
    enriched_stats: Optional[Path] = None,
) -> Dict[str, object]:
    from lucene_index import engine
    from lucene_index.cli import build_records
    from lucene_index.schema import DEFAULT_FIELD_BOOSTS

    report: Dict[str, object] = {"settings": {
        "repeat": repeat, "warmup": warmup, "top": top, "corpus": str(tsv),
        "old_index": str(old_index_path), "lucene_index": str(lucene_index),
        "lucene_default_boosts": DEFAULT_FIELD_BOOSTS,
    }}

    # -- one-time overheads -------------------------------------------------------------------
    started = time.perf_counter()
    old = InvertedIndex.load(old_index_path)
    old_load_s = time.perf_counter() - started
    started = time.perf_counter()
    engine.init_jvm()
    jvm_s = time.perf_counter() - started
    import lucene

    searcher = engine.LuceneSearcher(lucene_index)
    uniform = engine.LuceneSearcher(lucene_index, engine.ParserOptions(boosts={f: 1.0 for f in OLD_INDEX_FIELDS}))

    # -- index construction (fresh builds into a temporary directory) --------------------------
    build: Dict[str, object] = {}
    if rebuild:
        temporary = Path(tempfile.mkdtemp(prefix="vi2026-bench-"))
        try:
            started = time.perf_counter()
            fresh = InvertedIndex()
            fresh.build_from_tsv(tsv)
            fresh.save(temporary / "index.json")
            build["old_build_seconds"] = round(time.perf_counter() - started, 3)
            build["old_rebuilt_size_bytes"] = (temporary / "index.json").stat().st_size
            started = time.perf_counter()
            records, _ = build_records(tsv, None, None)
            stats = engine.build_index(records, temporary / "lucene")
            build["lucene_build_seconds"] = round(time.perf_counter() - started, 3)
            build["lucene_build_detail"] = stats
        finally:
            shutil.rmtree(temporary, ignore_errors=True)
    if enriched_stats and enriched_stats.exists():
        enriched = json.loads(enriched_stats.read_text(encoding="utf-8"))
        build["lucene_enriched_build_seconds_incl_loading"] = enriched.get("total_seconds")
        build["lucene_enriched_index_seconds"] = enriched.get("build", {}).get("build_seconds_total")

    enriched_searcher = None
    if enriched_index and enriched_index.exists():
        enriched_searcher = engine.LuceneSearcher(enriched_index)

    report["implementations"] = {
        "old": {
            "documents": len(old.documents),
            "indexed_fields": 1,
            "indexed_fields_note": "name, description, category, ingredients, instructions merged into one bag of words; stored per document: title, url, length",
            "source_fields": OLD_INDEX_FIELDS,
            "vocabulary_size": old.vocabulary_size,
            "index_size_bytes": old_index_path.stat().st_size,
            "load_seconds": round(old_load_s, 3),
            "scoring": "sum over query terms of (1 + ln tf) * idf, smoothed IDF",
        },
        "lucene_foodcom": {
            "documents": searcher.num_docs,
            "indexed_fields": len(searcher.field_names),
            "index_size_bytes": _dir_size(lucene_index),
            "jvm_init_seconds": round(jvm_s, 3),
            "open_seconds": round(searcher.open_seconds, 3),
            "scoring": "BM25Similarity(k1=1.2, b=0.75), per-field, boosted multi-field query",
            "lucene_version": lucene.VERSION,
        },
    }
    if enriched_searcher is not None:
        report["implementations"]["lucene_enriched"] = {
            "documents": enriched_searcher.num_docs,
            "indexed_fields": len(enriched_searcher.field_names),
            "index_size_bytes": _dir_size(enriched_index),
            "open_seconds": round(enriched_searcher.open_seconds, 3),
        }
    report["build"] = build

    # -- comparable queries ----------------------------------------------------------------------
    rows = []
    for query in COMPARABLE_QUERIES:
        old_samples = _time(lambda: old.search(query, "smoothed", top), repeat, warmup)
        lucene_samples = _time(lambda: _lucene_ids(searcher, query, top), repeat, warmup)
        parsed = searcher.parse(query)
        lucene_search_only = _time(lambda: searcher.run(parsed, top), repeat, warmup)
        old_ids = [h["recipe_id"] for h in old.search(query, "smoothed", top)]
        new_ids = _lucene_ids(searcher, query, top)
        uniform_ids = _lucene_ids(uniform, query, top)
        old_std_ids = [h["recipe_id"] for h in old.search(query, "standard", top)]
        agreement = ranking_agreement(old_ids, new_ids)
        agreement_uniform = ranking_agreement(old_ids, uniform_ids)
        titles = {d: old.documents[d]["title"] for d in set(old_ids + new_ids) if d in old.documents}
        rows.append({
            "query": query,
            "old_matching_docs": len({d for t in tokenize(query) for d in old.postings.get(t, {})}),
            "lucene_total_hits": searcher.count(parsed),
            **{f"old_{k}": v for k, v in _stats(old_samples).items()},
            **{f"lucene_{k}": v for k, v in _stats(lucene_samples).items()},
            **{f"lucene_search_only_{k}": v for k, v in _stats(lucene_search_only).items()},
            **{f"boosted_{k}": v for k, v in agreement.items()},
            **{f"uniform_{k}": v for k, v in agreement_uniform.items()},
            "old_smoothed_vs_standard_overlap": len(set(old_ids) & set(old_std_ids)),
            "old_top3": " | ".join(titles.get(d, d) for d in old_ids[:3]),
            "lucene_top3": " | ".join(titles.get(d, d) for d in new_ids[:3]),
            "old_top10_ids": old_ids,
            "lucene_top10_ids": new_ids,
        })
    report["comparable_queries"] = rows

    # -- Lucene-only query types -------------------------------------------------------------------
    target = enriched_searcher or searcher
    only_rows = []
    for kind, query, filters in LUCENE_ONLY_QUERIES:
        if target is searcher and ("wiki" in kind):
            continue
        sorts = [engine.SortSpec.parse(s) for s in LUCENE_ONLY_SORTS.get(kind, [])]
        parsed = target.combine(target.parse(query), filters)
        sort = target.make_sort(sorts)
        samples = _time(lambda: target.run(parsed, top, sort), repeat, warmup)
        first = target.search(query, 3, filters, sorts)
        only_rows.append({
            "type": kind, "query": query, "filters": filters, "sort": [s for s in LUCENE_ONLY_SORTS.get(kind, [])],
            "supported_by_old_index": False, "lucene_query": str(parsed), "total_hits": target.count(parsed),
            **_stats(samples), "top3": [h.get("name") for h in first["hits"]],
        })
    report["lucene_only_queries"] = only_rows

    old_means = [r["old_mean_ms"] for r in rows]
    new_means = [r["lucene_mean_ms"] for r in rows]
    old_medians = [r["old_median_ms"] for r in rows]
    new_medians = [r["lucene_median_ms"] for r in rows]
    report["summary"] = {
        "documents": {"old": len(old.documents), "lucene": searcher.num_docs},
        "indexed_fields": {"old": 1, "lucene_foodcom": len(searcher.field_names),
                           "lucene_enriched": len(enriched_searcher.field_names) if enriched_searcher else None},
        "index_size_bytes": {k: v["index_size_bytes"] for k, v in report["implementations"].items()},
        "build_seconds": {"old": build.get("old_build_seconds"), "lucene_foodcom": build.get("lucene_build_seconds"),
                          "lucene_enriched": build.get("lucene_enriched_build_seconds_incl_loading")},
        "overhead_seconds": {"old_load_index_json": round(old_load_s, 3), "lucene_jvm_init": round(jvm_s, 3),
                             "lucene_open_index": round(searcher.open_seconds, 3)},
        "comparable_queries": len(rows),
        "query_time_ms": {
            "old_mean_of_means": round(statistics.fmean(old_means), 4),
            "lucene_mean_of_means": round(statistics.fmean(new_means), 4),
            "old_median_of_medians": round(statistics.median(old_medians), 4),
            "lucene_median_of_medians": round(statistics.median(new_medians), 4),
            "speedup_mean": round(statistics.fmean(old_means) / statistics.fmean(new_means), 2),
        },
        "relevance_boosted": {
            "mean_overlap_at_10": round(statistics.fmean(r["boosted_overlap"] for r in rows), 2),
            "mean_jaccard": round(statistics.fmean(r["boosted_jaccard"] for r in rows), 4),
            "mean_rbo": round(statistics.fmean(r["boosted_rbo_p09"] for r in rows), 4),
            "same_top1": sum(r["boosted_same_top1"] for r in rows),
        },
        "relevance_uniform_fields": {
            "mean_overlap_at_10": round(statistics.fmean(r["uniform_overlap"] for r in rows), 2),
            "mean_jaccard": round(statistics.fmean(r["uniform_jaccard"] for r in rows), 4),
            "mean_rbo": round(statistics.fmean(r["uniform_rbo_p09"] for r in rows), 4),
            "same_top1": sum(r["uniform_same_top1"] for r in rows),
        },
        "lucene_only_query_types": len(only_rows),
        "lucene_only_mean_ms": round(statistics.fmean(r["mean_ms"] for r in only_rows), 4) if only_rows else None,
    }
    report["supported_query_types"] = {
        "bag_of_words (OR)": {"old": True, "lucene": True},
        "boolean AND/OR/NOT": {"old": False, "lucene": True},
        "phrase": {"old": False, "lucene": True},
        "fuzzy": {"old": False, "lucene": True},
        "wildcard/prefix": {"old": False, "lucene": True},
        "numeric range / exact": {"old": False, "lucene": True},
        "sorting by numeric field": {"old": False, "lucene": True},
        "field-specific": {"old": False, "lucene": True},
        "Wikipedia fields": {"old": False, "lucene": True},
        "choice of IDF variant (smoothed / standard)": {"old": True, "lucene": False},
    }

    output_json.parent.mkdir(parents=True, exist_ok=True)
    output_json.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    columns = [k for k in rows[0] if not k.endswith("_ids")]
    with output_csv.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    only_csv = output_csv.with_name(output_csv.stem.replace("queries", "lucene-only") + ".csv")
    if only_rows:
        with only_csv.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(only_rows[0]))
            writer.writeheader()
            for row in only_rows:
                writer.writerow({k: (json.dumps(v, ensure_ascii=False) if isinstance(v, list) else v) for k, v in row.items()})
    summary_csv = output_csv.with_name("benchmark-summary.csv")
    with summary_csv.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["metric", "old_inverted_index", "lucene_foodcom", "lucene_enriched"])
        s = report["summary"]
        impl = report["implementations"]
        writer.writerow(["documents", s["documents"]["old"], s["documents"]["lucene"], impl.get("lucene_enriched", {}).get("documents")])
        writer.writerow(["indexed_fields", 1, s["indexed_fields"]["lucene_foodcom"], s["indexed_fields"]["lucene_enriched"]])
        writer.writerow(["index_size_bytes", s["index_size_bytes"]["old"], s["index_size_bytes"]["lucene_foodcom"], s["index_size_bytes"].get("lucene_enriched")])
        writer.writerow(["build_seconds", s["build_seconds"]["old"], s["build_seconds"]["lucene_foodcom"], s["build_seconds"]["lucene_enriched"]])
        writer.writerow(["init_overhead_seconds", s["overhead_seconds"]["old_load_index_json"],
                         round(s["overhead_seconds"]["lucene_jvm_init"] + s["overhead_seconds"]["lucene_open_index"], 3), impl.get("lucene_enriched", {}).get("open_seconds")])
        writer.writerow(["query_mean_ms (12 comparable)", s["query_time_ms"]["old_mean_of_means"], s["query_time_ms"]["lucene_mean_of_means"], ""])
        writer.writerow(["query_median_ms (12 comparable)", s["query_time_ms"]["old_median_of_medians"], s["query_time_ms"]["lucene_median_of_medians"], ""])
    report["outputs"] = [str(output_json), str(output_csv), str(only_csv), str(summary_csv)]
    output_json.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    for s_ in (searcher, uniform):
        s_.close()
    if enriched_searcher is not None:
        enriched_searcher.close()
    return report

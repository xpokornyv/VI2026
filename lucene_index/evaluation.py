"""Search evaluation (Consultation 5): TOP-10 of three engines, manual relevance, Precision@k.

Two steps:

1. ``python main.py lucene evaluate`` (Docker, needs the JVM) runs every query against
   * ``old``                  - original JSON inverted index (crawler/indexer.py, smoothed IDF),
   * ``lucene_foodcom``       - PyLucene Food.com index (default fields name^2, ingredients^1.5, ...),
   * ``lucene_enriched_wiki`` - PyLucene enriched index with ``--include-wiki`` (default fields +
     Wikipedia fields with lower boosts),
   with exactly the same query text, and stores rank, recipe_id, name, URL and score.
   Queries that need Lucene syntax (fuzzy, Wikipedia fields, numeric filters) form a separate
   ``special`` set and are run only on the engines that support them.

2. ``python main.py lucene evaluate-score`` (pure Python, also on Windows) reads the results,
   the manually filled Google / Food.com results and the manual relevance judgments and writes
   Precision@5 / Precision@10 and DokuWiki tables.

Nothing is judged automatically: ``judgments.csv`` is a pooled list (one row per query and
document, without the engine name, so judging is blind) whose ``relevant`` column is filled by
hand with 1 / 0. Google and Food.com results are never generated; ``external-results.csv`` is an
empty template.
"""

import csv
import html
import re
import statistics
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

TOP = 10

# Same input text for every engine.
STANDARD_QUERIES = [
    "chicken pasta",
    "chocolate cake",
    "mexican chicken",
    "italian desserts",
    "root vegetable soup",
    "high protein breakfast",
    "lasanga",
]


@dataclass(frozen=True)
class SpecialQuery:
    query_id: str
    intent: str  # the standard query whose information need it expresses with Lucene syntax
    query: str
    engines: Tuple[str, ...]
    filters: Tuple[str, ...] = ()
    note: str = ""


# Evaluated separately: syntax that the old index does not support.
SPECIAL_QUERIES = [
    SpecialQuery("fuzzy_lasagna", "lasanga", "lasanga~2", ("lucene_foodcom", "lucene_enriched"),
                 note="fuzzy, Levenshtein <= 2"),
    SpecialQuery("wiki_mexican_chicken", "mexican chicken", "ingredients:chicken AND dish_wiki_cuisines:mexican",
                 ("lucene_enriched",), note="Food.com field + Wikipedia cuisine of the dish"),
    SpecialQuery("wiki_italian_desserts", "italian desserts", "dish_wiki_course:dessert AND dish_origin:italy",
                 ("lucene_enriched",), note="Wikipedia course + origin of the dish"),
    SpecialQuery("wiki_root_vegetable_soup", "root vegetable soup", 'soup AND ing_wiki_categories:"root vegetables"',
                 ("lucene_enriched",), note="Wikipedia category of an ingredient"),
    SpecialQuery("filter_high_protein_breakfast", "high protein breakfast", "breakfast",
                 ("lucene_foodcom", "lucene_enriched"), filters=("protein:[25 TO 150]",),
                 note="numeric FILTER (g of protein per serving as given by Food.com; >150 g are whole-recipe outliers)"),
]

ENGINE_LABELS = {
    "old": "Starý invertovaný index",
    "lucene_foodcom": "PyLucene Food.com",
    "lucene_enriched_wiki": "PyLucene obohatený (--include-wiki)",
    "lucene_enriched": "PyLucene obohatený",
    "google": "Google",
    "foodcom": "Food.com",
}
STANDARD_ENGINES = ["old", "lucene_foodcom", "lucene_enriched_wiki"]
EXTERNAL_ENGINES = ["google", "foodcom"]

RESULT_COLUMNS = ["query_set", "query_id", "intent", "query", "filters", "engine", "engine_query",
                  "total_hits", "rank", "recipe_id", "name", "url", "score", "doc_key"]
EXTERNAL_COLUMNS = ["query", "engine", "rank", "title", "url", "note"]
JUDGMENT_COLUMNS = ["query", "doc_key", "recipe_id", "title", "url", "relevant", "note"]
TIMING_COLUMNS = ["query_set", "query_id", "query", "engine", "repeat", "warmup", "mean_ms", "median_ms", "min_ms", "max_ms"]
PRECISION_COLUMNS = ["query_set", "query", "engine", "results", "judged_at_5", "relevant_at_5", "p_at_5",
                     "judged_at_10", "relevant_at_10", "p_at_10", "missing_judgments"]

_FOODCOM_RECIPE = re.compile(r"food\.com/recipe/(?:[^/?#]*-)?(\d+)(?:[/?#]|$)", re.I)


# ---------------------------------------------------------------------------------------------
# Pure helpers (no JVM)
# ---------------------------------------------------------------------------------------------

def doc_key(url: str = "", recipe_id: str = "") -> str:
    """One key per document, shared by all engines: Food.com recipe id, else normalized URL."""
    url = (url or "").strip()
    match = _FOODCOM_RECIPE.search(url)
    if match:
        return f"foodcom:{match.group(1)}"
    if recipe_id:
        return f"foodcom:{recipe_id}"
    url = re.sub(r"[?#].*$", "", url).rstrip("/")
    url = re.sub(r"^https?://(www\.)?", "", url, flags=re.I)
    return url.lower()


def query_id(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def _read_csv(path: Path) -> List[Dict[str, str]]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def _write_csv(path: Path, columns: Sequence[str], rows: Iterable[Dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(columns), extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def external_template(queries: Sequence[str] = STANDARD_QUERIES, top: int = TOP) -> List[Dict[str, object]]:
    return [{"query": q, "engine": engine, "rank": rank, "title": "", "url": "", "note": ""}
            for q in queries for engine in EXTERNAL_ENGINES for rank in range(1, top + 1)]


def filled_external(rows: Iterable[Dict[str, str]]) -> List[Dict[str, str]]:
    """Manually entered Google / Food.com results (rows with a URL or a title)."""
    result = []
    for row in rows:
        if not ((row.get("url") or "").strip() or (row.get("title") or "").strip()):
            continue
        result.append({
            "query_set": "standard", "query_id": query_id(row["query"]), "intent": row["query"],
            "query": row["query"], "filters": "", "engine": row["engine"].strip().lower(),
            "engine_query": row["query"], "total_hits": "", "rank": str(int(row["rank"])),
            "recipe_id": "", "name": (row.get("title") or "").strip(), "url": (row.get("url") or "").strip(),
            "score": "", "doc_key": doc_key(row.get("url", "")) or f"title:{row.get('title', '').strip().lower()}",
        })
    return result


def merge_judgments(existing: Iterable[Dict[str, str]], results: Iterable[Dict[str, str]]) -> List[Dict[str, str]]:
    """Pool of (judgment query, document); keeps every value already filled in by hand."""
    pool: Dict[Tuple[str, str], Dict[str, str]] = {}
    for row in existing:
        pool[(row["query"], row["doc_key"])] = {c: row.get(c, "") for c in JUDGMENT_COLUMNS}
    for row in results:
        key = (judgment_query(row), row["doc_key"])
        if key not in pool:
            pool[key] = {"query": key[0], "doc_key": row["doc_key"], "recipe_id": row.get("recipe_id", ""),
                         "title": row.get("name", ""), "url": row.get("url", ""), "relevant": "", "note": ""}
    return sorted(pool.values(), key=lambda r: (r["query"], r["title"].lower(), r["doc_key"]))


def judgment_query(row: Dict[str, str]) -> str:
    """Relevance is judged against the information need, i.e. the standard query text, so a
    document found by a special query is judged once together with the standard results."""
    return row.get("intent") or row["query"]


def parse_relevance(value: str) -> Optional[int]:
    value = (value or "").strip().lower()
    if value in ("1", "y", "yes", "a", "ano", "áno", "r", "x", "true"):
        return 1
    if value in ("0", "n", "no", "nie", "false", "-"):
        return 0
    return None


def precision_rows(results: Iterable[Dict[str, str]], judgments: Iterable[Dict[str, str]]) -> List[Dict[str, object]]:
    labels = {(r["query"], r["doc_key"]): parse_relevance(r.get("relevant", "")) for r in judgments}
    groups: Dict[Tuple[str, str, str], List[Dict[str, str]]] = {}
    for row in results:
        groups.setdefault((row["query_set"], row["query"], row["engine"]), []).append(row)
    rows = []
    for (query_set, query, engine), hits in groups.items():
        hits = sorted(hits, key=lambda r: int(r["rank"]))
        out: Dict[str, object] = {"query_set": query_set, "query": query, "engine": engine, "results": len(hits)}
        missing = 0
        for k in (5, 10):
            top = hits[:k]
            values = [labels.get((judgment_query(h), h["doc_key"])) for h in top]
            judged = sum(v is not None for v in values)
            relevant = sum(v == 1 for v in values)
            out[f"judged_at_{k}"] = judged
            out[f"relevant_at_{k}"] = relevant
            # positions without any result count as non-relevant; unjudged results -> no value
            out[f"p_at_{k}"] = round(relevant / k, 2) if judged == len(top) else ""
            missing = max(missing, len(top) - judged)
        out["missing_judgments"] = missing
        rows.append(out)
    order = {e: i for i, e in enumerate(STANDARD_ENGINES + EXTERNAL_ENGINES + ["lucene_enriched"])}
    return sorted(rows, key=lambda r: (r["query_set"] != "standard", r["query"], order.get(r["engine"], 99)))


def mean_precision(rows: Sequence[Dict[str, object]], query_set: str = "standard") -> Dict[str, Dict[str, object]]:
    """Macro average over the queries that are fully judged for the engine."""
    result: Dict[str, Dict[str, object]] = {}
    for engine in sorted({r["engine"] for r in rows if r["query_set"] == query_set}):
        mine = [r for r in rows if r["query_set"] == query_set and r["engine"] == engine]
        entry: Dict[str, object] = {"queries": len(mine)}
        for k in (5, 10):
            values = [r[f"p_at_{k}"] for r in mine if r[f"p_at_{k}"] != ""]
            entry[f"p_at_{k}"] = round(statistics.fmean(values), 2) if values else ""
            entry[f"judged_queries_at_{k}"] = len(values)
        result[engine] = entry
    return result


# ---------------------------------------------------------------------------------------------
# DokuWiki output
# ---------------------------------------------------------------------------------------------

def _cell(text: object) -> str:
    """DokuWiki table cell text: no line breaks, no cell separators."""
    text = html.unescape(str(text if text is not None else "")).replace("\n", " ")
    return text.replace("|", "/").replace("^", "'").strip()


def _hit_cell(hit: Optional[Dict[str, str]], labels: Dict[Tuple[str, str], Optional[int]], with_score: bool = True) -> str:
    if not hit:
        return " "
    name = _cell(hit.get("name") or hit.get("url"))
    url = (hit.get("url") or "").strip()
    text = f"[[{url}|{name}]]" if url else name
    label = labels.get((judgment_query(hit), hit["doc_key"]))
    mark = {1: "✔ ", 0: "✘ "}.get(label, "")
    score = hit.get("score")
    if with_score and score not in ("", None):
        text += f" ({float(score):.2f})"
    return mark + text


def dokuwiki_tables(results: Sequence[Dict[str, str]], judgments: Sequence[Dict[str, str]],
                    precision: Sequence[Dict[str, object]], timings: Sequence[Dict[str, str]] = ()) -> str:
    labels = {(r["query"], r["doc_key"]): parse_relevance(r.get("relevant", "")) for r in judgments}
    by_key: Dict[Tuple[str, str, str], Dict[int, Dict[str, str]]] = {}
    totals: Dict[Tuple[str, str, str], str] = {}
    meta: Dict[str, Dict[str, str]] = {}
    for row in results:
        key = (row["query_set"], row["query"], row["engine"])
        by_key.setdefault(key, {})[int(row["rank"])] = row
        totals[key] = row.get("total_hits", "")
        meta.setdefault(row["query"], row)
    prec = {(r["query_set"], r["query"], r["engine"]): r for r in precision}
    lines = ["====== Evaluácia vyhľadávania ======", "",
             "Značky: ✔ relevantný, ✘ nerelevantný (ručné hodnotenie v judgments.csv); "
             "číslo v zátvorke = skóre relevancie danej implementácie (nie je porovnateľné medzi implementáciami). "
             "Stĺpce Google a Food.com sa vypĺňajú ručne (external-results.csv).", ""]

    standard = [q for q in STANDARD_QUERIES if any(k[1] == q and k[0] == "standard" for k in by_key)]
    standard += sorted({k[1] for k in by_key if k[0] == "standard"} - set(standard))
    engines = STANDARD_ENGINES + EXTERNAL_ENGINES
    for query in standard:
        lines += [f"===== Dopyt: {query} =====", ""]
        lines.append("^ # ^ " + " ^ ".join(ENGINE_LABELS[e] for e in engines) + " ^")
        for rank in range(1, TOP + 1):
            cells = [_hit_cell(by_key.get(("standard", query, e), {}).get(rank), labels, e not in EXTERNAL_ENGINES)
                     for e in engines]
            lines.append(f"| {rank} | " + " | ".join(cells) + " |")
        lines.append("^ Nájdených ^ " + " ^ ".join(
            _cell(totals.get(("standard", query, e), "")) or " " for e in engines) + " ^")
        for k in (5, 10):
            lines.append(f"^ P@{k} ^ " + " ^ ".join(
                _cell(prec.get(("standard", query, e), {}).get(f"p_at_{k}", "")) or " " for e in engines) + " ^")
        lines.append("")

    special = sorted({(k[1], k[2]) for k in by_key if k[0] == "special"}, key=lambda x: (meta[x[0]].get("query_id"), x[1]))
    if special:
        lines += ["===== Špecifické dopyty (Wikipedia polia, fuzzy, filtre) =====", "",
                  "Vyhodnotené samostatne, lebo pôvodný index takúto syntax nepodporuje. Relevancia sa posudzuje "
                  "voči informačnej potrebe pôvodného dopytu (stĺpec Zámer).", ""]
        for query, engine in special:
            row = meta[query]
            hits = by_key[("special", query, engine)]
            filters = f" + filter ''{row['filters']}''" if row.get("filters") else ""
            lines += [f"==== ''{_cell(query)}''{filters} – {ENGINE_LABELS.get(engine, engine)} ====", "",
                      f"Zámer: //{_cell(row.get('intent'))}//, nájdených: {_cell(totals.get(('special', query, engine)))}", "",
                      "^ # ^ Výsledok ^"]
            for rank in range(1, TOP + 1):
                lines.append(f"| {rank} | {_hit_cell(hits.get(rank), labels)} |")
            p = prec.get(("special", query, engine), {})
            lines += [f"^ P@5 / P@10 ^ {_cell(p.get('p_at_5', '')) or ' '} / {_cell(p.get('p_at_10', '')) or ' '} ^", ""]

    lines += ["===== Precision@5 a Precision@10 =====", "",
              "Prázdna hodnota = niektorý z výsledkov ešte nie je ručne ohodnotený. Ak systém vráti menej ako k "
              "výsledkov, chýbajúce pozície sa počítajú ako nerelevantné.", ""]
    lines.append("^ Dopyt ^ " + " ^ ".join(f"{ENGINE_LABELS[e]} P@5 / P@10" for e in engines) + " ^")
    for query in standard:
        cells = []
        for e in engines:
            p = prec.get(("standard", query, e), {})
            cells.append(f"{_cell(p.get('p_at_5', '')) or '–'} / {_cell(p.get('p_at_10', '')) or '–'}")
        lines.append(f"| {_cell(query)} | " + " | ".join(cells) + " |")
    means = mean_precision(precision)
    lines.append("^ Priemer ^ " + " ^ ".join(
        f"{_cell(means.get(e, {}).get('p_at_5', '')) or '–'} / {_cell(means.get(e, {}).get('p_at_10', '')) or '–'}"
        for e in engines) + " ^")
    lines.append("")

    if timings:
        lines += ["===== Čas vykonania dopytov =====", "",
                  "Priemer z opakovaní po zahrievacích behoch, v jednom procese (JVM a indexy už načítané).", "",
                  "^ Dopyt ^ " + " ^ ".join(f"{ENGINE_LABELS[e]} [ms]" for e in STANDARD_ENGINES) + " ^"]
        t = {(r["query_set"], r["query"], r["engine"]): r for r in timings}
        for query in standard:
            lines.append(f"| {_cell(query)} | " + " | ".join(
                _cell(t.get(("standard", query, e), {}).get("mean_ms", "")) or " " for e in STANDARD_ENGINES) + " |")
        averages = []
        for e in STANDARD_ENGINES:
            values = [float(r["mean_ms"]) for r in timings if r["query_set"] == "standard" and r["engine"] == e]
            averages.append(f"{statistics.fmean(values):.2f}" if values else " ")
        lines.append("^ Priemer ^ " + " ^ ".join(averages) + " ^")
        lines.append("")
    return "\n".join(lines)


def score(out_dir: Path) -> Dict[str, object]:
    """Step 2: pooled judgments + Precision@k + DokuWiki tables (no JVM)."""
    results = _read_csv(out_dir / "results.csv")
    if not results:
        raise SystemExit(f"error: {out_dir / 'results.csv'} not found; run `python main.py lucene evaluate` first")
    external_path = out_dir / "external-results.csv"
    if not external_path.exists():
        _write_csv(external_path, EXTERNAL_COLUMNS, external_template())
    external = filled_external(_read_csv(external_path))
    combined = results + external
    judgments_path = out_dir / "judgments.csv"
    judgments = merge_judgments(_read_csv(judgments_path), combined)
    _write_csv(judgments_path, JUDGMENT_COLUMNS, judgments)
    precision = precision_rows(combined, judgments)
    _write_csv(out_dir / "precision.csv", PRECISION_COLUMNS, precision)
    timings = _read_csv(out_dir / "timings.csv")
    (out_dir / "evaluation-tables.dokuwiki.txt").write_text(
        dokuwiki_tables(combined, judgments, precision, timings), encoding="utf-8")
    judged = sum(parse_relevance(r["relevant"]) is not None for r in judgments)
    return {
        "output_dir": str(out_dir),
        "results": len(results),
        "external_results_filled": len(external),
        "judgments_total": len(judgments),
        "judgments_filled": judged,
        "mean_precision_standard": mean_precision(precision),
        "files": ["results.csv", "timings.csv", "external-results.csv", "judgments.csv", "precision.csv",
                  "evaluation-tables.dokuwiki.txt"],
    }


# ---------------------------------------------------------------------------------------------
# Step 1: run the engines (JVM)
# ---------------------------------------------------------------------------------------------

def _timing(function, repeat: int, warmup: int) -> Dict[str, float]:
    for _ in range(warmup):
        function()
    samples = []
    for _ in range(repeat):
        started = time.perf_counter()
        function()
        samples.append((time.perf_counter() - started) * 1000)
    return {"mean_ms": round(statistics.fmean(samples), 4), "median_ms": round(statistics.median(samples), 4),
            "min_ms": round(min(samples), 4), "max_ms": round(max(samples), 4)}


def run(old_index: Path, foodcom_index: Path, enriched_index: Path, out_dir: Path,
        repeat: int = 20, warmup: int = 3, top: int = TOP) -> Dict[str, object]:
    from crawler.indexer import InvertedIndex, tokenize
    from lucene_index import engine

    engine.init_jvm()
    old = InvertedIndex.load(old_index)
    searchers = {
        "lucene_foodcom": engine.LuceneSearcher(foodcom_index),
        "lucene_enriched_wiki": engine.LuceneSearcher(enriched_index, engine.ParserOptions(include_wiki=True)),
        "lucene_enriched": engine.LuceneSearcher(enriched_index),
    }
    rows: List[Dict[str, object]] = []
    timings: List[Dict[str, object]] = []

    def lucene_rows(query_set, qid, intent, query, filters, name, searcher):
        result = searcher.search(query, top, list(filters))
        for hit in result["hits"]:
            rows.append({"query_set": query_set, "query_id": qid, "intent": intent, "query": query,
                         "filters": " ; ".join(filters), "engine": name, "engine_query": result["lucene_query"],
                         "total_hits": result["total_hits"], "rank": hit["rank"], "recipe_id": hit["recipe_id"],
                         "name": hit.get("name", ""), "url": hit.get("source_url", ""), "score": hit["score"],
                         "doc_key": doc_key(hit.get("source_url", ""), hit["recipe_id"])})
        parsed = searcher.combine(searcher.parse(query), list(filters))

        def timed():
            top_docs = searcher.run(parsed, top)
            return [searcher.stored.document(sd.doc).get("recipe_id") for sd in top_docs.scoreDocs]

        timings.append({"query_set": query_set, "query_id": qid, "query": query, "engine": name,
                        "repeat": repeat, "warmup": warmup, **_timing(timed, repeat, warmup)})

    for query in STANDARD_QUERIES:
        qid = query_id(query)
        hits = old.search(query, "smoothed", top)
        total = len({d for t in tokenize(query) for d in old.postings.get(t, {})})
        for rank, hit in enumerate(hits, 1):
            rows.append({"query_set": "standard", "query_id": qid, "intent": query, "query": query, "filters": "",
                         "engine": "old", "engine_query": "smoothed IDF, OR over terms", "total_hits": total,
                         "rank": rank, "recipe_id": hit["recipe_id"], "name": html.unescape(hit["title"]),
                         "url": hit["source_url"], "score": round(hit["score"], 4),
                         "doc_key": doc_key(hit["source_url"], hit["recipe_id"])})
        timings.append({"query_set": "standard", "query_id": qid, "query": query, "engine": "old",
                        "repeat": repeat, "warmup": warmup,
                        **_timing(lambda: old.search(query, "smoothed", top), repeat, warmup)})
        for name in ("lucene_foodcom", "lucene_enriched_wiki"):
            lucene_rows("standard", qid, query, query, (), name, searchers[name])

    for special in SPECIAL_QUERIES:
        for name in special.engines:
            lucene_rows("special", special.query_id, special.intent, special.query, special.filters, name, searchers[name])

    for searcher in searchers.values():
        searcher.close()
    _write_csv(out_dir / "results.csv", RESULT_COLUMNS, rows)
    _write_csv(out_dir / "timings.csv", TIMING_COLUMNS, timings)
    summary = score(out_dir)
    standard_means = {}
    for name in STANDARD_ENGINES:
        values = [t["mean_ms"] for t in timings if t["query_set"] == "standard" and t["engine"] == name]
        standard_means[name] = round(statistics.fmean(values), 4)
    summary["mean_query_ms_standard"] = standard_means
    summary["settings"] = {"top": top, "repeat": repeat, "warmup": warmup, "old_index": str(old_index),
                           "foodcom_index": str(foodcom_index), "enriched_index": str(enriched_index)}
    return summary

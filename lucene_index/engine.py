"""PyLucene engine: JVM start, index creation, index opening, query parsing and search.

Every recipe is exactly one Lucene document keyed by ``recipe_id`` (written with
``IndexWriter.updateDocument``), scored with ``BM25Similarity``. Queries are parsed by
Lucene's flexible ``StandardQueryParser`` configured with:

* multi-field default search over the Food.com text fields (with boosts),
* ``PointsConfig`` for every numeric field, so ``calories:[200 TO 500]``, ``protein:>=30``,
  ``servings:4`` become ``IntPoint``/``DoublePoint`` range/exact queries,
* a per-field analyzer: StandardTokenizer + lower-casing for text, whole-value lower-casing
  for keyword fields.
"""

import json
import os
import re
import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

import lucene

from lucene_index.querytext import QuerySyntaxError, check_fields, normalize_query_text
from lucene_index.schema import (
    ALL_FIELDS, DEFAULT_FIELD_BOOSTS, DOUBLE_FIELDS, EXACT_COPIES, FIELDS_BY_NAME, INT_FIELDS,
    KEYWORD_FIELDS, NUMERIC_FIELDS, POINT_FIELDS, SEARCHABLE_FIELDS, WIKI_DEFAULT_BOOSTS,
)

_VM = None


def init_jvm(maxheap: str = "2g"):
    """Start the JVM once per process (PyLucene requirement) and attach the current thread."""
    global _VM
    if _VM is None:
        _VM = lucene.initVM(vmargs=["-Djava.awt.headless=true"], maxheap=maxheap)
    else:
        _VM.attachCurrentThread()
    return _VM


def _imports():
    """Java classes are importable only after initVM()."""
    init_jvm()
    from java.lang import Double as JDouble, Float as JFloat, Integer as JInteger, Long
    from java.nio.file import Paths
    from java.text import NumberFormat
    from java.util import HashMap, Locale
    from org.apache.lucene.analysis.custom import CustomAnalyzer
    from org.apache.lucene.analysis.miscellaneous import PerFieldAnalyzerWrapper
    from org.apache.lucene.analysis.standard import StandardAnalyzer
    from org.apache.lucene.document import (
        Document, DoubleDocValuesField, DoublePoint, Field, IntPoint, NumericDocValuesField,
        StoredField, StringField, TextField,
    )
    from org.apache.lucene.index import DirectoryReader, FieldInfos, IndexWriter, IndexWriterConfig, Term
    from org.apache.lucene.queryparser.flexible.standard import StandardQueryParser
    from org.apache.lucene.queryparser.flexible.standard.config import PointsConfig, StandardQueryConfigHandler
    from org.apache.lucene.search import (
        BooleanClause, BooleanQuery, IndexSearcher, MatchAllDocsQuery, Sort, SortField,
    )
    from org.apache.lucene.search.similarities import BM25Similarity
    from org.apache.lucene.store import FSDirectory

    return locals()


# ---------------------------------------------------------------------------------------------
# Analyzers
# ---------------------------------------------------------------------------------------------

POSITION_INCREMENT_GAP = 100  # phrases must not match across two values of a multi-valued field


def build_analyzer():
    """Per-field analyzer used both for indexing and for parsing queries.

    Text fields: StandardTokenizer + LowerCaseFilter - exactly the chain of Lucene's
    StandardAnalyzer (which has no stop words by default) - plus a position increment gap, so
    the phrase "chicken breast" cannot match the end of one ingredient line and the start of
    the next. Keyword fields: the whole value as one lower-cased token.
    """
    j = _imports()
    try:
        text = (
            j["CustomAnalyzer"].builder()
            .withTokenizer("standard", j["HashMap"]())
            .addTokenFilter("lowercase", j["HashMap"]())
            .withPositionIncrementGap(POSITION_INCREMENT_GAP)
            .build()
        )
        keyword = (
            j["CustomAnalyzer"].builder()
            .withTokenizer("keyword", j["HashMap"]())
            .addTokenFilter("lowercase", j["HashMap"]())
            .build()
        )
    except lucene.JavaError:  # pragma: no cover - SPI lookup failure fallback
        text = j["StandardAnalyzer"]()
        keyword = None
    per_field = j["HashMap"]()
    if keyword is not None:
        for name in KEYWORD_FIELDS:
            per_field.put(name, keyword)
    return j["PerFieldAnalyzerWrapper"](text, per_field)


def bm25():
    return _imports()["BM25Similarity"]()  # k1 = 1.2, b = 0.75 (Lucene defaults)


# ---------------------------------------------------------------------------------------------
# Indexing
# ---------------------------------------------------------------------------------------------

def _values(value) -> List[object]:
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return [v for v in value if v is not None and v != ""]
    if value == "":
        return []
    return [value]


def build_document(record: Dict[str, object]):
    """One recipe record (see sources.normalize_recipe / enrich_record) -> Lucene Document."""
    j = _imports()
    Field = j["Field"]
    doc = j["Document"]()
    for spec in ALL_FIELDS:
        source_value = record.get(EXACT_COPIES.get(spec.name, spec.name))
        if spec.kind == "int" or spec.kind == "double":
            value = record.get(spec.name)
            if value is None:
                continue  # missing value: no point, no doc value -> not matched by ranges, sorted last
            if spec.kind == "int":
                number = int(value)
                doc.add(j["IntPoint"](spec.name, [number]))
                doc.add(j["NumericDocValuesField"](spec.name, number))
                doc.add(j["StoredField"](spec.name, number))
            else:
                number = float(value)
                doc.add(j["DoublePoint"](spec.name, [number]))
                doc.add(j["DoubleDocValuesField"](spec.name, number))
                doc.add(j["StoredField"](spec.name, number))
            continue
        if spec.kind == "stored":
            for value in _values(source_value):
                text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
                doc.add(j["StoredField"](spec.name, text))
            continue
        if spec.name == "ing_wiki_json":
            continue
        for value in _values(source_value):
            text = str(value)
            if spec.kind in ("id", "keyword"):
                doc.add(j["StringField"](spec.name, text if spec.kind == "id" else text.lower(), Field.Store.YES))
            else:
                doc.add(j["TextField"](spec.name, text, Field.Store.YES if spec.store else Field.Store.NO))
    if record.get("ing_wiki_json"):
        doc.add(j["StoredField"]("ing_wiki_json", json.dumps(record["ing_wiki_json"], ensure_ascii=False)))
    return doc


def _dir_size(path: Path) -> int:
    return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())


def build_index(
    records: Iterable[Dict[str, object]],
    index_dir: Path,
    metadata: Optional[Dict[str, str]] = None,
    force_merge: bool = True,
    ram_buffer_mb: float = 256.0,
) -> Dict[str, object]:
    """Create a new index in a temporary directory and atomically swap it into ``index_dir``."""
    j = _imports()
    index_dir = Path(index_dir)
    temporary = index_dir.with_name(index_dir.name + ".building")
    if temporary.exists():
        shutil.rmtree(temporary)
    temporary.mkdir(parents=True)
    started = time.monotonic()
    config = j["IndexWriterConfig"](build_analyzer())
    config.setSimilarity(bm25())
    config.setOpenMode(j["IndexWriterConfig"].OpenMode.CREATE)
    config.setRAMBufferSizeMB(ram_buffer_mb)
    directory = j["FSDirectory"].open(j["Paths"].get(str(temporary.resolve())))
    writer = j["IndexWriter"](directory, config)
    added = 0
    try:
        for record in records:
            # updateDocument = delete-by-term + add: a recipe_id can never produce two documents.
            writer.updateDocument(j["Term"]("recipe_id", str(record["recipe_id"])), build_document(record))
            added += 1
        add_seconds = time.monotonic() - started
        commit_data = j["HashMap"]()
        for key, value in (metadata or {}).items():
            commit_data.put(str(key), str(value))
        commit_data.put("created_unix", str(int(time.time())))
        writer.setLiveCommitData(commit_data.entrySet())
        writer.commit()
        if force_merge:
            writer.forceMerge(1)
            writer.commit()
    finally:
        writer.close()
        directory.close()
    total_seconds = time.monotonic() - started
    if index_dir.exists():
        old = index_dir.with_name(index_dir.name + ".old")
        if old.exists():
            shutil.rmtree(old)
        os.replace(index_dir, old)
        os.replace(temporary, index_dir)
        shutil.rmtree(old)
    else:
        index_dir.parent.mkdir(parents=True, exist_ok=True)
        os.replace(temporary, index_dir)
    return {
        "documents_added": added,
        "index_dir": str(index_dir),
        "index_size_bytes": _dir_size(index_dir),
        "add_documents_seconds": round(add_seconds, 3),
        "build_seconds_total": round(total_seconds, 3),
        "force_merge": force_merge,
    }


# ---------------------------------------------------------------------------------------------
# Query parsing
# ---------------------------------------------------------------------------------------------

@dataclass
class ParserOptions:
    default_operator: str = "OR"  # OR | AND
    include_wiki: bool = False
    boosts: Optional[Dict[str, float]] = None  # overrides the default field boosts


def make_parser(options: ParserOptions = ParserOptions()):
    j = _imports()
    parser = j["StandardQueryParser"](build_analyzer())
    boosts = dict(options.boosts or DEFAULT_FIELD_BOOSTS)
    if options.include_wiki:
        for name, boost in WIKI_DEFAULT_BOOSTS.items():
            boosts.setdefault(name, boost)
    # setMultiFields(CharSequence[]) cannot be called through JCC (no arrays of interfaces);
    # the generic config setter takes Object, and a Java String[] is a CharSequence[].
    parser.getQueryConfigHandler().set(
        j["StandardQueryConfigHandler"].ConfigurationKeys.MULTI_FIELDS, lucene.JArray("string")(list(boosts))
    )
    boost_map = j["HashMap"]()
    for name, boost in boosts.items():
        boost_map.put(name, j["JFloat"](float(boost)))
    parser.setFieldsBoost(boost_map)
    number_format = j["NumberFormat"].getNumberInstance(j["Locale"].ROOT)
    number_format.setGroupingUsed(False)
    points = j["HashMap"]()
    for name in INT_FIELDS:
        points.put(name, j["PointsConfig"](number_format, j["JInteger"].class_))
    for name in DOUBLE_FIELDS:
        points.put(name, j["PointsConfig"](number_format, j["JDouble"].class_))
    parser.setPointsConfigMap(points)
    operator = j["StandardQueryConfigHandler"].Operator
    parser.setDefaultOperator(operator.AND if options.default_operator.upper() == "AND" else operator.OR)
    parser.setAllowLeadingWildcard(False)
    return parser


def parse_query(query: str, parser=None, options: ParserOptions = ParserOptions(), available_fields=None):
    """CLI query string -> Lucene Query. Raises QuerySyntaxError with a readable message."""
    text = normalize_query_text(query)
    check_fields(text, available_fields)
    parser = parser or make_parser(options)
    try:
        # No default field: unqualified terms are expanded over MULTI_FIELDS with their boosts.
        return parser.parse(text, None)
    except lucene.JavaError as error:
        message = str(error.getJavaException().getMessage()) if hasattr(error, "getJavaException") else str(error)
        raise QuerySyntaxError(f"Cannot parse query {query!r}: {message.splitlines()[0] if message else error}") from None


# ---------------------------------------------------------------------------------------------
# Searching
# ---------------------------------------------------------------------------------------------

DISPLAY_FIELDS = ["recipe_id", "name", "source_url", "category"]


@dataclass
class SortSpec:
    field: str
    descending: bool = False

    @classmethod
    def parse(cls, text: str) -> "SortSpec":
        name, _, direction = text.partition(":")
        name = name.strip()
        if name not in POINT_FIELDS:
            raise QuerySyntaxError(f"Cannot sort by {name!r}; sortable fields: {', '.join(POINT_FIELDS)}")
        direction = (direction or "asc").strip().lower()
        if direction not in ("asc", "desc"):
            raise QuerySyntaxError(f"Sort direction must be asc or desc, not {direction!r}")
        return cls(name, direction == "desc")


class LuceneSearcher:
    """Opens an existing on-disk index once and runs many queries against it."""

    def __init__(self, index_dir: Path, parser_options: ParserOptions = ParserOptions()):
        j = _imports()
        self._j = j
        index_dir = Path(index_dir)
        if not (index_dir.exists() and any(index_dir.glob("segments_*"))):
            raise FileNotFoundError(f"No Lucene index in {index_dir}; build it with `python main.py lucene build`")
        started = time.perf_counter()
        self.index_dir = index_dir
        self.directory = j["FSDirectory"].open(j["Paths"].get(str(index_dir.resolve())))
        self.reader = j["DirectoryReader"].open(self.directory)
        self.searcher = j["IndexSearcher"](self.reader)
        self.searcher.setSimilarity(bm25())
        self.stored = self.reader.storedFields()
        self.field_names = [info.name for info in j["FieldInfos"].getMergedFieldInfos(self.reader).iterator()]
        self.parser_options = parser_options
        self.parser = make_parser(parser_options)
        self.open_seconds = time.perf_counter() - started

    # -- metadata ------------------------------------------------------------------------------
    @property
    def num_docs(self) -> int:
        return self.reader.numDocs()

    def commit_data(self) -> Dict[str, str]:
        data = self.reader.getIndexCommit().getUserData()
        return {str(k): str(data.get(k)) for k in data.keySet()}

    # -- queries -------------------------------------------------------------------------------
    def parse(self, query: str):
        available = set(SEARCHABLE_FIELDS)
        return parse_query(query, self.parser, self.parser_options, available)

    def combine(self, query, filters: Sequence[str] = ()):
        """Main query (scored, MUST) + filter queries (FILTER: restrict, do not change scores)."""
        if not filters:
            return query
        j = self._j
        builder = j["BooleanQuery"].Builder()
        builder.add(query, j["BooleanClause"].Occur.MUST)
        for text in filters:
            builder.add(self.parse(text), j["BooleanClause"].Occur.FILTER)
        return builder.build()

    def make_sort(self, sorts: Sequence[SortSpec]):
        if not sorts:
            return None
        j = self._j
        fields = []
        for spec in sorts:
            # IntPoint fields are 4-byte points: the comparator must be INT (LONG fails).
            kind = j["SortField"].Type.INT if spec.field in INT_FIELDS else j["SortField"].Type.DOUBLE
            sort_field = j["SortField"](spec.field, kind, spec.descending)
            # Documents without a value always go last, whatever the direction.
            if spec.field in INT_FIELDS:
                missing = j["JInteger"](j["JInteger"].MIN_VALUE if spec.descending else j["JInteger"].MAX_VALUE)
            else:
                missing = j["JDouble"](float("-inf") if spec.descending else float("inf"))
            sort_field.setMissingValue(missing)
            fields.append(sort_field)
        fields.append(j["SortField"].FIELD_SCORE)
        return j["Sort"](fields)

    def run(self, query, top: int = 10, sort=None):
        """Execute an already parsed query; returns Lucene TopDocs (timed by the benchmark)."""
        if sort is None:
            return self.searcher.search(query, top)
        return self.searcher.search(query, top, sort, True)

    def count(self, query) -> int:
        return self.searcher.count(query)

    def document(self, doc_id: int) -> Dict[str, object]:
        doc = self.stored.document(doc_id)
        result: Dict[str, object] = {}
        for field in doc.getFields():
            name = field.name()
            number = field.numericValue()
            value = number.doubleValue() if number is not None else field.stringValue()
            if number is not None and name in INT_FIELDS:
                value = int(number.longValue())
            if name == "ing_wiki_json":
                value = json.loads(value)
            spec = FIELDS_BY_NAME.get(name)
            if spec is not None and spec.multi:
                result.setdefault(name, []).append(value)
            else:
                result[name] = value
        return result

    def search(
        self,
        query: str,
        top: int = 10,
        filters: Sequence[str] = (),
        sorts: Sequence[SortSpec] = (),
        fields: Optional[Sequence[str]] = None,
        explain: bool = False,
    ) -> Dict[str, object]:
        parsed = self.combine(self.parse(query), filters)
        sort = self.make_sort(sorts)
        started = time.perf_counter()
        top_docs = self.run(parsed, top, sort)
        search_ms = (time.perf_counter() - started) * 1000
        hits = []
        for rank, score_doc in enumerate(top_docs.scoreDocs, 1):
            stored = self.document(score_doc.doc)
            hit = {"rank": rank, "score": round(float(score_doc.score), 4)}
            for name in DISPLAY_FIELDS:
                if name in stored:
                    hit[name] = stored[name]
            for name in sorts:
                hit[name.field] = stored.get(name.field)
            if fields:
                for name in fields:
                    hit[name] = stored.get(name)
            if "dish_wiki_title" in stored and not fields:
                hit["dish_wiki_title"] = stored["dish_wiki_title"]
            if explain:
                hit["explain"] = str(self.searcher.explain(parsed, score_doc.doc))
            hits.append(hit)
        return {
            "query": query,
            "filters": list(filters),
            "sort": [f"{s.field}:{'desc' if s.descending else 'asc'}" for s in sorts],
            "lucene_query": str(parsed),
            "total_hits": self.count(parsed),
            "search_ms": round(search_ms, 3),
            "hits": hits,
        }

    def close(self) -> None:
        self.reader.close()
        self.directory.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def index_info(index_dir: Path) -> Dict[str, object]:
    with LuceneSearcher(index_dir) as searcher:
        return {
            "index_dir": str(index_dir),
            "documents": searcher.num_docs,
            "fields_in_index": len(searcher.field_names),
            "field_names": sorted(searcher.field_names),
            "index_size_bytes": _dir_size(Path(index_dir)),
            "commit_data": searcher.commit_data(),
            "lucene_version": lucene.VERSION,
        }

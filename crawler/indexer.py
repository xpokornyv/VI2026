import csv
import json
import math
import re
import os
import tempfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Dict, Iterable, List


TOKEN_RE = re.compile(r"[^\W_]+", re.UNICODE)
IDF_METHODS = ("smoothed", "standard")


def tokenize(text: str) -> List[str]:
    return TOKEN_RE.findall(text.lower())


def _field_text(row: Dict[str, str]) -> str:
    values = [row.get("name", ""), row.get("description", ""), row.get("category", "")]
    for field in ("ingredients", "instructions"):
        try:
            values.extend(json.loads(row.get(field, "[]") or "[]"))
        except json.JSONDecodeError:
            pass
    return " ".join(values)


def _explain_differences(term_stats: Dict[str, Dict[str, object]], differences: List[Dict[str, object]]) -> str:
    if not term_stats:
        return "No query term occurs in the index, so both methods return no results."
    weights = "; ".join(
        f"{term}: df={stats['df']}, smoothed={stats['idf']['smoothed']:.4f}, standard={stats['idf']['standard']:.4f} "
        f"(standard keeps {stats['standard_to_smoothed_ratio']:.1%})"
        for term, stats in term_stats.items()
    )
    text = (
        f"IDF per term - {weights}. Smoothed IDF is approximately standard IDF + 1, and that constant "
        "flattens the gap between common and rare terms; standard IDF therefore gives rarer terms "
        "relatively more weight. "
    )
    if not differences:
        ratios = [stats["standard_to_smoothed_ratio"] for stats in term_stats.values()]
        return text + (
            f"Here the per-term ratios are close ({min(ratios):.1%}-{max(ratios):.1%}), so every score "
            "shrinks by almost the same factor and the TOP list keeps the same order."
        )
    commonest = max(term_stats, key=lambda term: term_stats[term]["df"])
    movers = "; ".join(
        f"{item['recipe_id']} ({item['smoothed_rank'] or 'not in top'} -> {item['standard_rank'] or 'not in top'}, tf={item['tf']})"
        for item in differences
    )
    return text + (
        f"'{commonest}' is the most common term and loses the most weight, so documents whose score depends "
        f"more on '{commonest}' drop, while documents with more matches of the rarer terms rise. "
        f"Changed positions: {movers}."
    )


class InvertedIndex:
    def __init__(self) -> None:
        self.documents: Dict[str, Dict[str, object]] = {}
        self.postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def add(self, row: Dict[str, str]) -> None:
        doc_id = (row.get("recipe_id") or "").strip()
        source_url = (row.get("source_url") or "").strip()
        if not doc_id or not source_url:
            return
        counts = Counter(tokenize(_field_text(row)))
        self.documents[doc_id] = {"title": row.get("name", ""), "url": source_url, "length": sum(counts.values())}
        for term, frequency in counts.items():
            self.postings[term][doc_id] = frequency

    def build_from_tsv(self, path: Path) -> None:
        with path.open(encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle, delimiter="\t"):
                if row.get("recipe_id"):
                    self.add(row)

    @property
    def vocabulary_size(self) -> int:
        return len(self.postings)

    @property
    def total_term_occurrences(self) -> int:
        return sum(sum(posting.values()) for posting in self.postings.values())

    def idf(self, term: str, method: str) -> float:
        n = len(self.documents)
        df = len(self.postings.get(term, {}))
        if method == "smoothed":
            return math.log((n + 1) / (df + 1)) + 1
        if method == "standard":
            # Terms absent from the index have no defined IDF; they contribute nothing.
            return math.log(n / df) if df else 0.0
        raise ValueError(f"Unknown IDF method: {method}")

    def search(self, query: str, method: str = "smoothed", top: int = 10) -> List[Dict[str, object]]:
        if method not in IDF_METHODS:
            raise ValueError(f"Unknown IDF method: {method}")
        scores = defaultdict(float)
        for term in tokenize(query):
            if term not in self.postings:
                continue
            for doc_id, frequency in self.postings[term].items():
                scores[doc_id] += (1 + math.log(frequency)) * self.idf(term, method)
        results = [
            {"recipe_id": doc_id, "title": self.documents[doc_id]["title"], "source_url": self.documents[doc_id]["url"], "score": score}
            for doc_id, score in scores.items()
        ]
        return sorted(results, key=lambda item: (-item["score"], item["recipe_id"]))[:top]

    def compare_idf_methods(self, query: str, top: int = 10) -> Dict[str, object]:
        """Rank `query` with every IDF method and explain where the rankings diverge."""
        terms = [term for term in dict.fromkeys(tokenize(query)) if term in self.postings]
        term_stats = {}
        for term in terms:
            idf = {method: self.idf(term, method) for method in IDF_METHODS}
            term_stats[term] = {
                "df": len(self.postings[term]),
                "idf": idf,
                "standard_to_smoothed_ratio": idf["standard"] / idf["smoothed"],
            }
        rankings = {}
        for method in IDF_METHODS:
            rankings[method] = [
                {"rank": rank, **item, "tf": {term: self.postings[term].get(item["recipe_id"], 0) for term in terms}}
                for rank, item in enumerate(self.search(query, method, top), 1)
            ]
        ranks = {method: {item["recipe_id"]: item["rank"] for item in rankings[method]} for method in IDF_METHODS}
        rows = {item["recipe_id"]: item for method in IDF_METHODS for item in rankings[method]}
        differences = []
        for doc_id in sorted(rows, key=lambda d: (ranks["smoothed"].get(d, top + 1), ranks["standard"].get(d, top + 1), d)):
            smoothed_rank, standard_rank = ranks["smoothed"].get(doc_id), ranks["standard"].get(doc_id)
            if smoothed_rank == standard_rank:
                continue
            differences.append({
                "recipe_id": doc_id,
                "title": rows[doc_id]["title"],
                "smoothed_rank": smoothed_rank,
                "standard_rank": standard_rank,
                "rank_change": smoothed_rank - standard_rank if smoothed_rank and standard_rank else None,
                "tf": rows[doc_id]["tf"],
            })
        return {
            "query": query,
            "documents": len(self.documents),
            "terms": term_stats,
            "rankings": rankings,
            "identical_ranking": not differences,
            "rank_differences": differences,
            "explanation": _explain_differences(term_stats, differences),
        }

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps({"documents": self.documents, "postings": self.postings}, ensure_ascii=False)
        handle, temporary = tempfile.mkstemp(prefix=f"{path.name}.", suffix=".tmp", dir=path.parent)
        try:
            with os.fdopen(handle, "w", encoding="utf-8") as output:
                output.write(payload)
                output.flush()
                os.fsync(output.fileno())
            os.replace(temporary, path)
        except Exception:
            if os.path.exists(temporary):
                os.unlink(temporary)
            raise

    @classmethod
    def load(cls, path: Path) -> "InvertedIndex":
        data = json.loads(path.read_text(encoding="utf-8"))
        index = cls()
        index.documents = data["documents"]
        index.postings = defaultdict(dict, data["postings"])
        return index

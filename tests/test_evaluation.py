"""Evaluation helpers (no JVM): document keys, pooled judgments, Precision@k, DokuWiki output."""

import csv
import tempfile
import unittest
from pathlib import Path

from lucene_index import evaluation as ev


def _hit(engine, rank, rid, query="chicken pasta", query_set="standard", intent=None):
    url = f"https://www.food.com/recipe/some-recipe-{rid}"
    return {"query_set": query_set, "query_id": ev.query_id(query), "intent": intent or query, "query": query,
            "filters": "", "engine": engine, "engine_query": query, "total_hits": "100", "rank": str(rank),
            "recipe_id": str(rid), "name": f"Recipe {rid}", "url": url, "score": "1.5",
            "doc_key": ev.doc_key(url, str(rid))}


class DocKeyTests(unittest.TestCase):
    def test_foodcom_urls_share_the_recipe_id(self):
        self.assertEqual(ev.doc_key("https://www.food.com/recipe/angel-chicken-pasta-62012"), "foodcom:62012")
        self.assertEqual(ev.doc_key("http://food.com/recipe/angel-chicken-pasta-62012/?ref=x#a"), "foodcom:62012")
        self.assertEqual(ev.doc_key("", "62012"), "foodcom:62012")

    def test_other_urls_are_normalized(self):
        self.assertEqual(ev.doc_key("https://www.Example.com/Recipe/Cake/?utm=1"), "example.com/recipe/cake")


class JudgmentTests(unittest.TestCase):
    def test_pool_is_deduplicated_across_engines_and_keeps_manual_labels(self):
        results = [_hit("old", 1, 1), _hit("lucene_foodcom", 1, 1), _hit("lucene_foodcom", 2, 2)]
        pool = ev.merge_judgments([], results)
        self.assertEqual(len(pool), 2)
        self.assertNotIn("engine", pool[0])  # blind judging
        pool[0]["relevant"] = "1"
        again = ev.merge_judgments(pool, results + [_hit("old", 2, 3)])
        self.assertEqual(len(again), 3)
        self.assertEqual({r["doc_key"]: r["relevant"] for r in again}["foodcom:1"], "1")

    def test_special_queries_are_judged_under_their_intent(self):
        special = _hit("lucene_enriched", 1, 7, query="lasanga~2", query_set="special", intent="lasanga")
        pool = ev.merge_judgments([], [special])
        self.assertEqual(pool[0]["query"], "lasanga")

    def test_relevance_values(self):
        self.assertEqual(ev.parse_relevance("1"), 1)
        self.assertEqual(ev.parse_relevance(" áno "), 1)
        self.assertEqual(ev.parse_relevance("0"), 0)
        self.assertIsNone(ev.parse_relevance(""))
        self.assertIsNone(ev.parse_relevance("?"))


class PrecisionTests(unittest.TestCase):
    def test_precision_needs_complete_judgments(self):
        results = [_hit("old", rank, rank) for rank in range(1, 11)]
        judgments = ev.merge_judgments([], results)
        rows = ev.precision_rows(results, judgments)
        self.assertEqual(rows[0]["p_at_5"], "")
        self.assertEqual(rows[0]["missing_judgments"], 10)
        for row in judgments:
            row["relevant"] = "1" if int(row["recipe_id"]) in (1, 2, 3, 6) else "0"
        row = ev.precision_rows(results, judgments)[0]
        self.assertEqual(row["p_at_5"], 0.6)
        self.assertEqual(row["p_at_10"], 0.4)
        self.assertEqual(row["missing_judgments"], 0)

    def test_missing_positions_count_as_not_relevant(self):
        results = [_hit("old", 1, 1, query="lasanga")]
        judgments = ev.merge_judgments([], results)
        judgments[0]["relevant"] = "1"
        row = ev.precision_rows(results, judgments)[0]
        self.assertEqual(row["p_at_5"], 0.2)
        self.assertEqual(row["p_at_10"], 0.1)

    def test_mean_uses_only_fully_judged_queries(self):
        rows = [{"query_set": "standard", "query": "a", "engine": "old", "p_at_5": 0.4, "p_at_10": 0.2},
                {"query_set": "standard", "query": "b", "engine": "old", "p_at_5": "", "p_at_10": ""}]
        mean = ev.mean_precision(rows)["old"]
        self.assertEqual(mean["p_at_5"], 0.4)
        self.assertEqual(mean["judged_queries_at_5"], 1)


class ExternalAndOutputTests(unittest.TestCase):
    def test_template_is_empty_and_only_filled_rows_are_used(self):
        template = ev.external_template(["chicken pasta"])
        self.assertEqual(len(template), 20)
        self.assertEqual(ev.filled_external(template), [])
        template[0].update(title="Angel Chicken Pasta", url="https://www.food.com/recipe/angel-chicken-pasta-62012")
        filled = ev.filled_external(template)
        self.assertEqual(len(filled), 1)
        self.assertEqual(filled[0]["engine"], "google")
        self.assertEqual(filled[0]["doc_key"], "foodcom:62012")

    def test_dokuwiki_cells_are_escaped(self):
        results = [_hit("old", 1, 1)]
        results[0]["name"] = "A | B &amp; C"
        judgments = ev.merge_judgments([], results)
        text = ev.dokuwiki_tables(results, judgments, ev.precision_rows(results, judgments))
        self.assertIn("A / B & C", text)
        self.assertIn("^ # ^ Starý invertovaný index", text)

    def test_score_round_trip_preserves_judgments(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            results = [_hit("old", rank, rank) for rank in range(1, 6)]
            with (out / "results.csv").open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=ev.RESULT_COLUMNS)
                writer.writeheader()
                writer.writerows(results)
            ev.score(out)
            self.assertTrue((out / "external-results.csv").exists())
            rows = ev._read_csv(out / "judgments.csv")
            for row in rows:
                row["relevant"] = "1"
            ev._write_csv(out / "judgments.csv", ev.JUDGMENT_COLUMNS, rows)
            summary = ev.score(out)
            self.assertEqual(summary["judgments_filled"], 5)
            self.assertEqual(summary["mean_precision_standard"]["old"]["p_at_5"], 1.0)
            self.assertIn("✔", (out / "evaluation-tables.dokuwiki.txt").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()

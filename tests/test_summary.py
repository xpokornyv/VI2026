import tempfile
import unittest
import logging
from pathlib import Path
from unittest.mock import patch

from config import CrawlerConfig
from main import crawl


class SummaryTests(unittest.TestCase):
    def test_download_parse_and_store_counts_are_distinct(self):
        class FakeFetcher:
            session = object()

            def fetch(self, url, request_guard):
                request_guard(url)
                return "<html>"

        class FakeRobots:
            def can_fetch(self, url):
                return True

            def crawl_delay(self, url):
                return 0

        class FakeStorage:
            def __init__(self, path):
                self.path = path

            def write(self, records):
                Path(self.path).write_text("stored", encoding="utf-8")

        with tempfile.TemporaryDirectory() as directory:
            config = CrawlerConfig(
                output_path=Path(directory) / "recipes.tsv",
                samples_dir=Path(directory) / "samples",
                log_path=Path(directory) / "crawler.log",
                checkpoint_path=Path(directory) / "checkpoint.json",
                raw_html_dir=Path(directory) / "raw_html",
                delay_seconds=0,
            )
            with patch("main.HTTPFetcher", return_value=FakeFetcher()), \
                    patch("main.RobotsPolicy", return_value=FakeRobots()), \
                    patch("main.TSVStorage", FakeStorage), \
                    patch("main.parse_recipe_html", side_effect=[
                        {"recipe_id": "1", "source_url": "https://example.test/1", "name": "One"},
                        ValueError("missing Recipe JSON-LD"),
                    ]), \
                    patch("main.time.sleep"):
                summary = crawl(
                    ["https://example.test/1", "https://example.test/2"],
                    config,
                )
            logging.shutdown()

        self.assertEqual(summary.successful_downloads, 2)
        self.assertEqual(summary.successful_parses, 1)
        self.assertEqual(summary.stored_records, 1)
        self.assertEqual(summary.parsing_failures, 1)

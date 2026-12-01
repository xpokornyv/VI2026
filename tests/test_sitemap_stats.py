import gzip
import logging
import unittest
from unittest.mock import patch

from crawler.sitemap_stats import count_sitemap_urls


class FakeFetcher:
    def __init__(self, payloads):
        self.payloads = payloads
        self.calls = []

    def fetch_bytes(self, url, request_guard):
        request_guard(url)
        self.calls.append(url)
        payload = self.payloads[url]
        if isinstance(payload, Exception):
            raise payload
        return payload


class FakeRobots:
    def can_fetch(self, url):
        return True

    def crawl_delay(self, url):
        return 0


def xml(content):
    return content.encode("utf-8")


class SitemapStatsTests(unittest.TestCase):
    def test_counts_duplicates_and_normalizes_recipe_urls(self):
        index = xml(
            '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            "<sitemap><loc>https://www.food.com/sitemap-1.xml</loc></sitemap>"
            "</sitemapindex>"
        )
        child = gzip.compress(xml(
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            "<url><loc>https://www.food.com/recipe/a-1#reviews</loc></url>"
            "<url><loc>HTTPS://WWW.FOOD.COM:443/recipe/a-1</loc></url>"
            "<url><loc>https://www.food.com/about</loc></url>"
            "</urlset>"
        ))
        fetcher = FakeFetcher({
            "https://www.food.com/sitemap.xml": index,
            "https://www.food.com/sitemap-1.xml": child,
        })
        with patch("crawler.sitemap_stats.time.sleep"):
            stats = count_sitemap_urls(fetcher, FakeRobots(), 0, logging.getLogger("test"))
        self.assertEqual(stats["total_recipe_url_occurrences"], 2)
        self.assertEqual(stats["unique_normalized_recipe_urls"], 1)
        self.assertEqual(stats["duplicate_recipe_url_occurrences"], 1)
        self.assertEqual(stats["non_recipe_urls"], 1)
        self.assertTrue(stats["complete"])

    def test_failed_child_makes_result_incomplete(self):
        index = xml(
            '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            "<sitemap><loc>https://www.food.com/good.xml</loc></sitemap>"
            "<sitemap><loc>https://www.food.com/bad.xml</loc></sitemap>"
            "</sitemapindex>"
        )
        child = xml(
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            "<url><loc>https://www.food.com/recipe/good-1</loc></url>"
            "</urlset>"
        )
        fetcher = FakeFetcher({
            "https://www.food.com/sitemap.xml": index,
            "https://www.food.com/good.xml": child,
            "https://www.food.com/bad.xml": ValueError("invalid XML"),
        })
        with patch("crawler.sitemap_stats.time.sleep"):
            stats = count_sitemap_urls(fetcher, FakeRobots(), 0, logging.getLogger("test"))
        self.assertEqual(stats["child_sitemap_files_found"], 2)
        self.assertEqual(stats["child_sitemap_files_processed"], 1)
        self.assertEqual(stats["child_sitemap_files_failed_or_skipped"], 1)
        self.assertFalse(stats["complete"])
        self.assertEqual(stats["unique_normalized_recipe_urls"], 1)


if __name__ == "__main__":
    unittest.main()

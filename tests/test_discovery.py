import gzip
import unittest
import xml.etree.ElementTree as ET
from unittest.mock import Mock, patch

from crawler.discovery import _locations, discover_recipe_urls


class DiscoveryTests(unittest.TestCase):
    def test_first_child_sitemap_uses_robots_delay(self):
        class FakeFetcher:
            def __init__(self):
                self.urls = []

            def fetch(self, url, request_guard):
                request_guard(url)
                self.urls.append(url)
                return '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><sitemap><loc>https://www.food.com/sitemap-1.xml.gz</loc></sitemap></sitemapindex>'

            def fetch_bytes(self, url, request_guard):
                request_guard(url)
                self.urls.append(url)
                xml = b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>https://www.food.com/recipe/a-1</loc></url></urlset>'
                return gzip.compress(xml)

        class FakeRobots:
            def can_fetch(self, url):
                return True

            def crawl_delay(self, url):
                return 7

        fetcher = FakeFetcher()
        with patch("crawler.discovery.time.sleep") as sleep:
            urls = discover_recipe_urls(fetcher, FakeRobots(), 1, 3, Mock())
        self.assertEqual(urls, ["https://www.food.com/recipe/a-1"])
        self.assertEqual(sleep.call_count, 2)
        sleep.assert_any_call(7)

    def test_gzip_sitemap_locations(self):
        xml = b"""<?xml version="1.0"?>
        <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
          <url><loc>https://www.food.com/recipe/example-1</loc></url>
          <url><loc>https://www.food.com/about</loc></url>
        </urlset>"""
        self.assertEqual(
            _locations(gzip.compress(xml)),
            ["https://www.food.com/recipe/example-1", "https://www.food.com/about"],
        )

    def test_invalid_sitemap_is_reported_as_parse_error(self):
        with self.assertRaises(ET.ParseError):
            _locations(b"not xml")


if __name__ == "__main__":
    unittest.main()

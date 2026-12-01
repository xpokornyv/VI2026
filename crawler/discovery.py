import logging
import gzip
import time
import xml.etree.ElementTree as ET
from typing import List
from urllib.parse import urlsplit

from crawler.fetcher import HTTPFetcher
from crawler.robots import RobotsPolicy
from crawler.url_manager import normalize_url


SITEMAP_URL = "https://www.food.com/sitemap.xml"
SITEMAP_NS = {"sm": "http://www.sitemaps.org/schemas/sitemap/0.9"}


def _locations(xml_data) -> List[str]:
    if isinstance(xml_data, bytes) and xml_data[:2] == b"\x1f\x8b":
        xml_data = gzip.decompress(xml_data)
    root = ET.fromstring(xml_data)
    return [location.text.strip() for location in root.findall(".//sm:loc", SITEMAP_NS) if location.text and location.text.strip()]


def discover_recipe_urls(
    fetcher: HTTPFetcher,
    robots: RobotsPolicy,
    max_urls: int,
    delay_seconds: float,
    logger: logging.Logger,
    sitemap_url: str = SITEMAP_URL,
) -> List[str]:
    """Read the advertised sitemap index and return permitted /recipe/ URLs."""
    if max_urls < 0:
        return []
    unlimited = max_urls == 0
    def request_guard(url: str) -> None:
        if not robots.can_fetch(url):
            raise PermissionError(f"robots.txt disallows request: {url}")
        time.sleep(max(delay_seconds, robots.crawl_delay(url) or 0))

    sitemap_index = _locations(fetcher.fetch(sitemap_url, request_guard=request_guard))
    discovered: List[str] = []
    seen = set()
    for child_sitemap in sitemap_index:
        if not unlimited and len(discovered) >= max_urls:
            break
        try:
            locations = _locations(fetcher.fetch_bytes(child_sitemap, request_guard=request_guard))
        except (ET.ParseError, ValueError) as exc:
            logger.error("Could not parse sitemap %s: %s", child_sitemap, exc)
            continue
        for candidate in locations:
            parsed = urlsplit(candidate)
            if (parsed.hostname or "").lower() != "www.food.com" or not parsed.path.startswith("/recipe/"):
                continue
            normalized = normalize_url(candidate)
            if normalized not in seen:
                seen.add(normalized)
                discovered.append(normalized)
                if not unlimited and len(discovered) >= max_urls:
                    break
    logger.info("Discovered %d permitted recipe URL(s) from %s", len(discovered), sitemap_url)
    return discovered

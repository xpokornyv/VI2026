import logging
import time
import xml.etree.ElementTree as ET
from typing import Dict, List, Set
from urllib.parse import urlsplit

from crawler.discovery import SITEMAP_URL, _locations
from crawler.fetcher import FetchError, HTTPFetcher
from crawler.robots import RobotsPolicy
from crawler.url_manager import normalize_url


def estimate_full_crawl(unique_urls: int) -> Dict[str, Dict[str, float]]:
    estimates = {}
    for delay in (1, 2, 3, 5, 10):
        estimates[f"{delay}s_delay"] = {
            "seconds": unique_urls * delay,
            "minutes": unique_urls * delay / 60,
        }
        estimates[f"{delay}s_delay_plus_0.5s_http"] = {
            "seconds": unique_urls * (delay + 0.5),
            "minutes": unique_urls * (delay + 0.5) / 60,
        }
    return estimates


def count_sitemap_urls(
    fetcher: HTTPFetcher,
    robots: RobotsPolicy,
    delay_seconds: float,
    logger: logging.Logger,
    sitemap_url: str = SITEMAP_URL,
) -> Dict[str, object]:
    started = time.monotonic()
    total_download_size = 0
    failed_sitemaps: List[str] = []
    unique_urls: Set[str] = set()
    recipe_occurrences = 0
    non_recipe_urls = 0

    def request_guard(url: str) -> None:
        if not robots.can_fetch(url):
            raise PermissionError(f"robots.txt disallows request: {url}")
        time.sleep(max(delay_seconds, robots.crawl_delay(url) or 0))

    index_data = fetcher.fetch_bytes(sitemap_url, request_guard=request_guard)
    total_download_size += len(index_data)
    child_sitemaps = _locations(index_data)

    for child_sitemap in child_sitemaps:
        try:
            data = fetcher.fetch_bytes(child_sitemap, request_guard=request_guard)
            total_download_size += len(data)
            locations = _locations(data)
        except (FetchError, PermissionError, ValueError, ET.ParseError, OSError) as exc:
            failed_sitemaps.append(child_sitemap)
            logger.error("Could not process sitemap %s: %s", child_sitemap, exc)
            continue
        for candidate in locations:
            parsed = urlsplit(candidate)
            if (parsed.hostname or "").lower() != "www.food.com" or not parsed.path.startswith("/recipe/"):
                non_recipe_urls += 1
                continue
            recipe_occurrences += 1
            unique_urls.add(normalize_url(candidate))

    unique_count = len(unique_urls)
    result = {
        "child_sitemap_files_found": len(child_sitemaps),
        "child_sitemap_files_processed": len(child_sitemaps) - len(failed_sitemaps),
        "child_sitemap_files_failed_or_skipped": len(failed_sitemaps),
        "failed_or_skipped_sitemap_urls": failed_sitemaps,
        "total_recipe_url_occurrences": recipe_occurrences,
        "unique_normalized_recipe_urls": unique_count,
        "duplicate_recipe_url_occurrences": recipe_occurrences - unique_count,
        "non_recipe_urls": non_recipe_urls,
        "total_sitemap_download_size_bytes": total_download_size,
        "total_execution_time_seconds": time.monotonic() - started,
        "complete": not failed_sitemaps,
        "full_recipe_crawl_duration_estimates": estimate_full_crawl(unique_count),
    }
    return result

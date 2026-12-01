import argparse
import json
import logging
import sys
import time
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import List

from config import CrawlerConfig
from crawler.discovery import discover_recipe_urls
from crawler.fetcher import FetchError, HTTPFetcher
from crawler.parser import parse_recipe_html
from crawler.robots import RobotsPolicy
from crawler.storage import TSVStorage
from crawler.sitemap_stats import count_sitemap_urls
from crawler.dataset import Checkpoint, DatasetStats, IncrementalTSVStore, RawHTMLStore
from crawler.indexer import IDF_METHODS, InvertedIndex
from crawler.regex_extractor import regex_examples
from crawler.token_stats import count_tiktoken
from crawler.reextract import process_saved_html
from crawler.url_manager import URLManager
from crawler.validation import validate_record


@dataclass
class CrawlSummary:
    urls_discovered: int = 0
    discovered_url_list: List[str] = field(default_factory=list)
    urls_attempted: int = 0
    attempted_url_list: List[str] = field(default_factory=list)
    successful_downloads: int = 0
    successful_url_list: List[str] = field(default_factory=list)
    successful_parses: int = 0
    parsed_url_list: List[str] = field(default_factory=list)
    stored_records: int = 0
    failed_downloads: int = 0
    failed_url_list: List[str] = field(default_factory=list)
    parsing_failures: int = 0
    parsing_failure_url_list: List[str] = field(default_factory=list)
    duplicate_records: int = 0
    total_tsv_records: int = 0
    tsv_size_bytes: int = 0
    sample_size_bytes_current_run: int = 0
    total_data_size_bytes_current_run: int = 0
    downloaded_response_body_bytes: int = 0
    raw_html_size_bytes: int = 0
    crawl_duration_seconds: float = 0.0


def non_negative_float(value: str) -> float:
    parsed = float(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("delay must be non-negative")
    return parsed


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("max-recipes must be at least 1")
    return parsed


def read_seeds(path: Path) -> List[str]:
    return [line.strip() for line in path.read_text(encoding="utf-8").splitlines() if line.strip() and not line.startswith("#")]


def configure_logging(path: Path) -> logging.Logger:
    path.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", handlers=[logging.StreamHandler(), logging.FileHandler(path, encoding="utf-8")])
    return logging.getLogger("recipe-crawler")


def crawl(
    seeds: List[str],
    config: CrawlerConfig,
    discovered_count: int = 0,
    target_size_mb: float = 0,
    max_recipes: int = 0,
    resume: bool = False,
) -> CrawlSummary:
    logger = configure_logging(config.log_path)
    fetcher = HTTPFetcher(config, logger)
    robots = RobotsPolicy(fetcher.session, config.user_agent, config.robots_timeout_seconds, logger)
    manager = URLManager(seeds)
    raw_store = RawHTMLStore(config.raw_html_dir)
    checkpoint = Checkpoint(config.checkpoint_path)
    tsv_store = IncrementalTSVStore(config.output_path)
    completed_urls = checkpoint.load() if resume else set()
    downloaded_unique_urls = set(tsv_store.seen_urls) | completed_urls
    previous_stats = checkpoint.load_stats() if resume else DatasetStats()
    started = time.monotonic()
    target_bytes = int(target_size_mb * 1_000_000) if target_size_mb else 0
    summary = CrawlSummary(
        urls_discovered=discovered_count or len(seeds),
        discovered_url_list=list(seeds),
        successful_downloads=previous_stats.successful_recipe_downloads,
        failed_downloads=previous_stats.failed_downloads,
        successful_parses=previous_stats.successful_extractions,
        parsing_failures=previous_stats.failed_extractions,
        duplicate_records=previous_stats.duplicate_records,
        downloaded_response_body_bytes=previous_stats.downloaded_response_body_bytes,
        raw_html_size_bytes=previous_stats.raw_html_size_bytes,
    )

    def save_checkpoint() -> None:
        checkpoint.save(completed_urls, DatasetStats(
            discovered_unique_urls=summary.urls_discovered,
            attempted_recipe_downloads=summary.urls_attempted,
            successful_recipe_downloads=summary.successful_downloads,
            failed_downloads=summary.failed_downloads,
            successful_extractions=summary.successful_parses,
            failed_extractions=summary.parsing_failures,
            duplicate_records=summary.duplicate_records,
            downloaded_response_body_bytes=summary.downloaded_response_body_bytes,
            raw_html_size_bytes=summary.raw_html_size_bytes,
            extracted_tsv_size_bytes=tsv_store.size(),
            stored_recipe_records=len(tsv_store.seen_ids),
            crawl_duration_seconds=time.monotonic() - started,
        ))

    while len(manager):
        url = manager.pop()
        if not url:
            break
        if url in completed_urls or url in downloaded_unique_urls:
            continue
        if max_recipes and len(downloaded_unique_urls) >= max_recipes:
            break
        summary.urls_attempted += 1
        summary.attempted_url_list.append(url)
        try:
            def request_guard(request_url: str) -> None:
                if not robots.can_fetch(request_url):
                    raise PermissionError(f"robots.txt disallows request: {request_url}")
                time.sleep(max(config.delay_seconds, robots.crawl_delay(request_url) or 0))

            html = fetcher.fetch(url, request_guard=request_guard)
            summary.successful_downloads += 1
            summary.successful_url_list.append(url)
            response_bytes = len(html.encode("utf-8"))
            summary.downloaded_response_body_bytes += response_bytes
            raw_size, created = raw_store.save(url, html)
            if created:
                summary.raw_html_size_bytes += raw_size
            downloaded_unique_urls.add(url)
            completed_urls.add(url)
            save_checkpoint()
            record = validate_record(parse_recipe_html(html, url, logger))
            summary.successful_parses += 1
            summary.parsed_url_list.append(url)
            if not tsv_store.append(record):
                summary.duplicate_records += 1
            else:
                summary.stored_records += 1
            save_checkpoint()
            if max_recipes and len(downloaded_unique_urls) >= max_recipes:
                break
            if target_bytes and summary.downloaded_response_body_bytes >= target_bytes:
                break
        except PermissionError as exc:
            summary.failed_downloads += 1
            summary.failed_url_list.append(url)
            logger.error("Could not process %s: %s", url, exc)
            save_checkpoint()
        except FetchError as exc:
            summary.failed_downloads += 1
            summary.failed_url_list.append(url)
            logger.error("Could not process %s: %s", url, exc)
            save_checkpoint()
        except ValueError as exc:
            summary.parsing_failures += 1
            summary.parsing_failure_url_list.append(url)
            logger.error("Could not process %s: %s", url, exc)
            save_checkpoint()
    summary.total_tsv_records = len(tsv_store.seen_ids)
    summary.stored_records = len(tsv_store.seen_ids)
    summary.tsv_size_bytes = config.output_path.stat().st_size if config.output_path.exists() else 0
    summary.crawl_duration_seconds = time.monotonic() - started
    summary.total_data_size_bytes_current_run = summary.tsv_size_bytes + summary.raw_html_size_bytes
    logger.info("Stored %d recipe record(s) in %s", summary.stored_records, config.output_path)
    return summary


def run_index_command(argv: List[str]) -> None:
    parser = argparse.ArgumentParser(prog="main.py index")
    parser.add_argument("tsv", type=Path)
    parser.add_argument("--output", type=Path, default=Path("data/index.json"))
    args = parser.parse_args(argv)
    index = InvertedIndex()
    started = time.monotonic()
    index.build_from_tsv(args.tsv)
    index.save(args.output)
    print(json.dumps({
        "documents": len(index.documents),
        "vocabulary_size": index.vocabulary_size,
        "total_term_occurrences": index.total_term_occurrences,
        "index_size_bytes": args.output.stat().st_size,
        "construction_time_seconds": time.monotonic() - started,
        "output": str(args.output),
    }, indent=2))


def run_search_command(argv: List[str]) -> None:
    parser = argparse.ArgumentParser(prog="main.py search")
    parser.add_argument("query")
    parser.add_argument("--index", type=Path, default=Path("data/index.json"))
    parser.add_argument("--idf", choices=IDF_METHODS, default="smoothed", help="IDF weighting: smoothed = ln((N+1)/(df+1))+1, standard = ln(N/df)")
    parser.add_argument("--top", type=positive_int, default=10)
    args = parser.parse_args(argv)
    index = InvertedIndex.load(args.index)
    print(json.dumps(index.search(args.query, args.idf, args.top), ensure_ascii=False, indent=2))


def run_token_command(argv: List[str]) -> None:
    parser = argparse.ArgumentParser(prog="main.py tokens")
    parser.add_argument("tsv", type=Path)
    parser.add_argument("--encoding", default="cl100k_base")
    parser.add_argument("--output", type=Path, default=Path("data/token-stats.json"))
    args = parser.parse_args(argv)
    result = count_tiktoken(args.tsv, args.encoding)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))


def run_compare_command(argv: List[str]) -> None:
    parser = argparse.ArgumentParser(prog="main.py compare")
    parser.add_argument("index", type=Path)
    parser.add_argument("--output", type=Path, default=Path("data/search-comparison.json"))
    parser.add_argument("--top", type=positive_int, default=10)
    parser.add_argument("--query", action="append", dest="queries", help="Query to compare (repeatable); defaults to the eight standard queries")
    args = parser.parse_args(argv)
    queries = args.queries or (
        "chicken pasta", "chocolate cake", "italian tomato mozzarella",
        "rice chicken", "banana bread", "vegetarian soup",
        "high protein breakfast", "quick pasta dinner",
    )
    index = InvertedIndex.load(args.index)
    result = {query: index.compare_idf_methods(query, args.top) for query in queries}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "reextract":
        parser = argparse.ArgumentParser(prog="main.py reextract")
        parser.add_argument("--raw-root", type=Path, default=Path("data/raw_html"))
        parser.add_argument("--input", type=Path, default=Path("data/recipes-live.tsv"))
        parser.add_argument("--output", type=Path, default=Path("data/recipes-live-regex.tsv"))
        parser.add_argument("--report", type=Path, default=Path("data/regex-reextract-report.json"))
        parser.add_argument("--backup", type=Path, default=Path("data/recipes-live.tsv.pre-regex"))
        args = parser.parse_args(sys.argv[2:])
        report = process_saved_html(
            args.raw_root, args.input, args.output, args.report, args.backup
        )
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return
    if len(sys.argv) > 1 and sys.argv[1] == "index":
        run_index_command(sys.argv[2:])
        return
    if len(sys.argv) > 1 and sys.argv[1] == "spark":
        # Imported lazily: PySpark is only required for the Spark pipeline.
        from spark_pipeline.cli import main as run_spark_command
        run_spark_command(sys.argv[2:])
        return
    if len(sys.argv) > 1 and sys.argv[1] == "lucene":
        # Imported lazily: PyLucene is only required for the Lucene index (Consultation 4).
        from lucene_index.cli import main as run_lucene_command
        run_lucene_command(sys.argv[2:])
        return
    if len(sys.argv) > 1 and sys.argv[1] == "search":
        run_search_command(sys.argv[2:])
        return
    if len(sys.argv) > 1 and sys.argv[1] == "tokens":
        run_token_command(sys.argv[2:])
        return
    if len(sys.argv) > 1 and sys.argv[1] == "compare":
        run_compare_command(sys.argv[2:])
        return
    parser = argparse.ArgumentParser(description="Single-worker Food.com JSON-LD recipe crawler")
    parser.add_argument("--seeds", type=Path, default=Path("seeds/urls.txt"))
    parser.add_argument("--output", type=Path, default=Path("data/recipes.tsv"))
    parser.add_argument("--delay", type=non_negative_float, default=3.0)
    parser.add_argument("--discover", action="store_true", help="Discover permitted recipe URLs from Food.com's advertised sitemap")
    parser.add_argument("--max-recipes", type=positive_int, default=10)
    parser.add_argument("--target-size-mb", type=non_negative_float, default=0)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--raw-html-dir", type=Path, default=Path("data/raw_html"))
    parser.add_argument("--summary", type=Path, default=Path("data/crawl-summary.json"))
    parser.add_argument("--count-sitemap", action="store_true", help="Count recipe URLs in all advertised sitemaps without fetching recipes")
    parser.add_argument("--sitemap-stats", type=Path, default=Path("data/sitemap-stats.json"))
    args = parser.parse_args()
    if args.count_sitemap and args.discover:
        parser.error("--count-sitemap cannot be combined with --discover")
    config = CrawlerConfig(output_path=args.output, delay_seconds=args.delay, raw_html_dir=args.raw_html_dir)
    logger = configure_logging(config.log_path)
    if args.count_sitemap:
        fetcher = HTTPFetcher(config, logger)
        robots = RobotsPolicy(fetcher.session, config.user_agent, config.robots_timeout_seconds, logger)
        try:
            stats = count_sitemap_urls(fetcher, robots, config.delay_seconds, logger)
            stats["robots_policy"] = robots.policy_summary("https://www.food.com/sitemap.xml")
            stats["observed_http_behavior"] = {
                "recipe_pages_requested": False,
                "single_worker": True,
                "automatic_redirects": False,
            }
        except (FetchError, PermissionError, ValueError, ET.ParseError, OSError) as exc:
            logger.error("Sitemap statistics failed: %s", exc)
            stats = {
                "complete": False,
                "error": str(exc),
                "recipe_pages_requested": False,
            }
        args.sitemap_stats.parent.mkdir(parents=True, exist_ok=True)
        args.sitemap_stats.write_text(json.dumps(stats, indent=2), encoding="utf-8")
        print(json.dumps(stats, indent=2))
        return
    seeds = read_seeds(args.seeds)
    if args.discover:
        fetcher = HTTPFetcher(config, logger)
        robots = RobotsPolicy(fetcher.session, config.user_agent, config.robots_timeout_seconds, logger)
        try:
            # Discover the full permitted URL pool so failed pages do not prevent
            # the successful-download target from being reached on resume.
            seeds = discover_recipe_urls(fetcher, robots, 0, config.delay_seconds, logger)
        except (FetchError, PermissionError, ValueError) as exc:
            logger.error("Discovery failed; using manual seed file: %s", exc)
    summary = crawl(
        seeds,
        config,
        discovered_count=len(seeds),
        target_size_mb=args.target_size_mb,
        max_recipes=args.max_recipes,
        resume=args.resume,
    )
    args.summary.parent.mkdir(parents=True, exist_ok=True)
    args.summary.write_text(json.dumps(asdict(summary), indent=2), encoding="utf-8")
    print(json.dumps(asdict(summary), indent=2))


if __name__ == "__main__":
    main()

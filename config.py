from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class CrawlerConfig:
    timeout_seconds: float = 10.0
    delay_seconds: float = 0.5
    max_retries: int = 3
    backoff_factor: float = 2.0
    max_redirects: int = 5
    user_agent: str = "FIIT-STU-VI2026-RecipeCrawler/0.1 (+mailto:xpokornyv@stuba.sk)"
    accept_header: str = "text/html,application/xhtml+xml"
    output_path: Path = Path("data/recipes.tsv")
    samples_dir: Path = Path("data/samples")
    raw_html_dir: Path = Path("data/raw_html")
    checkpoint_path: Path = Path("data/crawl-checkpoint.json")
    log_path: Path = Path("data/crawler.log")
    robots_timeout_seconds: float = 10.0

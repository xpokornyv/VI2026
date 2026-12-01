import csv
import hashlib
import json
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Set

from crawler.storage import FIELDNAMES, serialize_record


@dataclass
class DatasetStats:
    discovered_unique_urls: int = 0
    attempted_recipe_downloads: int = 0
    successful_recipe_downloads: int = 0
    failed_downloads: int = 0
    successful_extractions: int = 0
    failed_extractions: int = 0
    duplicate_records: int = 0
    downloaded_response_body_bytes: int = 0
    raw_html_size_bytes: int = 0
    extracted_tsv_size_bytes: int = 0
    stored_recipe_records: int = 0
    crawl_duration_seconds: float = 0.0


class RawHTMLStore:
    def __init__(self, root: Path) -> None:
        self.root = root

    def path_for(self, url: str) -> Path:
        digest = hashlib.sha256(url.encode("utf-8")).hexdigest()
        return self.root / digest[:2] / f"{digest}.html"

    def save(self, url: str, html: str) -> tuple[int, bool]:
        path = self.path_for(url)
        path.parent.mkdir(parents=True, exist_ok=True)
        created = not path.exists()
        if not path.exists():
            path.write_text(html, encoding="utf-8")
            path.with_suffix(".json").write_text(
                json.dumps({"source_url": url, "document_id": path.stem}, indent=2),
                encoding="utf-8",
            )
        return path.stat().st_size, created


class Checkpoint:
    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> Set[str]:
        if not self.path.exists():
            return set()
        data = json.loads(self.path.read_text(encoding="utf-8"))
        return set(data.get("completed_urls", []))

    def load_stats(self) -> DatasetStats:
        if not self.path.exists():
            return DatasetStats()
        data = json.loads(self.path.read_text(encoding="utf-8"))
        return DatasetStats(**data.get("stats", {}))

    def save(self, completed_urls: Iterable[str], stats: DatasetStats) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {"completed_urls": sorted(completed_urls), "stats": asdict(stats)}
        self.path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


class IncrementalTSVStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.seen_ids: Set[str] = set()
        self.seen_urls: Set[str] = set()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists():
            with self.path.open(encoding="utf-8", newline="") as handle:
                for row in csv.DictReader(handle, delimiter="\t"):
                    if row.get("recipe_id"):
                        self.seen_ids.add(row["recipe_id"])
                    if row.get("source_url"):
                        self.seen_urls.add(row["source_url"])

    def append(self, record: Dict[str, object]) -> bool:
        duplicate = record["recipe_id"] in self.seen_ids
        if duplicate:
            return False
        write_header = not self.path.exists() or self.path.stat().st_size == 0
        with self.path.open("a", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=FIELDNAMES, delimiter="\t", extrasaction="ignore")
            if write_header:
                writer.writeheader()
            writer.writerow(serialize_record(record))
        self.seen_ids.add(str(record["recipe_id"]))
        return True

    def size(self) -> int:
        return self.path.stat().st_size if self.path.exists() else 0

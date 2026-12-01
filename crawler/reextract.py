import csv
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Dict, Iterable, List, Tuple
from urllib.parse import urlsplit

from crawler.dataset import RawHTMLStore
from crawler.parser import parse_recipe_html
from crawler.storage import FIELDNAMES, serialize_record
from crawler.validation import validate_record


def _atomic_write(path: Path, records: Iterable[Dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(
        prefix=f"{path.name}.", suffix=".tmp", dir=path.parent
    )
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(
                output, fieldnames=FIELDNAMES, delimiter="\t", extrasaction="ignore"
            )
            writer.writeheader()
            for record in records:
                writer.writerow(serialize_record(record))
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    except Exception:
        if os.path.exists(temporary):
            os.unlink(temporary)
        raise


def process_saved_html(
    raw_root: Path,
    original_tsv: Path,
    output_tsv: Path,
    report_path: Path,
    backup_path: Path,
) -> Dict[str, object]:
    started = time.monotonic()
    with original_tsv.open(encoding="utf-8", newline="") as handle:
        original_rows = list(csv.DictReader(handle, delimiter="\t"))
    original_by_url = {row["source_url"]: row for row in original_rows}
    records: List[Dict[str, object]] = []
    failures: List[Dict[str, str]] = []
    mismatches: List[Dict[str, object]] = []
    seen_ids = set()
    seen_urls = set()
    html_files = 0
    store = RawHTMLStore(raw_root)

    for metadata_path in sorted(raw_root.glob("*/*.json")):
        try:
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        url = str(metadata.get("source_url", ""))
        parsed = urlsplit(url)
        html_path = store.path_for(url)
        if (
            parsed.hostname != "www.food.com"
            or not parsed.path.startswith("/recipe/")
            or not html_path.exists()
        ):
            continue
        html_files += 1
        try:
            record = validate_record(
                parse_recipe_html(html_path.read_text(encoding="utf-8"), url)
            )
            if record["recipe_id"] in seen_ids or url in seen_urls:
                failures.append({"url": url, "reason": "duplicate extracted ID or URL"})
                continue
            seen_ids.add(record["recipe_id"])
            seen_urls.add(url)
            records.append(record)
            previous = original_by_url.get(url)
            if previous:
                extracted_row = serialize_record(record)
                changed = [
                    field for field in FIELDNAMES
                    if str(previous.get(field, "")) != str(extracted_row.get(field, ""))
                ]
                if changed:
                    mismatches.append({
                        "recipe_id": record["recipe_id"],
                        "source_url": url,
                        "fields": changed,
                    })
        except (OSError, ValueError) as exc:
            failures.append({"url": url, "reason": str(exc)})

    orphaned = [
        {
            "recipe_id": row.get("recipe_id", ""),
            "source_url": url,
            "reason": "TSV record has no corresponding saved Food.com HTML",
        }
        for url, row in original_by_url.items()
        if url not in seen_urls
    ]
    if failures:
        raise RuntimeError(f"Regex extraction failed for {len(failures)} saved pages")
    if len(records) != len(seen_urls) or len(records) != len(seen_ids):
        raise RuntimeError("Extracted dataset contains duplicate IDs or URLs")

    _atomic_write(output_tsv, records)
    if output_tsv.resolve() == original_tsv.resolve():
        backup_path.write_bytes(original_tsv.read_bytes())
    report = {
        "html_files_processed": html_files,
        "recipes_extracted": len(records),
        "orphaned_records_removed": orphaned,
        "extraction_failures": failures,
        "previous_tsv_mismatches": mismatches,
        "previous_tsv_matched_records": len(records) - len(mismatches),
        "original_tsv_records": len(original_rows),
        "final_tsv_records": len(records),
        "processing_seconds": time.monotonic() - started,
        "output_tsv": str(output_tsv),
    }
    report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    return report

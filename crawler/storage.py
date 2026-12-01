import csv
import json
from pathlib import Path
from typing import Dict, Iterable, List


FIELDNAMES: List[str] = [
    "recipe_id", "source_url", "name", "author", "description", "category", "keywords",
    "ingredients", "prep_time_minutes", "cook_time_minutes", "total_time_minutes",
    "servings", "calories", "protein", "fat", "carbohydrates", "sugar", "fiber",
    "rating", "review_count", "date_published", "instructions",
]
LIST_FIELDS = {"ingredients", "instructions"}


def serialize_record(record: Dict[str, object]) -> Dict[str, object]:
    result = {}
    for field in FIELDNAMES:
        value = record.get(field, "")
        result[field] = json.dumps(value, ensure_ascii=False) if field in LIST_FIELDS else ("" if value is None else value)
    return result


class TSVStorage:
    def __init__(self, path: Path) -> None:
        self.path = path

    def write(self, records: Iterable[Dict[str, object]]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=FIELDNAMES, delimiter="\t", extrasaction="ignore")
            writer.writeheader()
            for record in records:
                writer.writerow(serialize_record(record))

from typing import Dict

from crawler.storage import FIELDNAMES


def validate_record(record: Dict[str, object]) -> Dict[str, object]:
    missing = [field for field in ("recipe_id", "source_url", "name") if not record.get(field)]
    if missing:
        raise ValueError(f"Recipe record is missing required fields: {', '.join(missing)}")
    return {field: record.get(field, "") for field in FIELDNAMES}

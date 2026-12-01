import logging
from typing import Any, Dict, List, Optional

from crawler.regex_extractor import (
    JSON_LD_BLOCK,
    _duration_to_minutes,
    extract_recipe_record,
)


JSON_LD_RE = JSON_LD_BLOCK


def extract_json_ld_blocks(html: str) -> List[str]:
    return [match.strip() for match in JSON_LD_RE.findall(html) if match.strip()]


def duration_to_minutes(value: Any) -> Optional[int]:
    return _duration_to_minutes("" if value is None else str(value).strip())


def parse_recipe_html(
    html: str,
    source_url: str,
    logger: Optional[logging.Logger] = None,
) -> Dict[str, Any]:
    return extract_recipe_record(html, source_url)

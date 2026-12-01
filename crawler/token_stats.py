import csv
import json
from collections import Counter
from pathlib import Path
from typing import Dict

from .indexer import _field_text, tokenize

def count_tiktoken(path: Path, encoding_name: str = "cl100k_base") -> Dict[str, object]:
    try:
        import tiktoken
    except ImportError as exc:
        raise RuntimeError("Optional token statistics require: pip install tiktoken") from exc
    encoding = tiktoken.get_encoding(encoding_name)
    total = 0
    records = 0
    minimum = None
    maximum = 0
    word_counter = Counter()
    with path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle, delimiter="\t"):
            text = " ".join([
                row.get("name", ""),
                row.get("description", ""),
                row.get("ingredients", ""),
                row.get("instructions", ""),
            ])
            count = len(encoding.encode(text))
            total += count
            minimum = count if minimum is None else min(minimum, count)
            maximum = max(maximum, count)
            word_counter.update(tokenize(_field_text(row)))
            records += 1
    return {
        "encoding": encoding_name,
        "records": records,
        "total_tiktoken_tokens": total,
        "average_tiktoken_tokens_per_recipe": total / records if records else 0,
        "minimum_tiktoken_tokens_per_recipe": minimum or 0,
        "maximum_tiktoken_tokens_per_recipe": maximum,
        "total_indexer_word_tokens": sum(word_counter.values()),
        "unique_indexer_terms": len(word_counter),
        "indexer_tokens": "lowercase word tokens, not tiktoken tokens",
    }

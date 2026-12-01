"""Pre-processing of CLI query strings before Lucene's StandardQueryParser (no JVM needed)."""

import re
from typing import Iterable, List, Optional

from lucene_index.schema import SEARCHABLE_FIELDS


class QuerySyntaxError(ValueError):
    pass


_FIELD_REF = re.compile(r'(?<![\w\\])([A-Za-z_][A-Za-z0-9_]*)\s*:(?!\*)')
_QUOTED = re.compile(r'"(?:\\.|[^"\\])*"')
# `protein:>=30`, `protein: >= 30`, `protein >= 30` -> `protein>=30` (the flexible parser's syntax)
_COMPARISON = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*:?\s*(>=|<=|>|<)\s*(-?\d)")
_COMPARISON_FIELD = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)(?=(?:>=|<=|>|<))")


def _outside_quotes(query: str, function) -> str:
    parts: List[str] = []
    last = 0
    for match in _QUOTED.finditer(query):
        parts.append(function(query[last:match.start()]))
        parts.append(match.group(0))
        last = match.end()
    parts.append(function(query[last:]))
    return "".join(parts)


def normalize_query_text(query: Optional[str]) -> str:
    """Small, safe rewrites; quoted phrases are never modified.

    * ``protein:>=30`` / ``protein: >= 30`` -> ``protein>=30`` (Lucene's StandardQueryParser
      writes open ranges as ``field>=value``; it rejects ``field:>=value``)
    * an empty query -> ``*:*`` (all documents; useful together with --filter / --sort)
    """
    query = (query or "").strip()
    if not query:
        return "*:*"
    return _outside_quotes(query, lambda text: _COMPARISON.sub(r"\1\2\3", text))


def referenced_fields(query: str) -> List[str]:
    unquoted = _QUOTED.sub(" ", query)
    fields = [m.group(1) for m in _FIELD_REF.finditer(unquoted)]
    return fields + [m.group(1) for m in _COMPARISON_FIELD.finditer(unquoted)]


def check_fields(query: str, available: Optional[Iterable[str]] = None) -> None:
    """Reject unknown field names instead of silently returning no hits."""
    known = set(available) if available is not None else set(SEARCHABLE_FIELDS)
    unknown = sorted({name for name in referenced_fields(query) if name not in known})
    if unknown:
        raise QuerySyntaxError(
            f"Unknown field(s): {', '.join(unknown)}. Run `python main.py lucene fields` for the list."
        )

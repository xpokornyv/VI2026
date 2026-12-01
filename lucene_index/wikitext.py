"""Lead-section ("abstract") extraction from the wikitext stored by the Spark pipeline.

data/spark/wiki_pages.parquet keeps the full wikitext of every food *candidate* article
(column ``text``). The Lucene enrichment only needs the first paragraph of the ~2 900
articles linked by the two JOINs, so they are extracted once with pyarrow into a small JSONL
cache - the 27 GB dump is not read again.
"""

import json
import re
import time
from pathlib import Path
from typing import Dict, Iterable, Optional, Set

_COMMENT = re.compile(r"<!--.*?-->", re.S)
_REF_PAIR = re.compile(r"<ref[^>/]*>.*?</ref\s*>", re.S | re.I)
_REF_SINGLE = re.compile(r"<ref[^>]*/\s*>", re.I)
_TAG_BLOCK = re.compile(r"<(gallery|math|timeline|syntaxhighlight|score|table)[^>]*>.*?</\1\s*>", re.S | re.I)
_TAG = re.compile(r"</?[a-zA-Z][^>]*>")
_HEADING = re.compile(r"^\s*==.*?==\s*$", re.M)
_EXT_LINK = re.compile(r"\[(?:https?:)?//[^\s\]]+\s*([^\]]*)\]")
_BOLD_ITALIC = re.compile(r"'{2,}")
_EMPTY_PARENS = re.compile(r"\(\s*[,;:]?\s*\)")
_SPACE_BEFORE_PUNCT = re.compile(r"\s+([,.;:!?)])")
_PAREN_SPACE = re.compile(r"\(\s+")
_WS = re.compile(r"\s+")
_FILE_PREFIX = re.compile(r"^\s*(file|image|category|media)\s*:", re.I)
_SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(])")


def _strip_balanced(text: str, opener: str, closer: str) -> str:
    """Remove (possibly nested) {{templates}} or {| tables |}."""
    out = []
    depth = 0
    i = 0
    while i < len(text):
        if text.startswith(opener, i):
            depth += 1
            i += len(opener)
        elif depth and text.startswith(closer, i):
            depth -= 1
            i += len(closer)
        else:
            if not depth:
                out.append(text[i])
            i += 1
    return "".join(out)


def _replace_links(text: str) -> str:
    """[[target|label]] -> label, [[target]] -> target; File/Image/Category links are dropped."""
    out = []
    i = 0
    while i < len(text):
        if text.startswith("[[", i):
            depth = 1
            j = i + 2
            while j < len(text) and depth:
                if text.startswith("[[", j):
                    depth += 1
                    j += 2
                elif text.startswith("]]", j):
                    depth -= 1
                    j += 2
                else:
                    j += 1
            inner = text[i + 2 : j - 2] if depth == 0 else text[i + 2 :]
            if not _FILE_PREFIX.match(inner):
                label = inner.split("|")[-1] if "|" in inner else inner.split("#")[0]
                out.append(_replace_links(label))
            i = j
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


def extract_lead(wikitext: Optional[str], max_chars: int = 600) -> Optional[str]:
    """Plain-text first paragraph(s) before the first heading, cut at a sentence boundary."""
    if not wikitext:
        return None
    heading = _HEADING.search(wikitext)
    text = wikitext[: heading.start()] if heading else wikitext
    text = _COMMENT.sub("", text)
    text = _REF_PAIR.sub("", text)
    text = _REF_SINGLE.sub("", text)
    text = _TAG_BLOCK.sub("", text)
    text = _strip_balanced(text, "{{", "}}")
    text = _strip_balanced(text, "{|", "|}")
    text = _replace_links(text)
    text = _EXT_LINK.sub(lambda m: m.group(1), text)
    text = _TAG.sub("", text)
    text = _BOLD_ITALIC.sub("", text)
    text = text.replace("&nbsp;", " ").replace("&ndash;", "-").replace("&mdash;", "-").replace("&amp;", "&")
    paragraphs = [p.strip() for p in re.split(r"\n\s*\n", text)]
    paragraphs = [p for p in paragraphs if p and not p.startswith(("*", "#", "|", "!", ":", ";"))]
    text = _WS.sub(" ", " ".join(paragraphs))
    for _ in range(2):
        text = _EMPTY_PARENS.sub("", text)
    text = _PAREN_SPACE.sub("(", _SPACE_BEFORE_PUNCT.sub(r"\1", text))
    text = _WS.sub(" ", text).strip()
    if len(text) < 20:
        return None
    if len(text) <= max_chars:
        return text
    result = ""
    for sentence in _SENTENCE_END.split(text):
        if result and len(result) + 1 + len(sentence) > max_chars:
            break
        result = f"{result} {sentence}".strip()
    return result[:max_chars].rstrip() if len(result) > max_chars else result


def linked_page_ids(spark_dir: Path) -> Set[int]:
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    ids: Set[int] = set()
    for name in ("joined_ingredients.parquet", "joined_dishes.parquet"):
        column = pq.read_table(str(spark_dir / name), columns=["wiki_page_id"]).column("wiki_page_id")
        ids.update(int(v) for v in pc.unique(column).to_pylist() if v is not None)
    return ids


def extract_abstracts(spark_dir: Path, output: Path, page_ids: Optional[Iterable[int]] = None) -> Dict[str, object]:
    """Read only (page_id, title, text) of the linked pages from wiki_pages.parquet -> JSONL."""
    import pyarrow.compute as pc
    import pyarrow.dataset as ds

    started = time.monotonic()
    wanted = sorted(set(page_ids) if page_ids is not None else linked_page_ids(spark_dir))
    dataset = ds.dataset(str(spark_dir / "wiki_pages.parquet"), format="parquet")
    condition = pc.field("page_id").isin(wanted) & ~pc.field("is_redirect")
    table = dataset.to_table(columns=["page_id", "title", "text"], filter=condition)
    found = extracted = 0
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_suffix(output.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        for row in table.to_pylist():
            found += 1
            abstract = extract_lead(row.get("text"))
            if abstract:
                extracted += 1
            handle.write(json.dumps({"page_id": row["page_id"], "title": row["title"], "abstract": abstract}, ensure_ascii=False) + "\n")
    temporary.replace(output)
    return {
        "linked_pages": len(wanted),
        "pages_found_in_wiki_pages": found,
        "abstracts_extracted": extracted,
        "output": str(output),
        "seconds": round(time.monotonic() - started, 2),
    }

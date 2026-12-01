"""Reading MediaWiki XML dumps into a Spark DataFrame of pages.

Two input modes:

* ``xml`` - plain ``.xml`` (or ``.bz2``) read by Hadoop's TextInputFormat with ``</page>`` as the
  record delimiter, so Spark splits the file into page records without a global XML parse.
* ``multistream`` - the official ``pages-articles-multistream.xml.bz2`` plus its
  ``multistream-index.txt.bz2``. The index gives the byte offset of every bz2 stream (100 pages
  each); byte ranges of whole streams are independent, so each Spark task seeks to its range and
  decompresses only that part of the file.

Only one page at a time is handed to an XML parser (ElementTree); wikitext is processed later by
regular expressions in spark_pipeline.wiki_extract.
"""
import bz2
import os
import re
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Iterator, List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

PAGE_SCHEMA = StructType([
    StructField("page_id", LongType()),
    StructField("title", StringType()),
    StructField("ns", IntegerType()),
    StructField("redirect_xml", StringType()),
    StructField("text", StringType()),
    StructField("parse_error", StringType()),
])
PAGE_START = "<page>"
PAGE_END = "</page>"


def parse_page(page_xml: str) -> Tuple:
    """One ``<page>...</page>`` element -> PAGE_SCHEMA tuple (parse_error set instead of raising)."""
    try:
        page = ET.fromstring(page_xml)
        redirect = page.find("redirect")
        return (
            int(page.findtext("id")),
            page.findtext("title"),
            int(page.findtext("ns")),
            redirect.get("title") if redirect is not None else None,
            page.findtext("revision/text") or "",
            None,
        )
    except (ET.ParseError, TypeError, ValueError) as exc:
        return (None, None, None, None, None, f"{type(exc).__name__}: {exc}")


def split_pages(text: str) -> Iterator[str]:
    """Yield complete ``<page>`` elements from a chunk that contains only whole pages."""
    position = 0
    while True:
        start = text.find(PAGE_START, position)
        if start < 0:
            return
        end = text.find(PAGE_END, start)
        if end < 0:
            return
        position = end + len(PAGE_END)
        yield text[start:position]


def _record_to_page(record: str) -> Optional[str]:
    start = record.find(PAGE_START)
    return record[start:] + PAGE_END if start >= 0 else None


def read_xml_pages(spark: SparkSession, path: Path, partitions: int) -> DataFrame:
    records = spark.sparkContext.newAPIHadoopFile(
        path.resolve().as_uri(),
        "org.apache.hadoop.mapreduce.lib.input.TextInputFormat",
        "org.apache.hadoop.io.LongWritable",
        "org.apache.hadoop.io.Text",
        conf={"textinputformat.record.delimiter": PAGE_END},
    )
    pages = records.map(lambda pair: _record_to_page(pair[1])).filter(lambda page: page is not None)
    if partitions:
        pages = pages.repartition(partitions)
    return spark.createDataFrame(pages.map(parse_page), PAGE_SCHEMA)


def _open_text(path: Path):
    return bz2.open(path, "rt", encoding="utf-8") if path.suffix == ".bz2" else path.open(encoding="utf-8")


def stream_offsets(index_path: Path) -> List[int]:
    """Distinct stream offsets from a multistream index (lines ``offset:page_id:title``, or plain
    ``offset`` lines written by write_offsets).

    The index is read sequentially on the driver; only the offsets (~1 per 100 pages) are kept.
    """
    offsets: List[int] = []
    with _open_text(index_path) as handle:
        for line in handle:
            offset = int(line.split(":", 1)[0])
            if not offsets or offset != offsets[-1]:
                offsets.append(offset)
    return sorted(set(offsets))


def plan_ranges(offsets: List[int], end: int, streams_per_task: int) -> List[Tuple[int, int]]:
    """Group consecutive streams into byte ranges [start, end) of at most ``streams_per_task`` streams."""
    bounds = offsets + [end]
    ranges = []
    for first in range(0, len(offsets), streams_per_task):
        last = min(first + streams_per_task, len(offsets))
        ranges.append((bounds[first], bounds[last]))
    return ranges


def read_byte_range(dump_path: str, start: int, end: int) -> Iterator[str]:
    """Decompress whole bz2 streams in [start, end) and yield their pages."""
    with open(dump_path, "rb") as handle:
        handle.seek(start)
        data = handle.read(end - start)
    while data:
        decompressor = bz2.BZ2Decompressor()
        chunk = decompressor.decompress(data)
        yield from split_pages(chunk.decode("utf-8"))
        data = decompressor.unused_data


# A multistream dump is a concatenation of independent bz2 streams; every stream starts byte-aligned
# with the stream header "BZh" + block size digit, immediately followed by the first block's magic
# number 0x314159265359 ("1AY&SY"). A random 10-byte match inside compressed data is
# astronomically unlikely (~2^-80 per position).
STREAM_START_RE = re.compile(rb"BZh[1-9]1AY&SY")
STREAM_START_LENGTH = 10


def _scan_range(dump_path: str, start: int, end: int) -> List[int]:
    with open(dump_path, "rb") as handle:
        handle.seek(start)
        data = handle.read(end - start + STREAM_START_LENGTH - 1)  # overlap: a header may cross the boundary
    return [start + match.start() for match in STREAM_START_RE.finditer(data) if match.start() < end - start]


def scan_stream_offsets(spark: SparkSession, dump_path: Path, chunk_bytes: int = 64 * 1024 * 1024) -> List[int]:
    """Stream offsets of a multistream dump without the official index: a distributed byte scan.

    Only the offsets (one number per ~100 pages) are returned to the driver.
    """
    size = os.path.getsize(dump_path)
    ranges = [(start, min(start + chunk_bytes, size)) for start in range(0, size, chunk_bytes)]
    location = str(dump_path.resolve())
    found = spark.sparkContext.parallelize(ranges, len(ranges)).flatMap(lambda r: _scan_range(location, r[0], r[1]))
    return sorted(found.collect())


def write_offsets(offsets: List[int], path: Path) -> None:
    """Plain index: one offset per line (stream_offsets() reads it like the official index)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{offset}\n" for offset in offsets), encoding="utf-8")


def read_multistream_pages(
    spark: SparkSession,
    dump_path: Path,
    index_path: Path,
    streams_per_task: int,
    max_streams: Optional[int] = None,
) -> Tuple[DataFrame, int]:
    offsets = stream_offsets(index_path)
    if max_streams is not None:
        # Dev mode: stop at the start of the first stream that is not processed.
        end = offsets[max_streams] if max_streams < len(offsets) else os.path.getsize(dump_path)
        offsets = offsets[:max_streams]
    else:
        end = os.path.getsize(dump_path)
    ranges = plan_ranges(offsets, end, streams_per_task)
    location = str(dump_path.resolve())
    pages = spark.sparkContext.parallelize(ranges, max(1, len(ranges))).flatMap(
        lambda byte_range: read_byte_range(location, byte_range[0], byte_range[1])
    )
    return spark.createDataFrame(pages.map(parse_page), PAGE_SCHEMA), len(offsets)


def write_multistream(xml_path: Path, dump_path: Path, index_path: Path, pages_per_stream: int = 100) -> int:
    """Re-pack a small XML dump into the official multistream layout (header stream, page streams
    with ``pages_per_stream`` pages, footer stream) plus its index. Used for tests and dev runs."""
    text = xml_path.read_text(encoding="utf-8")
    first, last = text.find(PAGE_START), text.rfind(PAGE_END) + len(PAGE_END)
    pages = list(split_pages(text))
    dump_path.parent.mkdir(parents=True, exist_ok=True)
    index_lines = []
    with dump_path.open("wb") as dump:
        dump.write(bz2.compress(text[:first].encode("utf-8")))
        for start in range(0, len(pages), pages_per_stream):
            offset = dump.tell()
            group = pages[start:start + pages_per_stream]
            for page in group:
                parsed = parse_page(page)
                index_lines.append(f"{offset}:{parsed[0]}:{parsed[1]}\n")
            dump.write(bz2.compress(("\n  ".join(group) + "\n").encode("utf-8")))
        dump.write(bz2.compress(text[last:].encode("utf-8")))
    with bz2.open(index_path, "wt", encoding="utf-8") as index:
        index.writelines(index_lines)
    return len(pages)

"""Small output helpers: stage timers, JSON statistics and single-file TSV reports."""
import json
import shutil
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Dict, Iterator

from pyspark.sql import DataFrame


class StageTimer:
    def __init__(self) -> None:
        self.seconds: Dict[str, float] = {}

    @contextmanager
    def stage(self, name: str) -> Iterator[None]:
        started = time.monotonic()
        try:
            yield
        finally:
            self.seconds[name] = round(time.monotonic() - started, 3)


def write_json(path: Path, payload: Dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def read_json(path: Path) -> Dict:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def write_single_tsv(frame: DataFrame, path: Path) -> None:
    """Write a small, already aggregated DataFrame as one TSV file (via a single partition)."""
    staging = path.with_name(path.name + ".parts")
    array_columns = [field.name for field in frame.schema.fields if field.dataType.typeName() in ("array", "map")]
    for name in array_columns:
        frame = frame.withColumn(name, frame[name].cast("string"))
    frame.coalesce(1).write.mode("overwrite").csv(str(staging), sep="\t", header=True, quote='"', escape='"', emptyValue="")
    part = next(staging.glob("part-*"))
    path.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(part), str(path))
    shutil.rmtree(staging)

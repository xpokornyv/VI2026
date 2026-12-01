import argparse
import os
import sys
from dataclasses import dataclass
from typing import Optional


PYTHON_WORKER_SOCKET_TIMEOUT = 3600  # seconds


@dataclass(frozen=True)
class SparkSettings:
    # local[N,F]: N cores, each task may be attempted F times. Plain local[N] never retries, and on
    # Windows a Python worker occasionally misses Spark's 10 s connect-back limit under full load.
    master: str = "local[*,4]"
    app_name: str = "vinf-recipes"
    driver_memory: str = "4g"
    shuffle_partitions: int = 16
    local_dir: Optional[str] = None
    log_level: str = "WARN"


def add_spark_arguments(parser: argparse.ArgumentParser) -> None:
    group = parser.add_argument_group("Spark")
    group.add_argument("--master", default=SparkSettings.master, help="Spark master URL, e.g. local[*,4] (all cores, 4 attempts per task), local[4], spark://host:7077")
    group.add_argument("--driver-memory", default=SparkSettings.driver_memory)
    group.add_argument("--shuffle-partitions", type=int, default=SparkSettings.shuffle_partitions, help="spark.sql.shuffle.partitions")
    group.add_argument("--local-dir", default=os.environ.get("SPARK_LOCAL_DIRS"), help="Directory for Spark shuffle/spill files (defaults to SPARK_LOCAL_DIRS)")
    group.add_argument("--log-level", default=SparkSettings.log_level)


def settings_from_args(args: argparse.Namespace) -> SparkSettings:
    return SparkSettings(
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
        local_dir=args.local_dir,
        log_level=args.log_level,
    )


def check_environment() -> None:
    """Fail early with an actionable message instead of a Py4J stack trace."""
    if not os.environ.get("JAVA_HOME"):
        raise RuntimeError("JAVA_HOME is not set; Spark needs Java 17 (see docs/consultation_3.md).")
    if sys.platform == "win32" and not os.environ.get("HADOOP_HOME"):
        raise RuntimeError("HADOOP_HOME is not set; on Windows Spark needs winutils.exe and hadoop.dll in %HADOOP_HOME%\\bin.")


def build_session(settings: SparkSettings = SparkSettings()):
    check_environment()
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master(settings.master)
        .appName(settings.app_name)
        .config("spark.driver.memory", settings.driver_memory)
        .config("spark.sql.shuffle.partitions", str(settings.shuffle_partitions))
        # Workers must run the same interpreter (and virtualenv) as the driver.
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        # Without the fork daemon (Windows) a Python worker keeps the 15 s connect timeout of
        # pyspark.java_gateway.local_connect_and_auth on its data socket for the whole task, so any
        # 15 s gap in input (e.g. a selective filter over many Parquet files) kills the task.
        .config("spark.executorEnv.SPARK_AUTH_SOCKET_TIMEOUT", str(PYTHON_WORKER_SOCKET_TIMEOUT))
        # On a fully loaded single machine, long GC pauses made the driver miss 10 s RPC replies
        # ("TaskResultLost") during the full-dump join; allow longer pauses before giving up.
        .config("spark.network.timeout", "600s")
        .config("spark.executor.heartbeatInterval", "60s")
    )
    os.environ.setdefault("SPARK_AUTH_SOCKET_TIMEOUT", str(PYTHON_WORKER_SOCKET_TIMEOUT))
    if settings.local_dir:
        builder = builder.config("spark.local.dir", settings.local_dir)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(settings.log_level)
    ship_project_code(spark, settings.local_dir)
    return spark


def ship_project_code(spark, staging_dir: Optional[str] = None) -> None:
    """Zip the project packages and add them to every executor's Python path.

    Locally the workers would find them anyway; on a cluster this is what makes the existing
    crawler.* extractors importable inside Spark tasks.
    """
    import shutil
    import tempfile
    from pathlib import Path

    root = Path(__file__).resolve().parent.parent
    staging = Path(tempfile.mkdtemp(prefix="vinf-pyfiles-", dir=staging_dir))
    package_root = staging / "src"
    for package in ("crawler", "spark_pipeline"):
        shutil.copytree(root / package, package_root / package, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    archive = shutil.make_archive(str(staging / "vinf_project"), "zip", package_root)
    spark.sparkContext.addPyFile(archive)

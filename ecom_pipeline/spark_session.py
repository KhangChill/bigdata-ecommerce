"""Khởi tạo SparkSession local và xử lý đặc thù môi trường Windows."""

from __future__ import annotations

import ctypes
import importlib.util
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from ecom_pipeline.config import PROJECT_ROOT


def _short_path(path: str | Path) -> str:
    """Trả về đường dẫn 8.3 trên Windows để tránh lỗi script .cmd gặp dấu cách."""
    path_str = str(Path(path).resolve())
    if os.name != "nt":
        return path_str
    buffer = ctypes.create_unicode_buffer(32_768)
    result = ctypes.windll.kernel32.GetShortPathNameW(path_str, buffer, len(buffer))
    if result:
        return buffer.value
    return path_str


def _java_major(java_exe: Path) -> int | None:
    try:
        proc = subprocess.run(
            [str(java_exe), "-version"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        output = f"{proc.stdout}\n{proc.stderr}"
        match = re.search(r'version "(\d+)', output)
        return int(match.group(1)) if match else None
    except (OSError, subprocess.SubprocessError):
        return None


def _find_java() -> Path | None:
    env_home = os.environ.get("JAVA_HOME")
    if env_home:
        candidate = Path(env_home) / "bin" / "java.exe"
        major = _java_major(candidate) if candidate.exists() else None
        if major in (17, 21):
            return Path(env_home)
    roots = [
        Path(r"C:\Program Files\Eclipse Adoptium"),
        Path(r"C:\Program Files\Java"),
        Path(r"C:\Program Files\Microsoft"),
    ]
    candidates: list[Path] = []
    for root in roots:
        if root.exists():
            for child in root.iterdir():
                if child.is_dir() and (child / "bin" / "java.exe").exists():
                    candidates.append(child)
    for candidate in sorted(candidates, key=lambda p: p.name, reverse=True):
        if _java_major(candidate / "bin" / "java.exe") in (17, 21):
            return candidate
    return None


def setup_environment(project_root: Path = PROJECT_ROOT) -> dict[str, str]:
    """Chuẩn bị biến môi trường trước khi import/khởi tạo PySpark.

    Trả về dict các biến đã đặt để ghi vào run manifest.
    """
    applied: dict[str, str] = {}

    if os.name == "nt":
        python_exe = _short_path(sys.executable)
        os.environ["PYSPARK_PYTHON"] = python_exe
        os.environ["PYSPARK_DRIVER_PYTHON"] = python_exe
        applied["PYSPARK_PYTHON"] = python_exe

        spec = importlib.util.find_spec("pyspark")
        if spec and spec.submodule_search_locations:
            spark_home = _short_path(list(spec.submodule_search_locations)[0])
            os.environ["SPARK_HOME"] = spark_home
            applied["SPARK_HOME"] = spark_home

        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        applied["SPARK_LOCAL_IP"] = os.environ["SPARK_LOCAL_IP"]

        hadoop_home = project_root / "tools" / "hadoop"
        if (hadoop_home / "bin" / "winutils.exe").exists():
            hadoop_home_str = str(hadoop_home)
            os.environ["HADOOP_HOME"] = hadoop_home_str
            applied["HADOOP_HOME"] = hadoop_home_str

        java_home = _find_java()
        if java_home is not None:
            os.environ["JAVA_HOME"] = str(java_home)
            applied["JAVA_HOME"] = str(java_home)

        local_dir = Path(tempfile.gettempdir()) / "spark-ecom"
        local_dir.mkdir(parents=True, exist_ok=True)
        os.environ["SPARK_LOCAL_DIRS"] = str(local_dir)
        applied["SPARK_LOCAL_DIRS"] = str(local_dir)

        path_parts = []
        if os.environ.get("JAVA_HOME"):
            path_parts.append(str(Path(os.environ["JAVA_HOME"]) / "bin"))
        if os.environ.get("HADOOP_HOME"):
            path_parts.append(str(Path(os.environ["HADOOP_HOME"]) / "bin"))
        if path_parts:
            os.environ["PATH"] = os.pathsep.join(path_parts + [os.environ.get("PATH", "")])

    return applied


def create_spark(
    app_name: str,
    master: str = "local[*]",
    driver_memory: str = "4g",
    shuffle_partitions: int = 16,
    enable_ui: bool = False,
):
    """Tạo SparkSession với cấu hình cố định, dễ giải thích."""
    setup_environment()

    from pyspark.sql import SparkSession

    warehouse = Path(tempfile.gettempdir()) / "spark-ecom" / "warehouse"
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.python.worker.reuse", "true")
        .config("spark.python.worker.timeout", "120")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.ui.enabled", str(enable_ui).lower())
    )
    hadoop_home = os.environ.get("HADOOP_HOME")
    if hadoop_home:
        builder = builder.config("spark.hadoop.hadoop.home.dir", hadoop_home)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

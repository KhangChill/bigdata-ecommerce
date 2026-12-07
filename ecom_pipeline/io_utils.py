"""Đọc/ghi dữ liệu và kiểm tra tài nguyên."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ecom_pipeline.schemas import CORRUPT_FIELD, SOURCE_FILE_FIELD


def read_raw_table(
    spark: SparkSession,
    path: Path,
    schema,
    fmt: str,
    source_label: str,
) -> DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"Không tìm thấy dữ liệu nguồn: {path}")

    reader = (
        spark.read.option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_FIELD)
        .option("encoding", "UTF-8")
        .schema(schema)
    )
    if fmt == "csv":
        reader = (
            reader.option("header", "true")
            .option("sep", ",")
            .option("quote", '"')
            .option("escape", '"')
            .option("multiLine", "false")
        )
        df = reader.csv(str(path))
    elif fmt == "json":
        df = reader.json(str(path))
    else:
        raise ValueError(f"Định dạng không hỗ trợ: {fmt}")

    return df.withColumn(SOURCE_FILE_FIELD, F.lit(source_label))


def write_parquet(
    df: DataFrame,
    path: Path,
    partition_by: list[str] | None = None,
    coalesce: int | None = None,
    mode: str = "overwrite",
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if coalesce is not None:
        df = df.coalesce(coalesce)
    writer = df.write.mode(mode).option("compression", "snappy")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(str(path))


def write_json_file(path: Path, payload: dict[str, Any] | list[Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, default=str)
        handle.write("\n")


def read_json_file(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def free_disk_gb(path: Path) -> float:
    anchor = path
    while not anchor.exists() and anchor.parent != anchor:
        anchor = anchor.parent
    return shutil.disk_usage(anchor).free / (1024**3)


def ensure_disk_space(path: Path, required_gb: float, label: str) -> float:
    available = free_disk_gb(path)
    if available < required_gb:
        raise RuntimeError(
            f"Không đủ dung lượng cho {label}: cần {required_gb:.2f} GB, còn {available:.2f} GB tại {path}"
        )
    return available

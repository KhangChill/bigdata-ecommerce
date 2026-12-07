"""Chuẩn hóa bản ghi lỗi và ghi quarantine."""

from __future__ import annotations

from functools import reduce
from pathlib import Path
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ecom_pipeline.io_utils import write_parquet
from ecom_pipeline.schemas import QUARANTINE_SCHEMA


def make_rejects(
    df: DataFrame,
    table: str,
    reason: str,
    payload_cols: list[str],
    key_col: str | None = None,
) -> DataFrame:
    key_expr = (
        F.coalesce(F.col(key_col).cast("string"), F.lit(""))
        if key_col and key_col in df.columns
        else F.lit("")
    )
    payload = F.to_json(F.struct(*[F.col(name).alias(name) for name in payload_cols]))
    return df.select(
        F.lit(table).alias("table"),
        F.lit(reason).alias("reject_reason"),
        key_expr.alias("record_key"),
        payload.alias("raw_record"),
        F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("rejected_at"),
    )


def empty_quarantine(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([], schema=QUARANTINE_SCHEMA)


def union_rejects(frames: Iterable[DataFrame]) -> DataFrame | None:
    materialized = [frame for frame in frames if frame is not None]
    if not materialized:
        return None
    return reduce(lambda left, right: left.unionByName(right), materialized)


def write_quarantine(
    spark: SparkSession,
    frames: Iterable[DataFrame],
    output_dir: Path,
) -> DataFrame:
    combined = union_rejects(frames)
    if combined is None:
        combined = empty_quarantine(spark)
    write_parquet(combined, output_dir, coalesce=1)
    return combined


def reject_counts(rejected: DataFrame) -> dict[str, int]:
    rows = (
        rejected.groupBy("reject_reason")
        .count()
        .orderBy("reject_reason")
        .collect()
    )
    return {row["reject_reason"]: int(row["count"]) for row in rows}

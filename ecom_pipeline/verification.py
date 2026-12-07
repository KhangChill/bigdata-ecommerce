"""Đọc lại Parquet và đối soát kết quả sau ghi."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ecom_pipeline.config import PipelineConfig, utc_now_iso

TOLERANCE = 0.011


def _float(value: Any) -> float:
    return float(value) if value is not None else 0.0


def verify_outputs(
    spark: SparkSession,
    config: PipelineConfig,
    expected_fact_count: int,
    expected_revenue_sum: float,
) -> dict[str, Any]:
    fact_path = config.processed_dir / "fact_order_lines"
    daily_path = config.analytics_dir / "daily_sales"
    monthly_path = config.analytics_dir / "monthly_category_sales"
    checks: list[dict[str, Any]] = []

    def check(name: str, passed: bool, detail: str) -> None:
        checks.append({"name": name, "passed": bool(passed), "detail": detail})

    for path in (fact_path, daily_path, monthly_path):
        check(f"output_exists:{path.name}", path.exists(), str(path))
    if not all(path.exists() for path in (fact_path, daily_path, monthly_path)):
        return {
            "passed": False,
            "generated_at_utc": utc_now_iso(),
            "checks": checks,
            "paths": {"fact": str(fact_path), "daily": str(daily_path), "monthly": str(monthly_path)},
        }

    fact = spark.read.parquet(str(fact_path))
    daily = spark.read.parquet(str(daily_path))
    monthly = spark.read.parquet(str(monthly_path))

    fact_stats = fact.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("item_id").alias("distinct_items"),
        F.sum(
            F.when(F.col("is_revenue_sale"), F.col("net_amount")).otherwise(F.lit(0))
        ).alias("revenue_sum"),
        F.sum(F.col("gross_amount")).alias("gross_sum"),
        F.sum(F.col("discount_amount")).alias("discount_sum"),
        F.sum(F.col("net_amount")).alias("net_sum"),
        F.countDistinct(
            F.when(F.col("is_revenue_sale"), F.col("order_id"))
        ).alias("distinct_revenue_orders"),
    ).first()
    assert fact_stats is not None
    fact_count = int(fact_stats["rows"])
    fact_revenue = _float(fact_stats["revenue_sum"])

    check(
        "fact_row_count_matches",
        fact_count == expected_fact_count,
        f"actual={fact_count}, expected={expected_fact_count}",
    )
    check(
        "fact_item_id_unique",
        fact_count == int(fact_stats["distinct_items"]),
        f"rows={fact_count}, distinct_item_id={fact_stats['distinct_items']}",
    )

    null_keys = fact.filter(
        F.col("item_id").isNull()
        | F.col("order_id").isNull()
        | F.col("customer_id").isNull()
        | F.col("product_id").isNull()
        | F.col("order_date").isNull()
        | F.col("order_month").isNull()
    ).count()
    check("fact_no_null_keys", null_keys == 0, f"rows_with_null_key={null_keys}")

    null_money = fact.filter(
        F.col("quantity").isNull()
        | F.col("unit_price").isNull()
        | F.col("discount_pct").isNull()
        | F.col("gross_amount").isNull()
        | F.col("discount_amount").isNull()
        | F.col("net_amount").isNull()
    ).count()
    check("fact_no_null_money", null_money == 0, f"rows_with_null_money={null_money}")

    negative_money = fact.filter(
        (F.col("gross_amount") < 0)
        | (F.col("discount_amount") < 0)
        | (F.col("net_amount") < 0)
        | (F.col("quantity") <= 0)
    ).count()
    check("fact_money_nonnegative", negative_money == 0, f"invalid_rows={negative_money}")

    check(
        "fact_revenue_matches_expected",
        abs(fact_revenue - expected_revenue_sum) <= TOLERANCE,
        f"actual={fact_revenue:.2f}, expected={expected_revenue_sum:.2f}",
    )

    fact_revenue_from_status = _float(
        fact.filter(F.col("is_revenue_sale"))
        .agg(F.sum("net_amount").alias("value"))
        .first()["value"]
    )
    check(
        "fact_revenue_matches_expected_status_sum",
        abs(fact_revenue_from_status - expected_revenue_sum) <= TOLERANCE,
        f"actual={fact_revenue_from_status:.2f}, expected={expected_revenue_sum:.2f}",
    )

    daily_stats = daily.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum("net_revenue").alias("net_sum"),
        F.countDistinct("order_date").alias("distinct_dates"),
    ).first()
    assert daily_stats is not None
    daily_sum = _float(daily_stats["net_sum"])
    check(
        "daily_net_matches_fact",
        abs(daily_sum - fact_revenue) <= TOLERANCE,
        f"daily={daily_sum:.2f}, fact_revenue={fact_revenue:.2f}",
    )
    check(
        "daily_order_date_unique",
        int(daily_stats["rows"]) == int(daily_stats["distinct_dates"]),
        f"rows={daily_stats['rows']}, distinct_dates={daily_stats['distinct_dates']}",
    )

    monthly_stats = monthly.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum("net_revenue").alias("net_sum"),
        F.countDistinct("order_month", "category").alias("distinct_groups"),
    ).first()
    assert monthly_stats is not None
    monthly_sum = _float(monthly_stats["net_sum"])
    check(
        "monthly_net_matches_daily",
        abs(monthly_sum - daily_sum) <= TOLERANCE,
        f"monthly={monthly_sum:.2f}, daily={daily_sum:.2f}",
    )
    check(
        "monthly_group_unique",
        int(monthly_stats["rows"]) == int(monthly_stats["distinct_groups"]),
        f"rows={monthly_stats['rows']}, distinct_groups={monthly_stats['distinct_groups']}",
    )

    partition_dirs = sorted(path.name for path in Path(fact_path).glob("order_month=*"))
    check(
        "fact_partitioned_by_order_month",
        len(partition_dirs) > 0,
        f"partitions={len(partition_dirs)}, sample={partition_dirs[:5]}",
    )

    passed = all(item["passed"] for item in checks)
    return {
        "passed": passed,
        "generated_at_utc": utc_now_iso(),
        "paths": {"fact": str(fact_path), "daily": str(daily_path), "monthly": str(monthly_path)},
        "counts": {
            "fact_rows": fact_count,
            "distinct_revenue_orders": int(fact_stats["distinct_revenue_orders"]),
            "daily_rows": int(daily_stats["rows"]),
            "monthly_rows": int(monthly_stats["rows"]),
            "fact_partitions": len(partition_dirs),
        },
        "sums": {
            "fact_gross": _float(fact_stats["gross_sum"]),
            "fact_discount": _float(fact_stats["discount_sum"]),
            "fact_net": _float(fact_stats["net_sum"]),
            "fact_revenue": fact_revenue,
            "daily_net": daily_sum,
            "monthly_net": monthly_sum,
        },
        "checks": checks,
    }

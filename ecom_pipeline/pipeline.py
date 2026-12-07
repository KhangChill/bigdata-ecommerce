"""Điều phối pipeline Storage → Processing end-to-end."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ecom_pipeline.cleaning import (
    CleaningResult,
    clean_customers,
    clean_order_items,
    clean_orders,
    clean_products,
)
from ecom_pipeline.config import (
    DEFAULT_DATA_DIR,
    DEFAULT_LOG_DIR,
    DEFAULT_RAW_DIR,
    PipelineConfig,
    utc_now_iso,
)
from ecom_pipeline.io_utils import (
    dir_size_bytes,
    free_disk_gb,
    read_json_file,
    read_raw_table,
    write_json_file,
    write_parquet,
)
from ecom_pipeline.quality import reject_counts, write_quarantine
from ecom_pipeline.schemas import (
    CUSTOMERS_RAW_SCHEMA,
    ORDER_ITEMS_RAW_SCHEMA,
    ORDERS_RAW_SCHEMA,
    PRODUCTS_RAW_SCHEMA,
)
from ecom_pipeline.spark_session import create_spark
from ecom_pipeline.transforms import (
    build_daily_sales,
    build_fact_order_lines,
    build_monthly_category_sales,
    validate_references,
)
from ecom_pipeline.verification import verify_outputs

logger = logging.getLogger("ecom_pipeline.pipeline")


@dataclass
class PipelineOutcome:
    exit_code: int
    quality_report: dict[str, Any]
    verification_report: dict[str, Any]
    run_manifest: dict[str, Any]
    log_file: Path


def _force_utf8_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")
            except (AttributeError, ValueError):
                pass


def _configure_logging(run_id: str) -> Path:
    _force_utf8_stdio()
    DEFAULT_LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_file = DEFAULT_LOG_DIR / f"pipeline_{run_id}.log"
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(log_file, encoding="utf-8"),
        ],
        force=True,
    )
    return log_file


def _load_manifest(input_dir: Path) -> dict[str, Any] | None:
    manifest_path = input_dir / "_manifest.json"
    if not manifest_path.exists():
        return None
    try:
        return read_json_file(manifest_path)
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Không đọc được input manifest: %s", exc)
        return None


def run_pipeline(config: PipelineConfig) -> PipelineOutcome:
    run_id = config.resolved_run_id()
    log_file = _configure_logging(run_id)
    started = time.perf_counter()
    config.quality_dir.mkdir(parents=True, exist_ok=True)
    config.processed_dir.mkdir(parents=True, exist_ok=True)
    config.analytics_dir.mkdir(parents=True, exist_ok=True)
    config.quarantine_dir.mkdir(parents=True, exist_ok=True)

    sources = {
        "customers": (config.input_dir / "customers" / "customers.csv", CUSTOMERS_RAW_SCHEMA, "csv"),
        "products": (config.input_dir / "products" / "products.csv", PRODUCTS_RAW_SCHEMA, "csv"),
        "orders": (config.input_dir / "orders" / "orders.json", ORDERS_RAW_SCHEMA, "json"),
        "order_items": (config.input_dir / "order_items" / "order_items.csv", ORDER_ITEMS_RAW_SCHEMA, "csv"),
    }
    missing = [str(path) for path, _, _ in sources.values() if not path.exists()]
    if missing:
        raise FileNotFoundError(
            "Thiếu dữ liệu raw. Hãy chạy generator trước. Thiếu: " + ", ".join(missing)
        )

    input_manifest = _load_manifest(config.input_dir)
    free_before = free_disk_gb(config.data_dir)
    logger.info("Run ID: %s", run_id)
    logger.info("Input: %s", config.input_dir)
    logger.info("Data: %s | shuffle partitions=%s | driver memory=%s", config.data_dir, config.shuffle_partitions, config.driver_memory)
    logger.info("Dung lượng đĩa trống trước chạy: %.2f GB", free_before)

    persisted: list[DataFrame] = []
    timings: dict[str, float] = {}
    spark = None

    def persist(df: DataFrame) -> DataFrame:
        df = df.persist(StorageLevel.MEMORY_AND_DISK)
        persisted.append(df)
        return df

    try:
        t0 = time.perf_counter()
        spark = create_spark(
            app_name=f"ecom-storage-to-processing-{run_id}",
            master=config.master,
            driver_memory=config.driver_memory,
            shuffle_partitions=config.shuffle_partitions,
        )
        timings["spark_start"] = round(time.perf_counter() - t0, 3)
        environment = {
            "python_version": sys.version.split()[0],
            "spark_version": spark.version,
            "java_version": spark.sparkContext._jvm.System.getProperty("java.version"),
            "spark_master": spark.sparkContext.master,
        }
        logger.info("Spark %s | Java %s | master %s", environment["spark_version"], environment["java_version"], environment["spark_master"])

        t0 = time.perf_counter()
        raw_frames: dict[str, DataFrame] = {}
        raw_counts: dict[str, int] = {}
        for table, (path, schema, fmt) in sources.items():
            raw_frames[table] = read_raw_table(spark, path, schema, fmt, source_label=f"{table}/{path.name}")
            raw_counts[table] = raw_frames[table].count()
            logger.info("Raw %-12s rows=%s", table, raw_counts[table])
        timings["read"] = round(time.perf_counter() - t0, 3)

        t0 = time.perf_counter()
        cleaners = {
            "customers": clean_customers,
            "products": clean_products,
            "orders": clean_orders,
            "order_items": clean_order_items,
        }
        outcomes: dict[str, CleaningResult] = {}
        clean_stats: dict[str, dict[str, Any]] = {}
        for table, cleaner in cleaners.items():
            outcome = cleaner(raw_frames[table])
            outcome.valid = persist(outcome.valid)
            outcomes[table] = outcome
            valid_count = outcome.valid.count()
            rejected_count = outcome.rejected.count()
            reasons = reject_counts(outcome.rejected)
            clean_stats[table] = {
                "raw_rows": raw_counts[table],
                "valid_rows": valid_count,
                "rejected_rows": rejected_count,
                "reject_reasons": reasons,
                "balance_ok": valid_count + rejected_count == raw_counts[table],
            }
            logger.info(
                "Clean %-12s valid=%s rejected=%s reasons=%s",
                table,
                valid_count,
                rejected_count,
                reasons,
            )
        timings["clean"] = round(time.perf_counter() - t0, 3)

        t0 = time.perf_counter()
        references = validate_references(
            outcomes["orders"].valid,
            outcomes["customers"].valid,
            outcomes["order_items"].valid,
            outcomes["products"].valid,
        )
        fact = persist(
            build_fact_order_lines(
                references.orders,
                outcomes["customers"].valid,
                references.items,
                outcomes["products"].valid,
            )
        )
        fact_stats = fact.agg(
            F.count(F.lit(1)).alias("rows"),
            F.count(F.when(F.col("is_revenue_sale"), F.lit(1))).alias("revenue_rows"),
            F.sum(
                F.when(F.col("is_revenue_sale"), F.col("net_amount")).otherwise(F.lit(0))
            ).alias("revenue_sum"),
        ).first()
        assert fact_stats is not None
        fact_count = int(fact_stats["rows"])
        revenue_sum = float(fact_stats["revenue_sum"] or 0.0)
        expected_fact_count = (
            clean_stats["order_items"]["valid_rows"]
            - references.counts["orphan_order"]
            - references.counts["orphan_product"]
        )
        timings["join"] = round(time.perf_counter() - t0, 3)
        logger.info(
            "Fact rows=%s expected_from_counts=%s revenue_rows=%s revenue_sum=%.2f",
            fact_count,
            expected_fact_count,
            int(fact_stats["revenue_rows"]),
            revenue_sum,
        )

        t0 = time.perf_counter()
        daily = persist(build_daily_sales(fact))
        monthly = persist(build_monthly_category_sales(fact))
        daily_rows = daily.count()
        monthly_rows = monthly.count()
        timings["aggregate"] = round(time.perf_counter() - t0, 3)
        logger.info("Analytics daily_sales rows=%s monthly_category_sales rows=%s", daily_rows, monthly_rows)

        t0 = time.perf_counter()
        write_parquet(
            fact.repartition("order_month"),
            config.processed_dir / "fact_order_lines",
            partition_by=["order_month"],
        )
        write_parquet(daily, config.analytics_dir / "daily_sales", coalesce=1)
        write_parquet(monthly, config.analytics_dir / "monthly_category_sales", coalesce=1)
        timings["write"] = round(time.perf_counter() - t0, 3)
        logger.info("Đã ghi Parquet: fact + 2 analytics")

        t0 = time.perf_counter()
        verification = verify_outputs(
            spark,
            config,
            expected_fact_count=expected_fact_count,
            expected_revenue_sum=revenue_sum,
        )
        timings["verify"] = round(time.perf_counter() - t0, 3)
        logger.info("Verification passed=%s", verification["passed"])
        for item in verification["checks"]:
            logger.info("  [%s] %s: %s", "PASS" if item["passed"] else "FAIL", item["name"], item["detail"])

        quarantine_frames: dict[str, list[DataFrame]] = {
            table: [clean_result.rejected] for table, clean_result in outcomes.items()
        }
        for table, frames in references.rejects.items():
            quarantine_frames.setdefault(table, []).extend(frames)
        quarantine_reasons: dict[str, dict[str, int]] = {}
        for table, frames in quarantine_frames.items():
            merged_reasons = dict(clean_stats[table]["reject_reasons"])
            if table == "orders":
                merged_reasons["orphan_customer"] = references.counts["orphan_customer"]
            if table == "order_items":
                merged_reasons["orphan_order"] = references.counts["orphan_order"]
                merged_reasons["orphan_product"] = references.counts["orphan_product"]
            quarantine_reasons[table] = merged_reasons
            write_quarantine(spark, frames, config.quarantine_dir / table)

        total_raw = sum(raw_counts.values())
        cleaned_rejected = sum(stats["rejected_rows"] for stats in clean_stats.values())
        reference_rejected = sum(references.counts.values())
        total_rejected = cleaned_rejected + reference_rejected
        reject_ratio = total_rejected / total_raw if total_raw else 0.0
        quality_gate_passed = reject_ratio <= config.reject_threshold

        timings["total_before_reports"] = round(time.perf_counter() - started, 3)
        free_after = free_disk_gb(config.data_dir)
        quality_report = {
            "run_id": run_id,
            "generated_at_utc": utc_now_iso(),
            "status": "PASS" if verification["passed"] and quality_gate_passed else "FAIL",
            "input_dir": str(config.input_dir),
            "input_manifest": input_manifest,
            "config": {
                "master": config.master,
                "driver_memory": config.driver_memory,
                "shuffle_partitions": config.shuffle_partitions,
                "reject_threshold": config.reject_threshold,
            },
            "environment": environment,
            "raw_counts": raw_counts,
            "cleaning": clean_stats,
            "references": references.counts,
            "fact": {
                "rows": fact_count,
                "expected_rows_from_counts": expected_fact_count,
                "revenue_rows": int(fact_stats["revenue_rows"]),
                "revenue_sum": revenue_sum,
            },
            "analytics": {"daily_rows": daily_rows, "monthly_rows": monthly_rows},
            "quarantine": quarantine_reasons,
            "quality_gate": {
                "raw_rows": total_raw,
                "cleaning_rejected": cleaned_rejected,
                "reference_rejected": reference_rejected,
                "total_rejected": total_rejected,
                "reject_ratio": round(reject_ratio, 6),
                "threshold": config.reject_threshold,
                "passed": quality_gate_passed,
            },
            "timings_sec": timings,
            "outputs": {
                "fact_order_lines": str(config.processed_dir / "fact_order_lines"),
                "daily_sales": str(config.analytics_dir / "daily_sales"),
                "monthly_category_sales": str(config.analytics_dir / "monthly_category_sales"),
                "quarantine": str(config.quarantine_dir),
                "verification_report": str(config.quality_dir / "verification_report.json"),
            },
            "disk": {
                "free_gb_before": round(free_before, 3),
                "free_gb_after": round(free_after, 3),
                "raw_bytes": dir_size_bytes(config.input_dir),
                "processed_bytes": dir_size_bytes(config.processed_dir),
                "analytics_bytes": dir_size_bytes(config.analytics_dir),
            },
        }
        verification["run_id"] = run_id
        run_manifest = {
            "run_id": run_id,
            "generated_at_utc": utc_now_iso(),
            "status": quality_report["status"],
            "input_dir": str(config.input_dir),
            "data_dir": str(config.data_dir),
            "input_manifest": input_manifest,
            "config": asdict(config) | {"run_id": run_id},
            "environment": environment,
            "spark_conf": {
                key: value
                for key, value in spark.sparkContext.getConf().getAll()
                if key.startswith("spark.sql") or key in {"spark.master", "spark.driver.memory", "spark.app.name"}
            },
            "timings_sec": timings,
            "counts": {
                "raw": raw_counts,
                "fact": fact_count,
                "daily": daily_rows,
                "monthly": monthly_rows,
            },
            "outputs": quality_report["outputs"],
            "log_file": str(log_file),
        }
        write_json_file(config.quality_dir / "quality_report.json", quality_report)
        write_json_file(config.quality_dir / "verification_report.json", verification)
        write_json_file(config.quality_dir / "run_manifest.json", run_manifest)
        timings["total"] = round(time.perf_counter() - started, 3)
        quality_report["timings_sec"]["total"] = timings["total"]
        run_manifest["timings_sec"]["total"] = timings["total"]
        write_json_file(config.quality_dir / "quality_report.json", quality_report)
        write_json_file(config.quality_dir / "run_manifest.json", run_manifest)

        exit_code = 0 if verification["passed"] and quality_gate_passed else 1
        logger.info(
            "Kết thúc run %s: %s | verification=%s | reject_ratio=%.4f | exit=%s",
            run_id,
            quality_report["status"],
            verification["passed"],
            reject_ratio,
            exit_code,
        )
        if not quality_gate_passed:
            logger.error(
                "Tỷ lệ loại %.4f vượt ngưỡng %.4f", reject_ratio, config.reject_threshold
            )
        return PipelineOutcome(
            exit_code=exit_code,
            quality_report=quality_report,
            verification_report=verification,
            run_manifest=run_manifest,
            log_file=log_file,
        )
    finally:
        for frame in persisted:
            try:
                frame.unpersist()
            except Exception:
                pass
        if spark is not None:
            spark.stop()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Chạy pipeline PySpark Storage → Processing.")
    parser.add_argument("--input", type=Path, default=DEFAULT_RAW_DIR, help="Thư mục raw đầu vào")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR, help="Thư mục output data")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--reject-threshold", type=float, default=0.20)
    parser.add_argument("--run-id", default="")
    return parser


def main(argv: list[str] | None = None) -> int:
    _force_utf8_stdio()
    args = build_parser().parse_args(argv)
    config = PipelineConfig(
        input_dir=args.input,
        data_dir=args.data_dir,
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
        reject_threshold=args.reject_threshold,
        run_id=args.run_id,
    )
    try:
        outcome = run_pipeline(config)
        print(json.dumps({
            "run_id": outcome.quality_report["run_id"],
            "status": outcome.quality_report["status"],
            "exit_code": outcome.exit_code,
            "log_file": str(outcome.log_file),
            "verification_passed": outcome.verification_report["passed"],
            "quality_report": str(config.quality_dir / "quality_report.json"),
            "verification_report": str(config.quality_dir / "verification_report.json"),
        }, ensure_ascii=False, indent=2))
        return outcome.exit_code
    except Exception as exc:  # noqa: BLE001
        logger.exception("Pipeline thất bại: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

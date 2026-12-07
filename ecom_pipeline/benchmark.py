"""Benchmark runner for the existing local PySpark pipeline."""

from __future__ import annotations

import argparse
import csv
import ctypes
import json
import os
import platform
import shutil
import subprocess
import sys
import time
import traceback
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean, median

import pyspark

import ecom_pipeline.pipeline as pipeline_module
from ecom_pipeline.config import (
    ErrorRates,
    GeneratorConfig,
    PipelineConfig,
    PROJECT_ROOT,
    utc_now_iso,
)
from ecom_pipeline.generator import generate
from ecom_pipeline.io_utils import dir_size_bytes, free_disk_gb, read_json_file, write_json_file
from ecom_pipeline.spark_session import setup_environment


DEFAULT_BENCHMARK_DIR = PROJECT_ROOT / "outputs" / "benchmark"
PHASE_NAMES = [
    "spark_start",
    "read",
    "clean",
    "join",
    "aggregate",
    "write",
    "verify",
    "total_before_reports",
    "total",
]
RESULT_FIELDS = [
    "session_id",
    "run_id",
    "scale_orders",
    "repeat_index",
    "shuffle_partitions",
    "status",
    "exit_code",
    "verification_passed",
    "quality_gate_passed",
    "error",
    "input_orders_requested",
    "raw_customers_rows",
    "raw_products_rows",
    "raw_orders_rows",
    "raw_order_items_rows",
    "fact_rows",
    "daily_rows",
    "monthly_rows",
    "revenue_rows",
    "rejected_total",
    "reject_ratio",
    "generation_sec",
    "pipeline_wall_sec",
    "pipeline_reported_total_sec",
    "spark_start_sec",
    "total_elapsed_sec",
    "throughput_orders_per_sec",
    "throughput_raw_rows_per_sec",
    "input_raw_mb",
    "output_fact_mb",
    "output_analytics_mb",
    "output_quarantine_mb",
    "output_total_mb",
    "free_disk_before_gb",
    "free_disk_after_gb",
    "cpu_count",
    "total_memory_gb",
    "run_dir",
    "log_file",
    "input_manifest_path",
]
RESULT_FIELDS.extend(f"phase_{name}_sec" for name in PHASE_NAMES)


@dataclass
class BenchmarkConfig:
    session_id: str
    scales: list[int]
    repeats: list[int]
    shuffle_partitions: list[int]
    output_dir: Path
    seed: int = 42
    master: str = "local[*]"
    driver_memory: str = "4g"
    reject_threshold: float = 0.20
    min_free_gb: float = 2.0
    cleanup_raw: bool = False
    continue_on_failure: bool = False


def _utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _log(message: str, log_file: Path) -> None:
    line = f"{utc_now_iso()} {message}"
    print(line, flush=True)
    log_file.parent.mkdir(parents=True, exist_ok=True)
    with log_file.open("a", encoding="utf-8") as handle:
        handle.write(line + "\n")


def _parse_int_list(values: str, label: str) -> list[int]:
    parsed = [int(value.strip()) for value in values.split(",") if value.strip()]
    if not parsed or any(value <= 0 for value in parsed):
        raise ValueError(f"{label} must be a comma-separated list of positive integers")
    return parsed


def _expand(values: list[int], count: int) -> list[int]:
    if len(values) == 1:
        return values * count
    if len(values) != count:
        raise ValueError("repeats/partitions must have one value or one value per scale")
    return values


def _total_memory_gb() -> float | None:
    if os.name != "nt":
        try:
            return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / (1024**3)
        except (AttributeError, ValueError, OSError):
            return None

    class MemoryStatusEx(ctypes.Structure):
        _fields_ = [
            ("dwLength", ctypes.c_ulong),
            ("dwMemoryLoad", ctypes.c_ulong),
            ("ullTotalPhys", ctypes.c_ulonglong),
            ("ullAvailPhys", ctypes.c_ulonglong),
            ("ullTotalPageFile", ctypes.c_ulonglong),
            ("ullAvailPageFile", ctypes.c_ulonglong),
            ("ullTotalVirtual", ctypes.c_ulonglong),
            ("ullAvailVirtual", ctypes.c_ulonglong),
            ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
        ]

    status = MemoryStatusEx()
    status.dwLength = ctypes.sizeof(MemoryStatusEx)
    if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
        return status.ullTotalPhys / (1024**3)
    return None


def _command_version(command: list[str]) -> str | None:
    try:
        process = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    output = f"{process.stdout}\n{process.stderr}".strip()
    return output.splitlines()[0] if output else None


def collect_environment(output_dir: Path) -> dict:
    applied = setup_environment()
    total_memory_gb = _total_memory_gb()
    return {
        "captured_at_utc": utc_now_iso(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "python_version": sys.version.split()[0],
        "python_executable": sys.executable,
        "pyspark_version": pyspark.__version__,
        "java_version": _command_version(["java", "-version"]),
        "java_home": os.environ.get("JAVA_HOME"),
        "spark_local_dirs": applied.get("SPARK_LOCAL_DIRS"),
        "cpu_count": os.cpu_count(),
        "total_memory_gb": round(total_memory_gb, 3) if total_memory_gb else None,
        "project_root": str(PROJECT_ROOT),
        "benchmark_dir": str(output_dir),
        "disk_free_gb": round(free_disk_gb(output_dir), 3),
        "resource_monitoring_note": (
            "Per-run CPU/RSS sampling is not included because psutil is not installed; "
            "disk usage, CPU count, total memory, Spark timings, and disk free before/after are recorded."
        ),
    }


def _read_manifest(raw_dir: Path) -> dict:
    manifest_path = raw_dir / "_manifest.json"
    if not manifest_path.exists():
        return {}
    return read_json_file(manifest_path)


def _read_existing_rows(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _write_rows(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=RESULT_FIELDS, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, "") for field in RESULT_FIELDS})


def _value(value, digits: int = 3):
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return round(float(value), digits)
    return value


def _numeric_rows(rows: list[dict], field: str) -> list[float]:
    values = []
    for row in rows:
        try:
            values.append(float(row[field]))
        except (KeyError, TypeError, ValueError):
            continue
    return values


def _phase_medians(rows: list[dict]) -> dict[str, float | None]:
    result = {}
    for name in PHASE_NAMES:
        values = _numeric_rows(rows, f"phase_{name}_sec")
        result[name] = round(median(values), 3) if values else None
    return result


def summarize(rows: list[dict], environment: dict, config: BenchmarkConfig) -> dict:
    successful = [row for row in rows if str(row.get("status")) == "PASS"]
    groups: dict[tuple[int, int], list[dict]] = {}
    for row in rows:
        try:
            key = (int(row["scale_orders"]), int(row["shuffle_partitions"]))
        except (KeyError, TypeError, ValueError):
            continue
        groups.setdefault(key, []).append(row)

    scales = []
    for (scale, partitions), group_rows in sorted(groups.items()):
        ok = [row for row in group_rows if str(row.get("status")) == "PASS"]
        pipeline_values = _numeric_rows(ok, "pipeline_wall_sec")
        total_values = _numeric_rows(ok, "total_elapsed_sec")
        generation_values = _numeric_rows(ok, "generation_sec")
        throughput_values = _numeric_rows(ok, "throughput_orders_per_sec")
        reject_values = _numeric_rows(ok, "reject_ratio")
        first = ok[0] if ok else group_rows[0]
        scales.append(
            {
                "scale_orders": scale,
                "shuffle_partitions": partitions,
                "runs": len(group_rows),
                "successful_runs": len(ok),
                "failed_runs": len(group_rows) - len(ok),
                "all_verification_passed": bool(ok) and all(
                    str(row.get("verification_passed")).lower() == "true" for row in ok
                ),
                "generation_sec_median": round(median(generation_values), 3) if generation_values else None,
                "pipeline_sec_median": round(median(pipeline_values), 3) if pipeline_values else None,
                "pipeline_sec_mean": round(mean(pipeline_values), 3) if pipeline_values else None,
                "pipeline_sec_min": round(min(pipeline_values), 3) if pipeline_values else None,
                "pipeline_sec_max": round(max(pipeline_values), 3) if pipeline_values else None,
                "total_elapsed_sec_median": round(median(total_values), 3) if total_values else None,
                "throughput_orders_per_sec_median": (
                    round(median(throughput_values), 3) if throughput_values else None
                ),
                "reject_ratio_median": round(median(reject_values), 6) if reject_values else None,
                "phase_medians_sec": _phase_medians(ok),
                "input_raw_mb": float(first.get("input_raw_mb") or 0),
                "output_total_mb": float(first.get("output_total_mb") or 0),
                "output_fact_mb": float(first.get("output_fact_mb") or 0),
                "output_analytics_mb": float(first.get("output_analytics_mb") or 0),
                "output_quarantine_mb": float(first.get("output_quarantine_mb") or 0),
                "fact_rows": int(float(first.get("fact_rows") or 0)),
                "daily_rows": int(float(first.get("daily_rows") or 0)),
                "monthly_rows": int(float(first.get("monthly_rows") or 0)),
                "raw_orders_rows": int(float(first.get("raw_orders_rows") or 0)),
                "raw_order_items_rows": int(float(first.get("raw_order_items_rows") or 0)),
                "raw_customers_rows": int(float(first.get("raw_customers_rows") or 0)),
                "raw_products_rows": int(float(first.get("raw_products_rows") or 0)),
            }
        )

    failures = [
        {
            "run_id": row.get("run_id"),
            "scale_orders": row.get("scale_orders"),
            "repeat_index": row.get("repeat_index"),
            "shuffle_partitions": row.get("shuffle_partitions"),
            "status": row.get("status"),
            "error": row.get("error"),
            "log_file": row.get("log_file"),
        }
        for row in rows
        if str(row.get("status")) != "PASS"
    ]
    return {
        "generated_at_utc": utc_now_iso(),
        "session_id": config.session_id,
        "environment": environment,
        "config": {
            "scales": config.scales,
            "repeats": config.repeats,
            "shuffle_partitions": config.shuffle_partitions,
            "seed": config.seed,
            "master": config.master,
            "driver_memory": config.driver_memory,
            "reject_threshold": config.reject_threshold,
            "cleanup_raw": config.cleanup_raw,
            "minimum_free_disk_gb": config.min_free_gb,
            "notes": [
                "Each run generates raw data, then runs the existing pipeline.",
                "pipeline_wall_sec includes SparkSession startup and writes; total_elapsed_sec = generation_sec + pipeline_wall_sec.",
                "CSV/JSON/logs are written after every run; a failed run is recorded and not retried automatically.",
                "Generation and pipeline run sequentially; no benchmark jobs run concurrently.",
            ],
        },
        "scales": scales,
        "failures": failures,
        "row_count": len(rows),
        "successful_row_count": len(successful),
    }


def collect_all_failures(output_dir: Path) -> list[dict]:
    failures: list[dict] = []
    runs_dir = output_dir / "runs"
    if not runs_dir.exists():
        return failures
    for summary_path in sorted(runs_dir.glob("*/benchmark_summary.json")):
        try:
            data = read_json_file(summary_path)
        except (OSError, json.JSONDecodeError):
            continue
        session_id = data.get("session_id") or summary_path.parent.name
        for item in data.get("failures", []):
            enriched = dict(item)
            enriched["session_id"] = session_id
            failures.append(enriched)
    return failures


def _unique_run_dir(session_dir: Path, base: str) -> Path:
    candidate = session_dir / base
    if not candidate.exists():
        return candidate
    for index in range(2, 1000):
        candidate = session_dir / f"{base}-{index}"
        if not candidate.exists():
            return candidate
    raise RuntimeError(f"Cannot allocate unique run directory for {base}")


def _dataframe_size_mb(data_dir: Path, relative: str) -> float:
    return round(dir_size_bytes(data_dir / relative) / (1024**2), 3)


def _empty_row(config: BenchmarkConfig, run_id: str, scale: int, repeat: int, partitions: int) -> dict:
    row = {field: "" for field in RESULT_FIELDS}
    row.update(
        {
            "session_id": config.session_id,
            "run_id": run_id,
            "scale_orders": scale,
            "repeat_index": repeat,
            "shuffle_partitions": partitions,
            "status": "ERROR",
            "exit_code": 1,
            "verification_passed": False,
            "quality_gate_passed": False,
            "input_orders_requested": scale,
            "cpu_count": os.cpu_count(),
            "total_memory_gb": _value(_total_memory_gb()),
        }
    )
    return row


def run_benchmark(config: BenchmarkConfig) -> dict:
    session_dir = config.output_dir / "runs" / config.session_id
    session_dir.mkdir(parents=True, exist_ok=True)
    log_file = config.output_dir / "benchmark.log"
    results_path = session_dir / "benchmark_results.csv"
    summary_path = session_dir / "benchmark_summary.json"
    latest_results_path = config.output_dir / "benchmark_results.csv"
    latest_summary_path = config.output_dir / "benchmark_summary.json"
    environment = collect_environment(config.output_dir)
    write_json_file(config.output_dir / "environment.json", environment)
    write_json_file(
        config.output_dir / "benchmark_config.json",
        {
            "session_id": config.session_id,
            "scales": config.scales,
            "repeats": config.repeats,
            "shuffle_partitions": config.shuffle_partitions,
            "seed": config.seed,
            "master": config.master,
            "driver_memory": config.driver_memory,
            "reject_threshold": config.reject_threshold,
            "cleanup_raw": config.cleanup_raw,
            "minimum_free_disk_gb": config.min_free_gb,
            "output_dir": str(config.output_dir),
            "created_at_utc": utc_now_iso(),
        },
    )

    rows = _read_existing_rows(results_path)
    _log(
        f"Benchmark session {config.session_id}: scales={config.scales}, "
        f"repeats={config.repeats}, partitions={config.shuffle_partitions}",
        log_file,
    )
    _log(f"Environment: {json.dumps(environment, default=str)}", log_file)

    repeats = _expand(config.repeats, len(config.scales))
    partitions = _expand(config.shuffle_partitions, len(config.scales))

    try:
        for scale, repeat_count, partition_count in zip(config.scales, repeats, partitions):
            for repeat in range(1, repeat_count + 1):
                run_id = f"{scale:07d}-p{partition_count}-r{repeat}"
                run_dir = _unique_run_dir(session_dir, run_id)
                run_id = run_dir.name
                raw_dir = run_dir / "raw"
                data_dir = run_dir / "data"
                logs_dir = run_dir / "logs"
                log_path = logs_dir / f"pipeline_{run_id}.log"
                row = _empty_row(config, run_id, scale, repeat, partition_count)
                row["run_dir"] = str(run_dir)
                row["log_file"] = str(log_path)
                row["input_manifest_path"] = str(raw_dir / "_manifest.json")

                free_before = free_disk_gb(config.output_dir)
                row["free_disk_before_gb"] = round(free_before, 3)
                _log(
                    f"START {run_id} scale={scale} repeat={repeat}/{repeat_count} "
                    f"partitions={partition_count} free_disk={free_before:.2f}GB",
                    log_file,
                )
                if free_before < config.min_free_gb:
                    row["error"] = (
                        f"Insufficient disk before run: {free_before:.2f} GB < "
                        f"{config.min_free_gb:.2f} GB"
                    )
                    _log(f"SKIP {run_id}: {row['error']}", log_file)
                    rows.append(row)
                    _write_rows(results_path, rows)
                    write_json_file(summary_path, summarize(rows, environment, config))
                    if not config.continue_on_failure:
                        break
                    continue

                started = time.perf_counter()
                generation_started = None
                pipeline_started = None
                try:
                    generation_started = time.perf_counter()
                    generator_config = GeneratorConfig(
                        orders=scale,
                        seed=config.seed,
                        output_dir=raw_dir,
                        error_rates=ErrorRates(),
                    )
                    generate(generator_config)
                    generation_sec = time.perf_counter() - generation_started
                    manifest = _read_manifest(raw_dir)
                    files = manifest.get("files", {})
                    raw_rows = {
                        name: int(info.get("rows_written", 0)) for name, info in files.items()
                    }
                    input_raw_bytes = dir_size_bytes(raw_dir)
                    row.update(
                        {
                            "generation_sec": _value(generation_sec),
                            "raw_customers_rows": raw_rows.get("customers", 0),
                            "raw_products_rows": raw_rows.get("products", 0),
                            "raw_orders_rows": raw_rows.get("orders", 0),
                            "raw_order_items_rows": raw_rows.get("order_items", 0),
                            "input_raw_mb": _value(input_raw_bytes / (1024**2)),
                        }
                    )

                    pipeline_module.DEFAULT_LOG_DIR = logs_dir
                    pipeline_config = PipelineConfig(
                        input_dir=raw_dir,
                        data_dir=data_dir,
                        master=config.master,
                        driver_memory=config.driver_memory,
                        shuffle_partitions=partition_count,
                        reject_threshold=config.reject_threshold,
                        run_id=run_id,
                    )
                    pipeline_started = time.perf_counter()
                    outcome = pipeline_module.run_pipeline(pipeline_config)
                    pipeline_wall_sec = time.perf_counter() - pipeline_started
                    quality = outcome.quality_report
                    verification = outcome.verification_report
                    timings = quality.get("timings_sec", {})
                    phase_values = {
                        name: timings.get(name)
                        for name in PHASE_NAMES
                    }
                    output_fact_mb = _dataframe_size_mb(data_dir, "processed/fact_order_lines")
                    output_analytics_mb = _dataframe_size_mb(data_dir, "analytics")
                    output_quarantine_mb = _dataframe_size_mb(data_dir, "quarantine")
                    output_total_mb = round(
                        output_fact_mb + output_analytics_mb + output_quarantine_mb, 3
                    )
                    total_elapsed = generation_sec + pipeline_wall_sec
                    row.update(
                        {
                            "status": "PASS" if outcome.exit_code == 0 and verification.get("passed") else "FAIL",
                            "exit_code": outcome.exit_code,
                            "verification_passed": bool(verification.get("passed")),
                            "quality_gate_passed": bool(
                                quality.get("quality_gate", {}).get("passed")
                            ),
                            "fact_rows": quality.get("fact", {}).get("rows", 0),
                            "daily_rows": quality.get("analytics", {}).get("daily_rows", 0),
                            "monthly_rows": quality.get("analytics", {}).get("monthly_rows", 0),
                            "revenue_rows": quality.get("fact", {}).get("revenue_rows", 0),
                            "rejected_total": quality.get("quality_gate", {}).get("total_rejected", 0),
                            "reject_ratio": _value(
                                quality.get("quality_gate", {}).get("reject_ratio", 0)
                            ),
                            "pipeline_wall_sec": _value(pipeline_wall_sec),
                            "pipeline_reported_total_sec": _value(timings.get("total")),
                            "spark_start_sec": _value(timings.get("spark_start")),
                            "total_elapsed_sec": _value(total_elapsed),
                            "throughput_orders_per_sec": _value(scale / pipeline_wall_sec),
                            "throughput_raw_rows_per_sec": _value(
                                sum(raw_rows.values()) / pipeline_wall_sec
                            ),
                            "output_fact_mb": output_fact_mb,
                            "output_analytics_mb": output_analytics_mb,
                            "output_quarantine_mb": output_quarantine_mb,
                            "output_total_mb": output_total_mb,
                            "free_disk_after_gb": _value(
                                quality.get("disk", {}).get("free_gb_after")
                            ),
                            "log_file": str(outcome.log_file),
                        }
                    )
                    for name, value in phase_values.items():
                        row[f"phase_{name}_sec"] = _value(value)
                    write_json_file(
                        run_dir / "run_result.json",
                        {
                            "run_id": run_id,
                            "row": row,
                            "generator_config": {
                                "orders": scale,
                                "seed": config.seed,
                                "output_dir": str(raw_dir),
                                "error_rates": ErrorRates().as_dict(),
                            },
                            "input_manifest": manifest,
                            "quality_report": quality,
                            "verification_report": verification,
                            "run_manifest": outcome.run_manifest,
                        },
                    )
                    _log(
                        f"PASS {run_id}: fact={row['fact_rows']} "
                        f"pipeline={pipeline_wall_sec:.2f}s total={total_elapsed:.2f}s "
                        f"throughput={scale / pipeline_wall_sec:.2f} orders/s",
                        log_file,
                    )
                    if config.cleanup_raw:
                        shutil.rmtree(raw_dir, ignore_errors=True)
                        _log(f"CLEANUP {run_id}: removed raw input directory", log_file)
                except Exception as exc:  # noqa: BLE001
                    now = time.perf_counter()
                    row["error"] = f"{type(exc).__name__}: {exc}"
                    if generation_started is not None and pipeline_started is None:
                        row["generation_sec"] = _value(now - generation_started)
                    if pipeline_started is not None:
                        row["pipeline_wall_sec"] = _value(now - pipeline_started)
                    row["total_elapsed_sec"] = _value(now - started)
                    row["free_disk_after_gb"] = _value(free_disk_gb(config.output_dir))
                    write_json_file(
                        run_dir / "run_result.json",
                        {
                            "run_id": run_id,
                            "row": row,
                            "error": row["error"],
                            "traceback": traceback.format_exc(),
                        },
                    )
                    _log(f"ERROR {run_id}: {row['error']}", log_file)
                    _log(traceback.format_exc(), log_file)
                    if not config.continue_on_failure:
                        break
                finally:
                    rows.append(row)
                    _write_rows(results_path, rows)
                    write_json_file(summary_path, summarize(rows, environment, config))
                if str(row.get("status")) != "PASS" and not config.continue_on_failure:
                    break
            else:
                continue
            break
    finally:
        _write_rows(results_path, rows)
        summary = summarize(rows, environment, config)
        write_json_file(summary_path, summary)
        write_json_file(latest_summary_path, summary)
        _write_rows(latest_results_path, rows)
        write_json_file(config.output_dir / "failures.json", summary["failures"])
        write_json_file(
            config.output_dir / "all_failures.json",
            collect_all_failures(config.output_dir),
        )
        _log(
            f"SUMMARY rows={summary['row_count']} pass={summary['successful_row_count']} "
            f"failures={len(summary['failures'])}",
            log_file,
        )
        for item in summary["scales"]:
            _log(
                f"SCALE {item['scale_orders']} partitions={item['shuffle_partitions']} "
                f"runs={item['runs']} median_pipeline={item['pipeline_sec_median']}s "
                f"median_total={item['total_elapsed_sec_median']}s "
                f"throughput={item['throughput_orders_per_sec_median']} orders/s",
                log_file,
            )
    return summarize(rows, environment, config)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Benchmark the local PySpark e-commerce pipeline.")
    parser.add_argument("--scales", default="2000,100000,500000", help="Comma-separated order counts")
    parser.add_argument("--repeats", default="1", help="One repeat count or one per scale")
    parser.add_argument(
        "--shuffle-partitions",
        default="16",
        help="One shuffle-partition count or one per scale",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--reject-threshold", type=float, default=0.20)
    parser.add_argument("--session-id", default="")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_BENCHMARK_DIR)
    parser.add_argument("--min-free-gb", type=float, default=2.0)
    parser.add_argument("--cleanup-raw", action="store_true")
    parser.add_argument("--continue-on-failure", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        scales = _parse_int_list(args.scales, "scales")
        repeats = _parse_int_list(args.repeats, "repeats")
        partitions = _parse_int_list(args.shuffle_partitions, "shuffle-partitions")
        session_id = args.session_id or f"bench_{_utc_stamp()}"
        config = BenchmarkConfig(
            session_id=session_id,
            scales=scales,
            repeats=repeats,
            shuffle_partitions=partitions,
            output_dir=args.output_dir,
            seed=args.seed,
            master=args.master,
            driver_memory=args.driver_memory,
            reject_threshold=args.reject_threshold,
            min_free_gb=args.min_free_gb,
            cleanup_raw=args.cleanup_raw,
            continue_on_failure=args.continue_on_failure,
        )
        summary = run_benchmark(config)
        print(json.dumps(summary, indent=2, default=str))
        return 0 if not summary["failures"] else 1
    except Exception as exc:  # noqa: BLE001
        print(f"Benchmark failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

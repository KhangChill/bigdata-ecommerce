from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from ecom_pipeline.config import GeneratorConfig
from ecom_pipeline.generator import generate
from tests.support import PROJECT_ROOT, clean_generator_rates


DRIVER = r"""
import json
import sys
import traceback
from pathlib import Path

root = Path(sys.argv[1])
sys.path.insert(0, str(root))

import ecom_pipeline.pipeline as pipeline

pipeline.DEFAULT_LOG_DIR = Path(sys.argv[4])
config = pipeline.PipelineConfig(
    input_dir=Path(sys.argv[2]),
    data_dir=Path(sys.argv[3]),
    master="local[1]",
    driver_memory="1g",
    shuffle_partitions=2,
    reject_threshold=float(sys.argv[5]),
    run_id=sys.argv[6],
)
try:
    outcome = pipeline.run_pipeline(config)
    print(json.dumps({
        "exit_code": outcome.exit_code,
        "status": outcome.quality_report["status"],
        "verification_passed": outcome.verification_report["passed"],
        "verification": outcome.verification_report,
        "quality": outcome.quality_report,
        "manifest": outcome.run_manifest,
        "log_file": str(outcome.log_file),
    }, default=str))
except Exception:
    traceback.print_exc()
    raise
"""


def _generate_raw(tmp_path: Path, *, orders: int = 24) -> tuple[Path, dict]:
    raw_dir = tmp_path / "raw"
    config = GeneratorConfig(
        orders=orders,
        seed=7,
        customers=8,
        products=5,
        items_min=1,
        items_max=2,
        output_dir=raw_dir,
        error_rates=clean_generator_rates(),
    )
    manifest = generate(config)
    return raw_dir, manifest


def _run_pipeline(
    tmp_path: Path,
    raw_dir: Path,
    *,
    run_id: str,
    reject_threshold: float = 0.20,
) -> dict:
    data_dir = tmp_path / "data"
    log_dir = tmp_path / "logs"
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"
    existing_pythonpath = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = os.pathsep.join(
        [str(PROJECT_ROOT)] + ([existing_pythonpath] if existing_pythonpath else [])
    )
    command = [
        sys.executable,
        "-c",
        DRIVER,
        str(PROJECT_ROOT),
        str(raw_dir),
        str(data_dir),
        str(log_dir),
        str(reject_threshold),
        run_id,
    ]
    process = subprocess.run(
        command,
        cwd=str(PROJECT_ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=240,
    )
    output_lines = [line for line in process.stdout.splitlines() if line.strip()]
    if process.returncode != 0 or not output_lines:
        pytest.fail(
            f"Pipeline subprocess failed (returncode={process.returncode})\n"
            f"STDOUT:\n{process.stdout}\nSTDERR:\n{process.stderr}"
        )
    result = None
    for line in reversed(output_lines):
        if not line.startswith("{"):
            continue
        try:
            result = json.loads(line)
        except json.JSONDecodeError:
            continue
        break
    if result is None:
        pytest.fail(
            f"Could not parse pipeline result\n"
            f"STDOUT:\n{process.stdout}\nSTDERR:\n{process.stderr}"
        )
    result["data_dir"] = str(data_dir)
    result["raw_dir"] = str(raw_dir)
    return result


@pytest.mark.integration
def test_pipeline_clean_data_end_to_end(spark, tmp_path):
    raw_dir, raw_manifest = _generate_raw(tmp_path)
    result = _run_pipeline(tmp_path, raw_dir, run_id="pytest-clean")

    quality = result["quality"]
    verification = result["verification"]
    expected_items = raw_manifest["files"]["order_items"]["rows_written"]

    assert result["exit_code"] == 0
    assert result["status"] == "PASS"
    assert result["verification_passed"] is True
    assert verification["passed"] is True
    assert all(check["passed"] for check in verification["checks"])
    assert quality["quality_gate"]["total_rejected"] == 0
    assert quality["quality_gate"]["passed"] is True
    assert quality["fact"]["rows"] == expected_items
    assert quality["fact"]["expected_rows_from_counts"] == expected_items
    assert quality["analytics"]["daily_rows"] >= 1
    assert quality["analytics"]["monthly_rows"] >= 1
    assert all(
        stats["valid_rows"] + stats["rejected_rows"] == stats["raw_rows"]
        for stats in quality["cleaning"].values()
    )
    assert all(stats["rejected_rows"] == 0 for stats in quality["cleaning"].values())
    assert all(count == 0 for count in quality["references"].values())
    assert Path(result["log_file"]).exists()

    data_dir = Path(result["data_dir"])
    fact_path = data_dir / "processed" / "fact_order_lines"
    daily_path = data_dir / "analytics" / "daily_sales"
    monthly_path = data_dir / "analytics" / "monthly_category_sales"
    assert fact_path.exists()
    assert daily_path.exists()
    assert monthly_path.exists()

    fact = spark.read.parquet(str(fact_path))
    assert fact.count() == expected_items
    assert "full_name" not in fact.columns
    assert "email" not in fact.columns
    assert (data_dir / "quality" / "quality_report.json").exists()
    assert (data_dir / "quality" / "verification_report.json").exists()
    assert (data_dir / "quality" / "run_manifest.json").exists()


@pytest.mark.integration
def test_pipeline_dirty_data_quarantines_and_fails_quality_gate(spark, tmp_path):
    raw_dir, raw_manifest = _generate_raw(tmp_path)
    orders_json = raw_dir / "orders" / "orders.json"
    customers_csv = raw_dir / "customers" / "customers.csv"

    with orders_json.open("a", encoding="utf-8") as handle:
        handle.write("{this is not valid json]\n")
    customer_lines = customers_csv.read_text(encoding="utf-8").splitlines()
    customer_lines.append(customer_lines[1])
    customers_csv.write_text("\n".join(customer_lines) + "\n", encoding="utf-8")

    result = _run_pipeline(
        tmp_path,
        raw_dir,
        run_id="pytest-dirty",
        reject_threshold=0.0,
    )

    quality = result["quality"]
    expected_items = raw_manifest["files"]["order_items"]["rows_written"]
    assert result["exit_code"] == 1
    assert result["status"] == "FAIL"
    assert result["verification_passed"] is True
    assert quality["quality_gate"]["passed"] is False
    assert quality["quality_gate"]["total_rejected"] >= 2
    assert quality["quality_gate"]["reject_ratio"] > 0
    assert quality["cleaning"]["orders"]["reject_reasons"]["corrupt_record"] == 1
    assert quality["cleaning"]["customers"]["reject_reasons"]["duplicate_primary_key"] == 1
    assert quality["fact"]["rows"] == expected_items

    data_dir = Path(result["data_dir"])
    orders_quarantine = spark.read.parquet(str(data_dir / "quarantine" / "orders"))
    customers_quarantine = spark.read.parquet(str(data_dir / "quarantine" / "customers"))
    assert orders_quarantine.filter("reject_reason = 'corrupt_record'").count() == 1
    assert customers_quarantine.filter("reject_reason = 'duplicate_primary_key'").count() == 1
    assert orders_quarantine.select("table").distinct().collect()[0]["table"] == "orders"
    assert customers_quarantine.select("table").distinct().collect()[0]["table"] == "customers"
    assert Path(result["log_file"]).exists()

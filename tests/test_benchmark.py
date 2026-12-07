import json
from pathlib import Path

import pytest

from ecom_pipeline.benchmark import (
    BenchmarkConfig,
    _expand,
    collect_all_failures,
    summarize,
)
from ecom_pipeline.charts import merge_summaries


def _config(**overrides) -> BenchmarkConfig:
    values = {
        "session_id": "test",
        "scales": [100000],
        "repeats": [2],
        "shuffle_partitions": [16],
        "output_dir": Path("outputs") / "benchmark",
    }
    values.update(overrides)
    return BenchmarkConfig(**values)


def _row(**overrides) -> dict:
    row = {
        "session_id": "test",
        "run_id": "r1",
        "scale_orders": "100000",
        "repeat_index": "1",
        "shuffle_partitions": "16",
        "status": "PASS",
        "exit_code": "0",
        "verification_passed": True,
        "quality_gate_passed": True,
        "generation_sec": "2",
        "pipeline_wall_sec": "10",
        "total_elapsed_sec": "12",
        "throughput_orders_per_sec": "100",
        "reject_ratio": "0.1",
        "input_raw_mb": "5",
        "output_total_mb": "3",
        "output_fact_mb": "2",
        "output_analytics_mb": "0.5",
        "output_quarantine_mb": "0.5",
        "fact_rows": "10",
        "daily_rows": "2",
        "monthly_rows": "1",
        "raw_orders_rows": "20",
        "raw_order_items_rows": "30",
        "raw_customers_rows": "5",
        "raw_products_rows": "4",
    }
    row.update(overrides)
    return row


def test_expand_single_value() -> None:
    assert _expand([3], 3) == [3, 3, 3]


def test_expand_one_value_per_scale() -> None:
    assert _expand([1, 2, 3], 3) == [1, 2, 3]


def test_expand_mismatch_raises() -> None:
    with pytest.raises(ValueError):
        _expand([1, 2], 3)


def test_summarize_medians_and_counts() -> None:
    rows = [
        _row(pipeline_wall_sec="10", total_elapsed_sec="12", throughput_orders_per_sec="100"),
        _row(
            run_id="r2",
            pipeline_wall_sec="20",
            total_elapsed_sec="22",
            throughput_orders_per_sec="50",
        ),
    ]
    summary = summarize(rows, {"platform": "test"}, _config())
    scale = summary["scales"][0]
    assert summary["row_count"] == 2
    assert summary["successful_row_count"] == 2
    assert scale["runs"] == 2
    assert scale["successful_runs"] == 2
    assert scale["pipeline_sec_median"] == 15.0
    assert scale["pipeline_sec_min"] == 10.0
    assert scale["pipeline_sec_max"] == 20.0
    assert scale["throughput_orders_per_sec_median"] == 75.0
    assert scale["all_verification_passed"] is True
    assert scale["fact_rows"] == 10


def test_summarize_records_failures() -> None:
    rows = [
        _row(),
        _row(run_id="r2", status="ERROR", error="boom", pipeline_wall_sec=""),
    ]
    summary = summarize(rows, {}, _config())
    scale = summary["scales"][0]
    assert scale["successful_runs"] == 1
    assert scale["failed_runs"] == 1
    assert summary["row_count"] == 2
    assert summary["successful_row_count"] == 1
    assert summary["failures"][0]["error"] == "boom"


def test_merge_summaries_combines_sessions() -> None:
    low = {
        "session_id": "a",
        "scales": [{"scale_orders": 100000, "shuffle_partitions": 16, "successful_runs": 1}],
        "failures": [
            {
                "run_id": "x",
                "status": "ERROR",
                "error": "e",
                "scale_orders": 100000,
                "repeat_index": 1,
                "shuffle_partitions": 16,
                "log_file": "",
            }
        ],
        "row_count": 2,
        "successful_row_count": 1,
        "environment": {"platform": "test"},
        "config": {},
    }
    high = {
        "session_id": "b",
        "scales": [
            {"scale_orders": 100000, "shuffle_partitions": 16, "successful_runs": 3},
            {"scale_orders": 500000, "shuffle_partitions": 16, "successful_runs": 2},
        ],
        "failures": [],
        "row_count": 5,
        "successful_row_count": 5,
        "environment": {"platform": "test"},
        "config": {},
    }
    merged = merge_summaries([low, high])
    assert merged["session_id"] == "merged"
    assert merged["source_sessions"] == ["a", "b"]
    assert merged["row_count"] == 7
    assert len(merged["scales"]) == 2
    assert merged["scales"][0]["successful_runs"] == 3
    assert merged["failures"][0]["run_id"] == "x"


def test_collect_all_failures_across_sessions(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    for session_id in ("s1", "s2"):
        (runs / session_id).mkdir(parents=True)
    (runs / "s1" / "benchmark_summary.json").write_text(
        json.dumps(
            {
                "session_id": "s1",
                "failures": [{"run_id": "a", "status": "ERROR", "error": "e"}],
            }
        ),
        encoding="utf-8",
    )
    (runs / "s2" / "benchmark_summary.json").write_text(
        json.dumps({"session_id": "s2", "failures": []}),
        encoding="utf-8",
    )
    failures = collect_all_failures(tmp_path)
    assert len(failures) == 1
    assert failures[0]["session_id"] == "s1"
    assert failures[0]["run_id"] == "a"

"""Generate benchmark charts from saved benchmark summary data."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from ecom_pipeline.config import PROJECT_ROOT, utc_now_iso

DEFAULT_SUMMARY = PROJECT_ROOT / "outputs" / "benchmark" / "benchmark_summary.json"
DEFAULT_FIGURE_DIR = PROJECT_ROOT / "outputs" / "figures"
PHASE_ORDER = ["spark_start", "read", "clean", "join", "aggregate", "write", "verify"]
PHASE_LABELS = {
    "spark_start": "Spark start",
    "read": "Read",
    "clean": "Clean",
    "join": "Join/fact",
    "aggregate": "Aggregate",
    "write": "Write",
    "verify": "Verify",
}


def load_summary(path: Path) -> dict:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def merge_summaries(summaries: list[dict]) -> dict:
    if not summaries:
        raise ValueError("At least one summary is required")
    if len(summaries) == 1:
        return summaries[0]
    selected: dict[tuple[int, int], dict] = {}
    failures: list[dict] = []
    for summary in summaries:
        for item in summary.get("scales", []):
            key = (int(item["scale_orders"]), int(item["shuffle_partitions"]))
            current = selected.get(key)
            if current is None or item.get("successful_runs", 0) > current.get(
                "successful_runs", 0
            ):
                selected[key] = item
        failures.extend(summary.get("failures", []))
    merged = {
        "generated_at_utc": utc_now_iso(),
        "session_id": "merged",
        "environment": summaries[0].get("environment", {}),
        "config": summaries[0].get("config", {}),
        "scales": [selected[key] for key in sorted(selected)],
        "failures": failures,
        "row_count": sum(summary.get("row_count", 0) for summary in summaries),
        "successful_row_count": sum(
            summary.get("successful_row_count", 0) for summary in summaries
        ),
        "source_sessions": [summary.get("session_id") for summary in summaries],
    }
    return merged


def _groups(summary: dict) -> dict[int, list[dict]]:
    groups: dict[int, list[dict]] = {}
    for item in summary.get("scales", []):
        if item.get("successful_runs", 0) <= 0:
            continue
        groups.setdefault(int(item["scale_orders"]), []).append(item)
    return dict(sorted(groups.items()))


def _output_path(output_dir: Path, name: str) -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    return output_dir / name


def plot_runtime(groups: dict[int, list[dict]], output_dir: Path) -> Path:
    fig, ax = plt.subplots(figsize=(8, 5))
    partitions = sorted({item["shuffle_partitions"] for items in groups.values() for item in items})
    for partition_count in partitions:
        subset = [
            (scale, item)
            for scale, items in groups.items()
            for item in items
            if item["shuffle_partitions"] == partition_count
        ]
        scales = [scale for scale, _ in subset]
        pipeline = [item["pipeline_sec_median"] for _, item in subset]
        total = [item["total_elapsed_sec_median"] for _, item in subset]
        label_suffix = f" (partitions={partition_count})" if len(partitions) > 1 else ""
        ax.plot(scales, pipeline, marker="o", label=f"Pipeline{label_suffix}")
        ax.plot(scales, total, marker="s", linestyle="--", label=f"Generation + pipeline{label_suffix}")
    ax.set_title("Runtime vs input size")
    ax.set_xlabel("Orders")
    ax.set_ylabel("Median seconds")
    ax.set_xscale("log")
    ax.grid(True, which="both", alpha=0.3)
    ax.legend()
    fig.tight_layout()
    path = _output_path(output_dir, "runtime_vs_size.png")
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_throughput(groups: dict[int, list[dict]], output_dir: Path) -> Path:
    fig, ax = plt.subplots(figsize=(8, 5))
    partitions = sorted({item["shuffle_partitions"] for items in groups.values() for item in items})
    for partition_count in partitions:
        subset = [
            (scale, item)
            for scale, items in groups.items()
            for item in items
            if item["shuffle_partitions"] == partition_count
        ]
        scales = [scale for scale, _ in subset]
        throughput = [item["throughput_orders_per_sec_median"] for _, item in subset]
        label_suffix = f" (partitions={partition_count})" if len(partitions) > 1 else ""
        ax.plot(scales, throughput, marker="o", label=f"Orders/sec{label_suffix}")
    ax.set_title("Pipeline throughput vs input size")
    ax.set_xlabel("Orders")
    ax.set_ylabel("Orders per second (pipeline wall time)")
    ax.set_xscale("log")
    ax.grid(True, which="both", alpha=0.3)
    ax.legend()
    fig.tight_layout()
    path = _output_path(output_dir, "throughput_vs_size.png")
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_output_size(groups: dict[int, list[dict]], output_dir: Path) -> Path:
    fig, ax = plt.subplots(figsize=(8, 5))
    scales = list(groups.keys())
    series = [
        ("input_raw_mb", "Raw input"),
        ("output_fact_mb", "Fact parquet"),
        ("output_analytics_mb", "Analytics parquet"),
        ("output_quarantine_mb", "Quarantine parquet"),
        ("output_total_mb", "Total output"),
    ]
    for field, label in series:
        values = []
        for scale in scales:
            item = groups[scale][0]
            values.append(float(item.get(field) or 0.0))
        ax.plot(scales, values, marker="o", label=label)
    ax.set_title("Data size vs input size")
    ax.set_xlabel("Orders")
    ax.set_ylabel("Megabytes")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.grid(True, which="both", alpha=0.3)
    ax.legend()
    fig.tight_layout()
    path = _output_path(output_dir, "output_size_vs_size.png")
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_phase_breakdown(groups: dict[int, list[dict]], output_dir: Path) -> Path:
    fig, ax = plt.subplots(figsize=(9, 5))
    scales = list(groups.keys())
    labels = [str(scale) for scale in scales]
    bottoms = [0.0] * len(scales)
    for phase in PHASE_ORDER:
        values = [
            float(groups[scale][0].get("phase_medians_sec", {}).get(phase) or 0.0)
            for scale in scales
        ]
        ax.bar(labels, values, bottom=bottoms, label=PHASE_LABELS[phase])
        bottoms = [bottom + value for bottom, value in zip(bottoms, values)]
    residual = []
    for index, scale in enumerate(scales):
        item = groups[scale][0]
        total = float(item.get("pipeline_sec_median") or 0.0)
        recorded = sum(
            float(item.get("phase_medians_sec", {}).get(phase) or 0.0) for phase in PHASE_ORDER
        )
        residual.append(max(total - recorded, 0.0))
    if any(value > 0 for value in residual):
        ax.bar(labels, residual, bottom=bottoms, label="Other/reports")
    ax.set_title("Pipeline phase breakdown (median seconds)")
    ax.set_xlabel("Orders")
    ax.set_ylabel("Median seconds")
    ax.grid(True, axis="y", alpha=0.3)
    ax.legend()
    fig.tight_layout()
    path = _output_path(output_dir, "phase_breakdown.png")
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def generate_charts(summary: dict, output_dir: Path) -> list[Path]:
    groups = _groups(summary)
    if not groups:
        raise ValueError("No successful benchmark runs found in summary; nothing to chart")
    return [
        plot_runtime(groups, output_dir),
        plot_throughput(groups, output_dir),
        plot_output_size(groups, output_dir),
        plot_phase_breakdown(groups, output_dir),
    ]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Generate charts from benchmark summary JSON.")
    parser.add_argument(
        "--summary",
        type=Path,
        nargs="+",
        default=[DEFAULT_SUMMARY],
        help="One or more benchmark_summary.json files",
    )
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_FIGURE_DIR)
    parser.add_argument(
        "--save-merged",
        type=Path,
        default=None,
        help="Optional path to write the merged summary JSON",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    summaries = [load_summary(path) for path in args.summary]
    summary = merge_summaries(summaries)
    if args.save_merged is not None:
        args.save_merged.parent.mkdir(parents=True, exist_ok=True)
        with args.save_merged.open("w", encoding="utf-8") as handle:
            json.dump(summary, handle, ensure_ascii=False, indent=2, default=str)
            handle.write("\n")
    paths = generate_charts(summary, args.output_dir)
    for path in paths:
        print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

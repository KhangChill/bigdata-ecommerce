"""Cấu hình dùng chung cho generator và pipeline."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RAW_DIR = PROJECT_ROOT / "data" / "raw"
DEFAULT_DATA_DIR = PROJECT_ROOT / "data"
DEFAULT_LOG_DIR = PROJECT_ROOT / "outputs" / "logs"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_now_iso() -> str:
    return utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class ErrorRates:
    """Tỷ lệ lỗi áp dụng cho generator (0.0 .. 1.0)."""

    null: float = 0.01
    duplicate: float = 0.01
    orphan: float = 0.005
    invalid_value: float = 0.005
    invalid_timestamp: float = 0.005
    corrupt_json: float = 0.002

    def __post_init__(self) -> None:
        for name, value in vars(self).items():
            if not 0.0 <= float(value) <= 1.0:
                raise ValueError(f"{name} phải nằm trong [0, 1], nhận {value}")

    def as_dict(self) -> dict[str, float]:
        return {name: float(value) for name, value in vars(self).items()}


@dataclass
class GeneratorConfig:
    orders: int = 10_000
    seed: int = 42
    customers: int = 0
    products: int = 0
    items_min: int = 1
    items_max: int = 4
    start_date: str = "2023-01-01"
    end_date: str = "2025-12-31"
    output_dir: Path = DEFAULT_RAW_DIR
    error_rates: ErrorRates = field(default_factory=ErrorRates)

    def __post_init__(self) -> None:
        if self.orders <= 0:
            raise ValueError("orders phải > 0")
        if self.items_min <= 0 or self.items_max < self.items_min:
            raise ValueError("items_min/items_max không hợp lệ")
        if self.customers < 0 or self.products < 0:
            raise ValueError("customers/products phải >= 0")

    def resolved_customers(self) -> int:
        if self.customers:
            return self.customers
        return max(100, min(self.orders, self.orders // 8))

    def resolved_products(self) -> int:
        if self.products:
            return self.products
        return max(50, min(5_000, self.orders // 100))


@dataclass
class PipelineConfig:
    input_dir: Path = DEFAULT_RAW_DIR
    data_dir: Path = DEFAULT_DATA_DIR
    master: str = "local[*]"
    driver_memory: str = "4g"
    shuffle_partitions: int = 16
    reject_threshold: float = 0.20
    run_id: str = ""

    def resolved_run_id(self) -> str:
        return self.run_id or utc_now().strftime("%Y%m%dT%H%M%SZ")

    @property
    def processed_dir(self) -> Path:
        return self.data_dir / "processed"

    @property
    def analytics_dir(self) -> Path:
        return self.data_dir / "analytics"

    @property
    def quarantine_dir(self) -> Path:
        return self.data_dir / "quarantine"

    @property
    def quality_dir(self) -> Path:
        return self.data_dir / "quality"

from __future__ import annotations

import csv
import hashlib
import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from ecom_pipeline.config import ErrorRates, GeneratorConfig
from ecom_pipeline.generator import generate
from ecom_pipeline.schemas import (
    CHANNELS,
    CUSTOMER_FIELDS,
    CUSTOMER_SEGMENTS,
    ORDER_FIELDS,
    ORDER_ITEM_FIELDS,
    ORDER_STATUSES,
    PAYMENT_METHODS,
    PRODUCT_FIELDS,
)
from tests.support import clean_generator_rates


def _config(tmp_path, *, seed=42, orders=40, customers=10, products=6, rates=None):
    return GeneratorConfig(
        orders=orders,
        seed=seed,
        customers=customers,
        products=products,
        items_min=1,
        items_max=3,
        output_dir=tmp_path / "raw",
        error_rates=rates or clean_generator_rates(),
    )


def _read_csv(path):
    with path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _read_json_lines(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def _sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def test_clean_generation_counts_columns_and_manifest(tmp_path):
    config = _config(tmp_path)
    manifest = generate(config)

    customers_path = config.output_dir / "customers" / "customers.csv"
    products_path = config.output_dir / "products" / "products.csv"
    orders_path = config.output_dir / "orders" / "orders.json"
    items_path = config.output_dir / "order_items" / "order_items.csv"

    customers = _read_csv(customers_path)
    products = _read_csv(products_path)
    orders = _read_json_lines(orders_path)
    items = _read_csv(items_path)

    assert len(customers) == 10
    assert len(products) == 6
    assert len(orders) == 40
    assert 40 <= len(items) <= 120
    assert list(customers[0].keys()) == CUSTOMER_FIELDS
    assert list(products[0].keys()) == PRODUCT_FIELDS
    assert list(items[0].keys()) == ORDER_ITEM_FIELDS
    assert set(orders[0].keys()) == set(ORDER_FIELDS)

    customer = customers[0]
    product = products[0]
    order = orders[0]
    item = items[0]
    assert datetime.strptime(customer["signup_date"], "%Y-%m-%d").date() <= date.today()
    assert datetime.fromisoformat(customer["ingested_at"])
    assert customer["segment"] in CUSTOMER_SEGMENTS
    assert customer["country"] == "Vietnam"
    assert Decimal(product["unit_price"]) > 0
    assert product["active"] in {"true", "false"}
    assert order["status"] in ORDER_STATUSES
    assert order["payment_method"] in PAYMENT_METHODS
    assert order["channel"] in CHANNELS
    assert 1 <= int(item["quantity"]) <= 100
    assert Decimal(item["unit_price"]) > 0
    assert Decimal("0.0000") <= Decimal(item["discount_pct"]) <= Decimal("0.9000")

    assert manifest["scale"] == {
        "orders": 40,
        "customers": 10,
        "products": 6,
        "items_per_order_min": 1,
        "items_per_order_max": 3,
        "order_items_base": len(items),
    }
    assert manifest["date_range"] == {"start": "2023-01-01", "end": "2025-12-31"}
    assert manifest["seed"] == 42
    assert manifest["error_rates"] == clean_generator_rates().as_dict()
    assert manifest["injected_counts"] == {}
    assert manifest["generated_at_utc"].endswith("Z")

    assert manifest["files"]["customers"]["rows_written"] == len(customers)
    assert manifest["files"]["products"]["rows_written"] == len(products)
    assert manifest["files"]["orders"]["rows_written"] == len(orders)
    assert manifest["files"]["order_items"]["rows_written"] == len(items)
    for name, info in manifest["files"].items():
        assert info["bytes"] == (config.output_dir / Path(info["path"])).stat().st_size, name
    assert manifest["raw_bytes"] == sum(info["bytes"] for info in manifest["files"].values())
    assert manifest["disk_free_gb_before"] > 0


def test_generation_same_seed_is_reproducible(tmp_path):
    first = _config(tmp_path / "a")
    second = _config(tmp_path / "b")
    generate(first)
    generate(second)

    relative_files = [
        "customers/customers.csv",
        "products/products.csv",
        "orders/orders.json",
        "order_items/order_items.csv",
    ]
    for relative in relative_files:
        assert _sha256(first.output_dir / relative) == _sha256(second.output_dir / relative), relative


def test_different_seed_changes_generated_data(tmp_path):
    first = _config(tmp_path / "a", seed=1)
    second = _config(tmp_path / "b", seed=2)
    generate(first)
    generate(second)

    assert _sha256(first.output_dir / "orders" / "orders.json") != _sha256(
        second.output_dir / "orders" / "orders.json"
    )
    assert _sha256(first.output_dir / "order_items" / "order_items.csv") != _sha256(
        second.output_dir / "order_items" / "order_items.csv"
    )


def test_configured_quality_errors_are_injected(tmp_path):
    rates = ErrorRates(
        null=0.25,
        duplicate=0.25,
        orphan=0.25,
        invalid_value=0.25,
        invalid_timestamp=0.25,
        corrupt_json=0.10,
    )
    config = _config(tmp_path, seed=123, orders=300, customers=20, products=10, rates=rates)
    manifest = generate(config)

    injected = manifest["injected_counts"]
    for reason in ("duplicate", "orphan", "invalid_value", "invalid_timestamp", "corrupt_json"):
        assert injected.get(reason, 0) > 0, reason
    assert manifest["error_rates"] == rates.as_dict()

    orders_path = config.output_dir / "orders" / "orders.json"
    lines = orders_path.read_text(encoding="utf-8").splitlines()
    malformed = 0
    for line in lines:
        try:
            json.loads(line)
        except json.JSONDecodeError:
            malformed += 1
    assert malformed == injected["corrupt_json"]
    assert len(lines) == manifest["files"]["orders"]["rows_written"]

    customers = _read_csv(config.output_dir / "customers" / "customers.csv")
    products = _read_csv(config.output_dir / "products" / "products.csv")
    items = _read_csv(config.output_dir / "order_items" / "order_items.csv")
    assert len(customers) >= 20
    assert len(products) >= 10
    assert len(items) >= manifest["scale"]["order_items_base"]


def test_invalid_error_rate_is_rejected():
    with pytest.raises(ValueError, match="null"):
        ErrorRates(null=1.01)
    with pytest.raises(ValueError):
        GeneratorConfig(orders=0)

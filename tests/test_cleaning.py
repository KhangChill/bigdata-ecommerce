from __future__ import annotations

from datetime import date
from decimal import Decimal

from ecom_pipeline.cleaning import (
    clean_customers,
    clean_order_items,
    clean_orders,
    clean_products,
)
from ecom_pipeline.quality import reject_counts, write_quarantine
from ecom_pipeline.schemas import (
    CUSTOMERS_RAW_SCHEMA,
    ORDER_ITEMS_RAW_SCHEMA,
    ORDERS_RAW_SCHEMA,
    PRODUCTS_RAW_SCHEMA,
    QUARANTINE_SCHEMA,
)
from tests.support import make_raw_frame, parsed_utc_to_local


def customer_record(**overrides):
    record = {
        "customer_id": " CUS00000001 ",
        "full_name": " Nguyen Van A ",
        "email": " A@EXAMPLE.COM ",
        "city": " Ha Noi ",
        "country": " Vietnam ",
        "signup_date": "2024-01-15",
        "segment": " vip ",
        "ingested_at": "2024-02-01T10:00:00",
    }
    record.update(overrides)
    return record


def product_record(**overrides):
    record = {
        "product_id": " PRD00000001 ",
        "product_name": " Wireless Mouse ",
        "category": " Electronics ",
        "brand": " Logitech ",
        "unit_price": "100.50",
        "active": " TRUE ",
        "ingested_at": "2024-02-01T10:00:00",
    }
    record.update(overrides)
    return record


def order_record(**overrides):
    record = {
        "order_id": " ORD0000000001 ",
        "customer_id": " CUS00000001 ",
        "order_ts": "2025-01-15T10:00:00",
        "status": " paid ",
        "payment_method": " credit_card ",
        "channel": " web ",
        "shipping_city": " Da Nang ",
        "currency": " vnd ",
        "ingested_at": "2025-01-15T10:05:00",
    }
    record.update(overrides)
    return record


def item_record(**overrides):
    record = {
        "item_id": " ITM000000000001 ",
        "order_id": " ORD0000000001 ",
        "product_id": " PRD00000001 ",
        "quantity": " 2 ",
        "unit_price": "100.50",
        "discount_pct": "0.1000",
        "ingested_at": "2025-01-15T10:06:00",
    }
    record.update(overrides)
    return record


def test_customers_are_normalized_and_preserved(spark):
    result = clean_customers(
        make_raw_frame(spark, CUSTOMERS_RAW_SCHEMA, [customer_record()])
    )

    assert result.valid.count() == 1
    assert result.rejected.count() == 0
    row = result.valid.first()
    assert row["customer_id"] == "CUS00000001"
    assert row["full_name"] == "Nguyen Van A"
    assert row["email"] == "a@example.com"
    assert row["city"] == "Ha Noi"
    assert row["country"] == "Vietnam"
    assert row["signup_date"] == date(2024, 1, 15)
    assert row["segment"] == "VIP"
    assert row["ingested_at"] == parsed_utc_to_local("2024-02-01T10:00:00")
    assert row["_source_file"] == "pytest-source.csv"


def test_products_are_normalized_and_preserved(spark):
    result = clean_products(
        make_raw_frame(spark, PRODUCTS_RAW_SCHEMA, [product_record()])
    )

    assert result.valid.count() == 1
    assert result.rejected.count() == 0
    row = result.valid.first()
    assert row["product_id"] == "PRD00000001"
    assert row["product_name"] == "Wireless Mouse"
    assert row["category"] == "Electronics"
    assert row["brand"] == "Logitech"
    assert row["unit_price"] == Decimal("100.50")
    assert row["active"] is True


def test_orders_are_normalized_and_preserved(spark):
    result = clean_orders(
        make_raw_frame(spark, ORDERS_RAW_SCHEMA, [order_record()])
    )

    assert result.valid.count() == 1
    assert result.rejected.count() == 0
    row = result.valid.first()
    assert row["order_id"] == "ORD0000000001"
    assert row["customer_id"] == "CUS00000001"
    assert row["status"] == "PAID"
    assert row["payment_method"] == "CREDIT_CARD"
    assert row["channel"] == "WEB"
    assert row["shipping_city"] == "Da Nang"
    assert row["currency"] == "VND"
    assert row["order_ts"] == parsed_utc_to_local("2025-01-15T10:00:00")


def test_order_items_are_normalized_and_preserved(spark):
    result = clean_order_items(
        make_raw_frame(spark, ORDER_ITEMS_RAW_SCHEMA, [item_record()])
    )

    assert result.valid.count() == 1
    assert result.rejected.count() == 0
    row = result.valid.first()
    assert row["item_id"] == "ITM000000000001"
    assert row["quantity"] == 2
    assert row["unit_price"] == Decimal("100.50")
    assert row["discount_pct"] == Decimal("0.1000")


def test_customer_invalid_values_are_quarantined(spark):
    records = [
        customer_record(),
        customer_record(customer_id=" "),
        customer_record(customer_id="CUS2", signup_date="not-a-date"),
        customer_record(customer_id="CUS3", signup_date="2099-01-01"),
        customer_record(customer_id="CUS4", segment="GOLD"),
        customer_record(customer_id="CUS5", city=" "),
        customer_record(customer_id="CUS6", _corrupt_record='{"customer_id": '),
    ]
    result = clean_customers(make_raw_frame(spark, CUSTOMERS_RAW_SCHEMA, records))

    assert result.valid.count() == 1
    assert result.valid.first()["customer_id"] == "CUS00000001"
    assert reject_counts(result.rejected) == {
        "corrupt_record": 1,
        "invalid_cast": 1,
        "invalid_dimension": 1,
        "invalid_segment": 1,
        "invalid_timestamp": 1,
        "null_primary_key": 1,
    }
    assert set(result.rejected.columns) == set(QUARANTINE_SCHEMA.fieldNames())
    assert {row["table"] for row in result.rejected.collect()} == {"customers"}
    assert "CUS00000001" not in {row["record_key"] for row in result.rejected.collect()}


def test_product_invalid_values_are_quarantined(spark):
    records = [
        product_record(),
        product_record(product_id="PRD2", unit_price="0.00"),
        product_record(product_id="PRD3", active="not-a-bool"),
        product_record(product_id="PRD4", category=" "),
        product_record(product_id=" "),
    ]
    result = clean_products(make_raw_frame(spark, PRODUCTS_RAW_SCHEMA, records))

    assert result.valid.count() == 1
    assert reject_counts(result.rejected) == {
        "invalid_cast": 1,
        "invalid_dimension": 1,
        "invalid_price": 1,
        "null_primary_key": 1,
    }


def test_order_invalid_values_are_quarantined(spark):
    records = [
        order_record(),
        order_record(order_id="ORD2", status="PENDING"),
        order_record(order_id="ORD3", payment_method="CASH"),
        order_record(order_id="ORD4", channel="STORE"),
        order_record(order_id="ORD5", currency="USD"),
        order_record(order_id="ORD6", shipping_city=" "),
        order_record(order_id="ORD7", order_ts="2022-12-31T00:00:00"),
        order_record(order_id="ORD8", order_ts="not-a-date"),
        order_record(order_id=" "),
    ]
    result = clean_orders(make_raw_frame(spark, ORDERS_RAW_SCHEMA, records))

    assert result.valid.count() == 1
    assert reject_counts(result.rejected) == {
        "invalid_cast": 1,
        "invalid_channel": 1,
        "invalid_currency": 1,
        "invalid_payment_method": 1,
        "invalid_shipping_city": 1,
        "invalid_status": 1,
        "invalid_timestamp": 1,
        "null_primary_key": 1,
    }


def test_order_item_invalid_values_are_quarantined(spark):
    records = [
        item_record(),
        item_record(item_id="ITM2", quantity="0"),
        item_record(item_id="ITM3", quantity="101"),
        item_record(item_id="ITM4", unit_price="0.00"),
        item_record(item_id="ITM5", discount_pct="1.0000"),
        item_record(item_id="ITM6", quantity="abc"),
        item_record(item_id=" "),
    ]
    result = clean_order_items(
        make_raw_frame(spark, ORDER_ITEMS_RAW_SCHEMA, records)
    )

    assert result.valid.count() == 1
    assert reject_counts(result.rejected) == {
        "invalid_cast": 1,
        "invalid_discount": 1,
        "invalid_price": 1,
        "invalid_quantity": 2,
        "null_primary_key": 1,
    }


def test_corrupt_json_record_is_quarantined(spark):
    result = clean_orders(
        make_raw_frame(
            spark,
            ORDERS_RAW_SCHEMA,
            [{"_corrupt_record": '{"order_id": "ORD1", "customer_id": '}],
        )
    )

    assert result.valid.count() == 0
    assert reject_counts(result.rejected) == {"corrupt_record": 1}


def test_duplicate_keeps_latest_ingested_at(spark):
    records = [
        customer_record(city="Old City", ingested_at="2024-01-01T00:00:00"),
        customer_record(city="New City", ingested_at="2024-02-01T00:00:00"),
    ]
    result = clean_customers(make_raw_frame(spark, CUSTOMERS_RAW_SCHEMA, records))

    assert result.valid.count() == 1
    assert result.valid.first()["city"] == "New City"
    assert result.valid.first()["ingested_at"] == parsed_utc_to_local("2024-02-01T00:00:00")
    rejected = result.rejected.collect()
    assert len(rejected) == 1
    assert rejected[0]["reject_reason"] == "duplicate_primary_key"
    assert rejected[0]["record_key"] == "CUS00000001"


def test_invalid_duplicate_does_not_replace_valid_record(spark):
    records = [
        customer_record(city="Valid City", ingested_at="2024-01-01T00:00:00"),
        customer_record(
            city="Invalid City",
            segment="GOLD",
            ingested_at="2024-02-01T00:00:00",
        ),
    ]
    result = clean_customers(make_raw_frame(spark, CUSTOMERS_RAW_SCHEMA, records))

    assert result.valid.count() == 1
    assert result.valid.first()["city"] == "Valid City"
    assert result.valid.first()["ingested_at"] == parsed_utc_to_local("2024-01-01T00:00:00")
    assert reject_counts(result.rejected) == {"invalid_segment": 1}


def test_rejected_records_are_written_to_quarantine(spark, tmp_path):
    result = clean_customers(
        make_raw_frame(
            spark,
            CUSTOMERS_RAW_SCHEMA,
            [customer_record(), customer_record(customer_id="CUS2", segment="GOLD")],
        )
    )
    output_dir = tmp_path / "quarantine" / "customers"
    write_quarantine(spark, [result.rejected], output_dir)

    read_back = spark.read.parquet(str(output_dir))
    assert read_back.count() == 1
    assert set(read_back.columns) == set(QUARANTINE_SCHEMA.fieldNames())
    row = read_back.first()
    assert row["table"] == "customers"
    assert row["reject_reason"] == "invalid_segment"
    assert row["raw_record"] is not None

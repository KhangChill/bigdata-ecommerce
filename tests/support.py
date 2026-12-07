from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from ecom_pipeline.schemas import SOURCE_FILE_FIELD


PROJECT_ROOT = Path(__file__).resolve().parents[1]


CLEAN_CUSTOMERS_SCHEMA = "customer_id string, city string, country string, segment string"
CLEAN_PRODUCTS_SCHEMA = "product_id string, product_name string, category string, brand string"
CLEAN_ORDERS_SCHEMA = (
    "order_id string, customer_id string, order_ts timestamp, status string, "
    "payment_method string, channel string, shipping_city string, currency string, "
    "ingested_at timestamp"
)
CLEAN_ITEMS_SCHEMA = (
    "item_id string, order_id string, product_id string, quantity int, "
    "unit_price decimal(18,2), discount_pct decimal(5,4), ingested_at timestamp"
)


def make_raw_frame(
    spark: SparkSession,
    schema: StructType,
    records: list[dict],
    source: str = "pytest-source.csv",
) -> DataFrame:
    fields = [field.name for field in schema.fields]
    rows = [
        tuple(record.get(field) for field in fields) + (source,)
        for record in records
    ]
    test_schema = StructType(list(schema.fields) + [StructField(SOURCE_FILE_FIELD, StringType(), True)])
    return spark.createDataFrame(rows, schema=test_schema)


def make_clean_customers(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    return spark.createDataFrame(rows, schema=CLEAN_CUSTOMERS_SCHEMA)


def make_clean_products(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    return spark.createDataFrame(rows, schema=CLEAN_PRODUCTS_SCHEMA)


def make_clean_orders(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    return spark.createDataFrame(rows, schema=CLEAN_ORDERS_SCHEMA)


def make_clean_items(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    return spark.createDataFrame(rows, schema=CLEAN_ITEMS_SCHEMA)


def decimal(value: str) -> Decimal:
    return Decimal(value)


def clean_generator_rates():
    from ecom_pipeline.config import ErrorRates

    return ErrorRates(
        null=0.0,
        duplicate=0.0,
        orphan=0.0,
        invalid_value=0.0,
        invalid_timestamp=0.0,
        corrupt_json=0.0,
    )


def project_file(relative_path: str) -> Path:
    return PROJECT_ROOT / relative_path


def parsed_utc_to_local(value: str) -> datetime:
    parsed = datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
    return datetime.fromtimestamp(parsed.timestamp())

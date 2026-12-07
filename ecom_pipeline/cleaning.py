"""Làm sạch, chuẩn hóa, kiểm tra miền giá trị và deduplicate.

Nguyên tắc:
- Giữ payload gốc để ghi quarantine.
- Thêm cột chuẩn hóa (`*_n`) và cột ép kiểu (`_parsed`).
- Mỗi bản ghi lỗi được gán lý do ưu tiên đầu tiên, không làm dừng job.
- Dedup theo khóa chính, giữ bản ghi có `ingested_at` mới nhất.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DateType, DecimalType, IntegerType, TimestampType
from pyspark.sql.window import Window

from ecom_pipeline.quality import empty_quarantine, make_rejects, union_rejects
from ecom_pipeline.schemas import (
    CHANNELS,
    CORRUPT_FIELD,
    CUSTOMER_FIELDS,
    CUSTOMER_SEGMENTS,
    ORDER_FIELDS,
    ORDER_ITEM_FIELDS,
    ORDER_STATUSES,
    PAYMENT_METHODS,
    PRODUCT_FIELDS,
    SOURCE_FILE_FIELD,
)

MONEY = DecimalType(18, 2)
DISCOUNT = DecimalType(5, 4)


@dataclass
class CleaningResult:
    table: str
    valid: DataFrame
    rejected: DataFrame


def _blank(name: str) -> Column:
    return F.col(name).isNull() | (F.trim(F.col(name)) == "")


def _invalid_cast(raw_name: str, parsed_name: str) -> Column:
    # Các trường này là bắt buộc; NULL/blank/không ép kiểu được đều bị loại.
    return F.col(parsed_name).isNull()


def _issues(*conditions: tuple[Column, str]) -> Column:
    values = [F.when(condition, F.lit(reason)) for condition, reason in conditions]
    return F.filter(F.array(*values), lambda value: value.isNotNull())


def _finish(
    prepared: DataFrame,
    table: str,
    key_name: str,
    payload_cols: list[str],
    valid_columns: list[Column],
) -> CleaningResult:
    invalid = prepared.filter(F.size(F.col("_issues")) > 0)
    candidates = prepared.filter(F.size(F.col("_issues")) == 0)

    window = Window.partitionBy(key_name).orderBy(
        F.col("_ingested_at").desc_nulls_last(),
        F.col(SOURCE_FILE_FIELD).desc_nulls_last(),
    )
    ranked = candidates.withColumn("_rn", F.row_number().over(window))
    duplicates = ranked.filter(F.col("_rn") > 1)
    valid = ranked.filter(F.col("_rn") == 1).select(*valid_columns)

    rejects = [
        invalid.select(
            F.lit(table).alias("table"),
            F.element_at(F.col("_issues"), 1).alias("reject_reason"),
            F.coalesce(F.col(key_name).cast("string"), F.lit("")).alias("record_key"),
            F.to_json(F.struct(*[F.col(name).alias(name) for name in payload_cols])).alias("raw_record"),
            F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("rejected_at"),
        ),
        make_rejects(
            duplicates,
            table=table,
            reason="duplicate_primary_key",
            payload_cols=payload_cols,
            key_col=key_name,
        ),
    ]
    rejected = union_rejects(rejects)
    if rejected is None:
        rejected = empty_quarantine(prepared.sparkSession)
    return CleaningResult(table=table, valid=valid, rejected=rejected)


def clean_customers(raw: DataFrame) -> CleaningResult:
    prepared = (
        raw.withColumn("customer_id_n", F.trim("customer_id"))
        .withColumn("full_name_n", F.trim("full_name"))
        .withColumn("email_n", F.lower(F.trim("email")))
        .withColumn("city_n", F.trim("city"))
        .withColumn("country_n", F.trim("country"))
        .withColumn("signup_date_n", F.trim("signup_date"))
        .withColumn("segment_n", F.upper(F.trim("segment")))
        .withColumn("ingested_at_n", F.trim("ingested_at"))
        .withColumn("_signup_date", F.col("signup_date_n").cast(DateType()))
        .withColumn("_ingested_at", F.col("ingested_at_n").cast(TimestampType()))
    )
    prepared = prepared.withColumn(
        "_issues",
        _issues(
            (F.col(CORRUPT_FIELD).isNotNull(), "corrupt_record"),
            (
                _invalid_cast("signup_date_n", "_signup_date")
                | _invalid_cast("ingested_at_n", "_ingested_at"),
                "invalid_cast",
            ),
            (_blank("customer_id_n"), "null_primary_key"),
            (
                F.col("_signup_date").isNotNull()
                & (
                    (F.col("_signup_date") > F.current_date())
                    | (F.col("_signup_date") < F.lit("2000-01-01").cast(DateType()))
                ),
                "invalid_timestamp",
            ),
            (
                F.col("segment_n").isNull()
                | ~F.col("segment_n").isin(CUSTOMER_SEGMENTS),
                "invalid_segment",
            ),
            (
                _blank("city_n") | _blank("country_n"),
                "invalid_dimension",
            ),
        ),
    )
    return _finish(
        prepared,
        table="customers",
        key_name="customer_id_n",
        payload_cols=CUSTOMER_FIELDS + [CORRUPT_FIELD, SOURCE_FILE_FIELD],
        valid_columns=[
            F.col("customer_id_n").alias("customer_id"),
            F.col("full_name_n").alias("full_name"),
            F.col("email_n").alias("email"),
            F.col("city_n").alias("city"),
            F.col("country_n").alias("country"),
            F.col("_signup_date").alias("signup_date"),
            F.col("segment_n").alias("segment"),
            F.col("_ingested_at").alias("ingested_at"),
            F.col(SOURCE_FILE_FIELD).alias(SOURCE_FILE_FIELD),
        ],
    )


def clean_products(raw: DataFrame) -> CleaningResult:
    prepared = (
        raw.withColumn("product_id_n", F.trim("product_id"))
        .withColumn("product_name_n", F.trim("product_name"))
        .withColumn("category_n", F.trim("category"))
        .withColumn("brand_n", F.trim("brand"))
        .withColumn("unit_price_n", F.trim("unit_price"))
        .withColumn("active_n", F.lower(F.trim("active")))
        .withColumn("ingested_at_n", F.trim("ingested_at"))
        .withColumn("_unit_price", F.col("unit_price_n").cast(MONEY))
        .withColumn("_active", F.col("active_n").cast(BooleanType()))
        .withColumn("_ingested_at", F.col("ingested_at_n").cast(TimestampType()))
    )
    prepared = prepared.withColumn(
        "_issues",
        _issues(
            (F.col(CORRUPT_FIELD).isNotNull(), "corrupt_record"),
            (
                _invalid_cast("unit_price_n", "_unit_price")
                | _invalid_cast("active_n", "_active")
                | _invalid_cast("ingested_at_n", "_ingested_at"),
                "invalid_cast",
            ),
            (_blank("product_id_n"), "null_primary_key"),
            (
                F.col("_unit_price").isNotNull() & (F.col("_unit_price") <= 0),
                "invalid_price",
            ),
            (
                _blank("category_n") | _blank("product_name_n"),
                "invalid_dimension",
            ),
        ),
    )
    return _finish(
        prepared,
        table="products",
        key_name="product_id_n",
        payload_cols=PRODUCT_FIELDS + [CORRUPT_FIELD, SOURCE_FILE_FIELD],
        valid_columns=[
            F.col("product_id_n").alias("product_id"),
            F.col("product_name_n").alias("product_name"),
            F.col("category_n").alias("category"),
            F.col("brand_n").alias("brand"),
            F.col("_unit_price").alias("unit_price"),
            F.col("_active").alias("active"),
            F.col("_ingested_at").alias("ingested_at"),
            F.col(SOURCE_FILE_FIELD).alias(SOURCE_FILE_FIELD),
        ],
    )


def clean_orders(raw: DataFrame) -> CleaningResult:
    prepared = (
        raw.withColumn("order_id_n", F.trim("order_id"))
        .withColumn("customer_id_n", F.trim("customer_id"))
        .withColumn("order_ts_n", F.trim("order_ts"))
        .withColumn("status_n", F.upper(F.trim("status")))
        .withColumn("payment_method_n", F.upper(F.trim("payment_method")))
        .withColumn("channel_n", F.upper(F.trim("channel")))
        .withColumn("shipping_city_n", F.trim("shipping_city"))
        .withColumn("currency_n", F.upper(F.trim("currency")))
        .withColumn("ingested_at_n", F.trim("ingested_at"))
        .withColumn("_order_ts", F.col("order_ts_n").cast(TimestampType()))
        .withColumn("_ingested_at", F.col("ingested_at_n").cast(TimestampType()))
    )
    prepared = prepared.withColumn(
        "_issues",
        _issues(
            (F.col(CORRUPT_FIELD).isNotNull(), "corrupt_record"),
            (
                _invalid_cast("order_ts_n", "_order_ts")
                | _invalid_cast("ingested_at_n", "_ingested_at"),
                "invalid_cast",
            ),
            (_blank("order_id_n"), "null_primary_key"),
            (
                F.col("_order_ts").isNotNull()
                & (
                    (F.col("_order_ts") < F.lit("2023-01-01").cast(TimestampType()))
                    | (F.col("_order_ts") > F.current_timestamp() + F.expr("INTERVAL 1 DAY"))
                ),
                "invalid_timestamp",
            ),
            (
                F.col("status_n").isNull()
                | ~F.col("status_n").isin(ORDER_STATUSES),
                "invalid_status",
            ),
            (
                F.col("payment_method_n").isNull()
                | ~F.col("payment_method_n").isin(PAYMENT_METHODS),
                "invalid_payment_method",
            ),
            (
                F.col("channel_n").isNull()
                | ~F.col("channel_n").isin(CHANNELS),
                "invalid_channel",
            ),
            (_blank("shipping_city_n"), "invalid_shipping_city"),
            (F.col("currency_n").isNull() | (F.col("currency_n") != "VND"), "invalid_currency"),
        ),
    )
    return _finish(
        prepared,
        table="orders",
        key_name="order_id_n",
        payload_cols=ORDER_FIELDS + [CORRUPT_FIELD, SOURCE_FILE_FIELD],
        valid_columns=[
            F.col("order_id_n").alias("order_id"),
            F.col("customer_id_n").alias("customer_id"),
            F.col("_order_ts").alias("order_ts"),
            F.col("status_n").alias("status"),
            F.col("payment_method_n").alias("payment_method"),
            F.col("channel_n").alias("channel"),
            F.col("shipping_city_n").alias("shipping_city"),
            F.col("currency_n").alias("currency"),
            F.col("_ingested_at").alias("ingested_at"),
            F.col(SOURCE_FILE_FIELD).alias(SOURCE_FILE_FIELD),
        ],
    )


def clean_order_items(raw: DataFrame) -> CleaningResult:
    prepared = (
        raw.withColumn("item_id_n", F.trim("item_id"))
        .withColumn("order_id_n", F.trim("order_id"))
        .withColumn("product_id_n", F.trim("product_id"))
        .withColumn("quantity_n", F.trim("quantity"))
        .withColumn("unit_price_n", F.trim("unit_price"))
        .withColumn("discount_pct_n", F.trim("discount_pct"))
        .withColumn("ingested_at_n", F.trim("ingested_at"))
        .withColumn("_quantity", F.col("quantity_n").cast(IntegerType()))
        .withColumn("_unit_price", F.col("unit_price_n").cast(MONEY))
        .withColumn("_discount_pct", F.col("discount_pct_n").cast(DISCOUNT))
        .withColumn("_ingested_at", F.col("ingested_at_n").cast(TimestampType()))
    )
    prepared = prepared.withColumn(
        "_issues",
        _issues(
            (F.col(CORRUPT_FIELD).isNotNull(), "corrupt_record"),
            (
                _invalid_cast("quantity_n", "_quantity")
                | _invalid_cast("unit_price_n", "_unit_price")
                | _invalid_cast("discount_pct_n", "_discount_pct")
                | _invalid_cast("ingested_at_n", "_ingested_at"),
                "invalid_cast",
            ),
            (_blank("item_id_n"), "null_primary_key"),
            (
                F.col("_quantity").isNotNull()
                & ((F.col("_quantity") < 1) | (F.col("_quantity") > 100)),
                "invalid_quantity",
            ),
            (
                F.col("_unit_price").isNotNull() & (F.col("_unit_price") <= 0),
                "invalid_price",
            ),
            (
                F.col("_discount_pct").isNotNull()
                & (
                    (F.col("_discount_pct") < 0)
                    | (F.col("_discount_pct") > F.lit("0.9").cast(DISCOUNT))
                ),
                "invalid_discount",
            ),
        ),
    )
    return _finish(
        prepared,
        table="order_items",
        key_name="item_id_n",
        payload_cols=ORDER_ITEM_FIELDS + [CORRUPT_FIELD, SOURCE_FILE_FIELD],
        valid_columns=[
            F.col("item_id_n").alias("item_id"),
            F.col("order_id_n").alias("order_id"),
            F.col("product_id_n").alias("product_id"),
            F.col("_quantity").alias("quantity"),
            F.col("_unit_price").alias("unit_price"),
            F.col("_discount_pct").alias("discount_pct"),
            F.col("_ingested_at").alias("ingested_at"),
            F.col(SOURCE_FILE_FIELD).alias(SOURCE_FILE_FIELD),
        ],
    )

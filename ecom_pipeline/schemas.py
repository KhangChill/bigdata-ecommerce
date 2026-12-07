"""Schema tường minh cho dữ liệu raw và quarantine.

Raw schema dùng StringType cho mọi trường để:
- không phụ thuộc inferSchema;
- phát hiện được lỗi ép kiểu và cách ly bản ghi;
- giữ nguyên payload gốc khi ghi quarantine.
"""

from __future__ import annotations

from pyspark.sql.types import StringType, StructField, StructType

CUSTOMER_FIELDS = [
    "customer_id",
    "full_name",
    "email",
    "city",
    "country",
    "signup_date",
    "segment",
    "ingested_at",
]
PRODUCT_FIELDS = [
    "product_id",
    "product_name",
    "category",
    "brand",
    "unit_price",
    "active",
    "ingested_at",
]
ORDER_FIELDS = [
    "order_id",
    "customer_id",
    "order_ts",
    "status",
    "payment_method",
    "channel",
    "shipping_city",
    "currency",
    "ingested_at",
]
ORDER_ITEM_FIELDS = [
    "item_id",
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount_pct",
    "ingested_at",
]

CORRUPT_FIELD = "_corrupt_record"
SOURCE_FILE_FIELD = "_source_file"


def _raw_schema(fields: list[str]) -> StructType:
    return StructType(
        [StructField(name, StringType(), True) for name in fields]
        + [StructField(CORRUPT_FIELD, StringType(), True)]
    )


CUSTOMERS_RAW_SCHEMA = _raw_schema(CUSTOMER_FIELDS)
PRODUCTS_RAW_SCHEMA = _raw_schema(PRODUCT_FIELDS)
ORDERS_RAW_SCHEMA = _raw_schema(ORDER_FIELDS)
ORDER_ITEMS_RAW_SCHEMA = _raw_schema(ORDER_ITEM_FIELDS)

QUARANTINE_SCHEMA = StructType(
    [
        StructField("table", StringType(), False),
        StructField("reject_reason", StringType(), False),
        StructField("record_key", StringType(), True),
        StructField("raw_record", StringType(), True),
        StructField("rejected_at", StringType(), False),
    ]
)

ORDER_STATUSES = ["PLACED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]
REVENUE_STATUSES = ["PAID", "SHIPPED", "DELIVERED"]
PAYMENT_METHODS = ["COD", "CREDIT_CARD", "E_WALLET", "BANK_TRANSFER"]
CHANNELS = ["WEB", "MOBILE_APP", "MARKETPLACE"]
CUSTOMER_SEGMENTS = ["NEW", "REGULAR", "VIP"]
CATEGORIES = ["Electronics", "Fashion", "Home & Kitchen", "Beauty", "Sports", "Books"]

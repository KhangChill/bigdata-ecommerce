"""JOIN, kiểm tra khóa ngoại, trường dẫn xuất và tổng hợp."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, LongType

from ecom_pipeline.quality import make_rejects
from ecom_pipeline.schemas import REVENUE_STATUSES

MONEY = DecimalType(20, 2)


@dataclass
class ReferenceResult:
    orders: DataFrame
    items: DataFrame
    rejects: dict[str, list[DataFrame]]
    counts: dict[str, int]


def validate_references(
    orders: DataFrame,
    customers: DataFrame,
    items: DataFrame,
    products: DataFrame,
) -> ReferenceResult:
    customer_keys = F.broadcast(customers.select("customer_id").distinct())
    product_keys = F.broadcast(products.select("product_id").distinct())

    orphan_customers = orders.join(customer_keys, "customer_id", "left_anti")
    orders_ok = orders.join(customer_keys, "customer_id", "left_semi")

    order_keys = orders_ok.select("order_id").distinct()
    orphan_orders = items.join(order_keys, "order_id", "left_anti")
    items_after_order = items.join(order_keys, "order_id", "left_semi")

    orphan_products = items_after_order.join(product_keys, "product_id", "left_anti")
    items_ok = items_after_order.join(product_keys, "product_id", "left_semi")

    rejects = {
        "orders": [
            make_rejects(
                orphan_customers,
                "orders",
                "orphan_customer",
                orders.columns,
                "order_id",
            )
        ],
        "order_items": [
            make_rejects(
                orphan_orders,
                "order_items",
                "orphan_order",
                items.columns,
                "item_id",
            ),
            make_rejects(
                orphan_products,
                "order_items",
                "orphan_product",
                items.columns,
                "item_id",
            ),
        ],
    }
    counts = {
        "orphan_customer": orphan_customers.count(),
        "orphan_order": orphan_orders.count(),
        "orphan_product": orphan_products.count(),
    }
    return ReferenceResult(orders=orders_ok, items=items_ok, rejects=rejects, counts=counts)


def build_fact_order_lines(
    orders: DataFrame,
    customers: DataFrame,
    items: DataFrame,
    products: DataFrame,
) -> DataFrame:
    joined = (
        items.alias("i")
        .join(orders.alias("o"), "order_id", "inner")
        .join(customers.alias("c"), "customer_id", "inner")
        .join(products.alias("p"), "product_id", "inner")
    )

    gross = F.round(
        F.col("i.quantity").cast(DecimalType(18, 2)) * F.col("i.unit_price"), 2
    ).cast(MONEY)
    discount = F.round(gross * F.col("i.discount_pct"), 2).cast(MONEY)
    net = F.round(gross - discount, 2).cast(MONEY)

    return joined.select(
        F.col("i.item_id").alias("item_id"),
        F.col("i.order_id").alias("order_id"),
        F.col("customer_id").alias("customer_id"),
        F.col("i.product_id").alias("product_id"),
        F.col("o.order_ts").alias("order_ts"),
        F.to_date(F.col("o.order_ts")).alias("order_date"),
        F.date_format(F.col("o.order_ts"), "yyyy-MM").alias("order_month"),
        F.col("o.status").alias("status"),
        F.col("o.payment_method").alias("payment_method"),
        F.col("o.channel").alias("channel"),
        F.col("o.shipping_city").alias("shipping_city"),
        F.col("o.currency").alias("currency"),
        F.col("c.city").alias("customer_city"),
        F.col("c.country").alias("customer_country"),
        F.col("c.segment").alias("customer_segment"),
        F.col("p.product_name").alias("product_name"),
        F.col("p.category").alias("category"),
        F.col("p.brand").alias("brand"),
        F.col("i.quantity").alias("quantity"),
        F.col("i.unit_price").alias("unit_price"),
        F.col("i.discount_pct").alias("discount_pct"),
        gross.alias("gross_amount"),
        discount.alias("discount_amount"),
        net.alias("net_amount"),
        F.col("o.status").isin(REVENUE_STATUSES).alias("is_revenue_sale"),
        F.col("i.ingested_at").alias("ingested_at"),
    )


def build_daily_sales(fact: DataFrame) -> DataFrame:
    revenue = fact.filter(F.col("is_revenue_sale"))
    aggregated = revenue.groupBy("order_date").agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").cast(LongType()).alias("units_sold"),
        F.sum("gross_amount").cast(MONEY).alias("gross_revenue"),
        F.sum("discount_amount").cast(MONEY).alias("discount_amount"),
        F.sum("net_amount").cast(MONEY).alias("net_revenue"),
    )
    return aggregated.withColumn(
        "avg_order_value",
        F.when(
            F.col("total_orders") > 0,
            F.round(F.col("net_revenue") / F.col("total_orders"), 2),
        )
        .otherwise(F.lit(0).cast(MONEY))
        .cast(MONEY),
    )


def build_monthly_category_sales(fact: DataFrame) -> DataFrame:
    revenue = fact.filter(F.col("is_revenue_sale"))
    return revenue.groupBy("order_month", "category").agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").cast(LongType()).alias("units_sold"),
        F.sum("gross_amount").cast(MONEY).alias("gross_revenue"),
        F.sum("discount_amount").cast(MONEY).alias("discount_amount"),
        F.sum("net_amount").cast(MONEY).alias("net_revenue"),
    )

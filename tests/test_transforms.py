from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from ecom_pipeline.quality import reject_counts, union_rejects
from ecom_pipeline.transforms import (
    build_daily_sales,
    build_fact_order_lines,
    build_monthly_category_sales,
    validate_references,
)
from tests.support import (
    decimal,
    make_clean_customers,
    make_clean_items,
    make_clean_orders,
    make_clean_products,
)


def _customers(spark):
    return make_clean_customers(
        spark,
        [
            ("CUS1", "Ha Noi", "Vietnam", "VIP"),
            ("CUS2", "Da Nang", "Vietnam", "NEW"),
        ],
    )


def _products(spark):
    return make_clean_products(
        spark,
        [
            ("PRD1", "Wireless Mouse", "Electronics", "Logitech"),
            ("PRD2", "T-Shirt", "Fashion", "LocalBrand"),
        ],
    )


def _orders(spark):
    return make_clean_orders(
        spark,
        [
            (
                "ORD1",
                "CUS1",
                datetime(2025, 1, 15, 10, 0),
                "PAID",
                "CREDIT_CARD",
                "WEB",
                "Ha Noi",
                "VND",
                datetime(2025, 1, 15, 10, 1),
            ),
            (
                "ORD2",
                "CUS2",
                datetime(2025, 2, 1, 9, 0),
                "DELIVERED",
                "COD",
                "MOBILE_APP",
                "Da Nang",
                "VND",
                datetime(2025, 2, 1, 9, 1),
            ),
            (
                "ORD3",
                "CUS1",
                datetime(2025, 3, 1, 8, 0),
                "CANCELLED",
                "E_WALLET",
                "WEB",
                "Ha Noi",
                "VND",
                datetime(2025, 3, 1, 8, 1),
            ),
        ],
    )


def _items(spark, *, with_orphans=False):
    rows = [
        (
            "ITM1",
            "ORD1",
            "PRD1",
            2,
            decimal("100.00"),
            decimal("0.1000"),
            datetime(2025, 1, 15, 10, 2),
        ),
        (
            "ITM2",
            "ORD1",
            "PRD2",
            1,
            decimal("50.25"),
            decimal("0.0000"),
            datetime(2025, 1, 15, 10, 3),
        ),
        (
            "ITM3",
            "ORD2",
            "PRD1",
            3,
            decimal("100.00"),
            decimal("0.1500"),
            datetime(2025, 2, 1, 9, 2),
        ),
        (
            "ITM4",
            "ORD3",
            "PRD1",
            1,
            decimal("100.00"),
            decimal("0.0000"),
            datetime(2025, 3, 1, 8, 2),
        ),
    ]
    if with_orphans:
        rows.extend(
            [
                (
                    "ITM5",
                    "ORD-MISSING",
                    "PRD1",
                    1,
                    decimal("10.00"),
                    decimal("0.0000"),
                    datetime(2025, 1, 1, 0, 0),
                ),
                (
                    "ITM6",
                    "ORD1",
                    "PRD-MISSING",
                    1,
                    decimal("10.00"),
                    decimal("0.0000"),
                    datetime(2025, 1, 1, 0, 0),
                ),
            ]
        )
    return make_clean_items(spark, rows)


def test_reference_validation_keeps_valid_rows_and_reports_orphans(spark):
    orders = _orders(spark).union(
        make_clean_orders(
            spark,
            [
                (
                    "ORD4",
                    "CUS-MISSING",
                    datetime(2025, 4, 1, 0, 0),
                    "PLACED",
                    "COD",
                    "WEB",
                    "Ha Noi",
                    "VND",
                    datetime(2025, 4, 1, 0, 1),
                )
            ],
        )
    )
    references = validate_references(
        orders=orders,
        customers=_customers(spark),
        items=_items(spark, with_orphans=True),
        products=_products(spark),
    )

    assert {row["order_id"] for row in references.orders.collect()} == {"ORD1", "ORD2", "ORD3"}
    assert {row["item_id"] for row in references.items.collect()} == {
        "ITM1",
        "ITM2",
        "ITM3",
        "ITM4",
    }
    assert references.counts == {
        "orphan_customer": 1,
        "orphan_order": 1,
        "orphan_product": 1,
    }
    assert len(references.rejects["orders"]) == 1
    assert len(references.rejects["order_items"]) == 2
    assert reject_counts(union_rejects(references.rejects["orders"])) == {
        "orphan_customer": 1
    }
    assert reject_counts(union_rejects(references.rejects["order_items"])) == {
        "orphan_order": 1,
        "orphan_product": 1,
    }


def test_fact_line_amounts_statuses_and_no_pii(spark):
    fact = build_fact_order_lines(
        orders=_orders(spark),
        customers=_customers(spark),
        items=_items(spark),
        products=_products(spark),
    )
    rows = {row["item_id"]: row for row in fact.collect()}

    assert set(rows) == {"ITM1", "ITM2", "ITM3", "ITM4"}
    first = rows["ITM1"]
    assert first["order_date"] == date(2025, 1, 15)
    assert first["order_month"] == "2025-01"
    assert first["status"] == "PAID"
    assert first["customer_city"] == "Ha Noi"
    assert first["customer_country"] == "Vietnam"
    assert first["customer_segment"] == "VIP"
    assert first["product_name"] == "Wireless Mouse"
    assert first["category"] == "Electronics"
    assert first["brand"] == "Logitech"
    assert first["quantity"] == 2
    assert first["unit_price"] == Decimal("100.00")
    assert first["discount_pct"] == Decimal("0.1000")
    assert first["gross_amount"] == Decimal("200.00")
    assert first["discount_amount"] == Decimal("20.00")
    assert first["net_amount"] == Decimal("180.00")
    assert first["is_revenue_sale"] is True

    zero_discount = rows["ITM2"]
    assert zero_discount["discount_amount"] == Decimal("0.00")
    assert zero_discount["gross_amount"] == zero_discount["net_amount"] == Decimal("50.25")

    assert rows["ITM3"]["net_amount"] == Decimal("255.00")
    assert rows["ITM3"]["is_revenue_sale"] is True
    assert rows["ITM4"]["status"] == "CANCELLED"
    assert rows["ITM4"]["net_amount"] == Decimal("100.00")
    assert rows["ITM4"]["is_revenue_sale"] is False
    assert "full_name" not in fact.columns
    assert "email" not in fact.columns


def test_daily_and_monthly_sales_exclude_non_revenue_statuses(spark):
    fact = build_fact_order_lines(
        orders=_orders(spark),
        customers=_customers(spark),
        items=_items(spark),
        products=_products(spark),
    )
    daily = {
        row["order_date"]: row
        for row in build_daily_sales(fact).collect()
    }
    monthly = {
        (row["order_month"], row["category"]): row
        for row in build_monthly_category_sales(fact).collect()
    }

    assert set(daily) == {date(2025, 1, 15), date(2025, 2, 1)}
    january = daily[date(2025, 1, 15)]
    assert january["total_orders"] == 1
    assert january["units_sold"] == 3
    assert january["gross_revenue"] == Decimal("250.25")
    assert january["discount_amount"] == Decimal("20.00")
    assert january["net_revenue"] == Decimal("230.25")
    assert january["avg_order_value"] == Decimal("230.25")

    february = daily[date(2025, 2, 1)]
    assert february["total_orders"] == 1
    assert february["units_sold"] == 3
    assert february["net_revenue"] == Decimal("255.00")

    assert set(monthly) == {
        ("2025-01", "Electronics"),
        ("2025-01", "Fashion"),
        ("2025-02", "Electronics"),
    }
    assert monthly[("2025-01", "Electronics")]["net_revenue"] == Decimal("180.00")
    assert monthly[("2025-01", "Fashion")]["net_revenue"] == Decimal("50.25")
    assert monthly[("2025-02", "Electronics")]["net_revenue"] == Decimal("255.00")
    assert all(row["net_revenue"] != Decimal("100.00") for row in monthly.values())


def test_reference_validation_does_not_allow_orphan_products_in_fact(spark):
    references = validate_references(
        orders=_orders(spark),
        customers=_customers(spark),
        items=_items(spark, with_orphans=True),
        products=_products(spark),
    )
    fact = build_fact_order_lines(
        orders=references.orders,
        customers=_customers(spark),
        items=references.items,
        products=_products(spark),
    )

    assert fact.count() == 4
    assert set(row["item_id"] for row in fact.collect()) == {
        "ITM1",
        "ITM2",
        "ITM3",
        "ITM4",
    }
    assert references.counts["orphan_product"] == 1
    assert references.counts["orphan_order"] == 1

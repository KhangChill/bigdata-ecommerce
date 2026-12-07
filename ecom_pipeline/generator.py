"""Sinh dữ liệu thương mại điện tử mô phỏng, có seed và tỷ lệ lỗi cấu hình."""

from __future__ import annotations

import argparse
import csv
import json
import logging
import random
import shutil
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ecom_pipeline.config import (
    DEFAULT_RAW_DIR,
    ErrorRates,
    GeneratorConfig,
    utc_now_iso,
)
from ecom_pipeline.io_utils import dir_size_bytes, ensure_disk_space, write_json_file
from ecom_pipeline.schemas import (
    CATEGORIES,
    CHANNELS,
    CUSTOMER_FIELDS,
    CUSTOMER_SEGMENTS,
    ORDER_FIELDS,
    ORDER_ITEM_FIELDS,
    ORDER_STATUSES,
    PAYMENT_METHODS,
    PRODUCT_FIELDS,
)

logger = logging.getLogger("ecom_pipeline.generator")

FIRST_NAMES = [
    "An", "Bao", "Binh", "Chi", "Cuong", "Dung", "Giang", "Ha", "Hai", "Hanh",
    "Hieu", "Hoa", "Huy", "Khanh", "Lan", "Linh", "Long", "Mai", "Minh", "Nam",
    "Nga", "Ngan", "Nhung", "Phong", "Phuong", "Quan", "Quang", "Quynh", "Son", "Tam",
    "Thanh", "Thao", "Thinh", "Thu", "Trang", "Trung", "Tuan", "Van", "Vy", "Yen",
]
MIDDLE_NAMES = ["Van", "Thi", "Minh", "Ngoc", "Duc", "Hoang", "Thu", "Anh", "Bao", "Gia"]
LAST_NAMES = [
    "Nguyen", "Tran", "Le", "Pham", "Hoang", "Huynh", "Phan", "Vu", "Vo", "Dang",
    "Bui", "Do", "Ho", "Ngo", "Duong", "Ly", "Truong", "Dinh", "Le", "Mai",
]
CITIES = [
    "Ho Chi Minh City", "Ha Noi", "Da Nang", "Hai Phong", "Can Tho",
    "Binh Duong", "Dong Nai", "Khanh Hoa", "Nghe An", "Thanh Hoa",
]
EMAIL_DOMAINS = ["example.com", "mail.test", "shopmail.vn"]
BRANDS = {
    "Electronics": ["Logitech", "Samsung", "Sony", "Anker", "Xiaomi", "Asus", "Dell"],
    "Fashion": ["Zara", "Uniqlo", "H&M", "LocalBrand", "Nike", "Adidas"],
    "Home & Kitchen": ["Lock&Lock", "Philips", "Sunhouse", "IKEA", "Tefal"],
    "Beauty": ["L'Oreal", "Innisfree", "Cocoon", "The Ordinary", "Maybelline"],
    "Sports": ["Nike", "Adidas", "Decathlon", "Puma", "Wilson"],
    "Books": ["NXB Tre", "NXB Kim Dong", "Alpha Books", "NXB Giao Duc"],
}
PRODUCT_TEMPLATES = {
    "Electronics": ["Wireless Mouse", "Bluetooth Headphone", "USB-C Charger", "Smart Watch", "Laptop Stand", "Power Bank", "Mechanical Keyboard"],
    "Fashion": ["Cotton T-Shirt", "Slim Jeans", "Running Shoes", "Canvas Backpack", "Summer Dress", "Leather Belt"],
    "Home & Kitchen": ["Non-stick Pan", "Ceramic Bowl Set", "Air Fryer", "Table Lamp", "Vacuum Bottle", "Storage Box"],
    "Beauty": ["Face Cleanser", "Sunscreen SPF50", "Lip Balm", "Hair Shampoo", "Body Lotion", "Makeup Brush Set"],
    "Sports": ["Yoga Mat", "Football", "Dumbbell Set", "Cycling Gloves", "Tennis Racket", "Water Bottle"],
    "Books": ["Big Data Basics", "Python for Beginners", "Business Story", "Children Book", "English Grammar", "Data Engineering Guide"],
}
PRICE_RANGES = {
    "Electronics": (250_000, 25_000_000),
    "Fashion": (120_000, 3_000_000),
    "Home & Kitchen": (90_000, 5_000_000),
    "Beauty": (60_000, 1_800_000),
    "Sports": (80_000, 4_000_000),
    "Books": (45_000, 450_000),
}
DISCOUNTS = [0.0, 0.0, 0.0, 0.05, 0.10, 0.15, 0.20, 0.30]
STATUS_WEIGHTS = [0.10, 0.15, 0.15, 0.45, 0.10, 0.05]
PAYMENT_WEIGHTS = [0.30, 0.30, 0.30, 0.10]
CHANNEL_WEIGHTS = [0.35, 0.50, 0.15]
SEGMENT_WEIGHTS = [0.20, 0.65, 0.15]


def _iso(value: datetime) -> str:
    return value.strftime("%Y-%m-%dT%H:%M:%S")


def _date(value: datetime) -> str:
    return value.strftime("%Y-%m-%d")


def _money(value: float) -> str:
    return f"{value:.2f}"


def _later_iso(value: str, hours: int = 1) -> str:
    try:
        return _iso(datetime.fromisoformat(value) + timedelta(hours=hours))
    except (TypeError, ValueError):
        return "2099-01-01T00:00:00"


def _maybe_null(record: dict, rng: random.Random, rate: float, as_json: bool) -> None:
    if rng.random() >= rate:
        return
    key = rng.choice(list(record.keys()))
    record[key] = None if as_json else ""


def _apply_invalid_timestamp(
    record: dict,
    rng: random.Random,
    rate: float,
    field: str,
    as_json: bool,
) -> bool:
    if rng.random() >= rate:
        return False
    record[field] = None if as_json else "not-a-date"
    if rng.random() < 0.5:
        record[field] = "2099-01-01T00:00:00" if field == "order_ts" else "2099-01-01"
    return True


def _apply_invalid_value(record: dict, rng: random.Random, rate: float, table: str) -> bool:
    if rng.random() >= rate:
        return False
    if table == "orders":
        record["status"] = rng.choice(["UNKNOWN", "pending", "DONE?"])
    elif table == "products":
        record["unit_price"] = rng.choice([0.0, -1000.0, "ABC"])
    elif table == "order_items":
        field = rng.choice(["quantity", "unit_price", "discount_pct"])
        if field == "quantity":
            record["quantity"] = rng.choice([0, -2, 1000, "ABC"])
        elif field == "unit_price":
            record["unit_price"] = rng.choice([0.0, -5000.0, "N/A"])
        else:
            record["discount_pct"] = rng.choice([1.5, -0.2, "x"])
    elif table == "customers":
        record["segment"] = rng.choice(["GOLD", "UNKNOWN", ""])
    return True


def _apply_orphan(record: dict, rng: random.Random, rate: float, table: str) -> bool:
    if rng.random() >= rate:
        return False
    if table == "orders":
        record["customer_id"] = "CUS99999999"
    elif table == "order_items":
        if rng.random() < 0.6:
            record["order_id"] = "ORD9999999999"
        else:
            record["product_id"] = "PRD99999999"
    return True


class _TableWriter:
    def __init__(self, path: Path, header: list[str] | None = None) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = None
        self._csv_writer = None
        self._header = header
        self.rows = 0
        self._open()

    def _open(self) -> None:
        if self.path.suffix == ".csv":
            self._handle = self.path.open("w", encoding="utf-8", newline="")
            self._csv_writer = csv.writer(self._handle, lineterminator="\n")
            if self._header:
                self._csv_writer.writerow(self._header)
        else:
            self._handle = self.path.open("w", encoding="utf-8")

    def write(self, record: dict) -> None:
        if self._csv_writer is not None:
            self._csv_writer.writerow([record.get(name, "") for name in self._header])
        else:
            self._handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        self.rows += 1

    def write_corrupt_json(self, raw_line: str) -> None:
        if self._csv_writer is not None:
            raise TypeError("Chỉ orders JSON mới ghi dòng hỏng")
        self._handle.write(raw_line + "\n")
        self.rows += 1

    def close(self) -> None:
        if self._handle is not None:
            self._handle.close()


def generate(config: GeneratorConfig) -> dict:
    rng = random.Random(config.seed)
    rates = config.error_rates
    output_dir = Path(config.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    n_customers = config.resolved_customers()
    n_products = config.resolved_products()
    avg_items = (config.items_min + config.items_max) / 2
    estimated_gb = (config.orders * (avg_items * 120 + 550)) / (1024**3) * 2.5
    required_gb = max(0.5, estimated_gb * 3)
    free_before = ensure_disk_space(output_dir, required_gb, "sinh dữ liệu raw")

    start = datetime.fromisoformat(config.start_date).replace(tzinfo=None)
    end = (
        datetime.fromisoformat(config.end_date).replace(tzinfo=None)
        if config.end_date
        else datetime.now(timezone.utc).replace(tzinfo=None)
    )
    if end <= start:
        raise ValueError("end_date phải sau start_date")
    total_seconds = int((end - start).total_seconds())
    signup_start = datetime(2021, 1, 1)
    signup_end = datetime(2022, 12, 31)

    counters: Counter[str] = Counter()

    logger.info("Sinh customers: %s", n_customers)
    customers: list[dict] = []
    for idx in range(1, n_customers + 1):
        customer_id = f"CUS{idx:08d}"
        first = rng.choice(FIRST_NAMES)
        middle = rng.choice(MIDDLE_NAMES)
        last = rng.choice(LAST_NAMES)
        full_name = f"{last} {middle} {first}"
        signup = signup_start + timedelta(seconds=rng.randint(0, int((signup_end - signup_start).total_seconds())))
        record = {
            "customer_id": customer_id,
            "full_name": full_name,
            "email": f"{first.lower()}.{last.lower()}{idx}@{rng.choice(EMAIL_DOMAINS)}",
            "city": rng.choice(CITIES),
            "country": "Vietnam",
            "signup_date": _date(signup),
            "segment": rng.choices(CUSTOMER_SEGMENTS, weights=SEGMENT_WEIGHTS, k=1)[0],
            "ingested_at": _iso(signup + timedelta(days=rng.randint(0, 30), seconds=rng.randint(0, 86_399))),
        }
        _maybe_null(record, rng, rates.null, as_json=False)
        if _apply_invalid_timestamp(record, rng, rates.invalid_timestamp, "signup_date", as_json=False):
            counters["invalid_timestamp"] += 1
        if any(str(record.get(name, "")).strip() == "" for name in ("customer_id",)):
            counters["null_key"] += 1
        if _apply_invalid_value(record, rng, rates.invalid_value, "customers"):
            counters["invalid_value"] += 1
        customers.append(record)

    products: list[dict] = []
    logger.info("Sinh products: %s", n_products)
    for idx in range(1, n_products + 1):
        product_id = f"PRD{idx:08d}"
        category = rng.choice(CATEGORIES)
        low, high = PRICE_RANGES[category]
        price = float(round(rng.uniform(low, high), -2))
        if price <= 0:
            price = float(low)
        record = {
            "product_id": product_id,
            "product_name": f"{rng.choice(PRODUCT_TEMPLATES[category])} {idx % 97 + 1}",
            "category": category,
            "brand": rng.choice(BRANDS[category]),
            "unit_price": _money(price),
            "active": "true" if rng.random() < 0.92 else "false",
            "ingested_at": _iso(datetime(2022, 12, 1) + timedelta(seconds=rng.randint(0, 31 * 86_400))),
        }
        _maybe_null(record, rng, rates.null, as_json=False)
        if _apply_invalid_value(record, rng, rates.invalid_value, "products"):
            counters["invalid_value"] += 1
        products.append(record)

    customers_writer = _TableWriter(output_dir / "customers" / "customers.csv", CUSTOMER_FIELDS)
    products_writer = _TableWriter(output_dir / "products" / "products.csv", PRODUCT_FIELDS)
    orders_writer = _TableWriter(output_dir / "orders" / "orders.json")
    items_writer = _TableWriter(output_dir / "order_items" / "order_items.csv", ORDER_ITEM_FIELDS)

    try:
        for record in customers:
            customers_writer.write(record)
            if rng.random() < rates.duplicate:
                duplicate = dict(record)
                duplicate["ingested_at"] = _later_iso(record["ingested_at"])
                counters["duplicate"] += 1
                customers_writer.write(duplicate)

        for record in products:
            products_writer.write(record)
            if rng.random() < rates.duplicate:
                duplicate = dict(record)
                duplicate["ingested_at"] = _later_iso(record["ingested_at"])
                products_writer.write(duplicate)
                counters["duplicate"] += 1

        logger.info("Sinh orders: %s (items trung bình %.2f)", config.orders, avg_items)
        item_counter = 0
        for order_idx in range(1, config.orders + 1):
            order_id = f"ORD{order_idx:010d}"
            customer = customers[rng.randrange(len(customers))]
            order_dt = start + timedelta(seconds=rng.randrange(total_seconds))
            ingested = order_dt + timedelta(seconds=rng.randint(0, 172_800))
            status = rng.choices(ORDER_STATUSES, weights=STATUS_WEIGHTS, k=1)[0]
            order = {
                "order_id": order_id,
                "customer_id": customer["customer_id"],
                "order_ts": _iso(order_dt),
                "status": status,
                "payment_method": rng.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS, k=1)[0],
                "channel": rng.choices(CHANNELS, weights=CHANNEL_WEIGHTS, k=1)[0],
                "shipping_city": rng.choice(CITIES),
                "currency": "VND",
                "ingested_at": _iso(ingested),
            }
            _maybe_null(order, rng, rates.null, as_json=True)
            if _apply_orphan(order, rng, rates.orphan, "orders"):
                counters["orphan"] += 1
            if _apply_invalid_value(order, rng, rates.invalid_value, "orders"):
                counters["invalid_value"] += 1
            if _apply_invalid_timestamp(order, rng, rates.invalid_timestamp, "order_ts", as_json=True):
                counters["invalid_timestamp"] += 1

            corrupt = rng.random() < rates.corrupt_json
            if corrupt:
                corrupt_key = order["order_id"] if order.get("order_id") else "ORD0000000000"
                orders_writer.write_corrupt_json(f'{{"order_id": "{corrupt_key}", "customer_id": ')
                counters["corrupt_json"] += 1
            else:
                orders_writer.write(order)
                if rng.random() < rates.duplicate:
                    duplicate = dict(order)
                    duplicate["ingested_at"] = _iso(ingested + timedelta(hours=1))
                    orders_writer.write(duplicate)
                    counters["duplicate"] += 1

            n_items = rng.randint(config.items_min, config.items_max)
            for _ in range(n_items):
                item_counter += 1
                product = products[rng.randrange(len(products))]
                sold_dt = order_dt + timedelta(minutes=rng.randint(0, 120))
                base_price = product["unit_price"]
                try:
                    base_price = float(base_price)
                except (TypeError, ValueError):
                    base_price = 100_000.0
                if base_price <= 0:
                    base_price = 100_000.0
                price = base_price * rng.uniform(0.95, 1.05)
                item = {
                    "item_id": f"ITM{item_counter:012d}",
                    "order_id": order_id,
                    "product_id": product["product_id"],
                    "quantity": rng.randint(1, 5),
                    "unit_price": _money(price),
                    "discount_pct": f"{rng.choice(DISCOUNTS):.4f}",
                    "ingested_at": _iso(sold_dt + timedelta(seconds=rng.randint(0, 172_800))),
                }
                _maybe_null(item, rng, rates.null, as_json=False)
                if _apply_orphan(item, rng, rates.orphan, "order_items"):
                    counters["orphan"] += 1
                if _apply_invalid_value(item, rng, rates.invalid_value, "order_items"):
                    counters["invalid_value"] += 1
                items_writer.write(item)
                if rng.random() < rates.duplicate:
                    items_writer.write(dict(item))
                    counters["duplicate"] += 1
    finally:
        for writer in (customers_writer, products_writer, orders_writer, items_writer):
            writer.close()

    files = {
        "customers": {
            "path": "customers/customers.csv",
            "rows_written": customers_writer.rows,
            "bytes": (output_dir / "customers" / "customers.csv").stat().st_size,
        },
        "products": {
            "path": "products/products.csv",
            "rows_written": products_writer.rows,
            "bytes": (output_dir / "products" / "products.csv").stat().st_size,
        },
        "orders": {
            "path": "orders/orders.json",
            "rows_written": orders_writer.rows,
            "bytes": (output_dir / "orders" / "orders.json").stat().st_size,
        },
        "order_items": {
            "path": "order_items/order_items.csv",
            "rows_written": items_writer.rows,
            "bytes": (output_dir / "order_items" / "order_items.csv").stat().st_size,
        },
    }
    manifest = {
        "generator_version": "1.0.0",
        "generated_at_utc": utc_now_iso(),
        "seed": config.seed,
        "scale": {
            "orders": config.orders,
            "customers": n_customers,
            "products": n_products,
            "items_per_order_min": config.items_min,
            "items_per_order_max": config.items_max,
            "order_items_base": item_counter,
        },
        "date_range": {"start": config.start_date, "end": _date(end)},
        "error_rates": rates.as_dict(),
        "injected_counts": dict(counters),
        "files": files,
        "raw_bytes": dir_size_bytes(output_dir),
        "disk_free_gb_before": round(free_before, 3),
        "notes": [
            "Dữ liệu mô phỏng, không phải giao dịch thật.",
            "Tỷ lệ lỗi được cấu hình; seed cố định để tái lập.",
            "orders.json là JSON Lines; dòng hỏng chỉ xuất hiện khi corrupt_json_rate > 0.",
        ],
    }
    write_json_file(output_dir / "_manifest.json", manifest)
    logger.info("Hoàn tất: %s", output_dir)
    logger.info("Số dòng ghi: %s", {name: info["rows_written"] for name, info in files.items()})
    logger.info("Dung lượng raw: %.2f MB", manifest["raw_bytes"] / (1024**2))
    return manifest


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Sinh dữ liệu raw thương mại điện tử mô phỏng.")
    parser.add_argument("--orders", type=int, default=10_000, help="Số đơn hàng (mặc định 10.000)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed (mặc định 42)")
    parser.add_argument("--customers", type=int, default=0, help="Số khách hàng; 0 = tự động theo quy mô")
    parser.add_argument("--products", type=int, default=0, help="Số sản phẩm; 0 = tự động theo quy mô")
    parser.add_argument("--items-min", type=int, default=1)
    parser.add_argument("--items-max", type=int, default=4)
    parser.add_argument("--start-date", default="2023-01-01")
    parser.add_argument("--end-date", default="2025-12-31", help="Mặc định 2025-12-31 để tái lập")
    parser.add_argument("--output", type=Path, default=DEFAULT_RAW_DIR)
    parser.add_argument("--null-rate", type=float, default=0.01)
    parser.add_argument("--duplicate-rate", type=float, default=0.01)
    parser.add_argument("--orphan-rate", type=float, default=0.005)
    parser.add_argument("--invalid-value-rate", type=float, default=0.005)
    parser.add_argument("--invalid-timestamp-rate", type=float, default=0.005)
    parser.add_argument("--corrupt-json-rate", type=float, default=0.002)
    parser.add_argument("--clean", action="store_true", help="Đặt toàn bộ tỷ lệ lỗi = 0")
    parser.add_argument("--overwrite", action="store_true", help="Xóa dữ liệu raw cũ trước khi sinh")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")

    rates = ErrorRates(
        null=0.0 if args.clean else args.null_rate,
        duplicate=0.0 if args.clean else args.duplicate_rate,
        orphan=0.0 if args.clean else args.orphan_rate,
        invalid_value=0.0 if args.clean else args.invalid_value_rate,
        invalid_timestamp=0.0 if args.clean else args.invalid_timestamp_rate,
        corrupt_json=0.0 if args.clean else args.corrupt_json_rate,
    )
    config = GeneratorConfig(
        orders=args.orders,
        seed=args.seed,
        customers=args.customers,
        products=args.products,
        items_min=args.items_min,
        items_max=args.items_max,
        start_date=args.start_date,
        end_date=args.end_date,
        output_dir=args.output,
        error_rates=rates,
    )
    output_dir = Path(config.output_dir)
    if args.overwrite and output_dir.exists():
        logger.info("Xóa dữ liệu raw cũ: %s", output_dir)
        shutil.rmtree(output_dir)
    generate(config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

r"""Smoke test cho môi trường PySpark local trên Windows.

Kiểm tra:
- SparkSession local[*] khởi tạo được với Java 17.
- Tạo DataFrame, collect.
- Ghi Parquet, đọc lại và so sánh.

Chạy từ thư mục gốc project:
    .\.venv\Scripts\python.exe scripts\smoke_test.py
"""

from __future__ import annotations

import shutil
import sys
import tempfile
from pathlib import Path


def main() -> int:
    project_root = Path(__file__).resolve().parents[1]
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    from ecom_pipeline.spark_session import create_spark

    spark = create_spark(
        app_name="ecom-smoke-test",
        driver_memory="2g",
        shuffle_partitions=4,
        enable_ui=False,
    )
    spark.sparkContext.setLogLevel("WARN")

    tmp_dir = Path(tempfile.mkdtemp(prefix="ecom_smoke_"))
    parquet_dir = tmp_dir / "smoke_parquet"
    try:
        java_version = spark.sparkContext._jvm.System.getProperty("java.version")
        print(f"Python version : {sys.version.split()[0]}")
        print(f"Spark version  : {spark.version}")
        print(f"Java version   : {java_version}")
        print(f"Spark master   : {spark.sparkContext.master}")

        rows = [(1, "alpha", 10.5), (2, "beta", 20.25), (3, "gamma", 30.0)]
        df = spark.createDataFrame(rows, ["id", "name", "amount"])
        collected = sorted((row.asDict() for row in df.collect()), key=lambda r: r["id"])
        assert len(collected) == 3, collected
        print(f"DataFrame rows : {len(collected)}")

        df.write.mode("overwrite").parquet(str(parquet_dir))
        read_back = spark.read.parquet(str(parquet_dir))
        read_count = read_back.count()
        read_sum = read_back.agg({"amount": "sum"}).collect()[0][0]
        assert read_count == 3, read_count
        assert abs(read_sum - 60.75) < 1e-9, read_sum
        print(f"Parquet read   : rows={read_count}, amount_sum={read_sum}")
        print(f"Parquet path   : {parquet_dir}")
        print("SMOKE TEST PASS")
        return 0
    finally:
        spark.stop()
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

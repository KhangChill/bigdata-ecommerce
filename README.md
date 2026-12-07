# Big Data E-commerce — Pipeline Storage → Processing bằng PySpark

Đồ án học phần **Nhập môn Dữ liệu lớn**: xây dựng quy trình xử lý và tổng hợp dữ liệu giao dịch thương mại điện tử bằng Apache Spark.

- **Phạm vi:** Storage → Processing, batch trên Windows.
- **Dữ liệu:** mô phỏng 4 bảng `customers`, `products`, `orders`, `order_items` (CSV + JSON Lines).
- **Xử lý:** PySpark `local[*]`: kiểm tra chất lượng, làm sạch, chuẩn hóa, dedup, JOIN, tính trường dẫn xuất, tổng hợp.
- **Đầu ra:** Parquet `fact_order_lines` (partition `order_month`), `daily_sales`, `monthly_category_sales`; quarantine + quality/verification report.

> Trạng thái: **READY — gói nộp đã hoàn tất** — môi trường, generator, pipeline, bộ test pytest và benchmark 100k/500k/1M đã chạy thật; 30/30 test PASS, mọi run benchmark PASS verification 15/15. Báo cáo Markdown/PDF đã điền thông tin sinh viên/AI, 44 trang, 7 hình, 0 placeholder. ZIP cuối 85 file đã được tạo và kiểm chứng; kích thước/SHA256 ghi tại `dist/bigdata-ecommerce-submission.zip.sha256`. Sinh viên vẫn phải tự xác nhận hiểu bài trước khi bảo vệ.

## Kết quả đã kiểm chứng

| Hạng mục | Kết quả thực tế |
|---|---|
| Smoke test | PASS; Spark 4.3.0, Java 17.0.12, ghi/đọc Parquet 3 dòng, `amount_sum=60.75` |
| Dataset nhỏ | 2.000 đơn; fact 4.508 dòng; 36 partition; 47,3 giây; verification PASS |
| Dataset 100k | 100.000 đơn; raw 367.178 dòng; fact 231.443 dòng; 173.548 dòng doanh thu; 36 partition; 66,5 giây; verification PASS |
| Chất lượng 100k | Loại 26.947 dòng (7,34%): cleaning 9.046 + orphan/FK 17.901; ngưỡng 20% |
| Verification 100k | 15/15 check PASS; doanh thu fact = daily = monthly = `1.429.009.496.922,81` VND |
| Benchmark 100k | 3 repeat; pipeline median 45,3 s (41,3–66,9 s); 2.208,8 đơn/s; fact 231.443 dòng; raw 45,7 MB; output 14,8 MB |
| Benchmark 500k | 2 repeat; pipeline median 102,0 s (88,4–115,7 s); 4.988,6 đơn/s; fact 1.158.776 dòng; raw 228,6 MB; output 73,6 MB |
| Benchmark 1M | 1 repeat; pipeline 169,3 s; 5.905,3 đơn/s; fact 2.311.446 dòng; raw 456,7 MB; output 145,6 MB |
| Partition sweep 100k | 16 partitions nhanh nhất: 41,3 s; 8 partitions 67,7 s (cold start 7,4 s); 32 partitions 44,2 s |
| Benchmark verification | Mọi run PASS: 15/15 check, quality gate PASS, reject ratio 7,30–7,44% |
| Pytest | 30/30 PASS: 28 unit/integration-fast + 2 pipeline end-to-end; full suite 387,38 giây (Task 4), audit cuối 368,73 giây |

Log thật:

- `outputs/logs/smoke_test.log`
- `outputs/logs/pipeline_small-2000.log`
- `outputs/logs/pipeline_100k-orders.log`
- `outputs/logs/pytest_full.log`
- `outputs/logs/pytest_task4_final.log`
- `outputs/logs/pytest_task6_final.log`
- `outputs/benchmark/benchmark.log`
- `outputs/benchmark/runs/main-1m/1000000-p16-r1/logs/pipeline_1000000-p16-r1.log` (ví dụ log run 1M)

Báo cáo hiện tại (bị ghi đè mỗi lần chạy pipeline):

- `data/quality/quality_report.json`
- `data/quality/verification_report.json`
- `data/quality/run_manifest.json`

## Yêu cầu môi trường

- Windows 11, PowerShell 5.1; 8 logical CPU / 32 GB RAM (máy đã kiểm chứng).
- Python **3.13.14** trong `.venv` (không dùng Python 3.14 mặc định).
- Java **17.0.12** (JRE Temurin); không dùng Java 25.
- PySpark **4.3.0**, pytest **9.2.0**, matplotlib **3.11.2** (pin trong `requirements.txt`).
- Hadoop winutils **3.3.6** cho Windows tại `tools/hadoop/bin/`.

## Cài đặt

Từ thư mục gốc project:

```powershell
# 1) Tạo venv bằng Python 3.13 (dùng py launcher; thay bằng đường dẫn Python 3.13 nếu cần)
py -3.13 -m venv --copies .venv

# 2) Cài dependency đã pin
& ".\.venv\Scripts\python.exe" -m pip install --upgrade pip
& ".\.venv\Scripts\python.exe" -m pip install -r requirements.txt
```

`ecom_pipeline.spark_session` tự động:

- chọn Java 17/21 (ưu tiên `JAVA_HOME`, sau đó Temurin/Program Files);
- đặt `HADOOP_HOME=tools/hadoop`;
- dùng short path 8.3 cho `PYSPARK_PYTHON`/`SPARK_HOME` để tránh lỗi do đường dẫn project có dấu cách;
- đặt `SPARK_LOCAL_DIRS` ngoài OneDrive và `SPARK_LOCAL_IP=127.0.0.1`.

### Hadoop winutils trên Windows

Đặt `winutils.exe` và `hadoop.dll` (Hadoop 3.3.6, nguồn `cdarlint/winutils`) vào:

```text
tools/hadoop/bin/winutils.exe
tools/hadoop/bin/hadoop.dll
```

SHA256 đã kiểm tra trên máy:

```text
winutils.exe  496A591EB1E67DF2A620F710D529BA6DDFE1C19149E6647CC4E320BB0EFD8553
hadoop.dll    D7AB36A68518748CEF142BE2DA5069B4C763C2CD764C1D2E6AC48C7200405BE3
```

Hai file này đang bị `.gitignore` bỏ qua; khi clone mới cần tải lại đúng phiên bản.

## Chạy smoke test

```powershell
& ".\.venv\Scripts\python.exe" "scripts\smoke_test.py"
```

Kỳ vọng: in `Spark 4.3.0`, `Java 17.0.12`, `Parquet read: rows=3, amount_sum=60.75` và `SMOKE TEST PASS`.

## Sinh dữ liệu

Sinh bộ nhỏ 2.000 đơn:

```powershell
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.generator --orders 2000 --overwrite
```

Sinh bộ 100.000 đơn:

```powershell
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.generator --orders 100000 --overwrite
```

`--overwrite` xóa `data/raw` cũ. Generator dùng seed mặc định `42`, dải ngày `2023-01-01` → `2025-12-31`, ghi `data/raw/_manifest.json` cùng tỷ lệ lỗi thực tế.

Tỷ lệ lỗi mặc định: null 1%, duplicate 1%, orphan 0,5%, invalid value 0,5%, invalid timestamp 0,5%, corrupt JSON 0,2%. Dùng `--clean` để đặt tất cả về 0.

## Chạy pipeline

```powershell
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.pipeline `
  --input "data\raw" `
  --data-dir "data" `
  --shuffle-partitions 16 `
  --driver-memory "4g" `
  --run-id "100k-orders"
```

Luồng chạy:

```text
raw CSV/JSON
  → audit số dòng
  → clean/normalize/validate/dedup
  → quarantine lỗi
  → kiểm tra orphan/FK
  → JOIN + fact_order_lines
  → daily_sales + monthly_category_sales
  → ghi Parquet
  → đọc lại + verification
  → quality_report.json + run_manifest.json
```

Exit code `0` chỉ khi verification PASS và tỷ lệ loại ≤ ngưỡng (mặc định 20%). Pipeline tự dừng Spark và ghi log `outputs/logs/pipeline_<run-id>.log`.

## Chạy benchmark

Benchmark dùng generator + pipeline thật, ghi vào thư mục riêng, không ghi đè `data/` hay `outputs/logs/`:

```powershell
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.benchmark `
  --scales 100000 --repeats 3 --shuffle-partitions 16 `
  --session-id main-100k --output-dir outputs\benchmark --continue-on-failure
```

Các mức đã chạy thật:

| Session | Lệnh tóm tắt |
|---|---|
| `main-100k` | `--scales 100000 --repeats 3 --shuffle-partitions 16` |
| `main-500k` | `--scales 500000 --repeats 2 --shuffle-partitions 16` |
| `main-1m` | `--scales 1000000 --repeats 1 --shuffle-partitions 16` |
| `partitions-100k` | `--scales 100000,100000,100000 --repeats 1 --shuffle-partitions 8,16,32` |

Kết quả máy đọc được:

- `outputs/benchmark/combined_summary.json` — tổng hợp 100k/500k/1M.
- `outputs/benchmark/runs/<session>/benchmark_results.csv` và `benchmark_summary.json`.
- `outputs/benchmark/runs/<session>/<run_id>/run_result.json` — row + quality + verification + manifest.
- `outputs/benchmark/environment.json`, `benchmark.log`.

Vẽ biểu đồ:

```powershell
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.charts `
  --summary outputs\benchmark\runs\main-100k\benchmark_summary.json `
            outputs\benchmark\runs\main-500k\benchmark_summary.json `
            outputs\benchmark\runs\main-1m\benchmark_summary.json `
  --output-dir outputs\figures `
  --save-merged outputs\benchmark\combined_summary.json
```

Biểu đồ: `outputs/figures/runtime_vs_size.png`, `throughput_vs_size.png`, `output_size_vs_size.png`, `phase_breakdown.png`; sweep partitions ở `outputs/figures/partitions-100k/`.

Chi tiết phương pháp, số liệu, outlier và hạn chế: [docs/benchmark.md](docs/benchmark.md).

## Chạy kiểm thử

Chạy toàn bộ suite:

```powershell
& ".\.venv\Scripts\python.exe" -m pytest -q
```

Chạy riêng unit/integration nhanh (không gồm pipeline end-to-end):

```powershell
& ".\.venv\Scripts\python.exe" -m pytest -q -m "not integration"
```

Chạy riêng 2 test pipeline end-to-end:

```powershell
& ".\.venv\Scripts\python.exe" -m pytest -q -m integration
```

Bộ test gồm 30 test:

- `tests/test_generator.py`: số dòng/khóa, schema, seed tái lập, lỗi cấu hình và manifest.
- `tests/test_cleaning.py`: NULL/blank, ép kiểu, miền giá trị, normalize, dedup giữ `ingested_at` mới nhất, quarantine.
- `tests/test_transforms.py`: JOIN, orphan, gross/discount/net, trạng thái doanh thu, daily/monthly và kiểm tra không có PII.
- `tests/test_pipeline_integration.py`: pipeline thật trên dữ liệu tạm sạch và dữ liệu lỗi; đối chiếu report, Parquet, quarantine và quality gate.
- `tests/test_benchmark.py`: expand scale/repeat/partition, median/min/max, ghi nhận failure, gộp summary và tổng hợp failure nhiều session.

Test end-to-end chạy pipeline trong subprocess để không dừng SparkSession dùng chung. Trên Windows, `create_spark` đặt `spark.python.worker.reuse=true` và timeout worker 120 giây để tránh lỗi kết nối worker khi khởi động chậm. Log suite đầy đủ: `outputs/logs/pytest_full.log` (Task 3), `outputs/logs/pytest_task4_final.log` (Task 4) và `outputs/logs/pytest_task6_final.log` (audit cuối).

Kết quả đã chạy:

```text
23 passed in 384.92s   # Task 3
30 passed in 387.38s   # Task 4 final regression
30 passed in 368.73s   # Task 6 audit rerun
```

## Output

```text
data/processed/fact_order_lines/order_month=YYYY-MM/*.parquet
data/analytics/daily_sales/*.parquet
data/analytics/monthly_category_sales/*.parquet
data/quarantine/{customers,products,orders,order_items}/*.parquet
data/quality/quality_report.json
data/quality/verification_report.json
data/quality/run_manifest.json
```

Quy tắc doanh thu: chỉ `PAID`, `SHIPPED`, `DELIVERED` vào `net_amount` doanh thu; fact vẫn giữ mọi status hợp lệ với `is_revenue_sale`.

## Tài liệu

- [Báo cáo đồ án (Markdown)](docs/report.md) và [PDF](docs/report.pdf)
- [Đối chiếu minh chứng báo cáo](docs/report-evidence.md)
- [Checklist đối chiếu yêu cầu báo cáo](docs/report-checklist.md)
- [Audit cuối](docs/final-audit.md) và [Checklist nộp bài](docs/submission-checklist.md)
- [Đối chiếu yêu cầu đồ án](docs/requirements-mapping.md)
- [Kiến trúc và thiết kế](docs/architecture.md)
- [Benchmark và kết quả đo](docs/benchmark.md)
- [Kế hoạch và trạng thái dự án](PROJECT_PLAN.md)
- Yêu cầu chính thức: `Yêu cầu đồ án.docx`

## Phạm vi không bao gồm

Kafka, HDFS/Hadoop cluster, Docker, Kubernetes, dashboard web, API, mô hình machine learning, dữ liệu thương mại điện tử thật.

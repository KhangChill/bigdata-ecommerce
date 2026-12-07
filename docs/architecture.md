# Kiến trúc và thiết kế — Pipeline Storage → Processing bằng PySpark

- **Đề tài:** Xử lý và tổng hợp dữ liệu giao dịch thương mại điện tử bằng Apache Spark
- **Phạm vi:** Storage → Processing
- **Môi trường mục tiêu:** Windows 11, Python 3.13 (venv), Java 17, PySpark chạy `local[*]`
- **Trạng thái:** Thiết kế đã chốt cho MVP 2 ngày; số liệu hiệu năng chỉ điền sau khi đo thật

## 1. Mục tiêu kiến trúc

1. Nhận dữ liệu thô từ 4 nguồn mô phỏng (CSV và JSON Lines) đã nằm trong vùng Raw.
2. Kiểm tra chất lượng, cách ly bản ghi lỗi, không làm sập toàn bộ job.
3. Làm sạch, chuẩn hóa, JOIN thành bảng sự kiện bán hàng.
4. Tổng hợp KPI doanh thu theo ngày và theo tháng × danh mục.
5. Ghi Parquet phân vùng, đọc lại và đối soát để chứng minh tính đúng.
6. Đo thời gian từng pha, xuất kết quả thực nghiệm và biểu đồ.
7. Giữ kiến trúc đủ đơn giản để giải thích khi bảo vệ, không thêm dịch vụ không cần thiết.

## 2. Ràng buộc và giả định

| Ràng buộc | Ảnh hưởng thiết kế |
|---|---|
| Một máy Windows, 8 logical CPU, 32 GB RAM | Spark `local[*]`; không tuyên bố cluster; benchmark đo thực tế |
| Ổ C: còn khoảng 10 GB sau khi chạy 100k | Giới hạn quy mô, xóa dữ liệu benchmark giữa các mức, kiểm tra dung lượng trước khi sinh |
| Project nằm trong OneDrive | Đặt `spark.local.dir` ra thư mục tạm ngoài OneDrive; chấp nhận IO có thể bị ảnh hưởng |
| Python mặc định 3.14, Java mặc định 25 | Đã xác minh venv Python 3.13.14 + JRE 17.0.12 + Spark 4.3.0 (Task 2) |
| Không dùng Kafka/HDFS/Docker | Raw zone là thư mục cục bộ theo mô hình data lake; trung thực khi báo cáo |
| Thời gian 2 ngày | Ưu tiên batch, 4 bảng, 3 output; không dashboard/ML/streaming |

## 3. Sơ đồ kiến trúc

```mermaid
flowchart LR
    subgraph SRC["Sources (mô phỏng)"]
        G["Data Generator<br/>seed + error rates"]
    end

    subgraph STORAGE["Storage - Raw Zone (local filesystem)"]
        RC["customers.csv"]
        RP["products.csv"]
        RO["orders.json<br/>(JSON Lines)"]
        RI["order_items.csv"]
        RM["_manifest.json"]
    end

    subgraph PROC["Processing - PySpark local[*]"]
        R["1. Read<br/>schema tường minh"]
        Q["2. Quality audit<br/>NULL / trùng / parse"]
        C["3. Clean & normalize<br/>dedup / trim / validate"]
        J["4. JOIN & enrich<br/>orders + customers<br/>items + products"]
        D["5. Derived fields<br/>gross / discount / net"]
        A["6. Aggregate<br/>daily / monthly-category"]
    end

    subgraph STORE2["Storage - Curated & Analytics"]
        QZ["Quarantine<br/>Parquet + reject_reason"]
        F["fact_order_lines<br/>Parquet, partition order_month"]
        M1["daily_sales<br/>Parquet"]
        M2["monthly_category_sales<br/>Parquet"]
        QR["quality_report.json<br/>verification_report.json<br/>run_manifest.json"]
    end

    subgraph OUT["Evidence"]
        L["Logs"]
        B["Benchmark CSV/JSON"]
        CH["Matplotlib PNG"]
    end

    G --> RC & RP & RO & RI & RM
    RC & RP & RO & RI --> R
    R --> Q --> C
    C --> QZ
    C --> J --> D --> F
    D --> A --> M1 & M2
    Q & C & J & A --> QR
    F & M1 & M2 --> V["Read-back verification"]
    V --> QR
    QR & F & M1 & M2 --> L & B --> CH
```

## 4. Luồng xử lý tuần tự

```mermaid
sequenceDiagram
    participant Gen as Generator
    participant Raw as Raw Zone
    participant Spark as PySpark
    participant Quar as Quarantine
    participant Cur as Curated Parquet
    participant Ana as Analytics Parquet
    participant Rep as Reports

    Gen->>Raw: Ghi 4 bảng + manifest (seed, scale, error rates)
    Spark->>Raw: Đọc CSV/JSON với schema tường minh
    Spark->>Spark: Audit raw: rows, null keys, duplicate keys
    Spark->>Spark: Clean từng bảng, dedup theo ingested_at
    Spark->>Quar: Ghi bản ghi lỗi + reject_reason
    Spark->>Spark: JOIN orders–customers, items–orders–products
    Spark->>Spark: Tính gross/discount/net, cờ doanh thu
    Spark->>Cur: Ghi fact_order_lines (partition order_month)
    Spark->>Ana: Ghi daily_sales, monthly_category_sales
    Spark->>Cur: Đọc lại, đếm dòng, đối soát tổng tiền
    Spark->>Rep: quality_report, verification_report, run_manifest
```

## 5. Mô hình dữ liệu

```mermaid
erDiagram
    CUSTOMERS ||--o{ ORDERS : places
    ORDERS ||--|{ ORDER_ITEMS : contains
    PRODUCTS ||--o{ ORDER_ITEMS : "sold as"

    CUSTOMERS {
        string customer_id PK
        string full_name
        string email
        string city
        string country
        date signup_date
        string segment
        timestamp ingested_at
    }
    PRODUCTS {
        string product_id PK
        string product_name
        string category
        string brand
        decimal unit_price
        boolean active
        timestamp ingested_at
    }
    ORDERS {
        string order_id PK
        string customer_id FK
        timestamp order_ts
        string status
        string payment_method
        string channel
        string shipping_city
        string currency
        timestamp ingested_at
    }
    ORDER_ITEMS {
        string item_id PK
        string order_id FK
        string product_id FK
        int quantity
        decimal unit_price
        decimal discount_pct
        timestamp ingested_at
    }
```

Quan hệ logic: 1 khách hàng → N đơn; 1 đơn → 1..N dòng; 1 sản phẩm → N dòng bán. Bảng sự kiện cuối cùng ở độ hạt **một dòng đơn hàng** (`item_id`).

## 6. Các vùng lưu trữ

```text
data/
├── raw/                         # Input của quy trình (Storage)
│   ├── customers/customers.csv
│   ├── products/products.csv
│   ├── orders/orders.json
│   ├── order_items/order_items.csv
│   └── _manifest.json
├── quarantine/                  # Bản ghi bị loại, giữ để điều tra
│   ├── customers/
│   ├── products/
│   ├── orders/
│   └── order_items/
├── processed/
│   └── fact_order_lines/
│       └── order_month=YYYY-MM/*.parquet
├── analytics/
│   ├── daily_sales/*.parquet
│   └── monthly_category_sales/*.parquet
└── quality/
    ├── quality_report.json
    ├── verification_report.json
    └── run_manifest.json
```

- **Raw zone:** dữ liệu bất biến sau khi sinh, có manifest. Không sửa tay.
- **Quarantine:** giữ bản ghi lỗi kèm lý do, không xóa âm thầm.
- **Curated/Analytics:** Parquet + Snappy, có thể đọc bằng Spark hoặc công cụ khác.
- Không dùng HDFS: đây là mô phỏng data lake trên filesystem cục bộ, phù hợp phạm vi đồ án.

## 7. Thiết kế xử lý

### 7.1. Đọc dữ liệu

- `customers.csv`, `products.csv`, `order_items.csv`: CSV có header, schema tường minh, `mode=PERMISSIVE`, `columnNameOfCorruptRecord=_corrupt_record`.
- `orders.json`: JSON Lines, schema tường minh, `mode=PERMISSIVE`, `columnNameOfCorruptRecord=_corrupt_record`.
- Không dùng `inferSchema` để tránh phụ thuộc nội dung và hành vi không ổn định.
- Thêm `_source_file` từ `input_file_name()` để truy vết.

### 7.2. Kiểm tra chất lượng và làm sạch

Thứ tự cố định cho mỗi bảng:

1. Ghi nhận dòng hỏng (`_corrupt_record` khác NULL) → quarantine `corrupt_record`.
2. Trim chuỗi; chuẩn hóa hoa/thường cho trường phân loại.
3. Ép kiểu; bản ghi không ép được → quarantine `invalid_cast`.
4. Kiểm tra khóa chính không NULL/rỗng → `null_primary_key`.
5. Loại trùng khóa chính: `row_number()` theo `ingested_at DESC`, giữ bản mới nhất → đếm `duplicate_primary_key`.
6. Kiểm tra miền giá trị nghiệp vụ → quarantine theo lý do cụ thể.
7. Kiểm tra khóa ngoại theo chiều từ bảng con lên bảng cha; bản ghi mồ côi → quarantine.

Quy tắc dedup dùng `ingested_at` thay vì thứ tự file để kết quả ổn định và có thể giải thích. Nếu `ingested_at` không parse được, bản ghi bị loại ở bước ép kiểu.

### 7.3. JOIN và trường dẫn xuất

- `orders_valid` JOIN `customers_valid` theo `customer_id` (inner join sau khi đã loại orphan).
- `items_valid` JOIN `orders_valid` theo `order_id`, JOIN `products_valid` theo `product_id`.
- Fact chỉ chứa dòng có đủ khóa cha; orphan đã nằm trong quarantine.
- Trường dẫn xuất:
  - `order_date = to_date(order_ts)`
  - `order_month = date_format(order_ts, 'yyyy-MM')`
  - `gross_amount = quantity * unit_price`
  - `discount_amount = gross_amount * discount_pct`
  - `net_amount = gross_amount - discount_amount`
  - `is_revenue_sale = status IN ('PAID','SHIPPED','DELIVERED')`
- Làm tròn tiền tệ 2 chữ số thập phân khi ghi.

### 7.4. Tổng hợp

| Mart | Group by | Metrics |
|---|---|---|
| `daily_sales` | `order_date` | distinct order, units, gross, discount, net, AOV |
| `monthly_category_sales` | `order_month`, `category` | distinct order, units, gross, discount, net |

Chỉ dòng `is_revenue_sale = true` tham gia KPI doanh thu. Fact vẫn giữ mọi trạng thái hợp lệ để kiểm tra.

### 7.5. Ghi và đối soát

- Fact: `repartition("order_month")` trước khi ghi để tránh quá nhiều file nhỏ; partition theo `order_month`.
- Mart: ghi 1 thư mục nhỏ, `coalesce(1)` nếu cần dễ đọc.
- Ghi `mode=overwrite` cho từng lần chạy; run_id giúp phân biệt log.
- Sau ghi: đọc lại Parquet, kiểm tra:
  - `count(fact) == valid_items_joined`
  - `item_id` unique trong fact
  - Không NULL ở khóa chính và trường tiền
  - `sum(net_amount)` toàn fact (dòng doanh thu) == `sum(net_revenue)` của `daily_sales` (sai số ≤ 0,011 theo `TOLERANCE` trong `verification.py`)
  - `sum(net_revenue)` daily == `sum(net_revenue)` monthly-category
- Nếu đối soát thất bại: ghi `verification_report.json` với `passed=false`, log ERROR, exit code khác 0.

## 8. Kiến trúc mã nguồn

```text
bigdata-ecommerce/
├── ecom_pipeline/               # Package Python, chạy bằng python -m
│   ├── __init__.py
│   ├── config.py                # Dataclass cấu hình + parse CLI
│   ├── spark_session.py         # Tạo SparkSession local[*]
│   ├── schemas.py               # StructType tường minh cho 4 bảng
│   ├── generator.py             # Sinh dữ liệu + manifest + lỗi có kiểm soát
│   ├── io_utils.py              # Đọc/ghi CSV, JSON, Parquet; manifest
│   ├── cleaning.py              # Chuẩn hóa, dedup, validate từng bảng
│   ├── quality.py               # Audit, quarantine, quality report
│   ├── transforms.py            # JOIN, trường dẫn xuất, tổng hợp
│   ├── verification.py          # Đọc lại Parquet, đối soát
│   ├── pipeline.py              # Điều phối end-to-end + đo thời gian
│   ├── benchmark.py             # Chạy nhiều quy mô/cấu hình, xuất CSV
│   └── charts.py                # Biểu đồ Matplotlib
├── tests/
│   ├── conftest.py              # SparkSession test, tmp dirs
│   ├── support.py               # Schema/factory/helper dùng chung
│   ├── test_generator.py
│   ├── test_cleaning.py
│   ├── test_transforms.py
│   ├── test_pipeline_integration.py
│   └── test_benchmark.py
├── docs/
│   ├── requirements-mapping.md
│   ├── architecture.md
│   ├── benchmark.md             # Phương pháp + kết quả đo thật
│   ├── report.md                # Nguồn báo cáo
│   ├── report.pdf               # Bản nộp chính
│   ├── report-evidence.md       # Đối chiếu khẳng định với artifact
│   ├── report-checklist.md      # Checklist yêu cầu báo cáo
│   ├── final-audit.md           # Kết quả audit cuối
│   ├── submission-checklist.md  # Checklist đóng gói/nộp
│   ├── evidence/                # sample_output.json
│   └── report/assets/           # Sơ đồ PNG
├── data/                        # Sinh ra, không commit
├── outputs/
│   ├── logs/
│   ├── benchmark/               # CSV/JSON/log theo session + run
│   └── figures/                 # PNG biểu đồ benchmark
├── requirements.txt
├── pytest.ini
├── .gitignore
├── README.md
├── PROJECT_PLAN.md
└── Yêu cầu đồ án.docx
```

**Quy ước chạy:**

```powershell
python -m ecom_pipeline.generator --orders 10000 --seed 42
python -m ecom_pipeline.pipeline --input data/raw --data-dir data --shuffle-partitions 16
python -m ecom_pipeline.benchmark --scales 100000,500000,1000000 --repeats 3
python -m ecom_pipeline.charts --summary outputs/benchmark/runs/main-100k/benchmark_summary.json outputs/benchmark/runs/main-500k/benchmark_summary.json outputs/benchmark/runs/main-1m/benchmark_summary.json --output-dir outputs/figures --save-merged outputs/benchmark/combined_summary.json
python -m pytest -q
```

Không cần cài package bằng `pip install -e .`: chạy từ thư mục gốc project, package nằm ngay trong thư mục gốc.

## 9. Quyết định công nghệ

| Công nghệ | Vai trò | Lý do chọn | Không chọn thay thế vì |
|---|---|---|---|
| Python 3.13 | Ngôn ngữ điều phối, generator, test | Có sẵn trên máy; tương thích PySpark tốt hơn Python 3.14 | 3.14 quá mới, rủi ro wheel/PySpark |
| PySpark 4.x | Xử lý phân tán theo mô hình Spark | Đúng yêu cầu Storage → Processing; DataFrame API dễ kiểm thử; chạy local | Pandas chỉ xử lý một máy, không thể hiện Spark; Kafka/Docker ngoài phạm vi |
| CSV | 3 bảng nguồn | Dễ sinh, dễ đọc, phổ biến | — |
| JSON Lines | 1 bảng nguồn (orders) | Thể hiện Variety, xử lý bán cấu trúc | Chỉ CSV sẽ giảm tính đa dạng |
| Parquet + Snappy | Lưu curated/analytics | Cột, nén, schema, đọc lại nhanh; phù hợp Spark | CSV output kém hiệu quả và không giữ kiểu |
| Matplotlib | Biểu đồ benchmark | Có sẵn, không cần dịch vụ ngoài | Power BI/Tableau ngoài phạm vi |
| pytest | Kiểm thử | Đơn giản, chuẩn Python | — |
| Jupyter (tùy chọn) | Khám phá kết quả | Không bắt buộc; chỉ dùng nếu cần demo | Tránh thêm phụ thuộc không cần thiết |
| Java 17 | Runtime cho Spark | Spark 4 hỗ trợ Java 17/21; JRE 17 có sẵn | Java 25 có thể chưa được Spark hỗ trợ |

## 10. Cấu hình mặc định

| Tham số | Mặc định | Ghi chú |
|---|---|---|
| `master` | `local[*]` | Dùng toàn bộ logical core |
| `spark.driver.memory` | `4g` | Có thể tăng cho 1M đơn nếu cần |
| `spark.sql.shuffle.partitions` | `16` | So sánh 8/16/32 ở benchmark |
| `spark.sql.adaptive.enabled` | `true` | Giảm partition nhỏ |
| `spark.sql.adaptive.coalescePartitions.enabled` | `true` | Hợp nhất partition sau shuffle |
| `spark.sql.sources.partitionOverwriteMode` | `dynamic` | Ghi đè partition an toàn hơn |
| `spark.sql.session.timeZone` | `UTC` | Tránh lệch ngày do múi giờ |
| `spark.local.dir` | `%TEMP%\spark-ecom` | Ngoài OneDrive |
| `spark.ui.enabled` | `false` | Giảm nhiễu benchmark; bật thủ công khi demo |
| `spark.sql.parquet.compression.codec` | `snappy` | Cân bằng tốc độ/dung lượng |
| Seed generator | `42` | Tái lập |
| Error rates | null 1%, dup 1%, orphan 0,5%, invalid 0,5%, bad timestamp 0,5%, corrupt JSON 0,2% | Cấu hình qua CLI |

## 11. Xử lý lỗi và tính lặp lại

- Bản ghi lỗi không làm dừng job; được ghi vào quarantine kèm lý do.
- Lỗi môi trường (thiếu Java, sai Python) được phát hiện sớm bằng smoke test; Task 2 đã PASS với Spark 4.3.0 + Java 17.0.12.
- Nếu tỷ lệ loại > ngưỡng (mặc định 20%) hoặc đối soát thất bại: log ERROR, exit code 1.
- Mỗi lần chạy tạo `run_id` (timestamp + scale) trong manifest/log.
- Output ghi `overwrite`; lần chạy lỗi được coi là không hợp lệ cho đến khi verification PASS.
- Không lưu secrets; dữ liệu mô phỏng, không có PII thật. Fact không chứa `full_name`/`email`.

## 12. Giới hạn cần nêu trung thực

1. Spark chạy local trên một máy, không phải cluster; không chứng minh khả năng mở rộng ngang.
2. Dữ liệu mô phỏng, không phải giao dịch thật; phân bố do generator quyết định.
3. Tăng số dòng chỉ là thử tải, không tự động chứng minh xử lý phân tán.
4. Thời gian đo chịu ảnh hưởng của OneDrive, antivirus, cache đĩa, tiến trình nền.
5. Không đo throughput streaming vì không triển khai streaming.
6. Chưa có dashboard/API; đầu ra Parquet + biểu đồ là sản phẩm cuối của phạm vi.
7. Chưa xử lý dữ liệu đến muộn (late-arriving) hoặc cập nhật tăng dần; mỗi lần chạy là batch đầy đủ.
8. Không đo CPU/RSS theo từng run vì `psutil` không có trong môi trường; benchmark chỉ ghi CPU count, tổng RAM, dung lượng đĩa và thời gian Spark.
9. Một lần smoke gặp `FileNotFoundException` tạm thời trên `temp_shuffle_*` của Spark Windows; chạy lại cùng cấu hình PASS. Log lỗi được giữ, không sửa test để né lỗi.

## 13. Chiến lược kiểm thử

| Lớp | Nội dung | Công cụ |
|---|---|---|
| Generator | Đúng số dòng, PK unique, FK hợp lệ khi error rate = 0, tái lập với cùng seed, có lỗi khi bật error rate | pytest |
| Cleaning | NULL, trùng, dedup giữ bản mới nhất, trim, chuẩn hóa, giá trị ngoài miền, orphan | pytest + DataFrame nhỏ |
| Transforms | JOIN đúng, loại orphan, công thức tiền, quy tắc trạng thái doanh thu, tổng hợp đúng | pytest + dữ liệu kỳ vọng tính tay |
| Output | Ghi/đọc Parquet, partition, schema, count/sum khớp | pytest + tmp_path |
| End-to-end | Sinh 50–200 đơn sạch, chạy pipeline, kiểm tra report + Parquet | pytest |
| Thủ công | Chạy CLI, xem log, mở Parquet, chụp màn hình | README checklist |

## 14. Kết quả thực nghiệm (Task 4 — 2026-11-17)

Đo bằng `ecom_pipeline.benchmark` trên máy 8 logical CPU/32 GB RAM, Spark `local[*]`, Java 17.0.12, 16 shuffle partitions. `pipeline` bao gồm khởi động `SparkSession`, đọc, clean, join, aggregate, ghi Parquet, verification và report; `generation` chỉ sinh dữ liệu raw. Chi tiết phương pháp và outlier: `docs/benchmark.md`.

| Quy mô | Repeat | Generation median (s) | Pipeline median (s) | Pipeline min–max (s) | Throughput (đơn/s) | Fact rows | Verification |
|---:|---:|---:|---:|---|---:|---:|---|
| 100.000 | 3 | 7,763 | 45,274 | 41,322–66,936 | 2.208,8 | 231.443 | 15/15 PASS |
| 500.000 | 2 | 420,187* | 102,047 | 88,419–115,676 | 4.988,6 | 1.158.776 | 15/15 PASS |
| 1.000.000 | 1 | 79,491 | 169,339 | 169,339 | 5.905,3 | 2.311.446 | 15/15 PASS |

\* Generation 500k có outlier: run 1 = 801,967 s, run 2 = 38,407 s; pipeline cả hai run vẫn 115,676 s và 88,419 s. Không loại bỏ outlier.

Sweep partitions ở 100k (1 run/cấu hình):

| Partitions | Pipeline (s) | `spark_start` (s) | Pipeline trừ startup (s) | Throughput (đơn/s) |
|---:|---:|---:|---:|---:|
| 8 | 67,709 | 7,383 | 60,326 | 1.476,9 |
| 16 | 41,255 | 0,196 | 41,059 | 2.424,0 |
| 32 | 44,220 | 0,196 | 44,024 | 2.261,4 |

- Chọn **16 partitions** cho cấu hình hiện tại; 8 thiếu song song, 32 tạo overhead.
- `clean` là pha lớn nhất ở mọi quy mô; `aggregate` tăng chậm vì daily/monthly ít nhóm.
- Lưu kết quả: `outputs/benchmark/runs/<session>/benchmark_results.csv`, `benchmark_summary.json`, `run_result.json`, log pipeline; tổng hợp `outputs/benchmark/combined_summary.json`; biểu đồ `outputs/figures/*.png` và `outputs/figures/partitions-100k/*.png`.
- Kiểm soát tài nguyên: kiểm tra free disk trước mỗi run (ngưỡng mặc định 2 GB), thư mục run riêng, không ghi đè output thường; benchmark chiếm khoảng 1,57 GB, còn 7,46 GB trống sau khi chạy.

## 15. Truy vết thiết kế → yêu cầu

| Thành phần | Yêu cầu giảng viên |
|---|---|
| Raw CSV/JSON + manifest | 5.3 Input, 5.8 tái lập |
| Quality audit + quarantine | 5.2 Veracity, 5.7 bằng chứng |
| Spark clean/join/aggregate | 5.1 đúng phạm vi Processing, 5.4 Output |
| Parquet phân vùng + đọc lại | 5.4 Output, 5.6 data-flow |
| Benchmark + biểu đồ | 5.2 Volume, 5.7 thực nghiệm |
| README + test + audit | 5.8 tái lập, Mục 7 minh chứng, Mục 8 trung thực |

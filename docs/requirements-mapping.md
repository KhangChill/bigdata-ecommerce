# Đối chiếu yêu cầu đồ án — Quy trình Storage → Processing

- **Học phần:** Nhập môn Dữ liệu lớn
- **Đề tài:** Xây dựng quy trình xử lý và tổng hợp dữ liệu giao dịch thương mại điện tử bằng Apache Spark
- **Phạm vi:** Storage → Processing (dữ liệu thô đã nằm trong vùng lưu trữ; kết thúc ở dữ liệu đã xử lý/tổng hợp dạng Parquet)
- **Nguồn yêu cầu chính thức:** `Yêu cầu đồ án.docx` (đã sao chép vào thư mục project, không sửa nội dung gốc)
- **Hình thức:** Đồ án cá nhân (tài liệu giảng viên cho phép nhóm tối đa 5 người; phần báo cáo vẫn có bảng phân công với 01 thành viên)
- **Ngày lập:** 2026-11-17

## 1. Ranh giới quy trình

| Mốc | Nội dung | Không thuộc phạm vi |
|---|---|---|
| Bắt đầu | Dữ liệu giao dịch thương mại điện tử mô phỏng đã được ghi vào vùng Raw (CSV/JSON), có manifest mô tả lô dữ liệu | Thu thập từ website/app thật, Kafka, API thời gian thực |
| Xử lý | PySpark đọc, kiểm tra chất lượng, làm sạch, chuẩn hóa, JOIN, tính trường dẫn xuất, tổng hợp | Dashboard BI đầy đủ, mô hình ML, graph analytics |
| Kết thúc | Parquet đã xử lý + Parquet tổng hợp + báo cáo chất lượng + log/metrics | Presentation/Decision, hành động tự động, API |

Quan hệ với giai đoạn trước/sau: đầu vào tương đương đầu ra của `Sources → Ingestion → Storage`; đầu ra Parquet là đầu vào tiềm năng cho `Processing → Analytics` và `Presentation`.

## 2. Đối chiếu yêu cầu bắt buộc (Mục 5)

| Mã | Yêu cầu của giảng viên | Cách đáp ứng | Sản phẩm kiểm chứng | Task |
|---|---|---|---|---|
| 5.1 | Nêu rõ giai đoạn phụ trách, ranh giới, quan hệ trước/sau | Mục 1 tài liệu này; sơ đồ trong `docs/architecture.md`; báo cáo chương 1 và 4 | Sơ đồ + bảng ranh giới | 1 |
| 5.2 | Bài toán cụ thể, ít nhất 02 đặc trưng Big Data, lý do cần Big Data | Bài toán tổng hợp doanh thu/đơn hàng từ 4 bảng; lập luận **Volume + Variety + Veracity**, không tuyên bố Velocity | Mục 3 tài liệu này; báo cáo chương 3 | 1 |
| 5.3 | Input: nguồn, cách thu thập, định dạng, schema, số bản ghi, tốc độ, trường chính, ví dụ | Generator có seed, 4 bảng, CSV + JSON, manifest; schema và data contract ở Mục 4 | `data/raw/_manifest.json`, schema trong code, báo cáo chương 3 | 2, 3 |
| 5.4 | Output chính xác: dữ liệu/bảng/KPI, định dạng, ví dụ | `fact_order_lines`, `daily_sales`, `monthly_category_sales` dạng Parquet; quality report JSON | Đọc lại Parquet, bảng kết quả mẫu trong báo cáo | 2, 3 |
| 5.5 | Liệt kê công nghệ, giải thích vai trò và lý do chọn | Bảng quyết định công nghệ trong `docs/architecture.md`; không dùng Kafka/Hadoop cluster/Docker | Bảng công nghệ + `requirements.txt` | 1, 2 |
| 5.6 | Sơ đồ kiến trúc/data-flow từ input đến output, giao thức/định dạng | Mermaid flowchart + sequence; mô tả CSV/JSON → Parquet; vị trí xử lý/lưu trữ | `docs/architecture.md`, ảnh sơ đồ trong báo cáo | 1, 5 |
| 5.7 | Bằng chứng hoạt động: log, ảnh chụp, dữ liệu trước/sau, thời gian xử lý, kết quả | Log chạy thật, quality report, verification report, benchmark CSV/JSON, biểu đồ PNG, hướng dẫn chụp màn hình | `outputs/`, `docs/evidence/`, báo cáo chương 6–7 | 3, 4, 5 |
| 5.8 | Khả năng tái lập: mã nguồn, hướng dẫn chạy, môi trường, dữ liệu mẫu/script sinh dữ liệu | README, `requirements.txt`, script generator, config, lệnh PowerShell; Task 6 audit artifact và checklist nộp, chưa chạy lại toàn bộ từ môi trường sạch | README + `docs/final-audit.md` + `docs/submission-checklist.md` | 5, 6 |

## 3. Bài toán và đặc trưng dữ liệu lớn

**Bài toán:** Từ dữ liệu giao dịch thô gồm khách hàng, sản phẩm, đơn hàng và dòng đơn hàng, xây dựng quy trình Spark để: (1) phát hiện và cách ly bản ghi lỗi/thiếu/trùng, (2) chuẩn hóa và làm sạch, (3) JOIN thành bảng sự kiện bán hàng, (4) tổng hợp doanh thu theo ngày, theo tháng và danh mục, (5) ghi kết quả Parquet có thể đọc lại và kiểm chứng.

**Câu hỏi kỹ thuật:** Làm thế nào xử lý nhất quán dữ liệu nhiều nguồn, nhiều định dạng, có sai sót, ở quy mô hàng trăm nghìn đến hàng triệu dòng, với thời gian và bộ nhớ đo được trên một máy?

| Đặc trưng | Lập luận trung thực | Cách đo/kiểm chứng |
|---|---|---|
| **Volume** | Sinh nhiều mức 100.000 / 500.000 / 1.000.000 đơn hàng (khoảng 2,5 dòng/đơn), tạo hàng trăm MB dữ liệu thô. Spark xử lý theo partition, không nạp toàn bộ vào bộ nhớ Python | Đếm bản ghi, dung lượng file, thời gian xử lý theo quy mô |
| **Variety** | 4 thực thể, 2 định dạng (CSV và JSON Lines), nhiều kiểu dữ liệu (chuỗi, thời gian, số thập phân), nhiều miền giá trị (trạng thái, kênh, thanh toán) | Schema, manifest, thống kê phân bố |
| **Veracity** | Tỷ lệ lỗi cấu hình được: NULL, trùng khóa, khóa ngoại mồ côi, số lượng/giá trị không hợp lệ, timestamp sai, dòng JSON hỏng. Pipeline phân loại và cách ly thay vì làm sập job | Quality report trước/sau, số bản ghi bị loại theo lý do |

Không tuyên bố **Velocity** vì dữ liệu được sinh theo lô, không có đo tốc độ phát sinh thời gian thực. Không tuyên bố xử lý phân tán nhiều máy: Spark chạy `local[*]` trên một máy Windows.

## 4. Data contract — Input

Thư mục: `data/raw/`. Mỗi lần sinh dữ liệu tạo một manifest `_manifest.json` chứa seed, quy mô, tỷ lệ lỗi, số dòng thực tế, thời điểm sinh, phiên bản generator.

### 4.1. `customers.csv` (CSV, header)

| Trường | Kiểu logic | Ràng buộc | Ví dụ |
|---|---|---|---|
| customer_id | string | PK, không NULL, định dạng `CUS` + 8 chữ số | CUS00000001 |
| full_name | string | không rỗng | Nguyen Van A |
| email | string | chứa `@`, chuẩn hóa lowercase | a.nguyen@example.com |
| city | string | không rỗng | Ho Chi Minh City |
| country | string | mặc định `Vietnam` | Vietnam |
| signup_date | date | `yyyy-MM-dd`, không ở tương lai | 2023-05-12 |
| segment | string | `NEW`, `REGULAR`, `VIP` | VIP |
| ingested_at | timestamp | ISO-8601, dùng để chọn bản ghi mới nhất khi trùng | 2025-06-01T10:00:00 |

### 4.2. `products.csv` (CSV, header)

| Trường | Kiểu logic | Ràng buộc | Ví dụ |
|---|---|---|---|
| product_id | string | PK, `PRD` + 8 chữ số | PRD00000123 |
| product_name | string | không rỗng | Wireless Mouse |
| category | string | thuộc danh mục cố định | Electronics |
| brand | string | không rỗng | Logitech |
| unit_price | decimal(18,2) | > 0, đơn vị VND | 450000.00 |
| active | boolean | `true`/`false` | true |
| ingested_at | timestamp | ISO-8601 | 2025-06-01T10:00:00 |

### 4.3. `orders.json` (JSON Lines)

| Trường | Kiểu logic | Ràng buộc | Ví dụ |
|---|---|---|---|
| order_id | string | PK, `ORD` + 10 chữ số | ORD0000000123 |
| customer_id | string | FK → customers | CUS00000001 |
| order_ts | timestamp | ISO-8601, trong khoảng 2023-01-01 đến thời điểm sinh | 2025-03-15T14:22:01 |
| status | string | `PLACED`, `PAID`, `SHIPPED`, `DELIVERED`, `CANCELLED`, `RETURNED` | DELIVERED |
| payment_method | string | `COD`, `CREDIT_CARD`, `E_WALLET`, `BANK_TRANSFER` | E_WALLET |
| channel | string | `WEB`, `MOBILE_APP`, `MARKETPLACE` | MOBILE_APP |
| shipping_city | string | không rỗng | Da Nang |
| currency | string | `VND` | VND |
| ingested_at | timestamp | ISO-8601 | 2025-06-01T10:00:05 |

### 4.4. `order_items.csv` (CSV, header)

| Trường | Kiểu logic | Ràng buộc | Ví dụ |
|---|---|---|---|
| item_id | string | PK, `ITM` + 12 chữ số | ITM000000000123 |
| order_id | string | FK → orders | ORD0000000123 |
| product_id | string | FK → products | PRD00000123 |
| quantity | integer | 1..100 | 2 |
| unit_price | decimal(18,2) | > 0, giá tại thời điểm bán | 450000.00 |
| discount_pct | decimal(5,4) | 0.0000..0.9000 | 0.1000 |
| ingested_at | timestamp | ISO-8601 | 2025-06-01T10:00:06 |

**Tỷ lệ lỗi mặc định (cấu hình được, seed cố định):** NULL 1%, trùng bản ghi 1%, khóa ngoại mồ côi 0,5%, giá trị không hợp lệ 0,5%, timestamp sai 0,5%, dòng JSON hỏng 0,2%. Bộ dữ liệu `clean` dùng cho unit test có thể đặt tất cả tỷ lệ lỗi bằng 0.

## 5. Data contract — Output

| Dataset | Nội dung | Định dạng / phân vùng | Khóa & độ hạt |
|---|---|---|---|
| `data/processed/fact_order_lines` | Dòng đơn hàng đã làm sạch, JOIN với đơn hàng, khách hàng, sản phẩm; có trường dẫn xuất | Parquet + Snappy, partition `order_month=yyyy-MM` | 1 dòng / `item_id`; `item_id` unique |
| `data/analytics/daily_sales` | Doanh thu, số đơn, số lượng bán, giảm giá theo ngày | Parquet, 1 file nhỏ | 1 dòng / `order_date` |
| `data/analytics/monthly_category_sales` | Doanh thu, số lượng, số đơn theo tháng × danh mục | Parquet | 1 dòng / (`order_month`, `category`) |
| `data/quarantine/<table>` | Bản ghi bị loại kèm `reject_reason` | Parquet | 1 dòng / bản ghi lỗi |
| `data/quality/quality_report.json` | Thống kê raw/valid/rejected theo bảng và lý do | JSON | 1 file / lần chạy |
| `data/quality/verification_report.json` | Kết quả đối soát sau ghi (đọc lại Parquet, so tổng) | JSON | 1 file / lần chạy |
| `data/quality/run_manifest.json` | Tham số chạy, phiên bản, thời gian từng pha, Spark config | JSON | 1 file / lần chạy |

**Quy tắc doanh thu:** chỉ các đơn có `status` ∈ {`PAID`, `SHIPPED`, `DELIVERED`} được tính vào doanh thu. `PLACED` chưa phát sinh doanh thu; `CANCELLED` và `RETURNED` bị loại khỏi KPI doanh thu nhưng vẫn nằm trong fact với cờ `is_revenue_sale = false`.

**Công thức:**
- `gross_amount = quantity × unit_price`
- `discount_amount = gross_amount × discount_pct`
- `net_amount = gross_amount − discount_amount`
- `net_revenue` trong mart = tổng `net_amount` của dòng có `is_revenue_sale = true`.

## 6. Quy tắc chất lượng dữ liệu

| Quy tắc | Bảng | Hành động | Lý do ghi nhận |
|---|---|---|---|
| Khóa chính NULL/rỗng | tất cả | Loại → quarantine | `null_primary_key` |
| Trùng khóa chính | tất cả | Giữ bản ghi có `ingested_at` lớn nhất; ghi nhận số lượng | `duplicate_primary_key` |
| Khóa ngoại mồ côi | orders, order_items | Loại khỏi fact → quarantine | `orphan_customer`, `orphan_order`, `orphan_product` |
| Timestamp không parse được/ngoài miền | orders, customers | Loại → quarantine | `invalid_timestamp` |
| Trạng thái ngoài danh sách | orders | Loại → quarantine | `invalid_status` |
| Số lượng ≤ 0 hoặc > 100 | order_items | Loại → quarantine | `invalid_quantity` |
| Đơn giá ≤ 0 | products, order_items | Loại → quarantine | `invalid_price` |
| Giảm giá ngoài [0, 0.9] | order_items | Loại → quarantine | `invalid_discount` |
| Dòng JSON hỏng | orders | Loại → quarantine | `corrupt_record` |
| Chuỗi có khoảng trắng thừa | tất cả | Trim | (chuẩn hóa, không loại) |
| Trạng thái/kênh/thanh toán sai hoa-thường | orders | Chuẩn hóa uppercase | (chuẩn hóa, không loại) |
| Email sai hoa-thường | customers | Chuẩn hóa lowercase | (chuẩn hóa, không loại) |

Bản ghi bị loại không làm dừng pipeline. Nếu tỷ lệ loại vượt ngưỡng cấu hình (mặc định 20%) hoặc vi phạm đối soát tổng tiền, pipeline trả mã lỗi để tránh công bố KPI sai.

## 7. Cấu trúc báo cáo (Mục 6.1) và nơi đáp ứng

| Mục báo cáo | Nội dung dự kiến | Nguồn dữ kiện | Task |
|---|---|---|---|
| Trang bìa, thông tin | Tên đề tài, học phần, sinh viên, phân công | Thông tin sinh viên | 5 |
| Tóm tắt (150–250 từ) | Bài toán, pipeline, công nghệ, kết quả nổi bật | Kết quả thực tế | 5 |
| 1. Giới thiệu | Bối cảnh, mục tiêu, phạm vi, câu hỏi kỹ thuật | Mục 1, 3 | 5 |
| 2. Cơ sở và công nghệ | Big Data, Storage/Processing, Spark, Parquet, CSV/JSON | `docs/architecture.md` | 5 |
| 3. Dữ liệu và yêu cầu | Nguồn, schema, quy mô, đặc trưng, data contract | Mục 3–5, `_manifest.json` | 5 |
| 4. Thiết kế hệ thống | Kiến trúc, data-flow, chọn công nghệ, cấu hình | `docs/architecture.md` | 5 |
| 5. Cài đặt và triển khai | Môi trường, module, xử lý lỗi, cách chạy | Code + README | 5 |
| 6. Thực nghiệm và đánh giá | Kịch bản, dữ liệu, tiêu chí, kết quả đo, phân tích | `outputs/benchmark/` | 4, 5 |
| 7. Kết quả demo | Log, ảnh chụp, output Parquet, KPI | `docs/evidence/`, logs | 4, 5 |
| 8. Thảo luận | Điểm mạnh, hạn chế, bài học, hướng cải tiến | Kết quả + nhật ký lỗi | 5 |
| 9. Kết luận | Mức độ đạt mục tiêu, tích hợp giai đoạn sau | Đối chiếu checklist | 5 |
| Tài liệu tham khảo | Spark, Parquet, Big Data, tài liệu chính thức | Nguồn có thật | 5 |
| Phụ lục | Hướng dẫn chạy, schema, phân công, khai báo AI | README, code | 5, 6 |

## 8. Đối chiếu thang điểm (Mục 6.2)

| Tiêu chí | Điểm | Cách đáp ứng | Minh chứng |
|---|---|---|---|
| Hoàn thành hệ thống theo phạm vi | 2,5 | Pipeline raw → clean → join → aggregate → Parquet, chạy end-to-end | Log chạy, output Parquet |
| Thiết kế và triển khai kỹ thuật | 2,0 | Module tách biệt, schema tường minh, xử lý lỗi, cấu hình | Code, test, README |
| Thực nghiệm và bằng chứng | 2,0 | Quality report, verification, benchmark nhiều quy mô | CSV/JSON/PNG, log |
| Đặc trưng Big Data và mở rộng | 1,5 | Volume/Variety/Veracity, đo theo quy mô, phân tích giới hạn local | Benchmark, báo cáo |
| Phân tích kết quả và thảo luận | 1,0 | Giải thích thời gian, độ trễ, hạn chế một máy | Báo cáo chương 6, 8 |
| Chất lượng báo cáo, tái lập | 1,0 | README, lệnh rõ, cấu hình, phân công, khai báo AI | README, phụ lục |

## 9. Minh chứng cần nộp (Mục 7)

| Minh chứng | Cách tạo | Trạng thái dự kiến |
|---|---|---|
| Báo cáo PDF | Xuất từ báo cáo Markdown/Word theo Mục 6.1 | DONE: `docs/report.pdf` 44 trang, 7 hình, 1.846.789 byte, 0 placeholder; nguồn `docs/report.md` |
| Mã nguồn + cấu hình | Repository/thư mục nén, README | DONE: `dist/bigdata-ecommerce-submission.zip` 85 file; đóng gói theo `docs/submission-checklist.md` |
| Dữ liệu | Script sinh + manifest; giữ bộ mẫu nhỏ, không nộp toàn bộ dữ liệu lớn | DONE: generator + manifest + `docs/evidence/sample_output.json` |
| Demo | Log, ảnh chụp terminal/Parquet, biểu đồ benchmark; không tạo ảnh giả | DONE: `outputs/benchmark/`, `outputs/figures/`, log; báo cáo chương 6–7 |
| Bảng phân công | 01 sinh viên, mô tả phần việc thực tế | DONE: Phụ lục E đã điền `Chiêu Bảo Khang` / `3123411139` |
| Khai báo AI | Công cụ, mục đích, phần đã kiểm tra/chỉnh sửa | DONE: Phụ lục D ghi `ChatGPT` và `OpenCode (DeepSeek V4.1 Flash Free)` phiên bản 1.19.4; mục đích/phạm vi đã có |

## 10. Ngoài phạm vi (không triển khai, không tuyên bố)

- Kafka, Spark Structured Streaming, Hadoop cluster, HDFS, Kubernetes, Docker.
- Dashboard web, Power BI/Tableau, API, rule engine, hành động tự động.
- Mô hình machine learning, graph analytics.
- Dữ liệu thương mại điện tử thật; dữ liệu chỉ là mô phỏng có seed.
- Xử lý phân tán nhiều máy; chỉ Spark local trên một máy Windows.
- Cam kết throughput/latency của hệ thống production.

## 11. Kế hoạch và kết quả thực nghiệm (tóm tắt)

- Quy mô mục tiêu: 100.000 / 500.000 / 1.000.000 đơn hàng; nếu máy hoặc thời gian không đáp ứng, hạ quy mô và ghi rõ quy mô thực tế, không suy diễn.
- Cấu hình máy: 8 logical CPU, 32 GB RAM (đo lại khi chạy); Spark `local[*]`, driver memory cấu hình được.
- Đo: thời gian sinh dữ liệu, đọc, làm sạch/validate, JOIN/enrich, tổng hợp, ghi, tổng; số bản ghi/dung lượng.
- Lặp thực tế: 3 lần cho 100k, 2 lần cho 500k, 1 lần cho 1M; báo cáo trung vị và min–max, nêu rõ 1M chỉ một lần đo.
- So sánh partition: `spark.sql.shuffle.partitions` ∈ {8, 16, 32} ở quy mô trung bình.
- Kiểm soát dung lượng đĩa: xóa/ghi đè dữ liệu benchmark giữa các mức; giữ tối thiểu kết quả đo, không giữ toàn bộ raw 1M trong gói nộp.
- Giới hạn: Spark local chia sẻ CPU/RAM/đĩa với hệ điều hành; không đại diện cho cluster; thời gian bị ảnh hưởng bởi OneDrive, antivirus, cache đĩa.

**Kết quả đã chạy thật (2026-11-17):**

| Quy mô | Repeat | Pipeline median (s) | Throughput median (đơn/s) | Fact rows | Verification |
|---:|---:|---:|---:|---:|---|
| 100.000 | 3 | 45,274 | 2.208,8 | 231.443 | 15/15 PASS |
| 500.000 | 2 | 102,047 | 4.988,6 | 1.158.776 | 15/15 PASS |
| 1.000.000 | 1 | 169,339 | 5.905,3 | 2.311.446 | 15/15 PASS |

Sweep 100k: 8 partitions = 67,709 s (cold start 7,383 s), 16 = 41,255 s, 32 = 44,220 s. Chi tiết, outlier generation 500k và hạn chế: `docs/benchmark.md`; số liệu máy đọc: `outputs/benchmark/combined_summary.json`; biểu đồ: `outputs/figures/`.

## 12. Truy vết yêu cầu → task

| Task | Yêu cầu chính được đáp ứng |
|---|---|
| 1 | 5.1, 5.2, 5.5, 5.6 (thiết kế); Mục 6 cấu trúc báo cáo |
| 2 | 5.3, 5.4, 5.5, 5.8 (môi trường, generator, pipeline) |
| 3 | 5.7, 5.8 (kiểm chứng đúng đắn, log, test) |
| 4 | 5.2, 5.7 (thực nghiệm, bằng chứng, biểu đồ) |
| 5 | 5.6, 5.7, Mục 6.1 (sơ đồ, README, báo cáo, minh chứng) |
| 6 | 5.8, Mục 7, 8 (audit, tái lập, đóng gói, khai báo AI) |

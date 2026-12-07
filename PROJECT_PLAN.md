# Big Data E-commerce — Project Plan & Memory

> **Mục đích:** bộ nhớ dự án cho AI coding agent và sinh viên, dùng qua nhiều phiên với giới hạn credit.
> **Cập nhật gần nhất:** 2026-11-18 (correction AI declaration — gói nộp READY)
> **Trạng thái tổng:** Task 1–6 DONE. Báo cáo Markdown/PDF đã điền thông tin sinh viên/AI, 0 placeholder; ZIP cuối 85 file đã tạo và kiểm chứng. Chưa chạy lại toàn bộ từ venv sạch (không bắt buộc trừ khi giảng viên yêu cầu); sinh viên vẫn phải tự xác nhận hiểu bài trước khi bảo vệ.

## 0. Thông tin nhanh

| Hạng mục | Giá trị |
|---|---|
| Đề tài | Xây dựng quy trình xử lý và tổng hợp dữ liệu giao dịch thương mại điện tử bằng Apache Spark |
| Phạm vi | Storage → Processing |
| Hình thức | Đồ án cá nhân (báo cáo vẫn có bảng phân công 01 thành viên) |
| Thời gian | 2 ngày, 6 task lớn |
| Tài liệu yêu cầu | `Yêu cầu đồ án.docx` (nguồn chính thức, ưu tiên cao nhất) |
| Thiết kế chi tiết | `docs/architecture.md` |
| Đối chiếu yêu cầu | `docs/requirements-mapping.md` |
| Môi trường mục tiêu | Windows, Python 3.13 venv, Java 17, PySpark 4.x, `local[*]` |
| Sản phẩm cuối | Code chạy được + dữ liệu tái tạo + Parquet + test + benchmark + sơ đồ + README + báo cáo + audit |

## 1. Quy tắc làm việc giữa các phiên

1. Đầu phiên: đọc `PROJECT_PLAN.md`, `Yêu cầu đồ án.docx`, `README.md`, `docs/architecture.md`, kiểm tra file hiện có và Git status.
2. Chỉ làm **một task lớn** được giao; không nhảy sang task sau.
3. Tiếp tục từ trạng thái hiện tại; không làm lại phần đã hoàn thành nếu không có lý do kỹ thuật.
4. Làm trực tiếp trong thư mục project; không tạo project lồng; không ghi file ra ngoài trừ thư mục tạm cho công cụ.
5. Ưu tiên giải pháp đơn giản, chạy được trên Windows, dễ giải thích khi bảo vệ.
6. **Không bịa** số liệu, log, ảnh chụp, kết quả test hay thời gian chạy.
7. Sau khi viết code: chạy thật, kiểm tra output, sửa lỗi trước khi báo hoàn thành.
8. Cuối phiên: cập nhật mục 7 (status), 9 (session log), 11 (decision log), 12 (next task); in SESSION HANDOFF.
9. Chỉ đánh dấu `DONE` khi artifact tồn tại và kiểm tra tương ứng đã chạy thành công.

## 2. Nguồn yêu cầu và xử lý tài liệu

- `Yêu cầu đồ án.docx` ban đầu **không có** trong thư mục project; đã tìm thấy ngoài project và sao chép vào project với đúng tên.
- Nội dung docx được trích từ `word/document.xml` để đọc (không sửa file gốc). Các yêu cầu chính:
  - Mục 5.1–5.8: phạm vi, bài toán/Big Data, Input, Output, công nghệ, sơ đồ, demo/thực nghiệm, tái lập.
  - Mục 6.1: cấu trúc báo cáo cuối kỳ (10 phần + tài liệu tham khảo + phụ lục), khoảng 30 trang A4.
  - Mục 6.2: thang điểm 10.
  - Mục 7: minh chứng nộp.
  - Mục 8: quy định AI và trung thực học thuật.
- Bảng đối chiếu chi tiết: `docs/requirements-mapping.md`.

## 3. Phạm vi, bài toán và đặc trưng Big Data

**Bài toán:** Từ 4 bảng giao dịch thô (customers, products, orders, order_items) ở vùng Raw, dùng PySpark để kiểm tra chất lượng, làm sạch, chuẩn hóa, JOIN, tính trường dẫn xuất, tổng hợp doanh thu theo ngày và theo tháng × danh mục, ghi Parquet và đối soát lại kết quả.

**Bắt đầu:** dữ liệu CSV/JSON đã nằm trong `data/raw` (tương đương đầu ra của Storage/Ingestion).
**Kết thúc:** Parquet `fact_order_lines`, `daily_sales`, `monthly_category_sales`, quarantine + quality/verification report.

| Đặc trưng | Cách thể hiện | Không tuyên bố |
|---|---|---|
| Volume | 100k / 500k / 1M đơn, ~2,5 dòng/đơn; đo thời gian và dung lượng | Không nói xử lý phân tán nhiều máy |
| Variety | 4 bảng, CSV + JSON Lines, nhiều kiểu và miền giá trị | — |
| Veracity | Lỗi NULL/trùng/orphan/giá trị sai/timestamp sai/JSON hỏng có tỷ lệ cấu hình; quarantine + report | — |
| Velocity | Không triển khai streaming | Không đo/không tuyên bố throughput thời gian thực |
| Value | KPI doanh thu, AOV, doanh thu theo danh mục | Không mở rộng thành hệ BI |

**Ngoài phạm vi:** Kafka, HDFS/Hadoop cluster, Docker, Kubernetes, dashboard web, API, ML, graph, dữ liệu thật.

## 4. Kiến trúc tối giản

```text
Sources (mô phỏng)
  └─ Generator (seed, error rates)
       └─ Raw Storage: CSV + JSON Lines + _manifest.json
            └─ PySpark local[*]
                 ├─ Read schema tường minh
                 ├─ Quality audit + quarantine
                 ├─ Clean / normalize / dedup
                 ├─ JOIN orders+customers, items+orders+products
                 ├─ Derived fields (gross, discount, net, is_revenue_sale)
                 ├─ Aggregate daily + monthly×category
                 └─ Parquet (fact partition order_month) + JSON reports
                      └─ Read-back verification → benchmark → charts
```

Chi tiết sơ đồ Mermaid, ERD, schema, quy tắc lỗi, cấu hình Spark, project structure: xem `docs/architecture.md`.

**Cấu trúc thư mục mục tiêu:**

```text
ecom_pipeline/   # config, schemas, generator, cleaning, quality, transforms, pipeline, verification, benchmark, charts
tests/           # pytest
docs/            # requirements-mapping, architecture, evidence, report
data/            # raw, processed, analytics, quarantine, quality (sinh ra, gitignore)
outputs/         # logs, benchmark, figures (sinh ra, gitignore)
```

## 5. Kế hoạch 2 ngày — 6 task lớn

### NGÀY 1

#### Task 1 — Phân tích yêu cầu, thiết kế, khởi tạo project ✅ DONE

**Mục tiêu:** Hiểu đúng yêu cầu, chốt phạm vi/schema/data-flow/kiến trúc, tạo khung tài liệu và cấu hình project.

**Đã làm:**
- Đọc `PROJECT_PLAN.md` cũ, trích và đọc toàn bộ `Yêu cầu đồ án.docx`.
- Lập bảng đối chiếu 5.1–5.8, cấu trúc báo cáo 6.1, thang điểm 6.2, minh chứng 7, quy định AI 8.
- Chốt 4 bảng, schema, khóa, quy tắc lỗi, output, quy tắc doanh thu.
- Chốt kiến trúc Storage → Processing, Spark local, Parquet phân vùng.
- Xác định cấu trúc project và công nghệ tối thiểu.
- Tạo `.gitignore`, `requirements.txt` (chưa pin phiên bản), `README.md` khởi đầu.
- Ghi nhận rủi ro môi trường (Python 3.14, Java 25).

**Điều kiện hoàn thành:** ✅ Có mapping, phạm vi, schema, data-flow, cấu trúc project và kế hoạch 6 task.

**Chưa làm (chuyển Task 2):** cài đặt môi trường, pin phiên bản, smoke test PySpark, code generator/pipeline.

#### Task 2 — Sinh dữ liệu và pipeline PySpark hoàn chỉnh — DONE

**Mục tiêu:** Có môi trường chạy thật, generator tái lập và pipeline end-to-end từ Raw đến Parquet.

**Công việc:**
1. Tạo virtual environment bằng Python 3.13; xác minh Java 17; cài PySpark/pytest/matplotlib; **pin phiên bản thực tế** vào `requirements.txt`.
2. Smoke test: khởi tạo SparkSession `local[*]`, tạo DataFrame nhỏ, ghi/đọc Parquet; ghi log kết quả.
3. Tạo package `ecom_pipeline`: config, spark_session, schemas, io_utils.
4. Generator: 4 bảng, CSV + JSON Lines, seed, quy mô, tỷ lệ lỗi cấu hình; ghi `_manifest.json`; kiểm tra dung lượng đĩa.
5. Pipeline: đọc schema tường minh → audit → clean/normalize/dedup → quarantine → JOIN → derived → aggregate → Parquet → đọc lại đối soát → report.
6. Chạy thật với bộ nhỏ (ví dụ 2.000 đơn) và một bộ trung bình (100.000 đơn nếu thời gian cho phép); lưu log, xem output Parquet.
7. Cập nhật README với lệnh đã chạy thật.

**Điều kiện hoàn thành:**
- [x] SparkSession chạy được trên máy; log smoke test có thật.
- [x] Generator tạo đủ 4 bảng + manifest; chạy lại cùng seed cho cùng dữ liệu.
- [x] Pipeline chạy end-to-end không lỗi; có fact + 2 mart + quarantine + report.
- [x] Đọc lại Parquet thành công; verification PASS.
- [x] `requirements.txt` pin phiên bản; README có lệnh đã kiểm chứng.

**Kết quả thực tế:**
- Smoke test PASS: Spark 4.3.0, Java 17.0.12, Parquet 3 dòng, `amount_sum=60.75`.
- Bộ 2.000 đơn: fact 4.508 dòng, 36 partition, 47,3 giây, verification PASS.
- Bộ 100.000 đơn: raw 367.178 dòng, fact 231.443 dòng, 173.548 dòng doanh thu, 36 partition, 66,5 giây, verification PASS 15/15.
- 100k loại 26.947 dòng (7,34%): cleaning 9.046 + orphan/FK 17.901; ngưỡng 20%.
- Seed 42 tái lập: SHA256 4 file dữ liệu giống nhau khi sinh 2 lần.
- Log: `outputs/logs/smoke_test.log`, `pipeline_small-2000.log`, `pipeline_100k-orders.log`.

#### Task 3 — Kiểm thử pipeline, kiểm tra đúng đắn, sửa lỗi — DONE

**Mục tiêu:** Chứng minh kết quả đúng bằng test tự động và dữ liệu kỳ vọng tính tay, không chỉ "chạy không lỗi".

**Công việc:**
- Test generator: số dòng, PK unique, FK hợp lệ khi error rate = 0, tái lập seed, lỗi xuất hiện khi bật error rate.
- Test cleaning: NULL, trùng (giữ bản `ingested_at` mới nhất), trim/chuẩn hóa, giá trị ngoài miền, orphan.
- Test transforms: JOIN đúng, loại orphan, công thức gross/discount/net, quy tắc trạng thái doanh thu, tổng hợp daily/monthly.
- Test output: ghi/đọc Parquet, partition, schema, count/sum khớp.
- Test end-to-end: dataset nhỏ 50–200 đơn, chạy pipeline, kiểm tra report + Parquet.
- Chạy `python -m pytest -q`, sửa đến khi PASS; lưu log test.

**Điều kiện hoàn thành:**
- [x] Toàn bộ test PASS trên máy thật.
- [x] Có ít nhất một dataset nhỏ với kết quả kỳ vọng tính tay được đối chiếu.
- [x] Các lỗi phát hiện được ghi lại và đã sửa hoặc nêu rõ.

**Kết quả thực tế:**
- Tạo `pytest.ini`, `tests/conftest.py`, `tests/support.py` và 4 file test; tổng **23 test**.
- `tests/test_generator.py`: 5 test; counts/schema/manifest, seed tái lập, seed khác thay đổi dữ liệu, lỗi cấu hình thực sự xuất hiện, validate config.
- `tests/test_cleaning.py`: 12 test; normalize 4 bảng, NULL/blank, cast, miền giá trị, status/payment/channel/currency, dedup giữ `ingested_at` mới nhất, quarantine Parquet.
- `tests/test_transforms.py`: 4 test; orphan/FK, fact amount tính tay (`gross/discount/net`), doanh thu chỉ PAID/SHIPPED/DELIVERED, daily/monthly tính tay, không có `full_name`/`email`.
- `tests/test_pipeline_integration.py`: 2 test; pipeline subprocess trên 24 đơn sạch (34 fact) và dữ liệu lỗi (JSON hỏng + duplicate), quality gate FAIL đúng ngưỡng 0.
- Full suite: **23 passed in 384.92s** (log cuối); unit/integration-fast: **21 passed, 2 deselected in 353.00s**; integration: **2 passed, 21 deselected in 119.67s**.
- Log test: `outputs/logs/pytest_full.log`.
- Không phát hiện lỗi logic nghiệp vụ trong pipeline. Sửa hạ tầng test: schema helper thiếu `ingested_at`; giả định duplicate product luôn xảy ra; parse stdout có dòng Spark tắt process; chuyển đổi timestamp UTC → local khi assert.
- Sửa cấu hình Spark cho Windows: `local[2]`, `spark.python.worker.reuse=true`, `spark.python.worker.timeout=120` để tránh lỗi "Python worker failed to connect back" khi suite chạy dài.

### NGÀY 2

#### Task 4 — Thực nghiệm, đo thời gian, biểu đồ — DONE

**Mục tiêu:** Có số liệu thực nghiệm trung thực theo nhiều quy mô và cấu hình partition.

**Công việc:**
- Chạy các mức 100k / 500k / 1M đơn (điều chỉnh nếu vượt tài nguyên/thời gian; ghi rõ mức thực tế).
- Lặp 3 lần/mức nếu khả thi; 1M tối thiểu 1 lần nếu thời gian hạn chế.
- So sánh `spark.sql.shuffle.partitions` ∈ {8, 16, 32} ở mức 500k (2 lần/cấu hình).
- Đo: generate, read, clean/validate, join/enrich, aggregate, write, verify, total; ghi số dòng/dung lượng.
- Lưu `outputs/benchmark/benchmark_results.csv`, summary JSON, environment JSON, log.
- Vẽ biểu đồ Matplotlib: runtime theo quy mô; phase breakdown; runtime theo partition; throughput.
- Phân tích giới hạn Spark local, ảnh hưởng OneDrive/antivirus/cache.

**Điều kiện hoàn thành:**
- [x] Có CSV/JSON kết quả đo thật, không sửa tay.
- [x] Có ít nhất 3 biểu đồ PNG đọc được.
- [x] Báo cáo ghi rõ cấu hình máy, phiên bản, số partition, số lần lặp, cách lấy số liệu.
- [x] Nêu rõ mức nào không chạy được (nếu có) và lý do.

#### Task 5 — Sơ đồ, README, minh chứng, báo cáo — DONE

**Mục tiêu:** Tài liệu khớp code thực tế, người khác tái lập được, báo cáo đúng cấu trúc giảng viên.

**Công việc:**
- Render sơ đồ kiến trúc/data-flow/ERD từ Mermaid; kiểm tra khớp code.
- Hoàn thiện README: yêu cầu môi trường, cài đặt, sinh dữ liệu, chạy pipeline, test, benchmark, xem output; lệnh đã kiểm chứng.
- Tạo `docs/evidence/`: checklist minh chứng, log thật, hướng dẫn chụp màn hình (terminal, schema, raw, Parquet, test, biểu đồ).
- Viết báo cáo tiếng Việt theo Mục 6.1: bìa, tóm tắt 150–250 từ, 9 chương, tài liệu tham khảo, phụ lục; dùng số liệu thật; chỗ thiếu ghi rõ.
- Thêm bảng phân công (01 sinh viên) và khai báo AI (công cụ, mục đích, phần đã kiểm tra).

**Điều kiện hoàn thành:**
- [x] Sơ đồ không sai lệch so với code.
- [x] README đủ để chạy lại từ đầu.
- [x] Báo cáo đủ cấu trúc, nhất quán với code/số liệu, không bịa.
- [x] Có danh sách minh chứng và khai báo AI.

**Kết quả thực tế (2026-11-18):**
- `docs/report.md`: báo cáo tiếng Việt đủ 9 chương, tóm tắt 223 từ, tài liệu tham khảo, phụ lục A–E, bảng phân công 01 thành viên và khai báo AI.
- `docs/report.pdf`: 44 trang A4, 7 hình; xuất từ Markdown qua HTML bằng Chrome headless. `docs/report.html` là bản trung gian.
- `docs/report-evidence.md`: ánh xạ khẳng định → artifact; `docs/report-checklist.md`: đối chiếu yêu cầu.
- `docs/report/assets/`: `architecture.png`, `data_flow.png`, `erd.png`.
- `docs/evidence/sample_output.json`: mẫu fact/daily/monthly thật từ `smoke-2k-b`.
- Chưa tạo DOCX do thiếu converter tin cậy; PDF là bản nộp chính. Task 5 ban đầu dùng placeholder cá nhân/AI; đã điền đầy đủ ở phiên finalization.

#### Task 6 — Audit, chạy lại, sửa lỗi, đóng gói — DONE (audit + finalization)

**Mục tiêu:** Xác nhận sản phẩm có thể nộp và tái lập.

**Công việc:**
- Đối chiếu từng yêu cầu 5.1–5.8, 6.1, 7, 8 với sản phẩm; lập checklist PASS/PARTIAL/FAIL kèm minh chứng.
- Chạy lại quy trình sạch theo README: tạo venv (hoặc dùng venv sạch), sinh dữ liệu nhỏ, chạy pipeline, test, xem output.
- Kiểm tra đường dẫn, file thừa, dữ liệu quá lớn, thông tin nhạy cảm, log lỗi.
- Sửa lỗi phát hiện; chạy lại test.
- Đóng gói (zip/repo) và ghi rõ phần chưa hoàn thành.

**Điều kiện hoàn thành:**
- [x] Checklist cuối có minh chứng cho từng mục — `docs/final-audit.md`, `docs/submission-checklist.md`.
- [ ] Chạy lại toàn bộ chuỗi theo README trong venv sạch — audit mới chạy lại toàn bộ pytest, chưa tạo venv mới; không bắt buộc trừ khi giảng viên yêu cầu.
- [x] Gói nộp đã tạo — `dist/bigdata-ecommerce-submission.zip`, 85 file, CRC OK, đủ thành phần bắt buộc, 0 file bị cấm.
- [x] Không còn tuyên bố chưa được kiểm chứng — report/docs đã rà soát; các giới hạn còn lại được nêu rõ.

**Kết quả thực tế (2026-11-18):**
- Audit độc lập code/docs/report/PDF/benchmark; kết luận kỹ thuật ban đầu **CONDITIONAL PASS**, không có FAIL kỹ thuật.
- Chạy lại toàn bộ pytest: **30 passed in 368.73s**, log `outputs/logs/pytest_task6_final.log`.
- `docs/report.pdf` sau finalization: 44 trang, 7 hình, 1.846.789 byte; đã kiểm tra trực quan trang bìa, trang 27, Phụ lục D trang 43, Phụ lục E trang 44.
- Tạo `docs/final-audit.md` và `docs/submission-checklist.md`.
- Sửa low-risk docs/report: làm rõ 1M một lần đo, Java metadata, phân rã pha, `expected` doanh thu, Task 6; sửa link/path/command.
- Finalization: điền thông tin sinh viên/AI, xuất lại PDF 0 placeholder, tạo `dist/bigdata-ecommerce-submission.zip` 85 file và kiểm tra CRC/thành phần/exclusions.
- Không chạy lại benchmark (không cần thiết và tốn thời gian); chưa chạy lại toàn bộ chuỗi trong venv sạch.

## 6. Tiêu chí hoàn thành tổng thể

- [x] Đọc và đối chiếu tài liệu yêu cầu giảng viên.
- [x] Xác định ranh giới Storage → Processing.
- [x] Mô tả bài toán và 3 đặc trưng Big Data có lập luận (Volume, Variety, Veracity).
- [x] Có mô tả Input, Output và schema dự kiến.
- [x] Có script sinh dữ liệu cấu hình quy mô + seed + lỗi.
- [x] Có dữ liệu lỗi/thiếu/trùng thực tế để kiểm tra.
- [x] Có pipeline PySpark chạy được.
- [x] Có làm sạch, chuẩn hóa, JOIN, tổng hợp.
- [x] Có Parquet đọc lại và đối soát.
- [x] Có test tự động PASS.
- [x] Có thực nghiệm nhiều quy mô + thời gian thật.
- [x] Có sơ đồ render + minh chứng.
- [x] Có README tái lập đã kiểm chứng.
- [x] Có báo cáo theo cấu trúc + tài liệu tham khảo + khai báo AI.
- [ ] Đã chạy lại từ đầu theo README (Task 6) — audit đã chạy lại toàn bộ pytest; chưa chạy lại toàn bộ chuỗi trong venv sạch (không bắt buộc trừ khi giảng viên yêu cầu).
- [x] Đã audit cuối, tạo checklist nộp và kết luận sẵn sàng nộp (Task 6) — `docs/final-audit.md`, `docs/submission-checklist.md`; trạng thái cuối READY.

## 7. Project status

| # | Task | Trạng thái | Ghi chú |
|---|---|---|---|
| 1 | Phân tích yêu cầu, thiết kế, khởi tạo project | **DONE** | Docs mapping + architecture + plan 6 task + skeleton files |
| 2 | Sinh dữ liệu + pipeline PySpark | **DONE** | Venv 3.13.14, PySpark 4.3.0, Java 17.0.12; smoke + 2k + 100k PASS; report/verification PASS |
| 3 | Kiểm thử, kiểm tra đúng đắn, sửa lỗi | **DONE** | 23/23 pytest PASS; 21 unit + 2 end-to-end; 384,92 giây; log `outputs/logs/pytest_full.log` |
| 4 | Thực nghiệm, đo thời gian, biểu đồ | **DONE** | 100k×3, 500k×2, 1M×1 PASS; sweep 8/16/32; CSV/JSON/log + 8 PNG; `docs/benchmark.md`; 30/30 pytest |
| 5 | Sơ đồ, README, minh chứng, báo cáo | **DONE** | Báo cáo Markdown/PDF 44 trang, 7 hình, 3 sơ đồ; thông tin cá nhân/AI đã điền ở finalization; checklist, evidence đầy đủ |
| 6 | Audit, chạy lại, đóng gói | **DONE** | Audit + 30/30 pytest PASS (368,73 s); finalization xuất PDF 44 trang/7 hình/0 placeholder; ZIP 85 file CRC OK; kết luận READY; clean-venv là kiểm chứng bổ sung |

Trạng thái hợp lệ: `NOT STARTED`, `IN PROGRESS`, `BLOCKED`, `DONE`.

## 8. Môi trường hiện tại (khảo sát 2026-11-17)

| Hạng mục | Kết quả khảo sát | Đánh giá |
|---|---|---|
| OS | Windows, PowerShell 5.1 | Phù hợp |
| CPU/RAM | 8 logical processors, 32 GB RAM | Đủ cho Spark local và 1M đơn |
| Ổ C: | ~7,5 GB trống sau benchmark 1M (trước benchmark ~9,1 GB) | **Hạn chế**; cần quản lý dữ liệu benchmark |
| Python mặc định | 3.14.4, pip 26.0.1 | **Rủi ro** tương thích PySpark |
| Python khác | 3.13.14 (Windows Store) | Đã tạo `.venv` bằng `--copies` |
| Java mặc định | OpenJDK 25.0.4 | **Rủi ro**; Spark 4 hỗ trợ Java 17/21 |
| Java 17 | JRE 17.0.12 (Eclipse Adoptium) | Đã xác minh, Spark dùng Java 17 |
| PySpark | 4.3.0 (Hadoop client 3.5.0) | Đã cài, smoke test PASS |
| Hadoop Windows | winutils + hadoop.dll 3.3.6 | Đã đặt trong `tools/hadoop/bin`; cần thiết cho local |
| Git | Repo cha `Projects` có branch `master`, chưa có commit; project chưa được commit | Không commit nếu người dùng không yêu cầu |
| Node/npx | v24.15.0, npx khả dụng | Có thể render Mermaid ở Task 5 |
| Dữ liệu | Raw 100k + processed/analytics/quarantine/quality | Đã sinh, tái lập bằng seed 42 |

**Rủi ro chính và phương án:**
1. PySpark không hỗ trợ Python 3.14 → dùng venv Python 3.13; nếu vẫn lỗi, cài Python 3.11/3.12.
2. Spark không chạy với Java 25 → đặt `JAVA_HOME` sang JRE 17; nếu thiếu công cụ, cài Temurin JDK 17.
3. Windows thiếu Hadoop native library → thử ghi Parquet/local trước; chỉ thêm `winutils`/`hadoop.dll` nếu có lỗi thực tế và ghi rõ nguồn.
4. OneDrive/antivirus làm chậm IO → đặt `spark.local.dir` ngoài OneDrive; đo và nêu trong báo cáo.
5. Ít dung lượng đĩa → giới hạn quy mô, xóa dữ liệu giữa các mức benchmark, kiểm tra free disk trước khi sinh.
6. Task 2 quá lớn trong một phiên → ưu tiên môi trường + generator + pipeline nhỏ trước; nếu chưa xong, giữ Task 2 `IN PROGRESS`, không chuyển Task 3.

## 9. Session log

### Phiên 1 — 2026-11-17

- **Task:** Task 1 — Phân tích yêu cầu, thiết kế, khởi tạo project.
- **Trạng thái:** DONE.
- **Việc đã hoàn thành:**
  - Đọc `PROJECT_PLAN.md` cũ (438 dòng).
  - Tìm và đọc `Yêu cầu đồ án.docx` (ban đầu không có trong project; tìm thấy ngoài project).
  - Sao chép docx vào project với tên `Yêu cầu đồ án.docx`; trích 130 dòng văn bản từ `word/document.xml` để đọc.
  - Lập mapping đầy đủ yêu cầu 5.1–5.8, báo cáo 6.1, thang điểm 6.2, minh chứng 7, AI 8.
  - Chốt schema 4 bảng, data contract, quy tắc chất lượng, output Parquet, quy tắc doanh thu.
  - Chốt kiến trúc, data-flow, ERD, cấu trúc package `ecom_pipeline`, chiến lược test/benchmark.
  - Tạo skeleton: `.gitignore`, `requirements.txt` (chưa pin), `README.md` khởi đầu.
  - Điều chỉnh kế hoạch thành 6 task lớn trong 2 ngày.
- **File đã tạo/sửa:**
  - `PROJECT_PLAN.md` (viết lại theo 6 task, trạng thái, decision log)
  - `docs/requirements-mapping.md` (mới)
  - `docs/architecture.md` (mới)
  - `README.md` (mới)
  - `.gitignore` (mới)
  - `requirements.txt` (mới, chưa pin phiên bản)
  - `Yêu cầu đồ án.docx` (sao chép từ ngoài project, không sửa nội dung)
- **Lệnh đã chạy (thực tế):**
  - `Get-ChildItem` kiểm tra thư mục; phát hiện thiếu docx.
  - `python --version`, `java -version`, `pip --version`, `pip list`.
  - `py -0p` (phát hiện Python 3.13 và 3.14).
  - Tìm docx ngoài project; sao chép vào project.
  - Script Python tạm (trong `%TEMP%`) đọc `word/document.xml`, ghi text UTF-8 để đọc.
  - `git rev-parse --show-toplevel`, `git status --short` (repo cha `Projects`, chưa có commit).
  - `Get-CimInstance Win32_ComputerSystem`, `Get-PSDrive C` (RAM/CPU/dung lượng).
  - `node --version` (v24.15.0), kiểm tra `npx`.
- **Kết quả kiểm tra:**
  - Docx trích được 9.467 ký tự, 130 dòng; đọc đầy đủ yêu cầu.
  - Docs và file skeleton tồn tại trong project.
  - **Chưa có test code** vì Task 1 chỉ thiết kế; không tuyên bố test PASS.
- **Lỗi/vấn đề còn lại:** docx thiếu ở vị trí dự kiến; Python 3.14/Java 25 rủi ro; đĩa trống ít; PySpark chưa cài.
- **Việc chưa được xác minh:** render Mermaid; tương thích PySpark/Python 3.13/Java 17; pin requirements; nhu cầu `winutils`; khả thi thời gian benchmark 1M.
- **Next task:** Task 2.

### Phiên 2 — 2026-11-17 — Task 2

- **Task:** Task 2 — Sinh dữ liệu và pipeline PySpark hoàn chỉnh.
- **Trạng thái:** DONE.
- **Việc đã hoàn thành:**
  - Tạo `.venv` bằng Python 3.13.14 (`--copies`); cài và pin `pyspark==4.3.0`, `pytest==9.2.0`, `matplotlib==3.11.2`.
  - Tải winutils/hadoop.dll 3.3.6, kiểm tra SHA256; `winutils chmod` exit 0.
  - Smoke test Spark 4.3.0 + Java 17.0.12: DataFrame 3 dòng, Parquet đọc lại 3 dòng, `amount_sum=60.75`.
  - Viết package `ecom_pipeline`: config, schemas, spark_session, io_utils, quality, generator, cleaning, transforms, verification, pipeline, `__init__`.
  - `spark_session` tự xử lý short path 8.3, Java 17, `HADOOP_HOME`, `SPARK_LOCAL_DIRS`, `SPARK_LOCAL_IP`.
  - Generator 4 bảng CSV/JSON Lines + manifest; seed 42; tỷ lệ lỗi cấu hình; kiểm tra dung lượng.
  - Pipeline: read schema → audit → clean/dedup → quarantine → FK/orphan → fact → daily/monthly → Parquet → verification → reports.
  - Chạy bộ 2.000 đơn: fact 4.508 dòng, 36 partition, 47,3 giây, PASS.
  - Chạy bộ 100.000 đơn: raw 367.178 dòng, fact 231.443 dòng, 173.548 dòng doanh thu, 36 partition, 66,5 giây, verification 15/15 PASS.
  - Kiểm tra seed: sinh 2 lần cùng seed 42, SHA256 4 file dữ liệu giống nhau.
  - Cập nhật README với môi trường, lệnh cài/chạy, output và kết quả thật.
- **File đã tạo/sửa:**
  - `ecom_pipeline/__init__.py`, `config.py`, `schemas.py`, `spark_session.py`, `io_utils.py`, `quality.py`, `generator.py`, `cleaning.py`, `transforms.py`, `verification.py`, `pipeline.py`
  - `scripts/smoke_test.py`
  - `requirements.txt`, `README.md`, `PROJECT_PLAN.md`
  - `tools/hadoop/bin/winutils.exe`, `tools/hadoop/bin/hadoop.dll` (tải ngoài, đang bị gitignore)
- **Lệnh đã chạy (thực tế):**
  - Tạo venv, `pip install -r requirements.txt`, `pip list`.
  - `& ".\.venv\Scripts\python.exe" scripts\smoke_test.py`
  - `& ".\.venv\Scripts\python.exe" -m ecom_pipeline.generator --orders 2000 --overwrite`
  - `& ".\.venv\Scripts\python.exe" -m ecom_pipeline.pipeline --input data\raw --data-dir data --shuffle-partitions 8 --driver-memory 3g --run-id small-2000`
  - `& ".\.venv\Scripts\python.exe" -m ecom_pipeline.generator --orders 100000 --overwrite`
  - `& ".\.venv\Scripts\python.exe" -m ecom_pipeline.pipeline --input data\raw --data-dir data --shuffle-partitions 16 --driver-memory 4g --run-id 100k-orders`
- **Kết quả kiểm tra:**
  - Smoke test PASS; 2k PASS; 100k PASS; exit code 0.
  - 100k: loại 26.947/367.178 dòng (7,34%); fact = daily = monthly = `1.429.009.496.922,81` VND; 15/15 check PASS.
  - Report: `data/quality/quality_report.json`, `verification_report.json`, `run_manifest.json`.
  - Log: `outputs/logs/smoke_test.log`, `pipeline_small-2000.log`, `pipeline_100k-orders.log`.
- **Lỗi/vấn đề đã sửa:**
  - Generator crash khi `unit_price` là chuỗi lỗi do ternary gọi `float()` trước `try`; đã sửa.
  - Console PowerShell cp1252 gây lỗi logging tiếng Việt; đã `reconfigure(encoding="utf-8")`.
  - Đường dẫn project có dấu cách làm Spark script lỗi; đã dùng short path 8.3.
- **Việc chưa được xác minh:** pytest/kiểm tra đúng đắn (Task 3); benchmark 500k/1M (Task 4); render Mermaid/minh chứng/báo cáo (Task 5); chạy lại từ đầu theo README (Task 6).
- **Next task:** Task 3.

### Phiên 3 — 2026-11-17 — Task 3

- **Task:** Task 3 — Kiểm thử pipeline, kiểm tra đúng đắn, sửa lỗi.
- **Trạng thái:** DONE.
- **Việc đã hoàn thành:**
  - Đọc lại code generator/cleaning/transforms/verification/pipeline và docs trước khi viết test.
  - Tạo `pytest.ini` với marker `integration`; `tests/conftest.py` dùng SparkSession session-scoped; `tests/support.py` với schema/factory/helper.
  - Viết 5 test generator: counts, columns/types, manifest/files/bytes, seed tái lập, seed khác thay đổi, lỗi cấu hình, validate config.
  - Viết 12 test cleaning: normalize 4 bảng; NULL/blank; cast; miền giá trị; status/payment/channel/currency; corrupt JSON; dedup giữ `ingested_at` mới nhất; invalid duplicate không thay valid; ghi/đọc quarantine.
  - Viết 4 test transforms: orphan customer/order/product; fact không còn orphan; gross/discount/net; doanh thu chỉ PAID/SHIPPED/DELIVERED; daily/monthly tính tay; fact không có PII.
  - Viết 2 test integration: pipeline thật trong subprocess với 24 đơn sạch (34 fact, 15/15 verification) và dữ liệu lỗi (JSON hỏng + duplicate), report/quarantine/quality gate.
  - Chạy full suite: **23 passed in 384.92s**; unit: **21 passed, 2 deselected in 353.00s**; integration: **2 passed, 21 deselected in 119.67s**.
- **File đã tạo/sửa:**
  - `pytest.ini`, `tests/__init__.py`, `tests/conftest.py`, `tests/support.py`
  - `tests/test_generator.py`, `tests/test_cleaning.py`, `tests/test_transforms.py`, `tests/test_pipeline_integration.py`
  - `ecom_pipeline/spark_session.py` (thêm cấu hình worker Python cho Windows)
  - `README.md`, `PROJECT_PLAN.md`
- **Lệnh đã chạy (thực tế):**
  - `& ".\.venv\Scripts\python.exe" -m pytest -q`
  - `& ".\.venv\Scripts\python.exe" -m pytest -q -m "not integration"`
  - `& ".\.venv\Scripts\python.exe" -m pytest -q -m integration`
- **Kết quả kiểm tra:**
  - 23/23 test PASS; không có skip; 2 test integration chạy subprocess và tạo dataset tạm.
  - Integration sạch: 24 đơn → 34 fact; verification 15/15 PASS; exit 0.
  - Integration lỗi: 1 JSON hỏng + 1 duplicate → quality gate FAIL với threshold 0; quarantine ghi đúng; exit 1.
  - Không phát hiện lỗi logic nghiệp vụ; test đã bảo vệ công thức tiền, quy tắc doanh thu, dedup, orphan và quality gate.
- **Lỗi/vấn đề đã sửa:**
  - Test helper `CLEAN_ORDERS_SCHEMA` thiếu `ingested_at` → bổ sung.
  - Test giả định duplicate product luôn được sinh → đổi sang assert `>=` và dựa manifest.
  - Parse JSON kết quả subprocess bị dòng `SUCCESS: ... terminated` của Spark → quét ngược dòng bắt đầu bằng `{`.
  - Assert timestamp raw string lệch 7 giờ do Spark session UTC/PySpark local → helper `parsed_utc_to_local`.
  - `active="yes"` được Spark cast thành boolean hợp lệ → dùng `"not-a-bool"` để test invalid cast.
  - Windows "Python worker failed to connect back" khi suite dài → `local[2]`, `spark.python.worker.reuse=true`, `spark.python.worker.timeout=120`; runtime giảm từ ~10 phút xuống ~3 phút cho transforms/cleaning.
- **Việc chưa được xác minh:** benchmark 500k/1M và partition sweep (Task 4); render Mermaid/minh chứng/báo cáo (Task 5); chạy lại từ đầu theo README (Task 6).
- **Next task:** Task 4.

### Phiên 4 — 2026-11-17 — Task 4

- **Task:** Task 4 — Thực nghiệm, đo thời gian, biểu đồ.
- **Trạng thái:** DONE.
- **Việc đã hoàn thành:**
  - Tạo `ecom_pipeline/benchmark.py`: CLI chạy nhiều scale/repeat/partition, thư mục run riêng, đo generation/pipeline/phase, kiểm tra đĩa, lưu CSV/JSON/log; `--continue-on-failure`, `--cleanup-raw`, `--min-free-gb`.
  - Tạo `ecom_pipeline/charts.py`: đọc một hoặc nhiều summary, gộp session, vẽ runtime/throughput/data-size/phase-breakdown PNG.
  - Smoke 2.000 đơn PASS (session `smoke-2k-b`); lần smoke đầu `smoke-2k` lỗi `FileNotFoundException` tạm thời trên `temp_shuffle_*`, được giữ làm bằng chứng và chạy lại PASS.
  - Chạy 100.000 đơn × 3 repeat: 3/3 PASS; pipeline median 45,274 s; throughput 2.208,8 đơn/s; fact 231.443.
  - Chạy 500.000 đơn × 2 repeat: 2/2 PASS; pipeline median 102,047 s; throughput 4.988,6 đơn/s; fact 1.158.776. Generation run 1 outlier 801,967 s, run 2 38,407 s.
  - Chạy 1.000.000 đơn × 1 repeat: PASS; pipeline 169,339 s; throughput 5.905,3 đơn/s; fact 2.311.446.
  - Sweep 100k với 8/16/32 partitions: 16 nhanh nhất (41,255 s); 8 chịu cold start 7,383 s; 32 = 44,220 s.
  - Mọi run PASS có verification 15/15, quality gate PASS, reject ratio 7,30–7,44%.
  - Tạo `docs/benchmark.md`; cập nhật `README.md`, `docs/architecture.md`, `PROJECT_PLAN.md`.
- **File đã tạo/sửa:**
  - `ecom_pipeline/benchmark.py` (mới)
  - `ecom_pipeline/charts.py` (mới)
  - `tests/test_benchmark.py` (mới, 7 test helper)
  - `docs/benchmark.md` (mới)
  - `README.md`, `docs/architecture.md`, `PROJECT_PLAN.md`
  - Kết quả: `outputs/benchmark/` (CSV/JSON/log/runs), `outputs/figures/*.png`, `outputs/figures/partitions-100k/*.png`
  - Log regression: `outputs/logs/pytest_task4_final.log`
- **Lệnh đã chạy (thực tế):**
  - `python -m ecom_pipeline.benchmark --scales 2000 --repeats 1 --shuffle-partitions 16 --session-id smoke-2k-b --output-dir outputs\benchmark`
  - `python -m ecom_pipeline.benchmark --scales 100000 --repeats 3 --shuffle-partitions 16 --session-id main-100k --output-dir outputs\benchmark --continue-on-failure`
  - `python -m ecom_pipeline.benchmark --scales 500000 --repeats 2 --shuffle-partitions 16 --session-id main-500k --output-dir outputs\benchmark --continue-on-failure`
  - `python -m ecom_pipeline.benchmark --scales 1000000 --repeats 1 --shuffle-partitions 16 --session-id main-1m --output-dir outputs\benchmark --continue-on-failure`
  - `python -m ecom_pipeline.benchmark --scales 100000,100000,100000 --repeats 1 --shuffle-partitions 8,16,32 --session-id partitions-100k --output-dir outputs\benchmark --continue-on-failure`
  - `python -m ecom_pipeline.charts --summary <main summaries> --output-dir outputs\figures --save-merged outputs\benchmark\combined_summary.json`
- **Kết quả kiểm tra:**
  - 6/6 run chính PASS (3×100k + 2×500k + 1×1M), cộng 3/3 run sweep PASS.
  - Regression sau thay đổi: **30 passed in 387.38s** (thêm 7 test benchmark/chart helper).
  - Summary gộp: `outputs/benchmark/combined_summary.json`; biểu đồ tại `outputs/figures/`.
  - Dung lượng benchmark ~1,57 GB; ổ C còn 7,46 GB.
- **Lỗi/vấn đề đã sửa:**
  - Benchmark runner ban đầu append trùng row khi exception (append trong `except` và `finally`) → bỏ append trong `except`, chuyển sang `finally`.
  - Kết quả các session bị trộn trong một CSV gốc → ghi CSV/summary riêng theo session, chỉ publish bản "latest" ở thư mục gốc.
  - `environment.json` ghi Java 25 mặc định của PATH thay vì Java 17 Spark dùng → gọi `setup_environment()` trước khi thu thập và thêm `java_home`, `spark_local_dirs`.
  - Smoke đầu tiên lỗi temp shuffle tạm thời trên Windows; không sửa logic pipeline/test, chỉ chạy lại và ghi nhận.
- **Việc chưa được xác minh:** render Mermaid/minh chứng/báo cáo (Task 5); chạy lại toàn bộ từ đầu theo README (Task 6).
- **Next task:** Task 5.

### Phiên 5 — 2026-11-18 — Task 5

- **Task:** Task 5 — Sơ đồ, README, minh chứng, báo cáo.
- **Trạng thái:** DONE.
- **Việc đã hoàn thành:**
  - Đọc lại `Yêu cầu đồ án.docx`, checklist, benchmark, code cleaning/transforms/schemas/spark_session/io_utils.
  - Tạo `docs/report-checklist.md`: đối chiếu mục 5.1–5.8, cấu trúc 6.1, thang điểm 6.2, minh chứng 7 và quy định AI 8.
  - Tạo `docs/evidence/sample_output.json` từ run `smoke-2k-b`; sửa timestamp fact theo dữ liệu Parquet thực tế (`11:42:24`).
  - Tạo và rà soát `docs/report/assets/architecture.png`, `data_flow.png`, `erd.png`; sửa nhãn/chồng lấn ở sơ đồ kiến trúc và luồng dữ liệu.
  - Viết `docs/report.md` đủ 9 chương, tóm tắt 223 từ, bảng biểu, 7 hình, tài liệu tham khảo, phụ lục A–E, khai báo AI.
  - Tạo `docs/report-evidence.md`: ánh xạ khẳng định → artifact, số liệu benchmark, quality/verification, test, hình ảnh và gap.
  - Xuất `docs/report.html` và `docs/report.pdf` (44 trang A4, 7 hình) bằng Chrome headless; kiểm tra PDF bằng `pypdf`.
  - Cập nhật `README.md`, `docs/requirements-mapping.md`, `docs/report-checklist.md`.
- **File đã tạo/sửa:**
  - `docs/report.md`, `docs/report.html`, `docs/report.pdf` (mới)
  - `docs/report-evidence.md`, `docs/report-checklist.md` (mới)
  - `docs/report/assets/architecture.png`, `data_flow.png`, `erd.png` (mới)
  - `docs/evidence/sample_output.json` (mới, timestamp đã chỉnh theo Parquet thật)
  - `README.md`, `docs/requirements-mapping.md`, `PROJECT_PLAN.md`
- **Lệnh đã chạy (thực tế):**
  - `pip install markdown`, `pip install pypdf` (công cụ xuất/kiểm tra báo cáo, không thêm vào runtime pipeline).
  - Script tạm `%TEMP%\opencode\export_report.py`: Markdown → HTML → PDF bằng Chrome headless.
  - `pypdf` kiểm tra 44 trang, 7 ảnh, text tiếng Việt và các số liệu chính.
  - Kiểm tra link ảnh Markdown: 7/7 tồn tại; tóm tắt 223 từ.
- **Kết quả kiểm tra:**
  - `docs/report.pdf` tồn tại, khoảng 1,84 MB, 44 trang, 7 hình; có tóm tắt, chương 1–9, tài liệu tham khảo, phụ lục.
  - PDF chứa các số liệu kiểm tra: `1.429.009.496.922,81`, `45,274`, v.v.
  - Không tạo ảnh giả; hình benchmark lấy từ `outputs/figures/`.
- **Lỗi/vấn đề:**
  - Không có pandoc/Word/LibreOffice/DOCX converter; chưa tạo DOCX. PDF là bản nộp chính.
  - Đã gỡ các gói chỉ dùng để xuất/kiểm tra PDF (`markdown`, `pypdf`, `pymupdf`, `psutil` và dependency kéo theo) để `.venv` trở lại gần môi trường benchmark; PDF đã tạo xong.
  - Đã sửa lỗi CLI `--help` bị `UnicodeEncodeError` trên console Windows cp1252 bằng cách ép UTF-8 cho stdout/stderr trước khi parse argparse. Đã chạy lại toàn bộ test: `30 passed in 384.03s`.
  - Đã render một số trang PDF ra PNG để kiểm tra bố cục; font tiếng Việt, bảng và hình hiển thị đúng. Text extraction cũng đọc được tiếng Việt.
  - Thông tin cá nhân/lớp/giảng viên vẫn là placeholder, sinh viên phải điền trước khi nộp.
- **Việc chưa được xác minh:** chạy lại toàn bộ từ môi trường sạch, đóng gói nộp (Task 6).
- **Next task:** Task 6 — Audit, chạy lại, sửa lỗi, đóng gói.

### Phiên 6 — 2026-11-18 — Task 6

- **Task:** Task 6 — Audit cuối, chạy lại kiểm thử, rà soát báo cáo/PDF, đóng gói.
- **Trạng thái:** DONE (audit). Kết luận **CONDITIONAL PASS** tại thời điểm audit; các mục placeholder/PDF/ZIP đã được xử lý ở phiên 7.
- **Việc đã hoàn thành:**
  - Đọc lại `PROJECT_PLAN.md`, `README.md`, report, evidence, checklist, requirements-mapping, architecture, source modules, test và benchmark artifacts.
  - Chạy lại toàn bộ pytest: **30 passed in 368.73s**; exit code 0; log `outputs/logs/pytest_task6_final.log`.
  - Kiểm tra PDF: 44 trang, 7 hình, 1.846.680 byte; kiểm tra trực quan trang 1, 2, 6, 12, 16, 17, 26–29, 37, 43, 44. Trang 43 xác nhận placeholder tên công cụ AI.
  - Đối chiếu benchmark: 100k×3, 500k×2, 1M×1; 6/6 run chính + 3/3 sweep PASS; 15/15 verification; giữ nguyên outlier 500k và failure smoke 2k.
  - Xác nhận `environment.json` có thể ghi Java 25 do PATH; log/run_result dùng Java 17.0.12; report đã có ghi chú.
  - Tạo `docs/final-audit.md` và `docs/submission-checklist.md`.
  - Cập nhật `docs/report-evidence.md`, `docs/report-checklist.md`, `README.md`, `PROJECT_PLAN.md`; redact đường dẫn tuyệt đối trong lịch sử plan.
  - Rà soát link ảnh/tài liệu, placeholder, secrets; không sửa code nghiệp vụ, benchmark hay assertion.
- **File đã tạo/sửa:**
  - `docs/final-audit.md` (mới)
  - `docs/submission-checklist.md` (mới)
  - `outputs/logs/pytest_task6_final.log` (mới)
  - `docs/report-evidence.md`, `docs/report-checklist.md`, `README.md`, `PROJECT_PLAN.md`
  - `docs/report.md`, `docs/report.html`, `docs/report.pdf` (đã cập nhật trước đó trong phiên audit)
- **Lệnh đã chạy (thực tế):**
  - `& ".\.venv\Scripts\python.exe" -m pytest -q` (redirect log Task 6)
  - PyMuPDF: đếm trang, đọc text/render trang 43; kiểm tra 44 trang, 7 hình.
  - PowerShell đọc `combined_summary.json`, liệt kê run/session, kích thước thư mục benchmark (~1,65 GB), kiểm tra file tools.
- **Kết quả kiểm tra:**
  - 30/30 test PASS; không fail/skip.
  - PDF đủ 44 trang, 7 hình; tiếng Việt và bảng/hình đọc được.
  - Không phát hiện credential/API key; chỉ có đường dẫn tuyệt đối trong log/lịch sử plan.
  - `docs/report.pdf` khi đó còn placeholder cá nhân và tên công cụ AI; PDF không có số trang. Đã xuất lại sạch placeholder ở phiên 7.
- **Lỗi/vấn đề còn lại:**
  - Phải điền thông tin cá nhân/AI và xuất lại PDF.
  - Chưa chạy lại toàn bộ README trong venv sạch (audit chỉ chạy lại pytest).
  - Khi đó chưa tạo zip; `.gitignore` loại evidence nên phải đóng gói chọn lọc. Đã tạo ZIP cuối ở phiên 7.
  - `tools/hadoop/bin` bị gitignore; cần kèm hoặc hướng dẫn tải.
- **Việc chưa được xác minh:** chạy lại toàn bộ chuỗi smoke → 2k → pytest trong venv mới; kiểm tra gói zip sau khi tạo. ZIP đã được tạo và kiểm tra ở phiên 7.
- **Next task:** Thao tác nộp bài theo `docs/submission-checklist.md`; không còn task phát triển bắt buộc.

### Phiên 7 — 2026-11-18 — Finalization báo cáo và gói nộp

- **Task:** Điền thông tin sinh viên/AI, xuất lại PDF, tạo và kiểm tra gói nộp cuối.
- **Trạng thái:** DONE — **READY**.
- **Việc đã hoàn thành:**
  - Điền `Chiêu Bảo Khang`, `3123411139`, `DCT123C5`, `Vũ Ngọc Thanh Sang`, `25/11/2026` vào trang bìa, bảng phân công và Phụ lục E.
  - Điền Phụ lục D.1: `ChatGPT`; `OpenCode (DeepSeek V4.1 Flash Free)` phiên bản 1.19.4.
  - Xuất lại `docs/report.html` và `docs/report.pdf` bằng workflow Chrome headless hiện có.
  - Kiểm tra toàn bộ Markdown/PDF: 0 placeholder, kể cả biến thể bị ngắt dòng; 44 trang, 7 hình, 0 trang trắng bất thường.
  - Tạo `dist/bigdata-ecommerce-submission.zip` 85 file; giữ nguyên archive BLOCKED cũ.
  - Kiểm tra ZIP bằng `testzip`, `Expand-Archive`, CRC, thành phần bắt buộc, exclusions và so khớp hash PDF/Markdown sau giải nén.
  - Ghi kích thước/SHA256 ngoài archive tại `dist/bigdata-ecommerce-submission.zip.sha256` để tránh checksum tự tham chiếu.
  - Cập nhật `docs/submission-checklist.md`, `docs/final-audit.md`, `docs/report-checklist.md`, `docs/requirements-mapping.md`, `docs/report-evidence.md`, `README.md`, `PROJECT_PLAN.md`.
- **File đã tạo/sửa:**
  - `docs/report.md`, `docs/report.html`, `docs/report.pdf`
  - `dist/bigdata-ecommerce-submission.zip`, `dist/bigdata-ecommerce-submission-contents.txt`, `dist/bigdata-ecommerce-submission.zip.sha256`
  - Các tài liệu audit/checklist/evidence và `README.md`, `PROJECT_PLAN.md`
- **Kiểm tra:**
  - Markdown placeholders: 0/0/0/0/0/0 cho 6 mẫu gốc; PDF normalized: 0; biến thể `[Điền...]`, `[Họ...tên]`, `[MSSV]`: 0.
  - Thông tin PDF: tên 3 lần (trang 1, 44), MSSV 3 lần, lớp/giảng viên/ngày 1 lần, AI declaration 1 lần ở trang 43.
  - PDF: 44 trang, 7 ảnh nhúng, 1.846.789 byte, SHA256 `C72B2EBF631A6C1AC8E8BCBA76C3D2C4281D791AFB46E57F244C46FAC0984889`.
  - ZIP: 85 file; integrity/exclusions/required members PASS; kích thước và SHA256 ghi tại `dist/bigdata-ecommerce-submission.zip.sha256`.
- **Còn lại:** Sinh viên tự xác nhận hiểu bài; chạy lại toàn bộ chuỗi trong venv sạch nếu giảng viên yêu cầu.
- **Next task:** Nộp `dist/bigdata-ecommerce-submission.zip`; không còn task phát triển bắt buộc.

### Phiên 8 — 2026-11-18 — Correction AI declaration

- **Task:** Sửa khai báo AI sang đúng công cụ thực tế; xuất lại PDF và đóng gói lại.
- **Trạng thái:** DONE — **READY**.
- **Việc đã hoàn thành:**
  - Xác định lại công cụ thực tế: `ChatGPT`; `OpenCode (DeepSeek V4.1 Flash Free)` phiên bản 1.19.4.
  - Sửa `docs/report.md` và toàn bộ tài liệu liên quan; không sửa source/test/benchmark.
  - Xuất lại `docs/report.pdf`: 44 trang, 7 hình, 0 placeholder, không còn tên công cụ sai.
  - Kiểm tra trực quan trang bìa, Phụ lục D trang 43 và Phụ lục E trang 44; không có trang trắng bất thường.
  - Tạo lại `dist/bigdata-ecommerce-submission.zip` 85 file; cập nhật manifest và checksum ngoài archive.
  - Cập nhật `docs/submission-checklist.md`, `docs/final-audit.md`, `docs/report-checklist.md`, `docs/requirements-mapping.md`, `docs/report-evidence.md`, `PROJECT_PLAN.md`.
- **Kết quả:**
  - PDF: 1.846.789 byte, SHA256 `C72B2EBF631A6C1AC8E8BCBA76C3D2C4281D791AFB46E57F244C46FAC0984889`.
  - AI declaration: 1 lần trong Markdown/PDF; không còn tên công cụ sai.
  - ZIP: 85 file; integrity/exclusions/required members PASS; size/SHA256 trong `dist/bigdata-ecommerce-submission.zip.sha256`.
- **Còn lại:** Sinh viên tự xác nhận hiểu bài; clean-venv là tùy chọn nếu giảng viên yêu cầu.
- **Next task:** Nộp gói cuối.

## 10. Decision log

| Ngày | Quyết định | Lý do | Ảnh hưởng |
|---|---|---|---|
| 2026-11-17 | Phạm vi batch Storage → Processing, không streaming | Đúng đề tài, phù hợp 2 ngày | Không dùng Kafka/Spark Streaming |
| 2026-11-17 | 4 bảng customers, products, orders, order_items | Đủ JOIN nhiều bảng, schema rõ, không quá lớn | 3 bảng CSV + 1 bảng JSON |
| 2026-11-17 | Orders dùng JSON Lines, còn lại CSV | Thể hiện Variety, vẫn đơn giản | Có xử lý corrupt JSON |
| 2026-11-17 | Spark `local[*]` trên Windows | Ưu tiên môi trường đơn giản, không cluster | Không tuyên bố xử lý phân tán |
| 2026-11-17 | Output Parquet + Snappy, fact partition theo `order_month` | Giảm file nhỏ, đọc lại nhanh, dễ giải thích | Khoảng 36 partition cho 3 năm dữ liệu |
| 2026-11-17 | Doanh thu chỉ tính PAID/SHIPPED/DELIVERED | Quy tắc nghiệp vụ rõ, tránh tính đơn hủy/trả | Fact vẫn giữ mọi trạng thái, có cờ `is_revenue_sale` |
| 2026-11-17 | Fact không chứa tên/email khách hàng | Giảm PII không cần thiết | Chỉ dùng city/country/segment |
| 2026-11-17 | Dedup giữ bản `ingested_at` mới nhất | Quy tắc xác định, dễ test | Cần parse `ingested_at` |
| 2026-11-17 | Python 3.13 venv + Java 17 cho Spark | Tránh rủi ro Python 3.14/Java 25 | Đã xác minh: Python 3.13.14, Java 17.0.12, Spark 4.3.0 |
| 2026-11-17 | Dùng short path 8.3 cho `PYSPARK_PYTHON`/`SPARK_HOME` | Đường dẫn project có dấu cách làm Spark script `.cmd` lỗi | `spark_session` tự xử lý trên Windows |
| 2026-11-17 | Dùng winutils/hadoop.dll 3.3.6 | Spark local cần Hadoop native library trên Windows | Đặt trong `tools/hadoop/bin`, ghi SHA256 vào README |
| 2026-11-17 | Dải ngày mặc định 2023-01-01 → 2025-12-31 | Tái lập chính xác, tránh phụ thuộc ngày chạy | Manifest/report luôn có cùng dải ngày |
| 2026-11-17 | Ngưỡng loại mặc định 20% | Dữ liệu lỗi cấu hình ~7–8% vẫn PASS; phát hiện bất thường lớn | Pipeline exit 1 nếu vượt ngưỡng |
| 2026-11-17 | Task 2 chỉ chạy 2k + 100k | Tránh tốn đĩa/thời gian trước khi có test | 500k/1M để Task 4 |
| 2026-11-17 | Không dùng Docker/Jupyter bắt buộc | Giảm phụ thuộc, tập trung pipeline | Jupyter chỉ tùy chọn |
| 2026-11-17 | Benchmark 100k/500k/1M đơn, có fallback | Theo gợi ý giảng viên, phù hợp 32 GB RAM | Phải đo thật, có thể hạ quy mô nếu cần |
| 2026-11-17 | Sao chép docx vào project với tên gốc tiếng Việt | Đúng tài liệu tham chiếu, thuận tiện handoff | Không sửa nội dung docx |
| 2026-11-17 | Test integration chạy pipeline trong subprocess | `run_pipeline` luôn `spark.stop()`; dùng chung session sẽ làm hỏng các test sau | Dataset/report ghi vào `tmp_path`; log test riêng |
| 2026-11-17 | Spark test dùng `local[2]`, worker reuse + timeout 120s | Windows khởi động Python worker chậm, gây "failed to connect back" khi chạy 8 partition | Suite ổn định hơn; runtime giảm đáng kể |
| 2026-11-17 | Test dùng schema/factory trong `tests/support.py` | Tránh lặp schema, dễ thêm case biên | Test dễ đọc; schema test độc lập với schema raw |
| 2026-11-17 | Benchmark ghi CSV/summary riêng theo session, có bản latest ở gốc | Tránh trộn kết quả giữa nhiều lần chạy | Truy vết rõ; `combined_summary.json` cho báo cáo |
| 2026-11-17 | Dùng `--continue-on-failure` cho batch nhiều repeat | Một lỗi I/O tạm thời không làm mất các repeat còn lại | Lỗi vẫn được ghi, không retry tự động |
| 2026-11-17 | Giữ nguyên outlier generation 500k trong báo cáo | Không che giấu bất thường I/O OneDrive/antivirus | Median bị ảnh hưởng; pipeline median vẫn tách riêng |
| 2026-11-17 | Chọn 16 shuffle partitions cho cấu hình hiện tại | 16 nhanh nhất ở sweep 100k; 8 thiếu song song, 32 thêm overhead | Cấu hình mặc định giữ 16 |
| 2026-11-17 | Không thêm `psutil` chỉ để đo CPU/RSS | Tránh phụ thuộc mới ngoài yêu cầu; ghi hạn chế trung thực | Chỉ có CPU count, RAM, đĩa, thời gian |
| 2026-11-18 | Xuất PDF từ Markdown qua HTML + Chrome headless | Không có pandoc/Word/LibreOffice; Chrome có sẵn, giữ được bảng/ảnh/font | `docs/report.pdf` 44 trang, 7 hình; HTML là bản trung gian |
| 2026-11-18 | Không tạo DOCX khi thiếu converter tin cậy | Tránh file DOCX lỗi định dạng/không kiểm chứng được | PDF là bản nộp chính; nêu rõ trong checklist/evidence |
| 2026-11-18 | Dùng placeholder cho thông tin cá nhân | Không bịa họ tên/MSSV/lớp/giảng viên | Sinh viên phải điền trước khi nộp |
| 2026-11-18 | Kết luận audit kỹ thuật ban đầu là CONDITIONAL PASS | Không có FAIL kỹ thuật; khi đó còn thao tác cá nhân/AI và đóng gói | Finalization sau đó đã hoàn tất các mục này và chuyển trạng thái READY |
| 2026-11-18 | Không chạy lại benchmark trong audit | Không cần thiết cho audit, tốn thời gian/đĩa; giữ artifact gốc | Số liệu benchmark lịch sử vẫn là nguồn chính |
| 2026-11-18 | Giữ nguyên failure/outlier và log gốc | Trung thực học thuật; không che giấu bất thường | Report/evidence giải thích rõ smoke 2k, outlier 500k, Java metadata |
| 2026-11-18 | Đóng gói bằng zip chọn lọc, không dựa vào Git | `.gitignore` loại evidence và data; tránh nộp 1,65 GB runs | `docs/submission-checklist.md` quy định file nên/chỉ nên nộp |
| 2026-11-18 | Không tạo DOCX trong audit | PDF là bản nộp chính; không có converter tin cậy | Chỉ tạo DOCX nếu giảng viên yêu cầu |
| 2026-11-18 | Không thêm số trang PDF trong audit | Giữ nguyên bản đã kiểm tra; tránh thay đổi layout ngoài phạm vi | Nêu cảnh báo; sinh viên có thể bổ sung nếu cần |
| 2026-11-18 | Finalization dùng thông tin sinh viên đã xác nhận | Không tự bịa dữ liệu cá nhân; đáp ứng yêu cầu nộp | Trang bìa, bảng phân công, Phụ lục E và AI declaration đã điền |
| 2026-11-18 | Xuất lại PDF bằng workflow Markdown → HTML → Chrome headless | Giữ đúng pipeline đã kiểm chứng, không sửa nội dung/số liệu | PDF 44 trang, 7 hình, 0 placeholder |
| 2026-11-18 | ZIP cuối 85 file, giữ archive BLOCKED cũ | Không phá artifact cũ; gói mới là bản nộp chính | `dist/bigdata-ecommerce-submission.zip`; CRC/required/exclusions PASS |
| 2026-11-18 | Ghi SHA256/kích thước ZIP ra file ngoài archive | Tránh checksum tự tham chiếu khi file manifest/checklist nằm trong ZIP | `dist/bigdata-ecommerce-submission.zip.sha256` và manifest ngoài archive |
| 2026-11-18 | Kết luận cuối READY | Các mục bắt buộc 1–6 PASS; PDF sạch placeholder và ZIP đã kiểm chứng | Sinh viên chỉ còn tự xác nhận hiểu bài; clean-venv là tùy chọn |
| 2026-11-18 | Sửa khai báo AI sang `ChatGPT`; `OpenCode (DeepSeek V4.1 Flash Free)` 1.19.4 | Khai báo cũ không đúng công cụ đã dùng; phải khai báo đúng thực tế | PDF/tài liệu không còn tên công cụ sai; ZIP được tạo lại |
| 2026-11-18 | Giữ checksum ZIP ngoài archive | Nếu nhúng checksum vào tài liệu trong ZIP, checksum sẽ tự thay đổi | `dist/bigdata-ecommerce-submission.zip.sha256` và manifest ngoài archive |

## 11. Next task

- **Task tiếp theo:** Nộp `dist/bigdata-ecommerce-submission.zip` theo quy định của giảng viên. Không còn task phát triển bắt buộc.
- **Đã hoàn tất trước khi nộp:**
  - Điền thông tin cá nhân/lớp/giảng viên/ngày nộp và tên công cụ AI trong `docs/report.md`.
  - Xuất lại `docs/report.pdf`; kiểm tra 44 trang, 7 hình, 0 placeholder.
  - Tạo ZIP chọn lọc 85 file; kiểm tra CRC, thành phần bắt buộc và exclusions.
  - Ghi kích thước/SHA256 ngoài archive tại `dist/bigdata-ecommerce-submission.zip.sha256`.
- **Việc còn lại trước khi bảo vệ:**
  1. Sinh viên tự đọc, chạy lại và xác nhận có thể giải thích code/report.
  2. Nếu giảng viên yêu cầu tái lập nghiêm ngặt: chạy lại smoke → 2k → pytest trong venv sạch và lưu log mới.
  3. Đọc lại `docs/final-audit.md` để nắm các cảnh báo phải trình bày khi bảo vệ.

## 12. Mẫu handoff cuối phiên

```text
SESSION HANDOFF
- Task đang làm:
- Trạng thái: DONE / IN PROGRESS / BLOCKED
- Đã hoàn thành:
- File đã thay đổi:
- Lệnh đã chạy:
- Test đã chạy và kết quả:
- Vấn đề còn tồn tại:
- Có thay đổi thiết kế không:
- Task tiếp theo:
- Câu lệnh đề xuất cho phiên sau:
```

## 13. Lưu ý cuối

File này là kế hoạch và bộ nhớ, **không phải bằng chứng** rằng chức năng đã chạy. Chỉ cập nhật `DONE` khi code/file tồn tại và kiểm tra cần thiết đã chạy thật. Sinh viên phải đọc hiểu, kiểm tra và có khả năng giải thích toàn bộ sản phẩm trước khi nộp; tuân thủ quy định AI của giảng viên.

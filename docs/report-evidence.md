# Đối chiếu minh chứng cho báo cáo đồ án

Tài liệu này ánh xạ các khẳng định trong `docs/report.md` tới artifact thực tế của project. Mục tiêu là để người đọc có thể kiểm tra lại số liệu, log và kết quả mà không phải tin vào lời mô tả trong báo cáo.

## 1. Nguyên tắc và nguồn ưu tiên

1. Số liệu benchmark chính lấy từ `outputs/benchmark/combined_summary.json` và summary theo từng session.
2. Kết quả từng run lấy từ `outputs/benchmark/runs/<session>/<run_id>/run_result.json`.
3. Log chạy thật lấy từ `outputs/logs/` và `outputs/benchmark/runs/<session>/<run_id>/logs/`.
4. Kết quả kiểm thử lấy từ log pytest, không lấy từ mô tả README.
5. Hình ảnh trong báo cáo lấy từ `docs/report/assets/` (sơ đồ) và `outputs/figures/` (biểu đồ benchmark).
6. Không sử dụng ảnh chụp giả, số liệu tự điền hoặc log tự tạo.
7. `outputs/benchmark/benchmark_results.csv` ở thư mục gốc là session gần nhất (hiện là `partitions-100k`), **không** phải bảng tổng hợp 100k/500k/1M. Dùng `combined_summary.json` và CSV trong từng session.
8. `docs/report.pdf` được xuất từ `docs/report.md` qua `docs/report.html`; đã kiểm tra 44 trang, 7 hình và các số liệu chính. `docs/report.html` chỉ là bản trung gian.
9. `outputs/benchmark/environment.json` và summary gốc có thể ghi Java 25 vì lấy `java` mặc định trên `PATH`; log và `run_result.json` của từng run xác nhận Spark dùng Java 17.0.12. Báo cáo mục 6.2 đã nêu rõ điểm này.
10. Kết quả audit cuối nằm trong `docs/final-audit.md`; hướng dẫn nộp nằm trong `docs/submission-checklist.md`. Audit chạy lại pytest ngày 2026-11-18: `30 passed in 368.73s`, log `outputs/logs/pytest_task6_final.log`.

## 2. Đối chiếu theo mục báo cáo

| Mục trong báo cáo | Khẳng định chính | Artifact / nguồn kiểm chứng |
|---|---|---|
| 1.1–1.4 | Phạm vi Storage → Processing; batch; local; không streaming/cluster | `README.md` mục phạm vi; `docs/architecture.md`; `ecom_pipeline/pipeline.py` |
| 2.2–2.5 | Spark/PySpark, DataFrame, lazy evaluation, shuffle, Parquet | `ecom_pipeline/spark_session.py`; `ecom_pipeline/io_utils.py`; tài liệu tham khảo [1]–[4] |
| 2.6 | Mô hình raw/processed/analytics/quarantine/quality | `ecom_pipeline/config.py`; cấu trúc `data/` |
| 3.1–3.2 | Bốn bảng, CSV/JSON, seed 42, dải ngày, tỷ lệ lỗi | `ecom_pipeline/generator.py`; `ecom_pipeline/config.py`; `_manifest.json` của từng run |
| 3.3 | Schema raw và kiểu sau làm sạch | `ecom_pipeline/schemas.py`; `ecom_pipeline/cleaning.py`; `ecom_pipeline/transforms.py` |
| 3.4 | Quy mô raw 100k/500k/1M | `run_result.json` → `quality_report.raw_counts`; `input_manifest.files` |
| 3.5 | Data contract fact/daily/monthly/quarantine | `ecom_pipeline/transforms.py`; `ecom_pipeline/quality.py`; `docs/evidence/sample_output.json` |
| 3.6 | Yêu cầu chức năng/phi chức năng | `ecom_pipeline/pipeline.py`; `verification.py`; `README.md` |
| 4.1–4.2 | Kiến trúc và luồng dữ liệu | `docs/report/assets/architecture.png`; `docs/report/assets/data_flow.png`; `docs/architecture.md` |
| 4.3 | Lựa chọn công nghệ | `requirements.txt`; `ecom_pipeline/`; `docs/architecture.md` |
| 4.4 | Schema tường minh, `_corrupt_record`, dedup | `ecom_pipeline/schemas.py`; `ecom_pipeline/cleaning.py` |
| 4.5 | Lý do loại, quarantine, quality gate 20% | `ecom_pipeline/cleaning.py`; `ecom_pipeline/quality.py`; `ecom_pipeline/config.py` |
| 4.6 | JOIN, công thức gross/discount/net, trạng thái doanh thu | `ecom_pipeline/transforms.py`; `ecom_pipeline/schemas.py` |
| 4.7 | Parquet, partition `order_month`, đọc lại 15 check | `ecom_pipeline/io_utils.py`; `ecom_pipeline/verification.py` |
| 4.8 | Cấu hình Spark | `ecom_pipeline/spark_session.py`; `ecom_pipeline/config.py` |
| 5.1 | Môi trường Python/Spark/Java/CPU/RAM | `outputs/benchmark/environment.json`; `outputs/benchmark/runs/main-1m/benchmark_summary.json` |
| 5.2 | Cấu trúc module | `ecom_pipeline/`; `tests/` |
| 5.3 | Generator và lỗi chèn | `ecom_pipeline/generator.py`; `_manifest.json` |
| 5.4 | Pipeline và persist | `ecom_pipeline/pipeline.py` |
| 5.5 | Xử lý lỗi, quality gate, exit code | `ecom_pipeline/pipeline.py`; `run_result.json` |
| 5.6 | 30 test | `tests/`; `outputs/logs/pytest_task4_final.log`; `outputs/logs/pytest_full.log` |
| 5.7–5.8 | Lệnh chạy và tái lập | `README.md`; `docs/report.md` Phụ lục A |
| 6.1–6.2 | Kịch bản và môi trường đo | `outputs/benchmark/benchmark_config.json`; `environment.json`; summary từng session |
| 6.3 | Kết quả 100k/500k/1M | `combined_summary.json`; bảng 3 dưới đây |
| 6.4 | Phân rã pha | `combined_summary.json` → `phase_medians_sec` |
| 6.5 | Sweep 8/16/32 | `outputs/benchmark/runs/partitions-100k/benchmark_summary.json` |
| 6.6 | Scaling và throughput | `combined_summary.json`; `docs/benchmark.md` mục 7 |
| 6.7 | Quality gate, 15/15, doanh thu | `run_result.json` → `quality_report`; `verification_report.json` |
| 6.8 | Smoke failure, outlier 500k, cold start 100k | `outputs/benchmark/all_failures.json`; `runs/smoke-2k/`; `run_result.json` của 100k/500k |
| 7.1–7.3 | Demo smoke/100k | `outputs/logs/smoke_test.log`; `outputs/logs/pipeline_100k-orders.log` |
| 7.4 | Ví dụ fact/daily/monthly | `docs/evidence/sample_output.json`; đọc lại Parquet của `smoke-2k-b` |
| 7.5 | Danh sách 15 check | `outputs/logs/pipeline_100k-orders.log`; `verification.py` |
| 7.6 | Biểu đồ benchmark | `outputs/figures/`; sinh bởi `ecom_pipeline/charts.py` |
| 8.1–8.5 | Điểm mạnh, hạn chế, bài học, hướng cải tiến | `docs/benchmark.md`; `README.md`; log thật |
| 9.1–9.4 | Kết luận và mức đạt mục tiêu | Tổng hợp từ các mục trên |
| Phụ lục D | Khai báo AI | `docs/report.md` Phụ lục D |

## 3. Số liệu benchmark chính

Nguồn: `outputs/benchmark/combined_summary.json`; đối chiếu với `outputs/benchmark/runs/<session>/benchmark_summary.json`.

| Chỉ số | 100k | 500k | 1M |
|---|---:|---:|---:|
| Số run | 3 | 2 | 1 |
| Generation median (s) | 7,763 | 420,187* | 79,491 |
| Pipeline median (s) | 45,274 | 102,047 | 169,339 |
| Pipeline min–max (s) | 41,322–66,936 | 88,419–115,676 | 169,339 |
| Tổng median (s) | 53,103 | 522,235* | 248,830 |
| Throughput median (đơn/s) | 2.208,8 | 4.988,6 | 5.905,3 |
| Fact rows | 231.443 | 1.158.776 | 2.311.446 |
| Raw (MB) | 45,686 | 228,629 | 456,705 |
| Output (MB) | 14,834 | 73,584 | 145,610 |
| Reject ratio | 0,0730 | 0,0733 | 0,0744 |

\* 500k generation: run 1 = 801,967 s; run 2 = 38,407 s. Median hai giá trị = 420,187 s. Outlier được giữ nguyên, không loại bỏ.

Kiểm tra nhanh:

```powershell
$s = Get-Content -LiteralPath "outputs\benchmark\combined_summary.json" -Raw -Encoding UTF8 | ConvertFrom-Json
$s.scales | Select-Object scale_orders, runs, generation_sec_median, pipeline_sec_median, pipeline_sec_min, pipeline_sec_max, throughput_orders_per_sec_median, fact_rows, input_raw_mb, output_total_mb, reject_ratio_median
```

## 4. Chất lượng, loại bỏ và đối soát

Nguồn: `run_result.json` của từng run; `quality_report` và `verification_report`.

| Chỉ số | 100k | 500k | 1M |
|---|---:|---:|---:|
| Raw rows | 367.178 | 1.837.810 | 3.668.104 |
| Cleaning rejects | 9.046 | 44.981 | 89.519 |
| Reference rejects | 17.901 | 89.806 | 183.561 |
| Tổng rejects | 26.947 | 134.787 | 273.080 |
| Reject ratio | 7,3389% | 7,3341% | 7,4447% |
| Fact rows | 231.443 | 1.158.776 | 2.311.446 |
| Revenue rows | 173.548 | 869.438 | 1.733.341 |
| Revenue sum (VND) | 1.429.009.496.922,81 | 7.954.906.571.567,48 | 15.435.920.086.548,27 |
| Verification | 15/15 PASS | 15/15 PASS | 15/15 PASS |
| Quality gate | PASS | PASS | PASS |

Ví dụ kiểm tra 100k:

```powershell
$r = Get-Content -LiteralPath "outputs\benchmark\runs\main-100k\0100000-p16-r1\run_result.json" -Raw -Encoding UTF8 | ConvertFrom-Json
$r.quality_report.quality_gate
$r.quality_report.fact
$r.verification_report
```

## 5. Kiểm thử

| Nội dung | Kết quả | Nguồn |
|---|---|---|
| Task 3 full suite | 23 passed in 384.92s | `outputs/logs/pytest_full.log` |
| Task 4 final regression | 30 passed in 387.38s | `outputs/logs/pytest_task4_final.log` |
| Task 6 audit rerun | 30 passed in 368.73s | `outputs/logs/pytest_task6_final.log` |
| Phân bố test | 5 generator + 12 cleaning + 4 transforms + 2 integration + 7 benchmark | `tests/` |
| Smoke test | PASS; `rows=3`, `amount_sum=60.75` | `outputs/logs/smoke_test.log` |

Kiểm tra:

```powershell
& ".\.venv\Scripts\python.exe" -m pytest -q
```

## 6. Hình ảnh và biểu đồ

| Hình | Tệp | Nguồn / cách tạo |
|---|---|---|
| Hình 3.1 | `docs/report/assets/erd.png` | Sơ đồ ERD 4 bảng, tạo từ thiết kế schema |
| Hình 4.1 | `docs/report/assets/architecture.png` | Sơ đồ kiến trúc pipeline |
| Hình 4.2 | `docs/report/assets/data_flow.png` | Sơ đồ luồng dữ liệu chi tiết |
| Hình 6.1 | `outputs/figures/runtime_vs_size.png` | `ecom_pipeline.charts` từ summary |
| Hình 6.2 | `outputs/figures/throughput_vs_size.png` | `ecom_pipeline.charts` từ summary |
| Hình 6.3 | `outputs/figures/phase_breakdown.png` | `ecom_pipeline.charts` từ summary |
| Hình 6.4 | `outputs/figures/partitions-100k/runtime_vs_size.png` | Chart session `partitions-100k` |

Không có ảnh chụp dashboard/API vì các phần đó ngoài phạm vi. Nếu cần ảnh chụp màn hình, chạy lại lệnh trong Phụ lục A của báo cáo và chụp terminal; không tạo ảnh giả.

## 7. Sai khác và điểm cần lưu ý

1. **Root benchmark summary:** `outputs/benchmark/benchmark_results.csv` và `benchmark_summary.json` ở thư mục gốc là session `partitions-100k`, không phải main 100k/500k/1M. Dùng `combined_summary.json`.
2. **Generation 500k outlier:** 801,967 s và 38,407 s; báo cáo dùng median 420,187 s và nêu rõ outlier.
3. **Smoke 2k lỗi tạm thời:** `smoke-2k` thất bại ở verification do `FileNotFoundException` trên `temp_shuffle_*`; `smoke-2k-b` PASS. Cả hai được giữ.
4. **1M một repeat:** không tuyên bố độ tin cậy thống kê cao.
5. **Không đo CPU/RSS:** chỉ có CPU count, RAM tổng, dung lượng đĩa và timings.
6. **Dữ liệu mô phỏng:** không phải giao dịch thật, không có PII thật.
7. **Local mode:** không đại diện cho cluster hoặc scaling ngang.
8. **PDF/DOCX:** đã xuất lại `docs/report.pdf` (44 trang, 7 hình, 1.846.789 byte, 0 placeholder) từ `docs/report.md` qua HTML bằng Chrome headless; đã kiểm tra bằng PyMuPDF và trực quan trang bìa, trang 27, Phụ lục D trang 43, Phụ lục E trang 44. Chưa tạo DOCX vì môi trường không có pandoc/Word/LibreOffice tin cậy. PDF là bản nộp chính.
9. **Thông tin cá nhân:** đã điền `Chiêu Bảo Khang`, `3123411139`, `DCT123C5`, `Vũ Ngọc Thanh Sang`, `25/11/2026`; không còn placeholder.
10. **Task 6:** audit cuối đã hoàn tất; ZIP cuối 85 file đã tạo và kiểm chứng; chưa chạy lại toàn bộ từ venv sạch. Xem `docs/final-audit.md` và `docs/submission-checklist.md`.
11. **PDF:** 44 trang, 7 hình, nhưng không có số trang và mục lục không có số trang; nên bổ sung nếu giảng viên yêu cầu.
12. **Đường dẫn tuyệt đối:** `outputs/benchmark/benchmark.log` và một số dòng lịch sử trong `PROJECT_PLAN.md` có tên người dùng; không phải credential nhưng nên redact nếu chia sẻ công khai.
13. **Đóng gói:** `.gitignore` loại `outputs/logs/`, `outputs/benchmark/`, `outputs/figures/` và `data/`; gói nộp đã được tạo bằng zip chọn lọc theo `docs/submission-checklist.md`.

## 8. Lệnh kiểm tra nhanh toàn bộ minh chứng

```powershell
# 1) Kiểm tra file tồn tại
Test-Path "docs\report.md"
Test-Path "docs\evidence\sample_output.json"
Test-Path "docs\report\assets\architecture.png"
Test-Path "outputs\benchmark\combined_summary.json"
Test-Path "outputs\logs\pytest_task4_final.log"
Test-Path "outputs\logs\pytest_task6_final.log"
Test-Path "docs\final-audit.md"

# 2) Xem quality/verification 100k
$r = Get-Content -LiteralPath "outputs\benchmark\runs\main-100k\0100000-p16-r1\run_result.json" -Raw -Encoding UTF8 | ConvertFrom-Json
$r.quality_report.quality_gate
$r.quality_report.fact
$r.verification_report.checks | Format-Table

# 3) Xem summary 3 mức
$s = Get-Content -LiteralPath "outputs\benchmark\combined_summary.json" -Raw -Encoding UTF8 | ConvertFrom-Json
$s.scales | Format-Table scale_orders, runs, pipeline_sec_median, throughput_orders_per_sec_median, fact_rows, reject_ratio_median
```

## 9. Kết luận đối chiếu

Báo cáo có đủ minh chứng cho các khẳng định định lượng chính: quy mô dữ liệu, thời gian xử lý, throughput, kích thước output, tỷ lệ loại, doanh thu, 15 check đối soát và 30 test. PDF đã được xuất lại với thông tin sinh viên/AI đầy đủ, 44 trang, 7 hình, 0 placeholder. ZIP cuối 85 file đã được tạo và kiểm chứng; kết luận **READY**, không có FAIL kỹ thuật. Sinh viên vẫn phải tự xác nhận hiểu bài; chạy lại từ venv sạch là kiểm chứng bổ sung nếu giảng viên yêu cầu. Các giới hạn được nêu rõ, không được thay thế bằng số liệu hoặc ảnh giả.

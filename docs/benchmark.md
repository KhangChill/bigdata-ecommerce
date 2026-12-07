# Benchmark hiệu năng pipeline PySpark

Tài liệu này ghi lại **thực nghiệm đo thời gian thật** cho pipeline hiện có (không thay đổi logic nghiệp vụ, quy tắc doanh thu hay quality gate). Toàn bộ số liệu lấy từ các lần chạy ngày **2026-11-17** và được lưu trong `outputs/benchmark/`.

## 1. Mục tiêu và phạm vi

- Đo thời gian sinh dữ liệu và thời gian chạy pipeline theo quy mô đơn hàng.
- Tách rõ **thời gian sinh dữ liệu** khỏi **thời gian xử lý**; ghi rõ thời gian pipeline có bao gồm khởi động Spark.
- Lưu kết quả dạng máy đọc được (CSV/JSON), log, và biểu đồ PNG.
- Kiểm tra tài nguyên/đĩa trước mỗi lần chạy, không ghi đè output thường của project.
- **Không** tuyên bố khả năng mở rộng cluster: Spark chạy `local[*]` trên một máy.

## 2. Môi trường đo

| Hạng mục | Giá trị |
|---|---|
| OS | Windows 11 (`Windows-11-10.0.26300-SP0`), PowerShell 5.1 |
| CPU | 8 logical processors |
| RAM | 31,718 GB |
| Python | 3.13.14 (`.venv`) |
| PySpark | 4.3.0 |
| Java cho Spark | OpenJDK 17.0.12 (`JAVA_HOME`), không dùng Java 25 mặc định của PATH |
| Spark master | `local[*]` |
| `spark.driver.memory` | `4g` |
| `spark.sql.shuffle.partitions` | 16 (mặc định); sweep 8/16/32 |
| `spark.local.dir` | `%TEMP%\spark-ecom` (ngoài OneDrive) |
| Seed generator | 42 |
| Tỷ lệ lỗi | mặc định: null 1%, duplicate 1%, orphan 0,5%, invalid 0,5%, timestamp 0,5%, corrupt JSON 0,2% |
| Đĩa trống | khoảng 8,3–9,1 GB trước các mức chính; 7,46 GB sau khi kết thúc |

Máy từng có khoảng 11,7 GB trống theo mô tả ban đầu, nhưng tại thời điểm đo thực tế chỉ còn **9,07 GB** trước 100k, **8,88 GB** trước 500k và **8,27 GB** trước 1M. Mỗi run vẫn kiểm tra ngưỡng tối thiểu 2 GB trước khi bắt đầu.

Môi trường chi tiết: `outputs/benchmark/environment.json` và `environment` trong từng `benchmark_summary.json`.

## 3. Cách đo

Mỗi lần chạy (`run`) thực hiện tuần tự:

1. Sinh dữ liệu raw vào thư mục riêng `runs/<session>/<run_id>/raw`.
2. Chạy `ecom_pipeline.pipeline.run_pipeline` với `data_dir` riêng `runs/<session>/<run_id>/data`.
3. Ghi `run_result.json`, log pipeline riêng, cập nhật CSV/JSON summary sau mỗi run.

Định nghĩa thời gian:

| Trường | Ý nghĩa |
|---|---|
| `generation_sec` | Chỉ thời gian generator ghi 4 bảng raw + manifest |
| `pipeline_wall_sec` | Wall time quanh `run_pipeline`, **bao gồm** tạo `SparkSession`, đọc, clean, join, aggregate, ghi Parquet, verification, quarantine và report |
| `total_elapsed_sec` | `generation_sec + pipeline_wall_sec` |
| `phase_*_sec` | Các mốc trong `quality_report.timings_sec`: `spark_start`, `read`, `clean`, `join`, `aggregate`, `write`, `verify`, `total_before_reports`, `total` |
| `throughput_orders_per_sec` | `scale_orders / pipeline_wall_sec` (**không** gồm thời gian sinh dữ liệu) |

Kiểm soát tài nguyên:

- Kiểm tra `free_disk_gb` trước mỗi run; mặc định bỏ qua run nếu còn dưới 2 GB.
- Mỗi run có thư mục riêng, không ghi đè `data/` hoặc `outputs/logs/` thường.
- Dùng `--continue-on-failure` cho các batch nhiều repeat; lỗi được ghi nhận, không tự retry.
- Raw benchmark được giữ mặc định; có `--cleanup-raw` nếu cần giải phóng đĩa.

## 4. Kết quả theo quy mô (16 shuffle partitions)

Nguồn: `runs/main-100k/summary`, `runs/main-500k/summary`, `runs/main-1m/summary`; tổng hợp tại `outputs/benchmark/combined_summary.json`.

| Đơn hàng | Runs | Generation median (s) | Pipeline median (s) | Pipeline min–max (s) | Tổng median (s) | Throughput median (đơn/s) | Fact rows | Raw (MB) | Output (MB) |
|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| 100.000 | 3 | 7,763 | **45,274** | 41,322–66,936 | 53,103 | **2.208,8** | 231.443 | 45,686 | 14,834 |
| 500.000 | 2 | 420,187* | **102,047** | 88,419–115,676 | 522,235* | **4.988,6** | 1.158.776 | 228,629 | 73,584 |
| 1.000.000 | 1 | 79,491 | **169,339** | 169,339 | 248,830 | **5.905,3** | 2.311.446 | 456,705 | 145,610 |

\* Generation của 500k bị một outlier rất lớn: run 1 = 801,967 s, run 2 = 38,407 s. Median 2 giá trị = trung bình = 420,187 s. Xem mục 7.

Output chi tiết (median/đại diện):

| Đơn hàng | Fact (MB) | Analytics (MB) | Quarantine (MB) | Tổng output (MB) | Reject ratio | Verification | Quality gate |
|---:|---:|---:|---:|---:|---:|---|---|
| 100.000 | 13,218 | 0,049 | 1,567 | 14,834 | 0,0730 | 15/15 PASS | PASS |
| 500.000 | 65,610 | 0,050 | 7,924 | 73,584 | 0,0733 | 15/15 PASS | PASS |
| 1.000.000 | 130,049 | 0,051 | 15,510 | 145,610 | 0,0744 | 15/15 PASS | PASS |

Tất cả run PASS đều có verification 15/15, quality gate PASS và exit code 0.

Số dòng raw đầu vào thực tế (từ manifest của từng run):

| Đơn hàng | Customers | Products | Orders | Order items |
|---:|---:|---:|---:|---:|
| 100.000 | 12.638 | 1.010 | 101.014 | 252.516 |
| 500.000 | 63.212 | 5.041 | 504.946 | 1.264.611 |
| 1.000.000 | 126.234 | 5.051 | 1.009.887 | 2.526.932 |

## 5. Phân rã theo pha (median, giây)

| Pha | 100k | 500k | 1M |
|---|---:|---:|---:|
| `spark_start` | 0,258 | 4,082 | 7,765 |
| `read` | 0,580 | 3,366 | 6,580 |
| `clean` | 13,150 | 33,028 | 54,007 |
| `join` | 4,452 | 12,741 | 22,567 |
| `aggregate` | 3,268 | 4,386 | 5,973 |
| `write` | 7,490 | 11,229 | 16,598 |
| `verify` | 4,485 | 6,191 | 9,768 |
| `total_before_reports` | 44,684 | 101,473 | 168,779 |
| `total` | 44,756 | 101,533 | 168,836 |

Quan sát: `clean` (validate + dedup 4 bảng) là pha lớn nhất ở mọi quy mô, kế đến là `join`, `write`, `verify`. `aggregate` tăng chậm vì daily/monthly có ít nhóm.

## 6. Sweep shuffle partitions ở 100k

Nguồn: `runs/partitions-100k/benchmark_summary.json`.

| Partitions | Pipeline (s) | `spark_start` (s) | Pipeline trừ startup (s) | Throughput (đơn/s) |
|---:|---:|---:|---:|---:|
| 8 | 67,709 | 7,383 | **60,326** | 1.476,9 |
| 16 | 41,255 | 0,196 | **41,059** | 2.424,0 |
| 32 | 44,220 | 0,196 | **44,024** | 2.261,4 |

Lưu ý: run 8 partitions là run đầu của phiên nên chịu cold start Spark (~7,4 s); hai run sau dùng lại tiến trình nên `spark_start` ~0,2 s. Vì vậy bảng có thêm cột “trừ startup”. Kể cả sau khi trừ startup, 16 partitions nhanh nhất; 32 partitions không cải thiện và làm `aggregate`/`write` chậm hơn.

## 7. Phân tích

- **Scaling gần tuyến tính theo pipeline:** 100k → 500k (×5) tăng 45,3 → 102,0 s (×2,25); 500k → 1M (×2) tăng 102,0 → 169,3 s (×1,66). Throughput pipeline tăng từ ~2.209 lên ~4.989 rồi ~5.905 đơn/s nhờ giảm chi phí cố định/khởi động và tận dụng cache/AQE tốt hơn.
- **Cold start ảnh hưởng mạnh ở run đầu:** 100k run 1 có `spark_start` 7,104 s và pipeline 66,936 s; hai run sau chỉ 41,322 s và 45,274 s. Vì vậy báo cáo dùng median và nêu rõ min–max.
- **1M chỉ chạy 1 lần:** đủ để chứng minh pipeline xử lý được 1M đơn trên máy hiện tại, nhưng chưa đủ để nói về độ ổn định phân phối thời gian.
- **Outlier generation 500k:** run 1 mất 801,967 s để sinh 500k đơn, run 2 chỉ 38,407 s. Đây là bất thường I/O (OneDrive/antivirus/đĩa) chứ không phải logic pipeline; pipeline của cả hai run vẫn 115,676 s và 88,419 s. Báo cáo giữ nguyên số liệu, không loại bỏ hay làm tròn để tránh che giấu outlier.
- **Chọn 16 partitions:** phù hợp với 8 logical CPU và cấu hình hiện tại; 8 partitions thiếu song song, 32 partitions tạo overhead.

## 8. Biểu đồ

Sinh từ summary JSON bằng `ecom_pipeline.charts`:

- `outputs/figures/runtime_vs_size.png` — pipeline và generation+pipeline theo quy mô.
- `outputs/figures/throughput_vs_size.png` — throughput pipeline theo quy mô.
- `outputs/figures/output_size_vs_size.png` — raw/fact/analytics/quarantine/total theo quy mô (log scale).
- `outputs/figures/phase_breakdown.png` — stacked phase breakdown theo quy mô.
- `outputs/figures/partitions-100k/` — 4 biểu đồ tương ứng cho sweep 8/16/32.

## 9. Hạn chế và lỗi đã gặp

1. **Local mode:** mọi số liệu là Spark local trên một máy; không đại diện cho cluster hoặc khả năng mở rộng ngang.
2. **Không đo CPU/RSS theo run:** `psutil` không có trong môi trường, nên benchmark chỉ ghi CPU count, tổng RAM, dung lượng đĩa và thời gian Spark. Không suy đoán mức dùng CPU/RAM.
3. **Generation 500k có outlier:** xem mục 7; số liệu generation không ổn định bằng số liệu pipeline.
4. **1M chỉ 1 repeat, 500k 2 repeat:** 100k có 3 repeat. Không tuyên bố độ tin cậy thống kê cao cho 500k/1M.
5. **Lỗi Spark tạm thời ở smoke đầu tiên:** lần chạy `smoke-2k` thất bại với `FileNotFoundException` trên `temp_shuffle_*` trong `%TEMP%\spark-ecom` ở bước verification. Chạy lại cùng cấu hình với session `smoke-2k-b` PASS. Lỗi được ghi tại `outputs/benchmark/runs/smoke-2k/benchmark_summary.json`, `.../0002000-p16-r1/run_result.json` và tổng hợp tại `outputs/benchmark/all_failures.json`; đây là lỗi I/O tạm thời trên Windows, không phải lỗi logic nghiệp vụ. Không chỉnh sửa test đúng đắn để né lỗi.
6. **Dung lượng:** benchmark hiện chiếm khoảng 1,57 GB; ổ C còn 7,46 GB. Có thể xóa `runs/<session>/<run_id>/raw` hoặc dùng `--cleanup-raw` khi chạy lại.
7. **Root summary là session gần nhất:** `outputs/benchmark/benchmark_summary.json` và `benchmark_results.csv` phản ánh session chạy sau cùng (hiện là `partitions-100k`). Kết quả tổng hợp 100k/500k/1M nằm ở `outputs/benchmark/combined_summary.json`; failure của mọi session nằm ở `outputs/benchmark/all_failures.json`.

## 10. Tệp kết quả và truy vết

```text
outputs/benchmark/
├── benchmark.log                         # log chung của các session
├── environment.json                      # môi trường lần thu thập gần nhất
├── benchmark_config.json                 # cấu hình session gần nhất
├── benchmark_results.csv                 # kết quả session gần nhất
├── benchmark_summary.json                # summary session gần nhất
├── combined_summary.json                 # tổng hợp main-100k/500k/1m
├── failures.json                         # failure của session gần nhất
├── all_failures.json                     # tổng hợp failure của mọi session
└── runs/<session_id>/
    ├── benchmark_results.csv             # kết quả riêng của session
    ├── benchmark_summary.json            # summary riêng của session
    └── <run_id>/
        ├── run_result.json               # row + quality + verification + manifest
        ├── raw/                          # dữ liệu sinh cho run
        ├── data/                         # processed/analytics/quarantine/quality
        └── logs/pipeline_<run_id>.log
```

Session chính:

| Session | Nội dung |
|---|---|
| `smoke-2k-b` | Smoke hợp lệ 2.000 đơn |
| `smoke-2k` | Lần smoke lỗi Spark tạm thời (được giữ làm bằng chứng) |
| `main-100k` | 100.000 đơn × 3 repeat |
| `main-500k` | 500.000 đơn × 2 repeat |
| `main-1m` | 1.000.000 đơn × 1 repeat |
| `partitions-100k` | 100.000 đơn với 8/16/32 partitions |

## 11. Lệnh tái lập

```powershell
# Smoke
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.benchmark `
  --scales 2000 --repeats 1 --shuffle-partitions 16 `
  --session-id smoke-2k --output-dir outputs\benchmark

# 100k x 3
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.benchmark `
  --scales 100000 --repeats 3 --shuffle-partitions 16 `
  --session-id main-100k --output-dir outputs\benchmark --continue-on-failure

# 500k x 2
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.benchmark `
  --scales 500000 --repeats 2 --shuffle-partitions 16 `
  --session-id main-500k --output-dir outputs\benchmark --continue-on-failure

# 1M x 1
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.benchmark `
  --scales 1000000 --repeats 1 --shuffle-partitions 16 `
  --session-id main-1m --output-dir outputs\benchmark --continue-on-failure

# Sweep partitions 8/16/32 ở 100k
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.benchmark `
  --scales 100000,100000,100000 --repeats 1 --shuffle-partitions 8,16,32 `
  --session-id partitions-100k --output-dir outputs\benchmark --continue-on-failure

# Biểu đồ tổng hợp + summary gộp
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.charts `
  --summary outputs\benchmark\runs\main-100k\benchmark_summary.json `
            outputs\benchmark\runs\main-500k\benchmark_summary.json `
            outputs\benchmark\runs\main-1m\benchmark_summary.json `
  --output-dir outputs\figures `
  --save-merged outputs\benchmark\combined_summary.json

# Biểu đồ sweep partitions
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.charts `
  --summary outputs\benchmark\runs\partitions-100k\benchmark_summary.json `
  --output-dir outputs\figures\partitions-100k
```

## 12. Kết luận ngắn

Pipeline hiện tại xử lý thành công **100k, 500k và 1M đơn** trên máy local 8 CPU/32 GB, với verification 15/15 và quality gate PASS ở mọi run. Thời gian pipeline median: **45,3 s (100k)**, **102,0 s (500k)**, **169,3 s (1M)**. Đây là bằng chứng Volume/Veracity ở mức local, **không** phải cam kết hiệu năng production hoặc cluster.

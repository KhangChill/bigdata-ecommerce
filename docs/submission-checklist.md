# Checklist nộp bài

- **Trạng thái:** **READY — gói nộp đã hoàn tất và kiểm chứng; sinh viên vẫn phải tự xác nhận hiểu bài trước khi bảo vệ.**
- **Ngày lập:** 2026-11-18
- **Cập nhật cuối:** 2026-11-18 — đã điền thông tin, xuất PDF mới, tạo và kiểm tra ZIP cuối.
- **Căn cứ:** `docs/final-audit.md`, `docs/report-checklist.md`, `docs/report-evidence.md`.
- **Nguyên tắc:** không nộp dữ liệu thô lớn, không nộp `.venv`, không nộp secrets; vẫn phải giữ đủ log/JSON/PNG để chứng minh các số liệu trong báo cáo.

## 1. Việc bắt buộc phải làm trước khi nộp

| # | Việc cần làm | Cách kiểm tra | Trạng thái |
|---:|---|---|---|
| 1 | Điền họ tên, MSSV, lớp, giảng viên, ngày nộp trong `docs/report.md` | Tìm `[Họ và tên]`, `[MSSV]`, `[Điền lớp]`, `[Điền họ tên giảng viên]`, `[Điền ngày nộp]` | **DONE — đã điền; 0 placeholder** |
| 2 | Điền tên công cụ AI trong Phụ lục D.1 | Tìm `[Điền tên công cụ AI đã dùng]` | **DONE — ChatGPT; OpenCode (DeepSeek V4.1 Flash Free) 1.19.4** |
| 3 | Cập nhật lại bảng phân công/Phụ lục E nếu thông tin đã có | Đối chiếu trang bìa và Phụ lục E | **DONE — khớp trang bìa** |
| 4 | Xuất lại PDF sau khi điền thông tin | Chạy lệnh ở Mục 5; kiểm tra `docs/report.pdf` | **DONE — 44 trang, 7 hình, 1.846.789 byte** |
| 5 | Kiểm tra PDF không còn placeholder | Tìm các chuỗi `[Điền`, `[Họ và tên]`, `[MSSV]` trong PDF, kể cả text bị ngắt dòng | **DONE — 0 placeholder** |
| 6 | Tạo gói nộp theo Mục 3 | Mở zip ở thư mục tạm, kiểm tra CRC và file bắt buộc | **DONE — 85 file; ZIP CRC OK** |
| 7 | Xác nhận sinh viên đọc, hiểu, chạy lại và giải thích được code/report | Tự kiểm tra hoặc demo thử | **Sinh viên tự xác nhận trước khi bảo vệ** |
| 8 | Nếu giảng viên yêu cầu tái lập nghiêm ngặt: chạy lại trong venv sạch | Lưu log mới, không ghi đè log cũ | **Chưa chạy; không bắt buộc trừ khi giảng viên yêu cầu** |

> Gói nộp đã qua kiểm tra placeholder; không còn placeholder hành chính trong Markdown/PDF.

## 2. Kiểm tra nhanh trước khi đóng gói

```powershell
# Đúng thư mục project
Get-Location

# Báo cáo và minh chứng chính
Test-Path "docs\report.pdf"
Test-Path "docs\report.md"
Test-Path "docs\final-audit.md"
Test-Path "docs\submission-checklist.md"
Test-Path "docs\evidence\sample_output.json"
Test-Path "outputs\benchmark\combined_summary.json"
Test-Path "outputs\logs\pytest_task6_final.log"

# Số trang PDF và hình (dùng PyMuPDF trong thư mục tạm)
$env:PYTHONPATH="C:\Users\chieu\AppData\Local\Temp\opencode\pdfdeps"
& ".\.venv\Scripts\python.exe" -c "import pymupdf; d=pymupdf.open(r'docs\report.pdf'); print('pages', d.page_count); print('images', sum(len(p.get_images()) for p in d))"

# Test cuối
& ".\.venv\Scripts\python.exe" -m pytest -q
```

Kết quả kiểm tra hiện tại:

- `docs/report.pdf`: 44 trang, 7 hình, 1.846.789 byte; SHA256 `C72B2EBF631A6C1AC8E8BCBA76C3D2C4281D791AFB46E57F244C46FAC0984889`.
- `docs/report.md` và `docs/report.pdf`: 0 placeholder thuộc 6 mẫu gốc, kể cả text PDF bị ngắt dòng.
- `outputs/logs/pytest_task6_final.log`: `30 passed in 368.73s`.
- Không có test fail/skip.

## 3. Gói nộp đề xuất

### 3.1. Nên nộp

```text
bigdata-ecommerce/
  README.md
  PROJECT_PLAN.md
  requirements.txt
  pytest.ini
  .gitignore
  ecom_pipeline/
  tests/
  scripts/
  docs/
    report.pdf
    report.md
    report.html                  # tùy chọn, bản trung gian
    report-evidence.md
    report-checklist.md
    final-audit.md
    submission-checklist.md
    requirements-mapping.md
    architecture.md
    benchmark.md
    evidence/sample_output.json
    report/assets/*.png
  outputs/
    logs/
      smoke_test.log
      pipeline_small-2000.log
      pipeline_100k-orders.log
      pytest_full.log
      pytest_task4_final.log
      pytest_task6_final.log
    benchmark/
      combined_summary.json
      benchmark_config.json
      environment.json
      benchmark.log
      all_failures.json
      failures.json
      runs/
        main-100k/benchmark_summary.json
        main-100k/benchmark_results.csv
        main-500k/benchmark_summary.json
        main-500k/benchmark_results.csv
        main-1m/benchmark_summary.json
        main-1m/benchmark_results.csv
        partitions-100k/benchmark_summary.json
        partitions-100k/benchmark_results.csv
        <selected run>/run_result.json
        <selected run>/logs/pipeline_*.log
    figures/*.png
    figures/partitions-100k/*.png
  tools/hadoop/bin/winutils.exe
  tools/hadoop/bin/hadoop.dll
```

### 3.2. Run result nên kèm

Ít nhất các run đại diện:

- `outputs/benchmark/runs/main-100k/0100000-p16-r1/run_result.json`
- `outputs/benchmark/runs/main-500k/0500000-p16-r1/run_result.json`
- `outputs/benchmark/runs/main-500k/0500000-p16-r2/run_result.json`
- `outputs/benchmark/runs/main-1m/1000000-p16-r1/run_result.json`
- `outputs/benchmark/runs/partitions-100k/0100000-p8-r1/run_result.json`
- `outputs/benchmark/runs/partitions-100k/0100000-p16-r1/run_result.json`
- `outputs/benchmark/runs/partitions-100k/0100000-p32-r1/run_result.json`

Có thể kèm `run_result.json` của 3 repeat 100k nếu dung lượng cho phép.

### 3.3. Không nên nộp

- `.venv/`, `venv/`, `__pycache__/`, `.pytest_cache/`.
- `data/raw/`, `data/processed/`, `data/analytics/`, `data/quarantine/`, `data/quality/` — dữ liệu sinh lại được và có thể rất lớn.
- `outputs/benchmark/runs/**/raw/`, `outputs/benchmark/runs/**/data/`, `outputs/benchmark/runs/**/logs/` ngoài các log đại diện.
- Toàn bộ `outputs/benchmark/runs/`: hiện khoảng 1,65 GB; không phù hợp để nộp.
- File tạm, file cá nhân, `.env`, credential, cache IDE.

### 3.4. Hadoop native library

`tools/hadoop/bin/winutils.exe` (119.296 byte) và `hadoop.dll` (78.848 byte) đang bị `.gitignore` bỏ qua nhưng cần cho Spark local trên Windows. Chọn một trong hai cách:

- Kèm hai file trong zip và giữ SHA256 trong README; hoặc
- Không kèm, nhưng README đã ghi nguồn tải và SHA256 để người chấm tự đặt lại.

Không thay đổi nội dung hai file sau khi đã kiểm tra SHA256.

## 4. Cấu trúc zip gợi ý

Có thể tạo thư mục tạm, sao chép đúng các mục ở Mục 3, rồi nén bằng Explorer/7-Zip. Nếu dùng PowerShell:

```powershell
$stage = Join-Path $env:TEMP "bigdata-ecommerce-submit"
if (Test-Path -LiteralPath $stage) { Remove-Item -LiteralPath $stage -Recurse -Force }
New-Item -ItemType Directory -Path $stage | Out-Null

# Sao chép theo danh sách đã chọn; không dùng Copy-Item cả thư mục gốc.
# Ví dụ:
Copy-Item -LiteralPath "README.md","PROJECT_PLAN.md","requirements.txt","pytest.ini",".gitignore" -Destination $stage
Copy-Item -LiteralPath "ecom_pipeline","tests","scripts" -Destination $stage -Recurse
# ... tiếp tục với docs/, outputs/ chọn lọc, tools/hadoop/bin/

Compress-Archive -Path (Join-Path $stage "*") -DestinationPath "bigdata-ecommerce-submit.zip" -Force
```

Sau khi nén:

1. Giải nén vào thư mục tạm khác.
2. Mở `README.md`, kiểm tra lệnh cài đặt/chạy.
3. Mở `docs/report.pdf` và kiểm tra 44 trang, 7 hình, không còn placeholder.
4. Kiểm tra zip không chứa `.venv`, dữ liệu raw lớn hoặc file `.env`.

## 5. Xuất lại PDF sau khi điền thông tin

Công cụ xuất hiện có trong thư mục tạm của phiên làm việc, không phải dependency runtime:

```powershell
$env:PYTHONPATH="C:\Users\chieu\AppData\Local\Temp\opencode\pdfdeps"
& ".\.venv\Scripts\python.exe" "C:\Users\chieu\AppData\Local\Temp\opencode\export_report.py"
```

Sau đó kiểm tra lại:

```powershell
$env:PYTHONPATH="C:\Users\chieu\AppData\Local\Temp\opencode\pdfdeps"
& ".\.venv\Scripts\python.exe" -c "import pymupdf; d=pymupdf.open(r'docs\report.pdf'); print('pages', d.page_count); print(d[0].get_text()[:300])"
```

Nếu công cụ tạm không còn, có thể xuất `docs/report.md` bằng Chrome/Word theo cùng nội dung; không sửa số liệu hoặc hình.

## 6. Minh chứng tối thiểu phải có trong gói

| Nhóm | Tệp tối thiểu | Mục đích |
|---|---|---|
| Báo cáo | `docs/report.pdf`, `docs/report.md` | Bản nộp chính và nguồn kiểm tra. |
| Audit | `docs/final-audit.md`, `docs/submission-checklist.md` | Kết luận audit và hướng dẫn nộp. |
| Đối chiếu | `docs/report-evidence.md`, `docs/report-checklist.md`, `docs/requirements-mapping.md` | Truy vết yêu cầu → artifact. |
| Code | `ecom_pipeline/`, `tests/`, `scripts/`, `requirements.txt`, `pytest.ini` | Tái lập pipeline và test. |
| Dữ liệu mẫu | `docs/evidence/sample_output.json`; generator | Minh chứng output không cần nộp raw lớn. |
| Benchmark | `combined_summary.json`; summary/CSV từng session; `run_result.json` chọn lọc | Chứng minh số liệu 100k/500k/1M và sweep. |
| Test | `pytest_task6_final.log`; log Task 3/4 | Chứng minh 30 test PASS. |
| Hình | `docs/report/assets/*.png`; `outputs/figures/*.png` | Hình trong báo cáo. |
| Môi trường | `outputs/benchmark/environment.json`; README | Cấu hình máy; lưu ý Java 25/17. |

## 7. Lưu ý khi nộp

1. **Không sửa log/CSV/JSON gốc** để làm đẹp số liệu. Nếu cần che đường dẫn tuyệt đối, tạo bản redacted riêng và ghi rõ.
2. **Không nộp toàn bộ raw data**; người chấm dùng generator + seed 42 để sinh lại.
3. **Không tuyên bố cluster/streaming/production**; báo cáo chỉ mô tả Spark local, batch.
4. **1M chỉ một repeat**, 500k có outlier; giữ đúng nội dung báo cáo.
5. **PDF là bản nộp chính**; DOCX chỉ tạo nếu giảng viên yêu cầu.
6. **Điền tên công cụ AI** đúng với thực tế sử dụng; không khai báo chung chung nếu đã dùng công cụ cụ thể.
7. **Kiểm tra lại sau khi nén**: mở zip ở máy/thư mục khác, tránh lỗi thiếu file hoặc đường dẫn tuyệt đối.

## 8. Kết luận

Các mục bắt buộc 1–6 đã **PASS**. Báo cáo Markdown/PDF đã có thông tin sinh viên, khai báo AI, 44 trang, 7 hình và 0 placeholder. ZIP cuối đã được tạo, kiểm tra CRC, kiểm tra thành phần bắt buộc và giải nén thử. Mục 7 là xác nhận hiểu bài của sinh viên trước khi bảo vệ; mục 8 là kiểm chứng bổ sung, không chặn gói nộp. Trạng thái gói nộp: **READY**.

## 9. Kết quả đóng gói cuối

- Gói nộp chính: `dist/bigdata-ecommerce-submission.zip`.
- Số file: **85**; cấu trúc top-level: `bigdata-ecommerce/`.
- ZIP integrity: **PASS** (`testzip` và giải nén bằng PowerShell).
- Thành phần bắt buộc: **đủ**; thư mục/file bị cấm: **0**.
- `docs/report.pdf` và `docs/report.md` trong ZIP khớp bản đã cập nhật, không phải bản placeholder cũ.
- Khai báo AI: `ChatGPT`; `OpenCode (DeepSeek V4.1 Flash Free)` phiên bản 1.19.4; không còn tên công cụ sai.
- Kích thước và SHA256 của ZIP được ghi ngoài archive tại `dist/bigdata-ecommerce-submission.zip.sha256` và manifest `dist/bigdata-ecommerce-submission-contents.txt` để tránh checksum tự tham chiếu.
- Không còn blocker kỹ thuật cho gói nộp; sinh viên vẫn phải tự xác nhận khả năng đọc hiểu và giải thích sản phẩm.

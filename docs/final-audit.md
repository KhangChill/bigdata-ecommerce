# Audit cuối và kết luận sẵn sàng nộp

- **Ngày audit:** 2026-11-18
- **Cập nhật finalization:** 2026-11-18 — đã điền thông tin, xuất PDF mới, tạo và kiểm tra ZIP cuối.
- **Phạm vi:** mã nguồn, test, benchmark, báo cáo Markdown/PDF, tài liệu đối chiếu, minh chứng và phương án đóng gói.
- **Cách đánh giá:** kiểm tra trực tiếp artifact trong project, không dựa vào mô tả cũ; đối chiếu số liệu báo cáo với `combined_summary.json`, `run_result.json`, quality/verification report và log; chạy lại toàn bộ pytest trong phiên audit; kiểm tra PDF và ZIP sau finalization.
- **Kết luận điều hành:** **READY — GÓI NỘP ĐÃ HOÀN TẤT**. Thông tin cá nhân/AI đã điền, PDF mới không còn placeholder, ZIP cuối đã được tạo và kiểm chứng. Sinh viên vẫn phải tự xác nhận khả năng đọc hiểu và giải thích sản phẩm trước khi bảo vệ.
- **Không có lỗi kỹ thuật mức FAIL** được phát hiện trong phạm vi audit này.

## 1. Quy ước trạng thái

| Trạng thái | Ý nghĩa |
|---|---|
| **PASS** | Có artifact thật, kiểm tra được và khớp với báo cáo. |
| **PASS có lưu ý** | Đáp ứng yêu cầu nhưng có giới hạn đã nêu trung thực. |
| **PARTIAL** | Có phần lớn bằng chứng nhưng chưa hoàn tất một bước kiểm chứng. |
| **MANUAL ACTION** | Không thể hoàn tất bằng audit kỹ thuật; sinh viên phải điền hoặc quyết định. |
| **FAIL** | Sai lệch nghiêm trọng, thiếu artifact bắt buộc hoặc tuyên bố không kiểm chứng được. |

## 2. Kết quả tổng hợp

| Khu vực | Trạng thái | Bằng chứng chính | Ghi chú |
|---|---|---|---|
| Pipeline end-to-end | **PASS** | `ecom_pipeline/pipeline.py`; log 2k/100k; `run_result.json` của 6 run chính | Raw → clean → JOIN → aggregate → Parquet → verification chạy thật. |
| Kiểm thử tự động | **PASS** | `outputs/logs/pytest_task6_final.log`: `30 passed in 368.73s`; các log Task 3/4 | Chạy lại trong phiên audit, exit code 0, không skip. |
| Đúng đắn nghiệp vụ | **PASS** | `tests/test_transforms.py`; `tests/test_cleaning.py`; 15/15 verification mỗi run | Công thức gross/discount/net, doanh thu PAID/SHIPPED/DELIVERED, dedup, orphan, quality gate có test. |
| Benchmark | **PASS có lưu ý** | `outputs/benchmark/combined_summary.json`; summary từng session; `all_failures.json` | 100k×3, 500k×2, 1M×1; sweep 8/16/32. 1M chỉ một lần đo; 500k có outlier generation. |
| Báo cáo Markdown | **PASS** | `docs/report.md` | Đủ cấu trúc 9 chương, tài liệu tham khảo, phụ lục A–E; đã điền thông tin sinh viên/AI, 0 placeholder. |
| PDF | **PASS** | `docs/report.pdf`: 44 trang, 7 hình, 1.846.789 byte | Đã điền đúng thông tin, 0 placeholder, 0 trang trắng bất thường; PDF không có số trang, mục lục không có số trang. |
| Liên kết tài liệu | **PASS** | Kiểm tra link Markdown sau khi tạo audit/checklist | Không còn link nội bộ gãy. |
| Yêu cầu 5.1–5.8 | **PASS/PARTIAL** | `docs/requirements-mapping.md`; báo cáo chương 1–5; code/docs | 5.8 ở mức PARTIAL vì chưa chạy lại toàn bộ từ venv sạch trong audit này. |
| Cấu trúc báo cáo 6.1 | **PASS** | `docs/report.md`; `docs/report-checklist.md` | Trang bìa và Phụ lục E đã điền đúng; nội dung và phụ lục đầy đủ. |
| Thang điểm 6.2 | **PASS có lưu ý** | Báo cáo chương 6–8; benchmark; test | Không tuyên bố cluster/streaming; nêu rõ local, 1 repeat và outlier. |
| Minh chứng mục 7 | **PASS có lưu ý** | `outputs/`, `docs/evidence/sample_output.json`, `docs/report-evidence.md` | Có log/JSON/CSV/PNG thật; không có dashboard/API vì ngoài phạm vi. |
| Quy định AI mục 8 | **PASS** | `docs/report.md` Phụ lục D | Mục đích/phạm vi đã khai báo; công cụ AI ghi rõ ChatGPT và OpenCode (DeepSeek V4.1 Flash Free) phiên bản 1.19.4. |
| Bảo mật/thông tin nhạy cảm | **PASS có lưu ý** | Quét file/docs; `.gitignore` | Không thấy credential/API key. Log benchmark chứa đường dẫn tuyệt đối có tên người dùng. |
| Tái lập môi trường sạch | **PARTIAL** | `README.md`; log cũ; pytest audit | README có lệnh và đã có nhiều run thật; chưa tạo venv mới và chạy lại toàn bộ chuỗi trong audit này. |
| Đóng gói nộp | **PASS** | `dist/bigdata-ecommerce-submission.zip`; `docs/submission-checklist.md` | ZIP cuối có 85 file; CRC OK; đủ thành phần bắt buộc; 0 thư mục/file bị cấm. |

## 3. Đối chiếu yêu cầu bắt buộc mục 5

| Mã | Kết quả | Căn cứ |
|---|---|---|
| 5.1 | **PASS** | Báo cáo chương 1 và 4 mô tả ranh giới Storage → Processing; `docs/architecture.md`; pipeline bắt đầu từ raw và kết thúc ở Parquet/report. |
| 5.2 | **PASS có lưu ý** | Lập luận Volume/Variety/Veracity; không tuyên bố Velocity; benchmark 100k/500k/1M và quality report làm minh chứng. |
| 5.3 | **PASS có lưu ý** | Input 4 bảng CSV/JSON, schema, manifest, generator seed; dữ liệu mô phỏng theo lô, không có tốc độ phát sinh thời gian thực. |
| 5.4 | **PASS** | Output fact/daily/monthly/quarantine/quality/verification được mô tả và có mẫu thật trong `docs/evidence/sample_output.json`. |
| 5.5 | **PASS** | Bảng công nghệ và lý do chọn trong báo cáo/kiến trúc; `requirements.txt` khớp môi trường đã chạy. |
| 5.6 | **PASS** | Hình 4.1–4.2 trong PDF; file nguồn `docs/report/assets/architecture.png`, `data_flow.png`; mô tả định dạng CSV/JSON/Parquet. |
| 5.7 | **PASS có lưu ý** | Log, JSON report, CSV, PNG thật; không có dashboard/API ngoài phạm vi. |
| 5.8 | **PARTIAL** | README có cài đặt/chạy/test/benchmark và generator tái lập; chưa chạy lại từ venv sạch trong audit cuối. Đây là hướng kiểm chứng bổ sung, không phải lỗi code đã biết. |

## 4. Kiểm chứng kỹ thuật

### 4.1. Kiểm thử

- Chạy lại toàn bộ suite ngày 2026-11-18:
  - Kết quả: `30 passed in 368.73s (0:06:08)`.
  - Log: `outputs/logs/pytest_task6_final.log`.
  - Exit code: 0; không có test fail/skip.
- Log lịch sử:
  - `outputs/logs/pytest_task4_final.log`: `30 passed in 387.38s`.
  - `outputs/logs/pytest_full.log`: `23 passed in 384.92s`.
  - `outputs/logs/pytest_task4.log`: `29 passed in 362.11s`.
- Phân bố 30 test: 5 generator, 12 cleaning, 4 transforms, 2 pipeline integration, 7 benchmark helper.
- Không sửa assertion, dữ liệu benchmark hoặc logic nghiệp vụ trong quá trình audit.

### 4.2. Benchmark và quality

| Quy mô | Repeat | Pipeline median (s) | Throughput median (đơn/s) | Fact rows | Raw (MB) | Output (MB) |
|---:|---:|---:|---:|---:|---:|---:|
| 100.000 | 3 | 45,274 | 2.208,8 | 231.443 | 45,686 | 14,834 |
| 500.000 | 2 | 102,047 | 4.988,6 | 1.158.776 | 228,629 | 73,584 |
| 1.000.000 | 1 | 169,339 | 5.905,3 | 2.311.446 | 456,705 | 145,610 |

- Nguồn máy đọc: `outputs/benchmark/combined_summary.json`; summary từng session và `run_result.json`.
- 6/6 run chính PASS; 3/3 run sweep PASS; mỗi run có verification 15/15 và quality gate PASS.
- 100k: rejects 26.947/367.178 = 7,3389%; doanh thu `1.429.009.496.922,81` VND.
- Sweep 100k: p8 = 67,709 s (cold start 7,383 s), p16 = 41,255 s, p32 = 44,220 s.
- Outlier 500k generation run 1 = 801,967 s được giữ nguyên; báo cáo dùng median 420,187 s và nêu rõ.
- Smoke 2k đầu tiên lỗi tạm thời `FileNotFoundException` trên `temp_shuffle_*`; run `smoke-2k-b` PASS. Cả hai được lưu, `failures.json` rỗng, `all_failures.json` giữ sự kiện.

### 4.3. Báo cáo và PDF

- `docs/report.md` có 9 chương, tài liệu tham khảo [1]–[9], phụ lục A–E, bảng phân công 01 thành viên và khai báo AI.
- `docs/report.pdf`:
  - 44 trang A4 (595×842 pt), 1.846.789 byte; SHA256 `C72B2EBF631A6C1AC8E8BCBA76C3D2C4281D791AFB46E57F244C46FAC0984889`.
  - 7 hình: ERD, kiến trúc, data-flow, runtime, throughput, phase breakdown, partition sweep.
  - Đã kiểm tra trực quan trang bìa, trang 27 (2 biểu đồ), Phụ lục D trang 43 và Phụ lục E trang 44: tiếng Việt, bảng, hình và thông tin đã điền hiển thị đúng.
  - Trang 1 và Phụ lục E hiển thị `Chiêu Bảo Khang`, `3123411139`; trang bìa có `DCT123C5`, `Vũ Ngọc Thanh Sang`, `25/11/2026`; Phụ lục D ghi `ChatGPT` và `OpenCode (DeepSeek V4.1 Flash Free)` phiên bản 1.19.4.
  - Text extraction toàn bộ 44 trang: 0 placeholder; kiểm tra cả biến thể bị ngắt dòng; 0 trang trắng bất thường; tổng 7 ảnh nhúng.
- Hình trong báo cáo đều tồn tại trong `docs/report/assets/` hoặc `outputs/figures/`; không dùng ảnh giả.
- Report đã sửa các điểm dễ gây hiểu sai:
  - Ghi rõ 1M chỉ một lần đo.
  - Ghi rõ `environment.json` có thể ghi Java 25 do PATH, trong khi Spark dùng Java 17.0.12.
  - Ghi rõ tổng các pha không cộng khít `total_before_reports` vì thời gian ghi quarantine/overhead sau verify không nằm trong timer pha.
  - Phân biệt `expected` doanh thu in-memory với kiểm chứng công thức bằng unit test.
  - Ghi rõ Task 6 là audit/đóng gói, không chạy lại toàn bộ benchmark.

## 5. Cảnh báo và giới hạn phải nêu trung thực

1. **Thông tin cá nhân:** đã hoàn tất — trang bìa, bảng phân công và Phụ lục E dùng `Chiêu Bảo Khang`, `3123411139`, `DCT123C5`, `Vũ Ngọc Thanh Sang`, `25/11/2026`; không còn placeholder.
2. **Khai báo AI:** đã hoàn tất — Phụ lục D.1 ghi `ChatGPT` và `OpenCode (DeepSeek V4.1 Flash Free)` phiên bản 1.19.4; không còn placeholder.
3. **1M một repeat:** không đủ cơ sở tuyên bố độ tin cậy thống kê cao; báo cáo đã nêu rõ.
4. **500k generation outlier:** 801,967 s là bất thường I/O; không được xóa hoặc che giấu.
5. **Smoke 2k lỗi tạm thời:** đã chạy lại PASS; failure gốc vẫn được lưu.
6. **Java metadata:** `outputs/benchmark/environment.json` và root summary có thể ghi Java 25; log/run_result xác nhận Java 17.0.12. Báo cáo đã giải thích.
7. **Local mode:** không đại diện cluster, không đo scaling ngang; không tuyên bố production throughput.
8. **Không đo CPU/RSS:** chỉ có CPU count, RAM tổng, dung lượng đĩa và timing.
9. **Chưa chạy lại toàn bộ từ venv sạch:** audit mới chạy lại pytest; các run pipeline/benchmark là artifact lịch sử thật. Nếu giảng viên yêu cầu, cần chạy lại theo README trong thư mục tạm/venv mới.
10. **PDF không có số trang:** mục lục cũng không có số trang. Không phải lỗi nội dung, nhưng nên bổ sung nếu giảng viên yêu cầu trình bày chuẩn.
11. **Đường dẫn tuyệt đối:** `outputs/benchmark/benchmark.log` và một số dòng lịch sử trong `PROJECT_PLAN.md` chứa đường dẫn có tên người dùng. Không phải credential, nhưng nên redact nếu chia sẻ công khai.
12. **`.gitignore` bỏ qua bằng chứng:** `outputs/logs/`, `outputs/benchmark/`, `outputs/figures/`, `data/` không được commit. Gói nộp nên là zip có chọn lọc, không dựa vào Git.
13. **DOCX chưa có:** không có converter tin cậy; PDF là bản nộp chính. Chỉ tạo DOCX nếu giảng viên yêu cầu.
14. **Hadoop binaries bị gitignore:** `tools/hadoop/bin/winutils.exe` và `hadoop.dll` cần cho Windows; gói nộp nên kèm hai file này hoặc hướng dẫn tải/kiểm tra SHA256 trong README.
15. **Không có dashboard/API/streaming:** ngoài phạm vi; báo cáo không mô tả các phần này như đã triển khai.

## 6. Việc bắt buộc trước khi nộp

- [x] Điền đầy đủ họ tên, MSSV, lớp, giảng viên, ngày nộp trong `docs/report.md` và bảng phân công/Phụ lục E.
- [x] Điền tên công cụ AI trong Phụ lục D.1; rà soát lại phạm vi sử dụng AI.
- [x] Xuất lại `docs/report.pdf` sau khi điền placeholder; kiểm tra lại số trang và hình.
- [x] Kiểm tra không còn chuỗi `[Điền`, `[Họ và tên]`, `[MSSV]` trong PDF, kể cả text bị ngắt dòng.
- [x] Tạo gói nộp theo `docs/submission-checklist.md`; kiểm tra ZIP, thành phần bắt buộc và exclusions.
- [ ] Xác nhận sinh viên đọc, hiểu, chạy lại và giải thích được code/report trước khi bảo vệ.
- [ ] Nếu có yêu cầu tái lập nghiêm ngặt: chạy lại chuỗi smoke → 2k → pytest trong venv sạch hoặc thư mục tạm.

## 7. Kết luận

- **Nội dung kỹ thuật:** đạt; không phát hiện FAIL.
- **Báo cáo/PDF:** đạt về nội dung và minh chứng; thông tin cá nhân/AI đã điền; 44 trang, 7 hình, 0 placeholder; còn lỗi trình bày nhỏ (không có số trang).
- **Minh chứng:** đủ cho các khẳng định định lượng chính; các bất thường và giới hạn đã được nêu.
- **Đóng gói:** ZIP cuối đã tạo và kiểm chứng; đủ thành phần bắt buộc, không có thư mục/file bị cấm.
- **Trạng thái cuối:** **READY** — gói nộp hoàn tất. Sinh viên vẫn phải tự xác nhận hiểu bài và có thể chạy lại trong venv sạch nếu giảng viên yêu cầu; đây không phải blocker kỹ thuật của gói nộp.

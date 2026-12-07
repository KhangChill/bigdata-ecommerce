# Checklist đối chiếu yêu cầu báo cáo đồ án

Tài liệu này đối chiếu trực tiếp `Yêu cầu đồ án.docx` với sản phẩm thực tế của project. Trạng thái được dùng:

- **Đáp ứng**: có nội dung trong báo cáo và có artifact kiểm chứng.
- **Đáp ứng một phần**: có nội dung/artifact nhưng còn giới hạn phải nêu trung thực.
- **Cần bổ sung**: chưa có trong báo cáo tại thời điểm lập checklist.
- **Cần xác nhận**: phụ thuộc thông tin cá nhân hoặc quyết định của sinh viên.

Nguồn yêu cầu chính thức: `Yêu cầu đồ án.docx`, mục 5, 6.1, 6.2, 7 và 8.

## 1. Yêu cầu bắt buộc mục 5

| Mã | Yêu cầu | Nơi đáp ứng trong báo cáo | Minh chứng thực tế | Trạng thái |
|---|---|---|---|---|
| 5.1 | Nêu rõ giai đoạn phụ trách, ranh giới bắt đầu/kết thúc, quan hệ với giai đoạn trước/sau | Chương 1 (1.1–1.4), Chương 4 (4.1) | `docs/architecture.md` mục 1–2; `docs/requirements-mapping.md` mục 1; pipeline `run_pipeline` | Đáp ứng |
| 5.2 | Mô tả bài toán, giải thích vì sao cần Big Data, chỉ ra ít nhất 02 đặc trưng phù hợp | Chương 1 (1.2), Chương 3 (3.1) | `docs/requirements-mapping.md` mục 3; benchmark 100k/500k/1M; quality report | Đáp ứng một phần (chỉ Volume/Variety/Veracity; không tuyên bố Velocity; local mode) |
| 5.3 | Input: nguồn, cách thu thập, định dạng, schema, số bản ghi/khối lượng, tốc độ phát sinh nếu có, trường chính, ví dụ bản ghi | Chương 3 (3.2–3.4), Phụ lục B | `ecom_pipeline/schemas.py`; `ecom_pipeline/generator.py`; `data/raw/_manifest.json`; `docs/requirements-mapping.md` mục 4 | Đáp ứng một phần (dữ liệu mô phỏng theo lô; không có tốc độ phát sinh thời gian thực) |
| 5.4 | Output chính xác: dữ liệu đã lưu, bảng đã xử lý, KPI, định dạng, ví dụ đầu ra | Chương 3 (3.5), Chương 7, Phụ lục C | `data/processed/fact_order_lines`; `data/analytics/daily_sales`; `data/analytics/monthly_category_sales`; `docs/evidence/sample_output.json` | Đáp ứng |
| 5.5 | Liệt kê từng công nghệ, giải thích vai trò, lý do chọn và vị trí trong kiến trúc | Chương 2, Chương 4 (4.3) | `requirements.txt`; `docs/architecture.md` mục 9; mã nguồn `ecom_pipeline/` | Đáp ứng |
| 5.6 | Sơ đồ kiến trúc/data-flow từ input đến output, thể hiện thành phần, luồng, giao thức/định dạng, nơi xử lý/lưu trữ | Chương 4 (4.2, Hình 4.1–4.2) | `docs/report/assets/architecture.png`; `docs/report/assets/data_flow.png`; `docs/architecture.md` mục 3–4 | Đáp ứng |
| 5.7 | Bằng chứng hoạt động: log, ảnh chụp, dashboard, dữ liệu trước/sau, thời gian xử lý, kết quả truy vấn/phân tích | Chương 6, Chương 7, Phụ lục C | `outputs/logs/`; `outputs/benchmark/`; `outputs/figures/`; `docs/evidence/` | Đáp ứng một phần (có log/JSON/PNG thật; không có dashboard/API ngoài phạm vi) |
| 5.8 | Khả năng tái lập: mã nguồn, hướng dẫn chạy, yêu cầu môi trường, dữ liệu mẫu/script sinh dữ liệu | Chương 5, Phụ lục A | `README.md`; `requirements.txt`; `ecom_pipeline/generator.py`; `pytest.ini`; `tests/`; `docs/final-audit.md` | Đáp ứng một phần (hướng dẫn đầy đủ; audit chưa chạy lại toàn bộ từ venv sạch) |

## 2. Cấu trúc báo cáo mục 6.1

| Thành phần | Yêu cầu | Vị trí trong `docs/report.md` | Minh chứng / ghi chú | Trạng thái |
|---|---|---|---|---|
| Trang bìa | Tên đề tài, học phần, lớp, thành viên, phân công thực tế | Trang bìa | Đã điền `Chiêu Bảo Khang`, `3123411139`, `DCT123C5`, `Vũ Ngọc Thanh Sang`, `25/11/2026` | Đạt |
| Tóm tắt | 150–250 từ: bài toán, pipeline, công nghệ, dữ liệu, kết quả nổi bật | Tóm tắt | 223 từ; kiểm tra bằng script | Đáp ứng |
| 1. Giới thiệu | Bối cảnh, mục tiêu, phạm vi, câu hỏi kỹ thuật | Chương 1 | `docs/requirements-mapping.md` mục 1, 3 | Đáp ứng |
| 2. Cơ sở và công nghệ | Kiến thức Big Data liên quan trực tiếp; chỉ phần cần dùng | Chương 2 | Spark/PySpark, DataFrame, Parquet, batch, data lake cục bộ | Đáp ứng |
| 3. Dữ liệu và yêu cầu | Nguồn, schema, quy mô, đặc trưng Big Data, input/output, data contract | Chương 3 | `schemas.py`, `generator.py`, manifest, `sample_output.json` | Đáp ứng |
| 4. Thiết kế hệ thống | Kiến trúc, data-flow, giải thích chọn công nghệ, cấu hình chính | Chương 4 | `docs/report/assets/*.png`; `spark_session.py` | Đáp ứng |
| 5. Cài đặt và triển khai | Môi trường, thành phần, cấu hình, xử lý lỗi, cách chạy job | Chương 5 | `README.md`; `ecom_pipeline/`; `scripts/smoke_test.py` | Đáp ứng |
| 6. Thực nghiệm và đánh giá | Kịch bản, dữ liệu thử, tiêu chí, kết quả đo, phân tích | Chương 6 | `docs/benchmark.md`; `combined_summary.json`; `outputs/figures/` | Đáp ứng |
| 7. Kết quả demo | Ảnh chụp/log/dashboard/kết quả API; mô tả luồng demo input → output | Chương 7 | Log thật, JSON report, sample output, biểu đồ; không có ảnh giả | Đáp ứng |
| 8. Thảo luận | Điểm mạnh, hạn chế, bài học, vấn đề gặp phải, hướng cải tiến | Chương 8 | Outlier 500k, smoke failure, giới hạn local, 1 repeat | Đáp ứng |
| 9. Kết luận | Mức độ đạt mục tiêu, kết quả chính, khả năng tích hợp giai đoạn sau | Chương 9 | Đối chiếu mục 1 và kết quả | Đáp ứng |
| Tài liệu tham khảo | Trích dẫn tài liệu đã dùng, ưu tiên chính thức/học thuật | Tài liệu tham khảo | Apache Spark, PySpark, Spark SQL, Parquet, Python, bài báo Spark | Đáp ứng |
| Phụ lục | Hướng dẫn chạy, cấu hình, schema, API, đường dẫn mã nguồn, bảng phân công/đóng góp | Phụ lục A–E | README, schema, AI declaration, phân công 01 thành viên | Đáp ứng |

## 3. Thang điểm mục 6.2

| Tiêu chí | Điểm | Cách đáp ứng | Minh chứng | Trạng thái |
|---|---:|---|---|---|
| Mức độ hoàn thành hệ thống theo phạm vi | 2,5 | Pipeline raw → clean → join → aggregate → Parquet chạy end-to-end | 6/6 run chính PASS; 15/15 verification mỗi run | Đáp ứng |
| Thiết kế và triển khai kỹ thuật | 2,0 | Module tách biệt, schema tường minh, xử lý lỗi, cấu hình, test | `ecom_pipeline/`; 30 test PASS | Đáp ứng |
| Thực nghiệm và bằng chứng hoạt động | 2,0 | Quality report, verification, benchmark nhiều quy mô, log/CSV/JSON/PNG | `outputs/benchmark/`; `outputs/figures/`; `outputs/logs/` | Đáp ứng |
| Thể hiện đặc trưng Big Data và khả năng mở rộng | 1,5 | Volume/Variety/Veracity; đo theo quy mô; phân tích giới hạn local | 100k/500k/1M; dung lượng 45,7–456,7 MB; 2,3 triệu fact rows | Đáp ứng một phần (local, không cluster; 1M một repeat) |
| Phân tích kết quả và thảo luận | 1,0 | Giải thích thời gian, cold start, outlier, hạn chế một máy | `docs/benchmark.md` mục 7, 9; Chương 6, 8 | Đáp ứng |
| Chất lượng báo cáo và khả năng tái lập | 1,0 | Báo cáo rõ, trích dẫn, hướng dẫn chạy, mã nguồn, phân công, AI declaration | README, report, checklist, phụ lục | Đạt (PDF 44 trang, 7 hình; thông tin cá nhân/AI đã điền; DOCX không bắt buộc) |

## 4. Minh chứng cần nộp mục 7

| Minh chứng | Yêu cầu | Hiện có | Trạng thái |
|---|---|---|---|
| Báo cáo PDF | File PDF theo cấu trúc mục 6 | `docs/report.pdf` (44 trang, 7 hình, 1.846.789 byte); nguồn `docs/report.md`; 0 placeholder | Đạt |
| Mã nguồn và cấu hình | Repository/file nén, README cài đặt và chạy | `ecom_pipeline/`, `tests/`, `README.md`, `requirements.txt` | Đáp ứng |
| Dữ liệu | Đường dẫn nguồn, dữ liệu mẫu hoặc script sinh dữ liệu | `ecom_pipeline/generator.py`; manifest; `docs/evidence/sample_output.json` | Đáp ứng |
| Minh chứng demo | Ảnh chụp, log, dashboard, kết quả API hoặc video | Log thật, JSON, CSV, PNG; không có dashboard/API ngoài phạm vi | Đáp ứng một phần |
| Bảng phân công và đóng góp | Từng thành viên | Phụ lục E; 01 thành viên theo mô hình đồ án cá nhân | Đạt — đã điền tên/MSSV |

## 5. Quy định AI và trung thực học thuật mục 8

| Yêu cầu | Cách đáp ứng | Trạng thái |
|---|---|---|
| Nêu công cụ AI, mục đích, phần đã kiểm tra/chỉnh sửa nếu dùng đáng kể | Phụ lục D: khai báo AI hỗ trợ lập trình, kiểm thử, benchmark, soạn thảo; số liệu lấy từ artifact thật | Đạt — ghi rõ ChatGPT và OpenCode (DeepSeek V4.1 Flash Free) phiên bản 1.19.4 |
| Không nộp nội dung AI mà nhóm không thể giải thích | Báo cáo nhấn mạnh sinh viên phải đọc, kiểm tra, chạy lại và giải thích được | Cần xác nhận |
| Quyết định kỹ thuật quan trọng có lập luận | Chương 4–5 giải thích lựa chọn Spark, Parquet, schema, local mode, quality gate | Đáp ứng |
| Không bịa số liệu/log/ảnh | Mọi số liệu lấy từ `combined_summary.json`, `run_result.json`, log; không tạo ảnh giả | Đáp ứng |

## 6. Khoảng trống và rủi ro cần nêu trung thực

1. **Thông tin cá nhân:** đã điền họ tên, MSSV, lớp, giảng viên và ngày nộp theo thông tin sinh viên xác nhận; không còn placeholder.
2. **PDF/DOCX:** đã xuất `docs/report.pdf` (44 trang, 7 hình) bằng Chrome headless từ `docs/report.html`; chưa tạo DOCX vì không có converter tin cậy (không có pandoc/Word/LibreOffice). PDF là bản nộp chính.
3. **Screenshot:** không tạo ảnh chụp giả; dùng log/JSON/PNG thật và hướng dẫn cách chụp lại.
4. **Big Data:** chỉ tuyên bố Volume/Variety/Veracity; không tuyên bố Velocity, streaming, cluster hoặc khả năng mở rộng ngang.
5. **Độ tin cậy thống kê:** 100k có 3 repeat, 500k có 2 repeat, 1M chỉ 1 repeat; phải nêu rõ.
6. **Outlier:** generation 500k có outlier 801,967 s; phải giữ và giải thích, không loại bỏ.
7. **Lỗi tạm thời:** smoke 2k đầu tiên lỗi `FileNotFoundException` trên `temp_shuffle_*`; đã chạy lại PASS và lưu failure.
8. **Phạm vi:** không có dashboard, API, ML, Kafka, HDFS cluster; không mô tả các phần này như đã triển khai.
9. **Dữ liệu:** dữ liệu mô phỏng, không phải giao dịch thật; không có PII thật.
10. **Tái lập:** README có lệnh; audit cuối đã chạy lại pytest (`30 passed in 368.73s`) nhưng chưa chạy lại toàn bộ chuỗi trong venv sạch. Đây là kiểm chứng bổ sung, không phải lỗi code đã biết.

## 7. Kết luận checklist

Sản phẩm có đủ mã nguồn, dữ liệu sinh lại được, log, quality/verification report, benchmark và biểu đồ. Task 5 đã tạo `docs/report.md`, `docs/report.pdf` (44 trang), `docs/report.html`, `docs/report-evidence.md`, sơ đồ PNG, phụ lục phân công/AI và checklist đối chiếu. Task 6 đã audit cuối và tạo `docs/final-audit.md`, `docs/submission-checklist.md`. Finalization đã điền thông tin cá nhân/AI, xuất lại PDF (44 trang, 7 hình, 0 placeholder) và tạo ZIP cuối 85 file; kết luận **READY**, không có FAIL kỹ thuật. Sinh viên vẫn phải tự xác nhận hiểu bài; chạy lại từ venv sạch là kiểm chứng bổ sung. Các giới hạn về local mode, dữ liệu mô phỏng, số repeat, outlier 500k, smoke failure và việc không có DOCX phải được nêu rõ, không che giấu.

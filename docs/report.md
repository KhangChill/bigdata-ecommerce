# BÁO CÁO ĐỒ ÁN HỌC PHẦN

## NHẬP MÔN DỮ LIỆU LỚN

**Tên đề tài:** Xây dựng quy trình xử lý và tổng hợp dữ liệu giao dịch thương mại điện tử bằng Apache Spark

| Hạng mục | Thông tin |
|---|---|
| Học phần | Nhập môn Dữ liệu lớn |
| Lớp | DCT123C5 |
| Sinh viên thực hiện | Chiêu Bảo Khang |
| Mã số sinh viên | 3123411139 |
| Giảng viên hướng dẫn | Vũ Ngọc Thanh Sang |
| Hình thức | Đồ án cá nhân (01 thành viên) |
| Ngày hoàn thành | 25/11/2026 |

**Bảng phân công thực hiện**

| Thành viên | MSSV | Vai trò | Nội dung phụ trách |
|---|---|---|---|
| Chiêu Bảo Khang | 3123411139 | Thành viên duy nhất | Thiết kế, cài đặt, kiểm thử, đo hiệu năng, viết báo cáo và chuẩn bị minh chứng |

**Tuyên bố trung thực học thuật**

Em cam kết báo cáo được viết dựa trên mã nguồn, log, báo cáo chất lượng, kết quả benchmark và các tệp dữ liệu thực tế của project. Các số liệu định lượng trong báo cáo được lấy từ artifact tương ứng, không được tạo bằng tay hoặc suy đoán. Các phần có sử dụng công cụ AI hỗ trợ được khai báo tại Phụ lục D. Em chịu trách nhiệm đọc, kiểm tra, chạy lại và giải thích được toàn bộ nội dung trước khi nộp.

---

## MỤC LỤC

| STT | Nội dung |
|---:|---|
| 1 | Giới thiệu |
| 2 | Cơ sở lý thuyết và công nghệ liên quan |
| 3 | Dữ liệu và yêu cầu |
| 4 | Thiết kế hệ thống |
| 5 | Cài đặt và triển khai |
| 6 | Thực nghiệm và đánh giá |
| 7 | Kết quả demo |
| 8 | Thảo luận |
| 9 | Kết luận |
|  | Tài liệu tham khảo |
|  | Phụ lục A. Hướng dẫn tái lập |
|  | Phụ lục B. Schema dữ liệu nguồn |
|  | Phụ lục C. Data contract và ví dụ đầu ra |
|  | Phụ lục D. Khai báo sử dụng công cụ AI |
|  | Phụ lục E. Bảng phân công và đóng góp |

## DANH MỤC TỪ VIẾT TẮT

| Từ viết tắt | Diễn giải |
|---|---|
| AQE | Adaptive Query Execution |
| CSV | Comma-Separated Values |
| ERD | Entity Relationship Diagram |
| FK | Foreign Key |
| JSON | JavaScript Object Notation |
| KPI | Key Performance Indicator |
| PII | Personally Identifiable Information |
| PySpark | Python API của Apache Spark |
| RAM | Random Access Memory |
| Spark SQL | Module xử lý dữ liệu có cấu trúc của Spark |
| UTC | Coordinated Universal Time |
| VND | Việt Nam Đồng |

## DANH MỤC HÌNH VẼ

- Hình 3.1. ERD của bốn bảng dữ liệu nguồn.
- Hình 4.1. Kiến trúc tổng thể của pipeline.
- Hình 4.2. Luồng dữ liệu chi tiết từ raw đến output và đối soát.
- Hình 6.1. Thời gian xử lý theo quy mô đơn hàng.
- Hình 6.2. Throughput xử lý theo quy mô đơn hàng.
- Hình 6.3. Phân rã thời gian xử lý theo pha.
- Hình 6.4. So sánh số shuffle partition ở mức 100.000 đơn.

## DANH MỤC BẢNG BIỂU

- Bảng 3.1. Schema bảng `customers`.
- Bảng 3.2. Schema bảng `products`.
- Bảng 3.3. Schema bảng `orders`.
- Bảng 3.4. Schema bảng `order_items`.
- Bảng 3.5. Quy mô dữ liệu raw thực tế.
- Bảng 3.6. Data contract của các đầu ra chính.
- Bảng 4.1. Lựa chọn công nghệ và lý do.
- Bảng 5.1. Môi trường chạy đã kiểm chứng.
- Bảng 5.2. Cấu trúc module mã nguồn.
- Bảng 5.3. Phân bố 30 kiểm thử tự động.
- Bảng 6.1. Kết quả hiệu năng theo quy mô.
- Bảng 6.2. Kích thước đầu ra và chất lượng.
- Bảng 6.3. Số dòng raw, số dòng bị loại và số dòng fact.
- Bảng 6.4. Thời gian trung vị theo pha.
- Bảng 6.5. Sweep shuffle partition ở 100.000 đơn.
- Bảng 7.1. Ví dụ một dòng fact thực tế.
- Bảng 7.2. Mười lăm kiểm tra đối soát.
- Bảng 9.1. Đối chiếu mục tiêu và kết quả.

---

## TÓM TẮT

Đồ án xây dựng một quy trình xử lý dữ liệu giao dịch thương mại điện tử theo lô bằng Apache Spark 4.3.0 và PySpark, tập trung vào giai đoạn Storage → Processing. Dữ liệu đầu vào gồm bốn bảng `customers`, `products`, `orders` và `order_items` ở định dạng CSV và JSON Lines, được sinh có kiểm soát với các lỗi về null, trùng khóa, khóa ngoại mồ côi, giá trị không hợp lệ, timestamp sai và JSON hỏng. Pipeline đọc dữ liệu bằng schema tường minh, chuẩn hóa và làm sạch, cách ly bản ghi lỗi, kiểm tra khóa ngoại, loại trùng theo khóa chính, JOIN, tính các trường doanh thu và tổng hợp thành các bảng `fact_order_lines`, `daily_sales`, `monthly_category_sales`. Kết quả được ghi dạng Parquet, fact phân vùng theo `order_month`, kèm báo cáo chất lượng, báo cáo đối soát và quarantine. Thực nghiệm trên 100.000, 500.000 và 1.000.000 đơn cho thấy pipeline chạy thành công với 15/15 kiểm tra đối soát, tỷ lệ loại 7,30–7,44% và thời gian xử lý trung vị lần lượt 45,3 s, 102,0 s và 169,3 s (1M: một lần đo) trên máy local 8 CPU. Bộ 30 kiểm thử tự động đều đạt. Báo cáo cũng nêu rõ giới hạn: dữ liệu mô phỏng, xử lý theo lô, chạy local, không có dashboard/API/streaming và chưa đại diện cho cụm phân tán.

**Từ khóa:** Apache Spark, PySpark, xử lý dữ liệu lớn, chất lượng dữ liệu, Parquet, thương mại điện tử, batch processing.

---

## CHƯƠNG 1. GIỚI THIỆU

### 1.1. Bối cảnh

Các hệ thống thương mại điện tử phát sinh dữ liệu giao dịch từ nhiều nguồn: thông tin khách hàng, danh mục sản phẩm, đơn hàng và từng dòng hàng trong đơn. Dữ liệu này thường có khối lượng lớn, nhiều định dạng, thiếu nhất quán và có lỗi do nhập liệu, đồng bộ hoặc truyền tệp. Nếu chỉ xử lý bằng công cụ truyền thống trên một tệp, việc kiểm tra chất lượng, JOIN nhiều bảng, tính doanh thu và tổng hợp theo ngày/tháng sẽ khó bảo đảm tính tái lập và khó mở rộng khi quy mô tăng.

Apache Spark là một engine xử lý dữ liệu phân tán, cung cấp DataFrame API, Spark SQL, khả năng thực thi song song và tối ưu hóa truy vấn. Spark phù hợp với bài toán biến đổi dữ liệu theo lô, đặc biệt khi dữ liệu đầu vào gồm nhiều bảng và cần nhiều bước làm sạch, JOIN, tổng hợp trước khi phục vụ phân tích [1], [6]. Trong phạm vi đồ án, Spark được dùng ở chế độ `local[*]` trên một máy Windows, không phải một cụm phân tán nhiều node.

### 1.2. Bài toán và câu hỏi kỹ thuật

Bài toán của đồ án là xây dựng một quy trình xử lý dữ liệu giao dịch thương mại điện tử từ dữ liệu thô đến dữ liệu đã làm sạch, đã tổng hợp và có thể kiểm chứng. Đầu vào là bốn bảng raw; đầu ra là bảng fact ở mức dòng hàng, hai bảng tổng hợp theo ngày và theo tháng/ngành hàng, cùng vùng quarantine cho bản ghi lỗi và các báo cáo chất lượng.

Các câu hỏi kỹ thuật chính:

1. Làm thế nào đọc dữ liệu CSV/JSON an toàn mà không phụ thuộc vào suy luận kiểu dữ liệu tự động?
2. Làm thế nào phát hiện, phân loại và cách ly bản ghi lỗi mà không làm dừng toàn bộ job?
3. Làm thế nào loại trùng theo khóa chính và kiểm tra khóa ngoại trước khi JOIN?
4. Làm thế nào tính đúng doanh thu khi chỉ một số trạng thái đơn hàng được tính?
5. Làm thế nào lưu dữ liệu đầu ra hiệu quả và đối soát được sau khi ghi?
6. Làm thế nào đo hiệu năng theo nhiều quy mô và giải thích kết quả một cách trung thực?

### 1.3. Mục tiêu

Mục tiêu của đồ án:

- Xây dựng pipeline batch bằng PySpark, chạy end-to-end từ raw đến processed/analytics.
- Thiết kế schema tường minh và quy trình làm sạch có thể giải thích, có quarantine.
- Kiểm tra khóa ngoại, loại trùng, tính trường dẫn xuất và tổng hợp KPI.
- Ghi kết quả dạng Parquet, phân vùng hợp lý, kèm báo cáo chất lượng và đối soát.
- Kiểm thử tự động các quy tắc quan trọng và chạy benchmark 100k/500k/1M đơn.
- Viết báo cáo có số liệu truy vết được, nêu rõ giới hạn của môi trường local.

### 1.4. Phạm vi và ranh giới

Đồ án tập trung vào giai đoạn **Storage → Processing**:

- **Bắt đầu:** dữ liệu raw đã tồn tại trong `data/raw` (hoặc thư mục raw của từng run benchmark), gồm bốn bảng và tệp manifest.
- **Kết thúc:** dữ liệu đã làm sạch trong `data/processed`, dữ liệu tổng hợp trong `data/analytics`, bản ghi lỗi trong `data/quarantine` và các báo cáo trong `data/quality`.
- **Quan hệ với giai đoạn trước:** không thực hiện thu thập dữ liệu từ hệ thống thật, không dùng Kafka; dữ liệu được sinh mô phỏng và ghi thành tệp.
- **Quan hệ với giai đoạn sau:** đầu ra Parquet có thể được dùng cho Analytics/Presentation hoặc dashboard, nhưng đồ án không triển khai dashboard/API.

Các phần **không nằm trong phạm vi**: streaming, cụm Hadoop/HDFS, Docker/Kubernetes, mô hình machine learning, dữ liệu thương mại điện tử thật và giao diện người dùng.

### 1.5. Đóng góp chính

- Pipeline PySpark có cấu trúc module, schema tường minh, quarantine và quality gate.
- Quy tắc doanh thu rõ ràng: fact giữ mọi trạng thái hợp lệ, nhưng chỉ `PAID`, `SHIPPED`, `DELIVERED` được tính vào KPI.
- Bộ 30 kiểm thử tự động, gồm 2 kiểm thử pipeline end-to-end.
- Benchmark thật ở 100k, 500k và 1M đơn, kèm log, CSV/JSON, biểu đồ và phân tích outlier.
- Bộ tài liệu kiến trúc, đối chiếu yêu cầu, benchmark và minh chứng để tái lập.

### 1.6. Cấu trúc báo cáo

Báo cáo gồm 9 chương. Chương 1 giới thiệu bài toán và phạm vi. Chương 2 trình bày cơ sở lý thuyết và công nghệ. Chương 3 mô tả dữ liệu, schema và yêu cầu. Chương 4 trình bày thiết kế kiến trúc, luồng dữ liệu và các quyết định kỹ thuật. Chương 5 mô tả cài đặt, môi trường, kiểm thử và cách chạy. Chương 6 trình bày thực nghiệm và đánh giá. Chương 7 trình bày kết quả demo. Chương 8 thảo luận điểm mạnh, hạn chế và bài học. Chương 9 kết luận. Phần cuối là tài liệu tham khảo và các phụ lục.

---

## CHƯƠNG 2. CƠ SỞ LÝ THUYẾT VÀ CÔNG NGHỆ LIÊN QUAN

### 2.1. Dữ liệu lớn và các đặc trưng liên quan

Dữ liệu lớn thường được mô tả bằng các đặc trưng như Volume, Variety, Velocity, Veracity và Value. Trong phạm vi đồ án, ba đặc trưng được thể hiện rõ nhất là:

- **Volume:** dữ liệu thử nghiệm có hàng trăm nghìn đến hàng triệu đơn, với hàng triệu dòng fact và dung lượng raw từ 45,7 MB đến 456,7 MB. Đây chưa phải quy mô petabyte, nhưng đủ để cho thấy xử lý thủ công trên tệp đơn lẻ không còn phù hợp.
- **Variety:** dữ liệu đến từ bốn bảng, hai định dạng (CSV và JSON Lines), nhiều kiểu trường (khóa, thời gian, số tiền, phân loại) và có quan hệ khóa ngoại.
- **Veracity:** dữ liệu được sinh có chủ đích lỗi: null, trùng khóa, orphan, giá trị ngoài miền, timestamp sai và JSON hỏng. Tỷ lệ loại thực tế khoảng 7,30–7,44%.

Đồ án **không tuyên bố** đặc trưng Velocity hoặc xử lý streaming. Dữ liệu được sinh theo lô, thời gian sinh được đo riêng và không đại diện cho tốc độ phát sinh giao dịch thời gian thực. Đây là giới hạn cần nêu rõ để tránh mô tả sai bản chất hệ thống.

### 2.2. Apache Spark và PySpark

Apache Spark là engine xử lý dữ liệu phân tán, hỗ trợ batch, SQL, streaming và machine learning. Trong đồ án, Spark được dùng chủ yếu qua DataFrame API và Spark SQL. Một chương trình Spark gồm driver tạo `SparkSession`, chia dữ liệu thành các partition và thực thi các phép biến đổi song song trên các executor. Trên môi trường local, driver và executor chạy trong cùng tiến trình/máy, nhưng mô hình lập trình vẫn giữ các khái niệm partition, shuffle và lazy evaluation [1], [2].

PySpark là API Python của Spark, cho phép viết pipeline bằng Python và tận dụng các hàm `pyspark.sql.functions`. PySpark phù hợp với đồ án vì mã nguồn dễ đọc, dễ kiểm thử và tích hợp với hệ sinh thái Python [2].

### 2.3. DataFrame, lazy evaluation và shuffle

DataFrame là tập dữ liệu có schema, được biểu diễn theo dạng bảng và tối ưu hóa bởi Catalyst optimizer. Các phép biến đổi như `select`, `filter`, `withColumn`, `join`, `groupBy` là lazy: Spark ghi nhận kế hoạch thực thi nhưng chưa chạy ngay. Khi gặp action như `count`, `show`, `write`, Spark mới thực thi.

Các phép JOIN và `groupBy` thường gây shuffle, tức là trao đổi dữ liệu giữa các partition. Shuffle là một trong những chi phí lớn nhất của pipeline. Đồ án dùng `spark.sql.shuffle.partitions=16`, bật Adaptive Query Execution (AQE) và thử nghiệm 8/16/32 partition ở mức 100k để kiểm tra ảnh hưởng [1], [3].

### 2.4. Spark SQL và xử lý dữ liệu có cấu trúc

Spark SQL cung cấp cách biểu diễn truy vấn trên dữ liệu có cấu trúc, bao gồm DataFrame API và cú pháp SQL. Trong đồ án, DataFrame API được ưu tiên vì dễ kiểm soát schema, dễ viết kiểm thử và hạn chế lỗi chuỗi SQL động. Các phép toán quan trọng gồm `join`, `filter`, `groupBy`, `agg`, `window`, `cast` và `partitionBy` [3].

### 2.5. Parquet và nén Snappy

Parquet là định dạng lưu trữ dạng cột, phù hợp cho phân tích vì chỉ đọc các cột cần thiết, hỗ trợ schema và nén tốt. Trong đồ án, các bảng đầu ra được ghi bằng Parquet với nén Snappy. Fact được phân vùng theo `order_month` để giảm dữ liệu quét khi truy vấn theo tháng. Hai bảng tổng hợp nhỏ được ghi với `coalesce(1)` để tránh quá nhiều tệp nhỏ [4].

### 2.6. Mô hình data lake cục bộ thu nhỏ

Đồ án mô phỏng một data lake cục bộ với các vùng:

- `data/raw`: dữ liệu nguồn CSV/JSON và manifest.
- `data/processed`: bảng fact đã làm sạch.
- `data/analytics`: bảng tổng hợp phục vụ phân tích.
- `data/quarantine`: bản ghi lỗi, giữ payload gốc và lý do loại.
- `data/quality`: báo cáo chất lượng, đối soát và manifest của run.

Cách tổ chức này giúp tách dữ liệu nguồn, dữ liệu đã xử lý và dữ liệu lỗi; đồng thời hỗ trợ truy vết và tái chạy. Đây không phải data lake phân tán đầy đủ và không dùng HDFS. Cách tách vùng dữ liệu và kiểm soát luồng biến đổi theo hướng data-intensive cũng được thảo luận trong [7].

### 2.7. Công cụ hỗ trợ

- **Python 3.13.14:** ngôn ngữ cài đặt generator, pipeline, benchmark và test [5].
- **pytest:** chạy kiểm thử tự động, có marker `integration` cho test end-to-end [8].
- **matplotlib:** vẽ biểu đồ hiệu năng từ summary JSON.
- **Hadoop winutils 3.3.6:** thành phần hỗ trợ tương thích Hadoop trên Windows; đây là binary cộng đồng, không phải thành phần chính thức của Spark [9].
- **PowerShell 5.1:** shell chạy lệnh trên Windows.

### 2.8. Kết chương

Chương này đã trình bày các khái niệm nền tảng được sử dụng trực tiếp: Spark/DataFrame, lazy evaluation, shuffle, Parquet và mô hình lưu trữ theo vùng. Chương tiếp theo mô tả dữ liệu cụ thể, schema và yêu cầu của hệ thống.

---

## CHƯƠNG 3. DỮ LIỆU VÀ YÊU CẦU

### 3.1. Bài toán dữ liệu và đặc trưng Big Data

Dữ liệu mô phỏng mô hình bán hàng thương mại điện tử. Mỗi đơn hàng thuộc một khách hàng, gồm một hoặc nhiều dòng hàng; mỗi dòng hàng tham chiếu một sản phẩm. Dữ liệu có quan hệ khóa ngoại:

- `orders.customer_id` → `customers.customer_id`
- `order_items.order_id` → `orders.order_id`
- `order_items.product_id` → `products.product_id`

Bài toán yêu cầu JOIN ba bảng dimension (`customers`, `products`, `orders`) với bảng fact (`order_items`) để tạo bảng fact ở mức dòng hàng, sau đó tổng hợp doanh thu theo ngày và theo tháng/ngành hàng. Dữ liệu đầu vào có lỗi được sinh có kiểm soát, nên chất lượng dữ liệu là một phần trọng tâm, không chỉ là bước phụ.

### 3.2. Nguồn dữ liệu và cách thu thập

Dữ liệu được sinh bằng module `ecom_pipeline.generator`, không lấy từ hệ thống thật. Generator dùng seed mặc định `42`, dải ngày `2023-01-01` đến `2025-12-31`, số item mỗi đơn từ 1 đến 4. Tỷ lệ lỗi mặc định:

| Loại lỗi | Tỷ lệ |
|---|---:|
| Null | 1% |
| Duplicate | 1% |
| Orphan | 0,5% |
| Invalid value | 0,5% |
| Invalid timestamp | 0,5% |
| Corrupt JSON | 0,2% |

Generator ghi bốn bảng và tệp `_manifest.json` mô tả cấu hình, số dòng, dung lượng, seed và tỷ lệ lỗi. Dữ liệu được sinh theo lô; không có luồng sự kiện thời gian thực. Thời gian sinh lô được đo riêng trong benchmark để không trộn với thời gian xử lý.

### 3.3. Mô hình dữ liệu nguồn

![Hình 3.1. ERD của bốn bảng dữ liệu nguồn](report/assets/erd.png)

*Hình 3.1. ERD của bốn bảng dữ liệu nguồn.*

#### Bảng 3.1. Schema bảng `customers`

| Trường | Kiểu raw | Kiểu sau làm sạch | Ý nghĩa |
|---|---|---|---|
| `customer_id` | String | String | Khóa chính |
| `full_name` | String | String | Họ tên khách hàng |
| `email` | String | String | Email, chuẩn hóa chữ thường |
| `city` | String | String | Thành phố |
| `country` | String | String | Quốc gia |
| `signup_date` | String | Date | Ngày đăng ký |
| `segment` | String | String | Phân khúc: `NEW`, `REGULAR`, `VIP` |
| `ingested_at` | String | Timestamp | Thời điểm ghi nhận |

#### Bảng 3.2. Schema bảng `products`

| Trường | Kiểu raw | Kiểu sau làm sạch | Ý nghĩa |
|---|---|---|---|
| `product_id` | String | String | Khóa chính |
| `product_name` | String | String | Tên sản phẩm |
| `category` | String | String | Ngành hàng |
| `brand` | String | String | Thương hiệu |
| `unit_price` | String | Decimal(18,2) | Giá niêm yết |
| `active` | String | Boolean | Trạng thái kinh doanh |
| `ingested_at` | String | Timestamp | Thời điểm ghi nhận |

#### Bảng 3.3. Schema bảng `orders`

| Trường | Kiểu raw | Kiểu sau làm sạch | Ý nghĩa |
|---|---|---|---|
| `order_id` | String | String | Khóa chính |
| `customer_id` | String | String | Khóa ngoại tới `customers` |
| `order_ts` | String | Timestamp | Thời điểm đặt hàng |
| `status` | String | String | `PLACED`, `PAID`, `SHIPPED`, `DELIVERED`, `CANCELLED`, `RETURNED` |
| `payment_method` | String | String | `COD`, `CREDIT_CARD`, `E_WALLET`, `BANK_TRANSFER` |
| `channel` | String | String | `WEB`, `MOBILE_APP`, `MARKETPLACE` |
| `shipping_city` | String | String | Thành phố giao hàng |
| `currency` | String | String | Chỉ chấp nhận `VND` |
| `ingested_at` | String | Timestamp | Thời điểm ghi nhận |

#### Bảng 3.4. Schema bảng `order_items`

| Trường | Kiểu raw | Kiểu sau làm sạch | Ý nghĩa |
|---|---|---|---|
| `item_id` | String | String | Khóa chính |
| `order_id` | String | String | Khóa ngoại tới `orders` |
| `product_id` | String | String | Khóa ngoại tới `products` |
| `quantity` | String | Integer | Số lượng, 1–100 |
| `unit_price` | String | Decimal(18,2) | Giá bán tại thời điểm mua |
| `discount_pct` | String | Decimal(5,4) | Tỷ lệ giảm giá, 0–0,9 |
| `ingested_at` | String | Timestamp | Thời điểm ghi nhận |

Tất cả trường raw được khai báo `StringType` trong `schemas.py`, kèm cột `_corrupt_record`. Cách làm này tránh việc Spark tự suy luận kiểu dữ liệu và giúp phát hiện lỗi ép kiểu một cách tường minh. Sau khi làm sạch, dữ liệu mới được ép sang kiểu số, ngày, thời gian và boolean.

**Ví dụ bản ghi raw thực tế:**

```text
customer_id,full_name,email,city,country,signup_date,segment,ingested_at
CUS00000001,Vo Van Ha,ha.vo1@example.com,Da Nang,Vietnam,2021-07-10,REGULAR,2021-08-01T00:58:16
```

```json
{"order_id": "ORD0000000001", "customer_id": "CUS00000048", "order_ts": "2024-11-23T11:42:24", "status": "SHIPPED", "payment_method": "CREDIT_CARD", "channel": "WEB", "shipping_city": "Can Tho", "currency": "VND", "ingested_at": "2024-11-23T14:57:20"}
```

```text
item_id,order_id,product_id,quantity,unit_price,discount_pct,ingested_at
ITM000000000001,ORD0000000001,PRD00000049,1,1747158.57,0.2000,2024-11-25T03:00:35
```

### 3.4. Quy mô dữ liệu thực tế

Bảng 3.5 tổng hợp số dòng raw thực tế từ manifest của các run benchmark chính. Số dòng orders lớn hơn số đơn yêu cầu vì generator có chèn bản ghi lỗi/trùng; số dòng order_items cũng lớn hơn số item cơ sở.

#### Bảng 3.5. Quy mô dữ liệu raw thực tế

| Đơn hàng | Customers | Products | Orders | Order items | Tổng dòng raw |
|---:|---:|---:|---:|---:|---:|
| 100.000 | 12.638 | 1.010 | 101.014 | 252.516 | 367.178 |
| 500.000 | 63.212 | 5.041 | 504.946 | 1.264.611 | 1.837.810 |
| 1.000.000 | 126.234 | 5.051 | 1.009.887 | 2.526.932 | 3.668.104 |

Dung lượng raw tương ứng khoảng 45,7 MB, 228,6 MB và 456,7 MB. Đây là quy mô vừa, phù hợp để kiểm chứng pipeline trên một máy; báo cáo không tuyên bố đây là dữ liệu production.

### 3.5. Data contract đầu ra

Đầu ra chính gồm:

- `fact_order_lines`: bảng fact ở mức một dòng hàng, mỗi `item_id` là duy nhất.
- `daily_sales`: tổng hợp theo `order_date`, chỉ gồm đơn doanh thu.
- `monthly_category_sales`: tổng hợp theo `order_month` và `category`, chỉ gồm đơn doanh thu.
- `quarantine`: bản ghi lỗi theo bảng, giữ payload gốc và lý do loại.
- `quality_report.json`: số dòng, lý do loại, orphan, quality gate, timings, kích thước output.
- `verification_report.json`: kết quả 15 kiểm tra đối soát.
- `run_manifest.json`: cấu hình run, môi trường, nguồn, thời gian.

#### Bảng 3.6. Data contract của các đầu ra chính

| Đầu ra | Grain | Trường chính | Định dạng |
|---|---|---|---|
| `fact_order_lines` | 1 dòng / `item_id` | Khóa, thời gian, trạng thái, dimension, số lượng, giá, giảm giá, gross/discount/net, cờ doanh thu | Parquet, partition `order_month` |
| `daily_sales` | 1 dòng / `order_date` | `total_orders`, `units_sold`, `gross_revenue`, `discount_amount`, `net_revenue`, `avg_order_value` | Parquet |
| `monthly_category_sales` | 1 dòng / (`order_month`, `category`) | `total_orders`, `units_sold`, `gross_revenue`, `discount_amount`, `net_revenue` | Parquet |
| `quarantine` | 1 dòng / bản ghi lỗi | `table`, `reject_reason`, `record_key`, `raw_record`, `rejected_at` | Parquet |
| `quality_report` | 1 tệp / run | Chất lượng, orphan, quality gate, timings, output | JSON |
| `verification_report` | 1 tệp / run | 15 check và trạng thái PASS/FAIL | JSON |

Quy tắc doanh thu:

- Fact giữ mọi dòng có trạng thái hợp lệ, kể cả `PLACED`, `CANCELLED`, `RETURNED`.
- Cờ `is_revenue_sale = true` chỉ cho `PAID`, `SHIPPED`, `DELIVERED`.
- Các bảng `daily_sales` và `monthly_category_sales` lọc `is_revenue_sale = true`.
- Công thức:
  - `gross_amount = quantity × unit_price`
  - `discount_amount = gross_amount × discount_pct`
  - `net_amount = gross_amount − discount_amount`

Các giá trị tiền được làm tròn 2 chữ số thập phân và lưu bằng `DecimalType`.

### 3.6. Yêu cầu chức năng và phi chức năng

**Chức năng:**

1. Đọc bốn bảng raw với schema tường minh.
2. Chuẩn hóa, kiểm tra miền giá trị, ép kiểu và loại bản ghi lỗi.
3. Dedup theo khóa chính, giữ bản ghi mới nhất.
4. Kiểm tra orphan/FK trước khi JOIN.
5. JOIN và tạo `fact_order_lines`.
6. Tính gross/discount/net và cờ doanh thu.
7. Tổng hợp `daily_sales` và `monthly_category_sales`.
8. Ghi Parquet, quarantine và báo cáo.
9. Đọc lại, đối soát và trả exit code phù hợp.
10. Cung cấp log, manifest và benchmark.

**Phi chức năng:**

- Tái lập: seed cố định, cấu hình rõ, lệnh chạy trong README.
- Truy vết: mỗi run có manifest, log và báo cáo riêng.
- Cô lập lỗi: bản ghi lỗi vào quarantine, không dừng job.
- Hiệu năng: chạy được 1M đơn trên máy local 8 CPU/32 GB.
- An toàn dữ liệu: dữ liệu mô phỏng, không có PII thật.
- Khả năng kiểm thử: các quy tắc chính có test tự động.

### 3.7. Kết chương

Chương này đã mô tả nguồn dữ liệu, schema, quy mô, data contract và yêu cầu. Chương 4 trình bày thiết kế hệ thống để đáp ứng các yêu cầu đó.

---

## CHƯƠNG 4. THIẾT KẾ HỆ THỐNG

### 4.1. Kiến trúc tổng thể

![Hình 4.1. Kiến trúc tổng thể của pipeline](report/assets/architecture.png)

*Hình 4.1. Kiến trúc tổng thể của pipeline.*

Kiến trúc gồm các thành phần:

- **Raw zone:** bốn bảng CSV/JSON và manifest.
- **Ingestion:** đọc bằng PySpark với schema tường minh, thêm `_source_file`.
- **Cleaning/Validation:** chuẩn hóa, ép kiểu, kiểm tra miền, dedup, tạo quarantine.
- **Reference validation:** kiểm tra orphan/FK bằng `left_anti`/`left_semi`.
- **Transformation:** JOIN, tính gross/discount/net, `is_revenue_sale`.
- **Aggregation:** `daily_sales`, `monthly_category_sales`.
- **Serving/Storage:** Parquet + Snappy, fact partition theo `order_month`.
- **Verification/Reporting:** đọc lại, 15 check, quality/verification/manifest.
- **Benchmark:** generator + pipeline + summary + charts.

Ranh giới hệ thống là batch trên filesystem cục bộ. Không có message queue, không có cluster, không có API/dashboard.

### 4.2. Luồng dữ liệu

![Hình 4.2. Luồng dữ liệu chi tiết từ raw đến output và đối soát](report/assets/data_flow.png)

*Hình 4.2. Luồng dữ liệu chi tiết từ raw đến output và đối soát.*

Luồng xử lý:

1. Generator ghi bốn bảng raw và `_manifest.json`.
2. Pipeline audit số dòng raw và kiểm tra dung lượng đĩa.
3. Đọc từng bảng bằng schema `StringType`, `PERMISSIVE`, `_corrupt_record`.
4. Làm sạch, chuẩn hóa, kiểm tra miền, gán lý do lỗi ưu tiên đầu tiên.
5. Dedup theo khóa chính, giữ `ingested_at` mới nhất; hòa giải bằng `_source_file`.
6. Ghi quarantine cho bản ghi lỗi và bản ghi trùng.
7. Kiểm tra orphan: orders thiếu customer, order_items thiếu order/product.
8. JOIN các bảng đã hợp lệ, tạo fact.
9. Tính gross/discount/net và `is_revenue_sale`.
10. Tổng hợp daily/monthly từ các dòng doanh thu.
11. Ghi fact (partition `order_month`), analytics (`coalesce(1)`), quarantine.
12. Đọc lại, chạy 15 check, ghi quality/verification/manifest.
13. Tính quality gate và trả exit code.

### 4.3. Lựa chọn công nghệ

#### Bảng 4.1. Lựa chọn công nghệ và lý do

| Công nghệ | Vai trò | Lý do chọn | Vị trí trong kiến trúc |
|---|---|---|---|
| Apache Spark 4.3.0 | Engine xử lý batch | DataFrame/SQL, xử lý song song, phù hợp nhiều bảng và JOIN | Ingestion → Processing → Aggregation |
| PySpark | API Python | Dễ đọc, dễ test, tích hợp generator/benchmark | Toàn bộ pipeline |
| Spark SQL/DataFrame | Biến đổi dữ liệu | Schema rõ, tối ưu hóa, hạn chế SQL động | Cleaning, JOIN, aggregate |
| Parquet + Snappy | Lưu trữ đầu ra | Dạng cột, nén tốt, schema, predicate pushdown | Processed/Analytics |
| CSV | Dữ liệu dimension/order_items | Đơn giản, dễ kiểm tra bằng mắt | Raw |
| JSON Lines | Dữ liệu orders | Hỗ trợ bản ghi lồng/không đồng nhất, dễ mô phỏng corrupt | Raw |
| Python 3.13.14 | Ngôn ngữ | Ổn định với PySpark 4.3.0 trong môi trường đã kiểm chứng | Generator, pipeline, test |
| pytest | Kiểm thử | Fixture, marker, dễ chạy theo nhóm | Test |
| matplotlib | Biểu đồ | Sinh PNG từ JSON summary | Benchmark |
| PowerShell 5.1 | Shell | Có sẵn trên Windows 11 | Vận hành |
| Hadoop winutils 3.3.6 | Tương thích Windows | Hỗ trợ Hadoop client trên Windows | Môi trường Spark |

Không chọn các công nghệ ngoài phạm vi như Kafka, HDFS cluster, Docker/Kubernetes vì bài toán là batch trên một máy và mục tiêu là hiểu quy trình xử lý, không phải vận hành hạ tầng phân tán.

### 4.4. Thiết kế schema và data contract

Raw schema dùng `StringType` cho mọi trường, thêm `_corrupt_record` và `_source_file`. Việc giữ raw dạng chuỗi giúp:

- Không mất dữ liệu gốc khi một trường không ép kiểu được.
- Phân biệt lỗi do null/blank, sai định dạng, ngoài miền.
- Ghi quarantine với payload gốc để điều tra.

Sau làm sạch, schema được chuẩn hóa:

- Khóa và dimension: `StringType`.
- Thời gian: `TimestampType`; ngày: `DateType`.
- Tiền: `DecimalType(18,2)` ở cleaning, `DecimalType(20,2)` ở fact.
- Số lượng: `IntegerType`.
- Giảm giá: `DecimalType(5,4)`.
- Cờ doanh thu: `BooleanType`.

Fact có 26 cột khi đọc từ Parquet (bao gồm `order_month` do partition). Mỗi `item_id` là duy nhất sau dedup và JOIN.

### 4.5. Thiết kế xử lý chất lượng

Mỗi bản ghi lỗi được gán **lý do ưu tiên đầu tiên** theo thứ tự kiểm tra. Các lý do chính:

- `corrupt_record`: JSON không parse được.
- `invalid_cast`: không ép kiểu được ngày/giờ/số/boolean.
- `null_primary_key`: khóa chính null hoặc blank.
- `invalid_timestamp`: ngoài khoảng thời gian hợp lệ.
- `invalid_price`, `invalid_quantity`, `invalid_discount`: ngoài miền.
- `invalid_status`, `invalid_payment_method`, `invalid_channel`, `invalid_currency`, `invalid_segment`, `invalid_dimension`.
- `orphan_customer`, `orphan_order`, `orphan_product`.
- `duplicate_primary_key`.

Quarantine có schema:

| Trường | Ý nghĩa |
|---|---|
| `table` | Bảng nguồn |
| `reject_reason` | Lý do loại |
| `record_key` | Khóa bản ghi (nếu có) |
| `raw_record` | Payload gốc dạng JSON |
| `rejected_at` | Thời điểm loại |

Quality gate mặc định: tỷ lệ loại ≤ 20%. Nếu vượt ngưỡng, pipeline trả exit code thất bại dù verification có thể vẫn chạy. Ngưỡng này được chọn để phát hiện bất thường dữ liệu, không dùng để che giấu lỗi.

### 4.6. Thiết kế JOIN và tổng hợp

Sau khi làm sạch:

1. `orders` được lọc theo customer tồn tại (`left_semi`), orphan được ghi riêng.
2. `order_items` được lọc theo order tồn tại, sau đó theo product tồn tại.
3. JOIN `items → orders → customers → products` bằng `inner join`.
4. Fact được tạo với grain `item_id`.

Công thức:

```text
gross_amount    = quantity × unit_price
discount_amount = gross_amount × discount_pct
net_amount      = gross_amount − discount_amount
is_revenue_sale = status ∈ {PAID, SHIPPED, DELIVERED}
```

Daily:

```text
total_orders   = count(distinct order_id) trên các dòng doanh thu
units_sold     = sum(quantity)
gross_revenue  = sum(gross_amount)
discount_amount= sum(discount_amount)
net_revenue    = sum(net_amount)
avg_order_value= net_revenue / total_orders
```

Monthly theo `order_month`, `category` dùng cùng các chỉ tiêu, trừ `avg_order_value`.

### 4.7. Thiết kế lưu trữ và đối soát

- Fact: `repartition("order_month")` và `partitionBy("order_month")`, nén Snappy.
- Analytics: `coalesce(1)` để gọn tệp.
- Quarantine: ghi theo bảng, `coalesce(1)`.
- Báo cáo: JSON UTF-8, dễ đọc bằng máy.
- Verification: đọc lại Parquet và chạy 15 check, gồm tồn tại output, số dòng, uniqueness, null, miền tiền, doanh thu, daily/monthly, partition.

Việc đọc lại là quan trọng: nó kiểm tra dữ liệu thực sự ghi được, không chỉ kiểm tra DataFrame trong bộ nhớ.

### 4.8. Cấu hình Spark

| Cấu hình | Giá trị | Lý do |
|---|---|---|
| `spark.master` | `local[*]` | Dùng tối đa lõi local |
| `spark.driver.memory` | `4g` | Đủ cho 1M đơn trong môi trường 32 GB |
| `spark.sql.shuffle.partitions` | `16` | Cân bằng với 8 logical CPU; sweep cho thấy 16 tốt nhất |
| `spark.sql.adaptive.enabled` | `true` | Tối ưu kế hoạch khi chạy |
| `spark.sql.adaptive.coalescePartitions.enabled` | `true` | Giảm partition nhỏ sau shuffle |
| `spark.sql.session.timeZone` | `UTC` | Nhất quán thời gian |
| `spark.sql.parquet.compression.codec` | `snappy` | Nén nhanh, phổ biến |
| `spark.sql.parquet.outputTimestampType` | `TIMESTAMP_MICROS` | Độ chính xác microsecond |
| `spark.python.worker.reuse` | `true` | Giảm chi phí khởi tạo worker trên Windows |
| `spark.python.worker.timeout` | `120` | Tránh lỗi timeout khi khởi động chậm |
| `spark.ui.enabled` | `false` | Giảm tài nguyên trong benchmark |
| `spark.local.dir` | `%TEMP%\spark-ecom` | Tránh I/O trên OneDrive |

### 4.9. Kết chương

Chương này đã trình bày kiến trúc, luồng dữ liệu, lựa chọn công nghệ, schema, xử lý chất lượng, JOIN/tổng hợp và đối soát. Chương 5 mô tả cài đặt và triển khai thực tế.

---

## CHƯƠNG 5. CÀI ĐẶT VÀ TRIỂN KHAI

### 5.1. Môi trường chạy

#### Bảng 5.1. Môi trường chạy đã kiểm chứng

| Hạng mục | Giá trị |
|---|---|
| Hệ điều hành | Windows 11 (10.0.26300), PowerShell 5.1 |
| CPU | 8 logical processors |
| RAM | 31,718 GB |
| Python | 3.13.14 trong `.venv` |
| PySpark | 4.3.0 |
| Java | OpenJDK 17.0.12 (`JAVA_HOME`) |
| Spark master | `local[*]` |
| Driver memory | `4g` |
| Shuffle partitions | 16 (mặc định), sweep 8/16/32 |
| `spark.local.dir` | `%TEMP%\spark-ecom` |
| Seed generator | 42 |
| Dung lượng trống | khoảng 8,3–9,1 GB trước các mức chính; 7,46 GB sau benchmark |

Không dùng Python 3.14 mặc định và Java 25 vì chưa được kiểm chứng với PySpark 4.3.0 trong môi trường này. Java 17 và Python 3.13 là cấu hình đã chạy ổn định.

### 5.2. Cấu trúc mã nguồn

#### Bảng 5.2. Cấu trúc module mã nguồn

| Thành phần | Vai trò |
|---|---|
| `ecom_pipeline/config.py` | Cấu hình generator/pipeline, đường dẫn, error rates |
| `ecom_pipeline/schemas.py` | Schema raw, quarantine, danh sách miền giá trị |
| `ecom_pipeline/generator.py` | Sinh bốn bảng raw, chèn lỗi, ghi manifest |
| `ecom_pipeline/io_utils.py` | Đọc CSV/JSON, ghi Parquet/JSON, kiểm tra đĩa |
| `ecom_pipeline/cleaning.py` | Chuẩn hóa, validate, dedup, quarantine |
| `ecom_pipeline/transforms.py` | FK, JOIN, fact, daily/monthly |
| `ecom_pipeline/quality.py` | Tạo reject, gộp quarantine, đếm lý do |
| `ecom_pipeline/verification.py` | 15 check đối soát |
| `ecom_pipeline/pipeline.py` | Orchestration, timing, báo cáo, exit code |
| `ecom_pipeline/spark_session.py` | SparkSession, Java/Hadoop, Windows path |
| `ecom_pipeline/benchmark.py` | Chạy nhiều scale/repeat, ghi summary |
| `ecom_pipeline/charts.py` | Vẽ biểu đồ từ summary |
| `scripts/smoke_test.py` | Kiểm tra Spark/Parquet tối thiểu |
| `tests/` | 30 test tự động |

### 5.3. Generator

Generator dùng `random.Random(seed)` để tái lập. Với mỗi đơn:

- Chọn khách hàng, thời điểm, trạng thái, phương thức thanh toán, kênh, thành phố.
- Sinh 1–4 dòng hàng, mỗi dòng chọn sản phẩm, số lượng, giá, giảm giá.
- Áp dụng lỗi theo tỷ lệ cấu hình: null, duplicate, orphan, invalid value, invalid timestamp, corrupt JSON.
- Ghi CSV cho customers/products/order_items, JSON Lines cho orders.
- Ghi manifest với số dòng, dung lượng, seed, error rates và injected counts.

Generator không dùng dữ liệu thật, không chứa PII thật. Email dùng `example.com`.

### 5.4. Pipeline

Pipeline được tổ chức thành các bước:

1. Khởi tạo `SparkSession`.
2. Audit raw counts, kiểm tra đĩa.
3. Đọc bốn bảng với schema tường minh.
4. Làm sạch từng bảng; persist các DataFrame hợp lệ bằng `MEMORY_AND_DISK`.
5. Ghi quarantine cleaning.
6. Kiểm tra orphan/FK; ghi quarantine reference.
7. JOIN và tạo fact; persist fact.
8. Tạo daily/monthly; persist.
9. Ghi Parquet.
10. Đọc lại, verification.
11. Ghi quality/verification/manifest.
12. Tính quality gate, trả exit code.
13. Giải phóng persist và dừng Spark.

Các pha được đo bằng `time.perf_counter()` và ghi vào `timings_sec`. Pipeline dùng `try/finally` để dừng Spark ngay cả khi lỗi.

### 5.5. Xử lý lỗi và quality gate

- Thiếu tệp nguồn: `FileNotFoundError`, dừng run với thông báo rõ.
- Thiếu dung lượng: kiểm tra trước, dừng nếu dưới ngưỡng.
- Bản ghi lỗi: vào quarantine, không dừng job.
- Lỗi Spark tạm thời: được ghi vào log; benchmark có `--continue-on-failure` để không mất các run khác.
- Quality gate: reject ratio > 20% → FAIL.
- Verification FAIL → exit code khác 0.

Pipeline không tự retry để tránh che giấu lỗi. Việc retry được thực hiện thủ công và ghi nhận.

### 5.6. Kiểm thử

#### Bảng 5.3. Phân bố 30 kiểm thử tự động

| Nhóm | Số test | Nội dung chính |
|---|---:|---|
| `test_generator.py` | 5 | Số dòng/khóa, schema, seed tái lập, lỗi cấu hình, manifest |
| `test_cleaning.py` | 12 | Null/blank, ép kiểu, miền giá trị, normalize, dedup, quarantine |
| `test_transforms.py` | 4 | JOIN, orphan, gross/discount/net, trạng thái doanh thu, daily/monthly, PII |
| `test_pipeline_integration.py` | 2 | Pipeline thật trên dữ liệu sạch và dữ liệu lỗi, report/Parquet/quality gate |
| `test_benchmark.py` | 7 | Expand scale/repeat/partition, median/min/max, failure, merge summary |
| **Tổng** | **30** | |

Kết quả chạy thật:

```text
23 passed in 384.92s   # Task 3
30 passed in 387.38s   # Task 4 final regression
```

Hai test integration chạy pipeline trong subprocess để tránh xung đột `SparkSession`. Trên Windows, `spark.python.worker.reuse=true` và timeout 120 giây giúp giảm lỗi kết nối worker khi khởi động chậm.

### 5.7. Cách chạy

Từ thư mục gốc project:

```powershell
# 1) Tạo môi trường Python 3.13
py -3.13 -m venv .venv

# 2) Cài dependency
& ".\.venv\Scripts\python.exe" -m pip install --upgrade pip
& ".\.venv\Scripts\python.exe" -m pip install -r requirements.txt

# 3) Smoke test
& ".\.venv\Scripts\python.exe" "scripts\smoke_test.py"

# 4) Sinh dữ liệu 2.000 đơn
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.generator --orders 2000 --overwrite

# 5) Chạy pipeline
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.pipeline `
  --input "data\raw" `
  --data-dir "data" `
  --shuffle-partitions 16 `
  --driver-memory "4g" `
  --run-id "small-2000"

# 6) Chạy toàn bộ test
& ".\.venv\Scripts\python.exe" -m pytest -q

# 7) Benchmark 100k x 3
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.benchmark `
  --scales 100000 --repeats 3 --shuffle-partitions 16 `
  --session-id main-100k --output-dir outputs\benchmark --continue-on-failure
```

Nếu `py -3.13` không có, thay bằng đường dẫn Python 3.13 trên máy. Không dùng Python 3.14 mặc định.

### 5.8. Kết chương

Chương này đã mô tả môi trường, cấu trúc module, generator, pipeline, xử lý lỗi, kiểm thử và lệnh chạy. Chương 6 trình bày thực nghiệm và đánh giá.

---

## CHƯƠNG 6. THỰC NGHIỆM VÀ ĐÁNH GIÁ

### 6.1. Mục tiêu và kịch bản

Mục tiêu thực nghiệm:

- Kiểm chứng pipeline chạy đúng ở nhiều quy mô.
- Đo thời gian sinh dữ liệu, thời gian pipeline và throughput.
- Đánh giá ảnh hưởng của số shuffle partition.
- Kiểm tra quality gate và 15 check đối soát.
- Ghi nhận trung thực outlier và lỗi tạm thời.

Kịch bản:

| Session | Quy mô | Repeat | Shuffle partitions | Mục đích |
|---|---:|---:|---:|---|
| `smoke-2k-b` | 2.000 | 1 | 16 | Smoke hợp lệ |
| `smoke-2k` | 2.000 | 1 | 16 | Lần lỗi tạm thời, giữ làm bằng chứng |
| `main-100k` | 100.000 | 3 | 16 | Đo chính, có repeat |
| `main-500k` | 500.000 | 2 | 16 | Đo quy mô vừa |
| `main-1m` | 1.000.000 | 1 | 16 | Kiểm chứng quy mô lớn |
| `partitions-100k` | 100.000 | 1 mỗi mức | 8, 16, 32 | So sánh partition |

Định nghĩa thời gian:

- `generation_sec`: chỉ thời gian generator ghi raw + manifest.
- `pipeline_wall_sec`: wall time quanh `run_pipeline`, bao gồm tạo SparkSession, đọc, clean, join, aggregate, ghi, verification và report.
- `total_elapsed_sec`: tổng generation + pipeline.
- `throughput_orders_per_sec`: `scale_orders / pipeline_wall_sec`, không gồm generation.
- `phase_*_sec`: thời gian từng pha trong `quality_report.timings_sec`.

### 6.2. Môi trường đo

Môi trường đo là máy local 8 logical CPU, 31,718 GB RAM, Windows 11, Python 3.13.14, Spark 4.3.0, Java 17.0.12. Dung lượng trống khoảng 9,07 GB trước 100k, 8,88 GB trước 500k, 8,27 GB trước 1M và 7,46 GB sau khi kết thúc. Mỗi run kiểm tra ngưỡng tối thiểu 2 GB.

Không đo CPU/RSS theo run vì `psutil` không có trong môi trường. Báo cáo chỉ dùng CPU count, tổng RAM, dung lượng đĩa và thời gian Spark; không suy đoán mức dùng CPU/RAM.

Lưu ý: `outputs/benchmark/environment.json` được chụp bằng lệnh `java` mặc định trên `PATH` nên có thể ghi Java 25; log và `run_result.json` của từng run xác nhận Spark thực tế dùng Java 17.0.12.

### 6.3. Kết quả theo quy mô

#### Bảng 6.1. Kết quả hiệu năng theo quy mô

| Đơn hàng | Runs | Generation median (s) | Pipeline median (s) | Pipeline min–max (s) | Tổng median (s) | Throughput median (đơn/s) | Fact rows | Raw (MB) | Output (MB) |
|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| 100.000 | 3 | 7,763 | **45,274** | 41,322–66,936 | 53,103 | **2.208,8** | 231.443 | 45,686 | 14,834 |
| 500.000 | 2 | 420,187* | **102,047** | 88,419–115,676 | 522,235* | **4.988,6** | 1.158.776 | 228,629 | 73,584 |
| 1.000.000 | 1 | 79,491 | **169,339** | 169,339 | 248,830 | **5.905,3** | 2.311.446 | 456,705 | 145,610 |

\* Generation 500k có outlier: run 1 = 801,967 s, run 2 = 38,407 s. Median của hai giá trị là trung bình = 420,187 s. Số liệu được giữ nguyên, không loại bỏ.

#### Bảng 6.2. Kích thước đầu ra và chất lượng

| Đơn hàng | Fact (MB) | Analytics (MB) | Quarantine (MB) | Tổng output (MB) | Reject ratio | Verification | Quality gate |
|---:|---:|---:|---:|---:|---:|---|---|
| 100.000 | 13,218 | 0,049 | 1,567 | 14,834 | 0,0730 | 15/15 PASS | PASS |
| 500.000 | 65,610 | 0,050 | 7,924 | 73,584 | 0,0733 | 15/15 PASS | PASS |
| 1.000.000 | 130,049 | 0,051 | 15,510 | 145,610 | 0,0744 | 15/15 PASS | PASS |

#### Bảng 6.3. Số dòng raw, số dòng bị loại và số dòng fact

| Chỉ số | 100k | 500k | 1M |
|---|---:|---:|---:|
| Tổng dòng raw | 367.178 | 1.837.810 | 3.668.104 |
| Cleaning rejects | 9.046 | 44.981 | 89.519 |
| Reference rejects | 17.901 | 89.806 | 183.561 |
| Tổng rejects | 26.947 | 134.787 | 273.080 |
| Reject ratio | 7,3389% | 7,3341% | 7,4447% |
| Fact rows | 231.443 | 1.158.776 | 2.311.446 |
| Revenue rows | 173.548 | 869.438 | 1.733.341 |
| Revenue sum (VND) | 1.429.009.496.922,81 | 7.954.906.571.567,48 | 15.435.920.086.548,27 |
| Verification | 15/15 | 15/15 | 15/15 |

![Hình 6.1. Thời gian xử lý theo quy mô đơn hàng](../outputs/figures/runtime_vs_size.png)

*Hình 6.1. Thời gian xử lý theo quy mô đơn hàng.*

![Hình 6.2. Throughput xử lý theo quy mô đơn hàng](../outputs/figures/throughput_vs_size.png)

*Hình 6.2. Throughput xử lý theo quy mô đơn hàng.*

### 6.4. Phân rã theo pha

#### Bảng 6.4. Thời gian trung vị theo pha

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

Tổng các dòng pha không cộng khít `total_before_reports` vì thời gian ghi quarantine (sau bước verify) và một phần overhead hoàn tất run không nằm trong các timer pha; bảng giữ nguyên số đo, không phân bổ lại.

![Hình 6.3. Phân rã thời gian xử lý theo pha](../outputs/figures/phase_breakdown.png)

*Hình 6.3. Phân rã thời gian xử lý theo pha.*

Nhận xét: `clean` là pha lớn nhất ở mọi quy mô, kế đến là `join`, `write`, `verify`. `aggregate` tăng chậm vì daily/monthly có ít nhóm. Điều này phù hợp với đặc điểm dữ liệu: làm sạch và dedup phải quét toàn bộ bảng, trong khi tổng hợp chỉ tạo 1.095 dòng daily và 216 dòng monthly.

### 6.5. Sweep shuffle partitions

#### Bảng 6.5. Sweep shuffle partition ở 100.000 đơn

| Partitions | Pipeline (s) | `spark_start` (s) | Pipeline trừ startup (s) | Throughput (đơn/s) |
|---:|---:|---:|---:|---:|
| 8 | 67,709 | 7,383 | **60,326** | 1.476,9 |
| 16 | 41,255 | 0,196 | **41,059** | 2.424,0 |
| 32 | 44,220 | 0,196 | **44,024** | 2.261,4 |

![Hình 6.4. So sánh số shuffle partition ở mức 100.000 đơn](../outputs/figures/partitions-100k/runtime_vs_size.png)

*Hình 6.4. So sánh số shuffle partition ở mức 100.000 đơn.*

Run 8 partition là run đầu của phiên nên chịu cold start Spark khoảng 7,4 s; hai run sau dùng lại tiến trình nên `spark_start` khoảng 0,2 s. Kể cả sau khi trừ startup, 16 partition nhanh nhất; 32 partition không cải thiện và làm `aggregate`/`write` chậm hơn. Vì vậy cấu hình mặc định là 16.

### 6.6. Phân tích scaling

- 100k → 500k (×5 đơn) pipeline tăng từ 45,3 s lên 102,0 s (×2,25).
- 500k → 1M (×2 đơn) pipeline tăng từ 102,0 s lên 169,3 s (×1,66).
- Throughput pipeline tăng từ khoảng 2.209 lên 4.989 rồi 5.905 đơn/s nhờ giảm chi phí cố định/khởi động và tận dụng persist/AQE tốt hơn.

Không nên diễn giải đây là scaling tuyến tính lý tưởng. 1M chỉ có một repeat, 500k có hai repeat; số liệu đủ để chứng minh pipeline xử lý được quy mô, không đủ để kết luận về độ ổn định thống kê hoặc khả năng mở rộng ngang.

### 6.7. Kiểm chứng chất lượng và đối soát

Tất cả run chính đều có:

- Quality gate PASS với ngưỡng 20%.
- 15/15 check PASS.
- Fact row count khớp expected từ counts.
- `item_id` unique.
- Không null khóa/tiền, tiền không âm.
- Doanh thu fact khớp expected và khớp tổng theo trạng thái.
- Daily net khớp fact; monthly net khớp daily.
- Daily `order_date` unique; monthly group unique.
- Fact có 36 partition `order_month`.

Ở 100k, doanh thu fact = daily = monthly = `1.429.009.496.922,81` VND. Con số này là bằng chứng mạnh cho tính nhất quán giữa các tầng dữ liệu.

Cần phân biệt: `expected` trong check doanh thu là tổng `net_amount` tính từ fact trong bộ nhớ trước khi ghi. Check này xác nhận tính nhất quán sau khi ghi/đọc lại; công thức gross/discount/net được kiểm chứng riêng bằng unit test và ví dụ fact ở Mục 7.4.

### 6.8. Lỗi và outlier

**Lỗi smoke 2k:** lần chạy `smoke-2k` đầu tiên thất bại với `FileNotFoundException` trên tệp `temp_shuffle_*` trong `%TEMP%\spark-ecom` ở bước verification. Đây là lỗi I/O tạm thời trên Windows, không phải lỗi logic nghiệp vụ. Chạy lại cùng cấu hình với session `smoke-2k-b` đã PASS. Lỗi và retry được giữ trong `outputs/benchmark/runs/smoke-2k/`, `outputs/benchmark/all_failures.json` và log. Không chỉnh sửa test để né lỗi.

**Outlier generation 500k:** run 1 mất 801,967 s để sinh dữ liệu, run 2 chỉ 38,407 s. Pipeline của hai run vẫn lần lượt 115,676 s và 88,419 s. Đây là bất thường I/O (OneDrive/antivirus/đĩa) chứ không phải logic pipeline. Báo cáo giữ nguyên outlier, không loại bỏ hay làm tròn.

**Cold start 100k:** run 1 có `spark_start` 7,104 s và pipeline 66,936 s; hai run sau 41,322 s và 45,274 s. Vì vậy báo cáo dùng median và nêu min–max.

### 6.9. Đánh giá tổng hợp

Kết quả cho thấy pipeline đáp ứng mục tiêu chức năng và có bằng chứng hiệu năng thực tế. Điểm mạnh là xử lý được 1M đơn, quality gate rõ, verification chặt và có quarantine. Điểm hạn chế là chạy local, dữ liệu mô phỏng, 1M chỉ một repeat, không đo CPU/RSS, không có cluster và không có dashboard/API. Các hạn chế này được nêu ở Chương 8.

### 6.10. Kết chương

Chương này đã trình bày kịch bản, môi trường, kết quả hiệu năng, phân rã pha, sweep partition, scaling, chất lượng và outlier. Chương 7 trình bày kết quả demo cụ thể.

---

## CHƯƠNG 7. KẾT QUẢ DEMO

### 7.1. Luồng demo

Demo tối thiểu:

1. Chạy smoke test để kiểm tra Spark/Java/Parquet.
2. Sinh dữ liệu 2.000 đơn.
3. Chạy pipeline.
4. Kiểm tra log, quality report, verification report.
5. Đọc thử fact/daily/monthly.
6. Chạy benchmark 100k và xem biểu đồ.

### 7.2. Kết quả smoke test

Log thật từ `outputs/logs/smoke_test.log`:

```text
Python version : 3.13.14
Spark version  : 4.3.0
Java version   : 17.0.12
Spark master   : local[*]
DataFrame rows : 3
Parquet read   : rows=3, amount_sum=60.75
SMOKE TEST PASS
```

Kết quả này xác nhận môi trường Spark, Java và ghi/đọc Parquet hoạt động trước khi chạy pipeline đầy đủ.

### 7.3. Kết quả pipeline 100k

Trích log thật từ `outputs/logs/pipeline_100k-orders.log`:

```text
Clean customers    valid=12274 rejected=364
Clean products     valid=989 rejected=21
Clean orders       valid=97897 rejected=3117
Clean order_items  valid=246972 rejected=5544
Fact rows=231443 expected_from_counts=231443 revenue_rows=173548 revenue_sum=1429009496922.81
Analytics daily_sales rows=1095 monthly_category_sales rows=216
Verification passed=True
Kết thúc run 100k-orders: PASS | verification=True | reject_ratio=0.0734 | exit=0
```

### 7.4. Ví dụ đầu ra fact

#### Bảng 7.1. Ví dụ một dòng fact thực tế

| Trường | Giá trị |
|---|---|
| `item_id` | `ITM000000000001` |
| `order_id` | `ORD0000000001` |
| `customer_id` | `CUS00000048` |
| `product_id` | `PRD00000049` |
| `order_ts` | `2024-11-23 11:42:24` |
| `order_date` | `2024-11-23` |
| `order_month` | `2024-11` |
| `status` | `SHIPPED` |
| `quantity` | `1` |
| `unit_price` | `1747158.57` |
| `discount_pct` | `0.2000` |
| `gross_amount` | `1747158.57` |
| `discount_amount` | `349431.71` |
| `net_amount` | `1397726.86` |
| `is_revenue_sale` | `true` |
| `category` | `Beauty` |
| `brand` | `Maybelline` |

Dòng này cho thấy gross = 1 × 1.747.158,57 = 1.747.158,57; discount = 20% = 349.431,71; net = 1.397.726,86. Vì trạng thái `SHIPPED`, dòng này được tính doanh thu.

Ví dụ daily:

```json
{"order_date":"2023-01-02","total_orders":4,"units_sold":36,"gross_revenue":300846256.20,"discount_amount":60679058.86,"net_revenue":240167197.34,"avg_order_value":60041799.34}
```

Ví dụ monthly:

```json
{"order_month":"2023-01","category":"Beauty","total_orders":12,"units_sold":36,"gross_revenue":39443914.76,"discount_amount":3528598.89,"net_revenue":35915315.87}
```

### 7.5. Báo cáo chất lượng và đối soát

#### Bảng 7.2. Mười lăm kiểm tra đối soát

| STT | Check | Ý nghĩa |
|---:|---|---|
| 1 | `output_exists:fact_order_lines` | Fact tồn tại |
| 2 | `output_exists:daily_sales` | Daily tồn tại |
| 3 | `output_exists:monthly_category_sales` | Monthly tồn tại |
| 4 | `fact_row_count_matches` | Số dòng fact khớp expected |
| 5 | `fact_item_id_unique` | `item_id` duy nhất |
| 6 | `fact_no_null_keys` | Không null khóa |
| 7 | `fact_no_null_money` | Không null tiền |
| 8 | `fact_money_nonnegative` | Tiền không âm |
| 9 | `fact_revenue_matches_expected` | Doanh thu khớp expected |
| 10 | `fact_revenue_matches_expected_status_sum` | Khớp tổng theo trạng thái |
| 11 | `daily_net_matches_fact` | Daily net = fact |
| 12 | `daily_order_date_unique` | Ngày duy nhất |
| 13 | `monthly_net_matches_daily` | Monthly net = daily |
| 14 | `monthly_group_unique` | Nhóm tháng/ngành duy nhất |
| 15 | `fact_partitioned_by_order_month` | Fact phân vùng theo tháng |

### 7.6. Biểu đồ benchmark

Các biểu đồ thật:

- `outputs/figures/runtime_vs_size.png`
- `outputs/figures/throughput_vs_size.png`
- `outputs/figures/output_size_vs_size.png`
- `outputs/figures/phase_breakdown.png`
- `outputs/figures/partitions-100k/`

Các biểu đồ được sinh từ `combined_summary.json` và summary của session sweep, không vẽ thủ công.

### 7.7. Giới hạn demo

Demo không có dashboard/API. Bằng chứng gồm terminal log, JSON report, Parquet, CSV/JSON benchmark và PNG. Không sử dụng ảnh chụp giả. Nếu cần ảnh chụp màn hình, có thể chụp terminal khi chạy lại lệnh trong Phụ lục A.

### 7.8. Kết chương

Chương này đã trình bày kết quả smoke, pipeline 100k, ví dụ fact/daily/monthly, 15 check và biểu đồ. Chương 8 thảo luận điểm mạnh, hạn chế và bài học.

---

## CHƯƠNG 8. THẢO LUẬN

### 8.1. Điểm mạnh

- **Schema tường minh:** tránh `inferSchema`, giúp phát hiện lỗi ép kiểu và giữ payload gốc.
- **Quarantine:** bản ghi lỗi không làm dừng job, có lý do và khóa để điều tra.
- **Dedup và FK rõ ràng:** giảm nguy cơ nhân bản dữ liệu và JOIN sai.
- **Doanh thu có quy tắc:** fact giữ mọi trạng thái, KPI chỉ tính trạng thái doanh thu.
- **Đối soát sau ghi:** 15 check, phần lớn đọc lại Parquet; check doanh thu kỳ vọng dùng tổng tính từ fact trước khi ghi để so khớp, không thay thế unit test công thức.
- **Tái lập:** seed, manifest, log, benchmark summary và lệnh chạy.
- **Kiểm thử:** 30 test, gồm 2 test end-to-end.
- **Benchmark trung thực:** có outlier, cold start, lỗi tạm thời và giới hạn repeat.

### 8.2. Hạn chế

- **Local mode:** chỉ chạy trên một máy, không đại diện cho cluster hoặc khả năng mở rộng ngang.
- **Dữ liệu mô phỏng:** không phải giao dịch thật, không có PII thật; phân bố dữ liệu do generator quyết định.
- **Batch only:** không xử lý streaming, không có yêu cầu độ trễ thấp.
- **Số repeat:** 100k có 3, 500k có 2, 1M chỉ 1; chưa đủ để kết luận thống kê mạnh.
- **Không đo CPU/RSS:** thiếu `psutil`, chỉ có CPU count, RAM tổng và thời gian.
- **Dung lượng:** benchmark chiếm khoảng 1,57 GB; ổ C còn 7,46 GB sau khi chạy.
- **Không có dashboard/API/ML/Kafka/HDFS cluster:** ngoài phạm vi.
- **Chưa có kiểm thử tái lập từ môi trường sạch:** Task 6 là audit/đóng gói, không chạy lại toàn bộ benchmark; đây là hướng kiểm chứng bổ sung nếu cần.

### 8.3. Bài học kỹ thuật

- Khai báo schema tường minh quan trọng hơn tiết kiệm vài dòng code.
- Trên Windows, đường dẫn có dấu cách, Java version và Hadoop winutils có thể gây lỗi khó hiểu; cần chuẩn hóa môi trường.
- `spark.local.dir` nên nằm ngoài OneDrive để giảm I/O bất thường.
- Shuffle partition cần phù hợp số CPU; nhiều partition hơn không luôn nhanh hơn.
- Verification sau ghi phát hiện lỗi mà kiểm tra DataFrame trong bộ nhớ có thể bỏ qua.
- Outlier và lỗi tạm thời phải được giữ lại, không được che giấu.

### 8.4. Vấn đề gặp phải và cách xử lý

- **Python 3.14/Java 25 mặc định:** chưa tương thích ổn định; chuyển sang Python 3.13 và Java 17.
- **Đường dẫn project có dấu cách:** dùng short path 8.3 cho `PYSPARK_PYTHON`/`SPARK_HOME`.
- **Thiếu winutils:** thêm `tools/hadoop` và `HADOOP_HOME`.
- **Worker timeout:** bật `spark.python.worker.reuse` và tăng timeout 120 s.
- **Temp shuffle lỗi:** chuyển `spark.local.dir` ra ngoài OneDrive; lỗi smoke đầu tiên được ghi nhận và retry.
- **Benchmark root summary bị ghi đè:** dùng `combined_summary.json` và summary theo session.
- **Generation 500k outlier:** giữ nguyên, phân tích là I/O; không loại bỏ.

### 8.5. Hướng cải tiến

- Chạy benchmark nhiều repeat hơn, đặc biệt 1M, để có khoảng tin cậy.
- Đo CPU/RSS bằng công cụ phù hợp.
- Chạy trên cluster hoặc Spark standalone để đánh giá scaling ngang.
- Dùng Delta Lake/Iceberg cho ACID, time travel và schema evolution.
- Thêm orchestration (Airflow) và CI.
- Thêm dashboard/API nếu mở rộng phạm vi.
- Thêm kiểm thử dữ liệu trễ (late-arriving) và thay đổi schema.
- Tự động hóa kiểm tra quarantine theo lý do và ngưỡng.

### 8.6. Kết chương

Chương này đã thảo luận điểm mạnh, hạn chế, bài học, vấn đề và hướng cải tiến. Chương 9 kết luận.

---

## CHƯƠNG 9. KẾT LUẬN

### 9.1. Mức độ đạt mục tiêu

#### Bảng 9.1. Đối chiếu mục tiêu và kết quả

| Mục tiêu | Kết quả | Trạng thái |
|---|---|---|
| Pipeline batch end-to-end | Raw → clean → join → aggregate → Parquet → verify | Đạt |
| Schema tường minh, quarantine | `StringType`, `_corrupt_record`, quarantine theo lý do | Đạt |
| FK, dedup, doanh thu | `left_anti`/`left_semi`, dedup theo `ingested_at`, quy tắc trạng thái | Đạt |
| Parquet + partition | Fact partition `order_month`, Snappy | Đạt |
| Báo cáo chất lượng/đối soát | Quality/verification/manifest, 15/15 check | Đạt |
| Kiểm thử | 30/30 PASS | Đạt |
| Benchmark 100k/500k/1M | 6/6 run chính PASS | Đạt một phần (1M một repeat, local) |
| Báo cáo và minh chứng | Báo cáo Markdown, log, JSON, CSV, PNG | Đạt |

### 9.2. Kết quả chính

- Pipeline xử lý thành công 100k, 500k và 1M đơn trên máy local 8 CPU/32 GB.
- Thời gian pipeline median: 45,3 s (100k), 102,0 s (500k), 169,3 s (1M; một lần đo).
- Throughput median: 2.208,8; 4.988,6; 5.905,3 đơn/s.
- Fact rows: 231.443; 1.158.776; 2.311.446.
- Reject ratio: 7,30–7,44%, dưới ngưỡng 20%.
- 15/15 check PASS ở mọi run chính.
- 30/30 test PASS, full suite 387,38 s.

### 9.3. Khả năng tích hợp giai đoạn sau

Các bảng Parquet có schema rõ, fact phân vùng theo tháng và có các KPI daily/monthly. Giai đoạn Analytics/Presentation có thể đọc trực tiếp để làm dashboard hoặc báo cáo. Tuy nhiên, đồ án không triển khai dashboard/API; việc tích hợp cần thêm tầng serving và kiểm soát quyền truy cập.

### 9.4. Kết luận

Đồ án đã xây dựng được một quy trình xử lý dữ liệu thương mại điện tử có kiểm soát chất lượng, có đối soát và có bằng chứng hiệu năng thực tế. Kết quả đáp ứng mục tiêu học tập về xử lý dữ liệu lớn với Spark, đồng thời nêu rõ giới hạn của môi trường local và dữ liệu mô phỏng. Các hướng cải tiến ở Chương 8 có thể được triển khai nếu mở rộng đồ án.

---

## TÀI LIỆU THAM KHẢO

[1] Apache Software Foundation. *Apache Spark Documentation*. https://spark.apache.org/docs/latest/ (truy cập 18/11/2026).

[2] Apache Software Foundation. *PySpark Documentation*. https://spark.apache.org/docs/latest/api/python/ (truy cập 18/11/2026).

[3] Apache Software Foundation. *Spark SQL, DataFrames and Datasets Guide*. https://spark.apache.org/docs/latest/sql-programming-guide.html (truy cập 18/11/2026).

[4] Apache Software Foundation. *Apache Parquet Documentation*. https://parquet.apache.org/docs/ (truy cập 18/11/2026).

[5] Python Software Foundation. *Python 3.13 Documentation*. https://docs.python.org/3.13/ (truy cập 18/11/2026).

[6] Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., Meng, X., Rosen, J., Venkataraman, S., Franklin, M. J., Ghodsi, A., Gonzalez, J., Shenker, S., Stoica, I. “Apache Spark: A Unified Engine for Big Data Processing.” *Communications of the ACM*, 59(11), 56–65, 2016. https://doi.org/10.1145/2934664.

[7] Kleppmann, M. *Designing Data-Intensive Applications*. O’Reilly Media, 2017.

[8] pytest Development Team. *pytest Documentation*. https://docs.pytest.org/ (truy cập 18/11/2026).

[9] cdarlint. *winutils: Hadoop 3.3.6 Windows binaries*. https://github.com/cdarlint/winutils (truy cập 18/11/2026).

---

## PHỤ LỤC A. HƯỚNG DẪN TÁI LẬP

### A.1. Yêu cầu

- Windows 11, PowerShell 5.1.
- Python 3.13 (không dùng 3.14 mặc định).
- Java 17 hoặc 21.
- Dung lượng trống tối thiểu 2 GB cho mỗi run; khuyến nghị 10 GB cho benchmark đầy đủ.
- `tools/hadoop/bin/winutils.exe` và `hadoop.dll` (Hadoop 3.3.6) nếu chạy trên Windows.

### A.2. Cài đặt

```powershell
py -3.13 -m venv .venv
& ".\.venv\Scripts\python.exe" -m pip install --upgrade pip
& ".\.venv\Scripts\python.exe" -m pip install -r requirements.txt
```

### A.3. Smoke test

```powershell
& ".\.venv\Scripts\python.exe" "scripts\smoke_test.py"
```

Kỳ vọng: `SMOKE TEST PASS`, Spark 4.3.0, Java 17.0.12, `Parquet read: rows=3, amount_sum=60.75`.

### A.4. Sinh dữ liệu và chạy pipeline

```powershell
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.generator --orders 2000 --overwrite

& ".\.venv\Scripts\python.exe" -m ecom_pipeline.pipeline `
  --input "data\raw" `
  --data-dir "data" `
  --shuffle-partitions 16 `
  --driver-memory "4g" `
  --run-id "small-2000"
```

### A.5. Kiểm thử

```powershell
& ".\.venv\Scripts\python.exe" -m pytest -q
```

### A.6. Benchmark

```powershell
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.benchmark `
  --scales 100000,100000,100000 --repeats 1 --shuffle-partitions 8,16,32 `
  --session-id partitions-100k --output-dir outputs\benchmark --continue-on-failure

& ".\.venv\Scripts\python.exe" -m ecom_pipeline.benchmark `
  --scales 100000 --repeats 3 --shuffle-partitions 16 `
  --session-id main-100k --output-dir outputs\benchmark --continue-on-failure
```

### A.7. Vẽ biểu đồ

```powershell
& ".\.venv\Scripts\python.exe" -m ecom_pipeline.charts `
  --summary outputs\benchmark\runs\main-100k\benchmark_summary.json `
            outputs\benchmark\runs\main-500k\benchmark_summary.json `
            outputs\benchmark\runs\main-1m\benchmark_summary.json `
  --output-dir outputs\figures `
  --save-merged outputs\benchmark\combined_summary.json
```

### A.8. Kết quả cần kiểm tra

- `data/quality/quality_report.json`: quality gate, reject ratio.
- `data/quality/verification_report.json`: 15 check.
- `data/processed/fact_order_lines`: Parquet có partition `order_month`.
- `data/analytics/daily_sales`, `monthly_category_sales`.
- `data/quarantine`: bản ghi lỗi.
- `outputs/logs/`: log chạy.
- `outputs/benchmark/`: summary/CSV/JSON.
- `outputs/figures/`: PNG.

---

## PHỤ LỤC B. SCHEMA DỮ LIỆU NGUỒN

### B.1. Customers (CSV)

```text
customer_id,full_name,email,city,country,signup_date,segment,ingested_at
```

### B.2. Products (CSV)

```text
product_id,product_name,category,brand,unit_price,active,ingested_at
```

### B.3. Orders (JSON Lines)

```json
{"order_id":"...","customer_id":"...","order_ts":"...","status":"...","payment_method":"...","channel":"...","shipping_city":"...","currency":"VND","ingested_at":"..."}
```

### B.4. Order items (CSV)

```text
item_id,order_id,product_id,quantity,unit_price,discount_pct,ingested_at
```

Raw schema dùng `StringType` cho mọi trường và thêm `_corrupt_record`. Sau làm sạch, kiểu dữ liệu được chuẩn hóa như Bảng 3.1–3.4.

---

## PHỤ LỤC C. DATA CONTRACT VÀ VÍ DỤ ĐẦU RA

### C.1. Fact `fact_order_lines`

Các cột khi đọc từ Parquet:

```text
item_id, order_id, customer_id, product_id, order_ts, order_date, status,
payment_method, channel, shipping_city, currency, customer_city, customer_country,
customer_segment, product_name, category, brand, quantity, unit_price,
discount_pct, gross_amount, discount_amount, net_amount, is_revenue_sale,
ingested_at, order_month
```

`order_month` là cột partition, xuất hiện cuối khi đọc Parquet.

### C.2. Daily `daily_sales`

```text
order_date, total_orders, units_sold, gross_revenue, discount_amount,
net_revenue, avg_order_value
```

### C.3. Monthly `monthly_category_sales`

```text
order_month, category, total_orders, units_sold, gross_revenue,
discount_amount, net_revenue
```

### C.4. Quarantine

```text
table, reject_reason, record_key, raw_record, rejected_at
```

### C.5. Ví dụ JSON

Fact:

```json
{
  "item_id": "ITM000000000001",
  "order_id": "ORD0000000001",
  "customer_id": "CUS00000048",
  "product_id": "PRD00000049",
  "order_ts": "2024-11-23 11:42:24",
  "order_date": "2024-11-23",
  "order_month": "2024-11",
  "status": "SHIPPED",
  "quantity": 1,
  "unit_price": 1747158.57,
  "discount_pct": 0.2000,
  "gross_amount": 1747158.57,
  "discount_amount": 349431.71,
  "net_amount": 1397726.86,
  "is_revenue_sale": true
}
```

Daily:

```json
{"order_date":"2023-01-02","total_orders":4,"units_sold":36,"gross_revenue":300846256.20,"discount_amount":60679058.86,"net_revenue":240167197.34,"avg_order_value":60041799.34}
```

Monthly:

```json
{"order_month":"2023-01","category":"Beauty","total_orders":12,"units_sold":36,"gross_revenue":39443914.76,"discount_amount":3528598.89,"net_revenue":35915315.87}
```

---

## PHỤ LỤC D. KHAI BÁO SỬ DỤNG CÔNG CỤ AI

### D.1. Công cụ

Công cụ AI hỗ trợ lập trình/soạn thảo: ChatGPT; OpenCode (DeepSeek V4.1 Flash Free) phiên bản 1.19.4 — được sử dụng trong quá trình thực hiện đồ án.

### D.2. Mục đích

- Hỗ trợ cấu trúc mã nguồn, gợi ý cách xử lý lỗi và viết kiểm thử.
- Hỗ trợ soạn thảo tài liệu kỹ thuật, checklist và báo cáo.
- Hỗ trợ rà soát lỗi chính tả, tính nhất quán số liệu và liên kết tài liệu.

### D.3. Phạm vi và kiểm chứng

- Mã nguồn được chạy thật trong môi trường local; kết quả test/benchmark lấy từ log và artifact thực tế.
- Không sử dụng AI để tạo số liệu, log, ảnh chụp hoặc kết quả benchmark giả.
- Số liệu trong báo cáo được đối chiếu với `combined_summary.json`, `run_result.json`, `quality_report.json`, `verification_report.json` và log.
- Sinh viên cần đọc, chạy lại và giải thích được các phần có sự hỗ trợ của AI trước khi nộp.

### D.4. Trách nhiệm

Báo cáo và sản phẩm là trách nhiệm học thuật của sinh viên. AI không thay thế việc hiểu bài, kiểm chứng kết quả và bảo vệ nội dung trước giảng viên.

---

## PHỤ LỤC E. BẢNG PHÂN CÔNG VÀ ĐÓNG GÓP

### E.1. Bảng phân công

| Thành viên | MSSV | Vai trò | Đóng góp |
|---|---|---|---|
| Chiêu Bảo Khang | 3123411139 | Thành viên duy nhất | Thiết kế kiến trúc; cài đặt generator/pipeline; viết test; chạy benchmark; viết báo cáo; chuẩn bị minh chứng |

### E.2. Đóng góp theo giai đoạn

| Giai đoạn | Nội dung | Sản phẩm |
|---|---|---|
| 1 | Khảo sát yêu cầu, chọn phạm vi, thiết kế dữ liệu | `docs/requirements-mapping.md` |
| 2 | Cài đặt generator và môi trường Spark | `ecom_pipeline/generator.py`, smoke test |
| 3 | Cài đặt cleaning, join, aggregate, verification | `ecom_pipeline/*.py` |
| 4 | Kiểm thử và benchmark 100k/500k/1M | `tests/`, `outputs/benchmark/`, `outputs/figures/` |
| 5 | Viết báo cáo, checklist, minh chứng | `docs/report.md`, `docs/report-checklist.md`, `docs/evidence/` |

### E.3. Ghi chú

Đây là đồ án cá nhân với 01 thành viên. Nếu nhà trường yêu cầu mẫu bảng khác, sinh viên điền lại thông tin cá nhân và giữ nguyên nội dung đóng góp thực tế.

---

*Hết báo cáo.*

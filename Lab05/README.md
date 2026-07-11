# Real-time Distributed Person Counting System (Lab 05)**

Hệ thống phân tán đếm số lượng người hiện diện thời gian thực qua Camera máy tính được thiết kế dựa trên các nguyên lý lõi của kỹ thuật xử lý dữ liệu lớn (Big Data Streaming Pipeline).

# 1. Kiến trúc hệ thống trong ngữ cảnh Big Data**

Hệ thống được tổ chức thành 3 lớp phân tán độc lập, mô phỏng chân thực các thành phần cốt lõi của một hệ thống xử lý dữ liệu quy mô lớn:

## 1.1. Lớp Thu Thập (Data Ingestion - Producer):**
- File: *camera_client/camera_producer.py*

- Đóng vai trò như các cảm biến IoT hoặc Edge Device truyền dữ liệu liên tục về trung tâm.

- Sử dụng camera mặc định của máy tính, đóng gói dữ liệu hình ảnh JPEG nén và phát luồng qua kết nối mạng Socket.

## 1.2.Lớp Xử Lý Luồng (Stream Processing - Consumer/Processor):**
- File: *processing_server/detector_consumer.py*

- Đóng vai trò giống như một ứng dụng xử lý luồng thời gian thực (như Apache Spark Streaming hay Apache Flink).

- Nhận diện các đối tượng dạng người sử dụng HOG và thuật toán lọc trùng lặp bounding box (Non-Maximum Suppression), vẽ hình trực quan tại chỗ và lập tức sinh thông tin Metadata kiểu JSON gửi đi.

## 1.3. Lớp Lưu Trữ Phân Tán (Storage Layer - HDFS/Data Lake):**
- File: *storage_server/storage_service.py*

- Đóng vai trò như vùng lưu trữ dữ liệu lớn (Hadoop HDFS hoặc Amazon S3 Data Lake).

- Tiếp nhận metadata phân tích và tự động lưu trữ phân vùng theo cấu trúc thư mục dạng: `/output/year=YYYY/month=MM/day=DD/camera_metrics.jsonl.`

- Định dạng lưu trữ sử dụng JSON Lines (.jsonl) giúp dễ dàng nạp tiếp vào các công cụ truy vấn Big Data phổ biến (như Hive, Presto, Spark SQL).

# 2.  Hướng dẫn chuẩn bị môi trường chạy**

## 2.1. Di chuyển vào thư mục Lab05 và cài đặt các thư viện bổ trợ:**

Mở Terminal, di chuyển tới thư mục gốc của dự án và cài đặt:

`pip3 install opencv-python numpy`


## 2.2. Cấp quyền truy cập Camera cho Terminal:**

Vì đang sử dụng hệ điều hành macOS, macOS yêu cầu phải cấp quyền truy cập Camera cho ứng dụng chạy terminal (ví dụ: Terminal, iTerm2 hoặc VS Code).

Vào `System Settings -> Privacy & Security -> Camera.`


Các bước khởi chạy toàn bộ hệ thống phân tán:

Khởi chạy thủ công bằng cách chia Terminal hoặc sử dụng script tự động hóa tiện lợi.

**Cách 1:** Khởi chạy Tự Động bằng Shell Script (Khuyên Dùng)

Chỉ cần mở một Terminal duy nhất tại thư mục Lab05 và thực hiện:

Cấp quyền thực thi cho file script (chỉ cần làm một lần duy nhất):

`chmod +x run_system.sh`


Tiến hành khởi chạy hệ thống:

`./run_system.sh`


Khi muốn tắt hệ thống, chỉ cần bấm phím q trên màn hình live camera hoặc bấm Ctrl + C ngay tại Terminal, script sẽ tự động quét dọn và tắt toàn bộ các cổng mạng chạy ngầm an toàn.


**Cách 2:** Khởi chạy Thủ Công (Chia 3 Terminal độc lập)

Chạy các Server theo đúng thứ tự dưới đây ở 3 tab Terminal khác nhau:

Bước 1: Khởi động Storage Server (Lắng nghe lưu trữ trước)

Ở Tab Terminal số 1:

`python3 storage_server/storage_service.py`


Bước 2: Khởi động Processing Server (Nhận diện AI)

Ở Tab Terminal số 2:

`python3 processing_server/detector_consumer.py`


Bước 3: Khởi động Camera Client (Truyền ảnh webcam)

Ở Tab Terminal số 3:

`python3 camera_client/camera_producer.py`



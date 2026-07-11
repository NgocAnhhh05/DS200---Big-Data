# Server phân mảnh lưu trữ chuẩn hóa Data Lake HDFS bằng cấu trúc chia nhỏ thư mục theo ngày tháng năm tự động
from datetime import datetime
import json
import os
import socket

MY_PORT = 5002


def store_metadata_to_datalake(data):
    """Mô phỏng kiến trúc lưu trữ dữ liệu lớn (Partitioned Data Lake)

    Dữ liệu thô truyền về sẽ tự động được phân rã và lưu vào thư mục phân cấp theo
    Năm / Tháng / Ngày giống hệt kiến trúc lưu trữ của Apache Hadoop HDFS hoặc
    Amazon S3.
    """
    now = datetime.now()
    year = now.strftime("%Y")
    month = now.strftime("%m")
    day = now.strftime("%d")

    # Tạo đường dẫn lưu trữ thư mục phân cấp data/year=2026/month=07/day=11/
    partition_path = os.path.join(
        "../output", f"year={year}", f"month={month}", f"day={day}"
    )
    os.makedirs(partition_path, exist_ok=True)

    file_path = os.path.join(partition_path, "camera_metrics.jsonl")

    data["system_ingestion_time"] = now.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

    with open(file_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(data) + "\n")

    return data["system_ingestion_time"]


def start_storage_server():
    print("[STORAGE] Khởi động Server Lưu trữ kết quả (Big Data Storage)...")

    # Socket lắng nghe luồng dữ liệu phân tích gửi từ Processor về
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind(("0.0.0.0", MY_PORT))
    server_socket.listen(1)

    print(f"[STORAGE] Đang lắng nghe luồng dữ liệu tại port {MY_PORT}...")

    try:
        conn, addr = server_socket.accept()
        print(f"[STORAGE] Đã kết nối với Server Xử lý tại địa chỉ: {addr}")

        buffer = ""
        while True:
            packet = conn.recv(4096)
            if not packet:
                print("[STORAGE] Server Xử lý đã ngắt kết nối.")
                break

            buffer += packet.decode("utf-8")

            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                if line.strip():
                    try:
                        metadata = json.loads(line)
                        person_count = metadata.get("person_count", 0)

                        ingestion_time = store_metadata_to_datalake(metadata)

                        print(
                            f"[{ingestion_time}] Ghi thành công: Phát hiện {person_count} người hiện diện."
                        )
                    except json.JSONDecodeError:
                        print(
                            "[STORAGE] [ERROR] Không thể giải mã dữ liệu JSON nhận được."
                        )

    except KeyboardInterrupt:
        print("\n[STORAGE] Đang đóng Server lưu trữ dữ liệu theo yêu cầu...")
    finally:
        server_socket.close()
        print("[STORAGE] Server lưu trữ dọn dẹp cổng kết nối hoàn tất.")


if __name__ == "__main__":
    start_storage_server()
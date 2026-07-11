#!/bin/bash

# Hàm dọn dẹp để tự động tắt toàn bộ các server chạy ngầm khi nhấn Ctrl+C
cleanup() {
    echo -e "\n\n[SYSTEM] Đang dừng toàn bộ các dịch vụ hệ thống phân tán..."
    # Tìm và tắt tất cả các tiến trình con được sinh ra từ script này
    jobs -p | xargs kill 2>/dev/null
    echo "[SYSTEM] Đã dọn dẹp và dừng hệ thống thành công."
    exit 0
}

# Đăng ký hàm dọn dẹp bẫy tín hiệu kết thúc (Ctrl+C hoặc tắt Terminal)
trap cleanup SIGINT SIGTERM

echo "======================================================================"
echo "KHỞI CHẠY TỰ ĐỘNG HỆ THỐNG PHÂN TÁN NHẬN DIỆN NGƯỜI THỜI GIAN THỰC"
echo "======================================================================"

# 1. Khởi động Storage Server (Chạy ngầm &)
echo "[1/3] Đang khởi động Storage Server..."
python3 storage_server/storage_service.py > /dev/null 2>&1 &
STORAGE_PID=$!
sleep 1.5 # Chờ 1.5 giây để cổng 5002 được mở hoàn tất

# 2. Khởi động Processing Server (Chạy ngầm &)
echo "[2/3] Đang khởi động Processing Server..."
python3 processing_server/detector_consumer.py &
PROCESSOR_PID=$!
sleep 2 # Chờ 2 giây để cổng 5001 được cấu hình và kết nối đến Storage thành công

# 3. Khởi động Camera Client (Chạy nổi để tương tác trực tiếp)
echo "[3/3] Đang kích hoạt Camera Client..."
echo "----------------------------------------------------------------------"
echo "Nhấn 'q' tại màn hình Live Camera hoặc 'Ctrl + C' tại đây để dừng."
echo "----------------------------------------------------------------------"
python3 camera_client/camera_producer.py

# Nếu trình camera tắt bình thường, kích hoạt dọn dẹp các server ngầm
cleanup
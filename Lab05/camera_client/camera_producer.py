#  Client stream hình ảnh từ Webcam qua mạng Socket

import socket
import struct
import time
import cv2

# Cấu hình địa chỉ kết nối đến Processing Server
PROCESSING_SERVER_IP = "localhost"
PROCESSING_SERVER_PORT = 5001


def start_camera_producer():
    print("[PRODUCER] Khởi động Camera Client...")

    # Khởi tạo camera mặc định của máy tính (0 = webcam tích hợp)
    cap = cv2.VideoCapture(0)
    if not cap.isOpened():
        print(
            "[ERROR] Không thể truy cập vào Camera! Hãy cấp quyền truy cập webcam."
        )
        return

    # Thiết lập độ phân giải để tối ưu tốc độ truyền tải thời gian thực
    cap.set(cv2.CAP_PROP_FRAME_WIDTH, 640) if hasattr(
        cv2, "CAP_PROP_FRAME_WIDTH"
    ) else cap.set(3, 640)
    cap.set(cv2.CAP_PROP_FRAME_HEIGHT, 480) if hasattr(
        cv2, "CAP_PROP_FRAME_HEIGHT"
    ) else cap.set(4, 480)

    # Tạo kết nối Socket đến Server xử lý
    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        client_socket.connect((PROCESSING_SERVER_IP, PROCESSING_SERVER_PORT))
        print(
            f"[PRODUCER] Kết nối thành công đến Processing Server tại {PROCESSING_SERVER_IP}:{PROCESSING_SERVER_PORT}"
        )
    except Exception as e:
        print(f"[ERROR] Không thể kết nối đến Processing Server: {e}")
        cap.release()
        return

    try:
        while True:
            ret, frame = cap.read()
            if not ret:
                print("[WARN] Bị mất khung hình từ camera.")
                break

            # Nén khung hình sang định dạng JPEG để giảm băng thông truyền tải mạng
            # encode_param chất lượng 80% là tối ưu giữa dung lượng và độ rõ nét
            encode_param = [int(cv2.IMWRITE_JPEG_QUALITY), 80]
            result, encoded_frame = cv2.imencode(".jpg", frame, encode_param)

            if not result:
                continue

            # Chuyển đổi mảng dữ liệu ảnh thành chuỗi byte
            data = encoded_frame.tobytes()
            size = len(data)

            # Đóng gói dữ liệu: [Độ dài dữ liệu (4 bytes)] + [Dữ liệu ảnh JPEG (n bytes)]
            # --> giúp bên Server nhận biết chính xác khi nào một bức ảnh được gửi xong
            client_socket.sendall(struct.pack(">I", size) + data)

            # Tần suất gửi ảnh khoảng 20-25 FPS để giảm tải CPU
            time.sleep(0.04)

    except KeyboardInterrupt:
        print("\n[PRODUCER] Đang dừng camera theo yêu cầu người dùng...")
    except Exception as e:
        print(f"[ERROR] Lỗi trong quá trình truyền dữ liệu: {e}")
    finally:
        cap.release()
        client_socket.close()
        print("[PRODUCER] Đã giải phóng camera và đóng kết nối thành công.")


if __name__ == "__main__":
    start_camera_producer()
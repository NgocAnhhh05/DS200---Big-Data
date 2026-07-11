#  Server AI nhận diện người thời gian thực và sinh metadata phân tích

import json
import socket
import struct
import cv2
import numpy as np

# Cấu hình cổng kết nối
MY_PORT = 5001
STORAGE_SERVER_IP = "localhost"
STORAGE_SERVER_PORT = 5002


def start_processing_server():
    print("[PROCESSOR] Khởi động Server xử lý hình ảnh và nhận diện người...")

    hog = cv2.HOGDescriptor()
    hog.setSVMDetector(cv2.HOGDescriptor_getDefaultPeopleDetector())

    # Socket nghe tín hiệu camera truyền về
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind(("0.0.0.0", MY_PORT))
    server_socket.listen(1)
    print(f"[PROCESSOR] Đang lắng nghe kết nối từ Camera tại port {MY_PORT}...")

    # Storage Server để sẵn sàng lưu trữ kết quả phân tích
    storage_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        storage_socket.connect((STORAGE_SERVER_IP, STORAGE_SERVER_PORT))
        print(
            f"[PROCESSOR] Kết nối thành công tới Storage Server tại {STORAGE_SERVER_IP}:{STORAGE_SERVER_PORT}"
        )
    except Exception as e:
        print(
            f"[WARN] Không thể kết nối tới Storage Server: {e}. Hệ thống sẽ chỉ hiển thị nhận diện tại chỗ"
        )
        storage_socket = None

    conn, addr = server_socket.accept()
    print(f"[PROCESSOR] Đã chấp nhận luồng camera truyền từ địa chỉ: {addr}")

    data_buffer = b""
    payload_size = struct.calcsize(">I")

    try:
        while True:
            # Nhận header kích thước ảnh (the first 4 byte)
            while len(data_buffer) < payload_size:
                packet = conn.recv(4096)
                if not packet:
                    break
                data_buffer += packet

            if len(data_buffer) < payload_size:
                print("[PROCESSOR] Kết nối luồng Camera đã bị ngắt")
                break

            # Giải mã độ dài ảnh từ buffer nhận được
            packed_msg_size = data_buffer[:payload_size]
            data_buffer = data_buffer[payload_size:]
            msg_size = struct.unpack(">I", packed_msg_size)[0]

            # Nhận đủ dung lượng byte của ảnh JPEG
            while len(data_buffer) < msg_size:
                packet = conn.recv(4096)
                if not packet:
                    break
                data_buffer += packet

            if len(data_buffer) < msg_size:
                break

            msg_data = data_buffer[:msg_size]
            data_buffer = data_buffer[msg_size:]

            # Giải nén mảng byte JPEG ngược lại thành ma trận điểm ảnh OpenCV
            nparr = np.frombuffer(msg_data, dtype=np.uint8)
            frame = cv2.imdecode(nparr, cv2.IMREAD_COLOR)

            if frame is None:
                continue

            # HOG Person Detector here
            boxes, weights = hog.detectMultiScale(
                frame, winStride=(8, 8), padding=(8, 8), scale=1.05
            )

            # Lọc các bounding box bị chồng = Non-Maximum Suppression
            # --> đếm chính xác số người thực tế, tránh một người bị vẽ nhiều khung
            boxes = np.array([[x, y, x + w, y + h] for (x, y, w, h) in boxes])
            pick = []
            if len(boxes) > 0:
                # Tính toán NMS cơ bản
                x1 = boxes[:, 0]
                y1 = boxes[:, 1]
                x2 = boxes[:, 2]
                y2 = boxes[:, 3]
                area = (x2 - x1 + 1) * (y2 - y1 + 1)
                idxs = np.argsort(y2)

                while len(idxs) > 0:
                    last = len(idxs) - 1
                    i = idxs[last]
                    pick.append(i)
                    xx1 = np.maximum(x1[i], x1[idxs[:last]])
                    yy1 = np.maximum(y1[i], y1[idxs[:last]])
                    xx2 = np.minimum(x2[i], x2[idxs[:last]])
                    yy2 = np.minimum(y2[i], y2[idxs[:last]])
                    w_overlap = np.maximum(0, xx2 - xx1 + 1)
                    h_overlap = np.maximum(0, yy2 - yy1 + 1)
                    overlap = (w_overlap * h_overlap) / area[idxs[:last]]
                    idxs = np.delete(
                        idxs,
                        np.concatenate(
                            ([last], np.where(overlap > 0.3)[0])
                        ),  # Threshold trùng lặp = 30%
                    )

            final_boxes = boxes[pick] if len(boxes) > 0 else []
            person_count = len(final_boxes)

            # Vẽ từng bounding box người tìm thấy
            for x1, y1, x2, y2 in final_boxes:
                cv2.rectangle(frame, (x1, y1), (x2, y2), (0, 255, 0), 2)
                cv2.putText(
                    frame,
                    "Person",
                    (x1, y1 - 10),
                    cv2.FONT_HERSHEY_SIMPLEX,
                    0.5,
                    (0, 255, 0),
                    1,
                )

            # In thông tin tổng quan lên góc trái phía trên màn hình live camera
            cv2.putText(
                frame,
                f"Live Count: {person_count}",
                (20, 40),
                cv2.FONT_HERSHEY_SIMPLEX,
                1,
                (0, 0, 255),
                2,
            )
            cv2.imshow("Processing Server - Realtime AI Detection", frame)

            # Tạo gói tin Metadata JSON gửi về Storage Server
            metadata = {
                "timestamp": cv2.getTickCount(),  # Định danh thời gian xử lý khung hình
                "person_count": person_count,
                "bounding_boxes": [
                    [int(x1), int(y1), int(x2 - x1), int(y2 - y1)]
                    for (x1, y1, x2, y2) in final_boxes
                ],
            }

            # Gửi thông tin sang Storage Server qua Socket if server is working 
            if storage_socket:
                try:
                    json_data = (json.dumps(metadata) + "\n").encode("utf-8")
                    storage_socket.sendall(json_data)
                except Exception as e:
                    print(f"[WARN] Lỗi mất kết nối lưu trữ: {e}")
                    storage_socket = None

            # Nhấn phím 'q' trên màn hình live camera để thoát hệ thống nhanh
            if cv2.waitKey(1) & 0xFF == ord("q"):
                break

    except KeyboardInterrupt:
        print("\n[PROCESSOR] Đang dừng Server nhận diện theo yêu cầu...")
    finally:
        conn.close()
        server_socket.close()
        if storage_socket:
            storage_socket.close()
        cv2.destroyAllWindows()
        print("[PROCESSOR] Đã đóng tất cả các cổng kết nối và dọn dẹp bộ nhớ.")


if __name__ == "__main__":
    start_processing_server()
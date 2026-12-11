# EE4266 – Dự án học tập (Nhóm 02)

## 1. Phiên bản môi trường & thư viện sử dụng
* **ESP-IDF:** v5.4.4
* **esp-mqtt:** v5.4.4
* **libcoap:** 4.3.5
* **Python:** 3.11.2
* **aiocoap:** 0.4.17
* **paho-mqtt:** 2.1.0
* **Mosquitto:** 2.0.22

## 2. Nguồn của mã tham khảo
* **ESP-IDF & esp-mqtt:** (`esp-idf/examples/protocols/mqtt`).
* **Cấu hình mạng (`tc netem` / `ifb`):** Phụ lục B của đề bài dự án EE4266 
* **Mã nguồn nhóm tự phát triển:** Firmware ESP32, Logger, kịch bản điều khiển và xử lý phân tích số liệu.

## 3. Sử dụng AI
Nhóm sử dụng **Google Gemini** để hỗ trợ gợi ý viết/gỡ lỗi mã nguồn (ESP32, Bridge, Logger), tra cứu cấu hình mạng (`tc netem`, `tcpdump`), phân tích dữ liệu đo. Toàn bộ dữ liệu đo (`log`, `.pcap`, `run.json`) đều được thu thập trực tiếp từ hệ thống thực nghiệm của nhóm, không dùng AI tạo, sửa hay chỉnh dữ liệu.
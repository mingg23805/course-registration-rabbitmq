# Bài tập: thông báo đăng ký môn (RabbitMQ)

## Yêu cầu

- Python 3.10+ và Docker Desktop.
- Cài thư viện: `python -m pip install -r requirements.txt`.
- Khởi động RabbitMQ: `docker compose up -d`; chờ container khỏe.
- Tạo topology một lần: `python app.py setup`.

RabbitMQ Management UI: http://localhost:15672 (đăng nhập `student` / `student`).

## Bốn chương trình nhỏ

Có bốn chương trình chạy riêng: `dang_ky.py` (Đăng ký), `email_service.py` (Email), `hoc_phi.py` (Học phí) và `thoi_khoa_bieu.py` (Thời khóa biểu). Phần kết nối RabbitMQ và lưu trữ dùng chung nằm trong `app.py`. Mỗi thông báo JSON có `student_id`, `course_id`, `credits` và `notification_id`.

Ví dụ, mở ba cửa sổ terminal và chạy lần lượt:

```powershell
python email_service.py
python hoc_phi.py
python thoi_khoa_bieu.py
```

Ở cửa sổ thứ tư, đăng ký:

```powershell
python dang_ky.py --student SV001 --course CS101 --credits 3
```

Mỗi dịch vụ có một durable queue riêng (`q.email`, `q.tuition`, `q.schedule`) được bind vào fanout exchange `course.registration`. Publisher gửi message persistent. Có thể gửi lại đúng thông báo cũ bằng `python app.py resend <notification_id>`; mã này được in khi đăng ký và lưu trong `data/notifications.jsonl`. Học phí tính 100.000 VND/tín chỉ; xem tổng đã nhận bằng `python hoc_phi.py --total --student SV001`. Xem danh sách môn bằng `python thoi_khoa_bieu.py --list`.

## Trả lời câu hỏi

1. **Có.** Khi ba consumer đang chạy, fanout exchange đưa một bản tin vào từng hàng đợi riêng nên Email, Học phí và Thời khóa biểu đều nhận cùng thông báo.

   ![Ảnh chụp bằng chứng câu 1](screenshots/cau-1.png)

2. **Nếu cả ba cùng đọc một hàng đợi thì mỗi thông báo chỉ được giao cho một consumer trong nhóm.** RabbitMQ chia tải giữa các competing consumers; muốn cả ba xử lý cùng tin thì mỗi dịch vụ cần một hàng đợi riêng.

   ![Ảnh chụp bằng chứng câu 2](screenshots/cau-2.png)

3. **Có, với cấu hình này.** `q.tuition` là durable và message persistent, nên năm tin được giữ khi consumer tắt rồi xử lý khi bật lại. Nếu dùng queue tạm hoặc message không persistent thì cần đổi sang durable queue và persistent message.

   ![Ảnh chụp bằng chứng câu 3](screenshots/cau-3.png)

4. **Không cần sửa chương trình Đăng ký.** Tạo queue riêng cho Thống kê và bind vào fanout exchange `course.registration`; publisher vẫn phát cùng sự kiện.

   ![Ảnh chụp bằng chứng câu 4](screenshots/cau-4.png)

5. **Không, nếu dùng `notification_id` để chống xử lý lặp.** Học phí lưu ID đã xử lý bằng khóa chính trong SQLite và chỉ cộng khi ID mới; gửi lại cùng tin nên tổng không đổi.

   ![Ảnh chụp bằng chứng câu 5](screenshots/cau-5.png)

## Ảnh chụp màn hình

Ảnh được tạo từ đầu ra console thu được khi chạy các tình huống với RabbitMQ thật. Có thể chạy lại toàn bộ năm tình huống bằng `python work/demo.py` sau khi khởi động Docker Compose; script lưu transcript trong `work/logs/`.

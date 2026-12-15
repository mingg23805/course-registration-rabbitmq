"""Chương trình Học phí: nhận sự kiện, cộng tiền và chống cộng trùng."""
import argparse

from app import consume, show_tuition

parser = argparse.ArgumentParser(description="Dịch vụ tính học phí")
parser.add_argument("--total", action="store_true", help="In tổng học phí thay vì chạy consumer")
parser.add_argument("--student", help="Lọc theo mã sinh viên khi dùng --total")
parser.add_argument("--queue", help="Ghi đè hàng đợi để thử consumer chung")
args = parser.parse_args()
if args.total:
    show_tuition(args.student)
else:
    consume("tuition", args.queue)

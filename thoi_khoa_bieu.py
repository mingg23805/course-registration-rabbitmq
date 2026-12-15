"""Chương trình Thời khóa biểu: lưu môn nhận được hoặc in danh sách môn."""
import argparse

from app import consume, show_schedule

parser = argparse.ArgumentParser(description="Dịch vụ thời khóa biểu")
parser.add_argument("--list", action="store_true", help="In danh sách môn đã nhận")
parser.add_argument("--queue", help="Ghi đè hàng đợi để thử consumer chung")
args = parser.parse_args()
if args.list:
    show_schedule()
else:
    consume("schedule", args.queue)

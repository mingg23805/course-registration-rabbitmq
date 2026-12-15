"""Chương trình Đăng ký: tạo và phát thông báo đăng ký môn."""
import argparse

from app import register

parser = argparse.ArgumentParser(description="Đăng ký môn và gửi thông báo")
parser.add_argument("--student", required=True, help="Mã sinh viên")
parser.add_argument("--course", required=True, help="Mã môn học")
parser.add_argument("--credits", required=True, type=int, help="Số tín chỉ")
args = parser.parse_args()
if args.credits < 1:
    parser.error("Số tín chỉ phải lớn hơn 0")
register(args.student, args.course, args.credits)

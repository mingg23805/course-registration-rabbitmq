"""Chương trình Email: nhận sự kiện và in xác nhận gửi email."""
import argparse

from app import consume

parser = argparse.ArgumentParser(description="Dịch vụ gửi email")
parser.add_argument("--queue", help="Ghi đè hàng đợi để thử consumer chung")
args = parser.parse_args()
consume("email", args.queue)

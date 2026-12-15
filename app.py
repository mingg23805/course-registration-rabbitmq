"""Bộ mô phỏng đăng ký môn học dùng RabbitMQ fanout."""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pika

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
EXCHANGE = "course.registration"
QUEUES = {"email": "q.email", "tuition": "q.tuition", "schedule": "q.schedule"}
OPTIONAL_SERVICES = {"statistics": "q.statistics"}
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://student:student@localhost:5672/%2F")
TUITION_PRICE_PER_CREDIT = 100_000


def connection() -> pika.BlockingConnection:
    params = pika.URLParameters(RABBITMQ_URL)
    params.heartbeat = 30
    return pika.BlockingConnection(params)


def declare_topology(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    channel.exchange_declare(exchange=EXCHANGE, exchange_type="fanout", durable=True)
    for queue in QUEUES.values():
        channel.queue_declare(queue=queue, durable=True)
        channel.queue_bind(queue=queue, exchange=EXCHANGE)


def setup() -> None:
    with connection() as conn:
        declare_topology(conn.channel())
    print("Đã tạo fanout exchange và 3 hàng đợi bền: q.email, q.tuition, q.schedule")


def store_event(event: dict) -> None:
    DATA.mkdir(exist_ok=True)
    with (DATA / "notifications.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(event, ensure_ascii=False) + "\n")


def publish(event: dict) -> None:
    with connection() as conn:
        channel = conn.channel()
        declare_topology(channel)
        channel.basic_publish(
            exchange=EXCHANGE,
            routing_key="",
            body=json.dumps(event, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,
                content_type="application/json",
                message_id=event["notification_id"],
            ),
            mandatory=True,
        )


def register(student: str, course: str, credits: int) -> dict:
    event = {
        "notification_id": str(uuid.uuid4()),
        "student_id": student,
        "course_id": course,
        "credits": credits,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    store_event(event)
    publish(event)
    print("Đã đăng ký và phát thông báo:")
    print(json.dumps(event, ensure_ascii=False, indent=2))
    return event


def resend(notification_id: str) -> None:
    path = DATA / "notifications.jsonl"
    if not path.exists():
        raise SystemExit("Chưa có thông báo nào để gửi lại.")
    for line in path.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        if event["notification_id"] == notification_id:
            publish(event)
            print(f"Đã gửi lại thông báo cũ: {notification_id}")
            return
    raise SystemExit(f"Không tìm thấy notification_id={notification_id}")


def init_db() -> sqlite3.Connection:
    DATA.mkdir(exist_ok=True)
    db = sqlite3.connect(DATA / "processed.db")
    db.execute("CREATE TABLE IF NOT EXISTS processed (service TEXT NOT NULL, notification_id TEXT NOT NULL, PRIMARY KEY(service, notification_id))")
    db.execute("CREATE TABLE IF NOT EXISTS schedule (student_id TEXT, course_id TEXT, credits INTEGER, notification_id TEXT UNIQUE)")
    db.commit()
    return db


def process(service: str, event: dict) -> str:
    if service == "email":
        return f"Đã gửi email cho SV {event['student_id']} về môn {event['course_id']} ({event['credits']} tín chỉ)."
    if service == "tuition":
        amount = event["credits"] * TUITION_PRICE_PER_CREDIT
        return f"Học phí SV {event['student_id']}, môn {event['course_id']}: {event['credits']} × {TUITION_PRICE_PER_CREDIT:,} = {amount:,} VND."
    if service == "schedule":
        return f"Đã thêm môn {event['course_id']} ({event['credits']} tín chỉ) cho SV {event['student_id']} vào thời khóa biểu."
    return f"Thống kê: môn {event['course_id']} có thêm 1 lượt đăng ký (SV {event['student_id']})."


def consume(service: str, queue_override: str | None = None) -> None:
    queue = queue_override or QUEUES.get(service, OPTIONAL_SERVICES.get(service))
    db = init_db()
    conn = connection()
    channel = conn.channel()
    declare_topology(channel)
    # Hàng đợi thử nghiệm có thể dùng chung để minh họa competing consumers.
    channel.queue_declare(queue=queue, durable=True)
    channel.basic_qos(prefetch_count=1)
    if queue_override or service in OPTIONAL_SERVICES:
        channel.queue_bind(queue=queue, exchange=EXCHANGE)
    print(f"[{service}] Đang chờ tại {queue}; Ctrl+C để dừng.", flush=True)

    def callback(ch, method, properties, body):
        event = json.loads(body.decode("utf-8"))
        notification_id = event["notification_id"]
        try:
            # Idempotency: chỉ ghi nhận/xử lý notification_id một lần ở từng dịch vụ.
            with db:
                cur = db.execute("INSERT OR IGNORE INTO processed(service, notification_id) VALUES (?, ?)", (service, notification_id))
                first_time = cur.rowcount == 1
                if first_time and service == "schedule":
                    db.execute(
                        "INSERT OR IGNORE INTO schedule(student_id, course_id, credits, notification_id) VALUES (?, ?, ?, ?)",
                        (event["student_id"], event["course_id"], event["credits"], notification_id),
                    )
                if first_time and service == "tuition":
                    db.execute("CREATE TABLE IF NOT EXISTS tuition_total (student_id TEXT PRIMARY KEY, amount INTEGER NOT NULL)")
                    db.execute(
                        "INSERT INTO tuition_total(student_id, amount) VALUES (?, ?) ON CONFLICT(student_id) DO UPDATE SET amount=amount+excluded.amount",
                        (event["student_id"], event["credits"] * TUITION_PRICE_PER_CREDIT),
                    )
            if first_time:
                print(f"[{service}] {process(service, event)} [id={notification_id}]", flush=True)
            else:
                print(f"[{service}] Bỏ qua thông báo trùng [id={notification_id}]", flush=True)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            raise

    channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=False)
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
    finally:
        conn.close()
        db.close()


def show_schedule() -> None:
    db = init_db()
    rows = db.execute("SELECT student_id, course_id, credits FROM schedule ORDER BY rowid").fetchall()
    print("Danh sách môn trong thời khóa biểu:")
    if not rows:
        print("(chưa có môn)")
    for student, course, credits in rows:
        print(f"SV {student}: {course} — {credits} tín chỉ")
    db.close()


def show_tuition(student: str | None) -> None:
    db = init_db()
    if student:
        rows = db.execute("SELECT student_id, amount FROM tuition_total WHERE student_id=?", (student,)).fetchall()
    else:
        rows = db.execute("SELECT student_id, amount FROM tuition_total ORDER BY student_id").fetchall()
    print("Tổng học phí đã ghi nhận:")
    for sid, amount in rows:
        print(f"SV {sid}: {amount:,} VND")
    db.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Đăng ký môn học qua RabbitMQ")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("setup", help="Tạo exchange và các hàng đợi")
    reg = sub.add_parser("register", help="Đăng ký môn và phát thông báo")
    reg.add_argument("--student", required=True)
    reg.add_argument("--course", required=True)
    reg.add_argument("--credits", required=True, type=int)
    old = sub.add_parser("resend", help="Gửi lại thông báo cũ")
    old.add_argument("notification_id")
    con = sub.add_parser("consume", help="Chạy dịch vụ nhận thông báo")
    con.add_argument("service", choices=(*QUEUES, *OPTIONAL_SERVICES))
    con.add_argument("--queue", help="Ghi đè tên hàng đợi để thử consumer chung")
    sub.add_parser("schedule", help="In danh sách môn")
    tuition = sub.add_parser("tuition", help="In tổng học phí")
    tuition.add_argument("--student")
    args = parser.parse_args()
    if args.command == "setup":
        setup()
    elif args.command == "register":
        if args.credits < 1:
            raise SystemExit("Số tín chỉ phải lớn hơn 0.")
        register(args.student, args.course, args.credits)
    elif args.command == "resend":
        resend(args.notification_id)
    elif args.command == "consume":
        consume(args.service, args.queue)
    elif args.command == "schedule":
        show_schedule()
    elif args.command == "tuition":
        show_tuition(args.student)


if __name__ == "__main__":
    try:
        main()
    except pika.exceptions.AMQPConnectionError:
        print("Không kết nối được RabbitMQ. Hãy chạy: docker compose up -d", file=sys.stderr)
        raise SystemExit(1)

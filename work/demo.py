"""Run live RabbitMQ scenarios and save console evidence for README screenshots."""
from __future__ import annotations

import base64
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable
LOGS = ROOT / "work" / "logs"
LOGS.mkdir(parents=True, exist_ok=True)


def cli(*args: str) -> str:
    script = "dang_ky.py" if args and args[0] == "register" else "app.py"
    argv = list(args[1:]) if script == "dang_ky.py" else list(args)
    p = subprocess.run([PY, "-X", "utf8", script, *argv], cwd=ROOT, text=True, encoding="utf-8", capture_output=True, check=True)
    return p.stdout.strip()


def start_consumer(name: str, service: str, *args: str):
    f = (LOGS / f"{name}.txt").open("w", encoding="utf-8")
    scripts = {"email": "email_service.py", "tuition": "hoc_phi.py", "schedule": "thoi_khoa_bieu.py"}
    command = [PY, "-X", "utf8"]
    if service in scripts:
        command.extend([scripts[service], *args])
    else:
        command.extend(["app.py", "consume", service, *args])
    p = subprocess.Popen(command, cwd=ROOT, stdout=f, stderr=subprocess.STDOUT)
    p._evidence_file = f
    target = f"Đang chờ tại"
    for _ in range(100):
        if p.poll() is not None:
            raise RuntimeError((LOGS / f"{name}.txt").read_text(encoding="utf-8"))
        if target in (LOGS / f"{name}.txt").read_text(encoding="utf-8"):
            return p
        time.sleep(.1)
    raise TimeoutError(f"Consumer {name} did not start")


def stop(*procs):
    for p in procs:
        if p and p.poll() is None:
            p.terminate()
    for p in procs:
        if p:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
            p._evidence_file.close()


def queue_depth(name: str) -> int:
    req = urllib.request.Request(
        f"http://localhost:15672/api/queues/%2F/{name}",
        headers={"Authorization": "Basic " + base64.b64encode(b"student:student").decode()},
    )
    with urllib.request.urlopen(req, timeout=5) as response:
        return json.load(response)["messages_ready"]


def wait_empty(name: str):
    for _ in range(100):
        if queue_depth(name) == 0:
            return
        time.sleep(.1)
    raise TimeoutError(f"{name} was not drained")


def read(name: str) -> str:
    return (LOGS / f"{name}.txt").read_text(encoding="utf-8").strip()


def save_evidence(title: str, sections: list[tuple[str, str]], filename: str):
    outdir = ROOT / "screenshots"
    outdir.mkdir(exist_ok=True)
    lines = [title, "RabbitMQ live demo | Python consumer output", "=" * 78]
    for header, content in sections:
        lines.extend(["", f"$ {header}", *(content.splitlines() if content else ["(không có đầu ra)"])])
    text = "\n".join(lines)
    (LOGS / filename.replace(".png", ".txt")).write_text(text, encoding="utf-8")
    # Draw an image of the captured real terminal transcript for embedding in README.
    from PIL import Image, ImageDraw, ImageFont
    font_path = "C:/Windows/Fonts/consola.ttf"
    font = ImageFont.truetype(font_path, 17)
    bold = ImageFont.truetype("C:/Windows/Fonts/consolab.ttf", 19)
    width, margin, line_h = 1500, 36, 25
    wrapped = []
    for line in lines:
        while len(line) > 115:
            wrapped.append(line[:115]); line = "  " + line[115:]
        wrapped.append(line)
    img = Image.new("RGB", (width, max(280, 95 + line_h * len(wrapped))), "#10141c")
    draw = ImageDraw.Draw(img)
    draw.rounded_rectangle((18, 18, width - 18, 62), radius=12, fill="#202938")
    draw.ellipse((34, 34, 47, 47), fill="#ff6258")
    draw.ellipse((57, 34, 70, 47), fill="#ffbd2e")
    draw.ellipse((80, 34, 93, 47), fill="#28c840")
    draw.text((115, 27), title, font=bold, fill="#f2f5fb")
    y = 82
    for index, line in enumerate(wrapped):
        color = "#74d99f" if line.startswith("$") else "#d6deeb"
        draw.text((margin, y), line, font=bold if index == 0 else font, fill=color)
        y += line_h
    img.save(outdir / filename)


def main():
    cli("setup")
    data = ROOT / "data"
    data.mkdir(exist_ok=True)
    for pattern in ("*.db", "*.jsonl"):
        for saved in data.glob(pattern):
            saved.unlink()
    queues = subprocess.run(
        ["docker", "exec", "dang-ky-mon-rabbitmq", "rabbitmqctl", "list_queues", "--silent", "name"],
        cwd=ROOT, text=True, encoding="utf-8", capture_output=True, check=True,
    ).stdout.splitlines()
    for queue in queues:
        if queue in {"q.email", "q.tuition", "q.schedule", "q.shared", "q.statistics"}:
            subprocess.run(["docker", "exec", "dang-ky-mon-rabbitmq", "rabbitmqctl", "purge_queue", queue], cwd=ROOT, capture_output=True, check=True)

    # Q1: three independent subscribers receive one published event.
    procs = [start_consumer(k, k) for k in ("email", "tuition", "schedule")]
    event = cli("register", "--student", "SV101", "--course", "CS101", "--credits", "3")
    time.sleep(1.5)
    stop(*procs)
    save_evidence("Câu 1 — Fanout giao một bản cho mỗi hàng đợi dịch vụ", [
        ("python dang_ky.py --student SV101 --course CS101 --credits 3", event),
        ("q.email / q.tuition / q.schedule", "\n".join(read(k) for k in ("email", "tuition", "schedule"))),
    ], "cau-1.png")

    # Q2: three competing consumers share one queue, exactly one gets a copy.
    procs = [start_consumer(f"shared-{k}", k, "--queue", "q.shared") for k in ("email", "tuition", "schedule")]
    event = cli("register", "--student", "SV202", "--course", "CS202", "--credits", "2")
    time.sleep(1.5)
    stop(*procs)
    received = [(k, read(f"shared-{k}")) for k in ("email", "tuition", "schedule")]
    save_evidence("Câu 2 — Ba competing consumers cùng đọc q.shared", [
        ("python dang_ky.py --student SV202 --course CS202 --credits 2", event),
        ("Đầu ra của 3 consumer cùng queue", "\n".join(f"{k}: {out or '(không nhận bản này)'}" for k, out in received)),
    ], "cau-2.png")

    # Q3: leave tuition queue without a consumer, publish five events, then resume.
    subprocess.run(["docker", "exec", "dang-ky-mon-rabbitmq", "rabbitmqctl", "purge_queue", "q.tuition"], cwd=ROOT, capture_output=True, check=True)
    procs = [start_consumer(k, k) for k in ("email", "schedule")]
    events = [cli("register", "--student", "SV303", "--course", f"CS30{i}", "--credits", str(i)) for i in range(1, 6)]
    time.sleep(1.5)
    for _ in range(100):
        before = queue_depth("q.tuition")
        if before == 5:
            break
        time.sleep(.1)
    if before != 5:
        raise RuntimeError(f"Expected five queued tuition messages, found {before}")
    tuition = start_consumer("tuition-resumed", "tuition")
    for _ in range(100):
        if read("tuition-resumed").count("Học phí SV") >= 5:
            break
        time.sleep(.1)
    wait_empty("q.tuition")
    stop(*procs, tuition)
    save_evidence("Câu 3 — Học phí offline rồi nhận đủ 5 thông báo", [
        ("Năm lần đăng ký trong lúc consumer học phí tắt", "\n".join(e.splitlines()[0] for e in events)),
        ("RabbitMQ messages_ready trước khi bật lại", f"q.tuition = {before}"),
        ("Đầu ra khi bật lại consumer học phí", read("tuition-resumed")),
        ("RabbitMQ messages_ready sau khi xử lý", f"q.tuition = {queue_depth('q.tuition')}"),
    ], "cau-3.png")

    # Q4: add a new subscriber without changing the registration publisher.
    stats_consumers = [start_consumer("statistics", "statistics")]
    stats_consumers.extend(start_consumer(k, k) for k in ("email", "tuition", "schedule"))
    event = cli("register", "--student", "SV404", "--course", "CS404", "--credits", "4")
    time.sleep(1)
    stop(*stats_consumers)
    save_evidence("Câu 4 — Dịch vụ Thống kê mới tự bind exchange", [
        ("Lệnh publisher hiện có, không thay đổi", "python dang_ky.py --student SV404 --course CS404 --credits 4\n" + event),
        ("python app.py consume statistics", read("statistics")),
    ], "cau-4.png")

    # Q5: resend exactly the same event; tuition should count it once.
    tuition = start_consumer("tuition-dedup", "tuition")
    first = cli("register", "--student", "SV505", "--course", "CS505", "--credits", "3")
    event = json.loads(first.split("\n", 1)[1])
    time.sleep(.8)
    resent = cli("resend", event["notification_id"])
    time.sleep(1)
    total = cli("tuition", "--student", "SV505")
    stop(tuition)
    save_evidence("Câu 5 — Gửi lại notification_id cũ không cộng học phí lần hai", [
        ("Đăng ký và mã thông báo", first),
        ("Gửi lại cùng mã", resent),
        ("Log consumer và tổng học phí cuối", read("tuition-dedup") + "\n" + total),
    ], "cau-5.png")

    print("Đã hoàn tất năm tình huống. Ảnh chụp:")
    for i in range(1, 6):
        print(ROOT / "screenshots" / f"cau-{i}.png")


if __name__ == "__main__":
    main()

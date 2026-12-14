#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
零依赖大屏服务：只用 Python 标准库
- 后台每 15 秒从 4 个 Kafka topic 重新消费一次（真实订阅，不是读本地文件）
- HTTP 8000 端口提供 index.html 与 /api/data
"""
import json
import os
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

CONSUMER = os.path.expanduser(
    "~/kafka_2.11-2.0.0/bin/kafka-console-consumer.sh")
BASE = os.path.dirname(os.path.abspath(__file__))

TOPICS = {
    "daily":       "kyc_daily",
    "doc_type":    "kyc_doc_type",
    "doc_result":  "kyc_doc_result",
    "face_result": "kyc_face_result",
}

CACHE = {k: [] for k in TOPICS}
UPDATED = "尚未取数"
LOCK = threading.Lock()


def consume(topic):
    """调用 Kafka 自带 console consumer 订阅一个 topic，返回 JSON 列表"""
    cmd = [CONSUMER,
           "--bootstrap-server", "localhost:9092",
           "--topic", topic,
           "--from-beginning",
           "--timeout-ms", "3000"]
    try:
        p = subprocess.run(cmd, stdout=subprocess.PIPE,
                           stderr=subprocess.DEVNULL,
                           text=True, timeout=30)
    except Exception as e:
        print("消费失败", topic, e, flush=True)
        return []
    rows = []
    for line in p.stdout.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return rows


def refresher():
    """常驻线程：周期性重新订阅，模拟持续消费"""
    global CACHE, UPDATED
    while True:
        fresh = {name: consume(t) for name, t in TOPICS.items()}
        with LOCK:
            CACHE = fresh
            UPDATED = time.strftime("%Y-%m-%d %H:%M:%S")
        print("已刷新", {k: len(v) for k, v in fresh.items()},
              UPDATED, flush=True)
        time.sleep(15)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith("/api/data"):
            with LOCK:
                body = json.dumps({"updated": UPDATED, "data": CACHE},
                                  ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type",
                             "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(body)
            return
        try:
            with open(os.path.join(BASE, "index.html"), "rb") as f:
                html = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(html)
        except FileNotFoundError:
            self.send_error(404, "index.html not found")

    def log_message(self, fmt, *args):
        pass  # 静音访问日志，终端只保留刷新记录


if __name__ == "__main__":
    first = {name: consume(t) for name, t in TOPICS.items()}
    with LOCK:
        CACHE, UPDATED = first, time.strftime("%Y-%m-%d %H:%M:%S")
    print("首次取数", {k: len(v) for k, v in first.items()}, flush=True)
    threading.Thread(target=refresher, daemon=True).start()
    print("大屏地址: http://localhost:8000", flush=True)
    HTTPServer(("0.0.0.0", 8000), Handler).serve_forever()

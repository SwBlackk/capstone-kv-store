#!/usr/bin/env python3
from collections import deque
import json
import queue
import threading
import time
import urllib.error
import urllib.request


def raw_request(base_url, method, path, payload=None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(f"{base_url}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8")), dict(resp.headers)
    except urllib.error.HTTPError as e:
        body = json.loads(e.read().decode("utf-8"))
        return e.code, body, dict(e.headers)


class QueuedRateLimitedClient:
    """Клієнтський обмежувач частоти (4 req/min) із FIFO-чергою для запитів понад квоту."""

    def __init__(self, base_url, limit_per_min=4, window_sec=60.0):
        self.base_url = base_url
        self.limit = limit_per_min
        self.window_sec = window_sec
        self.sent_timestamps = deque()
        self.task_queue = queue.Queue()
        self.results = []
        self._stop = threading.Event()
        self.worker = threading.Thread(target=self._process_queue, daemon=True)
        self.worker.start()

    def enqueue(self, req_id, method, path, payload=None):
        enqueued_at = time.time()
        self.task_queue.put((req_id, method, path, payload, enqueued_at))
        print(f"  [QUEUE] Запит #{req_id} додано в клієнтську чергу (розмір черги: {self.task_queue.qsize()})", flush=True)

    def _process_queue(self):
        while not self._stop.is_set() or not self.task_queue.empty():
            try:
                req_id, method, path, payload, enqueued_at = self.task_queue.get(timeout=0.2)
            except queue.Empty:
                continue

            now = time.time()
            while self.sent_timestamps and (now - self.sent_timestamps[0]) >= self.window_sec:
                self.sent_timestamps.popleft()

            if len(self.sent_timestamps) >= self.limit:
                wait_sec = self.window_sec - (now - self.sent_timestamps[0]) + 0.3
                print(
                    f"  [THROTTLE-WAIT] Ліміт клієнта {self.limit} req/min вичерпано. "
                    f"Запит #{req_id} очікує в черзі {wait_sec:.1f} с...",
                    flush=True,
                )
                time.sleep(max(0.0, wait_sec))
                now = time.time()
                while self.sent_timestamps and (now - self.sent_timestamps[0]) >= self.window_sec:
                    self.sent_timestamps.popleft()

            self.sent_timestamps.append(time.time())
            status, body, _ = raw_request(self.base_url, method, path, payload)
            waited = time.time() - enqueued_at
            print(
                f"  [SENT] Запит #{req_id} виконано -> HTTP {status} "
                f"(час у черзі: {waited:.2f} с, shard={body.get('shard_id')})",
                flush=True,
            )
            self.results.append((req_id, status, waited))
            self.task_queue.task_done()

    def wait_all(self):
        self.task_queue.join()
        self._stop.set()
        self.worker.join(timeout=2.0)
        return self.results


def simulate_algorithms():
    """Порівняння 4 алгоритмів на тестовому трафіку: сплеск на межі вікна (t=55..65 с)."""
    # 4 запити наприкінці першої хвилини + 4 запити на початку другої хвилини (разом 8 за 10 с)
    arrival_times = [55.0, 56.0, 57.0, 58.0, 61.0, 62.0, 63.0, 64.0]
    limit = 5
    window = 60.0

    # 1. Fixed Window
    fw_counts = {}
    fw_ok = 0
    for t in arrival_times:
        bucket = int(t // window)
        if fw_counts.get(bucket, 0) < limit:
            fw_counts[bucket] = fw_counts.get(bucket, 0) + 1
            fw_ok += 1

    # 2. Sliding Window Log
    sw_log = deque()
    sw_ok = 0
    for t in arrival_times:
        while sw_log and (t - sw_log[0]) >= window:
            sw_log.popleft()
        if len(sw_log) < limit:
            sw_log.append(t)
            sw_ok += 1

    # 3. Token Bucket (capacity=5, refill=5/60 tokens/sec)
    tokens = float(limit)
    last_t = arrival_times[0]
    tb_ok = 0
    for t in arrival_times:
        tokens = min(float(limit), tokens + (t - last_t) * (limit / window))
        last_t = t
        if tokens >= 1.0:
            tokens -= 1.0
            tb_ok += 1

    # 4. Leaky Bucket (capacity=5, leak=1 req / 12s -> фіксований вихідний темп)
    water = 0.0
    last_t = arrival_times[0]
    lb_ok = 0
    for t in arrival_times:
        water = max(0.0, water - (t - last_t) * (limit / window))
        last_t = t
        if water + 1.0 <= float(limit):
            water += 1.0
            lb_ok += 1

    print("\n" + "=" * 74)
    print("3. ПОРІВНЯННЯ АЛГОРИТМІВ (ліміт 5 req/min, сплеск 8 запитів на t=55..64 с)")
    print("=" * 74)
    print(f"  - Fixed Window   : пропущено {fw_ok}/8 (пропускає подвійний сплеск на межі вікон!)")
    print(f"  - Sliding Window : пропущено {sw_ok}/8 (суворо обмежує будь-який 60с інтервал)")
    print(f"  - Token Bucket   : пропущено {tb_ok}/8 (дозволяє burst до capacity, далі рівний refill)")
    print(f"  - Leaky Bucket   : пропущено {lb_ok}/8 (згладжує трафік у рівномірний потік)")
    print("=" * 74)


def main():
    print("=" * 74)
    print("1. СЕРВЕРНИЙ THROTTLING (ліміт 5 req/min -> понад квоту HTTP 429)")
    print("=" * 74)
    s_ok, s_429 = 0, 0
    for i in range(1, 8):
        status, body, headers = raw_request(
            "http://127.0.0.1:8000",
            "POST",
            "/tables/watch_history/items?w=2",
            {"pk": f"srv_thr_{i}", "value": {"req": i}},
        )
        if status == 200:
            s_ok += 1
            print(f"  Запит #{i}: HTTP {status} OK (shard={body.get('shard_id')}, version={body.get('version')})")
        else:
            s_429 += 1
            print(
                f"  Запит #{i}: HTTP {status} {body.get('error')} "
                f"(Retry-After={headers.get('Retry-After')}s, retry_after_sec={body.get('retry_after_sec')})"
            )
    print(f"  Підсумок сервера: {s_ok} успішних (200), {s_429} відхилених (429).")

    print("\n" + "=" * 74)
    print("2. КЛІЄНТСЬКИЙ THROTTLING (ліміт 4 req/min -> понад квоту FIFO-черга)")
    print("=" * 74)
    client = QueuedRateLimitedClient("http://10.0.1.146:8000", limit_per_min=4, window_sec=60.0)
    for i in range(1, 7):
        client.enqueue(
            i,
            "POST",
            "/tables/watch_history/items?w=2",
            {"pk": f"cli_thr_{i}", "value": {"req": i}},
        )
    res = client.wait_all()
    ok_cnt = sum(1 for _, st, _ in res if st == 200)
    err_429 = sum(1 for _, st, _ in res if st == 429)
    print(f"  Підсумок клієнта: {ok_cnt}/6 успішних (HTTP 200), помилок 429 = {err_429}.")

    simulate_algorithms()


if __name__ == "__main__":
    main()

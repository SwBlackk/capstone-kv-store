#!/usr/bin/env python3
import argparse
import json
import statistics
import time
import urllib.request


BASE_URL = "http://localhost:8000"


def req(method: str, path: str, payload: dict = None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    r = urllib.request.Request(f"{BASE_URL}{path}", data=data, headers=headers, method=method)
    t0 = time.perf_counter()
    with urllib.request.urlopen(r, timeout=5.0) as resp:
        resp.read()
    return (time.perf_counter() - t0) * 1000.0


def percentile(sorted_vals: list, p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(round((p / 100.0) * (len(sorted_vals) - 1))))
    return sorted_vals[idx]


def run_benchmark(label: str, ops: int, w: int, r: int):
    req("POST", "/tables", {"table_name": "bench_kv", "partition_key": "item_id"})

    write_lat = []
    t_w_start = time.perf_counter()
    for i in range(ops):
        lat = req(
            "POST",
            f"/tables/bench_kv/items?w={w}",
            {"pk": f"bench_key_{i}", "value": {"index": i, "payload": "streaming_metric_event"}},
        )
        write_lat.append(lat)
    w_total_sec = time.perf_counter() - t_w_start
    w_throughput = ops / w_total_sec

    read_lat = []
    t_r_start = time.perf_counter()
    for i in range(ops):
        lat = req("GET", f"/tables/bench_kv/items/bench_key_{i}?r={r}")
        read_lat.append(lat)
    r_total_sec = time.perf_counter() - t_r_start
    r_throughput = ops / r_total_sec

    w_sorted = sorted(write_lat)
    r_sorted = sorted(read_lat)

    print("=" * 76)
    print(f"РЕЖИМ: {label} ({ops} записів + {ops} читань)")
    print("-" * 76)
    print(
        f"WRITE (CREATE): throughput = {w_throughput:6.1f} ops/s | "
        f"avg = {statistics.mean(w_sorted):5.2f} ms | "
        f"p50 = {percentile(w_sorted, 50):5.2f} ms | "
        f"p95 = {percentile(w_sorted, 95):5.2f} ms | "
        f"p99 = {percentile(w_sorted, 99):5.2f} ms"
    )
    print(
        f"READ  (GET)   : throughput = {r_throughput:6.1f} ops/s | "
        f"avg = {statistics.mean(r_sorted):5.2f} ms | "
        f"p50 = {percentile(r_sorted, 50):5.2f} ms | "
        f"p95 = {percentile(r_sorted, 95):5.2f} ms | "
        f"p99 = {percentile(r_sorted, 99):5.2f} ms"
    )
    print("=" * 76)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", required=True)
    parser.add_argument("--ops", type=int, default=200)
    parser.add_argument("--w", type=int, default=2)
    parser.add_argument("--r", type=int, default=1)
    args = parser.parse_args()
    run_benchmark(args.label, args.ops, args.w, args.r)
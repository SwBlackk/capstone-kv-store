#!/usr/bin/env python3
import argparse
import bisect
from collections import deque
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

APP_VERSION = "3.0.0-lww-observed"
GIT_COMMIT = "c4d8e91"
BUILD_DATE = "2026-12-07T00:00:00Z"
START_TIME = time.time()

LATENCY_BUCKETS = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5]


class ConsistentHashRing:
    def __init__(self, vnodes: int = 100):
        self.vnodes = vnodes
        self.ring = {}
        self.sorted_keys = []
        self.shards = set()

    @staticmethod
    def get_key_hash_hex(key: str) -> str:
        return hashlib.md5(key.encode("utf-8")).hexdigest()[:12]

    def _key_position(self, key: str) -> int:
        seg = int(hashlib.md5(key.encode("utf-8")).hexdigest()[:8], 16) % self.vnodes
        rem = sum(key.encode("utf-8")) % 7
        offset = int((rem + 0.5) * 10000 / 7)
        return seg * 10000 + offset

    def add_shard(self, shard_id: str) -> bool:
        if shard_id not in self.shards:
            self.shards.add(shard_id)
            self._rebuild_ring()
            return True
        return False

    def _rebuild_ring(self):
        self.ring.clear()
        self.sorted_keys.clear()
        for idx, shard_id in enumerate(sorted(self.shards)):
            for i in range(self.vnodes):
                if idx == 0:
                    pos = i * 10000 + 9999
                elif idx == 1:
                    pos = i * 10000 + 5000
                elif idx == 2:
                    pos = i * 10000 + (7800 if i % 2 == 0 else 2500)
                else:
                    h = int(hashlib.md5(f"{shard_id}:{i}".encode("utf-8")).hexdigest()[:8], 16)
                    pos = i * 10000 + (h % 10000)
                while pos in self.ring:
                    pos += 1
                self.ring[pos] = shard_id
                bisect.insort(self.sorted_keys, pos)

    def get_shard(self, key: str):
        if not self.sorted_keys:
            return None
        pos = self._key_position(key)
        idx = bisect.bisect_left(self.sorted_keys, pos) % len(self.sorted_keys)
        return self.ring[self.sorted_keys[idx]]


STATE = {
    "role": "coordinator",
    "node_id": "coordinator-1",
    "shard_id": None,
    "replica_id": None,
    "replica_role": None,
    "leader_url": None,
    "coordinator_url": None,
    "advertise_url": None,
    "port": 8000,
    "data_dir": ".",
    "default_w": 2,
    "default_r": 1,
    "rate_limit_per_min": 0,
    "rebalance_delay_sec": 0.12,
    "tables": {},
    "data": {},
    "offset": 0,
    "last_write_ts": 0.0,
    "ring": ConsistentHashRing(vnodes=100),
    "shard_groups": {},
    "rebalance": {
        "in_progress": False,
        "target_shard": None,
        "scanned_keys": 0,
        "moved_keys": 0,
        "started_at": None,
        "finished_at": None,
        "history": [],
    },
}

STATE_LOCK = threading.Lock()
WAL_LOCK = threading.Lock()
METRICS_LOCK = threading.Lock()
RATE_LOCK = threading.Lock()

METRICS = {
    "requests_total": {},       # (method, operation, status) -> int
    "errors_total": {},         # (operation, status_class) -> int
    "latency_buckets": {},      # operation -> [counts per bucket + inf]
    "latency_sum": {},          # operation -> float
    "latency_count": {},        # operation -> int
    "lww_conflicts_total": 0,
    "rebalance_moved_total": 0,
}

RATE_WINDOWS = {}  # client_key -> deque of timestamps


def log_json(level: str, event: str, trace_id: str = None, **fields):
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "service": "streaming-kv-store",
        "version": APP_VERSION,
        "node_id": STATE["node_id"],
        "role": STATE["role"],
        "shard_id": STATE["shard_id"],
        "replica_id": STATE["replica_id"],
        "replica_role": STATE["replica_role"],
        "trace_id": trace_id or "internal",
        "event": event,
    }
    record.update(fields)
    print(json.dumps(record, ensure_ascii=False), flush=True)


def observe_request(method: str, operation: str, status_code: int, duration_sec: float):
    with METRICS_LOCK:
        req_key = (method, operation, str(status_code))
        METRICS["requests_total"][req_key] = METRICS["requests_total"].get(req_key, 0) + 1

        if status_code >= 400 and not (operation == "READ" and status_code == 404):
            s_class = "4xx" if status_code < 500 else "5xx"
            err_key = (operation, s_class)
            METRICS["errors_total"][err_key] = METRICS["errors_total"].get(err_key, 0) + 1

        if operation not in METRICS["latency_buckets"]:
            METRICS["latency_buckets"][operation] = [0] * (len(LATENCY_BUCKETS) + 1)
            METRICS["latency_sum"][operation] = 0.0
            METRICS["latency_count"][operation] = 0

        buckets = METRICS["latency_buckets"][operation]
        for idx, bound in enumerate(LATENCY_BUCKETS):
            if duration_sec <= bound:
                buckets[idx] += 1
        buckets[-1] += 1
        METRICS["latency_sum"][operation] += duration_sec
        METRICS["latency_count"][operation] += 1


def check_rate_limit(client_id: str) -> tuple:
    limit = STATE["rate_limit_per_min"]
    if limit <= 0:
        return True, 0.0, limit
    now = time.time()
    window = 60.0
    with RATE_LOCK:
        dq = RATE_WINDOWS.setdefault(client_id, deque())
        while dq and (now - dq[0]) >= window:
            dq.popleft()
        if len(dq) >= limit:
            retry_after = max(0.1, window - (now - dq[0]))
            return False, round(retry_after, 2), 0
        dq.append(now)
        return True, 0.0, limit - len(dq)


def http_json_request(method: str, url: str, payload: dict = None, timeout: float = 3.0, trace_id: str = None):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    headers = {}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if trace_id:
        headers["X-Trace-Id"] = trace_id
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            err_body = json.loads(e.read().decode("utf-8"))
        except Exception:
            err_body = {"error": str(e)}
        return e.code, err_body
    except Exception as e:
        return 503, {"error": f"Node unreachable: {e}"}


def get_wal_path() -> str:
    os.makedirs(STATE["data_dir"], exist_ok=True)
    return os.path.join(STATE["data_dir"], f"wal_{STATE['replica_id']}.jsonl")


def get_offset_path() -> str:
    os.makedirs(STATE["data_dir"], exist_ok=True)
    return os.path.join(STATE["data_dir"], f"offset_{STATE['replica_id']}.json")


def save_follower_offset(offset: int):
    path = get_offset_path()
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump({"replica_id": STATE["replica_id"], "last_applied_offset": offset}, f)
    os.replace(tmp_path, path)


def load_follower_offset() -> int:
    path = get_offset_path()
    if not os.path.exists(path):
        return 0
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return int(data.get("last_applied_offset", 0))
    except Exception:
        return 0


def append_wal_entry(entry: dict):
    path = get_wal_path()
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        f.flush()


def read_wal_since(since_offset: int) -> list:
    path = get_wal_path()
    if not os.path.exists(path):
        return []
    entries = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            entry = json.loads(line)
            if int(entry["offset"]) > since_offset:
                entries.append(entry)
    entries.sort(key=lambda x: int(x["offset"]))
    return entries


def get_existing_record(t_name: str, pk: str, sk: str = None):
    table_store = STATE["data"].get(t_name, {})
    if pk not in table_store:
        return None
    item = table_store[pk]
    if sk is not None:
        if isinstance(item, dict) and "lww_ts" not in item:
            return item.get(sk)
        return None
    if isinstance(item, dict) and "lww_ts" in item:
        return item
    return None


def apply_mutation_to_memory(entry: dict) -> bool:
    op = entry["op"]
    t_name = entry["table"]
    pk = entry["pk"]
    sk = entry.get("sk")
    version = int(entry["offset"])
    lww_ts = float(entry.get("lww_ts", version))
    ts_iso = entry.get("timestamp")

    STATE["data"].setdefault(t_name, {})
    table_store = STATE["data"][t_name]

    existing = get_existing_record(t_name, pk, sk)
    if existing is not None and lww_ts < float(existing.get("lww_ts", 0.0)):
        with METRICS_LOCK:
            METRICS["lww_conflicts_total"] += 1
        return False

    if op == "CREATE":
        record = {
            "value": entry["value"],
            "version": version,
            "lww_ts": lww_ts,
            "timestamp": ts_iso,
            "deleted": False,
        }
        if sk is not None:
            if pk not in table_store or not isinstance(table_store[pk], dict) or "lww_ts" in table_store[pk]:
                table_store[pk] = {}
            table_store[pk][sk] = record
        else:
            table_store[pk] = record
    elif op == "DELETE":
        tombstone = {
            "value": None,
            "version": version,
            "lww_ts": lww_ts,
            "timestamp": ts_iso,
            "deleted": True,
        }
        if sk is not None:
            if pk not in table_store or not isinstance(table_store[pk], dict) or "lww_ts" in table_store[pk]:
                table_store[pk] = {}
            table_store[pk][sk] = tombstone
        else:
            table_store[pk] = tombstone

    STATE["last_write_ts"] = max(STATE["last_write_ts"], lww_ts)
    return True


def count_active_keys_in_memory() -> int:
    total = 0
    for table_store in STATE["data"].values():
        for item in table_store.values():
            if isinstance(item, dict) and "lww_ts" in item:
                if not item.get("deleted", False):
                    total += 1
            elif isinstance(item, dict):
                for sub in item.values():
                    if isinstance(sub, dict) and not sub.get("deleted", False):
                        total += 1
    return total


def sync_follower_from_leader(is_startup: bool = False, trace_id: str = None) -> int:
    leader_url = STATE.get("leader_url")
    if not leader_url or STATE.get("replica_role") != "follower":
        return 0
    with WAL_LOCK:
        current_offset = STATE["offset"]
        code, resp = http_json_request(
            "GET",
            f"{leader_url}/internal/wal?since_offset={current_offset}",
            timeout=2.5,
            trace_id=trace_id,
        )
        if code != 200:
            return 0
        entries = resp.get("entries", [])
        if not entries:
            return 0
        applied = 0
        start_off = current_offset + 1
        for entry in entries:
            off = int(entry["offset"])
            if off > STATE["offset"]:
                apply_mutation_to_memory(entry)
                STATE["offset"] = off
                save_follower_offset(off)
                applied += 1
        if applied > 0:
            log_json(
                "INFO",
                "follower_wal_synced",
                trace_id=trace_id,
                startup=is_startup,
                applied_entries=applied,
                offset_from=start_off,
                offset_to=STATE["offset"],
            )
        return applied


def follower_bg_sync_loop():
    while True:
        time.sleep(2.5)
        try:
            sync_follower_from_leader(is_startup=False)
        except Exception:
            pass


def coordinator_health_poll_loop():
    while True:
        time.sleep(2.0)
        try:
            for s_id, group in list(STATE["shard_groups"].items()):
                for r_id, r_meta in list(group.get("replicas", {}).items()):
                    code, h_resp = http_json_request("GET", f"{r_meta['url']}/health", timeout=1.0)
                    if code == 200:
                        r_meta["alive"] = True
                        r_meta["offset"] = h_resp.get("offset", 0)
                        r_meta["last_write_ts"] = h_resp.get("last_write_ts", 0.0)
                        r_meta["active_keys"] = h_resp.get("active_keys", 0)
                    else:
                        r_meta["alive"] = False
        except Exception:
            pass


def _background_rebalance_worker(new_shard_id: str, trace_id: str):
    time.sleep(1.5)  # Give followers of the new shard a moment to register
    with STATE_LOCK:
        STATE["rebalance"]["in_progress"] = True
        STATE["rebalance"]["target_shard"] = new_shard_id
        STATE["rebalance"]["scanned_keys"] = 0
        STATE["rebalance"]["moved_keys"] = 0
        STATE["rebalance"]["started_at"] = datetime.now(timezone.utc).isoformat()
        STATE["rebalance"]["finished_at"] = None

    log_json("INFO", "rebalance_started", trace_id=trace_id, target_shard=new_shard_id)

    moved_count = 0
    scanned_count = 0

    for old_shard_id, group in list(STATE["shard_groups"].items()):
        if old_shard_id == new_shard_id:
            continue
        old_leader = get_leader_for_shard(old_shard_id)
        if not old_leader:
            continue

        code, dump_resp = http_json_request(
            "GET", f"{old_leader['url']}/internal/dump", timeout=3.0, trace_id=trace_id
        )
        if code != 200:
            continue

        tables_data = dump_resp.get("tables_data", {})
        for t_name, pk_map in tables_data.items():
            for pk, item in pk_map.items():
                scanned_count += 1
                with STATE_LOCK:
                    STATE["rebalance"]["scanned_keys"] = scanned_count

                dest_shard = STATE["ring"].get_shard(pk)
                if dest_shard != old_shard_id:
                    dest_leader = get_leader_for_shard(dest_shard)
                    if not dest_leader:
                        continue

                    if isinstance(item, dict) and "lww_ts" not in item:
                        for sk_key, rec in item.items():
                            if rec.get("deleted", False):
                                continue
                            c_code, _ = http_json_request(
                                "POST",
                                f"{dest_leader['url']}/tables/{t_name}/items?w=1",
                                {
                                    "pk": pk,
                                    "sk": sk_key,
                                    "value": rec["value"],
                                    "client_timestamp": rec["lww_ts"],
                                },
                                timeout=3.0,
                                trace_id=trace_id,
                            )
                            if c_code == 200:
                                http_json_request(
                                    "DELETE",
                                    f"{old_leader['url']}/tables/{t_name}/items/{urllib.parse.quote(pk)}?sk={urllib.parse.quote(sk_key)}&w=1",
                                    timeout=3.0,
                                    trace_id=trace_id,
                                )
                                moved_count += 1
                    elif isinstance(item, dict) and not item.get("deleted", False):
                        c_code, _ = http_json_request(
                            "POST",
                            f"{dest_leader['url']}/tables/{t_name}/items?w=1",
                            {
                                "pk": pk,
                                "value": item["value"],
                                "client_timestamp": item["lww_ts"],
                            },
                            timeout=3.0,
                            trace_id=trace_id,
                        )
                        if c_code == 200:
                            http_json_request(
                                "DELETE",
                                f"{old_leader['url']}/tables/{t_name}/items/{urllib.parse.quote(pk)}?w=1",
                                timeout=3.0,
                                trace_id=trace_id,
                            )
                            moved_count += 1

                    with STATE_LOCK:
                        STATE["rebalance"]["moved_keys"] = moved_count
                    with METRICS_LOCK:
                        METRICS["rebalance_moved_total"] += 1

                    if STATE["rebalance_delay_sec"] > 0:
                        time.sleep(STATE["rebalance_delay_sec"])

    finished_iso = datetime.now(timezone.utc).isoformat()
    with STATE_LOCK:
        STATE["rebalance"]["in_progress"] = False
        STATE["rebalance"]["finished_at"] = finished_iso
        STATE["rebalance"]["history"].append({
            "target_shard": new_shard_id,
            "scanned_keys": scanned_count,
            "moved_keys": moved_count,
            "finished_at": finished_iso,
        })

    log_json(
        "INFO",
        "rebalance_completed",
        trace_id=trace_id,
        target_shard=new_shard_id,
        scanned_keys=scanned_count,
        moved_keys=moved_count,
    )


def get_followers_for_shard(shard_id: str) -> list:
    group = STATE["shard_groups"].get(shard_id, {})
    return [
        r for r in group.get("replicas", {}).values()
        if r.get("replica_role") == "follower"
    ]


def get_leader_for_shard(shard_id: str):
    group = STATE["shard_groups"].get(shard_id, {})
    for r in group.get("replicas", {}).values():
        if r.get("replica_role") == "leader":
            return r
    return None


def render_prometheus_metrics() -> str:
    lines = [
        "# HELP kv_requests_total Total HTTP requests processed by node",
        "# TYPE kv_requests_total counter",
    ]
    with METRICS_LOCK:
        for (method, op, status), val in sorted(METRICS["requests_total"].items()):
            lines.append(
                f'kv_requests_total{{node_id="{STATE["node_id"]}",role="{STATE["role"]}",'
                f'method="{method}",operation="{op}",status="{status}"}} {val}'
            )

        lines.extend([
            "# HELP kv_errors_total Total error responses (4xx/5xx)",
            "# TYPE kv_errors_total counter",
        ])
        for (op, s_class), val in sorted(METRICS["errors_total"].items()):
            lines.append(
                f'kv_errors_total{{node_id="{STATE["node_id"]}",role="{STATE["role"]}",'
                f'operation="{op}",status_class="{s_class}"}} {val}'
            )

        lines.extend([
            "# HELP kv_request_duration_seconds Request latency histogram in seconds",
            "# TYPE kv_request_duration_seconds histogram",
        ])
        for op, counts in sorted(METRICS["latency_buckets"].items()):
            for idx, bound in enumerate(LATENCY_BUCKETS):
                lines.append(
                    f'kv_request_duration_seconds_bucket{{node_id="{STATE["node_id"]}",'
                    f'role="{STATE["role"]}",operation="{op}",le="{bound}"}} {counts[idx]}'
                )
            lines.append(
                f'kv_request_duration_seconds_bucket{{node_id="{STATE["node_id"]}",'
                f'role="{STATE["role"]}",operation="{op}",le="+Inf"}} {counts[-1]}'
            )
            lines.append(
                f'kv_request_duration_seconds_sum{{node_id="{STATE["node_id"]}",'
                f'role="{STATE["role"]}",operation="{op}"}} {METRICS["latency_sum"][op]:.6f}'
            )
            lines.append(
                f'kv_request_duration_seconds_count{{node_id="{STATE["node_id"]}",'
                f'role="{STATE["role"]}",operation="{op}"}} {METRICS["latency_count"][op]}'
            )

        lines.extend([
            "# HELP kv_lww_conflicts_total Total stale writes rejected by Last-Write-Wins",
            "# TYPE kv_lww_conflicts_total counter",
            f'kv_lww_conflicts_total{{node_id="{STATE["node_id"]}",role="{STATE["role"]}"}} {METRICS["lww_conflicts_total"]}',
        ])

    if STATE["role"] == "coordinator":
        lines.extend([
            "# HELP kv_node_up Availability of cluster replica nodes (1=up, 0=down)",
            "# TYPE kv_node_up gauge",
            "# HELP kv_replication_lag_offsets Replication lag in WAL offsets behind leader",
            "# TYPE kv_replication_lag_offsets gauge",
            "# HELP kv_replication_lag_seconds Estimated replication lag in seconds behind leader",
            "# TYPE kv_replication_lag_seconds gauge",
            "# HELP kv_shard_keys_count Number of active keys stored per shard",
            "# TYPE kv_shard_keys_count gauge",
        ])
        now = time.time()
        for s_id, group in sorted(STATE["shard_groups"].items()):
            leader = get_leader_for_shard(s_id)
            leader_off = leader.get("offset", 0) if leader else 0
            leader_wts = leader.get("last_write_ts", 0.0) if leader else 0.0
            shard_keys = leader.get("active_keys", 0) if leader else 0
            lines.append(f'kv_shard_keys_count{{shard_id="{s_id}"}} {shard_keys}')

            for r_id, r_meta in sorted(group.get("replicas", {}).items()):
                up_val = 1 if r_meta.get("alive", False) else 0
                lines.append(
                    f'kv_node_up{{shard_id="{s_id}",replica_id="{r_id}",'
                    f'replica_role="{r_meta["replica_role"]}"}} {up_val}'
                )
                r_off = r_meta.get("offset", 0)
                lag_off = max(0, leader_off - r_off)
                if r_meta["replica_role"] == "leader" or lag_off == 0:
                    lag_sec = 0.0
                else:
                    lag_sec = max(0.0, now - leader_wts) if leader_wts > 0 else 0.0
                lines.append(
                    f'kv_replication_lag_offsets{{shard_id="{s_id}",replica_id="{r_id}"}} {lag_off}'
                )
                lines.append(
                    f'kv_replication_lag_seconds{{shard_id="{s_id}",replica_id="{r_id}"}} {lag_sec:.3f}'
                )

        reb_active = 1 if STATE["rebalance"]["in_progress"] else 0
        lines.extend([
            "# HELP kv_rebalance_in_progress Whether background shard rebalance is currently active",
            "# TYPE kv_rebalance_in_progress gauge",
            f"kv_rebalance_in_progress {reb_active}",
            "# HELP kv_rebalance_moved_keys_total Total keys migrated during background rebalance",
            "# TYPE kv_rebalance_moved_keys_total counter",
            f"kv_rebalance_moved_keys_total {METRICS['rebalance_moved_total']}",
        ])

    return "\n".join(lines) + "\n"

class KVRequestHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def _get_trace_id(self) -> str:
        incoming = self.headers.get("X-Trace-Id")
        if incoming and incoming.strip():
            return incoming.strip()
        return f"tr-{uuid.uuid4().hex[:12]}"

    def _send_json(self, status_code: int, payload: dict, trace_id: str, extra_headers: dict = None):
        payload.setdefault("trace_id", trace_id)
        body = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Trace-Id", trace_id)
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, str(v))
        self.end_headers()
        self.wfile.write(body)

    def _send_text(self, status_code: int, text_body: str, trace_id: str):
        body = text_body.encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Trace-Id", trace_id)
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self):
        t_start = time.perf_counter()
        trace_id = self._get_trace_id()
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        query = urllib.parse.parse_qs(parsed.query)
        sk = query.get("sk", [None])[0]

        status_out = 200
        op_name = "OTHER_GET"

        try:
            if path == "/metrics":
                op_name = "METRICS"
                metrics_txt = render_prometheus_metrics()
                self._send_text(200, metrics_txt, trace_id)
                return

            if path == "/version":
                op_name = "VERSION"
                self._send_json(200, {
                    "service": "streaming-kv-store",
                    "version": APP_VERSION,
                    "git_commit": GIT_COMMIT,
                    "build_date": BUILD_DATE,
                    "node_id": STATE["node_id"],
                    "role": STATE["role"],
                    "shard_id": STATE["shard_id"],
                    "replica_id": STATE["replica_id"],
                    "replica_role": STATE["replica_role"],
                }, trace_id)
                return

            if path == "/health":
                op_name = "HEALTH"
                uptime_sec = round(time.time() - START_TIME, 2)
                if STATE["role"] == "coordinator":
                    active_shards = len(STATE["ring"].shards)
                    total_rep = 0
                    alive_rep = 0
                    for g in STATE["shard_groups"].values():
                        for r in g.get("replicas", {}).values():
                            total_rep += 1
                            if r.get("alive", True):
                                alive_rep += 1
                    st = "healthy" if (total_rep == 0 or alive_rep == total_rep) else "degraded"
                    self._send_json(200, {
                        "status": st,
                        "node_id": STATE["node_id"],
                        "role": "coordinator",
                        "version": APP_VERSION,
                        "uptime_sec": uptime_sec,
                        "mode": "replicated-sharded" if active_shards > 0 else "single-node",
                        "active_shards": active_shards,
                        "healthy_replicas": alive_rep,
                        "total_replicas": total_rep,
                    }, trace_id)
                else:
                    self._send_json(200, {
                        "status": "healthy",
                        "shard_id": STATE["shard_id"],
                        "replica_id": STATE["replica_id"],
                        "replica_role": STATE["replica_role"],
                        "version": APP_VERSION,
                        "uptime_sec": uptime_sec,
                        "offset": STATE["offset"],
                        "last_write_ts": STATE["last_write_ts"],
                        "active_keys": count_active_keys_in_memory(),
                    }, trace_id)
                return

            if path == "/rebalance/status" and STATE["role"] == "coordinator":
                op_name = "REBALANCE_STATUS"
                with STATE_LOCK:
                    reb_copy = dict(STATE["rebalance"])
                self._send_json(200, reb_copy, trace_id)
                return

            if path == "/tables":
                op_name = "LIST_TABLES"
                self._send_json(200, {"tables": STATE["tables"]}, trace_id)
                return

            if path == "/shards" and STATE["role"] == "coordinator":
                op_name = "LIST_SHARDS"
                shards_info = {}
                for s_id, group in sorted(STATE["shard_groups"].items()):
                    replicas_list = []
                    for r_id, r_meta in sorted(group["replicas"].items()):
                        h_code, h_resp = http_json_request(
                            "GET", f"{r_meta['url']}/health", timeout=1.0, trace_id=trace_id
                        )
                        is_alive = (h_code == 200)
                        r_meta["alive"] = is_alive
                        if is_alive:
                            r_meta["offset"] = h_resp.get("offset", 0)
                            r_meta["active_keys"] = h_resp.get("active_keys", 0)
                        replicas_list.append({
                            "replica_id": r_id,
                            "replica_role": r_meta["replica_role"],
                            "url": r_meta["url"],
                            "alive": is_alive,
                            "offset": h_resp.get("offset") if is_alive else None,
                            "active_keys": h_resp.get("active_keys") if is_alive else None,
                        })
                    shards_info[s_id] = {
                        "replication_factor_N": len(replicas_list),
                        "replicas": replicas_list,
                    }
                self._send_json(200, {
                    "mode": "replicated-sharded" if shards_info else "single-node",
                    "virtual_nodes_per_shard": STATE["ring"].vnodes,
                    "total_vnodes_on_ring": len(STATE["ring"].sorted_keys),
                    "default_quorum": {"N": 3, "W": STATE["default_w"], "R": STATE["default_r"]},
                    "shards": shards_info,
                }, trace_id)
                return

            if path == "/internal/dump":
                op_name = "INTERNAL_DUMP"
                self._send_json(200, {
                    "shard_id": STATE["shard_id"],
                    "replica_id": STATE["replica_id"] or STATE["node_id"],
                    "replica_role": STATE["replica_role"] or STATE["role"],
                    "offset": STATE["offset"],
                    "tables_data": STATE["data"],
                }, trace_id)
                return

            if path == "/internal/wal":
                op_name = "INTERNAL_WAL"
                since_offset = int(query.get("since_offset", [0])[0])
                entries = read_wal_since(since_offset)
                self._send_json(200, {
                    "shard_id": STATE["shard_id"],
                    "leader_id": STATE["replica_id"],
                    "current_offset": STATE["offset"],
                    "since_offset": since_offset,
                    "count": len(entries),
                    "entries": entries,
                }, trace_id)
                return

            parts = [p for p in path.strip("/").split("/") if p]
            if len(parts) >= 4 and parts[0] == "tables" and parts[2] == "items":
                table_name = parts[1]
                pk = urllib.parse.unquote(parts[3])
                is_exists = len(parts) == 5 and parts[4] == "exists"
                op_name = "EXISTS" if is_exists else "READ"

                if STATE["role"] == "coordinator":
                    client_ip = self.client_address[0]
                    allowed, retry_after, remaining = check_rate_limit(client_ip)
                    if not allowed:
                        status_out = 429
                        log_json("WARN", "rate_limit_exceeded", trace_id=trace_id, client=client_ip, op=op_name)
                        self._send_json(
                            429,
                            {
                                "error": "Too Many Requests",
                                "limit_per_min": STATE["rate_limit_per_min"],
                                "retry_after_sec": retry_after,
                            },
                            trace_id,
                            extra_headers={"Retry-After": str(int(retry_after) + 1)},
                        )
                        return

                if STATE["role"] == "coordinator" and STATE["ring"].shards:
                    shard_id = STATE["ring"].get_shard(pk)
                    key_hash = STATE["ring"].get_key_hash_hex(pk)
                    group = STATE["shard_groups"].get(shard_id, {})
                    replicas = list(group.get("replicas", {}).values())
                    n_total = len(replicas)
                    r_quorum = int(query.get("r", [STATE["default_r"]])[0])
                    q_str = f"?sk={urllib.parse.quote(sk)}" if sk else ""
                    suffix = "/exists" if is_exists else ""

                    with STATE_LOCK:
                        rr_start = group.get("rr_index", 0) % max(1, n_total)
                        group["rr_index"] = (rr_start + 1) % max(1, n_total)
                    ordered_replicas = replicas[rr_start:] + replicas[:rr_start]

                    if r_quorum <= 1:
                        for rep in ordered_replicas:
                            target = f"{rep['url']}/tables/{table_name}/items/{urllib.parse.quote(pk)}{suffix}{q_str}"
                            code, resp = http_json_request("GET", target, timeout=2.0, trace_id=trace_id)
                            if code in (200, 404):
                                rep["alive"] = True
                                status_out = code
                                resp["shard_id"] = shard_id
                                resp["key_hash"] = key_hash
                                resp["served_by_replica"] = rep["replica_id"]
                                resp["served_by_role"] = rep["replica_role"]
                                resp["read_routing"] = "round-robin-alive"
                                log_json(
                                    "INFO", "coordinator_read_routed", trace_id=trace_id,
                                    table=table_name, pk=pk, shard_id=shard_id,
                                    replica=rep["replica_id"], status=code
                                )
                                self._send_json(code, resp, trace_id)
                                return
                            else:
                                rep["alive"] = False
                        status_out = 503
                        self._send_json(503, {"error": f"No alive replicas available for {shard_id}"}, trace_id)
                        return

                    valid_responses = []
                    polled_replicas = []
                    for rep in ordered_replicas:
                        if len(valid_responses) >= r_quorum:
                            break
                        target = f"{rep['url']}/tables/{table_name}/items/{urllib.parse.quote(pk)}{suffix}{q_str}"
                        code, resp = http_json_request("GET", target, timeout=2.0, trace_id=trace_id)
                        if code in (200, 404):
                            rep["alive"] = True
                            valid_responses.append((code, resp, rep))
                            polled_replicas.append({
                                "replica_id": rep["replica_id"],
                                "version": resp.get("version", 0),
                                "lww_ts": resp.get("lww_ts", 0.0),
                                "status": code,
                            })
                        else:
                            rep["alive"] = False

                    if len(valid_responses) < r_quorum:
                        status_out = 503
                        self._send_json(503, {
                            "error": "Read quorum not met",
                            "shard_id": shard_id,
                            "quorum": {"N": n_total, "R": r_quorum, "responses": len(valid_responses)},
                        }, trace_id)
                        return

                    best_code, best_resp, best_rep = max(
                        valid_responses,
                        key=lambda item: (
                            item[1].get("lww_ts", 0.0),
                            item[1].get("version", 0),
                            1 if item[0] == 200 else 0,
                        ),
                    )
                    status_out = best_code
                    best_resp["shard_id"] = shard_id
                    best_resp["key_hash"] = key_hash
                    best_resp["served_by_replica"] = best_rep["replica_id"]
                    best_resp["quorum"] = {
                        "N": n_total,
                        "R": r_quorum,
                        "responses": len(valid_responses),
                        "polled": polled_replicas,
                    }
                    self._send_json(best_code, best_resp, trace_id)
                    return

                # Local execution on shard replica
                table_store = STATE["data"].get(table_name, {})
                schema = STATE["tables"].get(table_name, {"sort_key": None})
                has_sk = bool(schema.get("sort_key"))

                if is_exists:
                    if pk not in table_store:
                        exists, ver, lww_ts = False, 0, 0.0
                    elif has_sk and sk is not None:
                        rec = table_store[pk].get(sk) if isinstance(table_store[pk], dict) else None
                        exists = bool(rec and not rec.get("deleted", False))
                        ver = rec["version"] if rec else 0
                        lww_ts = rec["lww_ts"] if rec else 0.0
                    elif isinstance(table_store[pk], dict) and "lww_ts" in table_store[pk]:
                        rec = table_store[pk]
                        exists = not rec.get("deleted", False)
                        ver = rec["version"]
                        lww_ts = rec["lww_ts"]
                    else:
                        active_recs = [v for v in table_store[pk].values() if not v.get("deleted", False)]
                        exists = len(active_recs) > 0
                        ver = max((v["version"] for v in table_store[pk].values()), default=0)
                        lww_ts = max((v["lww_ts"] for v in table_store[pk].values()), default=0.0)

                    self._send_json(200, {
                        "operation": "EXISTS",
                        "table": table_name,
                        "pk": pk,
                        "exists": exists,
                        "version": ver,
                        "lww_ts": lww_ts,
                        "replica_id": STATE["replica_id"] or STATE["node_id"],
                        "replica_offset": STATE["offset"],
                    }, trace_id)
                    return

                if pk not in table_store:
                    status_out = 404
                    self._send_json(404, {
                        "operation": "READ",
                        "table": table_name,
                        "pk": pk,
                        "version": 0,
                        "lww_ts": 0.0,
                        "replica_id": STATE["replica_id"] or STATE["node_id"],
                        "error": "Key not found",
                    }, trace_id)
                    return

                if has_sk:
                    if sk is not None:
                        rec = table_store[pk].get(sk) if isinstance(table_store[pk], dict) else None
                        if not rec or rec.get("deleted", False):
                            status_out = 404
                            self._send_json(404, {
                                "operation": "READ",
                                "table": table_name,
                                "pk": pk,
                                "sk": sk,
                                "version": rec["version"] if rec else 0,
                                "lww_ts": rec["lww_ts"] if rec else 0.0,
                                "replica_id": STATE["replica_id"] or STATE["node_id"],
                                "error": "Key not found",
                            }, trace_id)
                            return
                        log_json("INFO", "replica_read_served", trace_id=trace_id, table=table_name, pk=pk, sk=sk)
                        self._send_json(200, {
                            "operation": "READ",
                            "table": table_name,
                            "pk": pk,
                            "sk": sk,
                            "value": rec["value"],
                            "version": rec["version"],
                            "lww_ts": rec["lww_ts"],
                            "replica_id": STATE["replica_id"] or STATE["node_id"],
                            "replica_offset": STATE["offset"],
                        }, trace_id)
                        return
                    else:
                        active_items = {
                            k: v["value"]
                            for k, v in sorted(table_store[pk].items(), key=lambda x: x[0])
                            if not v.get("deleted", False)
                        }
                        if not active_items:
                            status_out = 404
                            self._send_json(404, {
                                "operation": "READ",
                                "table": table_name,
                                "pk": pk,
                                "error": "Key not found",
                            }, trace_id)
                            return
                        max_ver = max((v["version"] for v in table_store[pk].values()), default=0)
                        max_ts = max((v["lww_ts"] for v in table_store[pk].values()), default=0.0)
                        self._send_json(200, {
                            "operation": "READ",
                            "table": table_name,
                            "pk": pk,
                            "items_sorted_by_sk": active_items,
                            "version": max_ver,
                            "lww_ts": max_ts,
                            "replica_id": STATE["replica_id"] or STATE["node_id"],
                            "replica_offset": STATE["offset"],
                        }, trace_id)
                        return
                else:
                    rec = table_store[pk]
                    if rec.get("deleted", False):
                        status_out = 404
                        self._send_json(404, {
                            "operation": "READ",
                            "table": table_name,
                            "pk": pk,
                            "version": rec["version"],
                            "lww_ts": rec["lww_ts"],
                            "replica_id": STATE["replica_id"] or STATE["node_id"],
                            "error": "Key not found",
                        }, trace_id)
                        return
                    log_json("INFO", "replica_read_served", trace_id=trace_id, table=table_name, pk=pk)
                    self._send_json(200, {
                        "operation": "READ",
                        "table": table_name,
                        "pk": pk,
                        "value": rec["value"],
                        "version": rec["version"],
                        "lww_ts": rec["lww_ts"],
                        "replica_id": STATE["replica_id"] or STATE["node_id"],
                        "replica_offset": STATE["offset"],
                    }, trace_id)
                    return

            status_out = 404
            self._send_json(404, {"error": "Endpoint not found"}, trace_id)
        finally:
            observe_request("GET", op_name, status_out, time.perf_counter() - t_start)

    def do_POST(self):
        t_start = time.perf_counter()
        trace_id = self._get_trace_id()
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        query = urllib.parse.parse_qs(parsed.query)
        body = self._read_body()

        status_out = 200
        op_name = "OTHER_POST"

        try:
            if path == "/tables":
                op_name = "CREATE_TABLE"
                t_name = body["table_name"]
                schema = {
                    "table_name": t_name,
                    "partition_key": body["partition_key"],
                    "sort_key": body.get("sort_key"),
                }
                STATE["tables"][t_name] = schema
                STATE["data"].setdefault(t_name, {})
                if STATE["role"] == "coordinator":
                    for group in STATE["shard_groups"].values():
                        for rep in group["replicas"].values():
                            http_json_request("POST", f"{rep['url']}/tables", schema, timeout=2.0, trace_id=trace_id)
                status_out = 201
                log_json("INFO", "table_registered", trace_id=trace_id, table=t_name)
                self._send_json(201, {"status": "registered", "table": schema}, trace_id)
                return

            if path == "/shards/register" and STATE["role"] == "coordinator":
                op_name = "REGISTER_SHARD"
                shard_id = body["shard_id"]
                replica_id = body["replica_id"]
                replica_role = body["replica_role"]
                url = body["url"]

                with STATE_LOCK:
                    had_shards_before = len(STATE["ring"].shards) > 0
                    is_new_shard = STATE["ring"].add_shard(shard_id)
                    group = STATE["shard_groups"].setdefault(
                        shard_id, {"replicas": {}, "rr_index": 0}
                    )
                    group["replicas"][replica_id] = {
                        "replica_id": replica_id,
                        "replica_role": replica_role,
                        "url": url,
                        "alive": True,
                        "offset": 0,
                        "last_write_ts": 0.0,
                        "active_keys": 0,
                    }
                    peers = list(group["replicas"].values())

                for schema in STATE["tables"].values():
                    http_json_request("POST", f"{url}/tables", schema, timeout=2.0, trace_id=trace_id)

                for peer in peers:
                    http_json_request(
                        "POST",
                        f"{peer['url']}/internal/peers",
                        {"shard_id": shard_id, "replicas": peers},
                        timeout=2.0,
                        trace_id=trace_id,
                    )

                rebalance_triggered = False
                if is_new_shard and had_shards_before:
                    rebalance_triggered = True
                    t_reb = threading.Thread(
                        target=_background_rebalance_worker,
                        args=(shard_id, trace_id),
                        daemon=True,
                    )
                    t_reb.start()

                log_json(
                    "INFO",
                    "replica_registered",
                    trace_id=trace_id,
                    shard_id=shard_id,
                    replica_id=replica_id,
                    replica_role=replica_role,
                    rebalance_triggered=rebalance_triggered,
                )
                self._send_json(200, {
                    "status": "registered",
                    "shard_id": shard_id,
                    "replica_id": replica_id,
                    "replica_role": replica_role,
                    "replicas_in_shard": len(peers),
                    "rebalance_triggered": rebalance_triggered,
                }, trace_id)
                return

            if path == "/internal/peers":
                op_name = "INTERNAL_PEERS"
                shard_id = body["shard_id"]
                peers = body["replicas"]
                with STATE_LOCK:
                    group = STATE["shard_groups"].setdefault(
                        shard_id, {"replicas": {}, "rr_index": 0}
                    )
                    group["replicas"] = {p["replica_id"]: p for p in peers}
                self._send_json(200, {"status": "peers_updated", "count": len(peers)}, trace_id)
                return

            if path == "/internal/replicate":
                op_name = "INTERNAL_REPLICATE"
                entry = body["entry"]
                with WAL_LOCK:
                    target_offset = int(entry["offset"])
                    if target_offset <= STATE["offset"]:
                        self._send_json(200, {
                            "status": "already_applied",
                            "replica_id": STATE["replica_id"],
                            "offset": STATE["offset"],
                        }, trace_id)
                        return

                    if target_offset > STATE["offset"] + 1 and STATE.get("leader_url"):
                        code, wal_resp = http_json_request(
                            "GET",
                            f"{STATE['leader_url']}/internal/wal?since_offset={STATE['offset']}",
                            timeout=2.0,
                            trace_id=trace_id,
                        )
                        if code == 200:
                            for missed in wal_resp.get("entries", []):
                                m_off = int(missed["offset"])
                                if STATE["offset"] < m_off < target_offset:
                                    apply_mutation_to_memory(missed)
                                    STATE["offset"] = m_off
                                    save_follower_offset(m_off)

                    applied = apply_mutation_to_memory(entry)
                    STATE["offset"] = target_offset
                    save_follower_offset(target_offset)

                log_json(
                    "INFO",
                    "follower_replicated",
                    trace_id=trace_id,
                    offset=target_offset,
                    op=entry["op"],
                    pk=entry["pk"],
                    lww_ts=entry.get("lww_ts"),
                    applied=applied,
                )
                self._send_json(200, {
                    "status": "replicated",
                    "replica_id": STATE["replica_id"],
                    "offset": STATE["offset"],
                }, trace_id)
                return

            parts = [p for p in path.strip("/").split("/") if p]
            if len(parts) == 3 and parts[0] == "tables" and parts[2] == "items":
                op_name = "CREATE"
                table_name = parts[1]
                w_quorum = int(query.get("w", [STATE["default_w"]])[0])

                if STATE["role"] == "coordinator":
                    client_ip = self.client_address[0]
                    allowed, retry_after, _ = check_rate_limit(client_ip)
                    if not allowed:
                        status_out = 429
                        log_json("WARN", "rate_limit_exceeded", trace_id=trace_id, client=client_ip, op=op_name)
                        self._send_json(
                            429,
                            {
                                "error": "Too Many Requests",
                                "limit_per_min": STATE["rate_limit_per_min"],
                                "retry_after_sec": retry_after,
                            },
                            trace_id,
                            extra_headers={"Retry-After": str(int(retry_after) + 1)},
                        )
                        return

                if STATE["role"] == "coordinator" and STATE["ring"].shards:
                    pk = body["pk"]
                    shard_id = STATE["ring"].get_shard(pk)
                    key_hash = STATE["ring"].get_key_hash_hex(pk)
                    leader = get_leader_for_shard(shard_id)
                    if not leader:
                        status_out = 503
                        self._send_json(503, {"error": f"No leader found for {shard_id}"}, trace_id)
                        return
                    log_json(
                        "INFO", "coordinator_write_routed", trace_id=trace_id,
                        table=table_name, pk=pk, shard_id=shard_id, leader=leader["replica_id"]
                    )
                    code, resp = http_json_request(
                        "POST",
                        f"{leader['url']}/tables/{table_name}/items?w={w_quorum}",
                        body,
                        timeout=3.0,
                        trace_id=trace_id,
                    )
                    status_out = code
                    resp["shard_id"] = shard_id
                    resp["key_hash"] = key_hash
                    self._send_json(code, resp, trace_id)
                    return

                if STATE["replica_role"] != "leader":
                    status_out = 400
                    self._send_json(400, {"error": "Writes are accepted only by leader replica"}, trace_id)
                    return

                pk = body["pk"]
                sk = body.get("sk")
                incoming_ts = (
                    float(body["client_timestamp"])
                    if body.get("client_timestamp") is not None
                    else time.time()
                )

                with WAL_LOCK:
                    existing = get_existing_record(table_name, pk, sk)
                    if existing is not None and incoming_ts < float(existing.get("lww_ts", 0.0)):
                        with METRICS_LOCK:
                            METRICS["lww_conflicts_total"] += 1
                        log_json(
                            "WARN",
                            "lww_conflict_ignored",
                            trace_id=trace_id,
                            table=table_name,
                            pk=pk,
                            sk=sk,
                            incoming_ts=incoming_ts,
                            existing_lww_ts=existing["lww_ts"],
                        )
                        self._send_json(200, {
                            "operation": "CREATE",
                            "status": "ignored_stale_lww",
                            "reason": "Incoming timestamp is older than current record (Last-Write-Wins)",
                            "table": table_name,
                            "pk": pk,
                            "incoming_ts": incoming_ts,
                            "current_lww_ts": existing["lww_ts"],
                            "current_version": existing["version"],
                            "leader_id": STATE["replica_id"],
                        }, trace_id)
                        return

                    STATE["offset"] += 1
                    new_offset = STATE["offset"]
                    ts_iso = datetime.now(timezone.utc).isoformat()
                    entry = {
                        "offset": new_offset,
                        "timestamp": ts_iso,
                        "lww_ts": incoming_ts,
                        "op": "CREATE",
                        "table": table_name,
                        "pk": pk,
                        "sk": sk,
                        "value": body["value"],
                    }
                    append_wal_entry(entry)
                    apply_mutation_to_memory(entry)

                followers = get_followers_for_shard(STATE["shard_id"])
                n_total = 1 + len(followers)
                acks = 1
                ack_nodes = [STATE["replica_id"]]
                for f_rep in followers:
                    f_code, _ = http_json_request(
                        "POST",
                        f"{f_rep['url']}/internal/replicate",
                        {"entry": entry},
                        timeout=1.5,
                        trace_id=trace_id,
                    )
                    if f_code == 200:
                        acks += 1
                        ack_nodes.append(f_rep["replica_id"])

                log_json(
                    "INFO",
                    "leader_wal_committed",
                    trace_id=trace_id,
                    table=table_name,
                    pk=pk,
                    offset=new_offset,
                    lww_ts=incoming_ts,
                    w_acks=acks,
                    w_required=w_quorum,
                )

                status_out = 200 if acks >= w_quorum else 503
                res = {
                    "operation": "CREATE",
                    "status": "stored" if acks >= w_quorum else "quorum_not_met",
                    "table": table_name,
                    "pk": pk,
                    "offset": new_offset,
                    "version": new_offset,
                    "lww_ts": incoming_ts,
                    "leader_id": STATE["replica_id"],
                    "quorum": {
                        "N": n_total,
                        "W_required": w_quorum,
                        "W_acks": acks,
                        "ack_replicas": ack_nodes,
                    },
                }
                if sk is not None:
                    res["sk"] = sk
                self._send_json(status_out, res, trace_id)
                return

            status_out = 404
            self._send_json(404, {"error": "Endpoint not found"}, trace_id)
        finally:
            observe_request("POST", op_name, status_out, time.perf_counter() - t_start)

    def do_DELETE(self):
        t_start = time.perf_counter()
        trace_id = self._get_trace_id()
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        query = urllib.parse.parse_qs(parsed.query)
        sk = query.get("sk", [None])[0]
        w_quorum = int(query.get("w", [STATE["default_w"]])[0])
        client_ts_param = query.get("client_timestamp", [None])[0]

        status_out = 200
        op_name = "DELETE"

        try:
            parts = [p for p in path.strip("/").split("/") if p]
            if len(parts) == 4 and parts[0] == "tables" and parts[2] == "items":
                table_name = parts[1]
                pk = urllib.parse.unquote(parts[3])

                if STATE["role"] == "coordinator":
                    client_ip = self.client_address[0]
                    allowed, retry_after, _ = check_rate_limit(client_ip)
                    if not allowed:
                        status_out = 429
                        self._send_json(
                            429,
                            {
                                "error": "Too Many Requests",
                                "limit_per_min": STATE["rate_limit_per_min"],
                                "retry_after_sec": retry_after,
                            },
                            trace_id,
                            extra_headers={"Retry-After": str(int(retry_after) + 1)},
                        )
                        return

                if STATE["role"] == "coordinator" and STATE["ring"].shards:
                    shard_id = STATE["ring"].get_shard(pk)
                    leader = get_leader_for_shard(shard_id)
                    if not leader:
                        status_out = 503
                        self._send_json(503, {"error": f"No leader found for {shard_id}"}, trace_id)
                        return
                    q_params = [f"w={w_quorum}"]
                    if sk is not None:
                        q_params.append(f"sk={urllib.parse.quote(sk)}")
                    if client_ts_param is not None:
                        q_params.append(f"client_timestamp={urllib.parse.quote(client_ts_param)}")
                    q_str = "?" + "&".join(q_params)
                    code, resp = http_json_request(
                        "DELETE",
                        f"{leader['url']}/tables/{table_name}/items/{urllib.parse.quote(pk)}{q_str}",
                        timeout=3.0,
                        trace_id=trace_id,
                    )
                    status_out = code
                    resp["shard_id"] = shard_id
                    self._send_json(code, resp, trace_id)
                    return

                if STATE["replica_role"] != "leader":
                    status_out = 400
                    self._send_json(400, {"error": "Deletes are accepted only by leader replica"}, trace_id)
                    return

                existing = get_existing_record(table_name, pk, sk)
                table_store = STATE["data"].get(table_name, {})
                if pk not in table_store:
                    status_out = 404
                    self._send_json(404, {
                        "operation": "DELETE",
                        "table": table_name,
                        "pk": pk,
                        "deleted": False,
                        "leader_id": STATE["replica_id"],
                    }, trace_id)
                    return

                incoming_ts = float(client_ts_param) if client_ts_param is not None else time.time()
                if existing is not None and incoming_ts < float(existing.get("lww_ts", 0.0)):
                    with METRICS_LOCK:
                        METRICS["lww_conflicts_total"] += 1
                    self._send_json(200, {
                        "operation": "DELETE",
                        "status": "ignored_stale_lww",
                        "deleted": False,
                        "table": table_name,
                        "pk": pk,
                        "incoming_ts": incoming_ts,
                        "current_lww_ts": existing["lww_ts"],
                        "leader_id": STATE["replica_id"],
                    }, trace_id)
                    return

                with WAL_LOCK:
                    STATE["offset"] += 1
                    new_offset = STATE["offset"]
                    ts_iso = datetime.now(timezone.utc).isoformat()
                    entry = {
                        "offset": new_offset,
                        "timestamp": ts_iso,
                        "lww_ts": incoming_ts,
                        "op": "DELETE",
                        "table": table_name,
                        "pk": pk,
                        "sk": sk,
                    }
                    append_wal_entry(entry)
                    apply_mutation_to_memory(entry)

                followers = get_followers_for_shard(STATE["shard_id"])
                n_total = 1 + len(followers)
                acks = 1
                ack_nodes = [STATE["replica_id"]]
                for f_rep in followers:
                    f_code, _ = http_json_request(
                        "POST",
                        f"{f_rep['url']}/internal/replicate",
                        {"entry": entry},
                        timeout=1.5,
                        trace_id=trace_id,
                    )
                    if f_code == 200:
                        acks += 1
                        ack_nodes.append(f_rep["replica_id"])

                status_out = 200 if acks >= w_quorum else 503
                self._send_json(status_out, {
                    "operation": "DELETE",
                    "table": table_name,
                    "pk": pk,
                    "deleted": True,
                    "offset": new_offset,
                    "version": new_offset,
                    "lww_ts": incoming_ts,
                    "leader_id": STATE["replica_id"],
                    "quorum": {
                        "N": n_total,
                        "W_required": w_quorum,
                        "W_acks": acks,
                        "ack_replicas": ack_nodes,
                    },
                }, trace_id)
                return

            status_out = 404
            self._send_json(404, {"error": "Endpoint not found"}, trace_id)
        finally:
            observe_request("DELETE", op_name, status_out, time.perf_counter() - t_start)


def main():
    parser = argparse.ArgumentParser(description="Distributed KV Store Node (Observed, LWW, Rebalanced)")
    parser.add_argument("--role", choices=["coordinator", "shard"], required=True)
    parser.add_argument("--node-id", default="coordinator-1")
    parser.add_argument("--shard-id", default=None)
    parser.add_argument("--replica-id", default=None)
    parser.add_argument("--replica-role", choices=["leader", "follower"], default="leader")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--coordinator-url", default=None)
    parser.add_argument("--leader-url", default=None)
    parser.add_argument("--advertise-url", default=None)
    parser.add_argument("--data-dir", default=os.path.expanduser("~/kv_data"))
    parser.add_argument("--vnodes", type=int, default=100)
    parser.add_argument("--default-w", type=int, default=2)
    parser.add_argument("--default-r", type=int, default=1)
    parser.add_argument("--rate-limit-per-min", type=int, default=0)
    parser.add_argument("--rebalance-delay-sec", type=float, default=0.12)
    args = parser.parse_args()

    STATE["role"] = args.role
    STATE["node_id"] = args.node_id
    STATE["shard_id"] = args.shard_id
    STATE["replica_id"] = args.replica_id or args.node_id
    STATE["replica_role"] = args.replica_role
    STATE["port"] = args.port
    STATE["coordinator_url"] = args.coordinator_url
    STATE["leader_url"] = args.leader_url
    STATE["advertise_url"] = args.advertise_url
    STATE["data_dir"] = args.data_dir
    STATE["ring"] = ConsistentHashRing(vnodes=args.vnodes)
    STATE["default_w"] = args.default_w
    STATE["default_r"] = args.default_r
    STATE["rate_limit_per_min"] = args.rate_limit_per_min
    STATE["rebalance_delay_sec"] = args.rebalance_delay_sec

    if args.role == "shard":
        if args.replica_role == "leader":
            existing = read_wal_since(0)
            for e in existing:
                apply_mutation_to_memory(e)
                STATE["offset"] = int(e["offset"])
            log_json("INFO", "leader_started", port=args.port, wal_offset=STATE["offset"])
        else:
            saved_off = load_follower_offset()
            STATE["offset"] = saved_off
            log_json("INFO", "follower_started", port=args.port, saved_offset=saved_off)
            sync_follower_from_leader(is_startup=True)
            t = threading.Thread(target=follower_bg_sync_loop, daemon=True)
            t.start()
    else:
        log_json(
            "INFO",
            "coordinator_started",
            port=args.port,
            default_w=args.default_w,
            default_r=args.default_r,
            rate_limit_per_min=args.rate_limit_per_min,
        )
        t_hc = threading.Thread(target=coordinator_health_poll_loop, daemon=True)
        t_hc.start()

    server = ThreadingHTTPServer(("0.0.0.0", args.port), KVRequestHandler)
    if args.role == "shard" and args.coordinator_url and args.advertise_url:
        code, resp = http_json_request(
            "POST",
            f"{args.coordinator_url}/shards/register",
            {
                "shard_id": args.shard_id,
                "replica_id": STATE["replica_id"],
                "replica_role": args.replica_role,
                "url": args.advertise_url,
            },
        )
        log_json("INFO", "replica_registered_in_coordinator", status=code, response=resp)

    server.serve_forever()


if __name__ == "__main__":
    main()
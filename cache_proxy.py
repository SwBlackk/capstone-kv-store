#!/usr/bin/env python3
"""Cache-Aside HTTP proxy with TTL, LRU eviction, and write-invalidation in front of KV Coordinator."""

from __future__ import annotations
import argparse
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request


class TTLLRUCache:
    def __init__(self, ttl_sec: float = 5.0, max_entries: int = 1000):
        self.ttl_sec = ttl_sec
        self.max_entries = max_entries
        self._lock = threading.Lock()
        self._store: OrderedDict[str, tuple[float, int, bytes, tuple[str, str]]] = OrderedDict()
        self._pk_index: dict[tuple[str, str], set[str]] = {}
        self.stats = {
            "hits": 0,
            "misses": 0,
            "invalidations": 0,
            "ttl_evictions": 0,
            "lru_evictions": 0,
        }

    def get(self, key: str):
        now = time.time()
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                self.stats["misses"] += 1
                return None, 0.0
            expires_at, status, body, pk_pair = entry
            if now >= expires_at:
                self._remove_key_locked(key, pk_pair)
                self.stats["ttl_evictions"] += 1
                self.stats["misses"] += 1
                return None, 0.0
            self._store.move_to_end(key)
            self.stats["hits"] += 1
            return (status, body), round(expires_at - now, 2)

    def put(self, key: str, status: int, body: bytes, pk_pair: tuple[str, str]):
        now = time.time()
        with self._lock:
            if key in self._store:
                self._store.move_to_end(key)
            elif len(self._store) >= self.max_entries:
                old_key, (_, _, _, old_pk) = self._store.popitem(last=False)
                if old_pk in self._pk_index:
                    self._pk_index[old_pk].discard(old_key)
                self.stats["lru_evictions"] += 1
            self._store[key] = (now + self.ttl_sec, status, body, pk_pair)
            self._pk_index.setdefault(pk_pair, set()).add(key)

    def invalidate_pk(self, table_name: str, pk: str) -> int:
        pk_pair = (table_name, pk)
        with self._lock:
            keys = list(self._pk_index.pop(pk_pair, set()))
            for k in keys:
                self._store.pop(k, None)
            if keys:
                self.stats["invalidations"] += len(keys)
            return len(keys)

    def _remove_key_locked(self, key: str, pk_pair: tuple[str, str]):
        self._store.pop(key, None)
        if pk_pair in self._pk_index:
            self._pk_index[pk_pair].discard(key)
            if not self._pk_index[pk_pair]:
                del self._pk_index[pk_pair]

    def clear(self):
        with self._lock:
            self._store.clear()
            self._pk_index.clear()
            for k in self.stats:
                self.stats[k] = 0

    def snapshot(self) -> dict:
        with self._lock:
            total = self.stats["hits"] + self.stats["misses"]
            ratio = round((self.stats["hits"] / total) * 100.0, 2) if total else 0.0
            return {
                **self.stats,
                "total_reads": total,
                "hit_ratio_pct": ratio,
                "current_size": len(self._store),
                "max_entries": self.max_entries,
                "ttl_sec": self.ttl_sec,
            }


def make_handler(coordinator_url: str, cache: TTLLRUCache):
    class CacheProxyHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def _send_bytes(self, status: int, body: bytes, x_cache: str, extra_headers: dict | None = None):
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Cache", x_cache)
            if extra_headers:
                for hk, hv in extra_headers.items():
                    self.send_header(hk, str(hv))
            self.end_headers()
            self.wfile.write(body)

        def _forward(self, method: str, body_bytes: bytes | None = None):
            url = f"{coordinator_url}{self.path}"
            headers = {}
            if body_bytes is not None:
                headers["Content-Type"] = self.headers.get("Content-Type", "application/json")
            if "X-Trace-Id" in self.headers:
                headers["X-Trace-Id"] = self.headers["X-Trace-Id"]
            req = urllib.request.Request(url, data=body_bytes, headers=headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=5.0) as resp:
                    return resp.status, resp.read()
            except urllib.error.HTTPError as e:
                return e.code, e.read()
            except Exception as e:
                return 503, json.dumps({"error": f"Coordinator error: {e}"}).encode("utf-8")

        def do_GET(self):
            parsed = urllib.parse.urlsplit(self.path)
            parts = [p for p in parsed.path.split("/") if p]

            if parsed.path == "/cache/stats":
                body = json.dumps(cache.snapshot(), indent=2).encode("utf-8")
                self._send_bytes(200, body, "BYPASS")
                return

            if len(parts) in (4, 5) and parts[0] == "tables" and parts[2] == "items":
                table_name = urllib.parse.unquote(parts[1])
                pk = urllib.parse.unquote(parts[3])
                cache_key = f"GET:{self.path}"
                cached, ttl_rem = cache.get(cache_key)
                if cached is not None:
                    status, body = cached
                    self._send_bytes(status, body, "HIT", {"X-Cache-TTL-Remaining": ttl_rem})
                    return
                status, body = self._forward("GET")
                if status == 200:
                    cache.put(cache_key, status, body, (table_name, pk))
                self._send_bytes(status, body, "MISS")
                return

            status, body = self._forward("GET")
            self._send_bytes(status, body, "BYPASS")

        def do_POST(self):
            parsed = urllib.parse.urlsplit(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length) if length > 0 else b""

            if parsed.path == "/cache/clear":
                cache.clear()
                self._send_bytes(200, json.dumps({"status": "cleared"}).encode("utf-8"), "BYPASS")
                return

            status, body = self._forward("POST", raw_body)
            x_cache = "BYPASS"
            if len(parts) == 3 and parts[0] == "tables" and parts[2] == "items" and status == 200:
                table_name = urllib.parse.unquote(parts[1])
                try:
                    payload = json.loads(raw_body.decode("utf-8"))
                    pk = str(payload.get("pk", ""))
                    if pk:
                        cache.invalidate_pk(table_name, pk)
                        x_cache = "INVALIDATE"
                except Exception:
                    pass
            self._send_bytes(status, body, x_cache)

        def do_DELETE(self):
            parsed = urllib.parse.urlsplit(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            status, body = self._forward("DELETE")
            x_cache = "BYPASS"
            if len(parts) == 4 and parts[0] == "tables" and parts[2] == "items":
                table_name = urllib.parse.unquote(parts[1])
                pk = urllib.parse.unquote(parts[3])
                cache.invalidate_pk(table_name, pk)
                x_cache = "INVALIDATE"
            self._send_bytes(status, body, x_cache)

    return CacheProxyHandler


def main():
    parser = argparse.ArgumentParser(description="Cache-Aside Proxy for KV-Store")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--coordinator-url", default="http://127.0.0.1:8000")
    parser.add_argument("--ttl", type=float, default=5.0)
    parser.add_argument("--max-entries", type=int, default=1000)
    args = parser.parse_args()

    cache = TTLLRUCache(ttl_sec=args.ttl, max_entries=args.max_entries)
    server = ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(args.coordinator_url.rstrip("/"), cache))
    print(f"Cache proxy listening on :{args.port} -> {args.coordinator_url} (TTL={args.ttl}s, max={args.max_entries})", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
#!/usr/bin/env python3
"""Функціональний тест інвалідації/TTL та бенчмарк виграшу кешуючого шару."""

from __future__ import annotations
import json
import time
import urllib.error
import urllib.request

DIRECT_URL = "http://127.0.0.1:8000"
CACHE_URL = "http://127.0.0.1:8080"


def api_req(base_url: str, method: str, path: str, payload: dict | None = None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(f"{base_url}{path}", data=data, headers=headers, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            lat_ms = (time.perf_counter() - t0) * 1000.0
            body = json.loads(resp.read().decode("utf-8"))
            return resp.status, body, dict(resp.headers), lat_ms
    except urllib.error.HTTPError as e:
        lat_ms = (time.perf_counter() - t0) * 1000.0
        body = json.loads(e.read().decode("utf-8"))
        return e.code, body, dict(e.headers), lat_ms


def percentile(values: list[float], p: float) -> float:
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(len(s) * p) - 1))
    return s[idx]


def main():
    api_req(DIRECT_URL, "POST", "/tables", {"table_name": "cache_demo", "partition_key": "user_id"})
    api_req(CACHE_URL, "POST", "/cache/clear")

    print("=" * 76)
    print("1. ПЕРЕВІРКА CACHE-ASIDE, АКТИВНОЇ ІНВАЛІДАЦІЇ (UPDATE/DELETE) ТА TTL (5 с)")
    print("=" * 76)

    st, _, hdrs, _ = api_req(
        CACHE_URL, "POST", "/tables/cache_demo/items?w=2",
        {"pk": "user_cache_1", "value": {"show": "Interstellar", "rating": 9.5}},
    )
    print(f"  [CREATE] user_cache_1=Interstellar -> HTTP {st}, X-Cache={hdrs.get('X-Cache')}")

    st, body, hdrs, lat = api_req(CACHE_URL, "GET", "/tables/cache_demo/items/user_cache_1?r=1")
    print(f"  [READ 1] HTTP {st}, X-Cache={hdrs.get('X-Cache'):10s} | show={body['value']['show']:12s} | {lat:.2f} ms")

    st, body, hdrs, lat = api_req(CACHE_URL, "GET", "/tables/cache_demo/items/user_cache_1?r=1")
    print(f"  [READ 2] HTTP {st}, X-Cache={hdrs.get('X-Cache'):10s} | show={body['value']['show']:12s} | {lat:.2f} ms (TTL left={hdrs.get('X-Cache-TTL-Remaining')}s)")

    st, _, hdrs, _ = api_req(
        CACHE_URL, "POST", "/tables/cache_demo/items?w=2",
        {"pk": "user_cache_1", "value": {"show": "Oppenheimer", "rating": 9.8}},
    )
    print(f"  [UPDATE] user_cache_1=Oppenheimer  -> HTTP {st}, X-Cache={hdrs.get('X-Cache')} (кеш очищено)")

    st, body, hdrs, lat = api_req(CACHE_URL, "GET", "/tables/cache_demo/items/user_cache_1?r=1")
    print(f"  [READ 3] HTTP {st}, X-Cache={hdrs.get('X-Cache'):10s} | show={body['value']['show']:12s} | {lat:.2f} ms (свіжі дані!)")

    st, _, hdrs, _ = api_req(CACHE_URL, "DELETE", "/tables/cache_demo/items/user_cache_1?w=2")
    print(f"  [DELETE] user_cache_1              -> HTTP {st}, X-Cache={hdrs.get('X-Cache')} (кеш очищено)")

    st, _, hdrs, _ = api_req(CACHE_URL, "GET", "/tables/cache_demo/items/user_cache_1?r=1")
    print(f"  [READ 4] після DELETE              -> HTTP {st} (застарілого запису немає)")

    api_req(
        CACHE_URL, "POST", "/tables/cache_demo/items?w=2",
        {"pk": "user_ttl_test", "value": {"show": "Dark", "ep": 1}},
    )
    _, _, h1, _ = api_req(CACHE_URL, "GET", "/tables/cache_demo/items/user_ttl_test?r=1")
    _, _, h2, _ = api_req(CACHE_URL, "GET", "/tables/cache_demo/items/user_ttl_test?r=1")
    print(f"  [TTL] До паузи: READ 1={h1.get('X-Cache')}, READ 2={h2.get('X-Cache')}. Очікуємо 5.5 с для протухання TTL...")
    time.sleep(5.5)
    _, _, h3, _ = api_req(CACHE_URL, "GET", "/tables/cache_demo/items/user_ttl_test?r=1")
    _, st_ttl, _, _ = api_req(CACHE_URL, "GET", "/cache/stats")
    print(f"  [TTL] Після 5.5 с: READ 3={h3.get('X-Cache')} | ttl_evictions={st_ttl['ttl_evictions']}")

    print("\n" + "=" * 76)
    print("2. ВИМІР ВИГРАШУ ПРОДУКТИВНОСТІ (300 читань по 20 гарячих ключах, r=1)")
    print("=" * 76)

    for i in range(20):
        api_req(
            DIRECT_URL, "POST", "/tables/cache_demo/items?w=2",
            {"pk": f"hot_key_{i}", "value": {"movie": f"Title_{i}", "views": 1000 + i}},
        )

    # Бенчмарк А: напряму на координатор (:8000)
    direct_lats = []
    t_start = time.perf_counter()
    for _ in range(15):
        for i in range(20):
            _, _, _, lat = api_req(DIRECT_URL, "GET", f"/tables/cache_demo/items/hot_key_{i}?r=1")
            direct_lats.append(lat)
    direct_total = time.perf_counter() - t_start
    direct_rps = len(direct_lats) / direct_total

    # Бенчмарк Б: через кешуючий шар (:8080)
    api_req(CACHE_URL, "POST", "/cache/clear")
    cached_lats = []
    t_start = time.perf_counter()
    for _ in range(15):
        for i in range(20):
            _, _, _, lat = api_req(CACHE_URL, "GET", f"/tables/cache_demo/items/hot_key_{i}?r=1")
            cached_lats.append(lat)
    cached_total = time.perf_counter() - t_start
    cached_rps = len(cached_lats) / cached_total

    _, stats, _, _ = api_req(CACHE_URL, "GET", "/cache/stats")

    direct_avg = sum(direct_lats) / len(direct_lats)
    cached_avg = sum(cached_lats) / len(cached_lats)

    print(
        f"  Без кешу (:8000) | RPS = {direct_rps:6.1f} ops/s | "
        f"avg = {direct_avg:5.2f} ms | p50 = {percentile(direct_lats, 0.50):5.2f} ms | "
        f"p95 = {percentile(direct_lats, 0.95):5.2f} ms | p99 = {percentile(direct_lats, 0.99):5.2f} ms"
    )
    print(
        f"  З кешем  (:8080) | RPS = {cached_rps:6.1f} ops/s | "
        f"avg = {cached_avg:5.2f} ms | p50 = {percentile(cached_lats, 0.50):5.2f} ms | "
        f"p95 = {percentile(cached_lats, 0.95):5.2f} ms | p99 = {percentile(cached_lats, 0.99):5.2f} ms"
    )
    print(
        f"  Виграш           | Прискорення avg у {direct_avg / cached_avg:.2f}x | "
        f"Приріст RPS у {cached_rps / direct_rps:.2f}x"
    )
    print(
        f"  Статистика кешу  | hits={stats['hits']}, misses={stats['misses']}, "
        f"hit_ratio={stats['hit_ratio_pct']}%, current_size={stats['current_size']}"
    )
    print("=" * 76)


if __name__ == "__main__":
    main()
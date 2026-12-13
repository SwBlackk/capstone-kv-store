#!/usr/bin/env python3
"""Вебчатбот над розподіленим key-value сховищем Streaming Service KV-Store."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


COORDINATOR_URL = os.environ.get("KV_COORDINATOR_URL", "http://56.228.6.82:8000").rstrip("/")

SEED_MOVIES = [
    ("movie_interstellar", {"title": "Interstellar", "genre": "Sci-Fi", "year": 2014, "rating": 9.5, "duration_min": 169}),
    ("movie_dune", {"title": "Dune: Part Two", "genre": "Sci-Fi", "year": 2024, "rating": 9.1, "duration_min": 166}),
    ("movie_arcane", {"title": "Arcane", "genre": "Animation", "year": 2021, "rating": 9.3, "duration_min": 42}),
    ("movie_dark", {"title": "Dark", "genre": "Thriller", "year": 2017, "rating": 9.0, "duration_min": 55}),
    ("movie_oppenheimer", {"title": "Oppenheimer", "genre": "Drama", "year": 2023, "rating": 9.2, "duration_min": 180}),
]

SEED_HISTORY = [
    ("user_anna", "2026-12-10T19:00:00", {"show": "Arcane", "duration_min": 42, "rating": 9.5}),
    ("user_anna", "2026-12-11T21:15:00", {"show": "Interstellar", "duration_min": 169, "rating": 9.8}),
    ("user_oleh", "2026-12-12T20:00:00", {"show": "Dune: Part Two", "duration_min": 166, "rating": 9.2}),
    ("user_valeriia", "2026-12-13T18:30:00", {"show": "Dark", "duration_min": 55, "rating": 9.0}),
]


def kv_call(method: str, path: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    url = f"{COORDINATOR_URL}{path}"
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    trace_id = f"chat-{int(time.time() * 1000) % 1000000:06d}"
    headers = {"X-Trace-Id": trace_id}
    if data is not None:
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            ms = round((time.perf_counter() - t0) * 1000.0, 2)
            body = json.loads(resp.read().decode("utf-8"))
            return {"ok": True, "status": resp.status, "ms": ms, "method": method, "path": path, "trace_id": body.get("trace_id", trace_id), "data": body}
    except urllib.error.HTTPError as e:
        ms = round((time.perf_counter() - t0) * 1000.0, 2)
        try:
            body = json.loads(e.read().decode("utf-8"))
        except Exception:
            body = {"error": str(e)}
        return {"ok": False, "status": e.code, "ms": ms, "method": method, "path": path, "trace_id": body.get("trace_id", trace_id), "data": body}
    except Exception as e:
        ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return {"ok": False, "status": 503, "ms": ms, "method": method, "path": path, "trace_id": trace_id, "data": {"error": str(e)}}


def seed_cluster_data() -> dict[str, int]:
    kv_call("POST", "/tables", {"table_name": "watch_history", "partition_key": "user_id", "sort_key": "timestamp"})
    kv_call("POST", "/tables", {"table_name": "movies_catalog", "partition_key": "movie_id"})
    movies_ok = 0
    for pk, val in SEED_MOVIES:
        r = kv_call("POST", "/tables/movies_catalog/items?w=2", {"pk": pk, "value": val})
        if r["ok"]:
            movies_ok += 1
    hist_ok = 0
    for pk, sk, val in SEED_HISTORY:
        r = kv_call("POST", "/tables/watch_history/items?w=2", {"pk": pk, "sk": sk, "value": val})
        if r["ok"]:
            hist_ok += 1
    return {"movies_seeded": movies_ok, "history_seeded": hist_ok}


def _extract_items(data: dict[str, Any]) -> list[dict[str, Any]]:
    def _norm(item: Any, fallback_sk: Any = None) -> dict[str, Any] | None:
        if not isinstance(item, dict):
            return None
        if isinstance(item.get("value"), dict):
            return {
                "sk": item.get("sk") or item.get("sort_key") or fallback_sk,
                "value": item["value"],
                "version": item.get("version", data.get("version")),
            }
        if "show" in item or "duration_min" in item:
            return {
                "sk": item.get("sk") or item.get("sort_key") or fallback_sk,
                "value": item,
                "version": item.get("version", data.get("version")),
            }
        return None

    for key in ("items_sorted_by_sk", "items", "records", "results", "entries", "values", "rows", "sort_keys", "data"):
        val = data.get(key)
        if isinstance(val, list) and val:
            out = [x for x in (_norm(it) for it in val) if x is not None]
            if out:
                return out
        if isinstance(val, dict) and val:
            out = [x for x in (_norm(v, k) for k, v in val.items()) if x is not None]
            if out:
                return out

    val = data.get("value")
    if isinstance(val, dict) and val:
        if "show" in val or "duration_min" in val:
            return [{"sk": data.get("sk"), "value": val, "version": data.get("version")}]
        out = [x for x in (_norm(v, k) for k, v in val.items()) if x is not None]
        if out:
            return out
    return []


def _format_trace(calls: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for c in calls:
        d = c.get("data", {})
        out.append({
            "method": c["method"],
            "path": c["path"],
            "status": c["status"],
            "ms": c["ms"],
            "trace_id": c["trace_id"],
            "shard_id": d.get("shard_id"),
            "replica_id": d.get("served_by_replica") or d.get("replica_id") or d.get("leader_id"),
        })
    return out


def handle_user_message(text: str) -> dict[str, Any]:
    msg = text.strip()
    low = msg.lower()
    calls: list[dict[str, Any]] = []

    # 1. Стан кластера / health / шарди
    if (re.search(r"\b(стан|статус|health)\b", low) or any(w in low for w in ["кластер", "реплі", "шард"])) and not any(w in low for w in ["видали", "удали", "delete", "додай", "створи"]):
        h = kv_call("GET", "/health")
        v = kv_call("GET", "/version")
        calls.extend([h, v])
        if h["ok"]:
            hd, vd = h["data"], v.get("data", {})
            reply = (
                f"Кластер працює у стані **{hd.get('status', 'unknown').upper()}** "
                f"(версія `{vd.get('version', 'n/a')}`).\n"
                f"• Активних шардів: **{hd.get('active_shards')}**\n"
                f"• Здорових реплік: **{hd.get('healthy_replicas')}/{hd.get('total_replicas')}**\n"
                f"• Uptime координатора: **{hd.get('uptime_sec')} с**"
            )
            return {"reply": reply, "calls": _format_trace(calls)}

    # 2. Список таблиць
    if any(w in low for w in ["таблиц", "tables", "схем"]):
        t = kv_call("GET", "/tables")
        calls.append(t)
        if t["ok"]:
            tables = t["data"].get("tables", {})
            if not tables:
                return {"reply": "У сховищі ще немає зареєстрованих таблиць.", "calls": _format_trace(calls)}
            lines = ["Зареєстровані таблиці у розподіленому сховищі:"]
            for name, schema in tables.items():
                sk = schema.get("sort_key") or "відсутній"
                lines.append(f"• **{name}** — partition_key: `{schema.get('partition_key')}`, sort_key: `{sk}`")
            return {"reply": "\n".join(lines), "calls": _format_trace(calls)}

    # 3. Додати запис перегляду (CREATE)
    if any(w in low for w in ["додай", "запиши", "створи", "add", "create"]):
        user_m = re.search(r"(user_[a-zA-Z0-9_]+)", msg)
        pk = user_m.group(1) if user_m else "user_anna"
        dur_m = re.search(r"(\d+)\s*(?:хв|min|м)", low)
        duration = int(dur_m.group(1)) if dur_m else 120
        title_m = re.search(r'(?:фільм|серіал|шоу|show)\s+["«]?([^"»,\n]+?)["»]?(?:\s+\d+\s*(?:хв|min)|$)', msg, re.IGNORECASE)
        show_title = title_m.group(1).strip() if title_m else "Inception"
        sk = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

        res = kv_call(
            "POST",
            "/tables/watch_history/items?w=2",
            {"pk": pk, "sk": sk, "value": {"show": show_title, "duration_min": duration}},
        )
        calls.append(res)
        if res["ok"]:
            d = res["data"]
            reply = (
                f"Запис успішно збережено у таблицю **watch_history**!\n"
                f"• Користувач: `{pk}` | Фільм/шоу: **{show_title}** (`{duration} хв`)\n"
                f"• Sort key: `{sk}` | Версія: `{d.get('version')}`\n"
                f"• Шард: `{d.get('shard_id')}` (лідер `{d.get('leader_id')}`, кворум W={d.get('quorum', {}).get('W_acks')}/{d.get('quorum', {}).get('N')})"
            )
            return {"reply": reply, "calls": _format_trace(calls)}
        return {"reply": f"Не вдалося зберегти запис: {res['data']}", "calls": _format_trace(calls)}

    # 4. Видалити запис (DELETE)
    if any(w in low for w in ["видали", "удали", "delete", "прибери"]):
        user_m = re.search(r"(user_[a-zA-Z0-9_]+)", msg)
        if not user_m:
            return {"reply": "Вкажіть ідентифікатор користувача (наприклад: *Видали останній запис user_anna*).", "calls": []}
        pk = user_m.group(1)
        read_res = kv_call("GET", f"/tables/watch_history/items/{urllib.parse.quote(pk)}?r=2")
        calls.append(read_res)
        items = _extract_items(read_res["data"]) if read_res["ok"] else []
        if not items:
            return {"reply": f"Для `{pk}` немає активних записів у `watch_history`.", "calls": _format_trace(calls)}
        target = items[-1]
        sk = target.get("sk")
        q = f"?w=2&sk={urllib.parse.quote(sk)}" if sk else "?w=2"
        del_res = kv_call("DELETE", f"/tables/watch_history/items/{urllib.parse.quote(pk)}{q}")
        calls.append(del_res)
        if del_res["ok"]:
            show_name = (target.get("value") or {}).get("show", "запис")
            reply = (
                f"Запис **{show_name}** (`sk={sk}`) для `{pk}` видалено через лідер шарда "
                f"`{del_res['data'].get('shard_id')}` (версія tombstone `{del_res['data'].get('version')}`)."
            )
            return {"reply": reply, "calls": _format_trace(calls)}
        return {"reply": f"Помилка видалення: {del_res['data']}", "calls": _format_trace(calls)}

    # 5. Перевірка наявності (EXISTS)
    if any(w in low for w in ["чи є", "існує", "exists", "перевір ключ"]):
        user_m = re.search(r"(user_[a-zA-Z0-9_]+)", msg)
        pk = user_m.group(1) if user_m else "user_oleh"
        res = kv_call("GET", f"/tables/watch_history/items/{urllib.parse.quote(pk)}/exists?r=1")
        calls.append(res)
        if res["ok"]:
            ex = res["data"].get("exists")
            shard = res["data"].get("shard_id")
            status_txt = "ІСНУЄ (exists=true)" if ex else "НЕ ЗНАЙДЕНО (exists=false)"
            return {"reply": f"Результат перевірки `EXISTS` для `{pk}` у `watch_history`: **{status_txt}** (шард `{shard}`).", "calls": _format_trace(calls)}

    # 6. Порада / каталог фільмів (READ із movies_catalog)
    if any(w in low for w in ["фільм", "каталог", "порад", "подивит", "sci-fi", "жанр", "рейтинг"]):
        found = []
        for pk, _ in SEED_MOVIES:
            r = kv_call("GET", f"/tables/movies_catalog/items/{pk}?r=1")
            calls.append(r)
            if r["ok"] and isinstance(r["data"].get("value"), dict):
                v = r["data"]["value"]
                v["_shard"] = r["data"].get("shard_id")
                found.append(v)
        genre_filter = None
        for g in ["sci-fi", "animation", "thriller", "drama"]:
            if g in low:
                genre_filter = g
        filtered = [m for m in found if (not genre_filter or m.get("genre", "").lower() == genre_filter)]
        filtered.sort(key=lambda x: x.get("rating", 0), reverse=True)
        if not filtered:
            return {"reply": "У каталозі не знайдено фільмів за цим критерієм.", "calls": _format_trace(calls)}
        header = f"Знайдено у таблиці **movies_catalog** ({'жанр ' + genre_filter.upper() if genre_filter else 'топ за рейтингом'}):"
        lines = [header]
        for m in filtered:
            lines.append(
                f"• **{m['title']}** ({m['year']}, {m['genre']}) — рейтинг **{m['rating']}**, "
                f"{m['duration_min']} хв *(шард `{m['_shard']}`)*"
            )
        return {"reply": "\n".join(lines), "calls": _format_trace(calls)}

    # 7. Історія переглядів або сумарний час для користувача (READ із watch_history)
    user_m = re.search(r"(user_[a-zA-Z0-9_]+)", msg)
    if user_m or any(w in low for w in ["історі", "дивил", "перегляд", "хвилин", "скільки часу"]):
        pk = user_m.group(1) if user_m else "user_anna"
        res = kv_call("GET", f"/tables/watch_history/items/{urllib.parse.quote(pk)}?r=2")
        calls.append(res)
        if not res["ok"]:
            return {"reply": f"Для користувача `{pk}` записи у `watch_history` не знайдено (HTTP {res['status']}).", "calls": _format_trace(calls)}
        items = _extract_items(res["data"])
        total_min = sum(int((it.get("value") or {}).get("duration_min", 0)) for it in items)
        lines = [
            f"Історія переглядів **{pk}** (прочитано з кворумом `R=2`, шард `{res['data'].get('shard_id')}`, репліка `{res['data'].get('served_by_replica')}`):"
        ]
        for it in items:
            val = it.get("value") or {}
            lines.append(f"• `{it.get('sk')}` — **{val.get('show', 'Unknown')}** ({val.get('duration_min', '?')} хв, версія `{it.get('version')}`)")
        lines.append(f"\nЗагалом записів: **{len(items)}**, сумарний час перегляду: **{total_min} хв**.")
        return {"reply": "\n".join(lines), "calls": _format_trace(calls)}

    # 8. Довідка за замовчуванням
    return {
        "reply": (
            "Я чатбот-асистент розподіленого сховища **Streaming KV-Store** (AWS `eu-north-1`). Ось приклади запитів:\n"
            "• *Який стан кластера зараз?*\n"
            "• *Які таблиці є у сховищі?*\n"
            "• *Покажи історію переглядів user_anna і скільки хвилин вона дивилася?*\n"
            "• *Порадь фільми у жанрі Sci-Fi з каталогу*\n"
            "• *Додай у watch_history для user_anna фільм Matrix 136 хв*\n"
            "• *Чи є запис для user_oleh у watch_history?*\n"
            "• *Видали останній запис user_anna*"
        ),
        "calls": [],
    }


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="uk">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Streaming KV-Store AI Chatbot</title>
  <style>
    * { box-sizing: border-box; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
    body { margin: 0; background: #0f172a; color: #e2e8f0; display: flex; flex-direction: column; height: 100vh; }
    header { padding: 14px 22px; background: #1e293b; border-bottom: 1px solid #334155; display: flex; justify-content: space-between; align-items: center; }
    header h1 { margin: 0; font-size: 18px; color: #38bdf8; }
    .badge { font-size: 12px; padding: 4px 10px; border-radius: 999px; background: #064e3b; color: #6ee7b7; border: 1px solid #059669; }
    .chips { display: flex; flex-wrap: wrap; gap: 8px; padding: 10px 22px; background: #111827; border-bottom: 1px solid #1f2937; }
    .chip { background: #1e293b; color: #cbd5e1; border: 1px solid #334155; border-radius: 16px; padding: 6px 12px; font-size: 12.5px; cursor: pointer; transition: 0.15s; }
    .chip:hover { background: #0284c7; color: #fff; border-color: #38bdf8; }
    #chat { flex: 1; overflow-y: auto; padding: 18px 22px; display: flex; flex-direction: column; gap: 14px; }
    .msg { max-width: 82%; padding: 12px 15px; border-radius: 12px; line-height: 1.5; white-space: pre-wrap; font-size: 14px; }
    .user { align-self: flex-end; background: #0284c7; color: #fff; border-bottom-right-radius: 3px; }
    .bot { align-self: flex-start; background: #1e293b; border: 1px solid #334155; border-bottom-left-radius: 3px; }
    .trace { margin-top: 8px; padding-top: 8px; border-top: 1px dashed #334155; font-family: Consolas, monospace; font-size: 11.5px; color: #94a3b8; }
    .trace span { display: block; }
    form { display: flex; gap: 10px; padding: 14px 22px; background: #1e293b; border-top: 1px solid #334155; }
    input { flex: 1; padding: 11px 14px; border-radius: 8px; border: 1px solid #475569; background: #0f172a; color: #f8fafc; font-size: 14px; outline: none; }
    input:focus { border-color: #38bdf8; }
    button.send { padding: 11px 20px; border-radius: 8px; border: none; background: #0ea5e9; color: #fff; font-weight: 600; cursor: pointer; }
    button.send:hover { background: #0284c7; }
    code { background: #0f172a; padding: 1px 5px; border-radius: 4px; color: #7dd3fc; font-family: Consolas, monospace; font-size: 12.5px; }
  </style>
</head>
<body>
  <header>
    <h1>Streaming KV-Store Chatbot (AWS eu-north-1)</h1>
    <div class="badge" id="coordBadge">Coordinator: __COORD_URL__</div>
  </header>
  <div class="chips">
    <button class="chip" onclick="sendPreset('Який стан кластера зараз?')">Стан кластера</button>
    <button class="chip" onclick="sendPreset('Покажи історію переглядів user_anna і скільки хвилин вона дивилася?')">Історія user_anna</button>
    <button class="chip" onclick="sendPreset('Порадь фільми у жанрі Sci-Fi з каталогу')">Фільми Sci-Fi</button>
    <button class="chip" onclick="sendPreset('Додай у watch_history для user_anna фільм Inception 148 хв')">Додати перегляд</button>
    <button class="chip" onclick="sendPreset('Чи є запис для user_oleh у watch_history?')">EXISTS user_oleh</button>
    <button class="chip" onclick="sendPreset('Видали останній запис user_anna')">Видалити останній</button>
  </div>
  <div id="chat"></div>
  <form id="form">
    <input id="input" type="text" placeholder="Запитайте щось про дані у кластері (наприклад: Що дивилася user_anna?)..." autocomplete="off" />
    <button class="send" type="submit">Надіслати</button>
  </form>
  <script>
    const chat = document.getElementById('chat');
    const input = document.getElementById('input');
    function fmt(t) {
      return t
        .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
        .replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>').replace(/\*([^*]+)\*/g, '<em>$1</em>')
        .replace(/`([^`]+)`/g, '<code>$1</code>');
    }
    function addMsg(role, text, calls=[]) {
      const div = document.createElement('div');
      div.className = 'msg ' + role;
      div.innerHTML = fmt(text);
      if (calls && calls.length) {
        const tr = document.createElement('div');
        tr.className = 'trace';
        tr.innerHTML = calls.map(c =>
          `<span>&rarr; ${c.method} ${c.path} | HTTP ${c.status} | ${c.ms} ms | trace=${c.trace_id}` +
          (c.shard_id ? ` | shard=${c.shard_id}` : '') +
          (c.replica_id ? ` | replica=${c.replica_id}` : '') + `</span>`
        ).join('');
        div.appendChild(tr);
      }
      chat.appendChild(div);
      chat.scrollTop = chat.scrollHeight;
    }
    async function ask(text) {
      if (!text.trim()) return;
      addMsg('user', text);
      input.value = '';
      const res = await fetch('/api/chat', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({message: text})
      });
      const data = await res.json();
      addMsg('bot', data.reply, data.calls);
    }
    function sendPreset(t) { ask(t); }
    document.getElementById('form').addEventListener('submit', e => { e.preventDefault(); ask(input.value); });
    addMsg('bot', 'Вітаю! Я підключений до вашого розподіленого KV-кластера в AWS. Натисніть швидкий запит угорі або введіть запитання природною мовою.');
  </script>
</body>
</html>
"""


class ChatbotHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            html = HTML_PAGE.replace("__COORD_URL__", COORDINATOR_URL).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
            return
        self.send_error(404)

    def do_POST(self):
        if self.path == "/api/chat":
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            req = json.loads(raw.decode("utf-8"))
            result = handle_user_message(str(req.get("message", "")))
            out = json.dumps(result, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)
            return
        self.send_error(404)


def main():
    global COORDINATOR_URL
    parser = argparse.ArgumentParser(description="Streaming KV-Store Chatbot")
    parser.add_argument("--port", type=int, default=8500)
    parser.add_argument("--coordinator-url", default=COORDINATOR_URL)
    args = parser.parse_args()
    COORDINATOR_URL = args.coordinator_url.rstrip("/")

    seeded = seed_cluster_data()
    print(f"Seeded AWS cluster ({COORDINATOR_URL}): {seeded}", flush=True)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), ChatbotHandler)
    print(f"Chatbot UI running at http://localhost:{args.port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
#!/usr/bin/env python3
"""MCP-сервер для розподіленого key-value сховища Streaming Service KV-Store."""

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional

from mcp.server.fastmcp import FastMCP

COORDINATOR_URL = os.environ.get("KV_COORDINATOR_URL", "http://56.228.6.82:8000").rstrip("/")
ALLOW_DELETE = os.environ.get("KV_ALLOW_DELETE", "true").lower() == "true"

mcp = FastMCP("streaming-kv-store")


def _api_call(method: str, path: str, payload: Optional[dict] = None) -> dict[str, Any]:
    url = f"{COORDINATOR_URL}{path}"
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    headers = {"X-Trace-Id": f"mcp-{os.getpid()}"}
    if data is not None:
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            return {
                "http_status": resp.status,
                "data": json.loads(resp.read().decode("utf-8")),
            }
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode("utf-8"))
        except Exception:
            body = {"error": str(e)}
        return {"http_status": e.code, "data": body}
    except Exception as e:
        return {"http_status": 503, "data": {"error": f"Coordinator unreachable: {e}"}}


@mcp.tool()
def kv_exists(table_name: str, pk: str, sk: Optional[str] = None, r: int = 1) -> str:
    """EXISTS: перевірити, чи існує запис за первинним ключем pk (і опціональним sort key sk) у таблиці."""
    params = [f"r={r}"]
    if sk:
        params.append(f"sk={urllib.parse.quote(sk)}")
    q_str = "?" + "&".join(params)
    res = _api_call("GET", f"/tables/{urllib.parse.quote(table_name)}/items/{urllib.parse.quote(pk)}/exists{q_str}")
    return json.dumps(res, ensure_ascii=False, indent=2)


@mcp.tool()
def kv_create(
    table_name: str,
    pk: str,
    value: dict[str, Any],
    sk: Optional[str] = None,
    w: int = 2,
) -> str:
    """CREATE: зберегти або оновити пару ключ-значення у розподіленому сховищі (з реплікацією та кворумом W)."""
    body: dict[str, Any] = {"pk": pk, "value": value}
    if sk:
        body["sk"] = sk
    res = _api_call("POST", f"/tables/{urllib.parse.quote(table_name)}/items?w={w}", payload=body)
    return json.dumps(res, ensure_ascii=False, indent=2)


@mcp.tool()
def kv_read(table_name: str, pk: str, sk: Optional[str] = None, r: int = 2) -> str:
    """READ: прочитати запис за ключем pk (або всі записи партиції, відсортовані за sk) із метаданими джерела."""
    params = [f"r={r}"]
    if sk:
        params.append(f"sk={urllib.parse.quote(sk)}")
    q_str = "?" + "&".join(params)
    res = _api_call("GET", f"/tables/{urllib.parse.quote(table_name)}/items/{urllib.parse.quote(pk)}{q_str}")
    return json.dumps(res, ensure_ascii=False, indent=2)


@mcp.tool()
def kv_delete(table_name: str, pk: str, sk: Optional[str] = None, w: int = 2) -> str:
    """DELETE: видалити запис за ключем pk (і опціональним sk) через вузол-лідер із фіксацією LWW tombstone."""
    if not ALLOW_DELETE:
        return json.dumps({"error": "Delete tool is disabled by server policy (KV_ALLOW_DELETE=false)"}, ensure_ascii=False)
    params = [f"w={w}"]
    if sk:
        params.append(f"sk={urllib.parse.quote(sk)}")
    q_str = "?" + "&".join(params)
    res = _api_call("DELETE", f"/tables/{urllib.parse.quote(table_name)}/items/{urllib.parse.quote(pk)}{q_str}")
    return json.dumps(res, ensure_ascii=False, indent=2)


@mcp.tool()
def kv_list_tables() -> str:
    """Отримати список усіх зареєстрованих таблиць та їхніх схем (partition_key, sort_key)."""
    res = _api_call("GET", "/tables")
    return json.dumps(res, ensure_ascii=False, indent=2)


@mcp.tool()
def kv_cluster_health() -> str:
    """Перевірити стан кластера (кількість активних шардів, здорових реплік та версію збірки)."""
    health = _api_call("GET", "/health")
    version = _api_call("GET", "/version")
    return json.dumps({"health": health["data"], "version": version["data"]}, ensure_ascii=False, indent=2)


if __name__ == "__main__":
    mcp.run()
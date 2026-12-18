"""Tests for MCP 2026-07-28 stateless transport & protocol compliance."""
from __future__ import annotations

import http.client
import json
import threading
from http.server import HTTPServer
from socketserver import ThreadingMixIn

import pytest

from any2heliosdb.mcp.auth import Principal, Role, TokenAuthenticator
from any2heliosdb.mcp.protocol import (
    HEADER_MISMATCH,
    INVALID_PARAMS,
    PROTOCOL_VERSION,
    SUPPORTED_PROTOCOL_VERSIONS,
    Dispatcher,
)
from any2heliosdb.mcp.server import _make_http_handler
from any2heliosdb.mcp.tools import build_catalog


def _principal(role: Role = Role.ADMIN) -> Principal:
    return Principal(role=role, token_id="tok_test")


def _start_test_server(profile: str = "full"):
    reg = build_catalog(profile=profile)
    disp = Dispatcher(reg)
    auth = TokenAuthenticator({"vtok": Role.VIEWER, "atok": Role.ADMIN})
    handler = _make_http_handler(disp, auth)
    class _Server(ThreadingMixIn, HTTPServer):
        daemon_threads = True

    httpd = _Server(("127.0.0.1", 0), handler)
    port = httpd.server_address[1]
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    return httpd, port


def test_supported_protocol_versions_include_2026_07_28():
    assert PROTOCOL_VERSION == "2026-07-28"
    assert SUPPORTED_PROTOCOL_VERSIONS == (
        "2026-07-28",
        "2025-11-25",
        "2025-06-18",
        "2025-03-26",
        "2024-11-05",
    )
    disp = Dispatcher(build_catalog())
    for ver in SUPPORTED_PROTOCOL_VERSIONS:
        r = disp.handle(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": ver}},
            _principal(Role.VIEWER),
        )
        assert r["result"]["protocolVersion"] == ver


def test_server_discover_returns_capabilities_info_and_ttl_metadata():
    disp = Dispatcher(build_catalog())
    viewer_resp = disp.handle(
        {"jsonrpc": "2.0", "id": 10, "method": "server/discover", "params": {"_meta": {"trace": "t1"}}},
        _principal(Role.VIEWER),
    )
    res = viewer_resp["result"]
    assert res["protocolVersion"] == "2026-07-28"
    assert res["serverInfo"]["name"] == "any2heliosdb-mcp"
    assert res["capabilities"]["discovery"]["stateless"] is True
    assert res["resultType"] == "complete"
    assert res["ttlMs"] == 60_000
    assert res["cacheScope"] == "session"

    by_name = {t["name"]: t for t in res["tools"]}
    assert "migrate" not in by_name
    assert by_name["doctor"]["ttlMs"] == 60_000
    assert by_name["doctor"]["cacheScope"] == "global"
    assert by_name["assess"]["ttlMs"] == 15_000
    assert by_name["assess"]["cacheScope"] == "session"


def test_tools_call_returns_result_type_complete_and_accepts_params_meta():
    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {
                "name": "doctor",
                "arguments": {},
                "_meta": {"progressToken": "p-1"},
            },
        },
        _principal(Role.VIEWER),
    )
    result = resp["result"]
    assert result["resultType"] == "complete"
    assert result["ttlMs"] == 60_000
    assert result["cacheScope"] == "global"
    assert result["structuredContent"]["ok"] is True

    bad_meta = disp.handle(
        {
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {"name": "doctor", "arguments": {}, "_meta": "bad"},
        },
        _principal(Role.VIEWER),
    )
    assert bad_meta["error"]["code"] == INVALID_PARAMS


@pytest.mark.parametrize(
    "headers, body",
    [
        (
            {"MCP-Protocol-Version": "2024-01-01"},
            {"jsonrpc": "2.0", "id": 1, "method": "ping"},
        ),
        (
            {"MCP-Protocol-Version": "2026-07-28"},
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
        ),
        (
            {"MCP-Protocol-Version": "2026-07-28", "Mcp-Method": "tools/list"},
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "doctor", "arguments": {}}},
        ),
        (
            {"MCP-Protocol-Version": "2026-07-28", "Mcp-Method": "tools/call", "Mcp-Name": "assess"},
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "doctor", "arguments": {}}},
        ),
        (
            {"MCP-Protocol-Version": "2026-07-28", "Mcp-Name": "doctor"},
            {"jsonrpc": "2.0", "id": 1, "method": "ping"},
        ),
    ],
)
def test_http_header_mismatch_returns_400_and_jsonrpc_minus_32020(headers, body):
    httpd, port = _start_test_server()
    try:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        req_headers = {"Authorization": "Bearer vtok", "Content-Type": "application/json", "Connection": "close"}
        req_headers.update(headers)
        conn.request("POST", "/mcp", body=json.dumps(body), headers=req_headers)
        resp = conn.getresponse()
        payload = json.loads(resp.read().decode("utf-8"))
        conn.close()
        assert resp.status == 400
        assert payload["error"]["code"] == HEADER_MISMATCH
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_http_matching_headers_succeed_and_get_delete_enforce_405_for_2026_07_28():
    httpd, port = _start_test_server()
    try:
        # 1. POST /mcp with matching 2026-07-28 headers succeeds with 200
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request(
            "POST",
            "/mcp",
            body=json.dumps({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "doctor", "arguments": {}, "_meta": {"reqId": "r1"}},
            }),
            headers={
                "Authorization": "Bearer vtok",
                "Content-Type": "application/json",
                "MCP-Protocol-Version": "2026-07-28",
                "Mcp-Method": "tools/call",
                "Mcp-Name": "doctor",
            },
        )
        r_post = conn.getresponse()
        body = json.loads(r_post.read().decode("utf-8"))
        assert r_post.status == 200
        assert r_post.getheader("MCP-Protocol-Version") == "2026-07-28"
        assert body["result"]["resultType"] == "complete"
        assert body["result"]["structuredContent"]["ok"] is True

        # 2. Standalone GET /mcp with MCP-Protocol-Version: 2026-07-28 -> 405 + Allow: POST
        conn.request(
            "GET",
            "/mcp",
            headers={"Authorization": "Bearer vtok", "MCP-Protocol-Version": "2026-07-28"},
        )
        r_get_2026 = conn.getresponse()
        r_get_2026.read()
        assert r_get_2026.status == 405
        assert r_get_2026.getheader("Allow") == "POST"

        # 3. Standalone DELETE /mcp with MCP-Protocol-Version: 2026-07-28 -> 405 + Allow: POST
        conn.request(
            "DELETE",
            "/mcp",
            headers={"Authorization": "Bearer vtok", "MCP-Protocol-Version": "2026-07-28"},
        )
        r_del_2026 = conn.getresponse()
        r_del_2026.read()
        assert r_del_2026.status == 405
        assert r_del_2026.getheader("Allow") == "POST"

        # 4. Health check remains 200 even with 2026-07-28 header
        conn.request("GET", "/healthz", headers={"MCP-Protocol-Version": "2026-07-28"})
        r_health = conn.getresponse()
        health_body = json.loads(r_health.read().decode("utf-8"))
        assert r_health.status == 200
        assert health_body["status"] == "ok"

        # 5. Legacy GET /mcp without 2026-07-28 keeps SSE stream intact (200 text/event-stream)
        conn2 = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn2.request(
            "GET",
            "/mcp",
            headers={"Authorization": "Bearer vtok", "MCP-Protocol-Version": "2025-06-18", "Connection": "close"},
        )
        r_sse = conn2.getresponse()
        assert r_sse.status == 200
        assert "text/event-stream" in (r_sse.getheader("Content-Type") or "")
        conn2.close()
        conn.close()
    finally:
        httpd.shutdown()
        httpd.server_close()

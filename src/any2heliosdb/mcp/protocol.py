"""A tiny, transport-agnostic MCP / JSON-RPC-2.0 dispatcher.

This is the portable core the HTTP and stdio servers share. It implements
stateless Model Context Protocol 2026-07-28 (as well as 2025-11-25,
2025-06-18, 2025-03-26, and 2024-11-05):

* ``initialize``      — handshake + capability advertisement
* ``server/discover`` — stateless server capabilities, info & tool discovery
* ``tools/list``      — the tools the *authenticated caller's role* may call
* ``tools/call``      — RBAC-checked dispatch, structured-JSON result
* ``ping``            — liveness

Authentication is layered *outside* this dispatcher (the HTTP server checks the
Bearer header per request); the dispatcher receives an already-resolved
:class:`~any2heliosdb.mcp.auth.Principal`.
"""
from __future__ import annotations

import json
from typing import Any, Dict, Mapping, Optional

from ..errors import Any2HeliosError
from .auth import ForbiddenError, Principal
from .tools import ToolRegistry

SUPPORTED_PROTOCOL_VERSIONS = (
    "2026-07-28",
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
)
PROTOCOL_VERSION = "2026-07-28"
SERVER_NAME = "any2heliosdb-mcp"

# JSON-RPC 2.0 error codes (negative reserved range + MCP conventions).
PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603
# MCP/app convention: 403 forbidden surfaces as a tools/call application error.
FORBIDDEN = -32001
# MCP 2026-07-28 stateless transport header-vs-body consistency mismatch.
HEADER_MISMATCH = -32020


def _result(rpc_id: Any, result: Dict[str, Any]) -> Dict[str, Any]:
    return {"jsonrpc": "2.0", "id": rpc_id, "result": result}


def _error(rpc_id: Any, code: int, message: str,
           data: Optional[Any] = None) -> Dict[str, Any]:
    err: Dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": rpc_id, "error": err}


def _tool_result(
    content_obj: Dict[str, Any],
    is_error: bool = False,
    ttl_ms: int = 0,
    cache_scope: str = "none",
) -> Dict[str, Any]:
    """Wrap a structured dict as an MCP ``tools/call`` result."""
    text = json.dumps(content_obj, default=str)
    return {
        "content": [{"type": "text", "text": text}],
        "structuredContent": content_obj,
        "isError": is_error,
        "resultType": "complete",
        "ttlMs": ttl_ms,
        "cacheScope": cache_scope,
    }


def validate_http_headers(
    message: Any,
    headers: Optional[Mapping[str, str]],
) -> Optional[Dict[str, Any]]:
    """Validate MCP 2026-07-28 header-vs-body consistency.

    Checks ``MCP-Protocol-Version``, ``Mcp-Method``, and ``Mcp-Name`` against
    the parsed JSON-RPC body, returning a JSON-RPC ``-32020`` error dict on
    mismatch, or ``None`` when consistent.
    """
    if not headers:
        return None
    lower = {str(k).lower(): str(v).strip() for k, v in headers.items() if v is not None}
    rpc_id = message.get("id") if isinstance(message, dict) else None
    if not isinstance(message, dict):
        return None
    method = message.get("method")
    raw_params = message.get("params")
    params = raw_params if isinstance(raw_params, dict) else {}

    hdr_ver = lower.get("mcp-protocol-version")
    if hdr_ver:
        if hdr_ver not in SUPPORTED_PROTOCOL_VERSIONS:
            return _error(
                rpc_id,
                HEADER_MISMATCH,
                f"unsupported MCP-Protocol-Version header: {hdr_ver!r}",
                data={"header": "MCP-Protocol-Version", "value": hdr_ver},
            )
        if method == "initialize" and "protocolVersion" in params:
            body_ver = params.get("protocolVersion")
            if body_ver != hdr_ver:
                return _error(
                    rpc_id,
                    HEADER_MISMATCH,
                    f"MCP-Protocol-Version header {hdr_ver!r} mismatches params.protocolVersion {body_ver!r}",
                    data={"header": "MCP-Protocol-Version", "expected": body_ver, "actual": hdr_ver},
                )

    hdr_method = lower.get("mcp-method")
    if hdr_method and hdr_method != method:
        return _error(
            rpc_id,
            HEADER_MISMATCH,
            f"Mcp-Method header {hdr_method!r} mismatches JSON-RPC method {method!r}",
            data={"header": "Mcp-Method", "expected": method, "actual": hdr_method},
        )

    hdr_name = lower.get("mcp-name")
    if hdr_name:
        body_name = params.get("name")
        if method == "tools/call":
            if body_name != hdr_name:
                return _error(
                    rpc_id,
                    HEADER_MISMATCH,
                    f"Mcp-Name header {hdr_name!r} mismatches params.name {body_name!r}",
                    data={"header": "Mcp-Name", "expected": body_name, "actual": hdr_name},
                )
        elif body_name is None or body_name != hdr_name:
            return _error(
                rpc_id,
                HEADER_MISMATCH,
                f"Mcp-Name header {hdr_name!r} mismatches request method/name ({method!r}, {body_name!r})",
                data={"header": "Mcp-Name", "expected": body_name, "actual": hdr_name},
            )

    return None


class Dispatcher:
    """Routes a single JSON-RPC request for an authenticated principal."""

    def __init__(self, registry: ToolRegistry):
        self.registry = registry

    def handle(
        self,
        message: Dict[str, Any],
        principal: Principal,
        headers: Optional[Mapping[str, str]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Handle one parsed JSON-RPC message. Returns the response dict, or
        ``None`` for a notification (no ``id``) that needs no reply."""
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
            return _error(message.get("id") if isinstance(message, dict) else None,
                          INVALID_REQUEST, "not a JSON-RPC 2.0 request")

        hdr_error = validate_http_headers(message, headers)
        if hdr_error is not None:
            return hdr_error

        rpc_id = message.get("id")
        method = message.get("method")
        raw_params = message.get("params")
        if raw_params is None:
            params: Dict[str, Any] = {}
        elif isinstance(raw_params, dict):
            params = raw_params
        else:
            return _error(rpc_id, INVALID_PARAMS, "'params' must be an object")

        if "_meta" in params and params["_meta"] is not None and not isinstance(params["_meta"], dict):
            return _error(rpc_id, INVALID_PARAMS, "'params._meta' must be an object")

        is_notification = "id" not in message

        if method == "initialize":
            req_ver = params.get("protocolVersion")
            negotiated = req_ver if req_ver in SUPPORTED_PROTOCOL_VERSIONS else PROTOCOL_VERSION
            resp = _result(rpc_id, {
                "protocolVersion": negotiated,
                "capabilities": {
                    "tools": {"listChanged": False},
                    "discovery": {"stateless": True, "ttlMs": 60_000, "cacheScope": "session"},
                },
                "serverInfo": {"name": SERVER_NAME, "version": _server_version()},
            })
            return None if is_notification else resp

        if method == "server/discover":
            if is_notification:
                return None
            return _result(rpc_id, {
                "protocolVersion": PROTOCOL_VERSION,
                "serverInfo": {"name": SERVER_NAME, "version": _server_version()},
                "capabilities": {
                    "tools": {"listChanged": False},
                    "discovery": {"stateless": True, "ttlMs": 60_000, "cacheScope": "session"},
                },
                "tools": self.registry.list_meta(principal),
                "resultType": "complete",
                "ttlMs": 60_000,
                "cacheScope": "session",
            })

        if method in ("notifications/initialized", "initialized"):
            return None  # client handshake ack; nothing to return

        if method == "ping":
            return None if is_notification else _result(rpc_id, {})

        if method == "tools/list":
            return _result(rpc_id, {
                "tools": self.registry.list_meta(principal),
                "resultType": "complete",
            })

        if method == "tools/call":
            return self._call(rpc_id, params, principal)

        if is_notification:
            return None
        return _error(rpc_id, METHOD_NOT_FOUND, "unknown method: {}".format(method))

    def _call(self, rpc_id: Any, params: Dict[str, Any],
              principal: Principal) -> Dict[str, Any]:
        name = params.get("name")
        arguments = params.get("arguments") or {}
        if not isinstance(name, str) or not name:
            return _error(rpc_id, INVALID_PARAMS, "tools/call requires a 'name'")
        if not isinstance(arguments, dict):
            return _error(rpc_id, INVALID_PARAMS, "'arguments' must be an object")
        ttl_ms, cache_scope = self.registry.cache_hints(name, arguments)
        try:
            result = self.registry.call(principal, name, arguments)
        except ForbiddenError as e:
            return _error(rpc_id, FORBIDDEN, str(e), data={"status": 403})
        except KeyError as e:
            return _error(rpc_id, METHOD_NOT_FOUND, str(e).strip("'"))
        except Any2HeliosError as e:
            return _result(rpc_id, _tool_result(
                {"ok": False, "error": str(e), "error_type": type(e).__name__},
                is_error=True, ttl_ms=0, cache_scope="none"))
        except Exception as e:  # noqa: BLE001
            return _result(rpc_id, _tool_result(
                {"ok": False, "error": str(e), "error_type": type(e).__name__},
                is_error=True, ttl_ms=0, cache_scope="none"))
        return _result(rpc_id, _tool_result(result, ttl_ms=ttl_ms, cache_scope=cache_scope))


def _server_version() -> str:
    from .. import __version__

    return __version__

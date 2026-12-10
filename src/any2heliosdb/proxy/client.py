"""Stdlib HTTP client for the HeliosProxy v3.3.2 admin REST API."""
from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from ..errors import Any2HeliosError

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..config.model import ProjectConfig


class ProxyAdminError(Any2HeliosError):
    """Raised when a HeliosProxy admin endpoint returns an unexpected HTTP error."""

    def __init__(
        self,
        message: str,
        status_code: int = 0,
        payload: Any = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.payload = payload


class ProxyAdminClient:
    """Typed wrapper over HeliosProxy admin endpoints (stdlib ``urllib`` only)."""

    def __init__(
        self,
        admin_url: str,
        token: Optional[str] = None,
        timeout: int = 10,
    ) -> None:
        base = (admin_url or "").strip().rstrip("/")
        if not base:
            raise ProxyAdminError("proxy admin_url must not be empty")
        if not base.startswith(("http://", "https://")):
            base = "http://" + base
        self.admin_url = base
        self.token = token
        self.timeout = max(1, int(timeout))

    def _request(
        self,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        *,
        allow_statuses: tuple[int, ...] = (),
    ) -> tuple[int, Dict[str, Any]]:
        url = self.admin_url + path
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        if self.token:
            headers["Authorization"] = "Bearer {}".format(self.token)
        req = urllib.request.Request(url, data=data, headers=headers, method=method.upper())
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                parsed = json.loads(raw) if raw.strip() else {}
                return int(getattr(resp, "status", 200)), (
                    parsed if isinstance(parsed, dict) else {"value": parsed}
                )
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw) if raw.strip() else {}
            except ValueError:
                parsed = {"error": raw.strip() or exc.reason}
            payload = parsed if isinstance(parsed, dict) else {"value": parsed}
            if exc.code in allow_statuses:
                return int(exc.code), payload
            err_detail = payload.get("error") if isinstance(payload, dict) else str(payload)
            raise ProxyAdminError(
                "HeliosProxy admin {} {} returned HTTP {}: {}".format(
                    method.upper(), path, exc.code, err_detail or exc.reason
                ),
                status_code=int(exc.code),
                payload=payload,
            ) from exc
        except urllib.error.URLError as exc:
            raise ProxyAdminError(
                "failed to reach HeliosProxy admin at {}: {}".format(self.admin_url, exc.reason)
            ) from exc

    # --- switchover write-hold gate -----------------------------------------
    def get_switchover(self) -> Dict[str, Any]:
        _, payload = self._request("GET", "/api/switchover")
        return payload

    def hold_writes(self, scope: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        body: Dict[str, Any] = {"action": "hold"}
        if scope is not None:
            body["scope"] = scope
        _, payload = self._request("POST", "/api/switchover", body)
        return payload

    def release_writes(self) -> Dict[str, Any]:
        _, payload = self._request("POST", "/api/switchover", {"action": "release"})
        return payload

    # --- migration traffic mirror & cutover ---------------------------------
    def migration_status(self) -> Optional[Dict[str, Any]]:
        status, payload = self._request("GET", "/api/migration/status", allow_statuses=(503,))
        if status == 503:
            return None
        return payload

    def cutover(self, hold_ms: int = 5000, force: bool = False) -> Dict[str, Any]:
        _, payload = self._request(
            "POST",
            "/api/migration/cutover",
            {"hold_ms": max(0, int(hold_ms)), "force": bool(force)},
        )
        return payload

    def rollback_cutover(self) -> Dict[str, Any]:
        _, payload = self._request("POST", "/api/migration/cutover/rollback", {})
        return payload

    # --- cache invalidation --------------------------------------------------
    def invalidate_cache(self, tables: Optional[List[str]] = None) -> Dict[str, Any]:
        tbls = [str(t) for t in (tables or []) if t]
        status, payload = self._request(
            "POST",
            "/api/fleet/invalidate",
            {
                "tables": tbls,
                "flush_all": not bool(tbls),
                "reload_plugins": False,
            },
            allow_statuses=(503,),
        )
        if status == 503:
            return {"ok": False, "skipped": True, "reason": payload.get("error", "unavailable")}
        return payload

    # --- sharding telemetry & simulation ------------------------------------
    def sharding_what_if(
        self,
        sharding_cfg: Dict[str, Any],
        queries: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        _, payload = self._request(
            "POST",
            "/api/sharding/what_if",
            {"sharding": sharding_cfg, "queries": list(queries or [])},
        )
        return payload

    # --- CoW branches via Proxy API -----------------------------------------
    def create_branch(self, name: str, base: Optional[str] = "main") -> Dict[str, Any]:
        body: Dict[str, Any] = {"name": name}
        if base:
            body["base"] = base
        _, payload = self._request("POST", "/api/branch", body)
        return payload

    def drop_branch(self, name: str) -> Dict[str, Any]:
        q = urllib.parse.urlencode({"name": name})
        _, payload = self._request("DELETE", "/api/branch?{}".format(q))
        return payload


def maybe_invalidate_proxy_cache(
    cfg: "ProjectConfig",
    tables: Optional[List[str]] = None,
) -> Optional[Dict[str, Any]]:
    """Best-effort Proxy fleet cache invalidation after direct/out-of-band loads."""
    proxy = getattr(cfg, "proxy", None)
    if not proxy or not getattr(proxy, "admin_url", None) or not getattr(proxy, "invalidate_cache", False):
        return None
    try:
        client = ProxyAdminClient(proxy.admin_url, token=proxy.resolved_token())
        return client.invalidate_cache(tables=tables)
    except Exception as exc:  # noqa: BLE001 - cache flush must not mask a successful write
        return {"ok": False, "error": str(exc)}

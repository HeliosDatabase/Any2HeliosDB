"""Hermetic unit tests for Phase 3: HeliosProxy v3.3.2 sharding, cutover, advisor & branches."""
from __future__ import annotations

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List

import pytest

from any2heliosdb.assess.sharding import (
    recommend_sharding,
    render_proxy_toml,
    sharding_section_dict,
)
from any2heliosdb.config.model import (
    LlmConfig,
    ProjectConfig,
    ProxyConfig,
    SourceConfig,
    TargetConfig,
)
from any2heliosdb.config.store import load_config, save_config
from any2heliosdb.constants import Edition, SourceDialect, TargetDriverKind
from any2heliosdb.core.catalog_model import (
    Column,
    DataType,
    ForeignKey,
    PrimaryKey,
    Schema,
    Table,
)
from any2heliosdb.errors import ConfigError
from any2heliosdb.mcp.auth import Principal, Role
from any2heliosdb.mcp.tools import build_catalog
from any2heliosdb.proxy.client import ProxyAdminClient, ProxyAdminError
from any2heliosdb.proxy.cutover import run_cutover
from any2heliosdb.sandbox.branch import sandbox_branch_session
from any2heliosdb.target.base import CapabilityMatrix, TargetDsn, validate_branch_ident
from any2heliosdb.target.capability import _probe_helios_proxy
from any2heliosdb.target.psycopg_driver import PsycopgDriver

if sys.version_info >= (3, 11):
    import tomllib as _toml
else:
    import tomli as _toml


def _render_q(q: object) -> str:
    return q.as_string() if hasattr(q, "as_string") else str(q)


class _FakeExplainConn:
    def __init__(self, payload=None, fail: bool = False) -> None:
        self.autocommit = True
        self._payload = payload
        self._fail = fail
        self.rolled_back = 0

    def cursor(self):
        conn = self

        class _Cur:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                if conn._fail:
                    raise RuntimeError('unrecognized EXPLAIN option "helios"')

            def fetchall(self):
                return [(conn._payload,)]

        return _Cur()

    def rollback(self) -> None:
        self.rolled_back += 1


def test_probe_helios_proxy_detects_plain_vs_sharded():
    assert _probe_helios_proxy(_FakeExplainConn(fail=True)) == (False, False)  # type: ignore[arg-type]
    plain = {"classification": {"kind": "read"}, "route_reason": "primary"}
    assert _probe_helios_proxy(_FakeExplainConn(payload=json.dumps(plain))) == (True, False)  # type: ignore[arg-type]
    sharded = {
        "classification": {"kind": "read"},
        "route_reason": "sharded",
        "sharding": {"reason": "passthrough", "target_shards": ["s0"], "slot": None, "summary": ""},
    }
    assert _probe_helios_proxy(_FakeExplainConn(payload=[sharded])) == (True, True)  # type: ignore[arg-type]


class _WriteCursor:
    def __init__(self, explain_reason: str = "copy_split") -> None:
        self.sql: List[str] = []
        self.copies: List[str] = []
        self.written: List[tuple] = []
        self.rowcount = 1
        self.description: List[Any] = []
        self._explain_reason = explain_reason
        self._last_sql = ""

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, query, params=None):
        s = _render_q(query)
        self._last_sql = s
        self.sql.append(s)

    def fetchall(self):
        if self._last_sql.startswith("EXPLAIN (HELIOS"):
            return [(json.dumps({"sharding": {"reason": self._explain_reason}}),)]
        return []

    def copy(self, stmt):
        self.copies.append(_render_q(stmt))
        outer = self

        class _CP:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def set_types(self, oids):
                pass

            def write_row(self, r):
                outer.written.append(tuple(r))

        return _CP()


class _WriteConn:
    def __init__(self, explain_reason: str = "copy_split") -> None:
        self.cur = _WriteCursor(explain_reason=explain_reason)
        self.autocommit = True

    def transaction(self):
        class _Txn:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        return _Txn()

    def cursor(self):
        return self.cur


def test_psycopg_driver_sharded_wire_rules():
    d_plain = PsycopgDriver(TargetDsn(), copy_format="binary", bulk_load_gucs=False)
    d_plain._conn = _WriteConn()
    d_plain.capabilities = CapabilityMatrix(
        edition=Edition.NANO, copy_from_stdin=True, copy_binary=True, batch_upsert=True, proxy_sharded=False
    )
    d_plain.load_range("orders", ["id", "v"], [(1, "a")], where="id >= 1")
    assert d_plain._conn.cur.sql == [
        "DELETE FROM orders WHERE id >= 1",
        "SELECT id, v FROM orders LIMIT 0",
    ]

    d_shard = PsycopgDriver(TargetDsn(), copy_format="binary", proxy_sharded=True)
    d_shard._conn = _WriteConn()
    d_shard.capabilities = CapabilityMatrix(
        edition=Edition.NANO,
        copy_from_stdin=True,
        copy_binary=True,
        batch_upsert=True,
        via_proxy=True,
        proxy_sharded=True,
    )
    # Rule A: binary COPY disabled when sharded (HeliosProxy CopySplit expects text COPY).
    use_bin, oids = d_shard._resolve_copy_mode(d_shard._conn.cur, "orders", "id, v", 2)
    assert (use_bin, oids) == (False, None)

    # Rule B: load_range prefixes /*helios:shard=all*/ on keyless/range DELETE.
    d_shard.load_range("orders", ["id", "v"], [(1, "a"), (2, "b")], where="id >= 1")
    assert d_shard._conn.cur.sql[0] == "/*helios:shard=all*/ DELETE FROM orders WHERE id >= 1"
    assert d_shard._conn.cur.copies == ["COPY orders (id, v) FROM STDIN"]

    # Reference/local broadcast tables on sharded Proxy route COPY via literal INSERTs.
    d_ref = PsycopgDriver(TargetDsn(), proxy_sharded=True)
    d_ref._conn = _WriteConn(explain_reason="reference_broadcast")
    d_ref.capabilities = CapabilityMatrix(edition=Edition.NANO, copy_from_stdin=True, proxy_sharded=True)
    n_ref = d_ref.load_range("currencies", ["code", "rate"], [("USD", "1.0")], where="1=1")
    assert n_ref == 1
    assert d_ref._conn.cur.copies == []
    assert any("INSERT INTO currencies" in s for s in d_ref._conn.cur.sql)

    # Rule C: upsert & delete_keys stay single-row (+ shard=all hint on delete_keys) when sharded.
    d_shard._conn.cur.sql.clear()
    d_shard.upsert("orders", ["id"], ["id", "v"], [(1, "a"), (2, "b")])
    assert len(d_shard._conn.cur.sql) == 2

    d_shard._conn.cur.sql.clear()
    deleted = d_shard.delete_keys("orders", ["id"], [(1,), (2,)])
    assert deleted == 2
    assert len(d_shard._conn.cur.sql) == 2
    assert all(s.startswith("/*helios:shard=all*/ DELETE FROM orders WHERE") for s in d_shard._conn.cur.sql)


def test_branch_validation_and_config_roundtrip_and_redaction(tmp_path):
    assert validate_branch_ident("rehearsal_01") == "rehearsal_01"
    for bad in ("", "a-b", "bad; DROP TABLE x", "1digit_first"):
        with pytest.raises(ConfigError):
            validate_branch_ident(bad)

    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.SQLITE, database="/tmp/a.db"),
        target=TargetConfig(
            driver=TargetDriverKind.PSYCOPG,
            tenant="acme",
            branch="dev_branch",
        ),
        proxy=ProxyConfig(
            admin_url="http://127.0.0.1:29090",
            admin_token="secret-proxy-token",
            hold_ms=2500,
            max_lag_bytes=4096,
            invalidate_cache=True,
            sharded=True,
        ),
        llm=LlmConfig(
            provider="openai",
            base_url="http://127.0.0.1:8000",
            model="gpt-4o-mini",
            api_key="secret-llm-key",
            max_attempts=4,
            timeout_sec=30,
        ),
        mask={"users.email": "email"},
    )
    p = tmp_path / "cfg.toml"
    save_config(cfg, str(p))
    loaded = load_config(str(p))
    assert loaded.target.tenant == "acme"
    assert loaded.target.branch == "dev_branch"
    assert loaded.proxy.admin_url == "http://127.0.0.1:29090"
    assert loaded.proxy.sharded is True
    assert loaded.llm.provider == "openai"
    assert loaded.mask == {"users.email": "email"}

    reg = build_catalog(config_dir=str(tmp_path))
    res = reg.call(Principal(role=Role.VIEWER, token_id="t"), "list_config", {"config": p.name})
    assert "admin_token" not in res["config"].get("proxy", {})
    assert "api_key" not in res["config"].get("llm", {})


def _make_mock_proxy_server(*, mirror_enabled: bool = True, fail_what_if: bool = False):
    state: Dict[str, Any] = {
        "calls": [],
        "held": False,
        "cutover": False,
        "rolled_back": False,
        "branches": {},
    }

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def _send(self, code: int, body: Dict[str, Any]) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            state["calls"].append(("GET", self.path, None))
            if self.path == "/api/switchover":
                self._send(200, {"state": "holding" if state["held"] else "idle"})
                return
            if self.path == "/api/migration/status":
                if not mirror_enabled:
                    self._send(503, {"error": "traffic mirroring not enabled"})
                else:
                    self._send(200, {"migration_ready": True, "cutover_active": state["cutover"]})
                return
            self._send(404, {"error": "not found"})

        def do_POST(self):
            ln = int(self.headers.get("Content-Length", "0") or 0)
            body = json.loads(self.rfile.read(ln).decode("utf-8") or "{}") if ln else {}
            state["calls"].append(("POST", self.path, body))
            if self.path == "/api/switchover":
                act = body.get("action")
                if act == "hold":
                    state["held"] = True
                elif act == "release":
                    state["held"] = False
                self._send(200, {"state": "holding" if state["held"] else "idle", "changed": True})
                return
            if self.path == "/api/migration/cutover":
                if not mirror_enabled:
                    self._send(503, {"error": "traffic mirroring not enabled"})
                else:
                    state["cutover"] = True
                    self._send(200, {"ok": True, "cutover_active": True})
                return
            if self.path == "/api/migration/cutover/rollback":
                state["cutover"] = False
                state["rolled_back"] = True
                self._send(200, {"ok": True, "rolled_back": True})
                return
            if self.path == "/api/fleet/invalidate":
                self._send(200, {"ok": True, "query_cache": True})
                return
            if self.path == "/api/sharding/what_if":
                if fail_what_if:
                    self._send(503, {"error": "sharding disabled"})
                else:
                    self._send(200, {"matched_queries": len(body.get("queries", []))})
                return
            if self.path == "/api/branch":
                state["branches"][body["name"]] = body.get("base", "main")
                self._send(200, {"ok": True, "branch": body["name"]})
                return
            self._send(404, {"error": "not found"})

        def do_DELETE(self):
            state["calls"].append(("DELETE", self.path, None))
            if self.path.startswith("/api/branch"):
                self._send(200, {"ok": True})
                return
            self._send(404, {"error": "not found"})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    return srv, state


def test_cutover_happy_path_and_rollback_and_nomirror(monkeypatch):
    srv, state = _make_mock_proxy_server(mirror_enabled=True)
    try:
        url = "http://127.0.0.1:{}".format(srv.server_port)
        cfg = ProjectConfig(
            proxy=ProxyConfig(admin_url=url, admin_token="tok", invalidate_cache=True),
        )

        # 1. Parity passes -> cutover commits, cache invalidates, writes released.
        monkeypatch.setattr("any2heliosdb.proxy.cutover._check_parity", lambda c, s: (True, True, []))
        rep = run_cutover(cfg, sample_rows=10)
        assert rep.ok is True
        assert rep.mirror_mode is True
        assert rep.held_writes and rep.released_writes and not rep.rolled_back
        assert state["cutover"] is True and state["held"] is False
        assert any(path == "/api/fleet/invalidate" for _m, path, _b in state["calls"])

        # 2. Parity fails -> automatic rollback + guaranteed write-hold release!
        state["calls"].clear()
        state["rolled_back"] = False
        monkeypatch.setattr(
            "any2heliosdb.proxy.cutover._check_parity",
            lambda c, s: (False, True, ["orders: count mismatch"]),
        )
        fail_rep = run_cutover(cfg, sample_rows=10)
        assert fail_rep.ok is False
        assert fail_rep.rolled_back is True
        assert fail_rep.held_writes is True and fail_rep.released_writes is True
        assert state["held"] is False and state["rolled_back"] is True
    finally:
        srv.shutdown()
        srv.server_close()

    # 3. Switchover-only mode when [mirror] returns 503
    srv2, state2 = _make_mock_proxy_server(mirror_enabled=False)
    try:
        url2 = "http://127.0.0.1:{}".format(srv2.server_port)
        cfg2 = ProjectConfig(proxy=ProxyConfig(admin_url=url2))
        monkeypatch.setattr("any2heliosdb.proxy.cutover._check_parity", lambda c, s: (True, True, []))
        rep2 = run_cutover(cfg2, sample_rows=5)
        assert rep2.ok is True and rep2.mirror_mode is False
        assert rep2.held_writes and rep2.released_writes and state2["held"] is False

        with pytest.raises(ProxyAdminError):
            ProxyAdminClient(url2)._request("GET", "/nonexistent")
    finally:
        srv2.shutdown()
        srv2.server_close()


def test_sharding_advisor_colocation_and_valid_proxy_toml():
    from any2heliosdb.core.catalog_model import DataTypeKind

    schema = Schema(
        name="public",
        tables=[
            Table(
                name="currencies",
                columns=[Column("code", DataType.varchar(8)), Column("rate", DataType.numeric(10, 4))],
                primary_key=PrimaryKey(["code"]),
            ),
            Table(
                name="organizations",
                columns=[Column("tenant_id", DataType.of(DataTypeKind.INTEGER)), Column("slug", DataType.varchar(64))],
                primary_key=PrimaryKey(["tenant_id"]),
            ),
            Table(
                name="orders",
                columns=[
                    Column("order_id", DataType.of(DataTypeKind.INTEGER)),
                    Column("tenant_id", DataType.of(DataTypeKind.INTEGER)),
                    Column("currency_code", DataType.varchar(8)),
                ],
                primary_key=PrimaryKey(["order_id"]),
                foreign_keys=[
                    ForeignKey(["tenant_id"], "organizations", ["tenant_id"]),
                    ForeignKey(["currency_code"], "currencies", ["code"]),
                ],
            ),
        ],
    )
    plan = recommend_sharding(
        schema,
        nodes=["127.0.0.1:26491", "127.0.0.1:26492", "127.0.0.1:26493"],
    )
    # All 16,384 slots partitioned contiguously across 3 shards.
    assert len(plan.shards) == 3
    assert plan.shards[0].slot_start == 0
    assert plan.shards[1].slot_start == plan.shards[0].slot_end + 1
    assert plan.shards[2].slot_start == plan.shards[1].slot_end + 1
    assert plan.shards[2].slot_end == 16383

    by_tbl = {t.name: t for t in plan.tables}
    assert by_tbl["currencies"].table_class == "reference"
    assert by_tbl["organizations"].table_class == "sharded"
    assert by_tbl["orders"].table_class == "sharded"
    assert by_tbl["organizations"].colocation_group == by_tbl["orders"].colocation_group
    assert by_tbl["orders"].key_columns == [{"name": "tenant_id", "family": "integer"}]
    assert by_tbl["orders"].columns == ["order_id", "tenant_id", "currency_code"]

    toml_str = render_proxy_toml(plan)
    parsed = _toml.loads(toml_str)
    assert parsed["sharding"]["enabled"] is True
    assert len(parsed["sharding"]["shards"]) == 3
    assert len(parsed["nodes"]) == 3
    assert len(sharding_section_dict(plan)["tables"]) == 3


def test_sandbox_branch_session_sql_and_proxy_modes(monkeypatch):
    executed: List[str] = []

    class _FakeTarget:
        def connect(self):
            pass

        def close(self):
            pass

        def execute(self, sql, params=None):
            executed.append(sql)

    monkeypatch.setattr("any2heliosdb.config.store.build_target_driver", lambda c: _FakeTarget())
    cfg = ProjectConfig(target=TargetConfig(driver=TargetDriverKind.PSYCOPG, dbname="appdb"))

    with pytest.raises(RuntimeError):
        with sandbox_branch_session(cfg, "rehearsal_x", ttl="15m") as (bcfg, info):
            assert bcfg.target.branch == "rehearsal_x"
            assert info.mode == "nano_sql"
            raise RuntimeError("boom")

    assert any("CREATE DATABASE BRANCH rehearsal_x FROM main" in s for s in executed)
    assert any("DROP DATABASE BRANCH IF EXISTS rehearsal_x" in s for s in executed)

    srv, state = _make_mock_proxy_server(mirror_enabled=False)
    try:
        pcfg = ProjectConfig(
            target=TargetConfig(driver=TargetDriverKind.PSYCOPG, dbname="appdb"),
            proxy=ProxyConfig(admin_url="http://127.0.0.1:{}".format(srv.server_port)),
        )
        with sandbox_branch_session(pcfg, "pr_123", ttl="1h", drop_branch=True) as (bcfg, info):
            assert bcfg.target.dbname == "appdb@pr_123"
            assert info.mode == "proxy_api"
        assert "pr_123" in state["branches"]
        assert any(m == "DELETE" and "pr_123" in p for m, p, _ in state["calls"])
    finally:
        srv.shutdown()
        srv.server_close()
